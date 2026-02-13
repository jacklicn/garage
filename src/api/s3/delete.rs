use hyper::{Request, Response, StatusCode};

use garage_table::crdt;
use garage_util::data::*;

use garage_model::bucket_table::BucketVersioning;
use garage_model::s3::object_table::*;

use garage_api_common::helpers::*;

use crate::api_server::{ReqBody, ResBody};
use crate::error::*;
use crate::get::find_version_by_id;
use crate::put::next_timestamp;
use crate::xml as s3_xml;

/// Return the version ID string for response headers.
/// Returns "null" for null versions, hex-encoded UUID otherwise.
fn version_id_string(version: &ObjectVersion) -> String {
	if version.is_null {
		"null".to_string()
	} else {
		hex::encode(version.uuid)
	}
}

/// Result from `handle_delete_internal` containing information needed for response headers.
struct DeleteInternalResult {
	/// The version that was deleted (for x-amz-version-id of deleted version)
	deleted_version_id: String,
	/// The delete marker that was created
	delete_marker: ObjectVersion,
}

async fn handle_delete_internal(ctx: &ReqCtx, key: &str) -> Result<DeleteInternalResult, Error> {
	let ReqCtx {
		garage,
		bucket_id,
		bucket_params,
		..
	} = ctx;
	let object = garage
		.object_table
		.get(bucket_id, &key.to_string())
		.await?
		.ok_or(Error::NoSuchKey)?; // No need to delete

	let del_timestamp = next_timestamp(Some(&object));
	let del_uuid = gen_uuid();

	let deleted_version = object
		.versions()
		.iter()
		.rev()
		.find(|v| !matches!(&v.state, ObjectVersionState::Aborted))
		.or_else(|| object.versions().iter().next_back());
	let deleted_version_id = match deleted_version {
		Some(dv) => version_id_string(dv),
		None => {
			warn!("Object has no versions: {:?}", object);
			hex::encode(Uuid::from([0u8; 32]))
		}
	};

	let versioning = bucket_params.versioning.get();

	// For unversioned/suspended buckets, deleting permanently aborts versions.
	// This is not allowed if any version is locked.
	if *versioning != BucketVersioning::Enabled && object.is_any_version_locked() {
		return Err(Error::ObjectLocked(
			"Cannot permanently delete object with locked versions".to_string(),
		));
	}

	// Determine if this delete marker is a "null version"
	let is_null = *versioning != BucketVersioning::Enabled;

	let delete_marker = ObjectVersion {
		uuid: del_uuid,
		timestamp: del_timestamp,
		state: ObjectVersionState::Complete(ObjectVersionData::DeleteMarker),
		retention: crdt::Lww::new(None),
		legal_hold: crdt::Lww::new(None),
		is_null,
	};

	if *versioning == BucketVersioning::Enabled {
		// Versioned bucket: create a delete marker (previous versions are preserved)
		let object = Object::new(*bucket_id, key.into(), vec![delete_marker.clone()]);
		garage.object_table.insert(&object).await?;
	} else {
		// Unversioned or suspended: permanently remove by marking all
		// existing complete versions as Aborted, plus add a DeleteMarker
		// that the CRDT merge will use to supersede them.
		let mut versions: Vec<ObjectVersion> = object
			.versions()
			.iter()
			.filter(|v| v.is_complete())
			.map(|v| ObjectVersion {
				uuid: v.uuid,
				timestamp: v.timestamp,
				state: ObjectVersionState::Aborted,
				retention: crdt::Lww::new(None),
				legal_hold: crdt::Lww::new(None),
				is_null: v.is_null,
			})
			.collect();
		versions.push(delete_marker.clone());
		let object = Object::new(*bucket_id, key.into(), versions);
		garage.object_table.insert(&object).await?;
	}

	Ok(DeleteInternalResult {
		deleted_version_id,
		delete_marker,
	})
}

pub async fn handle_delete(
	ctx: ReqCtx,
	key: &str,
	version_id: Option<String>,
) -> Result<Response<ResBody>, Error> {
	if let Some(vid) = version_id {
		// Version-specific delete: permanently remove a specific version
		handle_delete_version(&ctx, key, &vid).await
	} else {
		// Normal delete: create a delete marker
		match handle_delete_internal(&ctx, key).await {
			Ok(result) => Ok(Response::builder()
				.status(StatusCode::NO_CONTENT)
				.header("x-amz-version-id", version_id_string(&result.delete_marker))
				.header("x-amz-delete-marker", "true")
				.body(empty_body())
				.unwrap()),
			Err(Error::NoSuchKey) => Ok(Response::builder()
				.status(StatusCode::NO_CONTENT)
				.body(empty_body())
				.unwrap()),
			Err(e) => Err(e),
		}
	}
}

async fn handle_delete_version(
	ctx: &ReqCtx,
	key: &str,
	version_id: &str,
) -> Result<Response<ResBody>, Error> {
	let ReqCtx {
		garage, bucket_id, ..
	} = ctx;

	let object = garage
		.object_table
		.get(bucket_id, &key.to_string())
		.await?
		.ok_or(Error::NoSuchKey)?;

	// Use find_version_by_id to handle "null" version ID
	let (target_version, _) = find_version_by_id(&object, Some(version_id))?;

	// Check if this specific version is locked before allowing deletion
	if target_version.is_locked() {
		return Err(Error::ObjectLocked(
			"Cannot delete version: version is locked".to_string(),
		));
	}

	let is_delete_marker = matches!(
		&target_version.state,
		ObjectVersionState::Complete(ObjectVersionData::DeleteMarker)
	);

	// Get the version ID string for response (preserves "null" for null versions)
	let response_version_id = version_id_string(target_version);

	// Mark the version as Aborted to remove it
	let aborted = ObjectVersion {
		uuid: target_version.uuid,
		timestamp: target_version.timestamp,
		state: ObjectVersionState::Aborted,
		retention: garage_table::crdt::Lww::new(None),
		legal_hold: garage_table::crdt::Lww::new(None),
		is_null: target_version.is_null,
	};
	let obj = Object::new(*bucket_id, key.into(), vec![aborted]);
	garage.object_table.insert(&obj).await?;

	let mut resp = Response::builder()
		.status(StatusCode::NO_CONTENT)
		.header("x-amz-version-id", response_version_id);

	if is_delete_marker {
		resp = resp.header("x-amz-delete-marker", "true");
	}

	Ok(resp.body(empty_body()).unwrap())
}

pub async fn handle_delete_objects(
	ctx: ReqCtx,
	req: Request<ReqBody>,
) -> Result<Response<ResBody>, Error> {
	let body = req.into_body().collect().await?;

	let cmd_xml = roxmltree::Document::parse(std::str::from_utf8(&body)?)?;
	let cmd = parse_delete_objects_xml(&cmd_xml).ok_or_bad_request("Invalid delete XML query")?;

	let mut ret_deleted = Vec::new();
	let mut ret_errors = Vec::new();

	for obj in cmd.objects.iter() {
		match handle_delete_internal(&ctx, &obj.key).await {
			Ok(result) => {
				if cmd.quiet {
					continue;
				}
				ret_deleted.push(s3_xml::Deleted {
					key: s3_xml::Value(obj.key.clone()),
					version_id: s3_xml::Value(result.deleted_version_id),
					delete_marker_version_id: s3_xml::Value(version_id_string(
						&result.delete_marker,
					)),
				});
			}
			Err(e) => {
				ret_errors.push(s3_xml::DeleteError {
					code: s3_xml::Value(e.aws_code().to_string()),
					key: Some(s3_xml::Value(obj.key.clone())),
					message: s3_xml::Value(format!("{}", e)),
					version_id: None,
				});
			}
		}
	}

	let xml = s3_xml::to_xml_with_header(&s3_xml::DeleteResult {
		xmlns: (),
		deleted: ret_deleted,
		errors: ret_errors,
	})?;

	Ok(Response::builder()
		.header("Content-Type", "application/xml")
		.body(string_body(xml))?)
}

struct DeleteRequest {
	quiet: bool,
	objects: Vec<DeleteObject>,
}

struct DeleteObject {
	key: String,
}

fn parse_delete_objects_xml(xml: &roxmltree::Document) -> Option<DeleteRequest> {
	let mut ret = DeleteRequest {
		quiet: false,
		objects: vec![],
	};

	let root = xml.root();
	let delete = root.first_child()?;

	if !delete.has_tag_name("Delete") {
		return None;
	}

	for item in delete.children() {
		// Only parse <Part> nodes
		if !item.is_element() {
			// text nodes are allowed only if they contain whitespace characters only
			if !item.text()?.trim().is_empty() {
				return None;
			}
		}

		if item.has_tag_name("Object") {
			let key = item.children().find(|e| e.has_tag_name("Key"))?;
			let key_str = key.text()?;
			ret.objects.push(DeleteObject {
				key: key_str.to_string(),
			});
		} else if item.has_tag_name("Quiet") {
			ret.quiet = item.text()? == "true";
		} else {
			return None;
		}
	}

	Some(ret)
}
