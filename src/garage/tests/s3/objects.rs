use crate::common;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{
	BucketVersioningStatus, Delete, ObjectIdentifier, VersioningConfiguration,
};

const STD_KEY: &str = "hello world";
const CTRL_KEY: &str = "\x00\x01\x02\x00";
const UTF8_KEY: &str = "\u{211D}\u{1F923}\u{1F44B}";
const BODY: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

#[tokio::test]
async fn test_putobject() {
	let ctx = common::context();
	let bucket = ctx.create_bucket("putobject");

	{
		// Send an empty object (can serve as a directory marker)
		// with a content type
		let etag = "\"d41d8cd98f00b204e9800998ecf8427e\"";
		let content_type = "text/csv";
		let r = ctx
			.client
			.put_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.content_type(content_type)
			.send()
			.await
			.unwrap();

		assert_eq!(r.e_tag.unwrap().as_str(), etag);
		// We return a version ID here
		// We should check if Amazon is returning one when versioning is not enabled
		assert!(r.version_id.is_some());

		let _version = r.version_id.unwrap();

		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.send()
			.await
			.unwrap();

		assert_bytes_eq!(o.body, b"");
		assert_eq!(o.e_tag.unwrap(), etag);
		// We do not return version ID
		// We should check if Amazon is returning one when versioning is not enabled
		// assert_eq!(o.version_id.unwrap(), _version);
		assert_eq!(o.content_type.unwrap(), content_type);
		assert!(o.last_modified.is_some());
		assert_eq!(o.content_length.unwrap(), 0);
		assert_eq!(o.parts_count, None);
		assert_eq!(o.tag_count, None);
	}

	{
		// Key with control characters,
		// no content type and some data
		let etag = "\"49f68a5c8493ec2c0bf489821c21fc3b\"";
		let data = ByteStream::from_static(b"hi");

		let r = ctx
			.client
			.put_object()
			.bucket(&bucket)
			.key(CTRL_KEY)
			.body(data)
			.send()
			.await
			.unwrap();

		assert_eq!(r.e_tag.unwrap().as_str(), etag);
		assert!(r.version_id.is_some());

		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(CTRL_KEY)
			.send()
			.await
			.unwrap();

		assert_bytes_eq!(o.body, b"hi");
		assert_eq!(o.e_tag.unwrap(), etag);
		assert!(o.last_modified.is_some());
		assert_eq!(o.content_length.unwrap(), 2);
		assert_eq!(o.parts_count, None);
		assert_eq!(o.tag_count, None);
	}

	{
		// Key with UTF8 codepoints including emoji
		let etag = "\"d41d8cd98f00b204e9800998ecf8427e\"";

		let r = ctx
			.client
			.put_object()
			.bucket(&bucket)
			.key(UTF8_KEY)
			.send()
			.await
			.unwrap();

		assert_eq!(r.e_tag.unwrap().as_str(), etag);
		assert!(r.version_id.is_some());

		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(UTF8_KEY)
			.send()
			.await
			.unwrap();

		assert_bytes_eq!(o.body, b"");
		assert_eq!(o.e_tag.unwrap(), etag);
		assert!(o.last_modified.is_some());
		assert_eq!(o.content_length.unwrap(), 0);
		assert_eq!(o.parts_count, None);
		assert_eq!(o.tag_count, None);
	}
}

#[tokio::test]
async fn test_precondition() {
	let ctx = common::context();
	let bucket = ctx.create_bucket("precondition");

	let etag = "\"46cf18a9b447991b450cad3facf5937e\"";
	let etag2 = "\"ae4984b984cd984fe98d4efa954dce98\"";
	let data = ByteStream::from_static(BODY);

	let r = ctx
		.client
		.put_object()
		.bucket(&bucket)
		.key(STD_KEY)
		.body(data)
		.send()
		.await
		.unwrap();

	assert_eq!(r.e_tag.unwrap().as_str(), etag);

	let last_modified;
	{
		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_match(etag)
			.send()
			.await
			.unwrap();
		assert_eq!(o.e_tag.as_ref().unwrap().as_str(), etag);
		last_modified = o.last_modified.unwrap();

		let err = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_match(etag2)
			.send()
			.await;
		assert!(
			matches!(err, Err(SdkError::ServiceError(se)) if se.raw().status().as_u16() == 412)
		);
	}
	{
		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_none_match(etag2)
			.send()
			.await
			.unwrap();
		assert_eq!(o.e_tag.as_ref().unwrap().as_str(), etag);

		let err = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_none_match(etag)
			.send()
			.await;
		assert!(
			matches!(err, Err(SdkError::ServiceError(se)) if se.raw().status().as_u16() == 304)
		);
	}
	let older_date = DateTime::from_secs_f64(last_modified.as_secs_f64() - 10.0);
	let same_date = DateTime::from_secs_f64(last_modified.as_secs_f64());
	let newer_date = DateTime::from_secs_f64(last_modified.as_secs_f64() + 10.0);
	{
		let err = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_modified_since(newer_date)
			.send()
			.await;
		assert!(
			matches!(err, Err(SdkError::ServiceError(se)) if se.raw().status().as_u16() == 304)
		);

		let err = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_modified_since(same_date)
			.send()
			.await;
		assert!(
			matches!(err, Err(SdkError::ServiceError(se)) if se.raw().status().as_u16() == 304)
		);

		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_modified_since(older_date)
			.send()
			.await
			.unwrap();
		assert_eq!(o.e_tag.as_ref().unwrap().as_str(), etag);
	}
	{
		let err = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_unmodified_since(older_date)
			.send()
			.await;
		assert!(
			matches!(err, Err(SdkError::ServiceError(se)) if se.raw().status().as_u16() == 412)
		);

		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_unmodified_since(same_date)
			.send()
			.await
			.unwrap();
		assert_eq!(o.e_tag.as_ref().unwrap().as_str(), etag);

		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.if_unmodified_since(newer_date)
			.send()
			.await
			.unwrap();
		assert_eq!(o.e_tag.as_ref().unwrap().as_str(), etag);
	}
}

#[tokio::test]
async fn test_getobject() {
	let ctx = common::context();
	let bucket = ctx.create_bucket("getobject");

	let etag = "\"46cf18a9b447991b450cad3facf5937e\"";
	let data = ByteStream::from_static(BODY);

	let r = ctx
		.client
		.put_object()
		.bucket(&bucket)
		.key(STD_KEY)
		.body(data)
		.send()
		.await
		.unwrap();

	assert_eq!(r.e_tag.unwrap().as_str(), etag);

	{
		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.range("bytes=1-9")
			.send()
			.await
			.unwrap();

		assert_eq!(o.content_range.unwrap().as_str(), "bytes 1-9/62");
		assert_bytes_eq!(o.body, &BODY[1..10]);
	}
	{
		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.range("bytes=9-")
			.send()
			.await
			.unwrap();
		assert_eq!(o.content_range.unwrap().as_str(), "bytes 9-61/62");
		assert_bytes_eq!(o.body, &BODY[9..]);
	}
	{
		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.range("bytes=-5")
			.send()
			.await
			.unwrap();
		assert_eq!(o.content_range.unwrap().as_str(), "bytes 57-61/62");
		assert_bytes_eq!(o.body, &BODY[57..]);
	}
}

#[tokio::test]
async fn test_metadata() {
	use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};

	let ctx = common::context();
	let bucket = ctx.create_bucket("testmetadata");

	let etag = "\"46cf18a9b447991b450cad3facf5937e\"";
	let exp = DateTime::from_secs(10000000000);
	let exp2 = DateTime::from_secs(10000500000);

	{
		// Note. The AWS client SDK adds a Content-Type header
		// with value application/octet-stream if it is not given,
		// so here we force it to a known different value.
		let data = ByteStream::from_static(BODY);
		let r = ctx
			.client
			.put_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.body(data)
			.content_type("application/test")
			.send()
			.await
			.unwrap();
		assert_eq!(r.e_tag.unwrap().as_str(), etag);

		let o = ctx
			.client
			.head_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.send()
			.await
			.unwrap();
		assert_eq!(o.e_tag.unwrap().as_str(), etag);
		assert_eq!(o.content_type.unwrap().as_str(), "application/test");
		assert_eq!(o.cache_control, None);
		assert_eq!(o.content_disposition, None);
		assert_eq!(o.content_encoding, None);
		assert_eq!(o.content_language, None);
		assert_eq!(o.expires_string, None);
		assert_eq!(o.metadata.unwrap_or_default().len(), 0);

		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.response_content_type("application/x-dummy-test")
			.response_cache_control("ccdummy")
			.response_content_disposition("cddummy")
			.response_content_encoding("cedummy")
			.response_content_language("cldummy")
			.response_expires(exp)
			.send()
			.await
			.unwrap();
		assert_eq!(o.e_tag.unwrap().as_str(), etag);
		assert_eq!(o.content_type.unwrap().as_str(), "application/x-dummy-test");
		assert_eq!(o.cache_control.unwrap().as_str(), "ccdummy");
		assert_eq!(o.content_disposition.unwrap().as_str(), "cddummy");
		assert_eq!(o.content_encoding.unwrap().as_str(), "cedummy");
		assert_eq!(o.content_language.unwrap().as_str(), "cldummy");
		assert_eq!(
			o.expires_string.unwrap(),
			exp.fmt(DateTimeFormat::HttpDate).unwrap()
		);
	}

	{
		let data = ByteStream::from_static(BODY);
		let r = ctx
			.client
			.put_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.body(data)
			.content_type("application/test")
			.cache_control("cctest")
			.content_disposition("cdtest")
			.content_encoding("cetest")
			.content_language("cltest")
			.expires(exp2)
			.metadata("testmeta", "hello people")
			.metadata("nice-unicode-meta", "宅配便")
			.send()
			.await
			.unwrap();
		assert_eq!(r.e_tag.unwrap().as_str(), etag);

		let o = ctx
			.client
			.head_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.send()
			.await
			.unwrap();
		assert_eq!(o.e_tag.unwrap().as_str(), etag);
		assert_eq!(o.content_type.unwrap().as_str(), "application/test");
		assert_eq!(o.cache_control.unwrap().as_str(), "cctest");
		assert_eq!(o.content_disposition.unwrap().as_str(), "cdtest");
		assert_eq!(o.content_encoding.unwrap().as_str(), "cetest");
		assert_eq!(o.content_language.unwrap().as_str(), "cltest");
		assert_eq!(
			o.expires_string.unwrap(),
			exp2.fmt(DateTimeFormat::HttpDate).unwrap()
		);
		let mut meta = o.metadata.unwrap();
		assert_eq!(meta.remove("testmeta").unwrap(), "hello people");
		assert_eq!(meta.remove("nice-unicode-meta").unwrap(), "宅配便");
		assert_eq!(meta.len(), 0);

		let o = ctx
			.client
			.get_object()
			.bucket(&bucket)
			.key(STD_KEY)
			.response_content_type("application/x-dummy-test")
			.response_cache_control("ccdummy")
			.response_content_disposition("cddummy")
			.response_content_encoding("cedummy")
			.response_content_language("cldummy")
			.response_expires(exp)
			.send()
			.await
			.unwrap();
		assert_eq!(o.e_tag.unwrap().as_str(), etag);
		assert_eq!(o.content_type.unwrap().as_str(), "application/x-dummy-test");
		assert_eq!(o.cache_control.unwrap().as_str(), "ccdummy");
		assert_eq!(o.content_disposition.unwrap().as_str(), "cddummy");
		assert_eq!(o.content_encoding.unwrap().as_str(), "cedummy");
		assert_eq!(o.content_language.unwrap().as_str(), "cldummy");
		assert_eq!(
			o.expires_string.unwrap(),
			exp.fmt(DateTimeFormat::HttpDate).unwrap()
		);
	}
}

#[tokio::test]
async fn test_deleteobject() {
	let ctx = common::context();
	let bucket = ctx.create_bucket("deleteobject");

	let mut to_del = Delete::builder();

	// add content without data
	for i in 0..5 {
		let k = format!("k-{}", i);
		ctx.client
			.put_object()
			.bucket(&bucket)
			.key(k.to_string())
			.send()
			.await
			.unwrap();
		if i > 0 {
			to_del = to_del.objects(ObjectIdentifier::builder().key(k).build().unwrap());
		}
	}

	// add content with data
	for i in 0..5 {
		let k = format!("l-{}", i);
		let data = ByteStream::from_static(BODY);
		ctx.client
			.put_object()
			.bucket(&bucket)
			.key(k.to_string())
			.body(data)
			.send()
			.await
			.unwrap();

		if i > 0 {
			to_del = to_del.objects(ObjectIdentifier::builder().key(k).build().unwrap());
		}
	}

	ctx.client
		.delete_object()
		.bucket(&bucket)
		.key("k-0")
		.send()
		.await
		.unwrap();

	ctx.client
		.delete_object()
		.bucket(&bucket)
		.key("l-0")
		.send()
		.await
		.unwrap();

	let r = ctx
		.client
		.delete_objects()
		.bucket(&bucket)
		.delete(to_del.build().unwrap())
		.send()
		.await
		.unwrap();

	assert_eq!(r.deleted.unwrap().len(), 8);

	let l = ctx
		.client
		.list_objects_v2()
		.bucket(&bucket)
		.send()
		.await
		.unwrap();

	assert!(l.contents.is_none());

	// Deleting a non-existing object shouldn't be a problem
	ctx.client
		.delete_object()
		.bucket(&bucket)
		.key("l-0")
		.send()
		.await
		.unwrap();
}

/// Test that deleting an object without specifying a version ID on a versioned bucket
/// creates a delete marker, causing `HeadObject` to return 404 even though old versions exist.
#[tokio::test]
async fn test_deleteobject_versioned() {
	let ctx = common::context();
	let bucket = ctx.create_bucket("deleteobject-versioned");

	// Enable versioning on the bucket
	ctx.client
		.put_bucket_versioning()
		.bucket(&bucket)
		.versioning_configuration(
			VersioningConfiguration::builder()
				.status(BucketVersioningStatus::Enabled)
				.build(),
		)
		.send()
		.await
		.unwrap();

	// Verify versioning is enabled
	let versioning = ctx
		.client
		.get_bucket_versioning()
		.bucket(&bucket)
		.send()
		.await
		.unwrap();
	assert_eq!(
		versioning.status,
		Some(BucketVersioningStatus::Enabled),
		"Bucket versioning should be enabled"
	);

	// Put an object - this creates version 1
	let put_result = ctx
		.client
		.put_object()
		.bucket(&bucket)
		.key("test-key")
		.body(ByteStream::from_static(b"version 1 data"))
		.send()
		.await
		.unwrap();
	let version1_id = put_result.version_id.expect("Should return version ID");

	// Put another version - this creates version 2
	let put_result2 = ctx
		.client
		.put_object()
		.bucket(&bucket)
		.key("test-key")
		.body(ByteStream::from_static(b"version 2 data"))
		.send()
		.await
		.unwrap();
	let version2_id = put_result2.version_id.expect("Should return version ID");

	// Verify HeadObject works before deletion
	let head_before = ctx
		.client
		.head_object()
		.bucket(&bucket)
		.key("test-key")
		.send()
		.await;
	assert!(
		head_before.is_ok(),
		"HeadObject should succeed before deletion"
	);

	// Delete the object WITHOUT specifying a version ID
	// This should create a delete marker, not actually delete the versions
	let delete_result = ctx
		.client
		.delete_object()
		.bucket(&bucket)
		.key("test-key")
		.send()
		.await
		.unwrap();

	// The delete should return a delete marker indicator and version ID
	assert!(
		delete_result.delete_marker.unwrap_or(false),
		"Delete without version ID should create a delete marker"
	);
	let delete_marker_id = delete_result
		.version_id
		.expect("Delete marker should have a version ID");

	// HeadObject without version ID should now return 404
	let head_after = ctx
		.client
		.head_object()
		.bucket(&bucket)
		.key("test-key")
		.send()
		.await;
	assert!(
		head_after.is_err(),
		"HeadObject should return 404 after delete marker is created"
	);

	// GetObject without version ID should also return 404
	let get_after = ctx
		.client
		.get_object()
		.bucket(&bucket)
		.key("test-key")
		.send()
		.await;
	assert!(
		get_after.is_err(),
		"GetObject should return 404 after delete marker is created"
	);

	// But the old versions should still be accessible by version ID
	let get_v1 = ctx
		.client
		.get_object()
		.bucket(&bucket)
		.key("test-key")
		.version_id(&version1_id)
		.send()
		.await
		.unwrap();
	assert_bytes_eq!(get_v1.body, b"version 1 data");

	let get_v2 = ctx
		.client
		.get_object()
		.bucket(&bucket)
		.key("test-key")
		.version_id(&version2_id)
		.send()
		.await
		.unwrap();
	assert_bytes_eq!(get_v2.body, b"version 2 data");

	// HeadObject with version ID should also work
	let head_v1 = ctx
		.client
		.head_object()
		.bucket(&bucket)
		.key("test-key")
		.version_id(&version1_id)
		.send()
		.await;
	assert!(head_v1.is_ok(), "HeadObject with version ID should succeed");

	// List object versions should show all versions including the delete marker
	let list_versions = ctx
		.client
		.list_object_versions()
		.bucket(&bucket)
		.prefix("test-key")
		.send()
		.await
		.unwrap();

	// Should have 2 actual versions
	let versions = list_versions.versions();
	assert_eq!(versions.len(), 2, "Should have 2 object versions");

	// Should have 1 delete marker
	let delete_markers = list_versions.delete_markers();
	assert_eq!(delete_markers.len(), 1, "Should have 1 delete marker");
	assert_eq!(
		delete_markers[0].version_id().unwrap(),
		&delete_marker_id,
		"Delete marker version ID should match"
	);

	// Now delete a specific version (version 1)
	ctx.client
		.delete_object()
		.bucket(&bucket)
		.key("test-key")
		.version_id(&version1_id)
		.send()
		.await
		.unwrap();

	// Version 1 should no longer be accessible
	let get_v1_after = ctx
		.client
		.get_object()
		.bucket(&bucket)
		.key("test-key")
		.version_id(&version1_id)
		.send()
		.await;
	assert!(
		get_v1_after.is_err(),
		"Version 1 should be gone after explicit deletion"
	);

	// Version 2 should still exist
	let get_v2_still = ctx
		.client
		.get_object()
		.bucket(&bucket)
		.key("test-key")
		.version_id(&version2_id)
		.send()
		.await;
	assert!(get_v2_still.is_ok(), "Version 2 should still exist");

	// HeadObject without version ID should still return 404 (delete marker still exists)
	let head_still_404 = ctx
		.client
		.head_object()
		.bucket(&bucket)
		.key("test-key")
		.send()
		.await;
	assert!(
		head_still_404.is_err(),
		"HeadObject should still return 404 (delete marker exists)"
	);

	// Delete the delete marker to "undelete" the object
	ctx.client
		.delete_object()
		.bucket(&bucket)
		.key("test-key")
		.version_id(&delete_marker_id)
		.send()
		.await
		.unwrap();

	// Now HeadObject should work again (version 2 is now the current version)
	let head_restored = ctx
		.client
		.head_object()
		.bucket(&bucket)
		.key("test-key")
		.send()
		.await;
	assert!(
		head_restored.is_ok(),
		"HeadObject should succeed after delete marker is removed"
	);

	// GetObject should return version 2's data
	let get_restored = ctx
		.client
		.get_object()
		.bucket(&bucket)
		.key("test-key")
		.send()
		.await
		.unwrap();
	assert_bytes_eq!(get_restored.body, b"version 2 data");
}
