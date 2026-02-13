use crate::common;
use crate::common::ext::CommandExt;
use aws_sdk_s3::operation::delete_bucket::DeleteBucketOutput;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{BucketVersioningStatus, VersioningConfiguration};

#[tokio::test]
async fn test_bucket_all() {
	let ctx = common::context();
	let bucket_name = "hello";

	{
		// Check bucket cannot be created if not authorized
		ctx.garage
			.command()
			.args(["key", "deny"])
			.args(["--create-bucket", &ctx.key.id])
			.quiet()
			.expect_success_output("Could not deny key to create buckets");

		// Try create bucket, should fail
		let r = ctx.client.create_bucket().bucket(bucket_name).send().await;
		assert!(r.is_err());
	}
	{
		// Now allow key to create bucket
		ctx.garage
			.command()
			.args(["key", "allow"])
			.args(["--create-bucket", &ctx.key.id])
			.quiet()
			.expect_success_output("Could not deny key to create buckets");

		// Create bucket
		//@TODO check with an invalid bucket name + with an already existing bucket
		let r = ctx
			.client
			.create_bucket()
			.bucket(bucket_name)
			.send()
			.await
			.unwrap();

		assert_eq!(r.location.unwrap(), "/hello");
	}
	{
		// List buckets
		let r = ctx.client.list_buckets().send().await.unwrap();
		assert!(r
			.buckets
			.as_ref()
			.unwrap()
			.iter()
			.filter(|x| x.name.as_ref().is_some())
			.any(|x| x.name.as_ref().unwrap() == "hello"));
	}
	{
		// Get its location
		let r = ctx
			.client
			.get_bucket_location()
			.bucket(bucket_name)
			.send()
			.await
			.unwrap();

		assert_eq!(r.location_constraint.unwrap().as_str(), "garage-integ-test");
	}
	{
		// (Stub) check GetVersioning
		let r = ctx
			.client
			.get_bucket_versioning()
			.bucket(bucket_name)
			.send()
			.await
			.unwrap();

		assert!(r.status.is_none());
	}
	{
		// Delete bucket
		// @TODO add a check with a non-empty bucket and check failure
		let r = ctx
			.client
			.delete_bucket()
			.bucket(bucket_name)
			.send()
			.await
			.unwrap();

		assert_eq!(r, DeleteBucketOutput::builder().build());
	}
	{
		// Check bucket is deleted with List buckets
		let r = ctx.client.list_buckets().send().await.unwrap();
		assert!(!r
			.buckets
			.as_ref()
			.unwrap()
			.iter()
			.filter(|x| x.name.as_ref().is_some())
			.any(|x| x.name.as_ref().unwrap() == "hello"));
	}
}

/// Test that a versioned bucket cannot be deleted when it contains:
/// 1. Only a delete marker (object appears deleted but versions exist)
/// 2. Non-current versions (old versions that are not the latest)
#[tokio::test]
async fn test_delete_bucket_with_versioned_objects() {
	let ctx = common::context();
	let bucket = ctx.create_bucket("delete-versioned-bucket");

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

	// Put an object - creates version 1
	ctx.client
		.put_object()
		.bucket(&bucket)
		.key("test-key")
		.body(ByteStream::from_static(b"version 1"))
		.send()
		.await
		.unwrap();

	// Delete the object without version ID - creates a delete marker
	ctx.client
		.delete_object()
		.bucket(&bucket)
		.key("test-key")
		.send()
		.await
		.unwrap();

	// ListObjects should show nothing (object appears deleted)
	let list = ctx
		.client
		.list_objects_v2()
		.bucket(&bucket)
		.send()
		.await
		.unwrap();
	assert!(
		list.contents().is_empty(),
		"ListObjects should show no objects after delete marker"
	);

	// But DeleteBucket should fail - versions still exist
	let delete_result = ctx.client.delete_bucket().bucket(&bucket).send().await;
	assert!(
		delete_result.is_err(),
		"DeleteBucket should fail when bucket has delete markers and old versions"
	);

	// Now test with non-current versions only (no delete marker)
	// First, delete the delete marker by listing versions and removing it
	let versions = ctx
		.client
		.list_object_versions()
		.bucket(&bucket)
		.send()
		.await
		.unwrap();

	// Delete the delete marker
	for dm in versions.delete_markers() {
		ctx.client
			.delete_object()
			.bucket(&bucket)
			.key("test-key")
			.version_id(dm.version_id().unwrap())
			.send()
			.await
			.unwrap();
	}

	// Put a new version (version 2) - now version 1 becomes non-current
	let put_v2 = ctx
		.client
		.put_object()
		.bucket(&bucket)
		.key("test-key")
		.body(ByteStream::from_static(b"version 2"))
		.send()
		.await
		.unwrap();
	let version2_id = put_v2.version_id.unwrap();

	// Delete the current version (version 2) by version ID
	// This leaves only version 1 as a non-current version
	ctx.client
		.delete_object()
		.bucket(&bucket)
		.key("test-key")
		.version_id(&version2_id)
		.send()
		.await
		.unwrap();

	// ListObjects should show the object (version 1 is now current again)
	// Actually, after deleting v2, v1 becomes current
	let list2 = ctx
		.client
		.list_objects_v2()
		.bucket(&bucket)
		.send()
		.await
		.unwrap();
	assert_eq!(
		list2.contents().len(),
		1,
		"Version 1 should be visible after v2 is deleted"
	);

	// DeleteBucket should still fail
	let delete_result2 = ctx.client.delete_bucket().bucket(&bucket).send().await;
	assert!(
		delete_result2.is_err(),
		"DeleteBucket should fail when bucket has objects"
	);

	// Clean up: delete all remaining versions
	let final_versions = ctx
		.client
		.list_object_versions()
		.bucket(&bucket)
		.send()
		.await
		.unwrap();

	for v in final_versions.versions() {
		ctx.client
			.delete_object()
			.bucket(&bucket)
			.key(v.key().unwrap())
			.version_id(v.version_id().unwrap())
			.send()
			.await
			.unwrap();
	}

	for dm in final_versions.delete_markers() {
		ctx.client
			.delete_object()
			.bucket(&bucket)
			.key(dm.key().unwrap())
			.version_id(dm.version_id().unwrap())
			.send()
			.await
			.unwrap();
	}

	// Now DeleteBucket should succeed
	let delete_result3 = ctx.client.delete_bucket().bucket(&bucket).send().await;
	assert!(
		delete_result3.is_ok(),
		"DeleteBucket should succeed after all versions are deleted"
	);
}
