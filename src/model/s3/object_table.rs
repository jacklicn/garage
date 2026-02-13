use serde::{Deserialize, Serialize};
use std::sync::Arc;

use garage_db as db;

use garage_util::data::*;

use garage_table::crdt::*;
use garage_table::replication::TableShardedReplication;
use garage_table::*;

use crate::index_counter::*;
use crate::s3::mpu_table::*;
use crate::s3::version_table::*;

pub const OBJECTS: &str = "objects";
pub const UNFINISHED_UPLOADS: &str = "unfinished_uploads";
pub const BYTES: &str = "bytes";

mod v08 {
	use garage_util::data::{Hash, Uuid};
	use serde::{Deserialize, Serialize};
	use std::collections::BTreeMap;

	/// An object
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub struct Object {
		/// The bucket in which the object is stored, used as partition key
		pub bucket_id: Uuid,

		/// The key at which the object is stored in its bucket, used as sorting key
		pub key: String,

		/// The list of currently stored versions of the object
		pub(super) versions: Vec<ObjectVersion>,
	}

	/// Information about a version of an object
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersion {
		/// Id of the version
		pub uuid: Uuid,
		/// Timestamp of when the object was created
		pub timestamp: u64,
		/// State of the version
		pub state: ObjectVersionState,
	}

	/// State of an object version
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectVersionState {
		/// The version is being received
		Uploading(ObjectVersionHeaders),
		/// The version is fully received
		Complete(ObjectVersionData),
		/// The version uploaded containded errors or the upload was explicitly aborted
		Aborted,
	}

	/// Data stored in object version
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectVersionData {
		/// The object was deleted, this Version is a tombstone to mark it as such
		DeleteMarker,
		/// The object is short, it's stored inlined
		Inline(ObjectVersionMeta, #[serde(with = "serde_bytes")] Vec<u8>),
		/// The object is not short, Hash of first block is stored here, next segments hashes are
		/// stored in the version table
		FirstBlock(ObjectVersionMeta, Hash),
	}

	/// Metadata about the object version
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersionMeta {
		/// Headers to send to the client
		pub headers: ObjectVersionHeaders,
		/// Size of the object
		pub size: u64,
		/// etag of the object
		pub etag: String,
	}

	/// Additional headers for an object
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersionHeaders {
		/// Content type of the object
		pub content_type: String,
		/// Any other http headers to send
		pub other: BTreeMap<String, String>,
	}

	impl garage_util::migrate::InitialFormat for Object {}
}

mod v09 {
	use garage_util::data::Uuid;
	use serde::{Deserialize, Serialize};

	use super::v08;

	pub use v08::{ObjectVersionData, ObjectVersionHeaders, ObjectVersionMeta};

	/// An object
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub struct Object {
		/// The bucket in which the object is stored, used as partition key
		pub bucket_id: Uuid,

		/// The key at which the object is stored in its bucket, used as sorting key
		pub key: String,

		/// The list of currently stored versions of the object
		pub(super) versions: Vec<ObjectVersion>,
	}

	/// Information about a version of an object
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersion {
		/// Id of the version
		pub uuid: Uuid,
		/// Timestamp of when the object was created
		pub timestamp: u64,
		/// State of the version
		pub state: ObjectVersionState,
	}

	/// State of an object version
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectVersionState {
		/// The version is being received
		Uploading {
			/// Indicates whether this is a multipart upload
			multipart: bool,
			/// Headers to be included in the final object
			headers: ObjectVersionHeaders,
		},
		/// The version is fully received
		Complete(ObjectVersionData),
		/// The version uploaded containded errors or the upload was explicitly aborted
		Aborted,
	}

	impl garage_util::migrate::Migrate for Object {
		const VERSION_MARKER: &'static [u8] = b"G09s3o";

		type Previous = v08::Object;

		fn migrate(old: v08::Object) -> Object {
			let versions = old
				.versions
				.into_iter()
				.map(|x| ObjectVersion {
					uuid: x.uuid,
					timestamp: x.timestamp,
					state: match x.state {
						v08::ObjectVersionState::Uploading(h) => ObjectVersionState::Uploading {
							multipart: false,
							headers: h,
						},
						v08::ObjectVersionState::Complete(d) => ObjectVersionState::Complete(d),
						v08::ObjectVersionState::Aborted => ObjectVersionState::Aborted,
					},
				})
				.collect();
			Object {
				bucket_id: old.bucket_id,
				key: old.key,
				versions,
			}
		}
	}
}

mod v010 {
	use garage_util::data::{Hash, Uuid};
	use serde::{Deserialize, Serialize};

	use super::v09;

	/// An object
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub struct Object {
		/// The bucket in which the object is stored, used as partition key
		pub bucket_id: Uuid,

		/// The key at which the object is stored in its bucket, used as sorting key
		pub key: String,

		/// The list of currently stored versions of the object
		pub(super) versions: Vec<ObjectVersion>,
	}

	/// Information about a version of an object
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersion {
		/// Id of the version
		pub uuid: Uuid,
		/// Timestamp of when the object was created
		pub timestamp: u64,
		/// State of the version
		pub state: ObjectVersionState,
	}

	/// State of an object version
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectVersionState {
		/// The version is being received
		Uploading {
			/// Indicates whether this is a multipart upload
			multipart: bool,
			/// Checksum algorithm to use
			checksum_algorithm: Option<ChecksumAlgorithm>,
			/// Encryption params + headers to be included in the final object
			encryption: ObjectVersionEncryption,
		},
		/// The version is fully received
		Complete(ObjectVersionData),
		/// The version uploaded containded errors or the upload was explicitly aborted
		Aborted,
	}

	/// Data stored in object version
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectVersionData {
		/// The object was deleted, this Version is a tombstone to mark it as such
		DeleteMarker,
		/// The object is short, it's stored inlined.
		/// It is never compressed. For encrypted objects, it is encrypted using
		/// AES256-GCM, like the encrypted headers.
		Inline(ObjectVersionMeta, #[serde(with = "serde_bytes")] Vec<u8>),
		/// The object is not short, Hash of first block is stored here, next segments hashes are
		/// stored in the version table
		FirstBlock(ObjectVersionMeta, Hash),
	}

	/// Metadata about the object version
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersionMeta {
		/// Size of the object. If object is encrypted/compressed,
		/// this is always the size of the unencrypted/uncompressed data
		pub size: u64,
		/// etag of the object
		pub etag: String,
		/// Encryption params + headers (encrypted or plaintext)
		pub encryption: ObjectVersionEncryption,
	}

	/// Encryption information + metadata
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectVersionEncryption {
		SseC {
			/// Encrypted serialized `ObjectVersionInner` struct.
			/// This is never compressed, just encrypted using AES256-GCM.
			#[serde(with = "serde_bytes")]
			inner: Vec<u8>,
			/// Whether data blocks are compressed in addition to being encrypted
			/// (compression happens before encryption, whereas for non-encrypted
			/// objects, compression is handled at the level of the block manager)
			compressed: bool,
			/// Whether the encryption uses an Object Encryption Key derived
			/// from the master SSE-C key, instead of the master SSE-C key itself.
			/// This is the case of objects created in Garage v2+.
			/// This field is kept for compatibility with Garage v2.0.0-beta1,
			/// which did not yet implement the v2 module below.
			#[serde(default)]
			use_oek: bool,
		},
		Plaintext {
			/// Plain-text headers
			inner: ObjectVersionMetaInner,
		},
	}

	/// Vector of headers, as tuples of the format (header name, header value)
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersionMetaInner {
		pub headers: HeaderList,
		pub checksum: Option<ChecksumValue>,
	}

	pub type HeaderList = Vec<(String, String)>;

	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Copy, Debug, Serialize, Deserialize)]
	pub enum ChecksumAlgorithm {
		Crc32,
		Crc32c,
		Crc64Nvme,
		Sha1,
		Sha256,
	}

	/// Checksum value for x-amz-checksum-algorithm
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Copy, Debug, Serialize, Deserialize)]
	pub enum ChecksumValue {
		Crc32(#[serde(with = "serde_bytes")] [u8; 4]),
		Crc32c(#[serde(with = "serde_bytes")] [u8; 4]),
		Crc64Nvme(#[serde(with = "serde_bytes")] [u8; 8]),
		Sha1(#[serde(with = "serde_bytes")] [u8; 20]),
		Sha256(#[serde(with = "serde_bytes")] [u8; 32]),
	}

	impl garage_util::migrate::Migrate for Object {
		const VERSION_MARKER: &'static [u8] = b"G010s3ob";

		type Previous = v09::Object;

		fn migrate(old: v09::Object) -> Object {
			Object {
				bucket_id: old.bucket_id,
				key: old.key,
				versions: old.versions.into_iter().map(migrate_version).collect(),
			}
		}
	}

	fn migrate_version(old: v09::ObjectVersion) -> ObjectVersion {
		ObjectVersion {
			uuid: old.uuid,
			timestamp: old.timestamp,
			state: match old.state {
				v09::ObjectVersionState::Uploading { multipart, headers } => {
					ObjectVersionState::Uploading {
						multipart,
						checksum_algorithm: None,
						encryption: migrate_headers(headers),
					}
				}
				v09::ObjectVersionState::Complete(d) => {
					ObjectVersionState::Complete(migrate_data(d))
				}
				v09::ObjectVersionState::Aborted => ObjectVersionState::Aborted,
			},
		}
	}

	fn migrate_data(old: v09::ObjectVersionData) -> ObjectVersionData {
		match old {
			v09::ObjectVersionData::DeleteMarker => ObjectVersionData::DeleteMarker,
			v09::ObjectVersionData::Inline(meta, data) => {
				ObjectVersionData::Inline(migrate_meta(meta), data)
			}
			v09::ObjectVersionData::FirstBlock(meta, fb) => {
				ObjectVersionData::FirstBlock(migrate_meta(meta), fb)
			}
		}
	}

	fn migrate_meta(old: v09::ObjectVersionMeta) -> ObjectVersionMeta {
		ObjectVersionMeta {
			size: old.size,
			etag: old.etag,
			encryption: migrate_headers(old.headers),
		}
	}

	fn migrate_headers(old: v09::ObjectVersionHeaders) -> ObjectVersionEncryption {
		use http::header::CONTENT_TYPE;

		let mut new_headers = Vec::with_capacity(old.other.len() + 1);
		if old.content_type != "blob" {
			new_headers.push((CONTENT_TYPE.as_str().to_string(), old.content_type));
		}
		for (name, value) in old.other.into_iter() {
			new_headers.push((name, value));
		}

		ObjectVersionEncryption::Plaintext {
			inner: ObjectVersionMetaInner {
				headers: new_headers,
				checksum: None,
			},
		}
	}

	// Since ObjectVersionMetaInner can now be serialized independently, for the
	// purpose of being encrypted, we need it to support migrations on its own
	// as well.
	impl garage_util::migrate::InitialFormat for ObjectVersionMetaInner {
		const VERSION_MARKER: &'static [u8] = b"G010s3om";
	}
}

mod v2 {
	use garage_util::data::{Hash, Uuid};
	use garage_util::migrate::Migrate;
	use serde::{Deserialize, Serialize};

	use super::v010;
	pub use v010::{ChecksumAlgorithm, ChecksumValue};

	/// Retention settings for a specific object version
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectRetention {
		pub mode: ObjectRetentionMode,
		/// Retain until timestamp in milliseconds
		pub retain_until: u64,
	}

	/// Object retention mode
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectRetentionMode {
		Governance,
		Compliance,
	}

	/// An object
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub struct Object {
		/// The bucket in which the object is stored, used as partition key
		pub bucket_id: Uuid,

		/// The key at which the object is stored in its bucket, used as sorting key
		pub key: String,

		/// The list of currently stored versions of the object
		pub(super) versions: Vec<ObjectVersion>,

		/// Watermark: the maximum `cmp_key` (timestamp, uuid) for which this entry
		/// has complete version knowledge. Versions with `cmp_key` <= this value
		/// that are absent from the versions list were deliberately deleted.
		/// This enables tombstone-free deletion propagation in the CRDT.
		#[serde(default, skip_serializing_if = "Option::is_none")]
		pub(super) versions_known_up_to: Option<(u64, Uuid)>,
	}

	/// Information about a version of an object
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersion {
		/// Id of the version
		pub uuid: Uuid,
		/// Timestamp of when the object was created
		pub timestamp: u64,
		/// State of the version
		pub state: ObjectVersionState,
		/// Object Lock: retention settings (per-version)
		#[serde(default)]
		pub retention: garage_table::crdt::Lww<Option<ObjectRetention>>,
		/// Object Lock: legal hold (per-version)
		#[serde(default)]
		pub legal_hold: garage_table::crdt::Lww<Option<bool>>,
		/// Whether this version was created when versioning was Unversioned or Suspended.
		/// Null versions have versionId="null" in S3 API responses, and only one null
		/// version per object key can exist (newer null versions replace older ones).
		#[serde(default)]
		pub is_null: bool,
	}

	/// State of an object version
	#[derive(PartialEq, Eq, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectVersionState {
		/// The version is being received
		Uploading {
			/// Indicates whether this is a multipart upload
			multipart: bool,
			/// Checksum algorithm and algorithm type to use
			checksum_algorithm: Option<(ChecksumAlgorithm, ChecksumType)>,
			/// Encryption params + headers to be included in the final object
			encryption: ObjectVersionEncryption,
		},
		/// The version is fully received
		Complete(ObjectVersionData),
		/// The version uploaded containded errors or the upload was explicitly aborted
		Aborted,
	}

	/// Data stored in object version
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectVersionData {
		/// The object was deleted, this Version is a tombstone to mark it as such
		DeleteMarker,
		/// The object is short, it's stored inlined.
		/// It is never compressed. For encrypted objects, it is encrypted using
		/// AES256-GCM, like the encrypted headers.
		Inline(ObjectVersionMeta, #[serde(with = "serde_bytes")] Vec<u8>),
		/// The object is not short, Hash of first block is stored here, next segments hashes are
		/// stored in the version table
		FirstBlock(ObjectVersionMeta, Hash),
	}

	/// Metadata about the object version
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersionMeta {
		/// Size of the object. If object is encrypted/compressed,
		/// this is always the size of the unencrypted/uncompressed data
		pub size: u64,
		/// etag of the object
		pub etag: String,
		/// Encryption params + headers (encrypted or plaintext)
		pub encryption: ObjectVersionEncryption,
	}

	/// Encryption information + metadata
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub enum ObjectVersionEncryption {
		SseC {
			/// Encrypted serialized `ObjectVersionInner` struct.
			/// This is never compressed, just encrypted using AES256-GCM.
			#[serde(with = "serde_bytes")]
			inner: Vec<u8>,
			/// Whether data blocks are compressed in addition to being encrypted
			/// (compression happens before encryption, whereas for non-encrypted
			/// objects, compression is handled at the level of the block manager)
			compressed: bool,
			/// Whether the encryption uses an Object Encryption Key derived
			/// from the master SSE-C key, instead of the master SSE-C key itself.
			/// This is the case of objects created in Garage v2+
			use_oek: bool,
		},
		Plaintext {
			/// Plain-text headers
			inner: ObjectVersionMetaInner,
		},
	}

	/// Vector of headers, as tuples of the format (header name, header value)
	/// Note: checksum can be Some(_) with `checksum_type` = None for objects that
	/// have been migrated from Garage version before v2.0, as the distinction between
	/// full-object and composite checksums was not implemented yet.
	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Debug, Serialize, Deserialize)]
	pub struct ObjectVersionMetaInner {
		pub headers: HeaderList,
		pub checksum: Option<ChecksumValue>,
		// checksum_type has to be stored separately, because when migrating
		// from older versions of Garage, we can't know the correct value in
		// ObjectVersionMetaInner::migrate (because it cannot take an argument
		// that says whether the object was multipart or not)
		pub checksum_type: Option<ChecksumType>,
	}

	pub type HeaderList = Vec<(String, String)>;

	#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Copy, Debug, Serialize, Deserialize)]
	pub enum ChecksumType {
		FullObject,
		Composite,
	}

	impl garage_util::migrate::Migrate for Object {
		const VERSION_MARKER: &'static [u8] = b"G2s3ob";

		type Previous = v010::Object;

		fn migrate(old: v010::Object) -> Object {
			Object {
				bucket_id: old.bucket_id,
				key: old.key,
				versions: old.versions.into_iter().map(migrate_version).collect(),
				versions_known_up_to: None,
			}
		}
	}

	fn migrate_version(old: v010::ObjectVersion) -> ObjectVersion {
		ObjectVersion {
			uuid: old.uuid,
			timestamp: old.timestamp,
			state: match old.state {
				v010::ObjectVersionState::Uploading {
					multipart,
					checksum_algorithm,
					encryption,
				} => ObjectVersionState::Uploading {
					multipart,
					checksum_algorithm: checksum_algorithm.map(|algo| match multipart {
						false => (algo, ChecksumType::FullObject),
						true => (algo, ChecksumType::Composite),
					}),
					encryption: migrate_encryption(encryption),
				},
				v010::ObjectVersionState::Complete(d) => {
					ObjectVersionState::Complete(migrate_data(d))
				}
				v010::ObjectVersionState::Aborted => ObjectVersionState::Aborted,
			},
			retention: garage_table::crdt::Lww::new(None),
			legal_hold: garage_table::crdt::Lww::new(None),
			// Migrated versions are treated as non-null (versioned) for safety.
			// This means existing versions from pre-versioning deployments will
			// have real version IDs, not "null".
			is_null: false,
		}
	}

	fn migrate_data(old: v010::ObjectVersionData) -> ObjectVersionData {
		match old {
			v010::ObjectVersionData::DeleteMarker => ObjectVersionData::DeleteMarker,
			v010::ObjectVersionData::Inline(meta, data) => {
				ObjectVersionData::Inline(migrate_meta(meta), data)
			}
			v010::ObjectVersionData::FirstBlock(meta, fb) => {
				ObjectVersionData::FirstBlock(migrate_meta(meta), fb)
			}
		}
	}

	fn migrate_meta(old: v010::ObjectVersionMeta) -> ObjectVersionMeta {
		ObjectVersionMeta {
			size: old.size,
			etag: old.etag,
			encryption: migrate_encryption(old.encryption),
		}
	}

	fn migrate_encryption(old: v010::ObjectVersionEncryption) -> ObjectVersionEncryption {
		match old {
			v010::ObjectVersionEncryption::SseC {
				inner,
				compressed,
				use_oek,
			} => ObjectVersionEncryption::SseC {
				inner,
				compressed,
				use_oek,
			},
			v010::ObjectVersionEncryption::Plaintext { inner } => {
				ObjectVersionEncryption::Plaintext {
					inner: ObjectVersionMetaInner::migrate(inner),
				}
			}
		}
	}

	impl Migrate for ObjectVersionMetaInner {
		const VERSION_MARKER: &'static [u8] = b"G2s3om";

		type Previous = v010::ObjectVersionMetaInner;

		fn migrate(old: v010::ObjectVersionMetaInner) -> ObjectVersionMetaInner {
			ObjectVersionMetaInner {
				headers: old.headers,
				checksum: old.checksum,
				checksum_type: None,
			}
		}
	}
}

pub use v2::*;

impl Object {
	/// Initialize an Object struct from parts
	pub fn new(bucket_id: Uuid, key: String, versions: Vec<ObjectVersion>) -> Self {
		let mut ret = Self {
			bucket_id,
			key,
			versions: vec![],
			versions_known_up_to: None,
		};
		for v in versions {
			ret.add_version(v)
				.expect("Twice the same ObjectVersion in Object constructor");
		}
		ret
	}

	/// Check if any version of the object is locked (has active retention or legal hold)
	pub fn is_any_version_locked(&self) -> bool {
		self.versions.iter().any(|v| v.is_locked())
	}

	/// Adds a version if it wasn't already present
	#[allow(clippy::result_unit_err)]
	pub fn add_version(&mut self, new: ObjectVersion) -> Result<(), ()> {
		match self
			.versions
			.binary_search_by(|v| v.cmp_key().cmp(&new.cmp_key()))
		{
			Err(i) => {
				self.versions.insert(i, new);
				Ok(())
			}
			Ok(_) => Err(()),
		}
	}

	/// Get a list of currently stored versions of `Object`
	pub fn versions(&self) -> &[ObjectVersion] {
		&self.versions[..]
	}
}

impl Crdt for ObjectVersionState {
	fn merge(&mut self, other: &Self) {
		use ObjectVersionState::*;
		match other {
			Aborted => {
				*self = Aborted;
			}
			Complete(b) => match self {
				Aborted => {}
				Complete(a) => {
					a.merge(b);
				}
				Uploading { .. } => {
					*self = Complete(b.clone());
				}
			},
			Uploading { .. } => {}
		}
	}
}

impl AutoCrdt for ObjectVersionData {
	const WARN_IF_DIFFERENT: bool = true;
}

impl ObjectVersion {
	fn cmp_key(&self) -> (u64, Uuid) {
		(self.timestamp, self.uuid)
	}

	/// Is the object version currently being uploaded
	///
	/// matches only multipart uploads if `check_multipart` is Some(true)
	/// matches only non-multipart uploads if `check_multipart` is Some(false)
	/// matches both if `check_multipart` is None
	pub fn is_uploading(&self, check_multipart: Option<bool>) -> bool {
		match &self.state {
			ObjectVersionState::Uploading { multipart, .. } => {
				check_multipart.map(|x| x == *multipart).unwrap_or(true)
			}
			_ => false,
		}
	}

	/// Is the object version completely received
	pub fn is_complete(&self) -> bool {
		matches!(self.state, ObjectVersionState::Complete(_))
	}

	/// Is the object version available (received and not a tombstone)
	pub fn is_data(&self) -> bool {
		match self.state {
			ObjectVersionState::Complete(ObjectVersionData::DeleteMarker) => false,
			ObjectVersionState::Complete(_) => true,
			_ => false,
		}
	}

	/// Check if this version is locked (has active retention or legal hold)
	pub fn is_locked(&self) -> bool {
		if let Some(true) = self.legal_hold.get() {
			return true;
		}
		if let Some(retention) = self.retention.get() {
			let now = garage_util::time::now_msec();
			if now < retention.retain_until {
				return true;
			}
		}
		false
	}
}

impl Entry<Uuid, String> for Object {
	fn partition_key(&self) -> &Uuid {
		&self.bucket_id
	}
	fn sort_key(&self) -> &String {
		&self.key
	}
	fn is_tombstone(&self) -> bool {
		self.versions.len() == 1
			&& self.versions[0].state
				== ObjectVersionState::Complete(ObjectVersionData::DeleteMarker)
	}
}

impl ChecksumValue {
	pub fn algorithm(&self) -> ChecksumAlgorithm {
		match self {
			ChecksumValue::Crc32(_) => ChecksumAlgorithm::Crc32,
			ChecksumValue::Crc32c(_) => ChecksumAlgorithm::Crc32c,
			ChecksumValue::Crc64Nvme(_) => ChecksumAlgorithm::Crc64Nvme,
			ChecksumValue::Sha1(_) => ChecksumAlgorithm::Sha1,
			ChecksumValue::Sha256(_) => ChecksumAlgorithm::Sha256,
		}
	}
}

impl Crdt for Object {
	fn merge(&mut self, other: &Self) {
		let self_wm = self.versions_known_up_to;
		let other_wm = other.versions_known_up_to;

		// Step 1: Merge versions from other into self.
		// If self's watermark covers a version that self doesn't have,
		// it means self already processed and deleted it — don't re-add.
		for other_v in other.versions.iter() {
			match self
				.versions
				.binary_search_by(|v| v.cmp_key().cmp(&other_v.cmp_key()))
			{
				Ok(i) => {
					self.versions[i].state.merge(&other_v.state);
					// Merge per-version lock fields
					self.versions[i].retention.merge(&other_v.retention);
					self.versions[i].legal_hold.merge(&other_v.legal_hold);
				}
				Err(i) => {
					if self_wm.is_some() && Some(other_v.cmp_key()) <= self_wm {
						// self knew about this version range but doesn't
						// have it — it was deleted, don't re-add
					} else {
						self.versions.insert(i, other_v.clone());
					}
				}
			}
		}

		// Step 2: Remove versions from self that other has deleted.
		// If other's watermark covers a version that other doesn't have,
		// it means other already processed and deleted it.
		if let Some(owm) = other_wm {
			self.versions.retain(|v| {
				v.cmp_key() > owm
					|| other
						.versions
						.binary_search_by(|ov| ov.cmp_key().cmp(&v.cmp_key()))
						.is_ok()
			});
		}

		// Step 3: Standard cleanup — remove Uploading/Aborted versions older
		// than the last Complete version (same as before).
		// Track whether we cleaned up any Aborted tombstones, so we can
		// preserve that knowledge in the watermark.
		let last_complete_key = self
			.versions
			.iter()
			.rev()
			.find(|v| v.is_complete())
			.map(|v| v.cmp_key());
		let mut max_cleaned_aborted: Option<(u64, Uuid)> = None;
		if let Some(last_key) = last_complete_key {
			self.versions.retain(|v| {
				if v.is_complete() || v.cmp_key() >= last_key {
					true
				} else {
					if v.state == ObjectVersionState::Aborted {
						max_cleaned_aborted = std::cmp::max(max_cleaned_aborted, Some(v.cmp_key()));
					}
					false
				}
			});
		}

		// Step 4: Update watermark.
		// Take the max of both input watermarks.
		// If we just cleaned up Aborted tombstones, advance the watermark
		// to the max cmp_key of those cleaned-up versions (not to the max
		// of all remaining versions, which would be too aggressive).
		let mut new_wm = std::cmp::max(self_wm, other_wm);
		if let Some(cleaned_key) = max_cleaned_aborted {
			new_wm = std::cmp::max(new_wm, Some(cleaned_key));
		}
		self.versions_known_up_to = new_wm;

		// Step 5: Prune null versions.
		// In S3, only one null version (created when versioning is Unversioned or
		// Suspended) can exist per object key. If there are multiple complete null
		// versions, keep only the most recent one and mark older ones as Aborted.
		// This implements AWS S3 behavior where new uploads in Suspended mode
		// overwrite the previous null version.
		let null_versions: Vec<(usize, (u64, Uuid))> = self
			.versions
			.iter()
			.enumerate()
			.filter(|(_, v)| v.is_null && v.is_complete())
			.map(|(i, v)| (i, v.cmp_key()))
			.collect();

		if null_versions.len() > 1 {
			// Find the most recent null version (max by cmp_key)
			let latest_null_key = null_versions.iter().map(|(_, k)| *k).max();
			if let Some(latest_key) = latest_null_key {
				for (idx, key) in &null_versions {
					if *key != latest_key {
						// Mark older null versions as Aborted
						self.versions[*idx].state = ObjectVersionState::Aborted;
					}
				}
			}
		}
	}
}

pub struct ObjectTable {
	pub version_table: Arc<Table<VersionTable, TableShardedReplication>>,
	pub mpu_table: Arc<Table<MultipartUploadTable, TableShardedReplication>>,
	pub object_counter_table: Arc<IndexCounter<Object>>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum ObjectFilter {
	/// Is the latest version data (not a delete marker)?
	/// Used for `ListObjects` to determine if an object should be shown.
	IsData,
	/// Does the object have any complete versions (data or delete markers)?
	/// Used for checking if a bucket is empty before deletion.
	/// Unlike `IsData`, this returns true even if only old non-current versions exist.
	HasAnyCompleteVersion,
	/// Is the object version currently being uploaded
	///
	/// matches only multipart uploads if `check_multipart` is Some(true)
	/// matches only non-multipart uploads if `check_multipart` is Some(false)
	/// matches both if `check_multipart` is None
	IsUploading { check_multipart: Option<bool> },
}

impl TableSchema for ObjectTable {
	const TABLE_NAME: &'static str = "object";

	type P = Uuid;
	type S = String;
	type E = Object;
	type Filter = ObjectFilter;

	fn updated(
		&self,
		tx: &mut db::Transaction,
		old: Option<&Self::E>,
		new: Option<&Self::E>,
	) -> db::TxOpResult<()> {
		// ---- Lock safety checks (per-version) ----
		// NOTE: These checks are for detecting race conditions only.
		// They must NOT abort the transaction, as doing so would cause
		// cluster inconsistency due to Garage's CRDT architecture where
		// nodes cannot coordinate whether to accept or reject updates.
		// The actual locking checks are performed at the API layer before
		// the write is issued (with quorum read -> validate -> quorum write flow).
		if let (Some(old_obj), Some(new_obj)) = (old, new) {
			for old_v in old_obj.versions.iter() {
				if !old_v.is_data() {
					continue;
				}

				let new_v = new_obj
					.versions
					.binary_search_by(|nv| nv.cmp_key().cmp(&old_v.cmp_key()))
					.ok()
					.map(|i| &new_obj.versions[i]);

				// Check A: Detect deletion of locked versions (possible race condition).
				// If this version is locked and is being deleted or aborted, log warning.
				if old_v.is_locked() {
					match new_v {
						None => {
							warn!(
								"Object lock violation detected (race condition): \
								locked version deleted for {:?}/{}",
								old_obj.bucket_id, old_obj.key
							);
						}
						Some(nv) if nv.state == ObjectVersionState::Aborted => {
							warn!(
								"Object lock violation detected (race condition): \
								locked version aborted for {:?}/{}",
								old_obj.bucket_id, old_obj.key
							);
						}
						_ => {}
					}
				}

				// Check B: Detect compliance retention weakening (possible race condition).
				// If old version has active compliance retention, log warning if new has no retention,
				// non-compliance mode, or shorter retain_until.
				if let Some(old_ret) = old_v.retention.get() {
					let now = garage_util::time::now_msec();
					if old_ret.mode == ObjectRetentionMode::Compliance && now < old_ret.retain_until
					{
						let new_ret = new_v.and_then(|nv| nv.retention.get().as_ref());
						match new_ret {
							None => {
								warn!(
									"Object lock violation detected (race condition): \
									compliance retention removed for {:?}/{}",
									old_obj.bucket_id, old_obj.key
								);
							}
							Some(nr) => {
								if nr.mode != ObjectRetentionMode::Compliance {
									warn!(
										"Object lock violation detected (race condition): \
										compliance retention mode changed for {:?}/{}",
										old_obj.bucket_id, old_obj.key
									);
								}
								if nr.retain_until < old_ret.retain_until {
									warn!(
										"Object lock violation detected (race condition): \
										compliance retention period shortened for {:?}/{}",
										old_obj.bucket_id, old_obj.key
									);
								}
							}
						}
					}
				}
			}
		}

		// 1. Count
		let counter_res = self.object_counter_table.count(tx, old, new);
		if let Err(e) = db::unabort(counter_res)? {
			error!(
				"Unable to update object counter: {}. Index values will be wrong!",
				e
			);
		}

		// 2. Enqueue propagation deletions to version table
		if let (Some(old_v), Some(new_v)) = (old, new) {
			for v in old_v.versions.iter() {
				let new_v_id = new_v
					.versions
					.binary_search_by(|nv| nv.cmp_key().cmp(&v.cmp_key()));

				// Propagate deletion of old versions to the Version table
				let delete_version = match new_v_id {
					Err(_) => true,
					Ok(i) => {
						new_v.versions[i].state == ObjectVersionState::Aborted
							&& v.state != ObjectVersionState::Aborted
					}
				};
				if delete_version {
					let deleted_version = Version::new(
						v.uuid,
						VersionBacklink::Object {
							bucket_id: old_v.bucket_id,
							key: old_v.key.clone(),
						},
						true,
					);
					let res = self.version_table.queue_insert(tx, &deleted_version);
					if let Err(e) = db::unabort(res)? {
						error!(
							"Unable to enqueue version deletion propagation: {}. A repair will be needed.",
							e
						);
					}
				}

				// After abortion or completion of multipart uploads, delete MPU table entry
				if matches!(
					v.state,
					ObjectVersionState::Uploading {
						multipart: true,
						..
					}
				) {
					let delete_mpu = match new_v_id {
						Err(_) => true,
						Ok(i) => !matches!(
							new_v.versions[i].state,
							ObjectVersionState::Uploading { .. }
						),
					};
					if delete_mpu {
						let deleted_mpu = MultipartUpload::new(
							v.uuid,
							v.timestamp,
							old_v.bucket_id,
							old_v.key.clone(),
							true,
						);
						let res = self.mpu_table.queue_insert(tx, &deleted_mpu);
						if let Err(e) = db::unabort(res)? {
							error!(
								"Unable to enqueue multipart upload deletion propagation: {}. A repair will be needed.",
								e
							);
						}
					}
				}
			}
		}

		Ok(())
	}

	fn matches_filter(entry: &Self::E, filter: &Self::Filter) -> bool {
		match filter {
			ObjectFilter::IsData => entry
				.versions
				.iter()
				.rev()
				.find(|v| v.is_complete())
				.is_some_and(|v| v.is_data()),
			ObjectFilter::HasAnyCompleteVersion => entry.versions.iter().any(|v| v.is_complete()),
			ObjectFilter::IsUploading { check_multipart } => entry
				.versions
				.iter()
				.any(|v| v.is_uploading(*check_multipart)),
		}
	}
}

impl CountedItem for Object {
	const COUNTER_TABLE_NAME: &'static str = "bucket_object_counter";

	// Partition key = bucket id
	type CP = Uuid;
	// Sort key = nothing
	type CS = EmptyKey;

	fn counter_partition_key(&self) -> &Uuid {
		&self.bucket_id
	}
	fn counter_sort_key(&self) -> &EmptyKey {
		&EmptyKey
	}

	fn counts(&self) -> Vec<(&'static str, i64)> {
		let versions = self.versions();
		let n_objects = if versions.iter().any(|v| v.is_data()) {
			1
		} else {
			0
		};
		let n_unfinished_uploads = versions.iter().filter(|v| v.is_uploading(None)).count();
		let n_bytes = versions
			.iter()
			.map(|v| match &v.state {
				ObjectVersionState::Complete(ObjectVersionData::Inline(meta, _))
				| ObjectVersionState::Complete(ObjectVersionData::FirstBlock(meta, _)) => meta.size,
				_ => 0,
			})
			.sum::<u64>();

		vec![
			(OBJECTS, n_objects),
			(UNFINISHED_UPLOADS, n_unfinished_uploads as i64),
			(BYTES, n_bytes as i64),
		]
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use garage_util::crdt::Crdt;

	fn make_complete_version(ts: u64, data: Vec<u8>) -> ObjectVersion {
		ObjectVersion {
			uuid: Default::default(),
			timestamp: ts,
			state: ObjectVersionState::Complete(ObjectVersionData::Inline(
				ObjectVersionMeta {
					size: data.len() as u64,
					etag: "something".to_string(),
					encryption: ObjectVersionEncryption::Plaintext {
						inner: ObjectVersionMetaInner {
							headers: Vec::new(),
							checksum: None,
							checksum_type: None,
						},
					},
				},
				data,
			)),
			retention: Default::default(),
			legal_hold: Default::default(),
			is_null: false,
		}
	}

	fn make_aborted_version(ts: u64) -> ObjectVersion {
		ObjectVersion {
			uuid: Default::default(),
			timestamp: ts,
			state: ObjectVersionState::Aborted,
			retention: Default::default(),
			legal_hold: Default::default(),
			is_null: false,
		}
	}

	/// Test that deleting a version propagates correctly across a 3-node
	/// cluster using the watermark mechanism, even when the deletion only
	/// reaches 2 out of 3 nodes initially.
	#[test]
	fn test_delete_version_propagates() {
		let initial_versions = vec![
			make_complete_version(1, vec![1]),
			make_complete_version(2, vec![2]),
		];
		let initial_state = Object::new(Default::default(), "key".to_string(), initial_versions);

		let delete_v1 = Object::new(
			Default::default(),
			"key".to_string(),
			vec![make_aborted_version(1)],
		);

		// Distribute state onto 3 nodes
		let mut node_1 = initial_state.clone();
		let mut node_2 = initial_state.clone();
		let mut node_3 = initial_state.clone();

		// Nodes 1 and 2 receive the deletion
		node_1.merge(&delete_v1);
		node_2.merge(&delete_v1);

		// Nodes 1 and 2 removed the version, node 3 still has it
		assert_eq!(node_1.versions.len(), 1);
		assert_eq!(node_2.versions.len(), 1);
		assert_eq!(node_3.versions.len(), 2);

		// The watermark was set on nodes 1 and 2
		assert!(node_1.versions_known_up_to.is_some());
		assert!(node_2.versions_known_up_to.is_some());

		// Node 3 receives the update from node 1 —
		// the deletion propagates via the watermark
		node_3.merge(&node_1);
		assert_eq!(node_3.versions.len(), 1);

		// And going the other way: no resurrection on node 1
		node_1.merge(&node_3);
		assert_eq!(node_1.versions.len(), 1);
	}

	/// Test that merging with an outdated node (that still has a deleted
	/// version) does not cause resurrection.
	#[test]
	fn test_no_resurrection_from_outdated_node() {
		let initial_versions = vec![
			make_complete_version(1, vec![1]),
			make_complete_version(2, vec![2]),
		];
		let initial_state = Object::new(Default::default(), "key".to_string(), initial_versions);

		let delete_v1 = Object::new(
			Default::default(),
			"key".to_string(),
			vec![make_aborted_version(1)],
		);

		let mut updated_node = initial_state.clone();
		let outdated_node = initial_state.clone();

		// updated_node processes the deletion
		updated_node.merge(&delete_v1);
		assert_eq!(updated_node.versions.len(), 1);

		// Merging with the outdated node must NOT bring back the deleted version
		updated_node.merge(&outdated_node);
		assert_eq!(updated_node.versions.len(), 1);
	}

	/// Test that concurrent deletions of different versions on different
	/// nodes converge correctly.
	#[test]
	fn test_concurrent_deletions_converge() {
		let initial_versions = vec![
			make_complete_version(1, vec![1]),
			make_complete_version(2, vec![2]),
			make_complete_version(3, vec![3]),
		];
		let initial_state = Object::new(Default::default(), "key".to_string(), initial_versions);

		let delete_v1 = Object::new(
			Default::default(),
			"key".to_string(),
			vec![make_aborted_version(1)],
		);
		let delete_v2 = Object::new(
			Default::default(),
			"key".to_string(),
			vec![make_aborted_version(2)],
		);

		// Node A deletes version 1, node B deletes version 2
		let mut node_a = initial_state.clone();
		let mut node_b = initial_state.clone();
		node_a.merge(&delete_v1);
		node_b.merge(&delete_v2);

		assert_eq!(node_a.versions.len(), 2); // versions 2 and 3
		assert_eq!(node_b.versions.len(), 2); // versions 1 and 3

		// Merge A into B and B into A — both should converge to just version 3
		let mut a_into_b = node_b.clone();
		a_into_b.merge(&node_a);

		let mut b_into_a = node_a.clone();
		b_into_a.merge(&node_b);

		assert_eq!(a_into_b.versions.len(), 1);
		assert_eq!(b_into_a.versions.len(), 1);
		assert!(a_into_b.versions[0].is_complete());
		assert_eq!(a_into_b.versions[0].timestamp, 3);

		// Commutative: same result regardless of merge order
		assert_eq!(a_into_b.versions, b_into_a.versions);
		assert_eq!(a_into_b.versions_known_up_to, b_into_a.versions_known_up_to);
	}

	/// Test that merge is idempotent for objects that have already been
	/// through a watermark-setting merge.
	#[test]
	fn test_merge_idempotent_after_watermark_set() {
		let initial_state = Object::new(
			Default::default(),
			"key".to_string(),
			vec![
				make_complete_version(1, vec![1]),
				make_complete_version(2, vec![2]),
			],
		);

		let delete_v1 = Object::new(
			Default::default(),
			"key".to_string(),
			vec![make_aborted_version(1)],
		);

		let mut obj = initial_state;
		obj.merge(&delete_v1);

		// After the merge, watermark is set
		let after_first_merge = obj.clone();

		// Merging with self should be idempotent
		obj.merge(&after_first_merge);
		assert_eq!(obj, after_first_merge);
	}

	/// Helper to create a version with a specific UUID
	fn make_version_with_uuid(ts: u64, uuid_byte: u8, data: Vec<u8>) -> ObjectVersion {
		let mut uuid_bytes = [0u8; 32];
		uuid_bytes[0] = uuid_byte;
		ObjectVersion {
			uuid: Uuid::from(uuid_bytes),
			timestamp: ts,
			state: ObjectVersionState::Complete(ObjectVersionData::Inline(
				ObjectVersionMeta {
					size: data.len() as u64,
					etag: "something".to_string(),
					encryption: ObjectVersionEncryption::Plaintext {
						inner: ObjectVersionMetaInner {
							headers: Vec::new(),
							checksum: None,
							checksum_type: None,
						},
					},
				},
				data,
			)),
			retention: Default::default(),
			legal_hold: Default::default(),
			is_null: false,
		}
	}

	fn make_aborted_version_with_uuid(ts: u64, uuid_byte: u8) -> ObjectVersion {
		let mut uuid_bytes = [0u8; 32];
		uuid_bytes[0] = uuid_byte;
		ObjectVersion {
			uuid: Uuid::from(uuid_bytes),
			timestamp: ts,
			state: ObjectVersionState::Aborted,
			retention: Default::default(),
			legal_hold: Default::default(),
			is_null: false,
		}
	}

	/// Test the scenario from arXiv:1210.3368 adapted to Garage:
	/// Concurrent uploads through different nodes combined with a delete
	/// can cause a successfully uploaded version to be silently discarded
	/// when the watermark advances past it.
	///
	/// Scenario:
	///   1. All nodes start with [v1(ts=100)]
	///   2. vA(ts=1000) uploaded through node 1 → reaches nodes {1, 2}
	///   3. vB(ts=1001) uploaded through node 3 (hasn't seen vA) → node 3 has [v1, vB]
	///   4. v1 deleted on node 3 → cleanup advances watermark to vB.cmp_key
	///   5. When vA arrives at node 3: vA.cmp_key < watermark → vA is LOST
	///
	/// This test demonstrates the bug: with a single-timestamp watermark,
	/// the system cannot distinguish "version was deleted" from "version
	/// hasn't arrived yet" when the watermark covers the version's cmp_key.
	#[test]
	fn test_concurrent_upload_delete_version_loss() {
		// UUID bytes: v1=1, vA=0xA, vB=0xB
		let v1 = make_version_with_uuid(100, 1, vec![1]);
		let va = make_version_with_uuid(1000, 0xA, b"upload-A".to_vec());
		let vb = make_version_with_uuid(1001, 0xB, b"upload-B".to_vec());

		// Initial state: all nodes have [v1]
		let initial = Object::new(Default::default(), "key".to_string(), vec![v1.clone()]);

		// Node 1: receives vA upload → [v1, vA]
		let mut node1 = initial.clone();
		let va_obj = Object::new(Default::default(), "key".to_string(), vec![va.clone()]);
		node1.merge(&va_obj);
		assert_eq!(node1.versions.len(), 2);

		// Node 3: receives vB upload → [v1, vB]
		let mut node3 = initial.clone();
		let vb_obj = Object::new(Default::default(), "key".to_string(), vec![vb.clone()]);
		node3.merge(&vb_obj);
		assert_eq!(node3.versions.len(), 2);

		// Node 3: delete v1 → [v1(Aborted), vB] → cleanup → [vB], wm=vB.cmp_key
		let del_v1 = Object::new(
			Default::default(),
			"key".to_string(),
			vec![make_aborted_version_with_uuid(100, 1)],
		);
		node3.merge(&del_v1);

		// After delete + cleanup: node 3 should have [vB] with watermark set
		assert_eq!(
			node3.versions.len(),
			1,
			"node3 should have 1 version after delete"
		);
		assert_eq!(
			node3.versions[0].timestamp, 1001,
			"surviving version should be vB"
		);
		assert!(
			node3.versions_known_up_to.is_some(),
			"watermark should be set"
		);

		// The critical merge: node 3 (with watermark) receives node 1's state
		// Node 1 has: [v1, vA], wm=None
		// Node 3 has: [vB], wm=(1001, UB)
		//
		// BUG: vA.cmp_key = (1000, 0xA) <= wm = (1001, 0xB)
		//      → vA is treated as "already deleted" and not added
		node3.merge(&node1);

		// Check: does node 3 have vA?
		let has_va = node3.versions.iter().any(|v| v.timestamp == 1000);
		let has_vb = node3.versions.iter().any(|v| v.timestamp == 1001);
		let has_v1 = node3.versions.iter().any(|v| v.timestamp == 100);

		assert!(!has_v1, "v1 must not be resurrected");
		assert!(has_vb, "vB must survive");
		assert!(
			has_va,
			"vA must survive — it was never deleted, but the watermark {:?} covers vA.cmp_key",
			node3.versions_known_up_to,
		);
	}

	/// Same scenario but merging in the other direction:
	/// node 1 merges with node 3's state.
	/// Node 1 has [v1, vA] wm=None, node 3 has [vB] wm=(1001, UB).
	/// vA should survive on node 1 even after merging with node 3.
	#[test]
	fn test_concurrent_upload_delete_other_direction() {
		let v1 = make_version_with_uuid(100, 1, vec![1]);
		let va = make_version_with_uuid(1000, 0xA, b"upload-A".to_vec());
		let vb = make_version_with_uuid(1001, 0xB, b"upload-B".to_vec());

		let initial = Object::new(Default::default(), "key".to_string(), vec![v1.clone()]);

		// Node 1: [v1, vA]
		let mut node1 = initial.clone();
		node1.merge(&Object::new(
			Default::default(),
			"key".to_string(),
			vec![va.clone()],
		));

		// Node 3: [v1, vB] → delete v1 → [vB], wm=vB.cmp_key
		let mut node3 = initial.clone();
		node3.merge(&Object::new(
			Default::default(),
			"key".to_string(),
			vec![vb.clone()],
		));
		node3.merge(&Object::new(
			Default::default(),
			"key".to_string(),
			vec![make_aborted_version_with_uuid(100, 1)],
		));

		// Merge: node 1 receives node 3's state
		// Node 1 has vA locally, so it should survive.
		// The watermark from node 3 should remove v1 (correct) but not vA.
		node1.merge(&node3);

		let has_v1 = node1.versions.iter().any(|v| v.timestamp == 100);
		let has_va = node1.versions.iter().any(|v| v.timestamp == 1000);
		let has_vb = node1.versions.iter().any(|v| v.timestamp == 1001);

		assert!(!has_v1, "v1 must not survive (was deleted)");
		assert!(has_vb, "vB must be present");

		assert!(
			has_va,
			"vA must survive on node 1 — it was never deleted, but other_wm {:?} removed it",
			node3.versions_known_up_to,
		);
	}

	/// Test that the watermark approach is associative:
	/// merge(merge(A, B), C) == merge(A, merge(B, C))
	#[test]
	fn test_merge_associative() {
		let versions = vec![
			make_complete_version(1, vec![1]),
			make_complete_version(2, vec![2]),
			make_complete_version(3, vec![3]),
		];
		let initial = Object::new(Default::default(), "key".to_string(), versions);

		let del_v1 = Object::new(
			Default::default(),
			"key".to_string(),
			vec![make_aborted_version(1)],
		);
		let del_v2 = Object::new(
			Default::default(),
			"key".to_string(),
			vec![make_aborted_version(2)],
		);

		// A deleted v1, B deleted v2, C has everything
		let mut a = initial.clone();
		a.merge(&del_v1);
		let mut b = initial.clone();
		b.merge(&del_v2);
		let c = initial.clone();

		// merge(merge(A, B), C)
		let mut ab = a.clone();
		ab.merge(&b);
		let mut abc_1 = ab;
		abc_1.merge(&c);

		// merge(A, merge(B, C))
		let mut bc = b.clone();
		bc.merge(&c);
		let mut abc_2 = a.clone();
		abc_2.merge(&bc);

		assert_eq!(abc_1.versions, abc_2.versions);
		assert_eq!(abc_1.versions_known_up_to, abc_2.versions_known_up_to);
	}
}
