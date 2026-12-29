//! What the inventory listings return (ADR-5559 decision 6).
//!
//! [`ObjectStoreBackend::list_objects`](crate::ObjectStoreBackend::list_objects),
//! [`list_versions`](crate::ObjectStoreBackend::list_versions),
//! [`list_uploads`](crate::ObjectStoreBackend::list_uploads) and
//! [`list_upload_parts`](crate::ObjectStoreBackend::list_upload_parts) are for
//! an inventory of bytes at rest. Their keys are the raw keys of the store and
//! are not classified as addressable or not.

use crate::{ListPage, PageToken};

/// One current object, as an inventory counts it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub size: u64,
    /// The storage class as the store spells it, `None` when the listing gives
    /// none.
    pub storage_class: Option<String>,
    pub last_modified_unix_ms: i64,
}

/// One page of [`ListedObject`]s in key order, the ones no operation can
/// address included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectPage {
    pub objects: Vec<ListedObject>,
    pub next: Option<PageToken>,
}

impl From<ListPage> for ObjectPage {
    /// The same entries without a storage class, which a [`ListPage`] does not
    /// carry.
    fn from(page: ListPage) -> Self {
        let addressable = page
            .objects
            .into_iter()
            .map(|meta| (meta.key, meta.size, meta.last_modified_unix_ms));
        let unaddressable = page
            .unaddressable
            .into_iter()
            .map(|skipped| (skipped.key, skipped.size, skipped.last_modified_unix_ms));
        let mut objects: Vec<ListedObject> = addressable
            .chain(unaddressable)
            .map(|(key, size, last_modified_unix_ms)| ListedObject {
                key,
                size,
                storage_class: None,
                last_modified_unix_ms,
            })
            .collect();
        // Stable, so two entries of one key keep the order they came in.
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        ObjectPage {
            objects,
            next: page.next,
        }
    }
}

/// One stored version of an object. Delete markers are not versions: they are
/// in [`VersionPage::delete_markers`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedVersion {
    pub key: String,
    pub version_id: String,
    /// Whether this is the version a plain `get` of the key returns.
    pub is_latest: bool,
    pub size: u64,
    /// The storage class as the store spells it, `None` when the listing gives
    /// none.
    pub storage_class: Option<String>,
    /// `None` when the listing gives no readable time.
    pub last_modified_unix_ms: Option<i64>,
}

/// A delete marker: a version entry that hides the key and holds no object
/// bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedDeleteMarker {
    pub key: String,
    pub version_id: String,
}

/// One page of [`ListedVersion`]s, in the order the store lists them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionPage {
    pub versions: Vec<ListedVersion>,
    /// Delete markers the page listed, in the order the store lists them.
    pub delete_markers: Vec<ListedDeleteMarker>,
    pub next: Option<PageToken>,
}

/// One multipart upload that was started and neither completed nor aborted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedUpload {
    /// The key the upload would publish.
    pub key: String,
    pub upload_id: String,
    pub storage_class: Option<String>,
    /// When the upload was started; `None` when the listing gives no readable
    /// time.
    pub initiated_unix_ms: Option<i64>,
}

/// One page of [`ListedUpload`]s, in the order the store lists them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadPage {
    pub uploads: Vec<ListedUpload>,
    pub next: Option<PageToken>,
}

/// One page of the parts stored for one upload, summed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadPartsPage {
    pub parts: u64,
    pub bytes: u64,
    pub next: Option<PageToken>,
}
