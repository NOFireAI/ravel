//! ListObjectVersions, ListMultipartUploads and ListParts, over the signing,
//! retry and recording of [`super::list::ListClient`] (ADR-5559 decision 6).

use super::bucket_config::{self, ControlPlaneError, XmlElement};
use super::list::{ListClient, control_plane_error, listed_text};
use crate::inventory::{
    ListedDeleteMarker, ListedUpload, ListedVersion, UploadPage, UploadPartsPage, VersionPage,
};
use crate::{PageToken, StoreError};

/// Between the two markers of a page token. A key may hold a newline, so the id
/// comes first and the split is at the first separator.
const MARKER_SEPARATOR: char = '\n';

const LIST_VERSIONS: &str = "list object versions";
const LIST_UPLOADS: &str = "list multipart uploads";
const LIST_PARTS: &str = "list upload parts";

fn marker_token(key: &str, id: &str) -> PageToken {
    PageToken(format!("{id}{MARKER_SEPARATOR}{key}"))
}

fn split_marker(prefix: &str, token: &PageToken) -> Result<(String, String), StoreError> {
    token
        .0
        .split_once(MARKER_SEPARATOR)
        .map(|(id, key)| (key.to_string(), id.to_string()))
        .ok_or_else(|| StoreError::Permanent(format!("listing {prefix:?}: unreadable page token")))
}

fn pair(name: &str, value: impl Into<String>) -> (String, String) {
    (name.to_string(), value.into())
}

pub(crate) async fn list_versions(
    client: &ListClient,
    prefix: &str,
    page: Option<PageToken>,
    max_keys: usize,
) -> Result<VersionPage, StoreError> {
    let mut query = vec![
        pair("versions", ""),
        pair("prefix", prefix),
        pair("max-keys", max_keys.to_string()),
        pair("encoding-type", "url"),
    ];
    if let Some(token) = &page {
        let (key, version_id) = split_marker(prefix, token)?;
        query.push(pair("key-marker", key));
        query.push(pair("version-id-marker", version_id));
    }
    let body = client
        .fetch_optional(LIST_VERSIONS, prefix, None, &query)
        .await?;
    parse_versions(&body).map_err(|e| control_plane_error(LIST_VERSIONS, prefix, e))
}

pub(crate) async fn list_uploads(
    client: &ListClient,
    prefix: &str,
    page: Option<PageToken>,
    max_uploads: usize,
) -> Result<UploadPage, StoreError> {
    let mut query = vec![
        pair("uploads", ""),
        pair("prefix", prefix),
        pair("max-uploads", max_uploads.to_string()),
        pair("encoding-type", "url"),
    ];
    if let Some(token) = &page {
        let (key, upload_id) = split_marker(prefix, token)?;
        query.push(pair("key-marker", key));
        query.push(pair("upload-id-marker", upload_id));
    }
    let body = client
        .fetch_optional(LIST_UPLOADS, prefix, None, &query)
        .await?;
    parse_uploads(&body).map_err(|e| control_plane_error(LIST_UPLOADS, prefix, e))
}

pub(crate) async fn list_upload_parts(
    client: &ListClient,
    key: &str,
    upload_id: &str,
    page: Option<PageToken>,
    max_parts: usize,
) -> Result<UploadPartsPage, StoreError> {
    let mut query = vec![
        pair("uploadId", upload_id),
        pair("max-parts", max_parts.to_string()),
    ];
    if let Some(PageToken(marker)) = &page {
        query.push(pair("part-number-marker", marker.clone()));
    }
    let body = client
        .fetch_optional(LIST_PARTS, key, Some(key), &query)
        .await?;
    parse_parts(&body).map_err(|e| control_plane_error(LIST_PARTS, key, e))
}

fn missing(what: &str) -> ControlPlaneError {
    ControlPlaneError::Parse(format!("the listing carries no {what}"))
}

fn text_of(element: &XmlElement, name: &str) -> Result<Option<String>, ControlPlaneError> {
    Ok(element
        .single(name)?
        .map(|child| child.value().to_string())
        .filter(|value| !value.is_empty()))
}

fn required(element: &XmlElement, name: &str) -> Result<String, ControlPlaneError> {
    text_of(element, name)?.ok_or_else(|| missing(name))
}

fn size_of(element: &XmlElement) -> Result<u64, ControlPlaneError> {
    required(element, "Size")?
        .parse()
        .map_err(|_| ControlPlaneError::Parse("a listed Size is not a number".to_string()))
}

fn time_of(element: &XmlElement, name: &str) -> Result<Option<i64>, ControlPlaneError> {
    Ok(text_of(element, name)?
        .and_then(|value| bucket_config::parse_iso8601(&value))
        .map(|(secs, nanos)| {
            secs.saturating_mul(1000)
                .saturating_add(i64::from(nanos / 1_000_000))
        }))
}

/// Whether the response url-encodes its keys. An encoding other than `url` is
/// refused rather than read as literal text.
fn url_encoded(root: &XmlElement) -> Result<bool, ControlPlaneError> {
    match text_of(root, "EncodingType")? {
        None => Ok(false),
        Some(name) if name.eq_ignore_ascii_case("url") => Ok(true),
        Some(name) => Err(ControlPlaneError::Parse(format!(
            "unknown EncodingType {name:?}"
        ))),
    }
}

/// The raw text of a key: keys keep surrounding whitespace, so this does not
/// go through [`XmlElement::value`].
fn key_of(element: &XmlElement, encoded: bool) -> Result<String, ControlPlaneError> {
    match element.single("Key")? {
        Some(key) => Ok(listed_text(&key.text, encoded)),
        None => Err(missing("Key")),
    }
}

fn is_truncated(root: &XmlElement) -> Result<bool, ControlPlaneError> {
    match root.single("IsTruncated")? {
        Some(element) => bucket_config::parse_bool(element),
        None => Err(missing("IsTruncated")),
    }
}

/// The token for the page after a truncated one. A truncated response without
/// its markers is an error: ending there would report a partial listing as a
/// whole one.
fn next_markers(
    root: &XmlElement,
    encoded: bool,
    id_marker: &str,
) -> Result<Option<PageToken>, ControlPlaneError> {
    if !is_truncated(root)? {
        return Ok(None);
    }
    let key = root
        .single("NextKeyMarker")?
        .map(|element| listed_text(&element.text, encoded))
        .ok_or_else(|| missing("NextKeyMarker in a truncated page"))?;
    let id = required(root, id_marker)?;
    Ok(Some(marker_token(&key, &id)))
}

pub(crate) fn parse_versions(body: &[u8]) -> Result<VersionPage, ControlPlaneError> {
    let root = bucket_config::parse_document(body, "ListVersionsResult")?;
    let encoded = url_encoded(&root)?;
    let mut versions = Vec::new();
    for entry in root.children_named("Version") {
        versions.push(ListedVersion {
            key: key_of(entry, encoded)?,
            version_id: required(entry, "VersionId")?,
            is_latest: match entry.single("IsLatest")? {
                Some(element) => bucket_config::parse_bool(element)?,
                None => return Err(missing("IsLatest")),
            },
            size: size_of(entry)?,
            storage_class: text_of(entry, "StorageClass")?,
            last_modified_unix_ms: time_of(entry, "LastModified")?,
        });
    }
    let mut delete_markers = Vec::new();
    for entry in root.children_named("DeleteMarker") {
        delete_markers.push(ListedDeleteMarker {
            key: key_of(entry, encoded)?,
            version_id: required(entry, "VersionId")?,
        });
    }
    Ok(VersionPage {
        versions,
        delete_markers,
        next: next_markers(&root, encoded, "NextVersionIdMarker")?,
    })
}

pub(crate) fn parse_uploads(body: &[u8]) -> Result<UploadPage, ControlPlaneError> {
    let root = bucket_config::parse_document(body, "ListMultipartUploadsResult")?;
    let encoded = url_encoded(&root)?;
    let mut uploads = Vec::new();
    for entry in root.children_named("Upload") {
        uploads.push(ListedUpload {
            key: key_of(entry, encoded)?,
            upload_id: required(entry, "UploadId")?,
            storage_class: text_of(entry, "StorageClass")?,
            initiated_unix_ms: time_of(entry, "Initiated")?,
        });
    }
    Ok(UploadPage {
        uploads,
        next: next_markers(&root, encoded, "NextUploadIdMarker")?,
    })
}

pub(crate) fn parse_parts(body: &[u8]) -> Result<UploadPartsPage, ControlPlaneError> {
    let root = bucket_config::parse_document(body, "ListPartsResult")?;
    let mut page = UploadPartsPage {
        parts: 0,
        bytes: 0,
        next: None,
    };
    for part in root.children_named("Part") {
        page.parts += 1;
        page.bytes = page.bytes.saturating_add(size_of(part)?);
    }
    if is_truncated(&root)? {
        page.next = Some(PageToken(required(&root, "NextPartNumberMarker")?));
    }
    Ok(page)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
