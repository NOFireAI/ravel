//! Google Cloud Storage backend (ADR-3456): [`GcsStore`], a read-write
//! [`ObjectStoreBackend`] over `object_store`'s `GoogleCloudStorage` client,
//! which speaks the GCS XML API, with a JSON API listing client of its own.
//!
//! # The version token is the generation
//!
//! GCS assigns every write of an object name a new *generation*, a decimal
//! integer it does not reuse for that name. [`Version`] on every path
//! (`put`, `get`, `head`, `pin_of` and listing entries) is that generation as
//! a decimal string. The ETag is not a token here: for a single-request upload
//! it is the MD5 of the content, so an identical rewrite keeps the ETag while
//! moving the generation, and a CAS against the ETag would let a writer that
//! read the first state overwrite the second.
//!
//! - `CreateIfAbsent` is `object_store`'s `PutMode::Create`, which sends
//!   `x-goog-if-generation-match: 0`. A 412 is [`StoreError::AlreadyExists`].
//! - `CasVersion(v)` is `PutMode::Update` carrying `v` as its version, which
//!   sends `x-goog-if-generation-match: v`. A 412 is
//!   [`StoreError::PreconditionFailed`]. `v` must be a positive decimal with
//!   no leading zero and no sign, at most `i64::MAX`; anything else (`0`,
//!   `012`, `+1`, an empty, non-numeric or larger token) is refused with
//!   [`StoreError::Permanent`] before a request is sent. GCS issues no
//!   generation 0, and `x-goog-if-generation-match: 0` means
//!   create-if-absent, so a CAS on `0` would otherwise create an absent key.
//! - `Overwrite` sends no precondition.
//!
//! The tests below pin each header on the wire against the in-process fake
//! endpoint in [`fake`].
//!
//! # Pinned reads
//!
//! A [`Pin`] from this store carries the ETag and the generation. A pinned
//! read sends the ETag as `If-Match` and the generation as the `generation`
//! query parameter, which selects that generation (the [`Pin`] contract: the
//! version is a selector, not a precondition). GCS decides the selector
//! before the ETag: a generation the bucket no longer keeps, or a key that
//! does not exist, is [`StoreError::NotFound`] whatever the ETag; a live
//! generation with another ETag is [`StoreError::PreconditionFailed`].
//!
//! # Listing
//!
//! Listing does not go through `object_store`. The `list` module sends the
//! JSON API's `objects.list`. `maxResults` is [`GcsConfig::list_page_size`]
//! for `list` and `list_after`, and 1000, the wire maximum, for a
//! `list_delimited` drain, as on S3. The contract suite's delimited probes
//! therefore each run in one response, and the multi-response delimited drain
//! is covered only by the `list` module's `Script` unit tests. The prefix and
//! the resume point are sent as raw names (the resume as `startOffset`, which
//! is inclusive, so the start name itself is dropped). A call follows the
//! service's opaque `nextPageToken` until it holds a page of names, with one
//! exception: a response from which the start name was dropped and that
//! leaves at least one name ends the call, and its names, one short of the
//! page size when the response was full, are returned with a page token
//! instead of a second request filling the page. At a page size above 1 and
//! against responses that are each full, every call is therefore one request;
//! at page size 1 a resumed response holds only the start name, so a resumed
//! call is two. Up to 16 responses in a row that leave no name are followed
//! ([`StoreError::ListPageCeiling`] past that), and a repeated
//! `nextPageToken` fails the call ([`StoreError::ListRepeatedToken`]). The
//! [`PageToken`] handed back between calls is the raw last name, as on S3.
//! Listed names go to [`crate::classify_objects`] and
//! [`crate::classify_prefixes`] as received, so a name this store cannot
//! address is reported in [`ListPage::unaddressable`] rather than failing the
//! page. Each listed version is the item's `generation`; an item without a
//! positive decimal one fails the call. Each listed ETag is the quoted hex of
//! the item's `md5Hash`, which is the ETag `head` reports for such an object.
//! An object without an MD5 is a composite, which the item's `componentCount`
//! marks; `head` reports its ETag as a dash followed by the JSON API's `etag`,
//! quoted, and the listing reports the same value. An item with neither
//! `md5Hash` nor `componentCount` fails the call, naming the key, since the
//! ETag `head` would report for it is unknown. Responses carry only the
//! fields these need (the `fields` parameter).
//!
//! A listing of a bucket that does not exist is [`StoreError::Permanent`]; a
//! `head` is [`StoreError::NotFound`], as on S3.
//!
//! # Instrumentation
//!
//! The client sends through the S3 adapter's connector
//! ([`crate::s3`]'s `connector` module), installed with
//! `GoogleCloudStorageBuilder::with_http_connector`. It counts every HTTP
//! attempt, retries and a multipart upload's requests included, into the
//! [`StoreMetrics`] this store was built with, and records each response's `Date` header, which
//! [`ObjectStoreBackend::observed_store_time_ns`] reports. The listing client
//! sends through the same connector, around a reqwest client of its own that
//! follows no redirect. The data-plane client sends its credential requests
//! through the connector too; only requests to the store's own host (Google's
//! endpoint, or [`GcsConfig::base_url`]'s) are counted and read for a `Date`.
//!
//! # Multipart upload
//!
//! `multipart: true`, which `--mode maintain` requires (ADR-3456, amendment
//! for #3802). [`ObjectStoreBackend::put_multipart`] opens an XML API
//! multipart upload through `object_store`'s GCS client (`POST ?uploads`,
//! `PUT ?partNumber=N&uploadId=X` per part, `POST ?uploadId=X` with a
//! `CompleteMultipartUpload` body, `DELETE ?uploadId=X` to abort) and drives
//! it with the S3 adapter's handle, so the part-sequence rules, the poisoning
//! and the checksum pre-flight are the S3 code. `complete` returns the
//! generation from `x-goog-generation` as the version, as `put` does. Its
//! requests are attempts under `put`, as on S3, and add no `calls`: a
//! multipart upload is a handle, not a call.
//!
//! Google documents no MD5 for an object an XML multipart upload completed,
//! and whether its listing item carries `componentCount` is not verified. An
//! item with neither fails the listing call (above), so a listing over such an
//! object is unproven on real GCS. The real-bucket contract lane deletes its
//! multipart objects before it lists, so it does not answer this; #3805 tracks
//! a probe that does. The fake serves one with neither.
//!
//! # What this backend does not do
//!
//! No upload checksum (`upload_checksum: false`; a caller's CRC32C is checked
//! against the buffer before the request and not sent, on a part as on a
//! `put`), and no bucket-protection probes.
//! A full-object read is one GET, not split into ranges, so it has to finish
//! inside [`GcsConfig::request_timeout`]. Every full-object read is counted by
//! [`GcsStore::get_unverified`], since no stored checksum is checked.
//!
//! # Credentials
//!
//! Application Default Credentials only (ADR-3456 decision 2): the key file
//! `GOOGLE_APPLICATION_CREDENTIALS` names when it is set, otherwise
//! `object_store`'s own lookup (the gcloud well-known file, then the metadata
//! server). No credential passes through [`GcsConfig`]. The listing client
//! takes its bearer token from the data-plane client's credential provider
//! (`GoogleCloudStorage::credentials`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use object_store::client::HttpConnector;
use object_store::gcp::{
    GcpCredential, GcpCredentialProvider, GoogleCloudStorage, GoogleCloudStorageBuilder,
};
use object_store::{
    ClientOptions, GetOptions as OsGetOptions, GetRange as OsGetRange, ObjectStore, ObjectStoreExt,
    PutMode as OsPutMode, PutOptions as OsPutOptions, PutPayload, RetryConfig,
    StaticCredentialProvider, UpdateVersion,
};

use crate::instrument::{StoreMetrics, StoreOp};
use crate::s3::connector::{self, ObservedStoreTime, S3HttpConnector};
use crate::s3::{
    LIST_PAGE_SIZE, S3HttpConfig, S3MultipartUpload, list_http_client, map_error_common,
    map_get_error, path_of, preflight_checksum,
};
use crate::{
    Capabilities, DelimitedList, Etag, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, Pin, PinnedRead, PutMode, PutOptions, PutOutcome, StoreError,
    Version,
};

#[cfg(any(test, feature = "test-support"))]
pub mod fake;

mod list;
use list::GcsListClient;

/// The environment variable naming an Application Default Credentials key
/// file. `object_store`'s `GoogleCloudStorageBuilder::new` does not read it,
/// so [`GcsStore`] passes it on.
const ADC_KEY_FILE_ENV: &str = "GOOGLE_APPLICATION_CREDENTIALS";

/// The authority of `object_store`'s default GCS base URL.
const GCS_AUTHORITY: &str = "storage.googleapis.com";

/// `object_store`'s default GCS base URL, which the listing client uses too.
/// Used when [`GcsConfig::base_url`] is `None`.
pub const GCS_BASE_URL: &str = "https://storage.googleapis.com";

/// HEAD-and-stamp rounds one `head` makes before one more HEAD decides
/// between `NotFound` (deleted) and reporting the object as changing too fast
/// to read.
const HEAD_STAMP_ATTEMPTS: usize = 3;

/// How to reach one GCS bucket.
#[derive(Debug, Clone)]
pub struct GcsConfig {
    pub bucket: String,
    /// Replaces `https://storage.googleapis.com`. For a test endpoint only.
    pub base_url: Option<String>,
    /// Allow a plain-HTTP `base_url`. Refused without `base_url`.
    pub allow_http: bool,
    /// Look up no credentials: data-plane requests carry a fixed placeholder
    /// bearer token and listing requests none. Refused without `base_url`.
    /// Test builds only (the `test-support` feature).
    #[cfg(any(test, feature = "test-support"))]
    pub skip_signature: bool,
    /// Keys per [`ObjectStoreBackend::list`] page.
    pub list_page_size: usize,
    /// Whole-request timeout, the response body included.
    pub request_timeout: Duration,
    pub connect_timeout: Duration,
    /// `None` keeps `object_store`'s retry defaults.
    pub(crate) retry: Option<RetryConfig>,
}

impl GcsConfig {
    /// The bucket on Google's endpoint, with the S3 adapter's page size and
    /// timeouts (20 s per request, 3 s to connect).
    pub fn new(bucket: impl Into<String>) -> Self {
        let http = S3HttpConfig::default();
        GcsConfig {
            bucket: bucket.into(),
            base_url: None,
            allow_http: false,
            #[cfg(any(test, feature = "test-support"))]
            skip_signature: false,
            list_page_size: LIST_PAGE_SIZE,
            request_timeout: http.request_timeout,
            connect_timeout: http.connect_timeout,
            retry: None,
        }
    }

    pub(crate) fn validate(&self) -> Result<(), StoreError> {
        if self.bucket.is_empty() {
            return Err(StoreError::Permanent("GCS bucket name is empty".into()));
        }
        if self.base_url.is_none() && self.allow_http {
            return Err(StoreError::Permanent(
                "GCS allow_http is only valid with a base_url".into(),
            ));
        }
        if self.base_url.is_none() && self.skip_signature() {
            return Err(StoreError::Permanent(
                "GCS skip_signature is only valid with a base_url".into(),
            ));
        }
        if self.list_page_size == 0 {
            return Err(StoreError::Permanent(
                "GCS list page size must be at least 1".into(),
            ));
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    fn skip_signature(&self) -> bool {
        self.skip_signature
    }

    #[cfg(not(any(test, feature = "test-support")))]
    fn skip_signature(&self) -> bool {
        false
    }
}

/// GCS backend implementing [`ObjectStoreBackend`]. See the module docs.
#[derive(Debug)]
pub struct GcsStore {
    store: GoogleCloudStorage,
    lister: GcsListClient,
    store_time: Arc<ObservedStoreTime>,
    get_unverified: AtomicU64,
    /// Where `ravel_store_get_unverified_total` is also recorded (shared with
    /// [`S3Store`](crate::s3::S3Store)'s own counter), so a caller scraping
    /// the registry sees GCS's unverified reads too, not just this store's
    /// private [`GcsStore::get_unverified`] accessor.
    metrics: Arc<StoreMetrics>,
}

impl GcsStore {
    /// A store whose attempts are counted into a private [`StoreMetrics`].
    pub fn new(config: GcsConfig) -> Result<Self, StoreError> {
        Self::with_metrics(config, Arc::default())
    }

    /// A store whose HTTP attempts, retries included, are counted into
    /// `metrics`, the registry `ravel_store_attempts_total` is rendered from.
    pub fn with_metrics(config: GcsConfig, metrics: Arc<StoreMetrics>) -> Result<Self, StoreError> {
        config.validate()?;
        let store_time: Arc<ObservedStoreTime> = Arc::default();
        let authority = store_authority(config.base_url.as_deref())?;
        let store = data_client(
            &config,
            S3HttpConnector::new(Arc::clone(&metrics), Arc::clone(&store_time))
                .only_for_authority(authority.clone()),
        )?;
        let lister = list_client(
            &config,
            Arc::clone(&metrics),
            Arc::clone(&store_time),
            authority,
            (!config.skip_signature()).then(|| Arc::clone(store.credentials())),
        )?;
        Ok(GcsStore {
            store,
            lister,
            store_time,
            get_unverified: AtomicU64::new(0),
            metrics,
        })
    }

    /// Store `data` under exactly `name` through the JSON API's media upload,
    /// with this store's credentials: a name the `object_store` adapter would
    /// rewrite, as another writer to the bucket could create.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn upload_foreign(&self, name: &str, data: Bytes) -> Result<(), StoreError> {
        self.lister.upload_media(name, data).await
    }

    /// Delete exactly `name` through the JSON API, with this store's
    /// credentials.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn delete_foreign(&self, name: &str) -> Result<(), StoreError> {
        self.lister.delete_object(name).await
    }

    /// Full-object reads served without a stored-checksum check: every one,
    /// since this backend sends and reads no upload checksum (ADR-3456
    /// decision 1).
    pub fn get_unverified(&self) -> u64 {
        self.get_unverified.load(Ordering::Relaxed)
    }

    /// Every read is one GET, its body included: a continuation of a body that
    /// was cut is a retry of it.
    async fn get_inner(
        &self,
        key: &str,
        range: GetRange,
        pin: Option<&Pin>,
    ) -> Result<PinnedRead, StoreError> {
        connector::one_request(self.send_get(key, range, pin)).await
    }

    async fn send_get(
        &self,
        key: &str,
        range: GetRange,
        pin: Option<&Pin>,
    ) -> Result<PinnedRead, StoreError> {
        let path = path_of(key)?;
        let os_range = match range {
            GetRange::Full => None,
            GetRange::Range(start, end) => {
                if start >= end {
                    return Err(StoreError::InvalidRange(format!(
                        "empty or inverted range [{start}, {end})"
                    )));
                }
                Some(OsGetRange::Bounded(start..end))
            }
            GetRange::Suffix(0) => {
                return Err(StoreError::InvalidRange("zero-length suffix".into()));
            }
            GetRange::Suffix(n) => Some(OsGetRange::Suffix(n)),
        };
        let full = os_range.is_none();
        let result = self
            .store
            .get_opts(
                &path,
                OsGetOptions {
                    range: os_range,
                    if_match: pin.map(|pin| pin.etag.clone()),
                    version: pin.and_then(|pin| pin.version.clone()),
                    ..Default::default()
                },
            )
            .await
            .map_err(map_get_error)?;
        // `get_opts` resolves on the response headers; the body is read below.
        crate::get_latency::mark_first_byte();
        let etag = etag_of(key, result.meta.e_tag.clone())?;
        let generation = generation_of(key, result.meta.version.clone())?;
        let total_size = result.meta.size;
        let data = result.bytes().await.map_err(map_error_common)?;
        if full {
            self.get_unverified.fetch_add(1, Ordering::Relaxed);
            self.metrics.record_get_unverified();
        }
        Ok(PinnedRead {
            outcome: GetOutcome {
                data,
                etag: Etag(etag.clone()),
                version: Version(generation.clone()),
                total_size,
            },
            pin: Pin::from_store(etag, Some(generation)),
        })
    }

    /// One XML HEAD, then one JSON `objects.get` for the HEAD's generation
    /// with `fields=timeCreated`: the XML API's `Last-Modified` is the
    /// update time, which a metadata patch moves, so the stamp is read from
    /// the JSON API as a listing's is. A generation replaced between the two
    /// requests repeats both, at most [`HEAD_STAMP_ATTEMPTS`] times. A
    /// JSON 404 is either a replacement or a delete, so after the last round
    /// one more HEAD tells them apart: a deleted object is `NotFound` on
    /// every round.
    async fn head_inner(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        let path = path_of(key)?;
        for _ in 0..HEAD_STAMP_ATTEMPTS {
            let meta = connector::one_request(self.store.head(&path))
                .await
                .map_err(map_error_common)?;
            let name = meta.location.to_string();
            let etag = etag_of(key, meta.e_tag)?;
            let generation = generation_of(key, meta.version)?;
            let last_modified_unix_ms = match self.lister.time_created_ms(&name, &generation).await
            {
                Ok(ms) => ms,
                Err(StoreError::NotFound) => continue,
                Err(e) => return Err(e),
            };
            let pin = Pin::from_store(etag.clone(), Some(generation.clone()));
            return Ok((
                ObjectMeta {
                    key: name,
                    size: meta.size,
                    etag: Etag(etag),
                    version: Version(generation),
                    last_modified_unix_ms,
                },
                pin,
            ));
        }
        connector::one_request(self.store.head(&path))
            .await
            .map_err(map_error_common)?;
        Err(StoreError::Transient(format!(
            "head {key:?}: the object was replaced between its HEAD and its creation-time read \
             {HEAD_STAMP_ATTEMPTS} times"
        )))
    }
}

/// `object_store`'s client for the object requests of `config`, which sends
/// through `connector`.
pub(crate) fn data_client(
    config: &GcsConfig,
    connector: impl HttpConnector,
) -> Result<GoogleCloudStorage, StoreError> {
    let options = ClientOptions::new()
        .with_timeout(config.request_timeout)
        .with_connect_timeout(config.connect_timeout)
        .with_allow_http(config.allow_http);
    let mut builder = GoogleCloudStorageBuilder::new()
        .with_bucket_name(config.bucket.clone())
        .with_client_options(options)
        .with_http_connector(connector);
    if let Some(base_url) = &config.base_url {
        builder = builder.with_base_url(base_url);
    }
    if config.skip_signature() {
        // `object_store` still fetches a credential for object requests
        // under `skip_signature`, so a fixed placeholder bearer stands in
        // for the Application Default Credentials lookup.
        let placeholder = GcpCredential {
            bearer: "unsigned".to_string(),
        };
        builder = builder
            .with_skip_signature(true)
            .with_credentials(Arc::new(StaticCredentialProvider::new(placeholder)));
    } else if let Some(path) = adc_key_file()? {
        builder = builder.with_application_credentials(path);
    }
    if let Some(retry) = &config.retry {
        builder = builder.with_retry(retry.clone());
    }
    // The builder's error can name a credential file; it is left out, as
    // the external store's GCS profile does.
    builder.build().map_err(|_| {
        StoreError::Permanent(format!(
            "GCS client for bucket {:?} could not be built: the configuration or the \
             Application Default Credentials were rejected",
            config.bucket
        ))
    })
}

/// The key file `GOOGLE_APPLICATION_CREDENTIALS` names, or `None` when it is
/// unset or empty.
fn adc_key_file() -> Result<Option<String>, StoreError> {
    match std::env::var(ADC_KEY_FILE_ENV) {
        Ok(path) if path.is_empty() => Ok(None),
        Ok(path) => Ok(Some(path)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(StoreError::Permanent(format!(
            "{ADC_KEY_FILE_ENV} is not valid UTF-8"
        ))),
    }
}

/// The listing client: its own reqwest client behind the store's recording
/// connector, sending `credentials`' bearer token (none when `None`).
fn list_client(
    config: &GcsConfig,
    metrics: Arc<StoreMetrics>,
    store_time: Arc<ObservedStoreTime>,
    authority: String,
    credentials: Option<GcpCredentialProvider>,
) -> Result<GcsListClient, StoreError> {
    let http = list_http_client(
        &S3HttpConfig {
            request_timeout: config.request_timeout,
            connect_timeout: config.connect_timeout,
            ..S3HttpConfig::default()
        },
        config.allow_http,
    )
    .map_err(|e| StoreError::Permanent(format!("failed to build GCS list client: {e}")))?;
    Ok(GcsListClient::new(
        S3HttpConnector::new(metrics, store_time)
            .only_for_authority(authority)
            .wrap(http),
        credentials,
        config.retry.clone().unwrap_or_default(),
        config.base_url.as_deref().unwrap_or(GCS_BASE_URL),
        &config.bucket,
        config.list_page_size,
    ))
}

/// The `host[:port]` object requests go to: `base_url`'s as written, or
/// Google's endpoint. The connector observes only requests to it. A
/// `base_url` carrying userinfo (`user:pass@`) is refused without echoing it:
/// credentials come from Application Default Credentials only.
pub(crate) fn store_authority(base_url: Option<&str>) -> Result<String, StoreError> {
    let Some(base_url) = base_url else {
        return Ok(GCS_AUTHORITY.to_string());
    };
    let after_scheme = base_url
        .split_once("://")
        .map_or(base_url, |(_, rest)| rest);
    let authority = after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    if authority.contains('@') {
        return Err(StoreError::Permanent(
            "GCS base_url carries userinfo (user:pass@); credentials come from Application \
             Default Credentials only"
                .into(),
        ));
    }
    if authority.is_empty() {
        return Err(StoreError::Permanent(format!(
            "GCS base_url {base_url:?} names no host"
        )));
    }
    Ok(authority.to_string())
}

fn etag_of(key: &str, etag: Option<String>) -> Result<String, StoreError> {
    etag.ok_or_else(|| StoreError::Permanent(format!("GCS returned no ETag for {key}")))
}

/// The generation `object_store` read from `x-goog-generation`. Required: it
/// is the version token, and an ETag is not a substitute.
fn generation_of(key: &str, generation: Option<String>) -> Result<String, StoreError> {
    generation.ok_or_else(|| StoreError::Permanent(format!("GCS returned no generation for {key}")))
}

/// The outcome of a completed multipart upload: the generation from
/// `x-goog-generation` is the version, as for a single `put`, and the ETag is
/// the one the `CompleteMultipartUploadResult` body names.
fn multipart_outcome(key: &str, result: object_store::PutResult) -> Result<PutOutcome, StoreError> {
    Ok(PutOutcome {
        etag: Etag(etag_of(key, result.e_tag)?),
        version: Version(generation_of(key, result.version)?),
    })
}

/// Whether `token` can be a GCS generation: a positive decimal integer with
/// no leading zero and no sign, at most `i64::MAX` (generations are int64).
fn is_generation(token: &str) -> bool {
    token.bytes().next().is_some_and(|b| b != b'0')
        && token.bytes().all(|b| b.is_ascii_digit())
        && token.parse::<i64>().is_ok()
}

/// `put` errors by mode: a refused precondition is `AlreadyExists` under
/// `CreateIfAbsent` and `PreconditionFailed` under `CasVersion`, whichever of
/// the two `object_store` reported it as. `Overwrite` sends no precondition and
/// is mapped as any other operation.
fn map_put_error(e: object_store::Error, mode: &PutMode) -> StoreError {
    use object_store::Error as E;
    match (&e, mode) {
        (E::AlreadyExists { .. } | E::Precondition { .. }, PutMode::CreateIfAbsent) => {
            StoreError::AlreadyExists
        }
        (E::AlreadyExists { .. } | E::Precondition { .. }, PutMode::CasVersion(_)) => {
            StoreError::PreconditionFailed
        }
        _ => map_error_common(e),
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for GcsStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        connector::scope(StoreOp::Put, async move {
            let path = path_of(key)?;
            preflight_checksum(&data, opts.checksum)?;
            let os_mode = match &opts.mode {
                PutMode::Overwrite => OsPutMode::Overwrite,
                PutMode::CreateIfAbsent => OsPutMode::Create,
                PutMode::CasVersion(version) => {
                    if !is_generation(&version.0) {
                        return Err(StoreError::Permanent(format!(
                            "GCS CAS token {:?} for {key} is not a generation: a positive \
                             decimal with no leading zero, at most i64::MAX",
                            version.0
                        )));
                    }
                    OsPutMode::Update(UpdateVersion {
                        e_tag: None,
                        version: Some(version.0.clone()),
                    })
                }
            };
            let payload = PutPayload::from(data);
            let os_opts = OsPutOptions {
                mode: os_mode,
                ..Default::default()
            };
            let result = connector::one_request(self.store.put_opts(&path, payload, os_opts))
                .await
                .map_err(|e| map_put_error(e, &opts.mode))?;
            Ok(PutOutcome {
                etag: Etag(etag_of(key, result.e_tag)?),
                version: Version(generation_of(key, result.version)?),
            })
        })
        .await
    }

    /// An XML API multipart upload through `object_store`'s GCS client, driven
    /// by the S3 adapter's handle (the part-sequence rules, poisoning, and
    /// finished checks are the same code). Completion returns the generation
    /// as the version, as a single `put` does.
    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        let path = path_of(key)?;
        let create = connector::one_request(self.store.put_multipart(&path));
        let upload = connector::scope(StoreOp::Put, create)
            .await
            .map_err(map_error_common)?;
        Ok(Box::new(S3MultipartUpload::new(
            key,
            upload,
            multipart_outcome,
        )))
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        connector::scope(StoreOp::Get, self.get_inner(key, range, None))
            .await
            .map(|read| read.outcome)
    }

    /// One GET carrying the pin's ETag as `If-Match` and its generation as the
    /// `generation` selector.
    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        connector::scope(StoreOp::Get, self.get_inner(key, range, Some(pin))).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        connector::scope(StoreOp::Get, self.get_inner(key, range, None)).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        connector::scope(StoreOp::Head, self.head_inner(key))
            .await
            .map(|(meta, _)| meta)
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        connector::scope(StoreOp::Head, self.head_inner(key)).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        let after = page.as_ref().map(|PageToken(after)| after.as_str());
        connector::scope(StoreOp::List, self.lister.list_page(prefix, after)).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        // Both are raw names to resume after. A page token is past
        // `start_after`, so it takes precedence.
        let after = match &page {
            Some(PageToken(after)) => Some(after.as_str()),
            None => start_after,
        };
        connector::scope(StoreOp::List, self.lister.list_page(prefix, after)).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        connector::scope(
            StoreOp::ListDelimited,
            self.lister.list_delimited(prefix, crate::MAX_LIST_PAGES),
        )
        .await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        connector::scope(StoreOp::Delete, async move {
            let path = path_of(key)?;
            let deleted = connector::one_request(self.store.delete(&path)).await;
            match deleted.map_err(map_error_common) {
                // Idempotent per the contract: deleting a missing key succeeds.
                Ok(()) | Err(StoreError::NotFound) => Ok(()),
                Err(e) => Err(e),
            }
        })
        .await
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            consistent_read: true,
            consistent_list: true,
            create_if_absent: true,
            cas_version: true,
            suffix_range: true,
            upload_checksum: false,
            prefix_list: true,
            multipart: true,
        }
    }

    /// The `Date` of the last response this store received, error responses
    /// included, in unix nanoseconds; `None` before the first one.
    fn observed_store_time_ns(&self) -> Option<i64> {
        self.store_time.latest()
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
