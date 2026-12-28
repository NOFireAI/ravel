use std::sync::Arc;

use axum::http::{StatusCode, Uri};
use axum::response::IntoResponse;
use parking_lot::Mutex;

use super::*;
use crate::instrument::{InstrumentedStore, StoreMetrics, StoreOp};
use crate::s3::{S3AuthMode, S3Config, S3Store};
use crate::{ForTask, ObjectStoreBackend, StoreTask};

type Seen = Arc<Mutex<Vec<(String, String)>>>;

/// An endpoint that answers request `n` with `answers[n]`, the last answer
/// repeating, and records each path and query.
async fn endpoint(answers: Vec<(u16, String)>) -> (String, Seen) {
    let seen: Seen = Arc::default();
    let log = Arc::clone(&seen);
    let app = axum::Router::new().fallback(move |uri: Uri| {
        let index = {
            let mut log = log.lock();
            log.push((
                uri.path().to_string(),
                uri.query().unwrap_or_default().to_string(),
            ));
            log.len() - 1
        };
        let (status, body) = answers[index.min(answers.len() - 1)].clone();
        async move { (StatusCode::from_u16(status).expect("status"), body).into_response() }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (url, seen)
}

fn config(endpoint: String) -> S3Config {
    S3Config {
        bucket: "b".to_string(),
        region: "us-east-1".to_string(),
        endpoint: Some(endpoint),
        access_key_id: "k".to_string(),
        secret_access_key: "s".to_string(),
        allow_http: true,
        force_path_style: true,
        auth: S3AuthMode::Static,
        session_token: None,
        credentials_file: None,
        instance_metadata_endpoint: None,
        kms_key_id: None,
    }
}

async fn store(
    answers: Vec<(u16, String)>,
) -> (Arc<InstrumentedStore<S3Store>>, Arc<StoreMetrics>, Seen) {
    let (url, seen) = endpoint(answers).await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = S3Store::with_metrics(config(url), Arc::clone(&metrics)).expect("store");
    let store = Arc::new(InstrumentedStore::with_metrics(store, Arc::clone(&metrics)));
    (store, metrics, seen)
}

const VERSIONS_1: &str = "<ListVersionsResult><EncodingType>url</EncodingType>\
    <Version><Key>a%2Bb</Key><VersionId>v2</VersionId><IsLatest>true</IsLatest>\
    <LastModified>2026-01-02T03:04:05.678Z</LastModified><Size>7</Size>\
    <StorageClass>STANDARD</StorageClass></Version>\
    <Version><Key>a%2Bb</Key><VersionId>v1</VersionId><IsLatest>false</IsLatest>\
    <Size>5</Size></Version>\
    <DeleteMarker><Key>c</Key><VersionId>d</VersionId><IsLatest>true</IsLatest></DeleteMarker>\
    <IsTruncated>true</IsTruncated><NextKeyMarker>c%0Ad</NextKeyMarker>\
    <NextVersionIdMarker>v9</NextVersionIdMarker></ListVersionsResult>";
const VERSIONS_2: &str =
    "<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>";

#[tokio::test]
async fn versions_are_listed_page_by_page_with_raw_keys_and_counted_as_lists() {
    let (store, metrics, seen) = store(vec![
        (200, VERSIONS_1.to_string()),
        (200, VERSIONS_2.to_string()),
    ])
    .await;
    let tagged = store.for_task(StoreTask::Harness);
    let first = tagged.list_versions("a", None).await.expect("page 1");
    let version = |id: &str, is_latest, size, class: Option<&str>, modified| ListedVersion {
        key: "a+b".to_string(),
        version_id: id.to_string(),
        is_latest,
        size,
        storage_class: class.map(str::to_string),
        last_modified_unix_ms: modified,
    };
    assert_eq!(
        first.versions,
        [
            version("v2", true, 7, Some("STANDARD"), Some(1_767_323_045_678)),
            version("v1", false, 5, None, None),
        ]
    );
    assert_eq!(first.delete_markers, 1);
    let second = tagged.list_versions("a", first.next).await.expect("page 2");
    assert_eq!((second.versions.len(), second.next), (0, None));

    let queries: Vec<String> = seen.lock().iter().map(|(_, query)| query.clone()).collect();
    assert_eq!(
        queries,
        [
            "encoding-type=url&max-keys=1000&prefix=a&versions=",
            "encoding-type=url&key-marker=c%0Ad&max-keys=1000&prefix=a&version-id-marker=v9\
             &versions=",
        ]
    );
    let harness = metrics.task_snapshot(StoreTask::Harness);
    assert_eq!(harness.op(StoreOp::List).calls, 2);
    assert_eq!(harness.op(StoreOp::List).attempts, 2);
    assert_eq!(metrics.snapshot().op(StoreOp::List).attempts, 2);
    assert_eq!(metrics.control_plane().requests, 0);
}

#[tokio::test]
async fn uploads_and_their_parts_are_listed() {
    let uploads = "<ListMultipartUploadsResult><IsTruncated>true</IsTruncated>\
        <NextKeyMarker>t/x</NextKeyMarker><NextUploadIdMarker>u1</NextUploadIdMarker>\
        <Upload><Key>t/x</Key><UploadId>u1</UploadId><StorageClass>STANDARD</StorageClass>\
        <Initiated>2026-01-02T03:04:05Z</Initiated></Upload></ListMultipartUploadsResult>";
    let parts = "<ListPartsResult><Part><PartNumber>1</PartNumber><Size>10</Size></Part>\
        <Part><PartNumber>2</PartNumber><Size>3</Size></Part><IsTruncated>true</IsTruncated>\
        <NextPartNumberMarker>2</NextPartNumberMarker></ListPartsResult>";
    let (store, _, seen) = store(vec![
        (200, uploads.to_string()),
        (200, parts.to_string()),
        (
            200,
            "<ListPartsResult><IsTruncated>false</IsTruncated></ListPartsResult>".to_string(),
        ),
    ])
    .await;
    let page = store.list_uploads("t/", None).await.expect("uploads");
    assert_eq!(
        page.uploads,
        [ListedUpload {
            key: "t/x".to_string(),
            upload_id: "u1".to_string(),
            storage_class: Some("STANDARD".to_string()),
            initiated_unix_ms: Some(1_767_323_045_000),
        }]
    );
    assert_eq!(page.next, Some(marker_token("t/x", "u1")));
    let first = store
        .list_upload_parts("t/x", "u1", None)
        .await
        .expect("parts");
    assert_eq!((first.parts, first.bytes), (2, 13));
    let last = store
        .list_upload_parts("t/x", "u1", first.next)
        .await
        .expect("parts");
    assert_eq!((last.parts, last.next), (0, None));
    assert_eq!(
        *seen.lock(),
        [
            (
                "/b",
                "encoding-type=url&max-uploads=1000&prefix=t%2F&uploads="
            ),
            ("/b/t/x", "max-parts=1000&uploadId=u1"),
            ("/b/t/x", "max-parts=1000&part-number-marker=2&uploadId=u1"),
        ]
        .map(|(path, query)| (path.to_string(), query.to_string()))
    );
}

/// 501 is final here, although the object listing retries every 5xx.
#[tokio::test]
async fn an_endpoint_without_the_listing_is_unsupported_after_one_request() {
    for (status, body) in [
        (501, String::new()),
        (
            405,
            "<Error><Code>MethodNotAllowed</Code></Error>".to_string(),
        ),
    ] {
        let (store, _, seen) = store(vec![(status, body)]).await;
        let versions = store.list_versions("", None).await;
        assert!(
            matches!(versions, Err(StoreError::Unsupported { .. })),
            "{versions:?}"
        );
        assert_eq!(seen.lock().len(), 1);
    }
}

#[tokio::test]
async fn a_refusal_and_a_vanished_upload_are_told_apart() {
    let error = |code: &str| format!("<Error><Code>{code}</Code></Error>");
    let (denied, ..) = store(vec![(403, error("AccessDenied"))]).await;
    let uploads = denied.list_uploads("", None).await;
    assert!(
        matches!(uploads, Err(StoreError::AccessDenied(_))),
        "{uploads:?}"
    );
    let (gone, ..) = store(vec![(404, error("NoSuchUpload"))]).await;
    let parts = gone.list_upload_parts("k", "u", None).await;
    assert!(matches!(parts, Err(StoreError::NotFound)), "{parts:?}");
}

#[test]
fn a_malformed_listing_is_a_typed_error() {
    let versions = |inner: &str| {
        parse_versions(format!("<ListVersionsResult>{inner}</ListVersionsResult>").as_bytes())
    };
    let end = "<IsTruncated>false</IsTruncated>";
    for inner in [
        // Truncated without its markers: the listing cannot be finished.
        "<IsTruncated>true</IsTruncated>".to_string(),
        String::new(),
        format!("<EncodingType>gzip</EncodingType>{end}"),
        format!("<Version><Key>k</Key><VersionId>v</VersionId><Size>1</Size></Version>{end}"),
        format!(
            "<Version><Key>k</Key><VersionId>v</VersionId><IsLatest>true</IsLatest>\
             <Size>-1</Size></Version>{end}"
        ),
    ] {
        let parsed = versions(&inner);
        assert!(
            matches!(parsed, Err(ControlPlaneError::Parse(_))),
            "{inner}: {parsed:?}"
        );
    }
    assert!(parse_uploads(b"<ListVersionsResult/>").is_err());
    assert!(parse_parts(b"not xml").is_err());
}

#[tokio::test]
async fn a_backend_without_the_listings_answers_unsupported_through_every_decorator() {
    let memory = Arc::new(crate::memory::MemoryStore::new());
    let faulty = crate::fault::FaultStore::new(memory, crate::fault::FaultPlan::default());
    let store = Arc::new(InstrumentedStore::new(faulty)).for_task(StoreTask::Harness);
    assert!(matches!(
        store.list_versions("", None).await,
        Err(StoreError::Unsupported { .. })
    ));
    assert!(matches!(
        store.list_uploads("", None).await,
        Err(StoreError::Unsupported { .. })
    ));
    assert!(matches!(
        store.list_upload_parts("k", "u", None).await,
        Err(StoreError::Unsupported { .. })
    ));
}

/// Every decorator hands the three listings to the store below it. One that
/// used the trait default would answer `Unsupported` here.
#[tokio::test]
async fn every_decorator_forwards_the_listings() {
    let uploads = "<ListMultipartUploadsResult><Upload><Key>k</Key><UploadId>u</UploadId></Upload>\
        <IsTruncated>false</IsTruncated></ListMultipartUploadsResult>";
    let parts = "<ListPartsResult><Part><PartNumber>1</PartNumber><Size>10</Size></Part>\
        <IsTruncated>false</IsTruncated></ListPartsResult>";
    type Wrap = fn(Arc<InstrumentedStore<S3Store>>) -> Arc<dyn ObjectStoreBackend>;
    let wraps: [(&str, Wrap); 4] = [
        ("tagged", |store| store.for_task(StoreTask::Harness)),
        ("fault", |store| {
            let plan = crate::fault::FaultPlan::default();
            Arc::new(crate::fault::FaultStore::new(store, plan))
        }),
        ("scheduled", |store| {
            let config = crate::scheduling::SchedulerConfig::new(1, 1, 1);
            crate::scheduling::ClassedStore::scheduled(store, config).background()
        }),
        ("kms routing", |store| {
            Arc::new(crate::KmsRoutingStore::new(
                store,
                config("http://127.0.0.1:1".to_string()),
                crate::s3::S3HttpConfig::default(),
                Arc::default(),
            ))
        }),
    ];
    for (name, wrap) in wraps {
        let answers = [VERSIONS_1, uploads, parts].map(|body| (200, body.to_string()));
        let (inner, ..) = store(answers.to_vec()).await;
        let store = wrap(inner);
        let versions = store.list_versions("", None).await.expect(name);
        assert_eq!(versions.versions.len(), 2, "{name}");
        let uploads = store.list_uploads("", None).await.expect(name);
        assert_eq!(uploads.uploads.len(), 1, "{name}");
        let parts = store.list_upload_parts("k", "u", None).await.expect(name);
        assert_eq!(parts.bytes, 10, "{name}");
    }
}
