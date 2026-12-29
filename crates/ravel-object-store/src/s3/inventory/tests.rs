use std::sync::Arc;

use axum::http::{StatusCode, Uri};
use axum::response::IntoResponse;
use parking_lot::Mutex;

use super::*;
use crate::instrument::{InstrumentedStore, StoreMetrics, StoreOp};
use crate::s3::{S3AuthMode, S3Config, S3Store};
use crate::{ForTask, ListedObject, ObjectPage, ObjectStoreBackend, StoreTask};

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
    assert_eq!(
        first.delete_markers,
        [ListedDeleteMarker {
            key: "c".to_string(),
            version_id: "d".to_string(),
        }]
    );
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

const OBJECTS: &str = "<ListBucketResult><EncodingType>url</EncodingType>\
    <IsTruncated>false</IsTruncated>\
    <Contents><Key>p/a%2Bb</Key><LastModified>2026-01-02T03:04:05.678Z</LastModified>\
    <ETag>e</ETag><Size>7</Size><StorageClass>GLACIER</StorageClass></Contents>\
    <Contents><Key>p/c//d</Key><LastModified>2026-01-02T03:04:05.678Z</LastModified>\
    <ETag>e</ETag><Size>5</Size></Contents>\
    <Contents><Key>p/e</Key><LastModified>2026-01-02T03:04:05.678Z</LastModified>\
    <ETag>e</ETag><Size>3</Size><StorageClass>A</StorageClass>\
    <StorageClass>B</StorageClass></Contents></ListBucketResult>";

/// The object listing gives each object its class, an object that no operation
/// can address included. An entry with no class, or with two, has none, and
/// `list` answers from the same response.
#[tokio::test]
async fn objects_are_listed_with_their_storage_class_in_one_list_call() {
    let (store, metrics, seen) = store(vec![(200, OBJECTS.to_string())]).await;
    let tagged = store.for_task(StoreTask::Harness);
    let page = tagged.list_objects("p/", None).await.expect("objects");
    let object = |key: &str, size, class: Option<&str>| ListedObject {
        key: key.to_string(),
        size,
        storage_class: class.map(str::to_string),
        last_modified_unix_ms: 1_767_323_045_678,
    };
    assert_eq!(
        page.objects,
        [
            object("p/a+b", 7, Some("GLACIER")),
            object("p/c//d", 5, None),
            object("p/e", 3, None),
        ]
    );
    assert_eq!(page.next, None);
    let harness = metrics.task_snapshot(StoreTask::Harness);
    assert_eq!(harness.op(StoreOp::List).calls, 1);
    assert_eq!(seen.lock().len(), 1);

    let plain = tagged.list("p/", None).await.expect("list");
    assert_eq!((plain.objects.len(), plain.unaddressable.len()), (2, 1));
    let without_class = ObjectPage {
        objects: page
            .objects
            .into_iter()
            .map(|object| ListedObject {
                storage_class: None,
                ..object
            })
            .collect(),
        next: None,
    };
    assert_eq!(ObjectPage::from(plain), without_class);
    let seen = seen.lock();
    assert_eq!(seen[0], seen[1], "the two listings send the same request");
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
    let (store, metrics, seen) = store(vec![
        (200, uploads.to_string()),
        (200, parts.to_string()),
        (
            200,
            "<ListPartsResult><IsTruncated>false</IsTruncated></ListPartsResult>".to_string(),
        ),
    ])
    .await;
    let store = store.for_task(StoreTask::Harness);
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
    // One call for the uploads, two for the parts, and nothing elsewhere.
    for task in StoreTask::ALL {
        for op in StoreOp::ALL {
            let expected = match (task, op) {
                (StoreTask::Harness, StoreOp::List) => 3,
                _ => 0,
            };
            let counted = *metrics.task_snapshot(task).op(op);
            assert_eq!(
                (counted.calls, counted.attempts),
                (expected, expected),
                "{task:?} {op:?}"
            );
        }
    }
}

/// One call of each listing, as an outcome to compare.
async fn call(store: &dyn ObjectStoreBackend, name: &str) -> Result<usize, StoreError> {
    match name {
        "list object versions" => Ok(store.list_versions("p/", None).await?.versions.len()),
        "list multipart uploads" => Ok(store.list_uploads("p/", None).await?.uploads.len()),
        "list upload parts" => {
            let page = store.list_upload_parts("p/k", "u", None).await?;
            Ok(usize::try_from(page.parts).expect("parts"))
        }
        other => panic!("no listing {other:?}"),
    }
}

const LISTINGS: [(&str, &str); 3] = [
    ("list object versions", "ListVersionsResult"),
    ("list multipart uploads", "ListMultipartUploadsResult"),
    ("list upload parts", "ListPartsResult"),
];

#[tokio::test]
async fn a_5xx_is_retried_once_and_counted_as_one_call_of_two_attempts() {
    for (name, root) in LISTINGS {
        let empty = format!("<{root}><IsTruncated>false</IsTruncated></{root}>");
        let (store, metrics, seen) = store(vec![(503, String::new()), (200, empty)]).await;
        let store = store.for_task(StoreTask::Harness);
        assert_eq!(call(store.as_ref(), name).await.expect(name), 0);
        assert_eq!(seen.lock().len(), 2, "{name}");
        let harness = metrics.task_snapshot(StoreTask::Harness);
        let list = harness.op(StoreOp::List);
        assert_eq!((list.calls, list.ok, list.attempts), (1, 1, 2), "{name}");
        assert_eq!(
            harness.billed().op(StoreOp::List).retries,
            crate::Count::Counted(1),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_malformed_response_names_the_listing_that_failed() {
    for (name, root) in LISTINGS {
        let (store, _, seen) = store(vec![(200, "<ListBucketResult/>".to_string())]).await;
        let context = if name == "list upload parts" {
            "p/k"
        } else {
            "p/"
        };
        let expected =
            format!("listing {context:?}: malformed {name} response: response is not <{root}> XML");
        match call(store.as_ref(), name).await {
            Err(StoreError::Permanent(message)) => assert_eq!(message, expected),
            other => panic!("{name}: {other:?}"),
        }
        assert_eq!(seen.lock().len(), 1, "{name}: not retried");
    }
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
    let version = "<Version><Key>k</Key><VersionId>v</VersionId><IsLatest>true</IsLatest>\
                   <Size>1</Size></Version>";
    assert!(versions(&format!("{version}{end}")).is_ok());
    let unnamed = versions(&format!("<DeleteMarker><Key>k</Key></DeleteMarker>{end}"));
    assert!(
        matches!(unnamed, Err(ControlPlaneError::Parse(_))),
        "{unnamed:?}"
    );
}

/// Ending at a truncated page without its marker would report a part of the
/// uploads, or of one upload's bytes, as all of them.
#[test]
fn a_truncated_page_without_its_marker_is_a_typed_error() {
    fn refused<T: std::fmt::Debug>(parsed: Result<T, ControlPlaneError>, marker: &str) {
        match parsed {
            Err(ControlPlaneError::Parse(message)) => assert!(
                message.starts_with(&format!("the listing carries no {marker}")),
                "{message}"
            ),
            other => panic!("{marker}: {other:?}"),
        }
    }
    let uploads = |markers: &str| {
        let body = format!(
            "<ListMultipartUploadsResult><IsTruncated>true</IsTruncated>{markers}\
             </ListMultipartUploadsResult>"
        );
        parse_uploads(body.as_bytes())
    };
    let key = "<NextKeyMarker>k</NextKeyMarker>";
    let id = "<NextUploadIdMarker>u</NextUploadIdMarker>";
    refused(uploads(id), "NextKeyMarker");
    refused(uploads(key), "NextUploadIdMarker");
    refused(
        uploads(&format!("{key}<NextUploadIdMarker/>")),
        "NextUploadIdMarker",
    );
    assert!(uploads(&format!("{key}{id}")).is_ok());

    let parts = |marker: &str| {
        let body = format!(
            "<ListPartsResult><Part><Size>1</Size></Part><IsTruncated>true</IsTruncated>{marker}\
             </ListPartsResult>"
        );
        parse_parts(body.as_bytes())
    };
    refused(parts(""), "NextPartNumberMarker");
    refused(parts("<NextPartNumberMarker/>"), "NextPartNumberMarker");
    assert!(parts("<NextPartNumberMarker>1</NextPartNumberMarker>").is_ok());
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

/// Every decorator hands the four listings to the store below it. One that
/// used the trait default would answer `Unsupported` here, or give an object no
/// storage class.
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
        let answers = [OBJECTS, VERSIONS_1, uploads, parts].map(|body| (200, body.to_string()));
        let (inner, ..) = store(answers.to_vec()).await;
        let store = wrap(inner);
        let objects = store.list_objects("p/", None).await.expect(name).objects;
        assert_eq!(
            objects[0].storage_class.as_deref(),
            Some("GLACIER"),
            "{name}"
        );
        let versions = store.list_versions("", None).await.expect(name);
        assert_eq!(versions.versions.len(), 2, "{name}");
        let uploads = store.list_uploads("", None).await.expect(name);
        assert_eq!(uploads.uploads.len(), 1, "{name}");
        let parts = store.list_upload_parts("k", "u", None).await.expect(name);
        assert_eq!(parts.bytes, 10, "{name}");
    }
}

/// Property tests of the three response parsers.
mod properties {
    use proptest::collection::vec;
    use proptest::option;
    use proptest::prelude::*;

    use super::*;

    /// A response under construction, with the byte ranges that hold values
    /// rather than markup.
    #[derive(Debug, Default)]
    struct Xml {
        text: String,
        values: Vec<std::ops::Range<usize>>,
    }

    impl Xml {
        /// Every character outside `[A-Za-z0-9]` goes in as a character
        /// reference, so any text survives.
        fn value(&mut self, name: &str, value: &str) {
            self.text.push_str(&format!("<{name}>"));
            let start = self.text.len();
            for c in value.chars() {
                if c.is_ascii_alphanumeric() {
                    self.text.push(c);
                } else {
                    self.text.push_str(&format!("&#{};", u32::from(c)));
                }
            }
            self.values.push(start..self.text.len());
            self.text.push_str(&format!("</{name}>"));
        }

        fn optional(&mut self, name: &str, value: Option<&str>) {
            if let Some(value) = value {
                self.value(name, value);
            }
        }

        fn key(&mut self, name: &str, key: &str, encoded: bool) {
            if encoded {
                self.value(name, &url_encode(key));
            } else {
                self.value(name, key);
            }
        }

        fn element(&mut self, name: &str, fill: impl FnOnce(&mut Xml)) {
            self.text.push_str(&format!("<{name}>"));
            fill(self);
            self.text.push_str(&format!("</{name}>"));
        }

        fn is_value(&self, at: usize) -> bool {
            self.values.iter().any(|range| range.contains(&at))
        }
    }

    fn url_encode(text: &str) -> String {
        text.bytes()
            .map(|b| match b {
                b' ' => "+".to_string(),
                b if b.is_ascii_alphanumeric() => char::from(b).to_string(),
                b => format!("%{b:02X}"),
            })
            .collect()
    }

    /// A time as the listing spells it, and the milliseconds it stands for.
    #[derive(Debug, Clone)]
    struct Time {
        text: String,
        unix_ms: i64,
    }

    fn time() -> impl Strategy<Value = Time> {
        (1970i64..2100, 1usize..=12, 1i64..=28, 0i64..86_400_000).prop_map(
            |(year, month, day, ms)| {
                let leap = |y: i64| y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
                let february = if leap(year) { 29 } else { 28 };
                let months = [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
                let days = (1970..year)
                    .map(|y| if leap(y) { 366 } else { 365 })
                    .sum::<i64>()
                    + months[..month - 1].iter().sum::<i64>()
                    + day
                    - 1;
                let (hour, minute) = (ms / 3_600_000, ms / 60_000 % 60);
                let (second, milli) = (ms / 1000 % 60, ms % 1000);
                Time {
                    text: format!(
                        "{year}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{milli:03}Z"
                    ),
                    unix_ms: days * 86_400_000 + ms,
                }
            },
        )
    }

    /// Any text but NUL, which no XML document can hold.
    fn key() -> impl Strategy<Value = String> {
        "[^\\x00]{0,12}"
    }

    fn id() -> impl Strategy<Value = String> {
        "[!-~]{1,12}"
    }

    fn class() -> impl Strategy<Value = Option<String>> {
        option::of("[A-Z][A-Z_]{0,11}")
    }

    /// Whether keys are url-encoded, and the markers of a truncated page.
    type Page = (bool, Option<(String, String)>);

    fn page() -> impl Strategy<Value = Page> {
        (any::<bool>(), option::of((key(), id())))
    }

    fn document(
        root: &str,
        id_marker: &str,
        (encoded, next): &Page,
        fill: impl FnOnce(&mut Xml),
    ) -> Xml {
        let mut xml = Xml::default();
        xml.element(root, |xml| {
            if *encoded {
                xml.value("EncodingType", "url");
            }
            fill(xml);
            xml.value("IsTruncated", if next.is_some() { "true" } else { "false" });
            if let Some((key, id)) = next {
                xml.key("NextKeyMarker", key, *encoded);
                xml.value(id_marker, id);
            }
        });
        xml
    }

    fn token((_, next): &Page) -> Option<PageToken> {
        next.as_ref().map(|(key, id)| marker_token(key, id))
    }

    prop_compose! {
        /// A versions response and the page it holds. `kinds` says which
        /// entries are delete markers, so the two sorts are interleaved.
        fn versions()(
            entries in vec(
                (key(), id(), any::<bool>(), any::<bool>(), any::<u64>(), class(),
                 option::of(time())),
                0..5,
            ),
            page in page(),
        ) -> (Xml, VersionPage) {
            let mut expected = VersionPage {
                versions: Vec::new(),
                delete_markers: Vec::new(),
                next: token(&page),
            };
            let xml = document("ListVersionsResult", "NextVersionIdMarker", &page, |xml| {
                for (key, id, is_marker, latest, size, class, modified) in entries {
                    let name = if is_marker { "DeleteMarker" } else { "Version" };
                    xml.element(name, |xml| {
                        xml.key("Key", &key, page.0);
                        xml.value("VersionId", &id);
                        xml.value("IsLatest", if latest { "true" } else { "false" });
                        xml.optional("LastModified", modified.as_ref().map(|t| t.text.as_str()));
                        if !is_marker {
                            xml.value("Size", &size.to_string());
                            xml.optional("StorageClass", class.as_deref());
                        }
                    });
                    if is_marker {
                        expected.delete_markers.push(ListedDeleteMarker { key, version_id: id });
                    } else {
                        expected.versions.push(ListedVersion {
                            key,
                            version_id: id,
                            is_latest: latest,
                            size,
                            storage_class: class,
                            last_modified_unix_ms: modified.map(|t| t.unix_ms),
                        });
                    }
                }
            });
            (xml, expected)
        }
    }

    prop_compose! {
        fn uploads()(
            entries in vec((key(), id(), class(), option::of(time())), 0..5),
            page in page(),
        ) -> (Xml, UploadPage) {
            let xml = document(
                "ListMultipartUploadsResult",
                "NextUploadIdMarker",
                &page,
                |xml| {
                    for (key, id, class, initiated) in &entries {
                        xml.element("Upload", |xml| {
                            xml.key("Key", key, page.0);
                            xml.value("UploadId", id);
                            xml.optional("StorageClass", class.as_deref());
                            xml.optional("Initiated", initiated.as_ref().map(|t| t.text.as_str()));
                        });
                    }
                },
            );
            let uploads = entries
                .into_iter()
                .map(|(key, upload_id, storage_class, initiated)| ListedUpload {
                    key,
                    upload_id,
                    storage_class,
                    initiated_unix_ms: initiated.map(|t| t.unix_ms),
                })
                .collect();
            (xml, UploadPage { uploads, next: token(&page) })
        }
    }

    prop_compose! {
        fn parts()(
            sizes in vec(0..=u64::MAX / 8, 0..5),
            next in option::of(1u32..=10_000),
        ) -> (Xml, UploadPartsPage) {
            let mut xml = Xml::default();
            xml.element("ListPartsResult", |xml| {
                for (number, size) in sizes.iter().enumerate() {
                    xml.element("Part", |xml| {
                        xml.value("PartNumber", &(number + 1).to_string());
                        xml.value("Size", &size.to_string());
                    });
                }
                xml.value("IsTruncated", if next.is_some() { "true" } else { "false" });
                let next = next.map(|n| n.to_string());
                xml.optional("NextPartNumberMarker", next.as_deref());
            });
            let expected = UploadPartsPage {
                parts: sizes.len() as u64,
                bytes: sizes.iter().sum(),
                next: next.map(|n| PageToken(n.to_string())),
            };
            (xml, expected)
        }
    }

    /// How many entries of two lists of one length differ; `None` when the
    /// lengths do.
    fn differing<T: PartialEq>(a: &[T], b: &[T]) -> Option<usize> {
        (a.len() == b.len()).then(|| a.iter().zip(b).filter(|(a, b)| a != b).count())
    }

    /// Cut the document anywhere and it is refused. Change one byte of it and
    /// it is refused when the byte is markup; when it is in a value, either it
    /// is refused or at most that one value reads differently, which
    /// `changed` counts.
    fn check_corruption<T: std::fmt::Debug>(
        xml: &Xml,
        at: prop::sample::Index,
        byte: u8,
        parse: fn(&[u8]) -> Result<T, ControlPlaneError>,
        changed: impl Fn(&T) -> Option<usize>,
    ) -> Result<(), TestCaseError> {
        let mut body = xml.text.clone().into_bytes();
        let at = at.index(body.len());
        let cut = parse(&body[..at]);
        prop_assert!(
            matches!(cut, Err(ControlPlaneError::Parse(_))),
            "cut at {}: {:?}",
            at,
            cut
        );

        prop_assume!(body[at] != byte);
        body[at] = byte;
        match parse(&body) {
            Err(ControlPlaneError::Parse(_)) => {}
            Err(other) => prop_assert!(false, "not a parse error: {:?}", other),
            Ok(page) => {
                prop_assert!(xml.is_value(at), "markup changed at {}: {:?}", at, page);
                prop_assert!(changed(&page).is_some_and(|n| n <= 1), "{:?}", page);
            }
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn a_versions_response_round_trips((xml, expected) in versions()) {
            let page = parse_versions(xml.text.as_bytes());
            prop_assert_eq!(page.expect("well-formed"), expected);
        }

        #[test]
        fn an_uploads_response_round_trips((xml, expected) in uploads()) {
            let page = parse_uploads(xml.text.as_bytes());
            prop_assert_eq!(page.expect("well-formed"), expected);
        }

        #[test]
        fn a_parts_response_round_trips((xml, expected) in parts()) {
            let page = parse_parts(xml.text.as_bytes());
            prop_assert_eq!(page.expect("well-formed"), expected);
        }

        #[test]
        fn a_corrupt_versions_response_is_refused(
            (xml, expected) in versions(),
            at: prop::sample::Index,
            byte: u8,
        ) {
            check_corruption(&xml, at, byte, parse_versions, |page| {
                Some(
                    differing(&page.versions, &expected.versions)?
                        + differing(&page.delete_markers, &expected.delete_markers)?
                        + usize::from(page.next != expected.next),
                )
            })?;
        }

        #[test]
        fn a_corrupt_uploads_response_is_refused(
            (xml, expected) in uploads(),
            at: prop::sample::Index,
            byte: u8,
        ) {
            check_corruption(&xml, at, byte, parse_uploads, |page| {
                Some(
                    differing(&page.uploads, &expected.uploads)?
                        + usize::from(page.next != expected.next),
                )
            })?;
        }

        #[test]
        fn a_corrupt_parts_response_is_refused(
            (xml, expected) in parts(),
            at: prop::sample::Index,
            byte: u8,
        ) {
            check_corruption(&xml, at, byte, parse_parts, |page| {
                (page.parts == expected.parts).then(|| {
                    usize::from(page.bytes != expected.bytes)
                        + usize::from(page.next != expected.next)
                })
            })?;
        }

        #[test]
        fn arbitrary_bytes_are_refused(body in vec(any::<u8>(), 0..200)) {
            let versions = parse_versions(&body);
            prop_assert!(matches!(versions, Err(ControlPlaneError::Parse(_))), "{:?}", versions);
            let uploads = parse_uploads(&body);
            prop_assert!(matches!(uploads, Err(ControlPlaneError::Parse(_))), "{:?}", uploads);
            let parts = parse_parts(&body);
            prop_assert!(matches!(parts, Err(ControlPlaneError::Parse(_))), "{:?}", parts);
        }
    }
}
