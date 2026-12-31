//! What a flush logs about a tenant's declared body paths it leaves out, once
//! per config read and not once per flush (ADR-5699, issue #5761). The only test
//! in its binary: a thread-local capture subscriber misses events when other
//! tests in the same process hit the callsite concurrently.
#![allow(clippy::expect_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use prost::Message;
use ravel_catalog::config_key;
use ravel_ingest::{IngestConfig, LogIngestRouter, PendingAckBudget, WriteMode};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_proto::sys::v1::{
    BodyPathColumn, TenantConfigRecord, TenantLifecycleState, TypedAttrColumnType,
};
use ravel_types::TenantId;
use ravel_types::logstream::log_stream_id;
use tracing_subscriber::layer::SubscriberExt;

mod common;
use common::TestClock;

const BASE_NS: i64 = 1_700_000_000_000_000_000;
/// Past the overlay's 60 s refresh horizon.
const PAST_HORIZON_NS: i64 = 61_000_000_000;

/// The fields of every WARN event that is about body paths, as one string each.
#[derive(Clone, Default)]
struct WarnCapture(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnCapture {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        if *event.metadata().level() == tracing::Level::WARN && fields.0.contains("body path") {
            self.0.lock().expect("lock").push(fields.0);
        }
    }
}

#[derive(Default)]
struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{}={value:?};", field.name()));
    }
}

impl WarnCapture {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().expect("lock"))
    }
}

/// `count` i64 paths, the last of them of the type `last`.
fn config(tenant: &TenantId, count: usize, last: TypedAttrColumnType) -> TenantConfigRecord {
    TenantConfigRecord {
        format_version: 5,
        tenant_hash: tenant.hash().0.to_vec(),
        lifecycle_state: TenantLifecycleState::Active as i32,
        body_path_columns: (0..count)
            .map(|i| BodyPathColumn {
                path: vec![format!("k{i}")],
                r#type: if i + 1 == count {
                    last
                } else {
                    TypedAttrColumnType::I64
                } as i32,
                name: format!("c{i}"),
            })
            .collect(),
        created_unix_ns: 1,
        updated_unix_ns: 1,
        ..Default::default()
    }
}

#[tokio::test]
async fn paths_left_out_are_logged_once_per_config_read() {
    let capture = WarnCapture::default();
    let _default =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));

    let tenant = TenantId::new("warned");
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let clock = TestClock::new(BASE_NS);
    let router = LogIngestRouter::new(
        IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(20),
            ..IngestConfig::default()
        },
        Arc::clone(&store),
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );
    let i64_type = TypedAttrColumnType::I64;
    // A Bytes path is one the config refuses, with the whole list.
    let cases = [
        (config(&tenant, 64, i64_type), None),
        (
            config(&tenant, 67, i64_type),
            Some([
                "left_out=3;",
                "limit=64;",
                "the ones declared last are left out",
            ]),
        ),
        (
            config(&tenant, 2, TypedAttrColumnType::Bytes),
            Some(["error=", "do not resolve", "written without them"]),
        ),
    ];
    for (declared, want) in cases {
        store
            .put(
                &config_key(&tenant.hash()),
                declared.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("put config record");
        clock.advance_ns(PAST_HORIZON_NS);
        for _flush in 0..3 {
            let record = NormalizedLogRecord {
                stream_id: log_stream_id(&[], "scope", "", &[]),
                stream_attrs: ravel_logseg::stream_attrs_bytes(&[], "scope", "", &[]).into(),
                ts_ns: BASE_NS,
                observed_ts_ns: BASE_NS,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: "{\"k0\":1}".to_string(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            };
            router
                .write(
                    tenant.clone(),
                    vec![record],
                    WriteMode::Strict,
                    Duration::from_secs(5),
                )
                .await
                .expect("strict write flushes");
        }
        let logged = capture.take();
        assert_eq!(logged.len(), usize::from(want.is_some()), "{logged:?}");
        for part in want.into_iter().flatten() {
            assert!(logged[0].contains(part), "{part:?} in {logged:?}");
        }
    }
    router.shutdown().await;
}
