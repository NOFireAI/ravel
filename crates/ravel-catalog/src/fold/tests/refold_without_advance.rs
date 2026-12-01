//! ADR-4747 task W6: a fold that does not advance the watermark and holds no
//! hour open runs the targeted re-fold pass when its request names hours, and
//! publishes one HEAD at the same watermark only when that pass changed an
//! entry. An empty request keeps the early return that loads nothing.

use super::*;

/// The store a cost test folds through: every GET key is logged under the
/// instrumented counters, so a figure is read off the store, not only off
/// the report.
struct Rig {
    inner: Arc<MemoryStore>,
    logged: Arc<GetLoggingStore<Arc<MemoryStore>>>,
    store: Arc<InstrumentedStore<Arc<GetLoggingStore<Arc<MemoryStore>>>>>,
}

/// The store-side operations of one fold.
#[derive(Debug)]
struct Ops {
    lists: u64,
    puts: u64,
    get_keys: Vec<String>,
}

impl Rig {
    fn new() -> Self {
        let inner = Arc::new(MemoryStore::new());
        let logged = Arc::new(GetLoggingStore::new(inner.clone()));
        let store = Arc::new(InstrumentedStore::new(logged.clone()));
        Rig {
            inner,
            logged,
            store,
        }
    }

    fn catalog(&self, config: CatalogConfig) -> Catalog {
        Catalog::new(self.store.clone(), config).expect("catalog")
    }

    /// Clears the GET log and returns the counters a later [`Rig::ops`]
    /// subtracts.
    fn mark(&self) -> ravel_object_store::StoreMetricsSnapshot {
        self.logged.take_get_keys();
        self.store.metrics().snapshot()
    }

    fn ops(&self, before: &ravel_object_store::StoreMetricsSnapshot) -> Ops {
        let now = self.store.metrics().snapshot();
        let get_keys = self.logged.take_get_keys();
        Ops {
            lists: (now.list.calls + now.list_delimited.calls)
                - (before.list.calls + before.list_delimited.calls),
            puts: now.put.calls - before.put.calls,
            get_keys,
        }
    }

    async fn head_bytes(&self, signal: Signal) -> Bytes {
        self.inner
            .get(&head_object_key(&tenant(), signal), GetRange::Full)
            .await
            .expect("head present")
            .data
    }
}

async fn fold_requesting(
    catalog: &Catalog,
    folder_id: Uuid,
    now_ns: i64,
    request: &RefoldRequest,
) -> FoldReport {
    catalog
        .fold_with_refold_request(
            &tenant(),
            Signal::Metrics,
            folder_id,
            now_ns,
            &[],
            None,
            request,
        )
        .await
        .expect("fold")
}

/// A second fold at the first fold's clock with an empty request reads HEAD
/// and the tenant config and nothing else: no LIST, no snapshot part, no
/// PUT, HEAD's bytes unchanged. A change that loaded the snapshot for every
/// Valid HEAD reads the one part as well.
#[tokio::test]
async fn the_empty_request_path_adds_no_request() {
    let rig = Rig::new();
    let catalog = rig.catalog(config(1));
    publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, 5, 6 * NS_PER_HOUR).await;
    publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, 40, 41 * NS_PER_HOUR).await;
    let first = fold_requesting(
        &catalog,
        Uuid::new_v4(),
        now_at_seal(40),
        &RefoldRequest::new(),
    )
    .await;
    assert_eq!(first.watermark_hour, Some(40), "{first:?}");
    assert_eq!(first.parts_total, 1, "{first:?}");
    let head_before = rig.head_bytes(Signal::Metrics).await;

    let before = rig.mark();
    let second = fold_requesting(
        &catalog,
        Uuid::new_v4(),
        now_at_seal(40),
        &RefoldRequest::new(),
    )
    .await;
    let ops = rig.ops(&before);

    assert!(second.no_op, "{second:?}");
    assert_eq!(second.watermark_hour, Some(40), "{second:?}");
    assert_eq!(second.refold_hours_reconciled, 0, "{second:?}");
    assert_eq!(ops.lists, 0, "{ops:?}");
    assert_eq!(ops.puts, 0, "{ops:?}");
    let expected_gets: BTreeSet<String> = [
        head_object_key(&tenant(), Signal::Metrics),
        crate::tenant_config::config_key(&tenant()),
    ]
    .into_iter()
    .collect();
    assert_eq!(ops.get_keys.len(), 2, "{ops:?}");
    assert_eq!(
        ops.get_keys.iter().cloned().collect::<BTreeSet<_>>(),
        expected_gets,
        "{ops:?}"
    );
    assert_eq!(second.get_requests, 2, "{second:?}");
    assert_eq!(second.list_requests, 0, "{second:?}");
    assert_eq!(second.put_requests, 0, "{second:?}");
    assert_eq!(rig.head_bytes(Signal::Metrics).await, head_before);
}
