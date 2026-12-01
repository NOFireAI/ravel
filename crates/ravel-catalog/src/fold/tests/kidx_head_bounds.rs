//! ADR-4747 decision (f), #4754: every inner `key8_lo` HEAD copies into a
//! `SnapshotKeyIndexLeafRef` (each but the field's first) is the key8 of a
//! stored key, and the `key8_hi` of the slice before it is that key8 less
//! one. Both cut sites put a stored key in HEAD: the pass end
//! [`FieldBuild::cut`] writes when the pair budget is spent, and the cut
//! `split_sorted` makes when a slice reaches the leaf body ceiling. These
//! tests pin today's exposure; task W5's cut between keys (decision (g))
//! re-pins them on purpose.

use super::*;

/// Distinct keys per field in the fixture.
const KEYS: usize = 6;
/// Keys each slice holds, under either cut.
const KEYS_PER_SLICE: usize = 2;
/// Slices per field: the fixture's keys in runs of [`KEYS_PER_SLICE`].
const SLICES: usize = KEYS / KEYS_PER_SLICE;

/// The `user_id` values, 10 apart, so a cut between two neighbouring keys
/// exists. The first inner bound falls on -20, so decoding it back to a
/// value goes through the I64 key8 sign flip.
fn user_ids() -> Vec<i64> {
    (0..KEYS as i64).map(|i| -40 + 10 * i).collect()
}

/// Trace ids whose first 8 bytes, read big-endian, are 10 apart.
fn trace_ids() -> Vec<[u8; 16]> {
    (0..KEYS as u64)
        .map(|i| {
            let mut id = [0x5au8; 16];
            id[..8].copy_from_slice(&(0x1111_0000_0000_0000u64 + 10 * i).to_be_bytes());
            id
        })
        .collect()
}

/// Leaf body bytes of one fixture pair: every key sits in one entry at
/// ordinal 0 and in block 0 alone.
fn pair_body_bytes() -> u64 {
    encoded_entry_len(&KeyIndexLeafEntry {
        key8: [0u8; 8],
        entry_ordinal: 0,
        blocks: vec![0],
    })
}

/// Resets the test leaf body ceiling to the default when dropped, so a
/// failing assertion does not leave it set on the thread.
struct CeilingReset;

impl Drop for CeilingReset {
    fn drop(&mut self) {
        set_key_index_leaf_body_ceiling_for_test(None);
    }
}

/// Publishes the fixture: one logs object holding [`user_ids`], every row in
/// block 0, and one spans object holding [`trace_ids`], all in
/// [`KIDX_HOUR`], with `user_id` declared as a key-index column.
async fn publish_fixture(store: &dyn ObjectStoreBackend) {
    declare_user_id_key_index(store).await;
    publish_user_id_logs(store, 1, KIDX_HOUR, &user_ids(), KEYS, 0, true).await;
    publish_trace_spans(store, 2, &trace_ids()).await;
}

/// Asserts that `field`'s slices in HEAD tile `[0, u64::MAX]` in exactly
/// [`SLICES`] slices, each neighbour pair adjacent, and that every inner
/// `key8_lo` is the key8 of a stored key. Returns the inner `key8_lo`
/// values in ascending order.
fn assert_inner_bounds_are_keys(
    head: &SnapshotHead,
    field: &str,
    stored_key8s: &BTreeSet<u64>,
) -> Vec<u64> {
    assert_eq!(head.parts.len(), 1, "one hour, one part");
    let mut leaves: Vec<&SnapshotKeyIndexLeafRef> = head.parts[0]
        .key_index
        .iter()
        .filter(|leaf| leaf.field == field)
        .collect();
    leaves.sort_by_key(|leaf| leaf.key8_lo);
    assert_eq!(leaves.len(), SLICES, "{field}: {leaves:?}");
    assert_eq!(leaves[0].key8_lo, 0, "{field}");
    assert_eq!(leaves[SLICES - 1].key8_hi, u64::MAX, "{field}");
    for pair in leaves.windows(2) {
        assert_eq!(
            pair[0].key8_hi.checked_add(1),
            Some(pair[1].key8_lo),
            "{field}: neighbouring slices are adjacent"
        );
    }
    let inner: Vec<u64> = leaves[1..].iter().map(|leaf| leaf.key8_lo).collect();
    for lo in &inner {
        assert!(
            stored_key8s.contains(lo),
            "{field}: inner key8_lo {lo:#018x} is the key8 of a stored key"
        );
    }
    inner
}

/// Runs the fixture under `config` and asserts the bounds of both fields.
/// The I64 field's inner bounds decode to stored user ids and the Id16
/// field's to the first 8 bytes of stored trace ids. Returns both folds'
/// reports, logs first.
async fn fold_and_assert_bounds(config: CatalogConfig) -> (FoldReport, FoldReport) {
    let store = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;
    let catalog = Catalog::new(store.clone(), config).expect("catalog");

    let logs = fold_through(&catalog, Signal::Logs, KIDX_HOUR).await;
    let ids = user_ids();
    let stored: BTreeSet<u64> = ids
        .iter()
        .map(|v| u64::from_be_bytes(key8_i64(*v)))
        .collect();
    let head = read_signal_head(store.as_ref(), Signal::Logs).await;
    let inner = assert_inner_bounds_are_keys(&head, USER_ID, &stored);
    let decoded: Vec<i64> = inner.iter().map(|lo| (lo ^ (1u64 << 63)) as i64).collect();
    for value in &decoded {
        assert!(ids.contains(value), "{value} is a stored user id");
    }
    assert_eq!(
        decoded,
        vec![ids[KEYS_PER_SLICE], ids[2 * KEYS_PER_SLICE]],
        "each inner bound is the first key of its slice"
    );

    let spans = fold_through(&catalog, Signal::Spans, KIDX_HOUR).await;
    let traces = trace_ids();
    let stored: BTreeSet<u64> = traces
        .iter()
        .map(|id| u64::from_be_bytes(key8_id16(id)))
        .collect();
    let head = read_signal_head(store.as_ref(), Signal::Spans).await;
    let inner = assert_inner_bounds_are_keys(&head, ravel_rspan::TRACE_ID_FIELD, &stored);
    for lo in &inner {
        assert!(
            traces.iter().any(|id| id[..8] == lo.to_be_bytes()),
            "{lo:#018x} is the first 8 bytes of a stored trace id"
        );
    }
    assert_eq!(
        inner,
        vec![
            u64::from_be_bytes(key8_id16(&traces[KEYS_PER_SLICE])),
            u64::from_be_bytes(key8_id16(&traces[2 * KEYS_PER_SLICE])),
        ],
        "each inner bound is the first key of its slice"
    );
    (logs, spans)
}

/// ADR-4747 decision (f), #4754: under a pair budget of [`KEYS_PER_SLICE`]
/// and the default leaf body ceiling, only [`FieldBuild::cut`] cuts: each
/// pass but the last ends at the key8 of the lowest key it gave up, and
/// HEAD's next slice starts there. For both an I64 and an Id16 field, every
/// inner `key8_lo` in HEAD is an indexed key. This pins today's exposure; task W5's cut
/// between keys re-pins it on purpose.
#[tokio::test]
async fn head_key_index_bounds_hold_indexed_keys_at_the_pass_end() {
    let (logs, spans) = fold_and_assert_bounds(CatalogConfig {
        key_index_build_max_pairs: KEYS_PER_SLICE as u64,
        ..kidx_config()
    })
    .await;
    for report in [&logs, &spans] {
        assert_eq!(report.key_index_build_passes, SLICES as u64, "{report:?}");
        assert_eq!(report.key_index_leaves_written, SLICES as u64, "{report:?}");
    }
}

/// ADR-4747 decision (f), #4754: under the default pair budget and a leaf
/// body ceiling of [`KEYS_PER_SLICE`] pairs, the build takes one pass and
/// only `split_sorted` cuts: each slice after the first starts at the key8
/// of its first key.
/// For both an I64 and an Id16 field, every inner `key8_lo` in HEAD is an
/// indexed key. This pins today's exposure; task W5's cut between keys
/// re-pins it on purpose.
#[tokio::test]
async fn head_key_index_bounds_hold_indexed_keys_at_the_leaf_ceiling() {
    let reset = CeilingReset;
    set_key_index_leaf_body_ceiling_for_test(Some(KEYS_PER_SLICE as u64 * pair_body_bytes()));
    let (logs, spans) = fold_and_assert_bounds(kidx_config()).await;
    drop(reset);
    for report in [&logs, &spans] {
        assert_eq!(report.key_index_build_passes, 1, "{report:?}");
        assert_eq!(report.key_index_leaves_written, SLICES as u64, "{report:?}");
    }
}
