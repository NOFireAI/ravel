//! ADR-4747 decisions (f) and (g), #4754: the inner slice bounds HEAD copies
//! into a `SnapshotKeyIndexLeafRef` (each `key8_lo` but the field's first,
//! and the `key8_hi` below it). Both cut sites, the pass end
//! [`FieldBuild::cut`] starts when the pair budget is spent and the cut
//! `split_sorted` makes when a slice reaches the leaf body ceiling, cut at
//! `c` between neighbouring keys `k_lo < k_hi`: the lower slice ends at
//! `c - 1` and the upper starts at `c`. Where the keys differ by 3 or more,
//! `c` is the value with the most trailing zero bits in `k_lo + 2..=k_hi -
//! 1`, so neither bound is a key. Where they differ by less, `c` is `k_hi`,
//! the residual the documents state.

use super::*;

/// Distinct keys per field in the fixture.
const KEYS: usize = 6;
/// Keys each slice holds, under either cut.
const KEYS_PER_SLICE: usize = 2;
/// Slices per field: the fixture's keys in runs of [`KEYS_PER_SLICE`].
const SLICES: usize = KEYS / KEYS_PER_SLICE;

/// The `user_id` values from -40, `gap` apart. At gap 10 the first inner
/// cut falls between -30 and -20, so decoding it back to a value goes
/// through the I64 key8 sign flip.
fn user_ids(gap: i64) -> Vec<i64> {
    (0..KEYS as i64).map(|i| -40 + gap * i).collect()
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

/// The cut the rule gives between neighbouring keys, found by scanning the
/// allowed range `k_lo + 2..=k_hi - 1` for the value with the most trailing
/// zero bits, or `k_hi` when the keys differ by less than 3.
fn scanned_cut(k_lo: u64, k_hi: u64) -> u64 {
    if k_hi - k_lo < 3 {
        return k_hi;
    }
    (k_lo + 2..k_hi)
        .max_by_key(|c| c.trailing_zeros())
        .expect("a non-empty range")
}

/// Publishes the fixture: one logs object holding [`user_ids`] at `gap`,
/// every row in block 0, and one spans object holding [`trace_ids`], all in
/// [`KIDX_HOUR`], with `user_id` declared as a key-index column.
async fn publish_fixture(store: &dyn ObjectStoreBackend, gap: i64) {
    declare_user_id_key_index(store).await;
    publish_user_id_logs(store, 1, KIDX_HOUR, &user_ids(gap), KEYS, 0, true).await;
    publish_trace_spans(store, 2, &trace_ids()).await;
}

/// Asserts that `field`'s slices in HEAD tile `[0, u64::MAX]` in exactly
/// [`SLICES`] slices, and that each inner bound pair is `(c - 1, c)` with
/// `c` the [`scanned_cut`] between the last key of the slice below and the
/// first key of the slice above, taken from the sorted `key8s`. Returns the
/// inner `key8_lo` values in ascending order.
fn assert_inner_bounds_cut_between(head: &SnapshotHead, field: &str, key8s: &[u64]) -> Vec<u64> {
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
    for (i, pair) in leaves.windows(2).enumerate() {
        let k_lo = key8s[(i + 1) * KEYS_PER_SLICE - 1];
        let k_hi = key8s[(i + 1) * KEYS_PER_SLICE];
        let c = scanned_cut(k_lo, k_hi);
        assert_eq!(
            (pair[0].key8_hi, pair[1].key8_lo),
            (c - 1, c),
            "{field}: the cut between {k_lo:#018x} and {k_hi:#018x}"
        );
    }
    leaves[1..].iter().map(|leaf| leaf.key8_lo).collect()
}

/// The fixture's key8s, ascending: the I64 field's at `gap`, then the Id16
/// field's.
fn fixture_key8s(gap: i64) -> (Vec<u64>, Vec<u64>) {
    let i64s = user_ids(gap)
        .iter()
        .map(|v| u64::from_be_bytes(key8_i64(*v)))
        .collect();
    let id16s = trace_ids()
        .iter()
        .map(|id| u64::from_be_bytes(key8_id16(id)))
        .collect();
    (i64s, id16s)
}

/// Runs the sparse fixture (keys 10 apart) under `config` and asserts the
/// bounds of both fields: every inner bound pair is `(c - 1, c)` with `c`
/// strictly between the neighbouring keys, and neither bound is a key, a
/// key less one or a key plus one. The I64 field's first cut, between -30
/// (`0x7fffffffffffffe2`) and -20 (`0x7fffffffffffffec`), is
/// `0x7fffffffffffffe8`: a midpoint cut would put `0x7fffffffffffffe7` there
/// and a cut at `k_lo + 1` `0x7fffffffffffffe3`. The Id16 field's first cut,
/// between `0x111100000000000a` and `0x1111000000000014`, is
/// `0x1111000000000010`. Returns both folds' reports, logs first.
async fn fold_sparse_and_assert_bounds(config: CatalogConfig) -> (FoldReport, FoldReport) {
    let store = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref(), 10).await;
    let catalog = Catalog::new(store.clone(), config).expect("catalog");
    let (i64s, id16s) = fixture_key8s(10);

    let logs = fold_through(&catalog, Signal::Logs, KIDX_HOUR).await;
    let head = read_signal_head(store.as_ref(), Signal::Logs).await;
    let inner = assert_inner_bounds_cut_between(&head, USER_ID, &i64s);
    assert_eq!(
        inner,
        vec![0x7fff_ffff_ffff_ffe8, 0x7fff_ffff_ffff_fff8],
        "user_id: the cuts between -30 and -20 and between -10 and 0"
    );

    let spans = fold_through(&catalog, Signal::Spans, KIDX_HOUR).await;
    let head = read_signal_head(store.as_ref(), Signal::Spans).await;
    let inner = assert_inner_bounds_cut_between(&head, ravel_rspan::TRACE_ID_FIELD, &id16s);
    assert_eq!(
        inner,
        vec![0x1111_0000_0000_0010, 0x1111_0000_0000_0020],
        "trace_id: the cuts between 0x...0a and 0x...14 and between 0x...1e and 0x...28"
    );

    for (field, head_signal, key8s) in [
        (USER_ID, Signal::Logs, &i64s),
        (ravel_rspan::TRACE_ID_FIELD, Signal::Spans, &id16s),
    ] {
        let head = read_signal_head(store.as_ref(), head_signal).await;
        let mut leaves: Vec<&SnapshotKeyIndexLeafRef> = head.parts[0]
            .key_index
            .iter()
            .filter(|leaf| leaf.field == field)
            .collect();
        leaves.sort_by_key(|leaf| leaf.key8_lo);
        for (i, pair) in leaves.windows(2).enumerate() {
            let k_lo = key8s[(i + 1) * KEYS_PER_SLICE - 1];
            let k_hi = key8s[(i + 1) * KEYS_PER_SLICE];
            let (lower_hi, upper_lo) = (pair[0].key8_hi, pair[1].key8_lo);
            assert!(
                lower_hi != k_lo && lower_hi != k_hi - 1,
                "{field}: lower key8_hi {lower_hi:#018x} is neither {k_lo:#018x} nor k_hi - 1"
            );
            assert!(
                upper_lo != k_hi && upper_lo != k_lo + 1,
                "{field}: upper key8_lo {upper_lo:#018x} is neither {k_hi:#018x} nor k_lo + 1"
            );
            assert!(
                !key8s.contains(&lower_hi) && !key8s.contains(&upper_lo),
                "{field}: no bound is a stored key"
            );
        }
    }
    (logs, spans)
}

/// Runs the dense fixture (`user_id` values 1 apart) under `config`: the I64
/// field's neighbouring keys differ by 1, so each cut is at the key, the
/// upper `key8_lo` the first key of its slice and the lower `key8_hi` the
/// last key of the slice below. This pins the residual the documents state.
async fn fold_dense_and_assert_bounds(config: CatalogConfig) -> FoldReport {
    let store = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref(), 1).await;
    let catalog = Catalog::new(store.clone(), config).expect("catalog");
    let (i64s, _) = fixture_key8s(1);
    let logs = fold_through(&catalog, Signal::Logs, KIDX_HOUR).await;
    let head = read_signal_head(store.as_ref(), Signal::Logs).await;
    let inner = assert_inner_bounds_cut_between(&head, USER_ID, &i64s);
    assert_eq!(
        inner,
        vec![i64s[KEYS_PER_SLICE], i64s[2 * KEYS_PER_SLICE]],
        "a dense I64 column cuts at the key: the stated residual"
    );
    let decoded: Vec<i64> = inner.iter().map(|lo| (lo ^ (1u64 << 63)) as i64).collect();
    assert_eq!(
        decoded,
        vec![-38, -36],
        "each inner key8_lo is a stored user id"
    );
    logs
}

/// ADR-4747 decision (g), #4754: under a pair budget of [`KEYS_PER_SLICE`]
/// and the default leaf body ceiling, only the pass end cuts: each pass but
/// the last ends at the cut between its highest key and the key it gave
/// up, and HEAD's next slice starts there. For both an I64 and an Id16
/// field with keys 10 apart, every inner bound falls between keys. A pass
/// end left at the given-up key fails it.
#[tokio::test]
async fn head_key_index_bounds_fall_between_keys_at_the_pass_end() {
    let config = CatalogConfig {
        key_index_build_max_pairs: KEYS_PER_SLICE as u64,
        ..kidx_config()
    };
    let (logs, spans) = fold_sparse_and_assert_bounds(config).await;
    for report in [&logs, &spans] {
        assert_eq!(report.key_index_build_passes, SLICES as u64, "{report:?}");
        assert_eq!(report.key_index_leaves_written, SLICES as u64, "{report:?}");
    }
    let dense = fold_dense_and_assert_bounds(config).await;
    assert_eq!(dense.key_index_build_passes, SLICES as u64, "{dense:?}");
}

/// ADR-4747 decision (g), #4754: under the default pair budget and a leaf
/// body ceiling of [`KEYS_PER_SLICE`] pairs, the build takes one pass and
/// only `split_sorted` cuts: each slice after the first starts at the cut
/// between the last key of the slice below and its own first key. For both
/// an I64 and an Id16 field with keys 10 apart, every inner bound falls
/// between keys.
#[tokio::test]
async fn head_key_index_bounds_fall_between_keys_at_the_leaf_ceiling() {
    let reset = CeilingReset;
    set_key_index_leaf_body_ceiling_for_test(Some(KEYS_PER_SLICE as u64 * pair_body_bytes()));
    let (logs, spans) = fold_sparse_and_assert_bounds(kidx_config()).await;
    let dense = fold_dense_and_assert_bounds(kidx_config()).await;
    drop(reset);
    for report in [&logs, &spans, &dense] {
        assert_eq!(report.key_index_build_passes, 1, "{report:?}");
        assert_eq!(report.key_index_leaves_written, SLICES as u64, "{report:?}");
    }
}
