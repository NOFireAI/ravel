//! ADR-4747 decision (g), #4754 item 2: wherever the fold cuts a field's
//! key-index slices, at the pass end or at the leaf body ceiling, a lookup
//! of any key8 selects exactly one slice, and that slice's leaf names
//! exactly the entries holding a present key and proves an absent one
//! absent. The sweep probes every fixture key, every absent key8 in every
//! gap under 16 wide, and in a wider gap its two ends, the slice bounds
//! that fall in it and the values beside them, and the value with the most
//! trailing zero bits in the gap's allowed cut range and its neighbours.

use super::*;

/// The pair budgets the sweep folds under: each fixture takes several
/// passes, and the leaf body ceiling of [`SWEEP_PAIRS_PER_SLICE`] pairs cuts
/// inside them.
const SWEEP_BUDGETS: [u64; 3] = [3, 5, 7];
/// Pairs one leaf body holds under the sweep's ceiling.
const SWEEP_PAIRS_PER_SLICE: u64 = 2;
/// A gap narrower than this has every absent key8 in it probed.
const FULL_GAP: u64 = 16;

/// Leaf body bytes of one fixture pair: an entry ordinal under 128 and block
/// 0 alone.
fn sweep_pair_body() -> u64 {
    encoded_entry_len(&KeyIndexLeafEntry {
        key8: [0u8; 8],
        entry_ordinal: 0,
        blocks: vec![0],
    })
}

/// Resets the test leaf body ceiling when dropped, so a failing assertion
/// does not leave it set on the thread.
struct SweepCeilingReset;

impl Drop for SweepCeilingReset {
    fn drop(&mut self) {
        set_key_index_leaf_body_ceiling_for_test(None);
    }
}

/// One fixture's keys: `user_id` values of a logs object or trace ids of a
/// spans object.
#[derive(Debug, Clone)]
pub(super) enum SweepKeys {
    I64(Vec<i64>),
    Id16(Vec<[u8; 16]>),
}

impl SweepKeys {
    fn key8s(&self) -> Vec<u64> {
        match self {
            SweepKeys::I64(values) => values
                .iter()
                .map(|v| u64::from_be_bytes(key8_i64(*v)))
                .collect(),
            SweepKeys::Id16(ids) => ids
                .iter()
                .map(|id| u64::from_be_bytes(key8_id16(id)))
                .collect(),
        }
    }

    /// Every third key, from the first: what writer 2 holds.
    fn thirds(&self) -> SweepKeys {
        match self {
            SweepKeys::I64(values) => SweepKeys::I64(values.iter().copied().step_by(3).collect()),
            SweepKeys::Id16(ids) => SweepKeys::Id16(ids.iter().copied().step_by(3).collect()),
        }
    }
}

/// `I64` values from `start`, each gap the next of `gaps`, cycled, for
/// `count` values.
pub(super) fn gapped_i64(start: i64, gaps: &[i64], count: usize) -> Vec<i64> {
    let mut values = vec![start];
    for gap in gaps.iter().cycle().take(count - 1) {
        let last = *values.last().expect("one value");
        values.push(last + gap);
    }
    values
}

/// `count` trace ids whose first 8 bytes are blake3 output, so neighbouring
/// keys are as far apart as hashed keys are.
pub(super) fn hashed_trace_ids(count: usize) -> Vec<[u8; 16]> {
    (0..count as u64)
        .map(|i| {
            let mut id = [0u8; 16];
            id.copy_from_slice(&blake3::hash(&i.to_le_bytes()).as_bytes()[..16]);
            id
        })
        .collect()
}

/// The fixtures: sparse `I64`, hashed `Id16`, dense `I64` (every gap 1),
/// mixed gaps of 1, 2, 3, 4 and 10, and the ends of the key space (key8 0
/// and `u64::MAX` both present, with small and large gaps next to them).
pub(super) fn sweep_fixtures() -> Vec<(&'static str, SweepKeys)> {
    vec![
        (
            "sparse i64",
            SweepKeys::I64(gapped_i64(-5_000, &[1_000, 777, 4_096], 12)),
        ),
        ("hashed id16", SweepKeys::Id16(hashed_trace_ids(12))),
        ("dense i64", SweepKeys::I64(gapped_i64(100, &[1], 12))),
        (
            "mixed gaps",
            SweepKeys::I64(gapped_i64(-17, &[1, 2, 3, 4, 10], 16)),
        ),
        (
            "key space ends",
            SweepKeys::I64(vec![
                i64::MIN,
                i64::MIN + 1,
                i64::MIN + 4,
                i64::MIN + 8,
                -1,
                0,
                1,
                i64::MAX - 8,
                i64::MAX - 4,
                i64::MAX - 1,
                i64::MAX,
            ]),
        ),
    ]
}

/// The value with the most trailing zero bits in `a..=b`, `a <= b`, by
/// clearing low bits of `b` while the result stays at or above `a`.
pub(super) fn most_trailing_zeros_in(a: u64, b: u64) -> u64 {
    for t in (0..64).rev() {
        let m = (b >> t) << t;
        if m >= a {
            return m;
        }
    }
    b
}

/// The key8s the sweep probes for `keys` against the slice bounds `bounds`
/// (every inner `key8_lo`): every key, 0 and `u64::MAX`, the key8 just
/// past either end of the keys, and per gap between neighbouring keys
/// either every absent key8 in it (when under [`FULL_GAP`] wide) or its two
/// ends, each bound in it with its two neighbours, and the most
/// trailing-zeros value of `k_lo + 2..=k_hi - 1` with its two neighbours.
pub(super) fn sweep_probes(keys: &BTreeSet<u64>, bounds: &[u64]) -> BTreeSet<u64> {
    let mut probes: BTreeSet<u64> = keys.clone();
    probes.insert(0);
    probes.insert(u64::MAX);
    if let (Some(first), Some(last)) = (keys.first(), keys.last()) {
        probes.insert(first.saturating_sub(1));
        probes.insert(last.saturating_add(1));
    }
    let sorted: Vec<u64> = keys.iter().copied().collect();
    for pair in sorted.windows(2) {
        let (lo, hi) = (pair[0], pair[1]);
        if hi - lo < FULL_GAP {
            probes.extend(lo + 1..hi);
            continue;
        }
        probes.insert(lo + 1);
        probes.insert(hi - 1);
        let m = most_trailing_zeros_in(lo + 2, hi - 1);
        probes.extend([m - 1, m, m + 1]);
        for &b in bounds.iter().filter(|&&b| lo < b && b <= hi) {
            probes.extend([b - 1, b, b.saturating_add(1)]);
        }
    }
    probes
}

/// Folds `keys` under `max_pairs` and the sweep's leaf body ceiling, then
/// probes every key8 of [`sweep_probes`]: exactly one of the field's slices
/// holds it, [`select_key_index_slice`] picks that slice, and the probe
/// through the stored leaf names exactly the entries holding a present key,
/// at block 0, and answers an absent one as absent. Writer 1 holds every
/// key and writer 2 every third. Returns the field's slice bounds as
/// `(key8_lo, key8_hi)`, ascending, and the fold's report.
pub(super) async fn fold_and_sweep(
    what: &str,
    keys: &SweepKeys,
    max_pairs: u64,
) -> (Vec<(u64, u64)>, FoldReport) {
    let store = Arc::new(MemoryStore::new());
    let (signal, field, key_type) = match keys {
        SweepKeys::I64(_) => (Signal::Logs, USER_ID, KeyType::I64),
        SweepKeys::Id16(_) => (Signal::Spans, ravel_rspan::TRACE_ID_FIELD, KeyType::Id16),
    };
    if signal == Signal::Logs {
        declare_user_id_key_index(store.as_ref()).await;
    }
    for (seq, own) in [(1u64, keys.clone()), (2, keys.thirds())] {
        match own {
            SweepKeys::I64(values) => {
                publish_user_id_logs(
                    store.as_ref(),
                    seq,
                    KIDX_HOUR,
                    &values,
                    values.len(),
                    0,
                    true,
                )
                .await;
            }
            SweepKeys::Id16(ids) => {
                publish_trace_spans(store.as_ref(), seq, &ids).await;
            }
        }
    }
    let catalog = Catalog::new(
        store.clone(),
        CatalogConfig {
            key_index_build_max_pairs: max_pairs,
            ..kidx_config()
        },
    )
    .expect("catalog");
    let reset = SweepCeilingReset;
    set_key_index_leaf_body_ceiling_for_test(Some(SWEEP_PAIRS_PER_SLICE * sweep_pair_body()));
    let report = fold_through(&catalog, signal, KIDX_HOUR).await;
    drop(reset);

    let head = read_signal_head(store.as_ref(), signal).await;
    assert_eq!(head.parts.len(), 1, "{what}: one hour, one part");
    let part = &head.parts[0];
    let ordinals = part_ordinals(store.as_ref(), part).await;
    let mut holders: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for (seq, own) in [(1u64, keys.clone()), (2, keys.thirds())] {
        for key in own.key8s() {
            holders.entry(key).or_default().push(ordinals[&seq]);
        }
    }
    let mut bounds: Vec<(u64, u64)> = part
        .key_index
        .iter()
        .filter(|leaf| leaf.field == field)
        .map(|leaf| (leaf.key8_lo, leaf.key8_hi))
        .collect();
    bounds.sort_unstable();
    let inner: Vec<u64> = bounds.iter().skip(1).map(|&(lo, _)| lo).collect();
    let present: BTreeSet<u64> = holders.keys().copied().collect();
    let request = KeyIndexLeafRequest {
        tenant_hash: tenant(),
        signal,
        part_blake3: &part.blake3,
        part_entry_count: part.entry_count,
        field,
        key_type,
    };
    for key in sweep_probes(&present, &inner) {
        let key8 = key.to_be_bytes();
        let holding: Vec<&SnapshotKeyIndexLeafRef> = part
            .key_index
            .iter()
            .filter(|leaf| leaf.field == field && leaf.key8_lo <= key && key <= leaf.key8_hi)
            .collect();
        assert_eq!(
            holding.len(),
            1,
            "{what}, budget {max_pairs}: key8 {key:#018x} lies in exactly one slice of {bounds:x?}"
        );
        let selected = select_key_index_slice(&part.key_index, field, &key8)
            .expect("the field's slices tile")
            .expect("the part has a leaf for the field");
        assert_eq!(
            selected, holding[0],
            "{what}, budget {max_pairs}: key8 {key:#018x}"
        );
        let probe = catalog
            .probe_key_index_leaf(selected, &request, &key8, &KeyIndexLeafLimits::default())
            .await
            .expect("no isolation breach");
        let expected = match holders.get(&key) {
            Some(entries) => matches(
                &entries
                    .iter()
                    .map(|&ordinal| (ordinal, &[0u32][..]))
                    .collect::<Vec<_>>(),
                &[],
            ),
            None => KeyIndexLeafProbe::Absent {
                uncovered_entry_ordinals: Vec::new(),
            },
        };
        assert_eq!(
            probe, expected,
            "{what}, budget {max_pairs}: key8 {key:#018x} in slice [{:#018x}, {:#018x}]",
            selected.key8_lo, selected.key8_hi
        );
    }
    (bounds, report)
}

/// ADR-4747 decision (g), #4754 item 2: the full sweep. Each fixture at each
/// budget takes at least three passes, and the leaf body ceiling cuts inside
/// at least one of them, so both cut sites put bounds in HEAD; every probe
/// selects one slice and answers exactly.
#[tokio::test]
async fn every_key8_selects_one_slice_and_the_leaf_answers_it_exactly() {
    for (what, keys) in sweep_fixtures() {
        for max_pairs in SWEEP_BUDGETS {
            let (bounds, report) = fold_and_sweep(what, &keys, max_pairs).await;
            assert!(
                report.key_index_build_passes >= 3,
                "{what}, budget {max_pairs}: several passes: {report:?}"
            );
            assert!(
                bounds.len() as u64 > report.key_index_build_passes,
                "{what}, budget {max_pairs}: the ceiling cut inside a pass: {} slices, {report:?}",
                bounds.len()
            );
        }
    }
}
