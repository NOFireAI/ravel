//! What the SERIES_META branch's catalog decode returns, charges and builds
//! for a selector that holds a matcher other than a non-empty equality
//! (issue #5943).

use proptest::prelude::*;
use ravel_segment::{
    ReaderLimits, SAMPLE_PROVENANCE_BYTES, SegmentError, decode_catalog_v4, open_from_full,
};
use ravel_types::Sample;

use super::*;

const NAME: &str = "__name__";

/// One series: its labels, and for each run its samples and whether it carries
/// per-sample provenance.
type Series = (Vec<(&'static str, &'static str)>, Vec<(usize, bool)>);

/// A part's location and its three catalog sections as stored.
struct Part {
    loc: FooterLocation,
    dict: Vec<u8>,
    ids: Vec<u8>,
    meta: Vec<u8>,
}

impl Part {
    /// Every flagged sample of the part has a record of its own, so records
    /// given to another series do not compare equal.
    fn write(series: &[Series]) -> Self {
        let mut next = 0u32;
        let inputs = series
            .iter()
            .enumerate()
            .map(|(i, (pairs, runs))| {
                let mut raw = [0u8; 16];
                raw[8..].copy_from_slice(&(i as u64).to_be_bytes());
                let id = SeriesId(raw);
                let labels = LabelSet::new(
                    pairs
                        .iter()
                        .map(|(name, value)| Label {
                            name: (*name).to_string(),
                            value: (*value).to_string(),
                        })
                        .collect(),
                )
                .expect("labels");
                let runs = runs
                    .iter()
                    .map(|&(samples, flagged)| {
                        let values = SeriesValues::Scalar(
                            (0..samples)
                                .map(|k| Sample {
                                    ts_ns: 100 + k as i64,
                                    value: k as f64,
                                })
                                .collect(),
                        );
                        let provenance = flagged.then(|| {
                            (0..samples)
                                .map(|_| {
                                    next += 1;
                                    SampleProvenance {
                                        created_unix_ns: 1 + i64::from(next % 5),
                                        // Past `i64::MAX` on every third.
                                        writer_epoch: u64::from(next.is_multiple_of(3)) << 63 | 7,
                                        writer_seq: u64::from(next),
                                        in_page_index: next * 3,
                                    }
                                })
                                .collect()
                        });
                        RunInputV7 {
                            run: encode_run_v4(&id, 1, 1, 1, &values).expect("run"),
                            provenance,
                        }
                    })
                    .collect();
                SeriesInputV7 {
                    series_id: id,
                    labels,
                    value_kind: ValueKind::Scalar,
                    runs,
                }
            })
            .collect();
        let bytes = SegmentWriter::write_v7_with_provenance(
            inputs,
            SegmentIdentity {
                tenant_hash: [7; 16],
                shard: 0,
                writer_id: "matchers".to_string(),
                writer_epoch: 1,
                writer_seq: 1,
            },
            IngestBounds {
                min_ingest_ts_ns: 0,
                max_ingest_ts_ns: 100,
            },
            CompactionMetaV4 {
                ingest_hour_bucket: 1,
                input_set_hash: [0x33; 32],
                part_index: 0,
                level: 1,
            },
            Vec::new(),
        )
        .expect("write")
        .bytes;
        let loc = open_from_full(&bytes, ReaderLimits::default()).expect("open");
        let stored = |kind| {
            let (offset, len) = section_range(&loc.footer, kind).expect("section");
            bytes[offset as usize..(offset + len) as usize].to_vec()
        };
        Self {
            dict: stored(SECTION_LABEL_DICT),
            ids: stored(SECTION_SERIES_IDS),
            meta: stored(SECTION_SERIES_META),
            loc,
        }
    }

    fn whole(&self) -> Vec<SeriesEntryV4> {
        decode_catalog_v4(
            &self.loc.footer,
            self.loc.version,
            &self.dict,
            &self.ids,
            &self.meta,
            ReaderLimits::default(),
        )
        .expect("valid")
    }

    /// What a sample read decodes for `matchers`, with what it admitted.
    fn select(&self, matchers: &[LabelMatcher]) -> Selection {
        let mut ledger = Ledger::default();
        let (entries, built) = decode_series_meta_catalog(
            &self.loc,
            &self.dict,
            &self.ids,
            &self.meta,
            matchers,
            ReaderLimits::default(),
            &mut ledger,
        )
        .expect("valid");
        Selection {
            entries,
            built,
            admitted: ledger.admitted,
        }
    }
}

struct Selection {
    entries: Vec<SeriesEntryV4>,
    /// Label sets built.
    built: usize,
    /// Each admission of the decode, in order.
    admitted: Vec<u64>,
}

impl Selection {
    /// The last byte of each returned series' id, its position in the part.
    fn series(&self) -> Vec<u8> {
        self.entries
            .iter()
            .map(|e| e.entry.series_id.0[15])
            .collect()
    }
}

/// Admits everything and keeps every admission.
#[derive(Default)]
struct Ledger {
    admitted: Vec<u64>,
}

impl CatalogCharge for Ledger {
    fn admit(&mut self, bytes: u64) -> bool {
        self.admitted.push(bytes);
        true
    }

    fn release(&mut self, bytes: u64) {
        panic!("a whole-section decode releases nothing, got {bytes}");
    }
}

/// Four series of metric `m` and one of `n`, 46 samples of which 43 flagged:
/// 3, 7, 11, 9 and 13 in series order. Series 2 has no `zone`; series 3 also
/// has a run of 3 samples without provenance.
fn fixture() -> Part {
    Part::write(&[
        (
            vec![(NAME, "m"), ("job", "api-1"), ("zone", "a")],
            vec![(3, true)],
        ),
        (
            vec![(NAME, "m"), ("job", "web"), ("zone", "b")],
            vec![(7, true)],
        ),
        (
            vec![(NAME, "m"), ("job", "api-2")],
            vec![(5, true), (6, true)],
        ),
        (
            vec![(NAME, "m"), ("job", "db"), ("zone", "a")],
            vec![(9, true), (3, false)],
        ),
        (
            vec![(NAME, "n"), ("job", "api-1"), ("zone", "a")],
            vec![(13, true)],
        ),
    ])
}

fn re(name: &str, pattern: &str) -> LabelMatcher {
    LabelMatcher::regex(name, pattern).expect("regex")
}

fn nre(name: &str, pattern: &str) -> LabelMatcher {
    LabelMatcher::not_regex(name, pattern).expect("regex")
}

/// An equality and a regex admit 32 B for each of the 14 flagged samples of
/// the two series both accept, in one admission, and build a label set for
/// each of the four series the equality leaves.
///
/// FLIP: a decoder that does not ask the predicate before the tail returns the
/// same two series once they are filtered and admits 30 samples, 960 B; the
/// whole decode admits 43 samples, 1,376 B.
#[test]
fn a_mixed_selector_charges_only_the_accepted_series() {
    let part = fixture();
    let got = part.select(&[LabelMatcher::equal(NAME, "m"), re("job", "api.*")]);
    assert_eq!(got.series(), [0, 2]);
    assert_eq!(got.admitted, [(3 + 11) * 32]);
    assert_eq!(got.admitted, [448]);
    assert_eq!(got.built, 4);

    let got = part.select(&[LabelMatcher::equal(NAME, "m"), nre("job", "api.*|web")]);
    assert_eq!(got.series(), [3]);
    assert_eq!(got.admitted, [9 * 32], "the run without provenance is free");
    assert_eq!(got.built, 4);

    // Both equalities hold for series 0 and 3; neither passes the regex.
    let got = part.select(&[
        LabelMatcher::equal(NAME, "m"),
        LabelMatcher::equal("zone", "a"),
        re("job", "nothing"),
    ]);
    assert_eq!(got.series(), [0u8; 0]);
    assert_eq!(got.admitted, [0u64; 0]);
    assert_eq!(got.built, 2);

    // A value the dictionary does not hold leaves no series to ask about.
    let got = part.select(&[LabelMatcher::equal("zone", "absent"), re("job", ".*")]);
    assert_eq!(got.series(), [0u8; 0]);
    assert_eq!(got.admitted, [0u64; 0]);
    assert_eq!(got.built, 0);
}

/// Without an equality every series is asked about, and still only the
/// accepted ones are charged.
#[test]
fn a_regex_only_selector_charges_only_the_accepted_series() {
    let part = fixture();
    let got = part.select(&[re(NAME, "m"), re("job", "api.*")]);
    assert_eq!(got.series(), [0, 2]);
    assert_eq!(got.admitted, [448]);
    assert_eq!(got.built, 5);

    let got = part.select(&[LabelMatcher::not_equal(NAME, "m")]);
    assert_eq!(got.series(), [4]);
    assert_eq!(got.admitted, [13 * 32]);
    assert_eq!(got.built, 5);

    // The empty set is the whole decode.
    let got = part.select(&[]);
    assert_eq!(got.series(), [0, 1, 2, 3, 4]);
    assert_eq!(got.admitted, [43 * 32]);
    assert_eq!(got.built, 5);
}

/// `zone=""` matches the series without a `zone`, alone and beside an
/// equality, and a value it cannot match rules that series out.
///
/// FLIP: passing the empty-value equality to the decoder as a pair returns no
/// series, since no LABEL_DICT entry is empty.
#[test]
fn an_empty_value_matcher_keeps_the_series_without_the_label() {
    let part = fixture();
    let empty = LabelMatcher::equal("zone", "");
    let got = part.select(std::slice::from_ref(&empty));
    assert_eq!(got.series(), [2]);
    assert_eq!(got.admitted, [11 * 32]);
    assert_eq!(got.built, 5);

    let got = part.select(&[LabelMatcher::equal(NAME, "m"), empty.clone()]);
    assert_eq!(got.series(), [2]);
    assert_eq!(got.admitted, [11 * 32]);
    assert_eq!(got.built, 4);

    let got = part.select(&[LabelMatcher::equal(NAME, "n"), empty]);
    assert_eq!(got.series(), [0u8; 0]);
    assert_eq!(got.admitted, [0u64; 0]);
    assert_eq!(got.built, 1);

    // A label no series has: every series satisfies the matcher.
    let got = part.select(&[LabelMatcher::equal("absent", "")]);
    assert_eq!(got.series(), [0, 1, 2, 3, 4]);
}

/// A charge one byte short of the accepted series' records refuses the decode,
/// and one that holds exactly those admits it.
#[test]
fn a_mixed_selector_is_refused_one_byte_below_its_own_records() {
    struct Limit(u64);
    impl CatalogCharge for Limit {
        fn admit(&mut self, bytes: u64) -> bool {
            bytes <= self.0
        }
        fn release(&mut self, _bytes: u64) {}
    }
    let part = fixture();
    let matchers = [LabelMatcher::equal(NAME, "m"), re("job", "api.*")];
    let decode = |limit| {
        decode_series_meta_catalog(
            &part.loc,
            &part.dict,
            &part.ids,
            &part.meta,
            &matchers,
            ReaderLimits::default(),
            &mut Limit(limit),
        )
        .map(|(entries, _)| entries.len())
    };
    assert_eq!(decode(447), Err(SegmentError::CatalogChargeRefused));
    assert_eq!(decode(448), Ok(2));
}

fn run() -> impl Strategy<Value = (usize, bool)> {
    (1usize..6, any::<bool>())
}

/// Each of `l0`, `l1` and `l2` may be missing, so a part holds up to eight
/// schemas.
fn series() -> impl Strategy<Value = Series> {
    let value = || prop::sample::select(vec![None, Some("a"), Some("b"), Some("ab")]);
    (
        prop::sample::select(vec!["m", "n"]),
        [value(), value(), value()],
        prop::collection::vec(run(), 1..4),
    )
        .prop_map(|(metric, values, runs)| {
            let mut labels = vec![(NAME, metric)];
            labels.extend(
                ["l0", "l1", "l2"]
                    .into_iter()
                    .zip(values)
                    .filter_map(|(name, value)| Some((name, value?))),
            );
            (labels, runs)
        })
}

/// A matcher on a label of the part or on `absent`, which no series has. The
/// operand is a literal for two operators and a pattern for the other two;
/// both lists hold the empty string, and `zz` is in no dictionary.
fn matcher() -> impl Strategy<Value = LabelMatcher> {
    let name = || prop::sample::select(vec![NAME, "l0", "l0", "l1", "l2", "absent"]);
    let literal = || prop::sample::select(vec!["", "a", "b", "ab", "m", "zz"]);
    let pattern = || {
        prop::sample::select(vec![
            "", ".*", ".+", "a.*", "a|b", "|b", "m|n", "[^a]*", "zz",
        ])
    };
    prop_oneof![
        3 => (name(), literal()).prop_map(|(n, v)| LabelMatcher::equal(n, v)),
        1 => (name(), literal()).prop_map(|(n, v)| LabelMatcher::not_equal(n, v)),
        2 => (name(), pattern()).prop_map(|(n, p)| re(n, p)),
        1 => (name(), pattern()).prop_map(|(n, p)| nre(n, p)),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Over random parts and matcher sets the decode returns what the whole
    /// decode followed by `matches_series` returns, in the same order with the
    /// same runs and provenance, admits the records of those series in one
    /// admission or none, and builds a label set for each series the non-empty
    /// equalities leave. Every field compared is an integer, a string or an
    /// enum, so equality is equality of bits.
    #[test]
    fn a_predicate_decode_returns_the_filtered_whole_decode(
        series in prop::collection::vec(series(), 1..10),
        matchers in prop::collection::vec(matcher(), 0..5),
    ) {
        let part = Part::write(&series);
        let whole = part.whole();
        prop_assert_eq!(whole.len(), series.len());
        let equalities: Vec<LabelMatcher> = matchers
            .iter()
            .filter(|m| m.op == MatchOp::Eq && !m.value.is_empty())
            .cloned()
            .collect();
        let left = whole
            .iter()
            .filter(|e| matches_series(&equalities, &e.entry.labels))
            .count();
        let want: Vec<SeriesEntryV4> = whole
            .into_iter()
            .filter(|e| matches_series(&matchers, &e.entry.labels))
            .collect();
        let records: u64 = want
            .iter()
            .flat_map(|e| e.per_sample_provenance.iter().flatten())
            .map(|records| records.len() as u64)
            .sum();

        let got = part.select(&matchers);
        prop_assert_eq!(got.entries, want);
        let admitted: Vec<u64> =
            (records > 0).then_some(records * SAMPLE_PROVENANCE_BYTES).into_iter().collect();
        prop_assert_eq!(got.admitted, admitted);
        prop_assert_eq!(got.built, left);
    }
}
