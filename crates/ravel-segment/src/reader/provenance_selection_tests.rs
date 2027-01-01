//! What the whole-section catalog decoders keep, check and charge of the
//! per-sample provenance extension when a selector matches some series, all or
//! none (issue #4861).
//!
//! [`array_decode`] is the decode the streaming parser replaced: every column
//! into an array, then a record for every flagged sample. The tests hold the
//! streaming parser's records and errors to it.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use proptest::prelude::*;
use ravel_codec::encoding::{Enc, encode_i64};
use ravel_proto::segment::v1::Footer;
use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId};

use super::{
    RunProvenance, SampleProvenance, SeriesEntryV4, check_provenance_live_budget,
    decode_catalog_filtered_v4_charged, decode_catalog_matching_v4,
    decode_catalog_matching_v4_charged, decode_catalog_v4, decode_catalog_v4_charged,
    decode_counter, decode_section_bytes, find_section, index_label_dict, open_from_full,
    parse_provenance_extension, parse_schema_list_v2, take_block, take_encoded_i64_block,
    take_series_provenance, take_u32_le,
};
use crate::catalog_charge::{CatalogCharge, Uncharged, provenance_bytes};
use crate::error::SegmentError;
use crate::format::{ReaderLimits, compression, section_kind};
use crate::varint::write_uvarint;
use crate::writer::{
    CompactionMetaV4, IngestBounds, RunInputV7, SegmentIdentity, SegmentWriter, SeriesInputV7,
    encode_run_v4,
};

/// The extension as the reader decoded it before it streamed the columns.
fn array_decode(
    meta_bytes: &[u8],
    pos: &mut usize,
    footer: &Footer,
    sample_count: &[u32],
    limits: ReaderLimits,
) -> Result<Vec<Option<Vec<SampleProvenance>>>, SegmentError> {
    let presence = take_encoded_i64_block(meta_bytes, pos, sample_count.len())?;
    let mut total: u64 = 0;
    let mut any_present = false;
    for (&flag, &sc) in presence.iter().zip(sample_count) {
        match flag {
            0 => {}
            1 => {
                any_present = true;
                total += u64::from(sc);
            }
            other => {
                return Err(SegmentError::InvalidProvenancePresence(
                    u64::try_from(other).unwrap_or(u64::MAX),
                ));
            }
        }
    }
    if !any_present {
        return Err(SegmentError::EmptyProvenanceExtension);
    }
    check_provenance_live_budget(total, limits)?;
    let total = total as usize;
    let created_delta = take_encoded_i64_block(meta_bytes, pos, total)?;
    let epoch = take_encoded_i64_block(meta_bytes, pos, total)?;
    let seq = take_encoded_i64_block(meta_bytes, pos, total)?;
    let in_page_index = take_encoded_i64_block(meta_bytes, pos, total)?;

    let mut out = Vec::new();
    let mut cursor = 0usize;
    for (&flag, &sc) in presence.iter().zip(sample_count) {
        if flag == 0 {
            out.push(None);
            continue;
        }
        let mut column = Vec::new();
        for _ in 0..sc {
            let created = i64::try_from(
                i128::from(footer.base_created_unix_ns) + i128::from(created_delta[cursor]),
            )
            .map_err(|_| SegmentError::ProvenanceBoundsOverflow)?;
            let index =
                u32::try_from(in_page_index[cursor]).map_err(|_| SegmentError::FieldOverflow)?;
            column.push(SampleProvenance {
                created_unix_ns: created,
                writer_epoch: epoch[cursor] as u64,
                writer_seq: seq[cursor] as u64,
                in_page_index: index,
            });
            cursor += 1;
        }
        out.push(Some(column));
    }
    Ok(out)
}

/// One run: its samples, and whether it carries per-sample provenance.
#[derive(Debug, Clone, Copy)]
struct Run {
    samples: usize,
    flagged: bool,
}

const fn flagged(samples: usize) -> Run {
    Run {
        samples,
        flagged: true,
    }
}

const fn plain(samples: usize) -> Run {
    Run {
        samples,
        flagged: false,
    }
}

/// One series: metric name, the value of its `zone` label and its runs.
type Series = (&'static str, &'static str, Vec<Run>);

/// A part's catalog, with SERIES_META held inflated.
struct Catalog {
    footer: Footer,
    version: u16,
    dict: Vec<u8>,
    ids: Vec<u8>,
    meta: Vec<u8>,
}

impl Catalog {
    /// Writes `series`, the `i`-th flagged sample of the part carrying
    /// `record(i)`.
    fn write(series: &[Series], record: impl Fn(usize) -> SampleProvenance) -> Self {
        let mut next = 0usize;
        let inputs = series
            .iter()
            .enumerate()
            .map(|(i, (name, zone, runs))| {
                let mut raw = [0u8; 16];
                raw[8..].copy_from_slice(&(i as u64).to_be_bytes());
                let id = SeriesId(raw);
                let label = |name: &str, value: String| Label {
                    name: name.to_string(),
                    value,
                };
                let labels = LabelSet::new(vec![
                    label(METRIC_NAME_LABEL, (*name).to_string()),
                    label("idx", format!("i{i}")),
                    label("zone", (*zone).to_string()),
                ])
                .expect("labels");
                let runs = runs
                    .iter()
                    .enumerate()
                    .map(|(r, run)| {
                        let samples = (0..run.samples)
                            .map(|k| Sample {
                                ts_ns: 100 + k as i64,
                                value: k as f64,
                            })
                            .collect();
                        let values = crate::SeriesValues::Scalar(samples);
                        let created = BASE_CREATED + r as i64;
                        RunInputV7 {
                            run: encode_run_v4(&id, created, 1, 1, &values).expect("run"),
                            provenance: run.flagged.then(|| {
                                let from = next;
                                next += run.samples;
                                (from..next).map(&record).collect()
                            }),
                        }
                    })
                    .collect();
                SeriesInputV7 {
                    series_id: id,
                    labels,
                    value_kind: crate::ValueKind::Scalar,
                    runs,
                }
            })
            .collect();
        let bytes = SegmentWriter::write_v7_with_provenance(
            inputs,
            SegmentIdentity {
                tenant_hash: [0x2A; 16],
                shard: 0,
                writer_id: "selection".to_string(),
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
        let location = open_from_full(&bytes, ReaderLimits::default()).expect("open");
        let stored = |kind| {
            let section = find_section(&location.footer, kind).expect("section");
            let from = section.offset as usize;
            let stored = &bytes[from..from + section.len as usize];
            decode_section_bytes(section, stored, ReaderLimits::default()).expect("inflate")
        };
        let (dict, ids, meta) = (
            stored(section_kind::LABEL_DICT),
            stored(section_kind::SERIES_IDS),
            stored(section_kind::SERIES_META),
        );
        Self {
            footer: location.footer,
            version: location.version,
            dict,
            ids,
            meta,
        }
    }

    /// The footer with its three catalog sections described as the bytes held
    /// here, uncompressed.
    fn footer(&self) -> Footer {
        let mut footer = self.footer.clone();
        for section in &mut footer.sections {
            let bytes = match section.kind {
                section_kind::LABEL_DICT => &self.dict,
                section_kind::SERIES_IDS => &self.ids,
                section_kind::SERIES_META => &self.meta,
                _ => continue,
            };
            section.len = bytes.len() as u64;
            section.uncompressed_len = bytes.len() as u64;
            section.comp = compression::NONE;
            section.crc32c = crc32c::crc32c(bytes);
        }
        footer
    }

    fn matching_charged(
        &self,
        equals: &[(&str, &str)],
        limits: ReaderLimits,
        charge: &mut dyn CatalogCharge,
    ) -> Result<Vec<SeriesEntryV4>, SegmentError> {
        decode_catalog_matching_v4_charged(
            &self.footer(),
            self.version,
            &self.dict,
            &self.ids,
            &self.meta,
            equals,
            limits,
            charge,
        )
    }

    fn matching(&self, equals: &[(&str, &str)]) -> Result<Vec<SeriesEntryV4>, SegmentError> {
        decode_catalog_matching_v4(
            &self.footer(),
            self.version,
            &self.dict,
            &self.ids,
            &self.meta,
            equals,
            ReaderLimits::default(),
        )
    }

    /// The entries and the label sets built of a decode by `equals` and
    /// `accepts`.
    fn filtered(
        &self,
        equals: &[(&str, &str)],
        accepts: &dyn Fn(&LabelSet) -> bool,
    ) -> Result<(Vec<SeriesEntryV4>, usize), SegmentError> {
        decode_catalog_filtered_v4_charged(
            &self.footer(),
            self.version,
            &self.dict,
            &self.ids,
            &self.meta,
            equals,
            accepts,
            ReaderLimits::default(),
            &mut Uncharged,
        )
    }

    fn whole(&self) -> Result<Vec<SeriesEntryV4>, SegmentError> {
        decode_catalog_v4(
            &self.footer(),
            self.version,
            &self.dict,
            &self.ids,
            &self.meta,
            ReaderLimits::default(),
        )
    }

    /// Where blocks 3 to 16, counted from 1, start and end in `meta`, then
    /// where the extension starts.
    fn layout(&self) -> (Vec<std::ops::Range<usize>>, usize) {
        let index = index_label_dict(&self.dict).expect("dict");
        let mut pos = 0usize;
        parse_schema_list_v2(&self.meta, &mut pos, &self.dict, &index).expect("schemas");
        take_u32_le(&self.meta, &mut pos).expect("run_total");
        let blocks = (0..16)
            .map(|_| {
                let from = pos;
                take_block(&self.meta, &mut pos).expect("block");
                from..pos
            })
            .collect();
        (blocks, pos)
    }

    /// The part with its extension replaced by `blocks`.
    fn with_extension(&self, blocks: &[Vec<u8>]) -> Self {
        let (_, at) = self.layout();
        let mut meta = self.meta[..at].to_vec();
        meta.extend(blocks.concat());
        Self {
            footer: self.footer.clone(),
            version: self.version,
            dict: self.dict.clone(),
            ids: self.ids.clone(),
            meta,
        }
    }

    /// Block `number` (1 to 16) replaced by a `block_len`-prefixed `body`.
    fn with_block(&self, number: usize, body: &[u8]) -> Self {
        let (blocks, _) = self.layout();
        let at = blocks[number - 1].clone();
        let mut meta = self.meta[..at.start].to_vec();
        write_uvarint(&mut meta, body.len() as u64);
        meta.extend_from_slice(body);
        meta.extend_from_slice(&self.meta[at.end..]);
        Self {
            footer: self.footer.clone(),
            version: self.version,
            dict: self.dict.clone(),
            ids: self.ids.clone(),
            meta,
        }
    }
}

/// The run-wide creation time the written parts start from, which is their
/// footer's `base_created_unix_ns`: 1, so a created delta of `i64::MAX`
/// overflows.
const BASE_CREATED: i64 = 1;

/// Records every admission and release, refusing an admission past `limit`.
struct Ledger {
    limit: u64,
    held: u64,
    events: Vec<(&'static str, u64)>,
}

impl Ledger {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            held: 0,
            events: Vec::new(),
        }
    }
}

impl CatalogCharge for Ledger {
    fn admit(&mut self, bytes: u64) -> bool {
        let admitted = self.held + bytes <= self.limit;
        self.events
            .push((if admitted { "admit" } else { "refused" }, bytes));
        if admitted {
            self.held += bytes;
        }
        admitted
    }

    fn release(&mut self, bytes: u64) {
        self.events.push(("release", bytes));
        self.held -= bytes;
    }
}

/// Three series with flagged runs around one without: 3, then 2 and 4, then 5
/// flagged samples, 14 in all.
fn fixture() -> (Catalog, [Vec<i64>; 5]) {
    let series: [Series; 4] = [
        ("m", "a", vec![flagged(3)]),
        ("m", "b", vec![plain(7)]),
        ("m", "c", vec![flagged(2), plain(6), flagged(4)]),
        ("n", "d", vec![flagged(5)]),
    ];
    let record = |i: usize| SampleProvenance {
        created_unix_ns: BASE_CREATED + [0, 5, 2][i % 3] + i as i64,
        writer_epoch: 7,
        writer_seq: 10 + i as u64 / 4,
        in_page_index: i as u32 % 5,
    };
    let catalog = Catalog::write(&series, record);
    let records: Vec<SampleProvenance> = (0..14).map(record).collect();
    let column =
        |of: fn(&SampleProvenance) -> i64| -> Vec<i64> { records.iter().map(of).collect() };
    let columns = [
        vec![1, 0, 1, 0, 1, 1],
        column(|r| r.created_unix_ns - BASE_CREATED),
        column(|r| r.writer_epoch as i64),
        column(|r| r.writer_seq as i64),
        column(|r| i64::from(r.in_page_index)),
    ];
    (catalog, columns)
}

/// The position of the fixture's last flagged sample, and of one in each
/// series that has any.
const LAST_SAMPLE: usize = 13;
const FLAGGED_SERIES_SAMPLES: [usize; 3] = [1, 6, LAST_SAMPLE];

/// Selectors over the fixture: each series with flagged runs, the one without,
/// one metric, every series, and nothing for each way to match nothing.
const SELECTORS: [&[(&str, &str)]; 9] = [
    &[("zone", "a")],
    &[("zone", "c")],
    &[("zone", "d")],
    &[("zone", "b")],
    &[(METRIC_NAME_LABEL, "m")],
    &[],
    &[("zone", "absent")],
    &[("absent", "a")],
    &[(METRIC_NAME_LABEL, "a")],
];

/// The `block_len`-prefixed block of an `Enc` tag byte and a payload.
fn block(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    write_uvarint(&mut out, 1 + payload.len() as u64);
    out.push(tag);
    out.extend_from_slice(payload);
    out
}

fn encoded_block(values: &[i64]) -> Vec<u8> {
    let (enc, payload) = encode_i64(values);
    block(enc.to_u8(), &payload)
}

/// A defect of one extension block.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Defect {
    /// The section ends where the block should start.
    Missing,
    /// The block's length prefix is zero, so it has no tag.
    Empty,
    /// An unknown tag.
    Tag(u8),
    /// A registered tag that is not an integer codec.
    NotInteger,
    /// The payload is one value short.
    Short,
    /// The payload has one byte more than its values.
    Trailing,
    /// The value at a sample (or run, for the presence column).
    Value(usize, i64),
}

fn damage(values: &[i64], defect: Defect) -> Vec<u8> {
    match defect {
        Defect::Missing => unreachable!("handled by `damaged`"),
        Defect::Empty => vec![0],
        Defect::Tag(tag) => block(tag, &[]),
        Defect::NotInteger => block(Enc::ColumnRef.to_u8(), &[0, 0]),
        Defect::Short => {
            let plain: Vec<u8> = values[1..].iter().flat_map(|&v| plain_varint(v)).collect();
            block(Enc::Plain.to_u8(), &plain)
        }
        Defect::Trailing => {
            let (enc, mut payload) = encode_i64(values);
            payload.push(0);
            block(enc.to_u8(), &payload)
        }
        Defect::Value(at, value) => {
            let mut values = values.to_vec();
            values[at] = value;
            encoded_block(&values)
        }
    }
}

/// One value of a Plain page.
fn plain_varint(value: i64) -> Vec<u8> {
    let mut out = Vec::new();
    write_uvarint(&mut out, ((value << 1) ^ (value >> 63)) as u64);
    out
}

/// The fixture with `defects`, each of the extension block of that index (0
/// for block 17).
fn damaged(defects: &[(usize, Defect)]) -> Catalog {
    let (catalog, columns) = fixture();
    let mut blocks: Vec<Vec<u8>> = columns.iter().map(|c| encoded_block(c)).collect();
    for &(at, defect) in defects {
        if defect == Defect::Missing {
            blocks.truncate(at);
        } else {
            blocks[at] = damage(&columns[at], defect);
        }
    }
    catalog.with_extension(&blocks)
}

/// What the array decode says of `catalog`'s extension.
fn array_decode_of(catalog: &Catalog) -> Result<Vec<Option<Vec<SampleProvenance>>>, SegmentError> {
    let (_, mut pos) = catalog.layout();
    array_decode(
        &catalog.meta,
        &mut pos,
        &catalog.footer,
        &[3, 7, 2, 6, 4, 5],
        ReaderLimits::default(),
    )
}

/// Zones a predicate of the tests accepts: all of them, one with flagged runs,
/// the one without, and none.
const ACCEPTED_ZONES: [&[&str]; 4] = [&["a", "b", "c", "d"], &["c"], &["b"], &[]];

fn zone_is_one_of(labels: &LabelSet, zones: &[&str]) -> bool {
    labels.get("zone").is_some_and(|zone| zones.contains(&zone))
}

/// Every selector, alone and with a predicate, and the whole decode, fails with
/// `want`.
fn assert_error_whatever_matches(catalog: &Catalog, want: &SegmentError, what: &str) {
    for equals in SELECTORS {
        let got = catalog.matching(equals).expect_err(what);
        assert_eq!(&got, want, "{what}: {equals:?}");
        for zones in ACCEPTED_ZONES {
            let got = catalog
                .filtered(equals, &|labels| zone_is_one_of(labels, zones))
                .expect_err(what);
            assert_eq!(&got, want, "{what}: {equals:?} and {zones:?}");
        }
    }
    assert_eq!(&catalog.whole().expect_err(what), want, "{what}: whole");
}

/// Every defect of one block: of its framing, its codec and, for the columns
/// whose values are checked, one value in each flagged series.
fn defects_of(at: usize) -> Vec<Defect> {
    let mut defects = vec![
        Defect::Missing,
        Defect::Empty,
        Defect::Tag(0),
        Defect::NotInteger,
        Defect::Short,
        Defect::Trailing,
    ];
    match at {
        0 => defects.extend([0, 1, 5].map(|run| Defect::Value(run, 2))),
        1 => defects.extend(FLAGGED_SERIES_SAMPLES.map(|i| Defect::Value(i, i64::MAX))),
        4 => {
            defects.extend(FLAGGED_SERIES_SAMPLES.map(|i| Defect::Value(i, -1)));
            defects.extend(FLAGGED_SERIES_SAMPLES.map(|i| Defect::Value(i, 1 << 32)));
        }
        _ => {}
    }
    defects
}

/// The fixture is what the tests below take it for: undamaged it decodes, its
/// columns are the ones the writer stored, and each selector matches what its
/// comment says.
#[test]
fn the_fixture_decodes_undamaged() {
    let (written, _) = fixture();
    let rebuilt = damaged(&[]);
    assert_eq!(written.meta, rebuilt.meta);
    let matched: Vec<usize> = SELECTORS
        .iter()
        .map(|equals| rebuilt.matching(equals).expect("valid").len())
        .collect();
    assert_eq!(matched, [1, 1, 1, 1, 3, 4, 0, 0, 0]);
    let decoded: Vec<_> = rebuilt
        .whole()
        .expect("valid")
        .into_iter()
        .flat_map(|e| e.per_sample_provenance)
        .collect();
    assert_eq!(Ok(decoded), array_decode_of(&rebuilt));
}

/// FLIP: a parser that stops reading the columns after the last kept run
/// accepts the damaged last series for every selector that does not match it.
#[test]
fn a_corrupt_provenance_column_fails_whatever_matches() {
    for at in 0..5 {
        for defect in defects_of(at) {
            let what = format!("block {} {defect:?}", 17 + at);
            let catalog = damaged(&[(at, defect)]);
            let want = array_decode_of(&catalog).expect_err(&what);
            let expected = match defect {
                // Without its presence column the section has no extension to
                // read, which is the other legal shape.
                Defect::Missing if at == 0 => continue,
                Defect::Missing => {
                    matches!(want, SegmentError::Truncated | SegmentError::BadVarint)
                }
                Defect::Value(..) if at == 0 => want == SegmentError::InvalidProvenancePresence(2),
                Defect::Value(..) if at == 1 => want == SegmentError::ProvenanceBoundsOverflow,
                Defect::Value(..) => want == SegmentError::FieldOverflow,
                _ => matches!(want, SegmentError::ProvenanceColumnCodec(_)),
            };
            assert!(expected, "{what}: {want:?}");
            assert_error_whatever_matches(&catalog, &want, &what);
        }
    }

    // No run flagged.
    let (catalog, _) = fixture();
    let blocks = [encoded_block(&[0; 6])];
    let catalog = catalog.with_extension(&blocks);
    assert_error_whatever_matches(
        &catalog,
        &SegmentError::EmptyProvenanceExtension,
        "no run flagged",
    );
}

/// A selector of a pair and a predicate reads and checks every provenance
/// column, whichever series the predicate accepts, none included.
///
/// FLIP: a decoder that returns no entries without parsing the tail when the
/// predicate accepts nothing accepts every damaged part here for the empty
/// zone list.
#[test]
fn a_corrupt_provenance_column_fails_a_mixed_selector() {
    let metric: &[(&str, &str)] = &[(METRIC_NAME_LABEL, "m")];
    let (undamaged, _) = fixture();
    let accepted = ACCEPTED_ZONES.map(|zones| {
        undamaged
            .filtered(metric, &|labels| zone_is_one_of(labels, zones))
            .expect("valid")
            .0
            .len()
    });
    assert_eq!(accepted, [3, 1, 1, 0]);

    for at in 0..5 {
        for defect in defects_of(at) {
            if at == 0 && defect == Defect::Missing {
                // Without its presence column the section has no extension.
                continue;
            }
            let what = format!("block {} {defect:?}", 17 + at);
            let catalog = damaged(&[(at, defect)]);
            let want = array_decode_of(&catalog).expect_err(&what);
            for zones in ACCEPTED_ZONES {
                let got = catalog
                    .filtered(metric, &|labels| zone_is_one_of(labels, zones))
                    .expect_err(&what);
                assert_eq!(got, want, "{what}: {zones:?}");
            }
        }
    }
}

/// The predicate is asked once about each series the pairs leave, in order,
/// and the count returned is how many that is.
#[test]
fn a_predicate_is_asked_once_about_each_series_the_pairs_leave() {
    let (catalog, _) = fixture();
    let whole = catalog.whole().expect("valid");
    for (equals, left) in SELECTORS.iter().zip([1, 1, 1, 1, 3, 4, 0, 0, 0]) {
        for zones in ACCEPTED_ZONES {
            let asked = std::cell::RefCell::new(Vec::new());
            let (entries, built) = catalog
                .filtered(equals, &|labels| {
                    asked.borrow_mut().push(labels.clone());
                    zone_is_one_of(labels, zones)
                })
                .expect("valid");
            assert_eq!(built, left, "{equals:?}");
            let matching = catalog.matching(equals).expect("valid");
            let want: Vec<LabelSet> = matching.iter().map(|e| e.entry.labels.clone()).collect();
            assert_eq!(asked.into_inner(), want, "{equals:?}");
            let want: Vec<SeriesEntryV4> = whole
                .iter()
                .filter(|e| matching.contains(e) && zone_is_one_of(&e.entry.labels, zones))
                .cloned()
                .collect();
            assert_eq!(entries, want, "{equals:?} and {zones:?}");
        }
    }
}

/// Every pair of defects in two different blocks gives the array decode's
/// error, and the pairs written out pin which one that is.
#[test]
fn two_defects_report_the_first_as_before() {
    for first in 0..5 {
        for second in first + 1..5 {
            for a in defects_of(first) {
                for b in defects_of(second) {
                    if a == Defect::Missing {
                        continue;
                    }
                    let what = format!("{first} {a:?}, {second} {b:?}");
                    let catalog = damaged(&[(first, a), (second, b)]);
                    let want = array_decode_of(&catalog).expect_err(&what);
                    assert_error_whatever_matches(&catalog, &want, &what);
                }
            }
        }
    }

    let codec = |message: &str| SegmentError::ProvenanceColumnCodec(message.to_string());
    let tag = |tag: u8| codec(&format!("corrupted segment: unknown enc tag {tag}"));
    const CREATED: usize = 1;
    const INDEX: usize = 4;
    let overflow = |at| (CREATED, Defect::Value(at, i64::MAX));
    let negative = |at| (INDEX, Defect::Value(at, -1));
    let pairs = [
        // The codec errors, in block order.
        ([(1, Defect::Tag(99)), (4, Defect::Tag(98))], tag(99)),
        ([(2, Defect::Tag(99)), (3, Defect::Tag(98))], tag(99)),
        // A codec error before a value out of range in an earlier block.
        ([overflow(0), (INDEX, Defect::Tag(98))], tag(98)),
        ([overflow(0), (2, Defect::Tag(98))], tag(98)),
        // The values out of range in sample order, created first in a sample.
        ([overflow(6), negative(1)], SegmentError::FieldOverflow),
        (
            [overflow(6), negative(6)],
            SegmentError::ProvenanceBoundsOverflow,
        ),
        (
            [overflow(6), negative(LAST_SAMPLE)],
            SegmentError::ProvenanceBoundsOverflow,
        ),
    ];
    for (defects, want) in pairs {
        assert_error_whatever_matches(&damaged(&defects), &want, &format!("{defects:?}"));
    }

    // A defect before the extension in SERIES_META comes first, one after it
    // last.
    let corrupt = damaged(&[(INDEX, Defect::Value(LAST_SAMPLE, -1))]);
    assert_error_whatever_matches(
        &corrupt.with_block(2, &[0; 64]),
        &SegmentError::BadBlockLen,
        "value_ord too long",
    );
    assert_error_whatever_matches(
        &corrupt.with_block(8, &[3, 7, 2, 6, 4, 0]),
        &SegmentError::ZeroSampleCount,
        "a run of no samples",
    );
    let mut trailing = damaged(&[overflow(LAST_SAMPLE)]);
    trailing.meta.push(0);
    assert_error_whatever_matches(
        &trailing,
        &SegmentError::ProvenanceBoundsOverflow,
        "trailing byte",
    );

    // A label that is not UTF-8 is found while the entries are built, after
    // the extension, and only for a series that matches.
    let spoil = |mut catalog: Catalog| {
        let at = catalog
            .dict
            .windows(2)
            .position(|w| w == b"i3")
            .expect("i3");
        catalog.dict[at] = 0xFF;
        catalog
    };
    let only_label = spoil(damaged(&[]));
    let last_series: &[(&str, &str)] = &[("zone", "d")];
    assert_eq!(only_label.matching(last_series), Err(SegmentError::BadUtf8));
    assert_eq!(
        only_label.matching(&[("zone", "a")]).expect("valid").len(),
        1
    );
    // With a predicate it is found for a series the pairs leave, whether or not
    // the predicate would accept it.
    let none = |_: &LabelSet| false;
    assert_eq!(only_label.whole(), Err(SegmentError::BadUtf8));
    assert_eq!(only_label.filtered(&[], &none), Err(SegmentError::BadUtf8));
    assert_eq!(
        only_label.filtered(last_series, &none),
        Err(SegmentError::BadUtf8)
    );
    assert_eq!(
        only_label.filtered(&[("zone", "a")], &none),
        Ok((Vec::new(), 1))
    );
    let both = spoil(damaged(&[negative(0)]));
    assert_error_whatever_matches(&both, &SegmentError::FieldOverflow, "label and index");

    // The live budget counts every flagged sample and comes before the
    // columns, whatever is kept; a refused admission comes after it.
    let corrupt = damaged(&[(CREATED, Defect::Tag(99))]);
    let limits = |samples: u64| ReaderLimits {
        max_section_uncompressed_bytes: samples * super::PROVENANCE_LIVE_BYTES_PER_SAMPLE,
        ..ReaderLimits::default()
    };
    for equals in SELECTORS {
        let decode = |samples, limit| {
            let (_, mut pos) = corrupt.layout();
            let keep = corrupt_keep(equals);
            parse_provenance_extension(
                &corrupt.meta,
                &mut pos,
                &corrupt.footer,
                &[3, 7, 2, 6, 4, 5],
                keep.into_iter(),
                limits(samples),
                &mut Ledger::new(limit),
            )
            .expect_err("corrupt")
        };
        assert!(
            matches!(
                decode(13, 0),
                SegmentError::ProvenanceLiveBudgetExceeded { .. }
            ),
            "{equals:?}"
        );
        assert_eq!(decode(14, u64::MAX), tag(99), "{equals:?}");
        let keeps_any = corrupt_keep(equals)
            .iter()
            .zip([true, false, true, false, true, true])
            .any(|(&keep, flagged)| keep && flagged);
        let want = if keeps_any {
            SegmentError::CatalogChargeRefused
        } else {
            tag(99)
        };
        assert_eq!(decode(14, 0), want, "{equals:?}");
    }
}

/// The fixture's runs that belong to a series `equals` matches.
fn corrupt_keep(equals: &[(&str, &str)]) -> Vec<bool> {
    let matched: Vec<SeriesId> = damaged(&[])
        .matching(equals)
        .expect("valid")
        .iter()
        .map(|e| e.entry.series_id)
        .collect();
    [0u8, 1, 2, 2, 2, 3]
        .map(|series| matched.iter().any(|id| id.0[15] == series))
        .to_vec()
}

#[test]
fn a_decode_that_matches_nothing_admits_nothing() {
    let (catalog, _) = fixture();
    // The last selector's name and value are both in the dictionary.
    for equals in [
        SELECTORS[6],
        SELECTORS[7],
        SELECTORS[8],
        // Matches the series without a flagged run.
        SELECTORS[3],
    ] {
        let mut ledger = Ledger::new(0);
        decode_counter::reset();
        catalog
            .matching_charged(equals, ReaderLimits::default(), &mut ledger)
            .expect("valid");
        assert_eq!(ledger.events, [], "{equals:?}");
        // It still reads the presence column and the four sample columns.
        assert_eq!(decode_counter::i64_block_decodes(), 5, "{equals:?}");
    }
}

/// The records of the samples in the matched series' flagged runs, 32 bytes
/// each, in one admission that stays with the entries.
///
/// FLIP: admitting for every flagged sample admits 448 bytes in every case.
#[test]
fn a_matching_decode_admits_only_the_kept_samples() {
    let (catalog, _) = fixture();
    for (equals, bytes) in [
        (SELECTORS[0], 96),
        (SELECTORS[1], 192),
        (SELECTORS[2], 160),
        (SELECTORS[4], 288),
        (SELECTORS[5], 448),
    ] {
        let mut ledger = Ledger::new(u64::MAX);
        let entries = catalog
            .matching_charged(equals, ReaderLimits::default(), &mut ledger)
            .expect("valid");
        assert_eq!(ledger.events, [("admit", bytes)], "{equals:?}");
        let held: u64 = entries
            .iter()
            .map(|e| provenance_bytes(&e.per_sample_provenance))
            .sum();
        assert_eq!(held, bytes, "{equals:?}");
        for records in entries
            .iter()
            .flat_map(|e| e.per_sample_provenance.iter().flatten())
        {
            assert_eq!(records.capacity(), records.len(), "{equals:?}");
        }
    }

    let mut ledger = Ledger::new(u64::MAX);
    decode_catalog_v4_charged(
        &catalog.footer(),
        catalog.version,
        &catalog.dict,
        &catalog.ids,
        &catalog.meta,
        ReaderLimits::default(),
        &mut ledger,
    )
    .expect("valid");
    assert_eq!(ledger.events, [("admit", 448)], "whole");
}

/// A refusal one byte short of what a selector keeps stops the decode with only
/// the presence column read; the records are allocated while the first column
/// after it is read.
#[test]
fn a_charge_that_refuses_stops_the_decode_before_the_allocation() {
    let (catalog, _) = fixture();
    for (equals, bytes) in [(SELECTORS[0], 96), (SELECTORS[5], 448)] {
        let mut ledger = Ledger::new(bytes - 1);
        decode_counter::reset();
        assert_eq!(
            catalog.matching_charged(equals, ReaderLimits::default(), &mut ledger),
            Err(SegmentError::CatalogChargeRefused)
        );
        assert_eq!(ledger.events, [("refused", bytes)]);
        assert_eq!(decode_counter::i64_block_decodes(), 1);
    }
}

/// Building an entry from a run whose records were checked and not kept is an
/// error, where a run that is not flagged is a `None`.
#[test]
fn a_run_not_kept_is_not_read_as_a_run_without_provenance() {
    let (catalog, _) = fixture();
    let (_, mut pos) = catalog.layout();
    let mut runs = parse_provenance_extension(
        &catalog.meta,
        &mut pos,
        &catalog.footer,
        &[3, 7, 2, 6, 4, 5],
        // A short iterator: the runs past its end are not kept either.
        [true, true].into_iter(),
        ReaderLimits::default(),
        &mut Uncharged,
    )
    .expect("valid");
    assert!(matches!(&runs[0], RunProvenance::PerSample(r) if r.len() == 3));
    assert_eq!(
        runs[1..],
        [
            RunProvenance::RunWide,
            RunProvenance::NotKept,
            RunProvenance::RunWide,
            RunProvenance::NotKept,
            RunProvenance::NotKept,
        ]
    );
    assert_eq!(take_series_provenance(&mut runs[1..2]), Ok(vec![None]));
    assert_eq!(
        take_series_provenance(&mut runs[2..5]),
        Err(SegmentError::ProvenanceNotKept)
    );
}

/// Column values the writer stores in each integer encoding, by position.
#[derive(Debug, Clone, Copy)]
enum Pattern {
    Constant,
    Runs,
    Cycle,
    Mixed,
    Rising,
    Line,
}

const PATTERNS: [(Pattern, Enc); 6] = [
    (Pattern::Constant, Enc::Constant),
    (Pattern::Runs, Enc::Rle),
    (Pattern::Cycle, Enc::ForBitpack),
    (Pattern::Mixed, Enc::Plain),
    (Pattern::Rising, Enc::DeltaZigzag),
    (Pattern::Line, Enc::DoubleDelta),
];

impl Pattern {
    /// A value below 2^32.
    fn at(self, i: usize) -> u64 {
        let i = i as u64;
        let mixed = |i: u64| i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 33;
        match self {
            Pattern::Constant => 9,
            Pattern::Runs => mixed(i / 11),
            Pattern::Cycle => i % 11,
            Pattern::Mixed if i.is_multiple_of(50) => mixed(i),
            Pattern::Mixed => mixed(i) & 63,
            Pattern::Rising => i * 32 + (mixed(i) & 31),
            Pattern::Line => i * 1_000_003,
        }
    }
}

/// Over a few hundred samples the writer picks the encoding each pattern is
/// named for, so the property below reads all six.
#[test]
fn the_patterns_cover_every_encoding_the_writer_picks() {
    for (pattern, want) in PATTERNS {
        let values: Vec<i64> = (0..600).map(|i| pattern.at(i) as i64).collect();
        assert_eq!(encode_i64(&values).0, want, "{pattern:?}");
    }
}

fn pattern() -> impl Strategy<Value = Pattern> {
    prop::sample::select(PATTERNS.map(|(pattern, _)| pattern).to_vec())
}

fn run() -> impl Strategy<Value = Run> {
    (
        prop_oneof![3 => 1usize..8, 1 => 200usize..600],
        any::<bool>(),
    )
        .prop_map(|(samples, flagged)| Run { samples, flagged })
}

fn series() -> impl Strategy<Value = Series> {
    (
        prop::sample::select(vec!["m", "n"]),
        prop::sample::select(vec!["a", "b", "c"]),
        prop::collection::vec(run(), 1..5),
    )
}

fn equality() -> impl Strategy<Value = (&'static str, &'static str)> {
    prop::sample::select(vec![
        (METRIC_NAME_LABEL, "m"),
        (METRIC_NAME_LABEL, "n"),
        (METRIC_NAME_LABEL, "a"),
        ("zone", "a"),
        ("zone", "b"),
        ("zone", "c"),
        ("zone", "absent"),
        ("absent", "a"),
        ("idx", "i0"),
        ("idx", "i1"),
        ("idx", "i4"),
    ])
}

/// What may happen to the bytes of an extension.
#[derive(Debug, Clone)]
enum Edit {
    Flip(usize, u8),
    Truncate(usize),
    Append(u8),
}

fn edit() -> impl Strategy<Value = Edit> {
    prop_oneof![
        4 => (any::<usize>(), 0u8..8).prop_map(|(at, bit)| Edit::Flip(at, bit)),
        1 => any::<usize>().prop_map(Edit::Truncate),
        1 => any::<u8>().prop_map(Edit::Append),
    ]
}

proptest! {
    /// FLIP: taking a run's place in the columns from the kept runs before it,
    /// not from all flagged runs before it, gives a matched series the records
    /// of the first flagged samples.
    #[test]
    fn matching_decode_returns_the_provenance_of_the_whole_decode(
        series in prop::collection::vec(series(), 1..9),
        patterns in [pattern(), pattern(), pattern(), pattern()],
        high in any::<bool>(),
        equals in prop::collection::vec(equality(), 0..3),
    ) {
        let [created, epoch, seq, index] = patterns;
        // Epochs past `i64::MAX` are stored as negative values.
        let top = u64::from(high) << 63;
        let catalog = Catalog::write(&series, |i| SampleProvenance {
            created_unix_ns: BASE_CREATED + created.at(i) as i64,
            writer_epoch: top | epoch.at(i),
            writer_seq: seq.at(i),
            in_page_index: index.at(i) as u32,
        });
        let whole = catalog.whole().expect("valid");
        if series.iter().any(|(_, _, runs)| runs.iter().any(|r| r.flagged)) {
            let (_, mut pos) = catalog.layout();
            let sample_count: Vec<u32> = series
                .iter()
                .flat_map(|(_, _, runs)| runs.iter().map(|r| r.samples as u32))
                .collect();
            let limits = ReaderLimits::default();
            let arrays =
                array_decode(&catalog.meta, &mut pos, &catalog.footer, &sample_count, limits);
            let streamed: Vec<_> =
                whole.iter().flat_map(|e| e.per_sample_provenance.clone()).collect();
            prop_assert_eq!(Ok(streamed), arrays);
        }
        let filtered: Vec<SeriesEntryV4> = whole
            .into_iter()
            .filter(|e| {
                equals.iter().all(|&(name, value)| {
                    e.entry.labels.iter().any(|l| l.name == name && l.value == value)
                })
            })
            .collect();
        prop_assert_eq!(catalog.matching(&equals).expect("valid"), filtered);
    }

    /// Over random extensions and edits of their bytes, the parser gives each
    /// kept run the array decode's records, marks every other flagged run, and
    /// fails where and as the array decode fails, whatever is kept.
    #[test]
    fn the_streamed_extension_matches_the_array_decode(
        runs in prop::collection::vec((run(), any::<bool>()), 1..8),
        patterns in [pattern(), pattern(), pattern(), pattern()],
        bad in prop::collection::vec((1usize..5, any::<usize>()), 0..3),
        edits in prop::collection::vec(edit(), 0..3),
        base in prop_oneof![Just(0i64), Just(i64::MAX - 5), any::<i64>()],
    ) {
        let sample_count: Vec<u32> = runs.iter().map(|(r, _)| r.samples as u32).collect();
        let samples: usize = runs.iter().filter(|(r, _)| r.flagged).map(|(r, _)| r.samples).sum();
        let mut columns: Vec<Vec<i64>> = patterns
            .iter()
            .map(|p| (0..samples).map(|i| p.at(i) as i64).collect())
            .collect();
        for (column, at) in bad {
            if samples > 0 {
                columns[column - 1][at % samples] = if at % 2 == 0 { i64::MAX } else { -1 };
            }
        }
        let presence: Vec<i64> = runs.iter().map(|(r, _)| i64::from(r.flagged)).collect();
        let mut bytes = encoded_block(&presence);
        for column in &columns {
            bytes.extend(encoded_block(column));
        }
        for edit in edits {
            let len = bytes.len().max(1);
            match edit {
                Edit::Flip(at, bit) => {
                    if let Some(b) = bytes.get_mut(at % len) {
                        *b ^= 1 << bit;
                    }
                }
                Edit::Truncate(at) => bytes.truncate(at % len),
                Edit::Append(b) => bytes.push(b),
            }
        }
        let footer = Footer { base_created_unix_ns: base, ..Default::default() };
        let limits = ReaderLimits::default();
        let (mut array_pos, mut pos) = (0usize, 0usize);
        let want = array_decode(&bytes, &mut array_pos, &footer, &sample_count, limits);
        let keep = runs.iter().map(|&(_, keep)| keep);
        let got = parse_provenance_extension(
            &bytes, &mut pos, &footer, &sample_count, keep, limits, &mut Uncharged,
        );
        match (got, want) {
            (Ok(got), Ok(want)) => {
                prop_assert_eq!(pos, array_pos);
                prop_assert_eq!(got.len(), want.len());
                for ((got, want), &(_, keep)) in got.into_iter().zip(want).zip(&runs) {
                    prop_assert_eq!(got, match want {
                        None => RunProvenance::RunWide,
                        Some(records) if keep => RunProvenance::PerSample(records),
                        Some(_) => RunProvenance::NotKept,
                    });
                }
            }
            (got, want) => prop_assert_eq!(got.err(), want.err()),
        }
    }
}
