//! RSEG 8's widened `value_kind` domain (ADR-5698 decision 2), in both
//! directions and at both window versions: what each version may hold, what a
//! reader does with a byte its version does not have, and what a writer does
//! when the kind it is given contradicts the version or the pages.
//!
//! Inside the crate because corrupting one SERIES_META byte so that the parser
//! sees it means recomputing the section and footer checksums over it.
#![allow(clippy::expect_used)]

use proptest::prelude::*;
use prost::Message;
use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId};

use crate::crc::footer_crc;
use crate::error::{SegmentError, WriteError};
use crate::format::{
    RESERVED, ReaderLimits, SIGNAL_METRICS, SegmentVersion, V5_SPARSE_THRESHOLD, VERSION_V7,
    VERSION_V8, ValueKind, section_kind,
};
use crate::histogram::{HistogramCounts, HistogramSpan, HistogramValue, ResetHint};
use crate::reader::{
    decode_catalog_matching_v4, decode_run_histogram_pages, decode_run_pages_soa,
    decode_section_bytes, find_section, index_label_dict, open_from_full, parse_schema_list_v2,
    plan_ranges_v4, take_block, take_u32_le,
};
use crate::sparse::{
    decode_catalog_v5, decode_catalog_v5_chunked_matching, decode_chunk_runs, parse_series_idx,
    verify_and_decompress_chunk_frame,
};
use crate::writer::{
    CompactionMetaV4, HistogramSample, IngestBounds, RunInputV7, SegmentIdentity, SegmentWriter,
    SeriesInputV3, SeriesInputV4, SeriesInputV7, SeriesValues, encode_run_v4,
};
use ravel_proto::segment::v1::Footer;

const VERSIONS: [SegmentVersion; 2] = [SegmentVersion::V7, SegmentVersion::V8];

fn labels(metric: &str) -> LabelSet {
    LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: metric.to_string(),
    }])
    .expect("valid labels")
}

fn series_id(idx: usize) -> SeriesId {
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&(idx as u64).to_be_bytes());
    SeriesId(id)
}

fn identity() -> SegmentIdentity {
    SegmentIdentity {
        tenant_hash: [0x58; 16],
        shard: 2,
        writer_id: "value-kind-writer".to_string(),
        writer_epoch: 3,
        writer_seq: 9,
    }
}

fn bounds() -> IngestBounds {
    IngestBounds {
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 5_000_000,
    }
}

fn meta() -> CompactionMetaV4 {
    CompactionMetaV4 {
        ingest_hour_bucket: 1,
        input_set_hash: [0x21; 32],
        part_index: 0,
        level: 1,
    }
}

fn histogram_value(seed: u32) -> HistogramValue {
    HistogramValue {
        scale: 2,
        zero_threshold: 0.001,
        sum: Some(f64::from(seed) + 0.25),
        custom_values: None,
        positive_spans: vec![HistogramSpan {
            offset: 1,
            length: 2,
        }],
        negative_spans: vec![],
        counts: HistogramCounts::Int {
            zero_count: 1,
            count: 4 + u64::from(seed),
            positive: vec![3, u64::from(seed)],
            negative: vec![],
        },
        reset_hint: ResetHint::Gauge,
    }
}

/// One series to write: its kind, and `(ts, seed)` samples.
type Spec = (ValueKind, Vec<(i64, u32)>);

fn values(kind: ValueKind, samples: &[(i64, u32)]) -> SeriesValues {
    if kind.is_histogram() {
        SeriesValues::Histogram(
            samples
                .iter()
                .map(|&(ts_ns, seed)| HistogramSample {
                    ts_ns,
                    value: histogram_value(seed),
                })
                .collect(),
        )
    } else {
        SeriesValues::Scalar(
            samples
                .iter()
                .map(|&(ts_ns, seed)| Sample {
                    ts_ns,
                    value: f64::from(seed) * 0.5 - 7.0,
                })
                .collect(),
        )
    }
}

fn inputs(specs: &[Spec]) -> Vec<SeriesInputV3> {
    specs
        .iter()
        .enumerate()
        .map(|(i, (kind, samples))| SeriesInputV3 {
            series_id: series_id(i),
            labels: labels(&format!("m{i}")),
            value_kind: *kind,
            values: values(*kind, samples),
        })
        .collect()
}

fn write(version: SegmentVersion, specs: &[Spec]) -> Result<Vec<u8>, WriteError> {
    SegmentWriter::write_histograms_with_exemplars_at(
        version,
        inputs(specs),
        identity(),
        bounds(),
        Vec::new(),
    )
    .map(|written| written.bytes.to_vec())
}

/// Every series of an object as `(id, kind, samples)`. Samples compare by bit
/// pattern: a scalar as its `to_bits`, a histogram by its `Debug` form.
type Read = Vec<(SeriesId, ValueKind, Vec<(i64, String)>)>;

fn printed(values: &SeriesValues) -> Vec<(i64, String)> {
    match values {
        SeriesValues::Scalar(v) => v
            .iter()
            .map(|s| (s.ts_ns, format!("{:016x}", s.value.to_bits())))
            .collect(),
        SeriesValues::Histogram(v) => v
            .iter()
            .map(|s| (s.ts_ns, format!("{:?}", s.value)))
            .collect(),
    }
}

fn read(bytes: &[u8]) -> Result<(u16, Read), SegmentError> {
    let limits = ReaderLimits::default();
    let loc = open_from_full(bytes, limits)?;
    let entries = decode_catalog_v5(&loc.footer, loc.version, bytes, limits)?;
    let refs: Vec<_> = entries.iter().collect();
    let planned = plan_ranges_v4(&loc.footer, &refs)?;
    let mut planned = planned.iter();
    let slice = |(offset, len): (u64, u64)| &bytes[offset as usize..(offset + len) as usize];
    let mut out = Vec::new();
    for entry in &entries {
        let id = entry.entry.series_id;
        let mut samples = Vec::new();
        for run in &entry.runs {
            let range = planned.next().expect("one plan per run");
            if entry.entry.value_kind.is_histogram() {
                let run_samples = decode_run_histogram_pages(
                    &id,
                    run,
                    slice(range.ts_range),
                    slice(range.hist_range),
                    limits,
                )?;
                samples.extend(printed(&SeriesValues::Histogram(run_samples)));
            } else {
                let (mut scratch, mut ts, mut vals) = (Vec::new(), Vec::new(), Vec::new());
                decode_run_pages_soa(
                    &id,
                    run,
                    slice(range.ts_range),
                    slice(range.val_range),
                    limits,
                    &mut scratch,
                    &mut ts,
                    &mut vals,
                )?;
                samples.extend(
                    ts.into_iter()
                        .zip(vals.iter().map(|v| format!("{:016x}", v.to_bits()))),
                );
            }
        }
        out.push((id, entry.entry.value_kind, samples));
    }
    Ok((loc.version, out))
}

fn expected(specs: &[Spec]) -> Read {
    specs
        .iter()
        .enumerate()
        .map(|(i, (kind, samples))| {
            let mut samples = samples.clone();
            samples.sort_by_key(|s| s.0);
            (series_id(i), *kind, printed(&values(*kind, &samples)))
        })
        .collect()
}

fn four_kinds() -> Vec<Spec> {
    vec![
        (ValueKind::Scalar, vec![(1_000, 3), (2_000, 5)]),
        (ValueKind::Histogram, vec![(1_100, 7), (2_100, 8)]),
        (
            ValueKind::DeltaScalar,
            vec![(1_200, 11), (2_200, 2), (3_200, 4)],
        ),
        (ValueKind::DeltaHistogram, vec![(1_300, 13)]),
    ]
}

/// At least the sparse threshold, cycling through `kinds`, so the catalog is
/// the chunked form.
fn sparse_specs(kinds: &[ValueKind]) -> Vec<Spec> {
    (0..V5_SPARSE_THRESHOLD as usize + 1)
        .map(|i| (kinds[i % kinds.len()], vec![(1_000 + i as i64, i as u32)]))
        .collect()
}

/// `body` (an object up to its footer) with `footer` and a trailer at
/// `version`, every checksum valid.
fn seal(mut body: Vec<u8>, footer: &Footer, version: u16) -> Vec<u8> {
    let footer_bytes = footer.encode_to_vec();
    let footer_len = u32::try_from(footer_bytes.len()).expect("footer fits u32");
    let crc = footer_crc(&footer_bytes, footer_len, version, SIGNAL_METRICS, RESERVED);
    body.extend_from_slice(&footer_bytes);
    body.extend_from_slice(&footer_len.to_le_bytes());
    body.extend_from_slice(&crc.to_le_bytes());
    body.extend_from_slice(&version.to_le_bytes());
    body.push(SIGNAL_METRICS);
    body.push(RESERVED);
    body.extend_from_slice(&crate::format::MAGIC);
    body
}

/// `bytes` with only its trailer version changed, the footer crc valid.
fn restamped(bytes: &[u8], version: u16) -> Vec<u8> {
    let loc = open_from_full(bytes, ReaderLimits::default()).expect("opens");
    seal(
        bytes[..loc.footer_offset as usize].to_vec(),
        &loc.footer,
        version,
    )
}

/// The decompressed SERIES_META of a below-threshold object, and the range of
/// the `value_kind` block's payload inside it.
fn series_meta(bytes: &[u8]) -> (Vec<u8>, std::ops::Range<usize>) {
    let limits = ReaderLimits::default();
    let footer = open_from_full(bytes, limits).expect("opens").footer;
    let section = |kind| {
        let s = find_section(&footer, kind).expect("section present");
        let stored = &bytes[s.offset as usize..(s.offset + s.len) as usize];
        decode_section_bytes(s, stored, limits).expect("section decodes")
    };
    let dict = section(section_kind::LABEL_DICT);
    let raw = section(section_kind::SERIES_META);
    let dict_index = index_label_dict(&dict).expect("dictionary indexes");
    let mut pos = 0;
    parse_schema_list_v2(&raw, &mut pos, &dict, &dict_index).expect("schemas parse");
    take_u32_le(&raw, &mut pos).expect("run_total");
    take_block(&raw, &mut pos).expect("schema_ref block");
    take_block(&raw, &mut pos).expect("value_ord block");
    let len = take_block(&raw, &mut pos).expect("value_kind block").len();
    (raw, pos - len..pos)
}

/// `bytes` with its SERIES_META replaced by `raw`, recompressed, and every
/// checksum and offset recomputed, so nothing but the parser can object.
fn with_series_meta(bytes: &[u8], raw: &[u8]) -> Vec<u8> {
    let loc = open_from_full(bytes, ReaderLimits::default()).expect("opens");
    let mut footer = loc.footer.clone();
    let old = *find_section(&footer, section_kind::SERIES_META).expect("SERIES_META");
    let stored = zstd::stream::encode_all(raw, crate::format::ZSTD_LEVEL).expect("zstd compresses");
    let shift = stored.len() as i64 - old.len as i64;
    let mut body = bytes[..old.offset as usize].to_vec();
    body.extend_from_slice(&stored);
    body.extend_from_slice(&bytes[(old.offset + old.len) as usize..loc.footer_offset as usize]);
    for s in &mut footer.sections {
        if s.kind == section_kind::SERIES_META {
            s.len = stored.len() as u64;
            s.uncompressed_len = raw.len() as u64;
            s.crc32c = crc32c::crc32c(&stored);
        } else if s.offset > old.offset {
            s.offset = s.offset.checked_add_signed(shift).expect("offset fits");
        }
    }
    seal(body, &footer, loc.version)
}

/// `bytes` with series `i`'s stored `value_kind` byte replaced.
fn with_kind_byte(bytes: &[u8], i: usize, byte: u8) -> Vec<u8> {
    let (mut raw, kinds) = series_meta(bytes);
    raw[kinds.start + i] = byte;
    with_series_meta(bytes, &raw)
}

#[test]
fn v8_round_trips_all_four_value_kinds() {
    let dense = four_kinds();
    let sparse = sparse_specs(&ValueKind::ALL);
    for specs in [dense, sparse] {
        let bytes = write(SegmentVersion::V8, &specs).expect("writes");
        let (version, series) = read(&bytes).expect("reads");
        assert_eq!(version, VERSION_V8);
        assert_eq!(series, expected(&specs));
    }
}

/// The run-input entry points (compaction, the re-encode, the erasure rewrite)
/// store the kind they are given, not the kind the page variant suggests.
#[test]
fn run_input_writers_store_the_kind_they_are_given() {
    let specs = four_kinds();
    let run = |i: usize| {
        let (kind, samples) = &specs[i];
        encode_run_v4(&series_id(i), 1_000, 3, 9, &values(*kind, samples)).expect("frames")
    };
    let v4 = (0..specs.len())
        .map(|i| SeriesInputV4 {
            series_id: series_id(i),
            labels: labels(&format!("m{i}")),
            value_kind: specs[i].0,
            runs: vec![run(i)],
        })
        .collect();
    let v7 = (0..specs.len())
        .map(|i| SeriesInputV7 {
            series_id: series_id(i),
            labels: labels(&format!("m{i}")),
            value_kind: specs[i].0,
            runs: vec![RunInputV7 {
                run: run(i),
                provenance: None,
            }],
        })
        .collect();
    let version = SegmentVersion::V8;
    let from_v4 = SegmentWriter::write_v5_with_exemplars_at(
        version,
        v4,
        identity(),
        bounds(),
        meta(),
        Vec::new(),
    )
    .expect("writes");
    let from_v7 = SegmentWriter::write_v7_with_provenance_at(
        version,
        v7,
        identity(),
        bounds(),
        meta(),
        Vec::new(),
    )
    .expect("writes");
    for written in [from_v4, from_v7] {
        assert_eq!(
            read(&written.bytes).expect("reads"),
            (VERSION_V8, expected(&specs))
        );
    }
}

/// A delta kind under trailer version 7 is corruption, on every catalog
/// decoder: the same bytes under version 8 decode.
#[test]
fn v7_object_with_delta_kind_is_rejected() {
    let limits = ReaderLimits::default();
    for kind in [ValueKind::DeltaScalar, ValueKind::DeltaHistogram] {
        let refusal = SegmentError::ValueKindNotInVersion {
            kind,
            version: VERSION_V7,
        };
        let metric: [(&str, &str); 1] = [(METRIC_NAME_LABEL, "m0")];

        // Whole-section catalog.
        let v8 = write(SegmentVersion::V8, &[(kind, vec![(10, 1)])]).expect("writes");
        assert!(read(&v8).is_ok());
        let v7 = restamped(&v8, VERSION_V7);
        assert_eq!(read(&v7), Err(refusal), "{kind}, whole-section");
        let loc = open_from_full(&v7, limits).expect("the trailer itself is valid");
        let section = |bytes: &[u8], footer: &Footer, wanted| {
            let s = find_section(footer, wanted).expect("section present");
            bytes[s.offset as usize..(s.offset + s.len) as usize].to_vec()
        };
        let stored = |wanted| section(&v7, &loc.footer, wanted);
        let matching = |version| {
            decode_catalog_matching_v4(
                &loc.footer,
                version,
                &stored(section_kind::LABEL_DICT),
                &stored(section_kind::SERIES_IDS),
                &stored(section_kind::SERIES_META),
                &metric,
                limits,
            )
        };
        assert!(matches!(
            matching(VERSION_V7),
            Err(SegmentError::ValueKindNotInVersion { .. })
        ));
        assert_eq!(matching(VERSION_V8).expect("v8 decodes").len(), 1);

        // Chunked catalog: whole, matching, and the by-id point path.
        let v8 = write(SegmentVersion::V8, &sparse_specs(&[kind])).expect("writes");
        let v7 = restamped(&v8, VERSION_V7);
        assert!(matches!(
            read(&v7),
            Err(SegmentError::ValueKindNotInVersion {
                version: VERSION_V7,
                ..
            })
        ));
        let footer = open_from_full(&v7, limits).expect("opens").footer;
        let stored = |wanted| section(&v7, &footer, wanted);
        let chunks = stored(section_kind::SERIES_META_CHUNKS);
        let matching = |version| {
            decode_catalog_v5_chunked_matching(
                &footer,
                version,
                &stored(section_kind::LABEL_DICT),
                &stored(section_kind::SERIES_IDS),
                &stored(section_kind::SERIES_IDX),
                &chunks,
                &metric,
                limits,
            )
        };
        assert!(matches!(
            matching(VERSION_V7),
            Err(SegmentError::ValueKindNotInVersion { .. })
        ));
        assert_eq!(matching(VERSION_V8).expect("v8 decodes").len(), 1);
        let frame = first_frame(&stored(section_kind::SERIES_IDX), &chunks);
        assert!(matches!(
            decode_chunk_runs(&frame, 0, &footer, VERSION_V7, limits),
            Err(SegmentError::ValueKindNotInVersion { .. })
        ));
        assert!(decode_chunk_runs(&frame, 0, &footer, VERSION_V8, limits).is_ok());
    }
}

/// Chunk 0's decompressed SERIES_META frame.
fn first_frame(series_idx: &[u8], chunks: &[u8]) -> Vec<u8> {
    let index = parse_series_idx(series_idx).expect("index parses");
    let chunk = index.chunk_for(0).expect("chunk 0");
    let start = chunk.frame_offset as usize;
    let stored = &chunks[start..start + chunk.frame_stored_len as usize];
    verify_and_decompress_chunk_frame(stored, &chunk, ReaderLimits::default())
        .expect("frame decompresses")
}

#[test]
fn value_kind_above_three_is_rejected_in_v8() {
    let bytes = write(SegmentVersion::V8, &four_kinds()).expect("writes");
    // The patch helper itself changes nothing when it writes the same byte.
    assert_eq!(
        read(&with_kind_byte(&bytes, 2, 2)),
        Ok((VERSION_V8, expected(&four_kinds())))
    );
    for byte in [4u8, 5, 0x7f, u8::MAX] {
        for i in 0..4 {
            assert_eq!(
                read(&with_kind_byte(&bytes, i, byte)),
                Err(SegmentError::InvalidValueKind(byte)),
                "series {i}"
            );
        }
    }

    // The chunked form: patch the first series' byte in a decompressed frame,
    // found as the block whose bytes are the kinds the fixture wrote.
    let limits = ReaderLimits::default();
    let bytes = write(SegmentVersion::V8, &sparse_specs(&ValueKind::ALL)).expect("writes");
    let footer = open_from_full(&bytes, limits).expect("opens").footer;
    let stored = |kind| {
        let s = find_section(&footer, kind).expect("section present");
        &bytes[s.offset as usize..(s.offset + s.len) as usize]
    };
    let mut frame = first_frame(
        stored(section_kind::SERIES_IDX),
        stored(section_kind::SERIES_META_CHUNKS),
    );
    let kinds: Vec<u8> = (0..crate::format::V5_STRIDE)
        .map(|i| (i % 4) as u8)
        .collect();
    let at = frame
        .windows(kinds.len())
        .position(|w| w == kinds)
        .expect("the frame holds the kinds block");
    assert!(decode_chunk_runs(&frame, 0, &footer, VERSION_V8, limits).is_ok());
    frame[at] = 4;
    assert_eq!(
        decode_chunk_runs(&frame, 0, &footer, VERSION_V8, limits),
        Err(SegmentError::InvalidValueKind(4))
    );
}

/// Every entry point that takes a version refuses a delta kind at version 7,
/// naming the series, and yields no object.
#[test]
fn writer_refuses_a_delta_kind_under_v7() {
    for kind in [ValueKind::DeltaScalar, ValueKind::DeltaHistogram] {
        let refusal = |result: Result<crate::WrittenSegment, WriteError>| {
            assert_eq!(
                result.map(|w| w.bytes.len()).expect_err("refused"),
                WriteError::ValueKindNotInVersion {
                    series_id: series_id(1).to_hex(),
                    kind,
                    version: VERSION_V7,
                }
            );
        };
        let specs = [(ValueKind::Scalar, vec![(5, 1)]), (kind, vec![(6, 2)])];
        let version = SegmentVersion::V7;
        refusal(SegmentWriter::write_histograms_with_exemplars_at(
            version,
            inputs(&specs),
            identity(),
            bounds(),
            Vec::new(),
        ));
        // The default entry point writes version 7, so it refuses too.
        refusal(SegmentWriter::write_histograms(
            inputs(&specs),
            identity(),
            bounds(),
        ));
        let run =
            || encode_run_v4(&series_id(1), 1, 1, 1, &values(kind, &specs[1].1)).expect("frames");
        refusal(SegmentWriter::write_v5_with_exemplars_at(
            version,
            vec![SeriesInputV4 {
                series_id: series_id(1),
                labels: labels("m1"),
                value_kind: kind,
                runs: vec![run()],
            }],
            identity(),
            bounds(),
            meta(),
            Vec::new(),
        ));
        refusal(SegmentWriter::write_v7_with_provenance_at(
            version,
            vec![SeriesInputV7 {
                series_id: series_id(1),
                labels: labels("m1"),
                value_kind: kind,
                runs: vec![RunInputV7 {
                    run: run(),
                    provenance: None,
                }],
            }],
            identity(),
            bounds(),
            meta(),
            Vec::new(),
        ));
    }
}

#[test]
fn writer_refuses_a_kind_whose_shape_contradicts_its_pages() {
    for version in VERSIONS {
        for declared in ValueKind::ALL {
            if !version.admits(declared) {
                continue;
            }
            for shape in [ValueKind::Scalar, ValueKind::Histogram] {
                let series = vec![SeriesInputV3 {
                    series_id: series_id(0),
                    labels: labels("m"),
                    value_kind: declared,
                    values: values(shape, &[(1, 1)]),
                }];
                let result = SegmentWriter::write_histograms_with_exemplars_at(
                    version,
                    series,
                    identity(),
                    bounds(),
                    Vec::new(),
                );
                if declared.is_histogram() == shape.is_histogram() {
                    assert!(result.is_ok(), "{version:?} {declared} over {shape} pages");
                } else {
                    assert_eq!(
                        result.map(|w| w.bytes.len()).expect_err("refused"),
                        WriteError::ValueKindContradictsPages {
                            series_id: series_id(0).to_hex(),
                            kind: declared,
                        }
                    );
                }
            }
        }
    }
}

fn kind_strategy() -> impl Strategy<Value = ValueKind> {
    prop::sample::select(ValueKind::ALL.to_vec())
}

fn specs_strategy() -> impl Strategy<Value = Vec<Spec>> {
    let samples = prop::collection::vec((-1_000_000i64..1_000_000, 0u32..1_000), 1..6);
    prop::collection::vec((kind_strategy(), samples), 1..12)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// A batch of any kinds, at either version: it is refused exactly when the
    /// version cannot record one of its kinds, and otherwise reads back
    /// exactly.
    #[test]
    fn any_kinds_round_trip_or_are_refused_at_both_versions(specs in specs_strategy()) {
        for version in VERSIONS {
            let admitted = specs.iter().all(|(kind, _)| version.admits(*kind));
            match write(version, &specs) {
                Ok(bytes) => {
                    prop_assert!(admitted, "{version:?} wrote a kind it cannot record");
                    prop_assert_eq!(read(&bytes), Ok((version.number(), expected(&specs))));
                }
                Err(e) => {
                    prop_assert!(!admitted, "{version:?} refused: {e}");
                    let typed = matches!(e, WriteError::ValueKindNotInVersion { .. });
                    prop_assert!(typed, "{e}");
                }
            }
        }
    }

    /// Any one stored `value_kind` byte replaced by any other, under valid
    /// checksums: a byte the version does not have is refused by name, a byte
    /// of the other storage shape is refused against the pages, and only a
    /// same-shape byte (which nothing but the section checksum could catch)
    /// decodes, to that kind and the same samples.
    #[test]
    fn a_replaced_value_kind_byte_is_typed_at_both_versions(
        specs in specs_strategy(),
        pick in any::<prop::sample::Index>(),
        byte in prop_oneof![0u8..8, any::<u8>()],
    ) {
        let target = pick.index(specs.len());
        for version in VERSIONS {
            let Ok(bytes) = write(version, &specs) else { continue };
            let result = read(&with_kind_byte(&bytes, target, byte));
            match ValueKind::from_byte(byte) {
                Err(e) => prop_assert_eq!(result, Err(e)),
                Ok(kind) if !version.admits(kind) => prop_assert_eq!(
                    result,
                    Err(SegmentError::ValueKindNotInVersion { kind, version: version.number() })
                ),
                Ok(kind) if kind.is_histogram() != specs[target].0.is_histogram() => {
                    prop_assert!(result.is_err());
                }
                Ok(kind) => {
                    let mut want = expected(&specs);
                    want[target].1 = kind;
                    prop_assert_eq!(result, Ok((version.number(), want)));
                }
            }
        }
    }

    /// SERIES_META truncated, or with one byte changed, at both versions. The
    /// stored bytes changed without their checksum are always refused; the
    /// decompressed bytes truncated under a valid checksum are a typed error,
    /// never a panic; one decompressed byte changed under a valid checksum
    /// returns, whatever it returns.
    #[test]
    fn corrupt_or_truncated_series_meta_is_typed_at_both_versions(
        specs in specs_strategy(),
        at in any::<prop::sample::Index>(),
        flip in 1u8..,
    ) {
        for version in VERSIONS {
            let Ok(bytes) = write(version, &specs) else { continue };
            let footer = open_from_full(&bytes, ReaderLimits::default()).expect("opens").footer;
            let section = find_section(&footer, section_kind::SERIES_META).expect("present");
            let mut stored = bytes.clone();
            stored[section.offset as usize + at.index(section.len as usize)] ^= flip;
            prop_assert_eq!(read(&stored), Err(SegmentError::SectionCrcMismatch));

            let (raw, _) = series_meta(&bytes);
            let cut = at.index(raw.len());
            prop_assert!(read(&with_series_meta(&bytes, &raw[..cut])).is_err());
            let mut changed = raw;
            changed[cut] ^= flip;
            let _ = read(&with_series_meta(&bytes, &changed));
        }
    }
}
