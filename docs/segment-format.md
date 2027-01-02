# RSEG v7 and v8: Ravel Segment Format (metrics)

Persistent contract. This build reads versions 7 and 8 and writes version 7
until an operator activates version 8 (ADR-5698 decision 3, ADR-4233). Any
change to the layout bumps the version (an ADR plus a version bump, never an
in-place edit under the same number). Version 8 is version 7 with a wider
`value_kind` domain; see [Versions 7 and 8](#versions-7-and-8).

**Upgrade and rollback posture at HEAD.** Installing this build changes no
object: it keeps writing version 7, which the build before it reads, so a
rollback is safe. The step that ends that is `ravel-cli compat activate
--family rseg --version 8`, which only a keyed deployment can run. Once an
RSEG 8 object exists, a build whose window stops at 7 fails closed on it with
a typed `UnsupportedVersion`, and retention's version hold declines to delete
it but cannot make it readable. See
[Rollback versus downgrade](compatibility.md#rollback-versus-downgrade) and
the operator procedure in
[Rolling a format bump](guides/operations/maintenance.md#rolling-a-format-bump).

**Which versions the reader admits.** The reader admits exactly the versions in
`ravel_segment::SUPPORTED_VERSIONS`, which are versions 8 and 7. That
window is a projection of one slice, `SegmentVersion::WINDOW`; the trailer gate
and the structural validator both resolve a raw trailer number against it
through one function, and the validator selects its rule set by an exhaustive
match over the resulting token, so the two cannot admit different sets and an
admitted version without a rule set does not compile. An object whose trailer
version is outside the window fails closed with the typed
`SegmentError::UnsupportedVersion(v)`, carrying the version it declared, before
the footer crc is checked and before any layout-dependent byte is touched.

<!-- reader-supported-versions: ravel_segment = 8, 7 -->
<!-- The marker above is checked against ravel_segment::SUPPORTED_VERSIONS by
     scripts/check_format_version_docs.py; keep it in step with the number in
     this paragraph when the reader window changes. -->

That rejection is NOT corruption, and no caller may treat it as corruption,
absence, or a miss (ADR-0066 decision 2). `ravel_segment::classify_trailer`
draws the distinction from a 16-byte suffix, through the same gate: an object
is readable here, outside this build's window, or corrupt. A caller holding a
delete decision must use it. Retention does: its physical sweep declines to
delete anything in a tombstoned bucket that holds an out-of-window object,
leaves the tombstone in place, and counts the hold, because a peer on the other
side of a rolling upgrade (or the build a rollback returns to) reads that object
normally. A corrupt object is swept as usual.

**Version lifecycle and migration (ADR-0066 and ADR-4233, normative).** RSEG is
a Class A bulk data-object format. The window is at most N/N-1 in a release
build, readers first: the release that introduces N reads both versions and
keeps writing N-1 until `compat activate` names N for the `rseg` family in
`sys/compat`. Every production writer takes its version from that record: the
ingest flush, compaction, `migrate` and its part re-encode, and the erasure
rewrite. A process with no `sys/compat` policy (an unkeyed deployment, and the
`ravel-cli` load and maintenance commands) writes `SegmentVersion::CURRENT`,
which is 7. The window is single-sourced as `ravel_segment::SUPPORTED_VERSIONS`;
the reader gate and `audit-versions` read it. Old-version objects converge to
the active version three ways, in preference order: retention ages them out;
compaction rewrites them; and the migration job rewrites the rest.
`ravel-maintain` decodes an input recorded below the version the run writes and
re-encodes its pages at that version, a real decode-and-re-encode and not a
verbatim page copy, conserving the sample count exactly (ADR-0066 decision 5).
The migration then verifies and raises the per-(tenant, signal) format floor. An
input recorded above the version a run writes is refused by compaction and by
the migration, not rewritten down. The erasure rewrite has no such check: a
run writing 7 rewrites an RSEG 8 input that holds no delta series as RSEG 7,
with no loss, and fails with a typed error, leaving the erasure pending, when
the input holds a delta series.
Support for reading N-1 is deleted only by a later release, on an
uncontradicted certificate for N (ADR-4233 decision 7).

**Writer version and the test-only drill window (ADR-4233 decisions 2 and 9).**
A writer emits the version its caller
chooses inside it: `write_histograms_with_exemplars_at`,
`write_v5_with_exemplars_at` and `write_v7_with_provenance_at` take a
`SegmentVersion`, which can only name a version in the window, while the
entry points without a version argument emit `SegmentVersion::CURRENT` (7)
and, for the pinned fixed inputs, the same bytes they wrote before the version
parameter existed. The `format-drill` cargo feature, off by default,
adds the drill version 9, which is version 8's bytes with only the trailer
version raised and the footer crc recomputed over it; it widens the window to
{9, 8, 7}, the reader admits all three and validates 9 with version 8's rule
set.
The feature exists only for compatibility tests: no default feature set
includes it, and `scripts/guards/check-release-profile.sh` refuses it in the
published-image build (the root `Dockerfile` and `publish-images.yml`) and in
any default or non-dev feature set. Without it the window is {8, 7} and an
object stamped 9 fails with `UnsupportedVersion(9)`. Tests, in sentence order
(module `writer::tests` unless named):
`writer_emits_each_window_version_and_reader_admits_both_under_format_drill`,
`default_entry_points_emit_the_current_version`, and
`default_writer_output_matches_the_digest_pinned_before_the_version_parameter`
in `tests/golden_bytes_v7.rs`; the same drill test and
`random_batches_round_trip_at_both_window_versions`; the guard's
`format-drill` cases in `scripts/guards/check-release-profile.test.sh`;
`default_build_window_is_v8_and_v7_and_refuses_the_drill_version` and
`random_batches_under_the_drill_version_are_refused_without_format_drill`.

Parsers treat every offset, length, and count as untrusted input:
bounds-check everything, fuzz all decoders, return typed errors and never
panic. No `unsafe`. All integers little-endian. "varint" means
protobuf-style LEB128; signed values use zigzag.

> History (v1-v4 were retired as readable/writable versions by ADR-0027,
> v5 by ADR-0047, and v6 by ADR-0092): the v1 baseline and its row-major
> catalog; the v2 columnar catalog (ADR-0027); native histograms (ADR-0017);
> the multi-run compaction layout (ADR-0018); the sparse id index and chunked
> catalog (ADR-0026); and the optional EXEMPLARS section (v6, ADR-0047). v6 was
> the union of those layouts. v7 is v6 plus three additive changes from
> ADR-0092, none of which alter how a v6-shaped object is laid out:
>
> - an optional per-sample dedup provenance extension carried by both
>   SERIES_META forms (appended to the whole-section form, re-laid per chunk in
>   the sparse form), present only when a run merged several writes' samples
>   (decision 1);
> - two value page encodings, VAL_ALP (18) and VAL_GCD_DELTA_FOR (19), and one
>   timestamp encoding, TS_GCD_I64 (2), each selected per page against the prior
>   encoding and kept only when smaller (decision 6);
> - a run's first timestamp stored as a delta from the run minimum, and
>   single-sample raw-`f64` value pages that drop the 8-byte alignment pad
>   (decision 4).
>
> An object with no merged runs and no page landing on a new encoding differs
> from its v6 equivalent only in the trailer's version field and the two
> page-level rules above. This document is the self-contained specification of
> v7 and v8; earlier versions live only in those ADRs.

### Versions 7 and 8

Version 8 (ADR-5698 decision 2) widens the domain of the SERIES_META
`value_kind` byte, and changes nothing else in the layout:

| `value_kind` | Name | Pages | Version 7 | Version 8 |
|---|---|---|---|---|
| 0 | `VAL_SCALAR` | VAL | yes | yes |
| 1 | `HIST_SPANS` | HIST | yes | yes |
| 2 | `DELTA_SCALAR` | VAL | no | yes |
| 3 | `DELTA_HISTOGRAM` | HIST | no | yes |

Kinds 0 and 1 are cumulative or instantaneous series; kinds 2 and 3 are series
of delta temporality. `ravel_segment::ValueKind` is the one definition of the
numbers.

- A version 7 object that holds kind 2 or 3 is rejected with the typed
  `SegmentError::ValueKindNotInVersion`, never read as kind 0 or 1. A byte above
  3 is `SegmentError::InvalidValueKind` at either version.
- A writer asked for version 7 refuses a series of kind 2 or 3 with a typed
  error, before it produces a byte.
- An object with no series of kind 2 or 3 has the same bytes at both versions
  except for the trailer's version field, byte `n-8` of an object of `n` bytes
  (its high byte, `n-7`, is 0 at both), and the footer crc32c over it, bytes
  `n-12` to `n-9`
  (`v8_object_without_delta_series_differs_from_v7_only_in_version_field`). The
  object's content hash, which its commit record holds, differs with them.
- The ingest flush produces kinds 2 and 3, from delta points that ingest accepts
  only while `rseg` is active at 8 or more. A rewrite carries the kind its input
  has. PromQL evaluates
  a series of kind 2 or 3. SQL `samples` returns a series of kind 2 with
  `delta` in its `temporality` column and leaves out kind 3, as it does kind 1.
  `ravel-cli export` refuses kinds 2 and 3 as unsupported and names the kind
  (docs/query-engine.md, "Delta value kinds").

![RSEG object byte layout](diagrams/rseg-layout.svg)

## Object layout

```
+--------------------------------------------+
| page data (concatenated pages, see below)  |
| catalog + dictionary sections              |
| footer: FooterProto bytes                  |
| trailer (16 bytes):                        |
|   footer_len:   u32                        |
|   footer_crc32c:u32                        |
|   version:      u16   (= 7 or 8)           |
|   signal:       u8    (1 = metrics)        |
|   reserved:     u8    (= 0)                |
|   magic:        [u8;4] = "RSG1"            |
+--------------------------------------------+
```

`footer_crc32c` is computed over: FooterProto bytes, then footer_len (u32
LE), version (u16 LE), signal, reserved, magic. Every trailer byte except
the crc field itself is covered (ADR-0010 §4). `magic` identifies the format
family, not a specific layout; the version field selects the layout and is
covered by `footer_crc32c`, so a reader that meets a version outside its window
fails closed with `UnsupportedVersion`, never a silent misdecode. The version is
checked before the crc, so an object carrying a version this build does not
admit is reported as that version rather than as a crc failure, which is what
lets a 16-byte probe tell an unadmitted version from corruption.

### Reader protocol

1. Reject objects smaller than 16 bytes as Corrupted.
2. Suffix-GET 64 KiB (or the whole object if smaller). Verify magic, then the
   version against `SUPPORTED_VERSIONS` (versions 7 and 8), then signal and
   reserved. A version outside the window is `UnsupportedVersion`, never
   Corrupted.
3. Require `footer_len > 0` and `16 + footer_len <= total_size`; otherwise
   Corrupted. If the suffix does not cover the footer, issue one more ranged
   GET.
4. Verify footer_crc32c (over the bytes defined above) before decoding.

A selective read that already knows a target series id then follows the
"Sparse reader protocol" below; a whole-catalog read decodes SERIES_META (or
reassembles the chunked form) directly.

## FooterProto

Defined in `proto/ravel/segment.proto` (`ravel.segment.v1.Footer`). Fields:

- `tenant_hash` (16 bytes), `shard`, `writer_id`, `writer_epoch`, `writer_seq`
- `min_event_ts_ns`, `max_event_ts_ns`, `min_ingest_ts_ns`, `max_ingest_ts_ns`
- `sample_count`, `series_count`
- `sections`: repeated Section { `kind`, `offset`, `len`, `crc32c`,
  `comp` (0=none, 1=lz4, 2=zstd), `uncompressed_len` }
- compaction provenance: `base_created_unix_ns` (min `created_unix_ns` over
  all runs, derived by the writer), `ingest_hour_bucket`, `input_set_hash`,
  `part_index`, `level`. An L0 flush is not a compaction output and stamps
  L0 sentinels (`level = 0`, `part_index = 0`, `input_set_hash` all-zero);
  the compactor supplies real values.
- unknown section kinds MUST be skipped by readers (forward compatibility)

Validation (all violations are Corrupted, never panics):

- At most one section per known kind. Mandatory: LABEL_DICT (1), SERIES_IDS
  (5), TS_PAGES (3), and exactly one catalog body: either the whole
  SERIES_META (kind 6) or the sparse pair SERIES_IDX (8) + SERIES_META_CHUNKS
  (9) together. Carrying both bodies, or one half of the sparse pair without
  the other, is Corrupted. VAL_PAGES (4) and HIST_PAGES (7) are each
  conditional (below), with at least one present when `series_count > 0`.
  EXEMPLARS (10) is optional and never mandatory: its absence is legal for
  any object.
- Every section `[offset, offset+len)` must lie within
  `[0, total_size - 16 - footer_len)`, with overflow-checked arithmetic.
- `uncompressed_len` is capped by config (default 1 GiB per section,
  64 MiB per page) and the decompressed size must equal it exactly. The same
  section cap also bounds the live-decoded byte cost of a SERIES_META (or
  SERIES_META_CHUNKS frame) run-major column set: `run_total` (or
  `frame_run_total`) is rejected before any run-major column is allocated if
  its known per-run live-byte cost would exceed the cap, since a small
  compressed section can otherwise declare a `run_total` whose decoded
  columns occupy far more live heap than its input byte count implies.
- SERIES_IDS `count`, the catalog body's `count`, and FooterProto
  `series_count` must all be equal.
- Identity fields (tenant_hash, shard, writer_id, epoch, seq) MUST match the
  commit record the reader resolved the segment from (ADR-0010 §7).

### Section-kind registry

The section-kind numbers are a frozen contract. Retired kinds keep their
numbers forever and are never reused, so a stray old object stays detectably
foreign rather than plausibly parseable.

| kind | name | status | comp (writer policy) |
|---|---|---|---|
| 1 | LABEL_DICT | string dictionary | zstd |
| 2 | SERIES_TABLE | **retired with RSEG v1; never emitted, number reserved forever** | n/a |
| 3 | TS_PAGES | timestamp pages container (scalar and histogram series) | none |
| 4 | VAL_PAGES | scalar value pages container | none |
| 5 | SERIES_IDS | sorted series ids | none |
| 6 | SERIES_META | run-major columnar catalog (whole-section form) | zstd |
| 7 | HIST_PAGES | histogram-value pages | none (pages self-compressed) |
| 8 | SERIES_IDX | sparse id index (present at/above the threshold) | none |
| 9 | SERIES_META_CHUNKS | chunked SERIES_META (replaces kind 6 at/above the threshold) | none (per-frame zstd) |
| 10 | EXEMPLARS | per-sample exemplars (present only when a sample carried one) | none |

Below the sparse-emission threshold a segment carries kind 6 and neither 8
nor 9; at or above it, kinds 8 + 9 replace kind 6 (see "Sparse catalog").
VAL_PAGES is present iff at least one series is scalar-kind; HIST_PAGES iff
at least one series is histogram-kind. A `sections` entry for a conditional
kind whose count is zero is Corrupted.

EXEMPLARS (kind 10) is optional and independent of every other condition:
present iff at least one sample in the object carried an exemplar. An empty
EXEMPLARS section is never legal to emit: absence, not a zero-count
section, is how "no exemplars" is represented. Absence is always legal, so
a reader must treat a missing EXEMPLARS section as "this object has no
exemplars", never as an error.

Writers emit sections physically in a fixed order (readers rely only on
footer offsets; placement is self-describing): `1, 5, 6, 3, 4, 7` below the
threshold, `1, 5, 9, 8, 3, <pad> 4, 7` at/above it. EXEMPLARS, when
present, is written last in either case. Bytes between sections are
permitted and MUST be `0x00`; the writer uses them to 8-byte-align the
VAL_PAGES section offset (see "VAL_RAW_F64 alignment"). Section crc32c
covers the stored (compressed) bytes.

## LABEL_DICT (uncompressed form)

```
count: u32
count strings: len:varint bytes (UTF-8)
```

Ordinal = position. Ordinal 0 is always the metric name string `"__name__"`,
pinned by the writer. The order of ordinals `1..count` is unspecified;
readers MUST NOT assume any ordering beyond ordinal 0. (The writer emits them
sorted lexicographically because a sorted dictionary compresses far better,
but that is a writer choice, not a contract.) Readers reject out-of-range
ordinals and non-UTF-8 strings.

## SERIES_IDS (uncompressed form)

```
count: u32
count * series_id: [u8;16]     strictly ascending by byte comparison
```

Readers reject non-ascending ids and any section length that is not exactly
`4 + 16*count`. SERIES_IDS is never zstd-compressed (BLAKE3 ids are
incompressible). Entry `i` across the whole catalog describes the series at
`SERIES_IDS[i]`.

## SERIES_META (whole-section form, before section-level zstd)

The run-major catalog. Compaction never deduplicates at rest: a series that
appears in more than one input carries every input's samples forward as a
separate *run*, each with its own dedup-priority provenance
(`created_unix_ns`, `writer_epoch`, `writer_seq`, in-page index). An L0 flush
produces exactly one run per series.

```
count: u32                      (must equal SERIES_IDS count)
schema_count: u32
schema_count schemas:
  name_count: varint            (<= 65535)
  name_count * name_ord: varint (LABEL_DICT ordinals; strictly ascending by
                                 referenced name bytes)
run_total: u32                  (total runs across all series)

then 16 column blocks, in exactly this order, each framed as
  block_len: varint, then block_len bytes:

  1 schema_ref:        series-major, count * varint      (< schema_count)
  2 value_ord:         series-major: for each series, name_count(schema)
                       value ordinals in schema name order
  3 value_kind:        series-major, count * u8   (0 = VAL_SCALAR,
                       1 = HIST_SPANS; from version 8 also
                       2 = DELTA_SCALAR, 3 = DELTA_HISTOGRAM; fixed for a
                       series' whole run list)
  4 run_count:         series-major, count * varint (> 0)
  5 run_created_delta: run-major, run_total * varint
                       (run.created_unix_ns - footer.base_created_unix_ns)
  6 run_epoch:         run-major, run_total * varint
  7 run_seq:           run-major, run_total * varint
  8 run_sample_count:  run-major, run_total * varint (> 0)
  9 run_min_ts_delta:  run-major, run_total * varint
                       (run.min_ts_ns - footer.min_event_ts_ns)
 10 run_ts_span:       run-major, run_total * varint  (max_ts_ns - min_ts_ns)
 11 ts_page_gap:       run-major, run_total * varint  (always 0)
 12 ts_page_len:       run-major, run_total * varint
 13 val_page_gap:      run-major, run_total * varint  (0 for histogram runs)
 14 val_page_len:      run-major, run_total * varint  (0 for histogram runs)
 15 hist_page_gap:     run-major, run_total * varint  (always 0)
 16 hist_page_len:     run-major, run_total * varint  (0 for scalar runs)
```

"Series-major" means one entry per series, positionally matching SERIES_IDS.
"Run-major" means one entry per run, runs ordered first by series (ascending
id) then within a series by ascending `(created_unix_ns, writer_epoch,
writer_seq)`; block 4 (`run_count`) lets a reader locate which contiguous
run-major slice belongs to which series by running total.

Semantics and validation (all violations Corrupted, never panics):

- A series' label set is its schema's names paired positionally with its
  value ordinals. Schema name lists are sorted by name bytes, so the
  materialized pair order is canonical (ADR-0005). A schema's `name_ord`
  sequence MUST be derived from names already sorted by byte comparison,
  never by sorting ordinal values (LABEL_DICT order is relaxed, so the two
  no longer coincide).
- `run_total` MUST equal the sum of `run_count`. Every `run_count[i]` > 0.
- `value_kind[i]` fixes the kind for every run of series `i`: a histogram
  series' runs (kinds 1 and 3) all have `val_page_len == 0` and non-zero
  `hist_page_len`; a scalar series' runs (kinds 0 and 2) are the mirror image.
  Violating either is Corrupted. A byte outside the object version's domain is
  rejected with the typed errors in [Versions 7 and 8](#versions-7-and-8), and
  the writer refuses a series whose kind does not match the shape of its pages.
- The `value_kind` block is covered by the crc32c of the section that holds it:
  SERIES_META's in the whole-section form. In the sparse form the kind is in a
  SERIES_META_CHUNKS chunk frame, covered by that section's crc32c and by the
  frame's own, which SERIES_IDX records. The reader verifies the section or the
  frame it fetched before it parses a kind out of it. The trailer version, which
  selects the domain, is covered by `footer_crc32c`.
- Timestamp bounds reconstruct per run: `min_ts_ns = footer.min_event_ts_ns
  + run_min_ts_delta`, `max_ts_ns = min_ts_ns + run_ts_span`; provenance:
  `created_unix_ns = footer.base_created_unix_ns + run_created_delta`. All
  deltas non-negative by construction, overflow-checked i64.
- Page locations reconstruct per run, independently for TS (11/12), VAL
  (13/14), HIST (15/16): `offset_0 = gap_0; offset_i = end_{i-1} + gap_i;
  end_i = offset_i + len_i`, overflow-checked, `end_i <=` the owning
  section's `len`. A series with N runs has N TS pages (and N VAL or N HIST
  pages), back to back in run order.
- Each block consumes exactly its `block_len` and holds exactly its element
  count (`count` for blocks 1-4, `run_total` for 5-16). Block 16 ends exactly
  at SERIES_META's uncompressed end unless the optional per-sample provenance
  extension (blocks 17-21, below) follows, in which case that extension ends
  exactly at it. Trailing bytes past the last present block are Corrupted.
- Pre-allocation from any count/length is capped by remaining input size.

Readers that only need per-series identity parse blocks 1-4 and skip 5-16
wholesale via their `block_len` prefixes, at zero cost.

### Optional per-sample dedup provenance columns (ADR-0092 decision 1)

A run may carry an explicit per-sample dedup key
(`created_unix_ns`, `writer_epoch`, `writer_seq`, in-page index) instead of
sharing its run-wide triple (blocks 5-7) plus array position. This is what a
run-merged L1 run needs, since merging several writes' samples into one run
destroys the array-position reconstruction of the fourth key element. An
erasure rewrite that drops samples from an unmerged run needs it for the same
reason: removing a sample shifts the positions after it, so the rewrite writes
the survivors' original positions. A rewrite also keeps any column its source
run already carried. Every object an L0 flush produces, and any other write
that neither merges runs, removes samples from one, nor copies a run that
already had the column, omits these columns entirely; absence is the
canonical "no provenance" representation.

The columns are **optional per run**, and their absence costs zero bytes: when
no run in the object carries them, SERIES_META ends at block 16 exactly as
above and is byte-identical to an object written without the capability. When
at least one run carries them, five more `block_len`-prefixed blocks follow
block 16, each holding a single byte (the `ravel-codec` `Enc` tag) then that
codec's payload for the stated element count:

```
17 run_has_provenance:  run-major, run_total values, each 0 or 1
                        (1 = this run carries the four columns below)
18 prov_created_delta:  sample-major, one value per sample of every flagged run,
                        in run order (sample.created_unix_ns
                        - footer.base_created_unix_ns)
19 prov_epoch:          sample-major, sample.writer_epoch
20 prov_seq:            sample-major, sample.writer_seq
21 prov_in_page_index:  sample-major, sample's original in-page index
```

All five are encoded through `ravel_codec::encode_i64`, which picks the
smallest of Constant, RLE, delta-zigzag, double-delta, frame-of-reference
bit-pack, and Plain; the chosen encoding is self-describing via the leading
tag byte. Samples from one source write share a `created_unix_ns`, an epoch,
and a seq, so blocks 18-20 are long constant/RLE runs in practice.

Semantics and validation (all violations Corrupted, never panics): a presence
value other than 0 or 1 is rejected; an extension in which no run is flagged is
rejected (absence, not an all-zero presence column, is the canonical "no
provenance" form); the four columns' total length is the sum of
`run_sample_count` over the flagged runs; `created_unix_ns` reconstructs as
`footer.base_created_unix_ns + prov_created_delta` under checked i128
arithmetic; an in-page index that is negative or exceeds `u32` is rejected; and
the decoded live footprint is bounded by the same section byte cap the run-major
columns use. The columns live inside SERIES_META, under its existing section
`crc32c`; no page CRC or checksum boundary changes.

A decode that does not materialize the extension enforces less. Each
`_charged` catalog decoder skips it when its `CatalogCharge` returns false
from `decodes_provenance`, and today only the metrics series listing does
(the discovery read behind `/api/v1/series`, `/api/v1/labels` and
`/api/v1/label/<name>/values`). That decode validates the presence column as
above and checks each of the four columns' encoding tag, then steps over each
column by its `block_len` prefix. It enforces none of the other rules: column
length, `created_unix_ns` reconstruction, the in-page index range and the
live-footprint cap. A corrupt extension that still steps to the section's end
is therefore accepted by a listing and rejected by any read that decodes
provenance, such as a sample read of the same object. The section `crc32c`
covers both reads.

A decode that does materialize the extension enforces every rule above for
every flagged run, whichever series its selector matches: a corrupt column
fails a read of any series of the object with the same error. Over a
whole-section SERIES_META a decoder given a selector keeps the provenance of
the matching series only, whether the selector is equalities, a predicate over
the label set or both; a run of another series is checked and not kept. Over
SERIES_META_CHUNKS it builds the provenance of every flagged run of a frame.
The live-footprint cap counts every flagged sample at 64 bytes in both forms,
whichever series match.

Both SERIES_META forms carry the columns. In the whole-section form (kind 6)
they are the trailing blocks 17-21 above. In the sparse (chunked)
SERIES_META_CHUNKS form (kind 9) the same columns are re-laid per chunk, scoped
to each frame's runs; see SERIES_META_CHUNKS below. A merged L1 object over a
large tenant is exactly the sparse case, so the sparse form must carry them
(ADR-0092 decision 1).

## Sparse catalog

At or above the sparse-emission threshold, `series_count >= 4096`, the
whole-section SERIES_META (kind 6) is replaced by SERIES_META_CHUNKS (kind 9)
and SERIES_IDX (kind 8) is added, so a point lookup on a large object fetches
a few KB rather than the whole catalog. The two ship together. The threshold
is a writer-side constant, not a reader contract: presence is signalled by
the sections themselves. The stride is `K = 512` for both the sparse-id index
and the meta-chunk grouping: every Kth id is indexed, and every K series form
one chunk.

Below the threshold a v7 object carries the kind-6 catalog whole and its
grammar is identical to the pre-sparse compaction layout byte for byte, so a
small L0 object with no exemplars and no merged runs pays nothing for being v7
beyond the trailer version field.

### SERIES_IDX (kind 8, uncompressed body)

```
version:       u8    (= 1; SERIES_IDX layout version, internal to the
                      section, distinct from the trailer version)
flags:         u8    (reserved, 0)
reserved:      u16   (0)
stride:        u32   (K = 512)
series_count:  u32
sparse_count:  u32
sparse_count sparse entries, each:
    id:            [u8; 16]   (indexed series id, strictly ascending)
    ids_offset:    u64        (byte offset within SERIES_IDS payload: 4 + index*16)
    window_len:    u64        (byte length of the id window this entry heads)
    window_crc32c: u32        (crc32c over SERIES_IDS[ids_offset .. +window_len])
chunk_stride:  u32   (K = 512)
chunk_count:   u32
chunk_count chunk-directory entries, each:
    frame_offset:            u64  (stored offset within SERIES_META_CHUNKS)
    frame_stored_len:        u64  (stored/compressed frame length)
    frame_uncompressed_len:  u64
    first_index:             u32  (absolute series index of the frame's first row)
    n:                       u32  (series in the frame)
    frame_crc32c:            u32  (crc32c over the stored frame bytes)
```

Entry `p` indexes series `p*stride` and heads the window covering ids
`[p*stride, (p+1)*stride)` (the last runs to the SERIES_IDS payload end).
Chunk `k` covers series `[first_index, first_index + n)`; the directory is
dense, `first_index` running `0, K, 2K, ...`. A reader rejects
`version != 1` (`UnsupportedSparseIndexVersion`) and a zero stride. Beyond
that, `parse_series_idx` fully validates the section's internal structure
before any lookup runs: `sparse_count`/`chunk_count` must match
`series_count`/stride, each entry's `ids_offset` and `window_len` must match
their formulas exactly, and the chunk directory's `first_index`/`n` must form
the dense `0, K, 2K, ...` chain with no gap or overlap. Any violation is
`BadSparseIndex`, so a corrupt-but-crc-consistent index fails to parse rather
than silently answering lookups as absent. SERIES_IDX is small, always
fetched whole, and covered by its ordinary `Section.crc32c`; the per-window
and per-chunk crc32c it carries verify the *other* sections' range-GETs.

### SERIES_META_CHUNKS (kind 9)

A header identical to SERIES_META's preamble (`count`, `schema_count`,
schemas, `run_total`) then `chunk_count` zstd frames concatenated; each
frame's stored range and crc32c live in the SERIES_IDX chunk directory, not
inline. The header carries the shared schema list, used only by whole-catalog
reassembly. Each frame decompresses to a self-contained run-major column set
for one chunk of `n` series:

```
n: u32
frame_run_total: u32
ts_base:   varint   (running TS_PAGES end before this frame's first run)
val_base:  varint   (running VAL_PAGES end before this frame's first run)
hist_base: varint   (running HIST_PAGES end before this frame's first run)
then the same block_len-prefixed columns as SERIES_META blocks 1-16, scoped
to this frame (schema_ref/value_ord over n series, the run columns over
frame_run_total runs)
then, iff at least one run in this frame carries per-sample provenance,
the five provenance blocks 17-21 scoped to this frame: presence over
frame_run_total runs, then the four value columns over this frame's flagged
samples (same Enc-tagged encode_i64 blocks, same base-relative deltas)
```

The column meanings and reconstruction arithmetic are SERIES_META's, verbatim,
except the per-run page running sum starts from the frame's
`ts_base`/`val_base`/`hist_base` rather than 0. Those bases are the running
section `end` accumulated over every run before this frame's first, so the
reconstructed absolute offsets are identical to a whole-section reconstruction.
`run_created_delta` reconstructs against `footer.base_created_unix_ns` and
`run_min_ts_delta` against `footer.min_event_ts_ns`, as in the whole form. A
page-location reader skips the `schema_ref`/`value_ord` blocks (labels are not
needed for a by-id fetch) via their `block_len` prefixes.

The chunked form re-lays the identical raw delta/gap/len columns plus per-frame
bases, so the whole-catalog decode of a sparse object is bit-identical to the
whole-catalog decode of the same batch below the threshold, and a sparse
point-probe of any series is bit-identical to that series' slice of it. The
per-sample provenance columns re-lay the same way: a frame emits blocks 17-21
only when one of its runs is flagged, so a provenance-free frame is byte-
identical to one written without the capability, and the deltas (relative to
the same `footer.base_created_unix_ns`) transfer verbatim from the whole-section
form. A frame with no flagged run omits the extension, and its series decode as
run-wide, exactly as below the threshold.

## EXEMPLARS (kind 10, uncompressed body)

Added in v6 (ADR-0047), unchanged in v7. Optional: present iff at least one
sample in the object carried an exemplar. Absence is always legal and means the
object has no exemplars.

```
count: u32                    (record count)
count records, each:
  series_index: uvarint       (index into sorted SERIES_IDS)
  ts_delta:     zigzag varint (ts_ns - footer.min_event_ts_ns)
  value:        8 bytes       (IEEE-754 f64, little-endian bit pattern)
  trace_id:     16 bytes      (all-zero means absent)
  span_id:      8 bytes       (all-zero means absent)
  attr_count:   uvarint
  attr_count pairs:
    name_ord:   uvarint       (LABEL_DICT ordinal)
    value_ord:  uvarint       (LABEL_DICT ordinal)
```

Records are sorted by `(series_index, ts_ns)`, ascending. Two records can
share a key. A per-series lookup is therefore a scan that stops early on the
sort invariant rather than a search: the record width varies with
`attr_count`, so records are not addressable by index and binary search is
not possible. A lookup returns every record at the key, not the first.

Duplicate keys are legal because compaction copies exemplars verbatim and
never drops a record. Two L0 objects can each hold an exemplar for the same
series at the same timestamp, which is what a retried write produces, and
both must reach the L1 output. Readers therefore reject only a descending
key (ADR-0047, 2026-08-03 amendment).

The writer sorts with a stable sort, so records that share a key keep the
caller's order and the encoded bytes stay a function of the input order
alone.

`value` is stored as the raw f64 bit pattern, not a decimal form, so a NaN
payload and a negative zero survive a write-read round trip exactly. Every
float comparison against an exemplar value must use bit patterns
(`f64::to_bits`), never `==`.

Attribute strings intern into the object's existing LABEL_DICT rather than
a dictionary of their own. An exemplar attribute that repeats a series
label name or value therefore costs nothing beyond its two ordinals.

`trace_id` and `span_id` use the same all-zero convention the rest of the
format uses for an absent fixed-width id. A producer that explicitly sends
an all-zero trace id is indistinguishable from one that sends none, which
matches W3C Trace Context: an all-zero trace id is reserved as invalid, so
the two cases have the same meaning to any consumer.

Readers reject, as Corrupted and never a panic: a `series_index` at or
beyond `series_count` (`ExemplarSeriesIndexOutOfRange`); any record whose
`(series_index, ts_ns)` is less than its predecessor's
(`ExemplarRecordsUnsorted`); a `ts_delta` whose sum with
`footer.min_event_ts_ns` overflows (`TimestampOverflow`); a `name_ord` or
`value_ord` outside the LABEL_DICT; a record whose fixed-width fields run
past the section end (`Truncated`); and any byte left over after the last
record (`TrailingBytes`).

A `count` of 0 is not rejected by the decoder: it yields zero records and
consumes the section exactly, so it is indistinguishable from a
well-formed section that happens to be empty. The writer never emits one,
which is why absence rather than a zero-count section is the representation
of "no exemplars". A reader that meets one has met a foreign writer, not a
corrupt object, and treating it as zero exemplars is the safe reading.

**Compaction rule.** Exemplar records are copied verbatim, remapping only
`series_index` into the output's own sorted SERIES_IDS. They are never
merged, re-sorted, or deduplicated across inputs. An exemplar carries no
dedup priority of its own (it inherits its sample's), so any rule that
dropped one exemplar in favour of another would make an L1 object something
other than the exact multiset of its inputs, which is precisely what
ADR-0018's overlap harmlessness forbids.

L0-to-L1 compaction implements that rule: it decodes each
input's section through `decode_exemplars_section` (the public wrapper over
`decode_exemplars_from_decoded`, which owns the whole-section decode),
resolves each record's `series_index` to the series id it named, and hands
the records to the output writer, which resolves the id back into an index
in the output's own SERIES_IDS. Records of one series keep canonical input
order, and the writer's stable sort by `(series_index, ts_ns)` leaves the
section ascending with equal keys intact. Every input exemplar must reach
exactly one output part, or the run is abandoned before anything is
published -- except an erasure rewrite (ADR-0064 §4), which drops an
exemplar matching the erasure predicate instead of carrying it forward, by
design rather than by fault.

## Page format (TS, VAL, HIST)

```
enc:  u8      encoding of the uncompressed payload
comp: u8      0=none, 1=lz4 (block format with u32 uncompressed-size prefix)
crc:  u32     crc32c over: series_id (16 bytes) || enc || comp || stored payload
payload
```

The crc includes the owning series_id as a prefix (ADR-0010 §4): a page read
through a mis-planned range or attributed to the wrong series fails closed,
and a flipped enc/comp byte cannot cause silent misdecoding.

| enc | payload |
|---|---|
| 1 TS_DELTA_VARINT | first ts_ns as varint-zigzag from the run minimum; then deltas varint-zigzag. Handles irregular and out-of-order deltas. Accumulation is overflow-checked; each decoded ts must lie within the run's [min_ts_ns, max_ts_ns]. |
| 2 TS_GCD_I64 | `uvarint gcd`, one `ravel_codec::encode_i64` tag byte, then the encode_i64 bytes for every timestamp divided by the page GCD (ADR-0092 decision 6). Decode multiplies back by the GCD; each ts is bounds-checked as above. A second timestamp encoding, selected per page against enc 1 (see below), never a replacement. |
| 16 VAL_GORILLA | Gorilla XOR bit stream: first f64 raw 64 bits; then XOR with previous, classic control-bit scheme (Gorilla paper 4.1.2), padded to byte. Pure bit manipulation: NaN payloads, -0.0, denormals round-trip exactly. |
| 17 VAL_RAW_F64 | count * f64 LE. Fallback when XOR encodes larger than raw. |
| 18 VAL_ALP | ALP (ADR-0092 decision 6): `e` (1 byte decimal exponent), one `encode_i64` tag byte, `uvarint int_len`, the encode_i64 bytes for the fit digits, `uvarint exception_count`, then each exception as `uvarint index` + 8-byte raw f64. A value the exponent does not reproduce bit-exactly (non-finite, out of the i64 domain, -0.0) is an exception, so every bit round-trips. |
| 19 VAL_GCD_DELTA_FOR | GCD-of-deltas + frame-of-reference (ADR-0092 decision 6): a marker byte (0 = whole-page raw f64 fallback, 1 = model), then for the model `e`, `zigzag first digit`, `uvarint delta-gcd`, and a FOR bit-pack (`zigzag min`, width byte, LSB-packed offsets) of the GCD-reduced digit deltas. The raw fallback stores count * f64 LE, so every bit round-trips. |
| 32 HIST_SPANS | native-histogram records (below). |

Writers choose VAL encoding per page by encoded size, keeping the smallest
final page and the incumbent (GORILLA, then RAW_F64) on a tie: GORILLA unless
it encodes `>= 8*count` bytes (then RAW_F64), and either integer-model codec
(ALP, GCD_DELTA_FOR) only when it is strictly smaller than that incumbent
choice (ADR-0092 decision 6). Every VAL page is stored `comp = 0`, so a
candidate's payload length is its final page size. Because a new codec must be
strictly smaller, a VAL page is never larger than the incumbent would have
produced, and the integer-model codecs fall back rather than expand on noisy
floats. The raw-fallback rule means a 1-sample series stores VAL as enc 17
unless an integer-model codec is smaller.

Writers likewise choose TS encoding per page, but the comparison is
post-compression: TS_DELTA_VARINT is lz4-compressed when it clears the 64-byte
floor and shrinks (see below), and its *final* payload is compared against the
uncompressed TS_GCD_I64 candidate, keeping the smaller with TS_DELTA_VARINT on
a tie. This is what stops the GCD stack from regressing an exactly-regular
millisecond stream, where the repeated varint collapses under lz4 to a fraction
of the bare-encode_i64 size. HIST_SPANS pages always use
`comp = 0`. TS_PAGES is shared by scalar and histogram series; a histogram
series' `k`-th timestamp corresponds positionally to its `k`-th histogram
record. A page's record count is implicit: it equals the run's
`run_sample_count`.

Sample order within a page: ascending ts; ties keep insertion order, which
requires a STABLE sort in the writer. Duplicate timestamps are preserved at
L0. Cross-segment dedup order is in docs/catalog-and-mvcc.md; values compare
by f64 bit pattern everywhere.

### Native histogram value model and HIST_SPANS record

A native histogram sample is span-based (the superset of OTLP's contiguous
shape and Prometheus's sparse shape): `scale` (signed, `>= -53`; `-53` =
custom boundaries via `custom_values`), `zero_count`/`zero_threshold`,
`count`, optional `sum`, `reset_hint`, and per-side (positive, negative) lists
of `(offset, run of counts)` spans. Int/float duality: all counts are u64
absolutes or all f64 absolutes for one sample, never mixed. `min`/`max` and
exemplars are not carried.

Bucket indexes are Prometheus indexes. With `base = 2^(2^-scale)`, positive
bucket `i` covers `(base^(i-1), base^i]` and negative bucket `i` covers
`[-base^i, -base^(i-1))`. An OTLP bucket index is one lower for the same range,
so OTLP ingest adds 1 to each offset. Releases up to v0.42.0 stored the OTLP
offset unchanged. Such a sample reads one bucket too close to zero, and nothing
in the object marks it.

A delta native histogram sample (kind 3) is written with `reset_hint` GAUGE,
which is what Prometheus uses for a histogram that is not a counter. The
producer of the sample sets it. The segment writer stores the hint it is given
and does not check it against the kind, and a reader takes the temporality from
`value_kind`, not from the hint.

```
one histogram record:
  flags:          u8
    bit 0   count_kind        0 = integer (u64), 1 = float (f64)
    bit 1   has_sum
    bits 2-3 reset_hint       0 UNKNOWN, 1 YES, 2 NO, 3 GAUGE
    bits 4-7 reserved (writer MUST emit 0, reader MUST reject nonzero)
  scale:          sint32 varint            (>= -53; -53 = custom boundaries)
  zero_threshold: f64 LE
  zero_count:     varint (int) | f64 LE (float)
  count:          varint (int) | f64 LE (float)
  sum:            f64 LE, present iff has_sum
  custom_values:  present iff scale == -53
    custom_values_count: varint
    custom_values_count * f64 LE     (strictly ascending boundaries)
  positive side:
    span_count: varint
    span_count * (offset: sint32 varint, length: varint)   length > 0
    bucket_counts: sum(length) entries, each varint (int) | f64 LE (float)
  negative side: identical grammar
```

Validation, all violations Corrupted: `scale < -53`; `custom_values`
present-iff-`scale == -53` and strictly ascending; every span `length > 0`;
`count >= zero_count` and `>= sum(all bucket_counts)` (checked in the count's
kind; NaN/Inf float sums pass through unchanged); exactly `run_sample_count`
records ending exactly at the page payload end; nonzero reserved flag bits.

### VAL_RAW_F64 alignment

The VAL_PAGES section `offset` is congruent to 0 mod 8, and every multi-sample
VAL_RAW_F64 (enc 17) page's payload start (page offset + 6) is congruent to 0
mod 8 relative to the section start, so raw f64 payloads are eligible to back
an Arrow buffer in place, with no copy (docs/adrs/0013). The writer inserts
`0x00` pad before such a
page's header and records it in that run's `val_page_gap`. TS and HIST pages
are never aligned (varint/field-decoded, never viewed directly).

Single-sample no-pad rule (ADR-0092 decision 4). A raw-`f64` VAL page holding
exactly one sample carries no alignment pad: a one-sample page never backs an
Arrow buffer in place (the query path materializes it), so the pad it would pay
buys nothing. Such a page's `val_page_gap` is zero and its payload start is not
required to be 8-aligned. Multi-sample raw pages are aligned as above. This is a
pure byte saving; readers do not depend on the alignment of any raw page they
decode field by field.

## Checksums

Every byte a reader interprets is checksum-verified before use (ADR-0010 §4).

- Whole-object blake3 is computed by the writer and recorded in the commit
  record; the first 16 hex chars are embedded in the data key.
- `footer_crc32c` guards footer + trailer (including the version byte).
- `Section.crc32c` guards each section's full stored bytes, verified before
  any of its content is decoded.
- Because a whole-section crc cannot check a range-GET, the sparse partial
  fetches carry their own crc32c: the id-window and meta-chunk-frame crc32c
  both live in SERIES_IDX (itself always fetched whole and section-crc
  covered). A whole SERIES_META_CHUNKS read verifies the section crc; a
  single-frame read verifies the frame's own crc32c from the directory.
- The page crc guards series binding, enc, comp, and payload, checked on
  first touch. Under v7 (ADR-0092 decision 1) L1 compaction merges every
  contributing run of a series into one run and re-encodes its pages, so page
  CRCs are recomputed rather than carried. (An L0 flush and any path that does
  copy a page byte-for-byte keeps the original per-page crc, since a verbatim
  copy alters none of `series_id || enc || comp || payload`.)
- EXEMPLARS carries no crc beyond its section crc32c, and that is sufficient
  because every read of it decompresses and verifies the whole section
  first: there is no ranged fetch into the section, so there is no partial
  read for a whole-section crc to miss. The per-series probe scans the
  already-verified bytes. If a future change adds a ranged probe into
  EXEMPLARS, it needs its own per-range crc for the same reason SERIES_IDX
  carries the meta-chunk-frame crcs.

## Sparse reader protocol

A selective read that already knows a target series id:

1. Suffix-probe and parse the footer (reader-protocol steps 1-4). If
   SERIES_IDX (kind 8) is absent, this is a below-threshold object: use the
   whole-catalog path against kind 6.
2. Fetch SERIES_IDX whole (its `Section.crc32c` verifies it) and parse it.
3. Binary-search the sparse ids for the window that must contain the target;
   a target below the smallest indexed id is absent.
4. Range-GET the SERIES_IDS window and verify it against the entry's
   `window_crc32c` before trusting it.
5. Binary-search the fetched window for the target id, yielding its absolute
   series index (or absent).
6. Look up the covering chunk, range-GET its stored frame, verify it against
   the chunk's `frame_crc32c`, then decompress.
7. Decode the target row's runs from the frame (each run's provenance,
   bounds, and TS/VAL/HIST page ranges), and range-GET those pages (per-page
   crc unchanged).

Composition with the metric index (ADR-0020): postings prune which segments a
query reads; SERIES_IDX prunes what a query reads within one segment.

## Size targets

L0: 8 to 64 MiB nominal (adaptive batching); tests use tiny objects. The
suffix-fetch default (64 KiB) covers footers for expected L0 series counts
(the catalog lives in sections, not the footer, so the footer stays small
even at high cardinality).

## Writer edge rules

Zero-sample series are dropped (a page cannot encode zero values); at run
granularity, a run with `sample_count == 0` is dropped and a series left with
no runs is dropped entirely. Duplicate series ids across the input batch are a
writer error. An empty segment records `min_event_ts_ns = max_event_ts_ns =
base_created_unix_ns = 0`.

An exemplar naming a series that the output does not carry is a writer
error (`ExemplarUnknownSeries`), not a silent drop. A series can leave the
output through the rules above, so this is reachable, and it must fail
loudly: an exemplar points at a measurement, and one that points at nothing
is a defect in the caller.

When every exemplar is dropped, or none was supplied, the writer omits the
EXEMPLARS section rather than emitting a zero-count one.
