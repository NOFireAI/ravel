# RLOG: Ravel Log Segment Format

Persistent contract (ADR-0029). Any change bumps the trailer version. This
build reads versions 5 and 6 and writes version 5 until an operator activates
version 6 (ADR-5699 decision 5, ADR-4233). Version 6 is version 5 with an
`origin` byte in every FIELD_DIR entry and a BODY_PATHS list in the footer; see
[Versions 5 and 6](#versions-5-and-6). Version 5 (ADR-2135) added the footer's
sort descriptor and
clustering generation, put the covered-column list, under its own crc32c, at
the head of BLOOM, sized bloom filters to a multiple of 512 bits, and
registered encoding tags 10 to 13. Versions 1 to 4 have no reader: each was
deleted when a later version landed, version 4's with version 5 and version 3's
by ADR-0892. Version 2 added the footer's compaction-identity fields and version
1 was the format-only initial release.

<!-- reader-supported-versions: ravel_logseg = 6, 5 -->
<!-- Checked against ravel_logseg::footer::SUPPORTED_VERSIONS by
     scripts/check_format_version_docs.py; keep it in step with the reader
     window above when it changes. -->

**Upgrade and rollback posture at HEAD.** Installing this build changes no
object: it keeps writing version 5, which the build before it reads, so a
rollback is safe. The step that ends that is `ravel-cli compat activate
--family rlog --version 6`, which only a keyed deployment can run. Once an
RLOG 6 object exists, a build whose window stops at 5 fails closed on it with a
typed `UnsupportedVersion`, and retention's version hold declines to delete it
but cannot make it readable (ADR-0531, 2026-09-27 amendment). A tombstoned
bucket holding such an object is kept past its retention window rather than
swept, and is retired by the first pass of a build that reads the version. See
[Rollback versus downgrade](compatibility.md#rollback-versus-downgrade) and the
operator procedure in
[Rolling a format bump](guides/operations/maintenance.md#rolling-a-format-bump).

The paragraph above is the posture at HEAD and not a description of every
bump this format has had. 0.11.0 shipped a reader accepting v3 and v4 while
writers emitted v4, and a v3 store upgrading to 0.11.0 kept its objects
readable. ADR-0892 closed that window in 0.12.0 and characterises it as an
unretired predecessor reader rather than an N/N-1 policy in force. The
irreversible boundary for a v3 store was 0.11.0 to 0.12.0, not 0.10.x to
0.11.0.

Version 5 changed two byte layouts: the BLOOM section gained its
covered-column list, and filters are no longer rounded to a power of two, so
the version-4 BLOOM parser would misread a version-5 section. The footer gained
two fields (`sort_descriptor`, `clustering_generation`). By default the writer
at version 5 records no sort descriptor and generation 0, covers every column
version 4 indexed, and emits tags 10 to 13. It chooses each page's encoding
by stored size (by estimate under the `Estimated` page choice; see
"Encoding choice"), and stores a string column chunk on one row-group
dictionary (tags 12 and 13) when that is strictly smaller (see "Encodings
(tag registry)" and "Row-group string dictionaries"). A version-4 object is
refused with `UnsupportedVersion` from the
trailer alone, before the footer or any section is requested. A store holding
version-4 objects is older than the releases
[compatibility.md](compatibility.md#supported-starting-releases) covers.

Version 4 changed the BLOCKS layout, deleted the per-block header, and
redefined the SKIP_IDX level-0 block crc, so it was a versioned change rather
than the additive kind ADR-0029's carve-out excepts -- whatever PAGE_DIR's own
kind number would imply on its own. Since version 4 every object carries a
PAGE_DIR section, and one that does not is refused.

Version 3 changed no byte layout: it changed which value a `NumStat` bounds
(see "SKIP_IDX" below). Nothing in the bytes distinguishes a v2 stat from a v3
one, which is exactly why the trailer version moved rather than a section-local
one. v2 read and write support was deleted in the same change that introduced
v3.

### Versions 5 and 6

Version 6 (ADR-5699) differs from version 5 in two places and nowhere else:

- every FIELD_DIR entry starts with an `origin` byte, and an entry with origin 1
  is the column of a declared body path (see [FIELD_DIR](#field_dir-uncompressed-form));
- `LogFooter` field 19, `body_paths`, may list entries (see
  [BODY_PATHS](#body_paths)).

An object with no body-path column written at 6 differs from the same records
written at 5 in one zero byte per FIELD_DIR entry, what the footer's section
list says of that section and of where the ones after it start, and the trailer
version (`versions_5_and_6_differ_only_in_field_dir_and_trailer`, module
`writer::tests`). The stored body column is the same bytes at both versions
whatever paths are declared
(`body_bytes_equal_those_of_the_same_records_written_as_rlog5`,
`tests/rlog6_body_paths.rs`).

A writer given declared body paths (`RlogWriter::with_body_paths`) at version 5
ignores them, reads no body and writes the bytes it writes without them
(`a_version_5_write_is_the_same_with_and_without_declared_paths`). **Two kinds
of production caller give a writer body paths**: the ingest log flush, the ones
the tenant declares ([ingest.md](ingest.md#declared-body-paths-adr-5699)), and
a rewrite of log objects (compaction, `migrate` and its part re-encode, the
erasure rewrite), the ones its inputs list, and for `maintain migrate
--body-paths` also the ones the tenant declares ([Rewrites](#rewrites)). The alert
and audit writers give none, so their objects hold attribute columns only and
list no body path.

**Version lifecycle and migration (ADR-0066 and ADR-4233, normative).** RLOG is
a Class A bulk data-object format. The window is at most N/N-1 in a release
build, readers first: the release that introduces N reads both versions and
keeps writing N-1 until `compat activate` names N for the `rlog` family in
`sys/compat`. Every production writer takes its version from that record: the
ingest log flush, compaction, `migrate` and its part re-encode, the erasure
rewrite, the audit writer (which legal holds, provisioning and query audits go
through) and the alert evaluator. A process with no `sys/compat` policy (an
unkeyed deployment) writes `WriteVersion::CURRENT`, which is 5. The window is
single-sourced as `ravel_logseg::footer::SUPPORTED_VERSIONS`; the reader gate
and `audit-versions` read it.

RLOG compaction decodes every input's records and re-encodes them from
scratch, so an old-version object is
migrated forward by the normal compaction and `maintain migrate` paths with no
special page-copy carve-out; retention also ages old objects out. The migrate
job verifies and raises the per-(tenant, signal) format floor, and support for
reading N-1 is deleted only by a later release, on an uncontradicted certificate
for N (ADR-4233 decision 7). `audit-versions` reports the mix. For the same
reason a compaction accepts an input above the version it writes: a run with no
`sys/compat` policy compacts RLOG 6 inputs into RLOG 5, which loses their
body-path columns, a copy of what the body text holds, and no record or
attribute (`a_run_writing_5_carries_an_rlog_6_input_over_as_5`,
`crates/ravel-maintain/tests/rlog6_activation.rs`). A re-encode of compacted
parts does not: it holds a bucket whose compaction record names a part above its
target version (`newer_than_writable`).

**Writer version and the test-only drill window (ADR-4233 decisions 2 and 9).**
A writer emits the version its caller
chooses inside the window: `RlogWriter::with_write_version` takes a
`ravel_logseg::WriteVersion`, whose constructor refuses any version outside
the window with `UnsupportedVersion`, and a writer not given one emits
`WriteVersion::CURRENT` (5) on the row-major, columnar and compacted paths
alike; for a fixed input, row-major `finish` writes the same bytes it wrote
before the version parameter existed. The `format-drill` cargo feature, off by default,
adds the drill version 7, which is version 6's bytes with only the trailer
version raised and the footer crc recomputed over it; it widens the window to
{7, 6, 5} and the reader decodes 7 as it does 6. The feature
exists only for compatibility tests: no default feature set includes it, and
`scripts/guards/check-release-profile.sh` refuses it in the published-image
build (the root `Dockerfile` and `publish-images.yml`) and in any default or
non-dev feature set. Without it the window is {6, 5} and an object stamped 7 fails
with `UnsupportedVersion(7)`. Tests, in sentence order (module
`writer::tests` unless named): `write_version_refuses_versions_outside_the_window` and
`default_writer_output_matches_the_digest_pinned_before_the_version_parameter`
in `tests/golden_bytes_v5.rs`;
`writer_emits_the_drill_version_and_reader_admits_it_under_format_drill`
and `window_versions_proptest::random_batches_round_trip_at_version_6_and_the_drill_version`;
the guard's `format-drill` cases in
`scripts/guards/check-release-profile.test.sh`;
`the_window_is_versions_5_and_6` in `footer::tests`.

Parsers treat every offset, length, count, and tag read from stored bytes
as untrusted input: bounds-check everything, overflow-check every
accumulation, fuzz all decoders. No `unsafe`. Every violation is a typed
`Corrupted` error, never a panic and never wrong data.

RLOG is a sibling of RSEG (docs/segment-format.md), not an amendment: it
copies RSEG's conventions (16-byte trailer, protobuf footer, crc32c
discipline, suffix-GET reader protocol) and shares none of its bytes. All
integers are little-endian. "varint" means protobuf-style LEB128;
"ivarint" means a signed value zigzag-mapped then LEB128-encoded. A
canonical LEB128 varint is at most 10 bytes and readers reject overlong
encodings.

## Object layout

```
+---------------------------------------------------+
| BLOCKS       row blocks (column pages)            |  kind 3
| KEY_IDX      per-field exact (key8, block) index  |  kind 9 (optional, ADR-2707)
| POSTINGS     per-field term -> block postings     |  kind 6 (optional)
| BLOOM        per-block token blooms               |  kind 5
| SKIP_IDX     multi-level min/max index            |  kind 4
| PAGE_DIR     per row group, per column chunk,     |  kind 8
|              per page: offset/len/enc/comp/crc    |
| STREAM_DIR   stream directory                     |  kind 1
| FIELD_DIR    field directory                      |  kind 2
| footer: LogFooter protobuf bytes                  |
| trailer (16 bytes):                               |
|   footer_len:   u32                               |
|   footer_crc32c:u32                               |
|   version:      u16   (5 or 6)                    |
|   signal:       u8    (2 = logs)                  |
|   reserved:     u8    (= 0)                       |
|   magic:        [u8;4] = "RLG1"                   |
+---------------------------------------------------+
```

Writers emit the sections physically in the order shown above, not in
kind order. STREAM_DIR and FIELD_DIR follow PAGE_DIR, and BLOOM and
POSTINGS (with KEY_IDX, when present) precede SKIP_IDX, so the four
directories (SKIP_IDX, PAGE_DIR, STREAM_DIR, FIELD_DIR) sit next to the
footer and a tail probe long enough for them and the footer carries all of
them whatever the index sizes (ADR-0699, 2026-10-24 amendment). Objects
written before that amendment hold STREAM_DIR and FIELD_DIR at offset 0,
ahead of BLOCKS, and BLOOM and POSTINGS after PAGE_DIR. The reorder needed
no trailer version bump: it changes no section's grammar and no kind's
legality, the only changes the bump rule under "Version" below covers.
Readers rely only on the footer's section offsets, never on adjacency or
on kind order, so they open objects of either order. Bytes between
sections are permitted and MUST be `0x00`; readers never interpret them.

`footer_crc32c` is computed over: the `LogFooter` bytes, then `footer_len`
(u32 LE), `version` (u16 LE), `signal`, `reserved`, `magic`. Every
trailer byte except the crc field itself is covered (ADR-0010 §4).

## Reader protocol

Identical in shape to RSEG v1:

1. Reject objects smaller than 16 bytes as `Corrupted`.
2. Suffix-GET the object's tail (or the whole object if smaller). Verify
   `magic`, `version`, `signal`, `reserved`. The suffix length is a reader
   choice, not a format constant: it should cover the footer and whatever tail
   sections the reader is about to need, and a reader that guesses short
   pays for it with step 3's extra ranged GET. `ravel-query`'s log fetcher
   probes 256 KiB, sized so that one probe carries the footer, SKIP_IDX and
   PAGE_DIR past the BLOOM section that sits between them (ADR-0699
   decision 5). The compactor probes `rlog_footer_probe_bytes`, 128 KiB
   by default (RSEG and RSPAN inputs keep the 64 KiB `footer_probe_bytes`),
   and keeps the probe for the length of one input's catalog load: every
   section that load reads (the four directories, POSTINGS, the
   KEY_IDX prefix) is sliced from the probe when it lies wholly inside it and
   fetched by one ranged GET otherwise, so an input whose catalog the probe
   holds costs one GET. The covered-column list of an uncompressed BLOOM,
   which the merge reads after every catalog is loaded, is copied out of the
   probe when the probe holds it, and is otherwise one ranged GET; the probe
   itself is dropped once the catalog is built.
3. Require `footer_len > 0` and `16 + footer_len <= total_size`;
   otherwise `Corrupted`. If the suffix did not cover the footer, issue
   one more ranged GET.
4. Verify `footer_crc32c` (over the bytes defined above) before decoding
   the footer.

## LogFooter

Defined in `proto/ravel/logseg.proto` (`ravel.logseg.v1.LogFooter`).
Field numbers are frozen; only additive changes with new field numbers
are permitted.

- identity: `tenant_hash` (16 bytes), `shard`, `writer_id` (16 bytes),
  `writer_epoch`, `writer_seq`. These MUST match the commit record the
  reader resolved the object from (ADR-0010 §7).
- summary (skip index level 2): `min_ts_ns`, `max_ts_ns`,
  `min_observed_ts_ns`, `max_observed_ts_ns`, `record_count`,
  `block_count`, `stream_count`.
- `sections`: repeated `Section { kind, offset, len, crc32c, comp,
  uncompressed_len, prefix_len }` (`prefix_len = 7` is additive under
  ADR-2707: set only on a KEY_IDX entry, ignored by readers that
  do not know it); the pre-ADR-2707 form is `Section { kind, offset, len, crc32c, comp
  (0=none, 2=zstd), uncompressed_len }`.
- compaction identity (ADR-0032, field numbers 14-16, added in trailer
  version 2): `level` (uint32, 0 = L0 flush object, 1 = L1 compacted
  part), `input_set_hash` (bytes, over the sorted input list, same
  canonical convention as RSEG), `part_index` (uint32, part ordinal
  within one compaction output). RLOG carries no
  `base_created_unix_ns`-equivalent: unlike RSEG it has no cross-writer
  record dedup that needs a recovered per-run creation time (retry
  duplicates are structurally impossible at the RLOG write path).
- row order (ADR-2135 decision 2, field numbers 17-18, added in trailer
  version 5): `sort_descriptor` (optional `SortDescriptor { bucket_width,
  key_columns }`) and `clustering_generation` (uint64). An absent descriptor
  means the default `(stream_ref, ts)` order. A present one orders rows by
  `(stream_ref, ts.div_euclid(bucket), key_1, ..., key_n, ts)`, with
  `bucket_width` one of 1 hour, 6 hours, 1 day and one to four key columns,
  each a name and a type (str, i64, bool, bytes). `clustering_generation` is
  the tenant clustering generation the object was written under: 0 means the
  tenant never set a key, and a cleared key leaves the descriptor absent with
  a nonzero generation. The writer records the descriptor and generation its
  caller passes to `RlogWriter::with_sort_descriptor`, and no descriptor and
  generation 0 when the caller passes none; see "BLOCKS" for the order it
  writes and the descriptors it refuses.
- `body_paths` (ADR-5699 decision 5, field number 19, version 6 only): the
  BODY_PATHS list, below.
- unknown section kinds MUST be skipped by readers (forward
  compatibility).

An **L0 flush object** (one object per writer flush, emitted by the
ingest log shard via `RlogWriter::finish`) stamps the compaction-identity
fields at their sentinels explicitly: `level = 0`, `input_set_hash`
empty, `part_index = 0`. An **L1 compacted part** is emitted by the
compactor (`ravel-maintain`) via `RlogWriter::finish_compacted`, which
runs the identical section-building pipeline as `finish` and stamps
`level = 1`, the compaction's `input_set_hash`, and the part's
`part_index` (see "Compaction (L0 → L1)" below). These three fields live
inside the protobuf-encoded `LogFooter` and are therefore already covered
end to end by `footer_crc32c` (verified before the footer is decoded);
they need no separate checksum.

Validation (all violations `Corrupted`, never panics):

- At most one section per known kind. All five v1 kinds
  (STREAM_DIR, FIELD_DIR, BLOCKS, SKIP_IDX, BLOOM) are mandatory. PAGE_DIR
  (kind 8, ADR-0699) is mandatory.
  POSTINGS (kind 6, ADR-0049) is optional: present only when the writer was
  given one or more indexed field names (`RlogWriter::with_indexed_fields`);
  absence is legal and never treated as corruption. KEY_IDX (kind 9,
  ADR-2707) is optional the same way: present only when the
  writer was given a non-empty key-index set; absence is legal and never
  treated as corruption, and a reader that does not know the kind skips it.
- Every section `[offset, offset+len)` lies within
  `[0, total_size - 16 - footer_len)`, with overflow-checked arithmetic.
- `uncompressed_len` is capped by config (default 1 GiB per section) and
  the decompressed length must equal it exactly.
- A present `sort_descriptor` with `clustering_generation` 0, an unspecified
  or unknown `bucket_width`, a key column count outside 1..=4, a key column
  with an unspecified or unknown type, a key column with an empty name, or
  two key columns with the same name (whatever their types).

### BODY_PATHS

```
repeated BodyPath body_paths = 19;
BodyPath { repeated string path = 1;       object keys, outermost first
           BodyPathValueType type = 2; }   1=str 2=i64 3=bool
```

One entry per `(path, type)` the writer extracted from the body of every record
of the object and gave a column, whether or not any record had a value there
(`a_path_no_record_has_is_listed_and_reads_null`). The list and the origin 1
entries of FIELD_DIR are the same set. A path the writer was given and that got
no column, because the object's column cap was reached, is not listed
(`a_path_over_the_column_cap_is_left_out_of_body_paths`).

The list is what a reader decides from. For a listed `(path, type)` an absent
value in the column means the body has no value of that type there. For any other
pair the object says nothing: the reader has to read the body text, and must not
take the missing column for null. Every version 5 object, and a version 6 object
with an empty list, is that second case for every path. Order in the list
carries no meaning.

A reader refuses as `Corrupted`: an entry in a version 5 object; an entry with
no key, an empty key, or an unspecified or unknown type; a `(path, type)` given
twice; more entries than the 1000-column cap; an entry with no origin 1 column of
its type; and an origin 1 column with no entry. The first four are checked when
the footer is decoded and the last two when FIELD_DIR is
(`FieldDir::decode_for`), so an object that opened has the two in step.

A value is what `ravel_logseg::body_path_value` returns for the stored body text,
the path and the type (ADR-5699 decision 3): the token at the path when the text
is one JSON object and the token has the declared type, and null otherwise.

### Section kinds

| kind | name | content | comp |
|---|---|---|---|
| 1 | STREAM_DIR | stream_id -> canonical resource+scope blob, block range | zstd |
| 2 | FIELD_DIR | origin+field name+type -> column id, stats | zstd |
| 3 | BLOCKS | row blocks, per-column pages | none (per-page) |
| 4 | SKIP_IDX | skip index levels 0 and 1 | zstd |
| 5 | BLOOM | per-block token bloom filters | none (per-entry) |
| 6 | POSTINGS | per-field term -> block-index postings (optional) | none (per-block, zstd inside) |
| 7 | GRAM_IDX | reserved (ADR-0105, not implemented) | - |
| 8 | PAGE_DIR | per row group, per column chunk, per page: offset, length, enc/comp, crc32c | zstd |
| 9 | KEY_IDX | per indexed field, every distinct (key8, block ordinal) pair, bucketed (optional; ADR-2707) | none (per-bucket, zstd inside) |

STREAM_DIR, FIELD_DIR, and SKIP_IDX are compressed as whole sections
(zstd level 3 default) and always read whole. BLOCKS, BLOOM, POSTINGS and
KEY_IDX are containers: not compressed as a unit, their entries
individually addressable so one block, one bloom entry, one term block, or
one key bucket is readable alone.

## STREAM_DIR (uncompressed form)

```
count: u32
count entries, sorted ascending by stream_id (16 bytes):
  stream_id:  [u8;16]
  blob_len:   varint
  blob:       blob_len bytes, the stream-identity preimage (below)
  first_blk:  varint   } block range containing
  last_blk:   varint   } this stream's records
```

The `stream_ref` used everywhere else is the entry's ordinal (0-based).
Sorting by `stream_id` makes lookup a binary search and makes the
directory mergeable at compaction with a linear pass. Readers reject a
non-ascending sequence and an entry count exceeding the configured cap.

### The identity blob

`blob` is exactly the byte string that `stream_id` is the hash of, minus
the domain string, in this concatenation order:

```
canonical(resource_attrs)         self-delimiting: leading entry count
varint(len(scope_name))    scope_name     UTF-8, no terminator
varint(len(scope_version)) scope_version  UTF-8, no terminator
canonical(scope_attrs)            self-delimiting: leading entry count
```

`canonical(..)` is the frozen canonical attribute-set encoding of
ADR-0029 (`ravel_types::logstream::canonical_attr_bytes`): a LEB128 entry
count, then each entry as `len(key) key encode_value(value)`, entries
sorted by `(key bytes, encoded value bytes)`. `varint(..)` is LEB128.
Both attribute sets carry their own entry count and both scope strings
are length-prefixed, so the concatenation is injective: no two distinct
resource+scope inputs produce the same blob.

It follows that

```
stream_id == blake3("ravel-logstream-v1" || blob)[..16]
```

for the recipe in ADR-0029, so a reader can verify a STREAM_DIR entry's
identity from the object alone, and log stream identity is recoverable
without a side table. The blob is never empty: an empty resource+scope
still encodes as four zero bytes (two zero entry counts, two zero string
lengths).

Writers build the blob with `ravel_logseg::stream_attrs_bytes` and hand
it to the writer in every record's `stream_attrs` field; the writer
stores the bytes from the first record seen for each `stream_id`
verbatim. Every record sharing a `stream_id` must carry identical
`stream_attrs`. A disagreement means either a caller bug or a stream-id
hash collision, and neither has a truthful blob, so the writer rejects
the whole object with `LogSegError::InconsistentStreamAttrs` rather than
silently keeping one of them. That is writer input validation, not object
corruption.

The writer also decodes every STREAM_DIR blob with the reader's decoder
(`ravel_logseg::record::decode_stream_attrs`, through `stream_attr_pairs`)
and refuses the object with that decoder's `LogSegError::Corrupted` on any
blob it rejects, a scope name or version that is not UTF-8 included, so a
blob the writer stores always decodes.

### Attribute nesting depth

The encoding itself has no depth or entry-count limit. The decoders bound
both, the writer holds each column to its decoder's bounds, and admission
applies a stricter rule. For STREAM_DIR the three agree. For `attrs_raw`
they differ: objects written before the admission rule existed hold values it
refuses, and they stay valid, readable and rewritable.

The admission rule, `ravel_logseg::attr_value_fits_storage`, uses this depth
accounting. A top-level attribute set sits at level 0 and each of its values
at level 1. A list's elements sit one level below the list. A map costs two
levels: its entry set sits one level below the map, even when it is empty,
and the entry values one level below that. A value or entry set past level
32 (`ravel_logseg::MAX_ATTR_DEPTH`) does not fit.

**What a reader accepts.** Both decoders refuse an attribute set, map or list
of more than 2^20 entries (`ravel_logseg::MAX_ATTR_ENTRIES`), and refuse with
`LogSegError::Corrupted` rather than recursing past a depth cap. The STREAM_DIR
decoder (`decode_stream_attrs`) accepts a set of at most 2^20 entries exactly
when every value in it satisfies the admission rule. The `attrs_raw` decoder
keeps the older, looser depth bounds every stored `attrs_raw` value was
written under, counting maps and lists together:

- a map's entry set nested inside more than 32 maps and lists, its own map
  included, is refused, so 32 nested maps around a scalar decode and 33 do
  not;
- a map or list nested inside 128 maps and lists is refused before its entry
  count is read, empty or not, while a scalar there is read: 128 nested lists
  around a scalar decode and 129 do not, and 127 nested lists around an empty
  list decode and 128 do not.

Both depth refusals are "attrs_raw too deep"; an entry count over the cap is
"attrs_raw count over cap" for a set or map and "attr list over cap" for a
list. The 128 cap is above the 100 levels of nesting OTLP admission ever
accepted, so no `attrs_raw` value admitted through OTLP reaches it.

**What a writer may write.** The writer decodes every STREAM_DIR blob with the
STREAM_DIR decoder (above) and refuses a blob it rejects. It accepts an
`attrs_raw` overflow set exactly when the `attrs_raw` decoder decodes its
canonical encoding: it walks the values through that decoder's own checks
(`check_attrs_raw_decodable`, beside the decoder in `reader.rs`, sharing its
constants and check functions) and refuses with the decoder's error, on the
row and the columnar path, at `finish`, before the object is encoded. So a
value read back from a stored object can be written again, which compaction
and the erasure rewrite do. The check covers overflow attributes only. A
list or map value that takes a dynamic column is stored as a `Bytes` column
holding its canonical encoding without this check, and the reader returns it
as `Bytes` without decoding it, so no nesting or entry bound applies to it
on read beyond the page size cap.

**What admission accepts.** OTLP log admission holds every resource, scope
and record attribute to `ravel_logseg::attr_value_fits_storage`: the depth
rule above, so 15 maps nested around a scalar fit and 16 do not, 31 lists
nested around a scalar fit and 32 do not, and 30 lists nested around an empty
map fit and 31 do not; and no map or list in the value holds more than 2^20
entries. A value that fails is rejected at ingest, as
`AttributeTooDeeplyNested` or `AttributeTooManyEntries`, rather than at the
flush. This is stricter than the `attrs_raw` bounds because a resource or
scope attribute is stored in a STREAM_DIR blob, whose decoder applies exactly
this rule, and admission does not know where a value will be stored. The
chain: a value admission accepts is one the writer accepts in `attrs_raw`;
the writer accepts an `attrs_raw` set exactly when the `attrs_raw` decoder
decodes it; and a STREAM_DIR set of at most 2^20 entries decodes exactly when
every value in it satisfies the admission rule.

## FIELD_DIR (uncompressed form)

```
count: u32
count entries, sorted ascending by (origin, name bytes, type):
  origin:         u8   (0=attribute 1=body path), version 6 only
  name_len:       varint
  name:           name_len UTF-8 bytes
  type:           u8   (1=str 2=i64 3=f64 4=bool 5=bytes)
  column_id:      varint
  present_blocks: varint    total blocks with >= 1 value for this field
  null_count:     varint    object-wide null count for this field
```

Fixed columns occupy reserved column ids 0..=9 (`ts`, `observed_ts`,
`stream_ref`, `severity_num`, `severity_text`, `body`, `trace_id`,
`span_id`, `flags`, `attrs_raw`) and never appear in FIELD_DIR. Dynamic
attribute columns start at column id 10. Which name gets which dynamic
column id is the writer's choice (ADR-3217 decision 8 lets a load declare
the order); a reader resolves every name through FIELD_DIR and must not
assume any assignment. A key observed with two value
types yields two entries (per-type splitting). At most 1000 dynamic
columns per object; overflow keys are encoded into the `attrs_raw` fixed
column (canonical bytes, column id 9), which is scan-queryable but not
columnar and never pruned by field predicates. Readers reject a
non-ascending sequence, an entry count over the cap, an unknown type
byte, and truncation.

**Origin (version 6).** A version 5 entry has no origin byte and is an
attribute. A version 6 entry with origin 0 is an attribute and its name is the
attribute's. One with origin 1 is the column of a body path, and its name is the
path encoded as, for each key, the key's length in bytes in decimal, a colon and
the key: `["user", "id"]` is `4:user2:id` (`ravel_logseg::encode_body_path`). The
encoding is injective, and an attribute that happens to be called `4:user2:id`
differs from it in origin. Readers reject an origin byte other than 0 or 1, an
origin 1 name that is not the encoding of a path of at least one key with every
key non-empty, and an origin 1 entry of type f64 or bytes, which no JSON token
has.

The FIELD_DIR name carries no prefix. Where a column is known by its name alone,
with no origin beside it, the same encoding is put behind `__ravel_body:`:
`ravel_catalog::body_column_name(["user", "id"])` is `__ravel_body:4:user2:id`,
that prefix followed by the FIELD_DIR name. KEY_IDX fields use the prefixed name
(below). The declared-column stamps of commit records and `.cstat` entries are to
use it too (ADR-5699 decision 5); nothing writes either for a body path yet.

A body path's column is not an attribute (ADR-5699 decision 8). A lookup by
attribute name, the merged `attrs` view, an `Equals` or word predicate on an
attribute and a rebuilt record see origin 0 entries only
(`attribute_user_dot_id_and_body_path_user_id_are_two_columns`); a body-path
column is reached through `FieldDir::body_path_column`,
`ColumnSelection::with_body_path` and `ColumnarBlockView::resolve_body_path`, by
path and type. A predicate reaches it through a selector of its own,
`FieldSel::BodyPath`, and the type of the predicate's value. In an object that
lists the pair it prunes by SKIP_IDX and POSTINGS as an attribute's predicate
does, except that a string equality also prunes when the path has a column of
another type. BLOOM applies to a content predicate only, where its scope covers
the column. In any other object it prunes nothing: the missing column says
nothing about the bodies (`a_body_path_arm_prunes_only_the_object_that_lists_the_pair`,
`a_body_path_content_arm_keeps_the_same_rows_in_every_object`).

The writer gives body-path columns the first dynamic ids, in the order the paths
were declared, before any attribute, so they meet the 1000-column cap first. A
body-path column takes its null count, `present_blocks`, SKIP_IDX numeric stat
(i64 and bool) and pages by the rules of an attribute column of its type. BLOOM
covers a string one under the `all` scope only, as it does a declared attribute.
It has POSTINGS terms or a KEY_IDX field when the caller asks for one
(`body_path_columns_are_indexed_as_declared`).

A FIELD_DIR column normally exists because at least one record carries the
key as a per-record attribute. Two kinds of key that appear only at stream
level (a resource or scope attribute) across the whole object, and per-record
on no record, get a `(name, type)` column anyway:

- An **indexed** field (POSTINGS, below), if the writer was told to index the
  name (`with_indexed_fields`), so its merged-view postings have a `column_id`
  to key by (ADR-0049).
- A **numeric** field (i64, f64, bool), so its SKIP_IDX numeric stat has a
  `column_id` to key by (ADR-0095). String and bytes keys get no such column,
  since they feed no stat.

Such a column is a POSTINGS or stat key, not a materialized value: no
row writes a per-record value to it, so it is all-null in every block, it gets
no page in any block, its `present_blocks` is 0, and the reader's exact
per-record equality on the key still reads only the per-record layer (it never
resolves against the resource or scope blob). It counts against the same 1000-
dynamic-column budget as any column; one that cannot fit degrades to bloom plus
exact scan and to no stat, always legal.

## BLOCKS

When the footer carries no `sort_descriptor`, records are sorted
`(stream_ref ascending, ts_ns ascending)`. When it carries one, records are
sorted `(stream_ref, time bucket, key columns, ts_ns)` as the descriptor
defines (see "LogFooter", row order). Target 8192 records per block, cap 8 MiB
uncompressed. Per block, one page per column that has at least one value in
the block.

The writer uses the descriptor order when its caller sets one with
`RlogWriter::with_sort_descriptor`, and the rules below hold on the row-major
and the columnar write paths alike, which produce byte-identical objects:

- A record's value for a key column is its first per-record attribute with the
  key's name whose value stores as the key's type (see FIELD_DIR's per-type
  splitting; a list or map value stores as bytes), whether or not that
  attribute took a dynamic column. Stream-level (resource and scope)
  attributes are not per-record values. A record with no such attribute has no
  value for the key.
- Key values compare as values, never as dictionary ids: a record with no
  value sorts before every record with one, i64 values compare as signed
  integers, str and bytes values compare bytewise (a prefix before its
  extensions, so the empty value before every other), and false sorts before
  true.
- The time bucket is `ts_ns.div_euclid(bucket_width)` in nanoseconds (1 hour
  is 3,600,000,000,000). Rows equal on the whole
  `(stream_ref, bucket, key_1, ..., key_n, ts_ns)` tuple keep the order the
  writer received them in.
- Block and object min/max `ts_ns` stay folds over their rows: under a
  descriptor a block's first and last rows need not hold its extremes.

The writer refuses the whole object with `InvalidSortDescriptor` when it
builds it (`finish` or `finish_compacted`), before encoding any block, for a
descriptor with `clustering_generation` 0, with no key column or more than
four, or with an empty key column name or a name used twice. These are the
footer decoder's own descriptor checks, so a descriptor the writer records
passes them. A key column no record has a per-record value for, including a
name that appears only as a stream-level attribute or only with another type,
is accepted and orders nothing, since every row has an absent value for it.
When no key column has a value on any row, the rows sort by
`(stream_ref, bucket, ts_ns)` and the footer still records the descriptor and
generation. A key present on only some records is accepted too, and records
whose value sits only on the stream layer have no value for it.

A **block** is a logical unit, not a byte range. It is what SKIP_IDX level 0,
BLOOM, and POSTINGS are keyed by, and nothing about its size or its pruning
granularity changed in version 4.

A **row group** is a run of `group_target_blocks` consecutive blocks (writer
configuration, default 32, so 262,144 records at the block target). BLOCKS is
the object's row groups laid end to end in block order. Within a row group the
pages are stored **grouped by column, then by block**: all of one column's
pages for that group's blocks are contiguous (a **column chunk**), and the
column chunks of one row group follow each other in ascending `column_id`
order. The last row group of an object is short; an object with fewer blocks
than `group_target_blocks` has exactly one row group, and its layout is the
same, so a small flush object pays nothing for the level (ADR-0699 decision 1).

```
BLOCKS (version 4 and later):
  row group 0 (blocks 0..31):
    chunk column 0:   page(b0) page(b1) ... page(b31)
    chunk column 1:   page(b0) page(b1) ... page(b31)
    ...
    chunk column 104: page(b0) page(b1) ... page(b31)
  row group 1 (blocks 32..63):
    ...
```

There is no block header. Every page's `column_id`, `enc`, `comp`, `len`, and
`uncomp_len` live in PAGE_DIR, together with the page's offset and its own
crc32c. A page a query
does not want is therefore never read at all, rather than fetched and walked
past.

A column with values in only some rows of a block carries a presence
bitmap page (a bitmap-encoded page, `enc = 8`) immediately before the value
page, so decode restores exact row alignment. Both pages sit in the same column
chunk, in that order, so one block contributes one or two pages to one chunk.
A column absent from every row of a block is all-null and occupies zero bytes,
and contributes no page to the chunk.

### Row-group string dictionaries

A string column chunk (`severity_text`, `body`, `attrs_raw`, or a FIELD_DIR
column of type `Str` or `Bytes`) may store its values on one row-group
dictionary instead of per-block value pages (ADR-2135 decision 6). Its first
page is then a **dictionary page** (tag 12) holding the group's distinct values
for the column, and each block that carries the column stores a **dictionary
id page** (tag 13) in place of its value page, still after the block's
presence bitmap page when it has one:

```
chunk column c, dictionary form:
  dict(tag 12)  [bitmap(b0)] ids(b0)  [bitmap(b1)] ids(b1) ...
```

The dictionary page belongs to the chunk, not to a block. It sits at the
chunk's `offset`, and every id page of the chunk resolves through it, so a
reader of any block of the chunk needs it.

The writer considers a string column of a row group when its distinct values
number at least one and at most half its present values (`2 * distinct <=
present`), and takes the dictionary form only when it is strictly smaller.
Each side counts its pages' stored bytes, measured after the page compression
envelope, plus each page's PAGE_DIR entry at the length the uncompressed
PAGE_DIR encoding gives it; presence bitmap pages are the same either way and
are not counted. A tie keeps the per-block pages. A chunk with one block's
value page in it therefore keeps that page whenever neither form is
compressed: its dictionary form holds the bytes of the block's tag 7 page less
the width byte, split over two pages that each carry an entry of at least 9
bytes, and under the `Exhaustive` page choice the per-block page was
already the smallest of its candidates, tag 7 among them. Because the
entries are counted before PAGE_DIR's own section compression, a decision
can still move the finished object by a few bytes either way. The
dictionary's entries are
sorted bytewise and an id is the entry's rank, so the row-major and columnar
write paths produce the same dictionary and the same bytes. A column whose
group dictionary would pass 65,536 entries, or whose distinct bytes plus 4
bytes for each present value's id would take the group's total across string
columns past the writer's `block_max_bytes` (8 MiB by default), is dropped
from the decision and keeps its per-block pages. Under the `Estimated` page
choice, so is a column for which any block of the group chose a plain value
page. The writer holds those ids
until the group flushes, so they take at most the budget plus one block's ids,
the most one block's fold can pass it by. A decoded block's dictionary for a
column is the subset of the group's entries that block uses, in the same
order: the dictionary a tag 7 page over the same values would hold. Where the per-block page chose another encoding
(plain, for example) a reader sees no per-block dictionary for it, but decodes
the same values under either form.

`observed_ts` in a block where it equals `ts` row for row is stored as a
column reference to `ts` (tag 11), a one-byte page, instead of a copy of the
values. In any other block it is an ordinary i64 page. A reader decodes `ts`
first, which every projection includes, and copies its values; a projection
naming `observed_ts` therefore needs the `ts` page too, which it already
fetches.

The block's crc32c is stored in its SKIP_IDX level-0 entry, not inline, and
covers the concatenation of the block's pages in ascending `column_id` order --
which is what a whole-block read assembles once it has located them through
PAGE_DIR, and is the order PAGE_DIR lists them in. A row-group dictionary page
is not one of the block's pages and the block crc does not cover it; every
reader, whole-block or subset, verifies each dictionary page it uses against
its own crc32c before decoding any id page of that chunk, so a corrupt
dictionary fails every block of its chunk. A scan, and a ranged decode of a
stream span or a row group loc, verifies and decodes each dictionary page once
and shares the result among the chunk's blocks it reads; only a successful
decode is kept. Scan statistics still charge the page to every block that
reads through it. A whole-block reader verifies the
block crc; a reader taking a subset of the columns cannot (it does not have
the other pages) and verifies each page's own crc32c instead. Both are
mandatory on their own access path, which is what keeps every interpreted byte
checksum-covered (ADR-0010 §4, "Checksum coverage map" below). This is what
lets a fetcher bring one coalesced byte range per `(row group, projected
column)` and hand it to a projected decode: the range's holes -- pages of
pruned blocks, and of columns the projection dropped -- may still be fetched
when coalescing folds them into a requested range, but they are never
interpreted, so nothing depends on a checksum over them.

A reader may decode a *subset* of a block's columns (`decode_v4_block_with`,
which reads the wanted columns' pages through `read_block_pages_with_dicts`;
ADR-0087); the SQL logs scan uses this to decode only the columns a query
references. Under version 4 the subset is also a *fetch* subset: PAGE_DIR gives
each column chunk's byte extent, so a projection of `k` columns over a row
group is `k` contiguous ranges instead of one range per block. A fetch of some
of a group's blocks takes each kept column chunk's dictionary page once,
whatever number of its blocks it keeps, and nothing of a chunk it keeps no
page of. A skipped column
is indistinguishable from an absent one in the decoded result, so a reader that
projects is responsible for having asked for every column it goes on to read.

`block_offset` and `block_len` in a version-4 SKIP_IDX level-0 entry describe
the block's *page span*: from its first page's offset to the end of its last.
Because the pages are column-major, that span overlaps its neighbours' and
covers most of the row group. It is a superset range containing every one of
the block's pages, not the block's exact extent, and nothing locates a
version-4 page through it.

```
   one row block, columnar (unchanged by version 4; only page placement moved):

   rows ->   r0 r1 r2 r3 r4 ... r8191
   ts        [ GCD / delta / double-delta page ]
   observed  [ reference to ts, when equal     ]
   stream    [ RLE page: (ref,run)(ref,run) ...]
   sev_num   [ bit-packed FOR page             ]
   body      [ string plain: lengths | blob    ]
   attr.k    [ presence bitmap | FOR page      ]
```

## PAGE_DIR (uncompressed form)

Mandatory. Compressed as a whole section and
covered by its `Section.crc32c`, like SKIP_IDX: it is read whole on every open,
because without it no page can be located at all. A corrupt or undecodable
PAGE_DIR is a loud `Corrupted` error and never a degrade.

```
group_count: varint
group_count groups:
  first_block: varint      index of the group's first block, whole-object
  block_count: varint
  chunk_count: varint
  chunk_count chunks:
    column_id:   varint
    offset:      varint    absolute offset of the chunk's first page, into BLOCKS
    page_count:  varint
    page_count pages:
      block:       varint  block index within the group, ascending
      enc:         u8      encoding tag (see registry)
      comp:        u8      0=none, 2=zstd
      len:         varint  stored page bytes
      uncomp_len:  varint  page bytes before compression
      crc32c:      u32     over the page's stored bytes
```

Page offsets are derived, not stored: a chunk's pages are contiguous from the
chunk's `offset` in listed order, so the *n*th page begins at `offset` plus the
`len`s of the pages before it. That makes the section about 14 bytes per page:
a few KB for a two-block flush object, about 1.5 MB for a 10M-row L1 segment
with 105 columns, read once per object per query.

Two entries may name the same `block` within one chunk: a partially present
column contributes its presence bitmap page and then its value page, so
`page_count` is the number of *pages* the group's blocks carry for the column,
between one and two per block that carries it -- not the number of blocks that
carry it.

A row-group dictionary page (tag 12) is the one entry that relaxes three of
these rules, and only as its chunk's first page: its `block` is the group's
`block_count` (one past the last block, since it names none), it precedes the
chunk's block 0 pages, and it may take `page_count` to `2 * block_count + 1`.
A chunk carrying one has at least one id page (tag 13) after it, and an id page
appears only in a chunk whose first page is a dictionary page. Every other page
of the chunk keeps every rule. A reader listing a block's pages never returns
the dictionary page among them; it locates it as the chunk's first page.

Groups partition the object's blocks into consecutive runs starting at block 0:
the first group's `first_block` is 0 and each subsequent group's continues
where the previous ended. The whole directory's `block_count` total equals the
SKIP_IDX level-0 entry count.

## Encodings (tag registry)

| tag | encoding | applies to |
|---|---|---|
| 1 | plain | any (fallback) |
| 2 | constant | one value repeated `count` times |
| 3 | RLE | runs of (value, run length) |
| 4 | delta-zigzag | i64, timestamps |
| 5 | double-delta | near-monotonic i64 runs |
| 6 | FOR bit-pack | i64 frame-of-reference |
| 7 | dictionary | strings, f64 bits, fixed-width |
| 8 | bitmap | bool columns, presence bitmaps |
| 9 | fixed-width | trace_id (16B), span_id (8B) |
| 10 | GCD i64 (ADR-2135 decision 3) | i64 pages whose offsets from the page minimum share a divisor |
| 11 | column reference (ADR-2135 decision 3) | `observed_ts` equal to `ts` |
| 12 | row-group dictionary page (ADR-2135 decision 6) | a string column chunk's first page |
| 13 | row-group dictionary ids (ADR-2135 decision 6) | a string page of a chunk whose first page is tag 12 |

Tags 10 to 13 are registered in the shared `ravel-codec` registry, whose
encoders never emit them and whose decoders refuse them, so RSEG and RSPAN
keep refusing all four. They are RLOG-only codecs, encoded and decoded in
`ravel-logseg`. A tag 12 or 13 page on a column that is not a string column,
or placed other than as "PAGE_DIR" above describes, is `Corrupted`.

**Encoding choice (ADR-2135 decision 4, ADR-3492 decision 1).** The writer
picks among the candidate encodings of a page in one of two ways, set by
`RlogConfig::page_choice`:

- `Exhaustive`, the default. The writer encodes every candidate once,
  passes each through the page compression envelope once (the 512-byte
  floor, zstd at the writer's `zstd_level` only when strictly smaller), and
  keeps the candidate with the fewest stored bytes. On a tie the earlier
  candidate in priority order wins.
- `Estimated`. The writer encodes and seals one candidate per page. For an
  i64 page, one pass over the values computes the minimum and maximum, the
  run count, the deltas and deltas of deltas, and the GCD of the offsets,
  which give every candidate's encoded length exactly (when the GCD exceeds
  1, a second pass over the quotients sizes tag 10 and its inner encoding);
  the candidate with the smallest encoded length wins, the earlier one in
  priority order on a tie. For a string page, the candidate the
  `distinct / total <= 0.5` heuristic ranks first wins; the distinct values
  and ids come from a hash map, and the dictionary is then sorted, so a
  dictionary page holds the same bytes it holds under `Exhaustive`. The
  row-group dictionary decision skips a column any of whose blocks chose a
  plain page (see "Row-group string dictionaries").

Under either choice the object is a function of the records written and the
writer configuration (no hash-map iteration order reaches the bytes), and
the row-major and columnar write paths produce the same bytes. Which writers
use which: the server's logs ingest flush writes `Estimated` (the ingest
setting `rlog_page_choice`, whose default is `Estimated`); `ravel-cli load`
writes through the same flush, `Exhaustive` unless `--page-choice estimated`;
compaction and the erasure rewrite write `Estimated`. Readers are
unaffected: an object decodes the same way whichever choice wrote it.

**Parallel page encode (ADR-3492 decision 7).** `RlogWriter::finish_on`
hands each block's page encodes to a caller's `PageEncodeExecutor` as one
`PageEncodeJob` per staged column, each `Send + 'static` and owning its
input, and assembles the results in staging order whatever order they come
back in; `finish` seals the same pages inline as it stages them. The object is byte-identical to
`finish`'s under either page choice. The row-group dictionary decision still
runs once per column across the group's blocks, after every job of every
block has returned. A block that stages fewer than `PAGE_JOB_FLOOR` (8)
pages is handed over as a single job. This is a writer property only; it
changes nothing a reader sees.

The candidates, in priority order:

- i64 pages (`ts`, `observed_ts`, `stream_ref`, `severity_num`, `flags`,
  i64 attributes): constant (only when every value is equal), RLE, plain,
  delta-zigzag and double-delta (each only when no intermediate overflows),
  FOR bit-pack, then GCD i64 (only when it applies). At most six at once:
  a page whose values are all equal has all-zero offsets, so constant and
  GCD i64 never both apply.
- string pages (`severity_text`, `body`, `attrs_raw`, string and bytes
  attributes): dictionary and plain. The one the `distinct / total <= 0.5`
  heuristic would pick comes first. Two.
- `observed_ts`, when it equals `ts` row for row: the column reference
  alone, which is one byte.

Bool, f64, `trace_id` and `span_id` pages and presence bitmaps keep their
single encoding, chosen as before. A reader never needs to know which
candidates the writer considered: the tag makes each page
self-describing. An unknown
`enc` byte is a typed `Corrupted` error, never a panic or a guess. All
codecs are self-terminating against the caller-supplied element `count`
and MUST consume exactly the bytes handed to them; trailing or missing
bytes are `Corrupted`. Every decode allocation is bounded by `count`
(itself bounded by the block record cap) and by the remaining input.

f64 values travel as their `u64` bit pattern (`f64::to_bits`) everywhere;
NaN payloads and -0.0 are significant and survive round-trips exactly.
Comparisons are on the bit pattern, never `==`.

### Integer codec layouts (i64)

- **plain (1):** `count` values, each an ivarint.
- **constant (2):** one ivarint, the shared value. Applies only when all
  `count` values are equal (`count >= 1`).
- **RLE (3):** `run_count` varint, then `run_count` pairs
  `(value ivarint, run_len varint)`. The run lengths sum to `count`;
  each `run_len >= 1`.
- **delta-zigzag (4):** first value ivarint, then `count - 1` deltas,
  each `delta[i] = v[i] - v[i-1]` as an ivarint. Decode accumulates with
  overflow-checked addition; overflow is `Corrupted`. Emitted only when
  every delta is representable in i64 (checked at encode).
- **double-delta (5):** first value ivarint (`count >= 1`), then first
  delta ivarint (`count >= 2`), then `count - 2` deltas-of-deltas, each
  `dod[i] = (v[i]-v[i-1]) - (v[i-1]-v[i-2])` as an ivarint. Decode is
  overflow-checked; overflow is `Corrupted`. Emitted only when every
  intermediate is representable in i64.
- **FOR bit-pack (6):** `min` ivarint, `bit_width` u8 (`0..=64`), then
  `count` frame-of-reference values `(v - min)` bit-packed LSB-first as
  unsigned. `bit_width = 0` means every value equals `min` and no packed
  bytes follow. The offset `v - min` and the reconstruction
  `min + offset` use wrapping two's-complement arithmetic and are exact
  for the encoded range (`min` is the true minimum). Packed byte length
  is `ceil(count * bit_width / 8)`; a `bit_width > 64` or a packed length
  that disagrees with the payload is `Corrupted`.
- **GCD i64 (10):** `gcd` varint, `base` ivarint, the inner encoding tag
  u8, then the inner encoding of the `count` quotients. The writer takes
  `base` as the page minimum and each offset as `v.wrapping_sub(base)` in
  u64, as FOR does, and offers the candidate only when the offsets share a
  divisor of at least 2 and every quotient `offset / gcd` fits in i64. The
  quotients are encoded with whatever the shared integer picker
  (`encode_i64`) chooses for them by encoded length, which is one of tags 1
  to 6. Decode reads the quotients with that inner codec, computes each
  `quotient * gcd` with a checked u64 multiply, and adds it to `base` with
  a wrapping add, which inverts the encoder exactly (a page spanning
  `i64::MIN` and a large positive value round-trips). `Corrupted`: a `gcd`
  below 2, an inner tag outside 1 to 6, a negative quotient, a multiply
  that overflows u64, and trailing or missing bytes, including any the
  inner codec rejects. Unlike RSEG's `TS_GCD_I64`, which divides the values
  themselves, a page whose values share no divisor but whose offsets from
  the minimum do still qualifies.
- **column reference (11):** one varint, the column id of a column in the
  same block whose values this column equals row for row, with identical
  presence. The value is a copy of the referenced column's decoded values.
  At version 5 the only permitted pair is `observed_ts` (column 1)
  referring to `ts` (column 0); tag 11 on any other column, a target other
  than `ts`, a presence that differs from the target's, or trailing bytes
  are `Corrupted`. `ts` has the lowest column id, PAGE_DIR lists a block's
  pages in ascending column id, and every projection decodes `ts`, so the
  reader has decoded the target by the time it reaches `observed_ts`; a
  reference whose target was not decoded is `Corrupted`.

### Bitmap codec layout

- **bitmap (8):** `count` bits packed LSB-first (bit `i` of the value
  sequence is bit `i % 8` of byte `i / 8`), zero-padded to a whole
  number of bytes. Payload length is exactly `ceil(count / 8)`.

### String codec layouts

Under the `Exhaustive` page choice the RLOG writer builds both layouts for
every string page and keeps the one with fewer stored bytes (see "Encoding
choice" above). A tie goes to the layout the `distinct / total <= 0.5`
heuristic picks: dictionary when it holds, else plain. Under `Estimated` it
builds only the layout that heuristic picks.

- **plain (1):** `count` lengths, each a varint, then the values
  concatenated as one blob. Decode reads the `count` lengths, then slices
  the blob; the lengths MUST sum to exactly the remaining blob length.
- **dictionary (7):** `dict_count` varint, then `dict_count` entries
  each `(len varint, bytes)` sorted ascending by byte value, then the
  `count` ids as a FOR bit-pack body (`bit_width` u8, then packed ids
  LSB-first) selecting into the dictionary. An id `>= dict_count` is
  `Corrupted`; a blob shorter than the offsets claim is `Corrupted`.
- **row-group dictionary page (12):** `dict_count` varint, then
  `dict_count` entries each `(len varint, bytes)`, strictly ascending by
  byte value: the dictionary section of a tag 7 page with no ids after it.
  A `dict_count` of zero, above 65,536, or above the page's byte length
  plus one, entries not strictly ascending, a truncated entry, and
  trailing bytes are `Corrupted`.
- **row-group dictionary ids (13):** the block's `count` ids, one per
  present value, packed LSB-first at `w = bit_width(dict_count - 1)` bits,
  the width a tag 7 page over the same dictionary would use. The page
  stores no width byte: the reader derives `w` from the chunk's tag 12
  page, so a one-entry dictionary's id pages are empty. The payload length
  MUST be exactly `ceil(count * w / 8)`, and an id `>= dict_count` is
  `Corrupted`.

### f64-bits codec layouts

Callers pass values as `u64` (`f64::to_bits`). `encode_f64` tries
dictionary, else plain; constant when all equal.

- **plain (1):** `count` values, each 8 bytes LE.
- **constant (2):** one value, 8 bytes LE (`count >= 1`, all equal).
- **dictionary (7):** `dict_count` varint, then `dict_count` values each
  8 bytes LE sorted ascending by `u64` value, then the `count` ids as a
  FOR bit-pack body, as for strings.

### Fixed-width codec layouts

`encode_fixed` takes a `width`; every value is exactly `width` bytes.

- **fixed-width (9):** the `count` values concatenated raw; payload
  length is exactly `count * width`.
- **dictionary (7):** `dict_count` varint, then `dict_count` entries of
  `width` bytes each (no per-entry length) sorted ascending, then the
  `count` ids as a FOR bit-pack body.

### Page compression envelope

Each page's stored bytes are its encoded codec bytes, optionally zstd
compressed. The writer compresses a page only when its encoded length is
at least the 512-byte floor and zstd is strictly smaller; below the floor
zstd overhead exceeds the win and the page stays raw. The descriptor
records `comp` (0=none, 2=zstd), `len` (stored bytes), and `uncomp_len`
(encoded bytes before compression). The floor and the zstd envelope apply to
every page the writer stores, under both page choices. Only the comparison
between candidates by stored length is `Exhaustive`-only: under it the writer
applies this envelope to every candidate encoding of an i64 or string page and
compares candidates by the resulting `len` (see "Encoding choice"), so a
candidate under the floor competes with its raw length. Under `Estimated` the
one candidate the estimate picks is the one sealed.

Readers reject an unknown `comp` tag, an `uncomp_len` above the config cap
(default 64 MiB per page) before allocating, and a decompressed length
that does not equal `uncomp_len`. Decompression allocates exactly
`uncomp_len` bytes and fails closed if the payload expands past it (zstd
bomb guard).

## SKIP_IDX (uncompressed form)

Skip-list shape: the coarse level is probed first, and the reader
descends only into survivors, so pruning cost scales with surviving data.

```
 level 2 (footer):    whole-object min/max ts, stream/record/block counts
                                    |
 level 1 (per 64      [ g0 ][ g1 ][ g2 ] ...   merged min/max ts,
 blocks):             min/max stream_ref, per-column min/max
                                    |
 level 0 (per block): [b0][b1] ... [bN]   min/max ts, min/max stream_ref,
                      record_count, block byte range and crc, per numeric
                      column min/max and null_count
```

```
count0: u32
count0 level-0 entries:
  block_offset:   varint   (into BLOCKS; the block's page span, see "BLOCKS")
  block_len:      varint
  block_crc32c:   u32      crc32c over the block's pages concatenated in
                           ascending column_id order
  record_count:   varint
  min_ts, max_ts: ivarint
  min_stream_ref, max_stream_ref: varint
  stat_count:     varint
  stat_count numeric stats:
    column_id: varint
    ty:        u8   (2=i64 3=f64 4=bool 5=bytes)
    min_bits:  8 bytes LE
    max_bits:  8 bytes LE
    null_count:varint
    has_nan:   u8   (0 or 1)
count1: u32
count1 level-1 entries: same fields as a level-0 entry with the byte
  range and crc omitted, merged over the entry's <= 64 children:
  mins/maxes by the per-type order, has_nan OR-ed, null_count as
  defined in "null_count at both levels" below
```

A level-1 stat merges the min/max bounds of only the children that carry a stat
for that column, so its bounds are the group's bounds only because every child
that resolves a value for the column carries one (see "What a numeric stat
bounds" below). A child block that resolved values but carried no stat would
read as "no information" for the bounds and be dropped from the merge silently,
leaving a level-1 entry that looks complete and bounds a subset of its group.
`null_count`, unlike the bounds, does account for the children that carry no
stat: see "null_count at both levels" below.

Fanout is 64: one level-1 entry per 64 level-0 blocks. A numeric stat
stores i64 as its two's-complement `u64` bit pattern (`v as u64`), and
f64 as its `to_bits` pattern; min/max for f64 use `total_cmp` order over
non-NaN values, and NaN values are counted in `has_nan` and excluded from
min/max. Readers reject a block count over the configured cap and any
truncation.

### What a numeric stat bounds (trailer version 3, ADR-0095, normative)

A numeric stat for a `(name, type)` dynamic column bounds, over the rows of
its block, each row's **resolved merged-view value** for that column's
attribute name, and only when that value's type is the column's type. A row
whose resolved value for the name is of another type, or which does not resolve
the name at all, contributes to `null_count` and to neither bound.

The resolved value is the one a reader reports for the name, which is
`ravel_sql::rlog_attrs::find_attr` over `merged_attrs`: the record's stream
layer (its resource attributes, then its scope attributes) seeds the view and
the record layer overrides it, the record winning a collision. A name the
record itself does not carry keeps its resource- or scope-level value -- the
ordinary OTLP shape, where an attribute like `service.version` lives only on
the resource -- and a stat over that name has to bound that value like any
other.

Within the record layer, when a record carries the name more than once, the
winning occurrence is fixed by the order `rebuild_record` lays a record's
attributes out and `merged_attrs` folds them last-wins (see "FIELD_DIR" and
POSTINGS "Version"): the record's columnar occurrences ascending by FIELD_DIR
type byte, then its `attrs_raw` overflow occurrences ascending by canonical
encoded value bytes, last entry wins.

The writer resolves this once per record and both POSTINGS and SKIP_IDX are
projections of that one resolved view, so the two sections cannot disagree
about which value a reader sees for a key.

Three consequences a reader must expect, all by design:

- A block's value page for the column may hold values outside the stat's
  `[min, max]`: a losing occurrence is still stored (nothing is dropped), it
  just does not widen the bounds. Anything reading the page directly must
  resolve the value itself, exactly as `rebuild_record` plus `merged_attrs` do.
- Conversely, the stat's `[min, max]` may cover values that appear in no value
  page of the block at all: a row that resolves the name off its stream layer
  contributes its resource- or scope-level value, which is stored once in
  STREAM_DIR and not per row.
- A stat's `null_count` may exceed the FIELD_DIR `null_count` for the same
  column, which counts raw column presence over the whole object rather than
  merged-view resolution per row.

A block carries a stat for every column some row of it resolves a value for,
which is a superset of the columns it has value pages for: a block where the
name is resolved only off the stream layer, with no per-record occurrence in the
block at all, still carries the stat, and that stat still bounds the resolved
values. The block's pages are unaffected -- a column no row of the block wrote a
value to gets no page, so a stat-only column costs zero BLOCKS bytes.

For the same reason, a numeric name (i64, f64, bool) that no record in the
object carries per-record still takes a dynamic column, on the strength of its
stream-level occurrences alone, so its stat has a column to be keyed by. That
mirrors what an indexed name already gets (see "FIELD_DIR"); the column holds no
value page anywhere in the object, it exists to key the stat and the postings.

A name still ends up with no column, and so no stat, when it overflows the
writer's dynamic-column budget. An absent stat is "no information": it prunes
nothing, exactly like an absent posting list.

This is what makes range pruning on these stats sound: where a stat exists, a
reader materializing a declared typed column produces exactly the value the
stat folded in (or NULL when that value is of another type), so a block whose
stat range cannot overlap a queried range holds no matching row. Under version
2 the stats bounded the raw columnar occurrences instead, which could exclude
the block holding the record a range query wanted; that is the defect version 3
fixes, and it is why a v2 object cannot be read as a v3 one.

An f64 range test carries one further condition: a reader must decline to
prune any block whose stat has `has_nan` set, unconditionally, rather than
testing the query arm against that stat's `[min, max]` as usual. `min`/`max`
bound only the non-NaN resolved values (see above), but under the `total_cmp`
order this format's f64 stats and range predicates share, a `+NaN` value
sorts above every finite value and a `-NaN` value sorts below every finite
value, so a NaN row in the block can satisfy a half-open arm the finite
bounds alone would rule out. `has_nan` does not record which sign was
present, so a reader cannot narrow the decline to just the arm shape that
sign would satisfy; it must decline pruning on the whole stat instead.

### null_count at both levels (trailer version 3, normative)

A stat's `null_count` counts rows that resolve nothing the stat's `[min, max]`
bounds. It never contributes to pruning (`candidate_blocks` reads only min/max,
and null rows never satisfy a range); it is a per-column cardinality hint for a
future reader, and this section is its only contract.

- **Level-0** (per block). `null_count` is the number of rows of the block whose
  resolved merged-view value for the column's name is absent or of a type other
  than the column's type, i.e. the block's `record_count` minus the count of
  rows that resolve a value of the column's type (the rows the bounds fold in).
  A block carries a stat for every column it plans, and it plans a numeric
  column when some row carries a record-level occurrence of that column, or
  some row's merged-view winner is of its type. The first condition does not
  require the second, so a present level-0 stat may have
  `null_count == record_count`: rows carried an occurrence of the column, but
  every merged-view winner for the name was of another type. That is the
  cross-type duplicate case (ADR-0095), and such a stat carries
  `min_bits == max_bits == 0`, bounds that bound nothing. A stat is absent only
  when neither condition holds, and then no row of the block resolves the
  column either (see "What a numeric stat bounds").

- **Level-1** (per <= 64 children). `null_count` is the number of rows *beneath
  the entry* -- summed across all children -- that resolve nothing of the
  column's type. This counts, for each child, the rows that child's own stat
  reports null, PLUS every row of any child that carries no stat for the column
  at all: by the level-0 rule a child with no stat for a column resolves nothing
  of that type in any of its rows, so all `record_count` of them are null. The
  writer computes it as `sum(child.stat.null_count for children with the stat) +
  sum(child.record_count for children without it)`. A level-1 stat exists iff
  some child carries one, and a child's stat may itself be all-null, so a
  level-1 stat may also have `null_count == record_count`. An all-null child
  stat folds its degenerate `0`/`0` bounds into the merged min/max as well,
  widening them; pruning stays sound, because a wider range only keeps more
  blocks, but it is less precise.

The rule a reader must honor at both levels: **neither the presence of a stat
nor its bounds is evidence that any row resolves the column.** A column no row
resolves has two encodings, and they carry different information even though
they state the same fact. The stat is absent when no row carries an occurrence
of the column and no row's winner is of its type. It is present with
`null_count == record_count` when rows carry an occurrence but every winner is
of another type. They differ in whether bounds accompany the fact: an absent
stat carries none and prunes nothing, exactly like an absent posting list,
while a present stat always carries bounds, which in this case are the
degenerate `0`/`0` pair. A reader must not read a present stat as "at least one
row resolves this column", must not read an absent stat as
`null_count == record_count`, and must not use `null_count` to prune.

`null_count` is a `u32` written as a varint, and the level-1 sum above can in
principle exceed `u32::MAX` (up to 64 children, each with a `u32` `record_count`).
The merge saturates: a level-1 `null_count` of `u32::MAX` means "at least
`u32::MAX` null rows beneath this entry", an exact value lost to saturation. A
reader that consumes the field must treat `u32::MAX` as a saturated lower bound,
not an exact count. Saturation is the only approximation in the field and is
confined to this case; every non-saturated value is exact. (The current writer's
block sizing keeps real `record_count` values far below `u32::MAX / 64`, so
saturation is unreachable in practice; it is documented because the format
contract, not the current writer, bounds `record_count`.)

`candidate_blocks(ts_min, ts_max, stream_refs, numeric)` returns the level-0
block indices whose entries survive the coarse predicate. Alongside the ts and
stream-ref bounds, `numeric` carries prune-only inclusive range arms, one per
NumStat-eligible column: a block is dropped when its stat's min/max for that
column proves no overlap with the queried range, and a whole level-1 group is
dropped the same way before its blocks are examined. A column with no stat in
the entry under test prunes nothing there (absence is "no information"), so a
level-1 group carrying no stat for the column is descended into and a level-0
block with none survives. These arms drive block pruning only, through
`RlogReader::scan_blocks`'s prune channel (ADR-0095 decision 6); the exact,
exactly-typed range is re-evaluated above the scan by the caller. The pruning is
sound (ADR-0013): a block is dropped only when its bounds prove no record in it
can match. Precision is not guaranteed; survivors are scanned and re-evaluated
exactly.

The same bounds also shorten that re-evaluation (ADR-2773 decision D2). A
`TsRange` arm whose range contains the block's `[min_ts, max_ts]`, or a
`StreamIn` arm whose set holds every ref in `[min_stream_ref,
max_stream_ref]`, is true for every record of the block, so the scan leaves it
out of that block's evaluation; a block with no arm left keeps every record and
evaluates none. An arm is left out only when the block's decoded `ts` or
`stream_ref` column has a value on every row, so an absent cell on a row an
arm reaches is still reported as `Corrupted`. The arms that remain are
evaluated a block at a time
over the decoded column buffers, and only an attribute arm with no FIELD_DIR
column of its value's type is evaluated per record, against `attrs_raw`, on the
records the other arms kept. `ScanStats` counts both outcomes:
`blocks_predicate_dropped` and `rows_predicate_evaluated`.

## BLOOM

One blocked bloom filter per row block. The BLOOM section (version 5) is a
container that starts with the list of column ids its filters cover:

```
covered_count: u32
covered_count column ids: varint each, strictly ascending
covered_crc32c: u32   crc32c over the list bytes above (covered_count and
                      the id varints)
count: u32
count entries, entry i for block i:
  entry_len: varint
  crc32c:    u32    crc32c over the entry's stored bytes (below)
  entry:     entry_len bytes:
    m_bits:  varint   (multiple of 512, >= 512)
    k:       u8       (hash count, > 0)
    seed:    u64 LE
    bits:    m_bits / 8 bytes
```

A reader builds a bloom arm only for a covered column. A filter probe for an
uncovered column proves nothing, so that column is scanned instead of pruned
and no matching row is dropped (ADR-2135 decision 5). A covered id is either a
fixed column id (below 10) or a column FIELD_DIR names. The writer's covered set
is its BLOOM scope, which its caller sets with `RlogWriter::with_bloom_scope`:

- `All`, the default: `severity_text`, `body`, and every string attribute
  column in FIELD_DIR, which is every column version 4 inserted.
- `Undeclared`, given the tenant's declared-column names: `severity_text`,
  `body`, and every string attribute column in FIELD_DIR whose name is not
  declared. Matching is by name alone, whatever type the name was declared
  with: a declared name that is an i64 column in the object, say, also leaves
  a string column of that name uncovered. That costs pruning only, since an
  uncovered column is scanned and no matching row is dropped. A declared name
  with no string column of that name changes nothing, and an empty declared
  list covers exactly what `All` covers.
- `Text`: `severity_text` and `body` only.

The covered list is exactly that set, ascending, and no filter holds a key of
a column outside it.

A writer built with `RlogWriter::without_token_blooms` writes an empty covered
list instead, whatever its scope, and no filter holds any key: every block
carries the minimum filter with no bit set. No `BloomScope` produces that
list, and only the scratch runs of a two-level merge use it (ADR-3853 D2);
published objects always cover their scope. An empty covered list is valid:
a reader finds no covered column and scans. If such an object were ever read
back as a compaction input, its scope would recover as described under
"Compaction (L0 → L1)": as `Text` when it carries a string attribute column,
since it covers none of them, and as `All` when it carries none.

Inserted keys are hashed as
`h = blake3(seed_le(8) || column_id_le(4) || token)`, reading three 64-bit
values from disjoint bytes of the digest:
`block = u64::from_le_bytes(h[0..8])`,
`g1 = u64::from_le_bytes(h[8..16])`, and
`g2 = u64::from_le_bytes(h[16..24]) | 1`. The filter is blocked on 512-bit
blocks: `block % (m_bits / 512)` selects the block, and for `i in 0..k`
the bit at `(block % (m_bits/512)) * 512 + ((g1 + i*g2) % 512)` is set
(all additions and the multiply wrap). Block selection and the
within-block offsets read disjoint digest bytes so the first probe is not
congruent to the block index (which would collapse most set bits onto two
offsets and wreck the false-positive rate). `k = 7`, chosen for a ~1%
false-positive rate; `m_bits = max(512, ceil(n * 9.585))` rounded up to a
multiple of 512, where `n` is the block's distinct `(column_id, token)`
count (9.585 bits per element for p = 0.01). Version 4 rounded up to a power
of two, which gave up to twice the bits and a lower false-positive rate than
the design point; version 5 filters run at the designed rate. The probe
already reduces the block index modulo `m_bits / 512`, so it needs no power
of two.

Inserted per block, all field-scoped by `column_id`:

- every word token (see Tokenizer) of every covered column's value;
- the exact value, for covered values of at most 64 bytes, to accelerate
  equality where the page was not dictionary-encoded.

Field-scoping (the `column_id` in the hash) means a `body` match never
collides with an `attr.k` match, so `has_word(body, 'timeout')` and
`has_word(attr_k, 'timeout')` prune independently.

The FPR is a pruning-efficiency knob, never a correctness knob. A false
positive costs one block scan; a false negative is impossible by
construction, which is what makes bloom-based skipping sound (ADR-0013).
Readers reject a truncated entry, an `m_bits` that is not a multiple of 512
or is below 512, a `k` of 0, a `bits` length that is not `m_bits / 8`,
and an entry index outside `[0, count)`. In the covered list they reject a
`covered_count` above the object's column count (the fixed ids plus FIELD_DIR's
entries) and a `covered_crc32c` that does not match the list bytes, and only
then, on a list whose crc matched, an id that is not strictly above the one
before it and an id of 10 or more that FIELD_DIR does not name. The crc is what
catches a flipped id that still leaves an ascending list of real columns: the
structural checks accept that list, and probing the substituted column in
filters that hold no key for it would drop matching rows. Like any other BLOOM
corruption, a rejected covered list is `Corrupted` and degrades the scan to no
bloom pruning (see "Pruning soundness").

## POSTINGS

Optional (ADR-0049). Exact block-level pruning for equality
predicates on dynamic attribute fields the writer was told to index
(`RlogWriter::with_indexed_fields`), a stronger complement to BLOOM: a
bloom probe can only prove absence with a false-positive rate, but a
POSTINGS probe returns the exact set of blocks containing a value, so it
can prune all the way to zero blocks. Absence of the section, or of a
given field within it, is always legal: unindexed fields, fields never
seen by the writer, and fields dropped for exceeding their distinct-value
cap all fall back to bloom pruning plus an exact scan, with identical
query results to an object that never had POSTINGS at all.

Per indexed field, a sorted term dictionary maps each distinct value to
the sorted set of block indices holding a row with that value. The
dictionary is split into fixed-stride term blocks (`postings_stride` in
`RlogConfig`, default 128 terms), each independently zstd-compressed and
crc32c-verified, addressed through a sparse index holding every block's
first term -- the same two-piece sparse-index-plus-data-blocks shape as
RSEG's `SERIES_IDX`, collapsed into one section here since POSTINGS has
no separate whole-object summary to keep apart from its per-field detail.

```
version: u8            (this section's own grammar version, currently 2;
                         independent of the trailer version -- see "Version")
field_count: u32 LE
repeat field_count, ascending column_id:
  column_id: uvarint
  capped: u8                     (0 = postings present, 1 = dropped: over cap)
  if capped == 0:
    stride: uvarint              (terms per term block)
    term_count: uvarint          (total distinct terms for this field)
    block_count: uvarint
    repeat block_count, ascending first_term:
      first_term_len: uvarint
      first_term_bytes: [first_term_len]u8
      block_offset: u64 LE       (absolute offset from section start)
      block_stored_len: u64 LE   (compressed byte length)
      block_uncompressed_len: u64 LE
      block_crc32c: u32 LE       (over the stored/compressed bytes)
term_blocks: [remaining bytes]   (concatenated zstd frames, field then block
                                  order, exactly at the offsets above)
```

`column_id`, `capped`, `stride`, `term_count`, `block_count`, and
`first_term` fields are read eagerly when the section is opened, so a
probe only needs to decompress and crc-verify the one term block a
binary search over `first_term` lands on. Offset/length fields are
fixed-width `u64`/`u32` rather than varint so the header's total byte
length -- and therefore every block's absolute offset -- is computable in
one pass, with no fixed-point dependency on the offsets' own encoded size
(the same reasoning as RSEG's `SERIES_IDX`). A term's sort/equality key
(`ravel_logseg::postings::term_key`) is `Str`/`Bytes` verbatim, `I64` as
big-endian bytes, `F64` as its big-endian bit pattern (bit-exact, matching
the reader's `-0.0`/NaN-payload equality convention), and `Bool` as one
byte -- POSTINGS only ever serves equality/`IN` probes, never a range
scan, so the encoding only needs a consistent total order, not numeric
meaning.

One term block's payload, before compression:

```
term_count_in_block: uvarint     (<= stride)
repeat term_count_in_block, ascending term:
  term_len: uvarint
  term_bytes: [term_len]u8
  posting_count: uvarint
  repeat posting_count: delta-uvarint block index (first absolute, then
                                                    strictly increasing deltas)
```

Parse-time validation additionally requires each field's declared blocks
to tile the bytes following the header exactly: walking fields and blocks
in declaration order, the first block's `block_offset` must equal the
header's own length and every next block's `block_offset` must equal the
previous block's `block_offset + block_stored_len`, with the last block
ending exactly at the section's end. This catches a corrupted offset or
a gap/overlap between blocks, not just an offset past the section.

### Per-field distinct-value cap

A writer bounds per-field cardinality with `RlogConfig.postings_max_distinct`
(default 10,000): if one object's indexed field exceeds it, that field's
postings are dropped for the whole object (`capped = 1`) rather than
failing the write, and `WriteStats.postings_capped_fields` (from
`RlogWriter::finish_with_stats` / `finish_compacted_with_stats`) counts
how many fields this happened to. A capped field is queried exactly as an
unindexed one: bloom pruning plus an exact scan, never a narrowed or
missing result.

The count is over merged values (version 2): a field's distinct terms are
its distinct merged-view values across the object, so resource and scope
values count too. Resource attributes are low cardinality by nature, so
this moves the count little, and the cap already degrades loudly to the
bloom.

### Version

The POSTINGS `version` byte records what a posting list contains. The byte
layout is the same for every version; a reader cannot tell the meanings
apart from the bytes, which is why the version byte exists.

- version 1: a posting list indexes the per-record attribute layer only. A
  reader must not prune a merged-view query on a key that also appears at
  resource or scope level anywhere in the object; it declines and falls
  back to the exact scan.
- version 2: a posting list indexes the merged attribute view of each
  record. The merged view is the union of the record's resource, scope, and
  per-record attributes, the record winning on a key collision (the view
  `ravel_sql::rlog_attrs::merged_attrs` computes for the `attrs` column). A
  reader prunes a merged-view query directly. This is the version the writer
  emits (ADR-0049 amendment).

The version-2 writer gives a merged-view key that is resource- or scope-level
across the whole object (the ordinary OTLP `service.name` shape) a
stream-level-only FIELD_DIR column (above), so its merged-view postings exist
even without a per-record column. This adds entries under the existing
version-2 meaning (a posting list indexes the merged view) rather than
changing what a posting list means, so the bytes and their interpretation are
unchanged. A version-2 object that carries no posting list for a given key is
handled as "no information" (probe returns `Ok(None)`, no prune) exactly as
for any unindexed field.

The section decoder still accepts a version-1 byte and applies the
conservative rule above, but no stored object can reach it: POSTINGS version 1
was only ever written under trailer version 2, and a reader refuses that
trailer outright (see the top of this document -- v2 read support was deleted
with ADR-0095, with no dual-reader window). So the version-1 arm is dead for
stored data. It is kept as a decoder arm, not a
supported input: only the trailer version window decides what opens.

Adding POSTINGS did not bump the trailer `version` (2 at the time): ADR-0029's
versioning carve-out excepts a new section kind, since unknown kinds are
already skipped by old readers and an absent kind is already legal --
exactly POSTINGS's own fallback behavior. The POSTINGS `version` byte above
is this section's own grammar version, separate from the trailer version;
its 1 → 2 bump changed no bytes and needs no trailer bump. Only a change to
an *existing* section's grammar shape, or to a mandatory/optional kind's
legality, needs a trailer version bump and an ADR.

SKIP_IDX's v3 change (above) is the other side of that rule: SKIP_IDX is a
mandatory section that already existed, and redefining what one of its fields
means -- with no byte a reader could use to tell the two meanings apart -- is
precisely the case the carve-out does not cover, so it took the trailer bump
to 3 (ADR-0095).

Adding PAGE_DIR would have been free under the same carve-out, but version 4
is not an additive change: it re-lays BLOCKS, deletes the block header, and
redefines the SKIP_IDX level-0 block crc. Those are exactly the
existing-section grammar changes the carve-out does not cover, so it took the
trailer bump to 4 (ADR-0699 decision 3), which is also what lets the version
byte, rather than a section's presence, be what selects the layout.

KEY_IDX (kind 9, ADR-2707) is added under the carve-out, as
POSTINGS was: an optional kind an old reader skips and whose absence is
legal, so the trailer stays at 5 and the section carries its own `version`
byte. RSPAN adopts the same section as a mandatory kind, which is a legality
change, so there it takes a trailer bump (docs/span-segment-format.md).

## KEY_IDX

Optional, kind 9 (ADR-2707). Implemented: the writer
(`RlogWriter::with_key_index_fields`, driven by the logs flush, L0 to L1
compaction and the erasure rewrite), the ranged probe and the whole-section
summary (`ravel_logseg::key_index`), and `ravel-cli rlog inspect`, which
prints the summary. No query path calls the probe yet, so today the section
costs bytes and prunes nothing. Exact block-level pruning for an equality on a
high-cardinality key: a logs `trace_id`, a `request_id`, a typed `I64`
attribute column such as a user id. POSTINGS cannot serve these (its
per-field distinct-value cap drops such a field outright, ADR-0049 decision
4); KEY_IDX is a different structure for a different cardinality, holding
every distinct `(key8, block ordinal)` pair in the object per indexed field,
sorted, in buckets a probe reads one at a time by range. One definition
serves RLOG and RSPAN: the grammar below is implemented once in
`ravel-codec`'s `key_idx` module, as BLOOM is in `bloom_section`, and
RSPAN uses it with its own fixed parameters (docs/span-segment-format.md,
"KEY_IDX").

Which fields are indexed is tenant configuration: a typed attribute column
declared with `key_index` set (`TypedAttrColumn.key_index`, proto/ravel/sys.proto,
additive under ADR-0066's R1 rule, readers first), of type `I64`, `STR` or
`BYTES`, plus the fixed `trace_id` column when
`TenantConfigRecord.index_trace_id` is set. `BOOL` is never indexed. Either
setting needs tenant config record version 4, written only under the
operator's readers-first opt-in (`ravel-cli typed-attr-column set
--key-index KEY --index-trace-id true --readers-rolled-out`). The
writer receives that set (`RlogWriter::with_key_index_fields`) and **writes
it into the section header; a reader never infers it from live config.** A
declared field with no matching rows in the object is still named, with
`entry_count = 0`, an all-zero directory and `buckets_len = 0`, so an absent
key is proved absent by the probe rather than left to a scan. A field of a
version 6 object named `__ravel_body:` followed by an encoded path is that body
path's column. The header has names and no origin, so the writer indexes no
attribute whose name starts with that prefix into a version 6 object
(`an_attribute_under_the_reserved_prefix_gets_no_key_index_in_version_6`); in a
version 5 object such a field is an attribute's. A probe for a body path
therefore needs BODY_PATHS to list the path first. One path cannot be indexed
under two types in one object, because field names are unique without their type,
and the writer refuses it. The one
declared field left out is one with a bucket that would hold more than
`KEY_IDX_BUCKET_MAX_ENTRIES` entries, which the codec refuses: the writer
drops that field from this object's header with a warning and writes the
object and its other fields as usual. A
field the header does not name is uncovered in this object for that field,
whatever the tenant's current declaration says (ADR-0849 section 3).

### Entries and keys

One entry per distinct `(key8, block)` pair, where `block` is the SKIP_IDX
level-0 block ordinal (8,192 rows by default). A row whose field is NULL,
absent, or stored under a type other than the declared one contributes no
entry; the indexed value is the one the `logs` SQL column reads for the row
(the merged attribute view, ADR-0049 amendment), so a key held only at
resource or scope level indexes every block of that stream.

A declared field resolves exactly as the reader's typed attribute column
does (`find_attr` in ravel-sql's `rlog_attrs` module, over the merged view;
ADR-2707, RLOG reader-rule amendment):

1. Resource and scope entries whose value is a `Map` or `List` are dropped;
   they never claim the name.
2. Of the remaining stream entries the first wins, resource ahead of scope.
3. A record-level value replaces it, whatever its type. A record-level `Map`
   or `List` reads as its canonical bytes under a `BYTES` column and as NULL
   under the others.
4. A winner of a type other than the declared one yields no key, and it still
   shadows every later entry for the name.

The same resolution feeds the SKIP_IDX numeric stat of every `I64`, `F64`
and `Bool` attribute column, declared or not, so the stat range of a block
covers every value the reader materializes in it.
A section at `version` 2 is keyed by this rule. A section at `version` 1 from
an RLOG writer is not: that writer let a top-level `Map` or `List` resource or
scope entry claim the name, so a scalar behind it was never keyed, and under a
`BYTES` field it keyed that nested entry's canonical bytes, a value the reader
drops. `version` is the only way to tell the two apart, and
`ravel_logseg::key_index::section_resolves_like_the_reader` is the test a
consumer applies before it treats an absent key as proof (see "Reading").

`key_type` is the section's own enumeration, not `TypedAttrColumnType`
(proto/ravel/sys.proto: STR 1, I64 2, BOOL 3, BYTES 4): the writer maps a
declared `I64` to 2, `STR` to 3, `BYTES` to 4, and the fixed `trace_id`
column to 1. `key8` is 8 bytes derived by key type:

| key_type | value | key8 |
|---|---|---|
| 1 `Id16` | a 16-byte id (`trace_id`) | the first 8 bytes |
| 2 `I64` | an i64 `v` | the big-endian bytes of `(v as u64) ^ (1 << 63)`, the sign-flipped pattern `NumRange` orders by |
| 3 `Str` | UTF-8 bytes | the first 8 bytes of the unkeyed blake3 of the bytes |
| 4 `Bytes` | raw bytes | the first 8 bytes of the unkeyed blake3 of the bytes |

A prefix or hash collision is a false positive: the probe names a block that
holds a different key, and the exact row check removes it. There are no
false negatives.

### Buckets and the mix

A field's entries are split into `2^bucket_bits` buckets by

```
bucket = (u64::from_be_bytes(key8).wrapping_mul(0x9E3779B97F4A7C15)) >> (64 - bucket_bits)
```

a fixed multiplicative mix. The top bits of the key itself are not uniform
for an auto-increment or timestamp-shaped `I64` key and would put an
object's keys in one bucket; the mix makes bucket size a function of entry
count alone. Within a bucket entries are sorted ascending by `(key8, block)`
and unique, so a probe is a binary search. The writer uses `bucket_bits = 8`
(a fixed choice; the first GET is sized exactly from the footer entry, so
no field count forces a smaller value);
the reader accepts 1 to 16 and refuses anything else as `Corrupted`.

### Layout

```
key_idx (stored uncompressed; bucket payloads zstd):
  u8       version            (1 or 2, same grammar: an RLOG writer writes 2,
                               its keys resolved as "Entries and keys"
                               states; RSPAN writes 1; a reader accepts both)
  u8       bucket_bits        (writer 8; reader accepts 1..=16)
  u16 LE   reserved           (= 0; non-zero is Corrupted)
  u32 LE   prefix_len         (bytes from the section start through the last
                               directory's dir_crc32c: the header, its crc
                               and every field's directory; the same value
                               the footer's Section entry carries in its
                               prefix_len field, which is what sizes the
                               reader's first GET; a mismatch is Corrupted)
  uvarint  field_count        (1..=64; ascending by name bytes, unique)
  fields[field_count]:
    uvarint  name_len           (1..=128; longer is Corrupted)
    name     name_len UTF-8 bytes   ("trace_id" for the fixed column)
    u8       key_type           (1 Id16, 2 I64, 3 Str, 4 Bytes)
    uvarint  entry_count        (over every bucket of the field)
    uvarint  dir_offset         (relative to the section start)
    uvarint  buckets_offset     (relative to the section start)
    uvarint  buckets_len
  u32 LE   header_crc32c       (over every header byte before it)

  per field, at dir_offset:
    u32 LE   ends[2^bucket_bits]   (cumulative end of bucket i, relative to
                                    buckets_offset; bucket i is
                                    [ends[i-1], ends[i]) with ends[-1] = 0,
                                    non-decreasing, ends[last] = buckets_len)
    u32 LE   dir_crc32c            (over the ends array)

  per field, at buckets_offset, frames tiling [0, buckets_len) exactly:
    u32 LE   entry_count           (at most KEY_IDX_BUCKET_MAX_ENTRIES =
                                    2^20 and at most the field's own
                                    entry_count, both checked before the
                                    12 x entry_count buffer is allocated)
    u32 LE   frame_crc32c          (over the zstd bytes that follow)
    zstd     entries[entry_count]: key8 [8], block u32 LE
                                   (decompresses to exactly entry_count x 12)
```

An empty bucket occupies zero bytes: its `ends[i]` equals `ends[i-1]` and a
zero-length range carries no frame (a reader never decodes a frame header
from a zero-length range), which is what gives a declared field with no
matching rows `buckets_len = 0` and an all-zero directory. The writer
lays the section out as the header, then every field's directory in field
order, each directly after the previous one's `dir_crc32c`, then every
field's bucket area: `prefix_len` names the end of the last directory, and
a reader whose first GET covers `[0, prefix_len)` holds every directory. A
`dir_offset` below the end of the header's own `header_crc32c` (a directory
overlapping the header) or at or past `prefix_len`, a directory running
past `prefix_len`, or a `buckets_offset` below `prefix_len`, is
`Corrupted`. Readers still address every directory and
bucket by the header's offsets, never by assumed adjacency; the placement
rule fixes the probe cost, not the parser.

### Reading

A probe's first ranged GET is `[0, prefix_len)` of the section, and the
reader learns `prefix_len` before it reads any section byte: the footer's
`Section` entry for kind 9 carries it as an additive field,
`uint32 prefix_len = 7` on `ravel.logseg.v1.Section` (ADR-2707; field
numbers 1 to 6 are frozen and unchanged, and a reader that does not know
field 7 ignores it, as every other additive footer field is handled). The
footer is already under `footer_crc32c` and already in the tail probe, so
the first GET costs nothing to size and is exact: the header plus every
directory, about 1 KB per field at 8 bits plus the header. The reader
verifies `header_crc32c`, checks that the header's `prefix_len` equals the
footer entry's (a disagreement is `Corrupted`), finds the field, verifies
its `dir_crc32c`, finds the bucket, then reads that one bucket (verifying
`frame_crc32c`, then the decompressed length). The section sits between
BLOCKS and SKIP_IDX, so the 256 KiB tail probe (ADR-0699 decision 5) does
not carry it: a key probe on an opened object costs at most two ranged
GETs, the first of `prefix_len` bytes and a second of one bucket only when
the header names the field under the probed `key_type` and that bucket is
non-empty. A `Section` entry for kind 9 whose `prefix_len` is zero
or past `len` is `Corrupted`, and so is one over `KEY_IDX_PREFIX_MAX` =
4 MiB, a reader-side ceiling on the first GET: the accepted ranges alone
(64 fields at 16 bits) would allow a 16 MiB prefix on an object the
shipped writer prices at about 1 KB per field, and the ceiling bounds the
read before it is issued. A bucket frame's `entry_count` is bounded before
its buffer is allocated, by `KEY_IDX_BUCKET_MAX_ENTRIES` = 2^20 (12 MiB
decompressed) and by the field's own `entry_count`; a probe that reads one
bucket cannot check that the per-bucket counts sum to the field's total,
so that total is advisory for the probe (it sizes `bucket_bits` and the
report) and a whole-object reader (`inspect`) verifies the sum.
At the measured sizes (p50 49,899 entries per 25 MB ClickBench object, about
2% of object bytes) a bucket holds about 200 entries, a few KB (derived from
the Stage 0 figures on ADR-2707).

A present key names its blocks, which the reader intersects with every other
block-level proof (SKIP_IDX, BLOOM, POSTINGS) under the conjunctive rule
"Pruning soundness" states; an absent key proves the field's value absent
from every block and drops the object. The catalog fold reads this
section by ranged GET to build the per-part `.kidx` leaf
(docs/catalog-and-mvcc.md, "Per-part key-index leaves"), never rows.

A probe declines (no prune, as for an unindexed field) when the section is
absent, its header is at `version` 1, its header does not name the field, or
the header names it under a
`key_type` other than the one the caller derived `key8` under: the stored
`key_type` decides, not the tenant's current column type. A section whose `version`
byte is neither 1 nor 2, or any violation of the grammar
above, is a typed `Corrupted` error that disables the probe for the object;
the object is then read as if it had no KEY_IDX. The result never changes,
only the cost.

Every reader (verify, summary, the ranged probe, `ravel-cli rlog inspect`,
compaction and the erasure rewrite) reads both versions, and compaction and
the erasure rewrite rebuild the section from rows, so their output is always
`version` 2. The ranged probe (`ravel_logseg::key_index::probe_ranged` and
`probe_source`) reads a `version` 1 section's prefix and then declines, as for
an unindexed field: that section's declared-field keys can miss a value the
reader materializes, so an absent key there proves nothing. No logs query
prunes on the probe yet.
A binary older than this version refuses a `version` 2 section as
`Corrupted`: its probe and `inspect` fail for that object, and its compactor
and erasure rewrite, which read every input's KEY_IDX header, fail the bucket
and retry it until they are rolled forward. A mixed-version fleet therefore
rolls compactors and maintenance forward before ingest writes `version` 2,
and rolls ingest back before rolling a compactor or maintenance process back
to a binary that refuses `version` 2.

## Compaction (L0 → L1)

Compaction (ADR-0032) rewrites many small L0 `.rlog` flush
objects for one sealed `(tenant, shard, ingest-hour)` bucket into a
handful of large L1 segments, the log analogue of RSEG's L0→L1 compaction
(ADR-0018). It lives in `ravel-maintain` behind a per-signal codec seam;
the transaction machinery (seal detection, `CreateIfAbsent` publish,
convergence, abandonment, the advisory cursor) is shared with RSEG and
signal-generic. An L1 segment is byte-for-byte a normal RLOG object with
`level = 1`; readers need no special path.

The merge is defined entirely in terms of this format:

- **Global `stream_ref` remap.** The inputs' sorted `STREAM_DIR`s are
  merged into one global sorted stream ordering across all inputs. This
  ordering is used for iteration order (streams are merged in sorted
  `stream_id` order), for the cross-object identity check, and for
  splitting output on disjoint output-segment boundaries (a stream never
  straddles two output segments). It is not itself written to any object:
  when the merge splits into multiple output segments, each segment's own
  `STREAM_DIR` is built fresh by `RlogWriter` from only the streams that
  landed in it, with dense `stream_ref` ordinals starting at zero per
  segment, exactly as an ordinary L0 write already does. So there is no
  single merged directory shared across the output; the global ordering
  governs the merge, and each output segment re-derives its own local
  `stream_ref` numbering. Because
  `stream_id` is the canonical hash of a stream's resource+scope blob,
  two inputs may list the same `stream_id` only with byte-identical
  blobs; a disagreement is an upstream identity violation or a hash
  collision and is a hard, typed error (the cross-object form of the
  single-writer `InconsistentStreamAttrs` check), never a silent pick.
- **Re-sort, re-block, and re-group.** The merged records are re-sorted by
  the output object's sort descriptor: `(stream_ref ascending, ts
  ascending)` when the output carries none, and `(stream_ref, time bucket,
  key columns, ts)` when it carries one (ADR-2135 decision 2 picks the
  output descriptor). The output takes the descriptor and
  `clustering_generation` of the input with the highest generation (the first
  such input in input order on a tie); with no input carrying a descriptor
  the output carries none, at the inputs' highest generation (0 when every
  input is unkeyed). Compaction reads no tenant config: a key the tenant
  declared after the newest input was written reaches the data at its next
  write, not at compaction. The records are then
  re-chunked at the same 8192 record block target, then placed into row groups of `group_target_blocks`
  consecutive blocks with their pages column-major (ADR-0699 decision 1).
  Compaction is where full row groups arise: an L0 flush object is usually one
  short group, an L1 segment is many full ones, which is what makes a narrow
  projection over a compacted tenant a few contiguous ranges per object
  instead of one per block. There is no record-level dedup: distinct
  submissions of identical content are distinct records (the write path
  makes retry duplicates structurally impossible), so the L1 object holds
  the union of all inputs' records.
- **Rebuilt directories and indexes.** `FIELD_DIR` is rebuilt from the
  merged column set under the same 1000-dynamic-column cap, with overflow
  keys folded into `attrs_raw` exactly as a single-object write does: the
  union of columns across inputs can exceed the cap even when no single
  input does. `SKIP_IDX` and every per-block `BLOOM` are rebuilt from the
  merged, re-blocked contents (each bloom sized by its own block's
  distinct-token count); an input's `SKIP_IDX`/`BLOOM` bytes are never
  reused or concatenated, since the merged block boundaries differ from
  any input's. The BLOOM covered set follows the bloom scope of the same
  input the descriptor comes from, recovered from that input's covered list
  and applied to the output's columns rather than copied by name. When that
  input covers every string column it carries, attribute and body path alike,
  or carries none, the output covers every string column. When it carries
  string attribute columns and covers none of them, the output covers only the
  two fixed text columns. Otherwise the output covers every string attribute
  column except the ones that input carries uncovered, so a string attribute
  that only other inputs carry is covered, and it covers no body path. The
  last case includes an input that covers every string attribute it carries,
  or has none, and leaves a string body path uncovered
  (`the_bloom_scope_is_recovered_beside_string_body_paths`,
  `crates/ravel-maintain/tests/rlog6_body_path_backfill.rs`). The coverages of
  the inputs are never unioned. A tie on the highest generation goes to the
  first such input in input order for the scope as for the descriptor. A
  bloom scope change is meant to bump the clustering generation, and until
  the catalog does so a scope-only change reaches compacted
  data only through this tie rule: it reaches the output when an input
  written under the new scope is the first input at the highest
  generation. Reading that input's covered list costs one ranged GET per merge
  of at most `8 + 5 * (10 + string columns)` bytes (the whole section when
  its BLOOM is compressed), and none when that input holds no string column,
  in which case the output covers every string column.
- **KEY_IDX.** The output names the union of the inputs' KEY_IDX fields,
  read from each input's section header by one ranged GET of
  `[0, prefix_len)`, and its entries are rebuilt from the merged blocks; an
  input's entries are never reused, since the block ordinals differ. A field
  no output row carries is still named, with `entry_count = 0`. A field two
  inputs name under different key types is left out of the output's header
  and logged at warn level, and the merge goes ahead with every other
  field; a union over 64 fields keeps `trace_id`, when named, and then the
  first names in ascending byte order up to 64, and logs each field it
  drops. The choice depends only on the set of (name, key type) pairs the
  inputs carry, not on their order, so a retried merge writes the same
  field set. A retype of a key-index column therefore leaves that column
  uncovered in an output whose inputs mix the two types, and a union over
  the cap leaves uncovered the names that sort last, which need not be the
  column that changed; neither blocks compaction or erasure. An output without any
  input KEY_IDX has none. The erasure rewrite uses the same merge, so its
  survivors keep every input's field set less those same exclusions.
- **Compression level.** The compactor and the erasure rewrite encode every
  L1 page and zstd section at `CompactorConfig::rlog_zstd_level`, default 3
  (ADR-2135 decision 4 and its compaction level 3 amendment), the same as
  the writer's own default, and pick page encodings with `Estimated`. The
  level changes
  stored bytes only; a reader decodes any level the same way.
- **Body paths.** The output lists the union of the inputs' body paths, and
  its columns are read from the bodies. See [Rewrites](#rewrites).

Because these are exactly the steps `RlogWriter` already performs for an
L0 write, the compactor performs them by decoding each input back to
records and feeding the merged records through the same writer via
`finish_compacted`; the L0 and L1 encoders are one implementation.

No input is decoded whole. The unit of reading is the row group: it is what
one ranged GET brings (under version 4 a block's pages are spread across the
group's column chunks, so no smaller contiguous range holds a whole block).
The merge emits streams in sorted stream-id order, each a k-way merge over
the inputs carrying it, and reads the row groups in one of three modes it
picks from catalog metadata before the first block GET (ADR-3819):

- **resident**: every input's candidate row groups are fetched once and
  held for the whole merge, when their raw bytes fit the resident ceiling
  with a pass of at least the RLOG part memory target beside them;
- **fetch-per-pass**: each pass over a contiguous range of streams fetches
  the row groups its streams fall in, once per pass;
- **cursor**: when neither fits, one cursor per input over the stream it is
  merging, holding one row group's stored bytes plus one decoded block,
  each block released before the next.

A pass decodes each of its blocks once and holds the range's rows in
columnar form until they are emitted; its blocks' decoded costs are held
within the pass budget the resident ceiling leaves. A stream too large for
a pass stays on cursors in every mode, reading the held groups when the
merge is resident. The mode changes only how bytes are read: every mode
emits the same record sequence, so an output segment's bytes and key do not
depend on it. The one term that scales with the data is the in-progress
output segment's own buffer, bounded by the segment size cap, because a
segment's content-addressed key is known only once the whole output segment
is encoded.

### Rewrites

Every rewrite of an RLOG object, compaction, `maintain migrate` with its part
re-encode, and the erasure rewrite, writes the version its run holds for the
`rlog` family. At version 6 every output object lists the body paths its inputs
list (ADR-5699 decision 7). The tests named here are in
`crates/ravel-maintain/tests/rlog6_body_path_backfill.rs`.

- **The list** is the union of the inputs' BODY_PATHS by (path, type). A path
  two inputs list under two types has two entries, each with its own column
  (`two_inputs_with_one_path_and_different_types_keep_two_entries`). It is
  sorted by the encoded path's bytes, then by type in the order `str`, `i64`,
  `bool`, so it and the column ids depend on the set and not on the order of the
  inputs (`the_order_of_the_inputs_does_not_reach_the_list`). These rewrites read
  no tenant configuration: a path that no input lists is not added.
- **`maintain migrate --body-paths`** is the one rewrite that adds paths. It puts
  the (path, type) pairs the tenant declares first, in declaration order, and the
  rest of the union after them in the order above. Everything else in this list
  holds for it too (`a_declared_path_takes_its_column_before_an_inherited_one`
  and `a_compaction_is_the_same_with_and_without_a_declaration_in_the_store`, in
  `body_paths_job.rs` beside that file).
- **The values** are read from the body text of every output row by the writer's
  own extraction, whether or not the row's input had the column. No cell is
  copied. A listed path's null therefore means the body has no such value, for
  the rows of an input that never extracted the path too
  (`compaction_backfills_a_body_path_from_inputs_that_lack_it`,
  `backfilled_values_equal_ingest_extracted_values`).
- **POSTINGS.** A `str` path is indexed in the output when an input has POSTINGS
  for that path's own column. An attribute stored under the path's reserved name
  does not count, nor the reverse
  (`postings_are_recovered_for_the_column_an_input_indexed`). The erasure
  rewrite recovers no indexed field, so its output has no POSTINGS for body
  paths, as it has none for attributes.
- **KEY_IDX** names no body path. A field that is named reads as proven absent
  for a row without an entry.
- **Past the column cap** the writer lists the paths that fit and leaves the rest
  out of BODY_PATHS. Attributes that find no column go to `attrs_raw`. The merge
  logs one warning with the number left out and goes ahead
  (`a_union_past_the_column_cap_leaves_the_overflow_unlisted`).
- **At version 5** the output has no body-path column and lists none, whatever
  its inputs list (`under_version_5_the_output_lists_nothing`). The values are
  still in the body text.

A two-level merge's scratch runs list no path. Their rows keep the body, and the
published objects are extracted from it
(`the_two_level_route_backfills_each_row_from_its_own_body`).

## Tokenizer

`tokens(text)` yields the word tokens used as bloom keys and as the unit
of word/phrase match. It is a normative part of the format because it
defines word semantics identically on the write and read paths:

- split on any non-alphanumeric character (`char::is_alphanumeric`,
  Unicode-aware);
- lowercase each character (`char::to_lowercase`, Unicode-aware), dropping
  any resulting character that is not alphanumeric. Full case mapping can
  emit a combining mark: U+0130 `İ` lowercases to `i` + U+0307 COMBINING
  DOT ABOVE (a Mark), so the mark is dropped and `İ` folds to `i`, matching
  what a query typed `istanbul` produces. This keeps every emitted
  character alphanumeric;
- truncate each token to its longest character-boundary prefix of at most
  64 bytes, measured on the folded characters so a length-changing
  lowercase can neither exceed the cap nor split a codepoint;
- drop empty tokens; keep duplicates (deduplication is the bloom's job).

A change to these rules is not a format version bump (token bytes are
not a pinned invariant; the bloom framing and POSTINGS structure are),
but it does change what an already-written object indexed. An object
written under an earlier fold keeps its old token keys in its bloom and
POSTINGS, so a query folded under the current rules can miss a word in
that object. The miss is a false negative only: a bloom or POSTINGS
negative prunes, and the exact scan re-tokenizes with the current rules,
so no wrong row is returned. Re-ingesting or compacting the object
rewrites its tokens under the current rules.

The tokenizer carries an identifier, `ravel_codec::tokenizer::TOKENIZER_ID`,
of two parts: `rules`, which moves when any rule above changes (the split,
the fold, the dropped marks, the 64-byte truncation), and `tables`, the first
16 bytes of a blake3 digest of every scalar value's alphanumeric answer and
filtered lowercase. It moves when one of those answers changes, including
the fold of a character the tokenizer never folds, which changes no token.
Two
tests pin it: `tokenizer_tables_digest_matches_constant` recomputes the
digest and compares it with the constant, and `tokenizer_rules_pin` holds
fixed inputs and their exact token sequences. A change to either part makes
every count index built under the old identifier incompatible (ADR-5255
decision 2).

A multi-token query word is a phrase: the scan requires all its tokens to
be present, in order, in the tokenized field value; a single-token word
requires containment.

## Checksum coverage map

Every byte a reader interprets is covered by a checksum it can verify on
its access path (ADR-0010 §4), except BLOOM's `count` and `entry_len`
framing, which is checked structurally (see below):

| bytes | checksum | where it lives | when verified |
|---|---|---|---|
| footer proto, BODY_PATHS included, + trailer (minus crc field) | `footer_crc32c` | trailer | before decoding the footer |
| STREAM_DIR stored bytes | `Section.crc32c` | footer section entry | before decoding the section |
| FIELD_DIR stored bytes, each entry's origin byte and encoded path included | `Section.crc32c` | footer section entry | before decoding the section |
| SKIP_IDX stored bytes | `Section.crc32c` | footer section entry | before decoding the section |
| PAGE_DIR stored bytes | `Section.crc32c` | footer section entry | before decoding the section |
| one page's stored bytes | that page's `crc32c` | PAGE_DIR | before decompressing the page |
| one block's pages concatenated in `column_id` order (no row-group dictionary page) | `block_crc32c` | that block's SKIP_IDX level-0 entry | before decoding the block, by a reader that took every page of it |
| one row-group dictionary page's stored bytes | that page's `crc32c` | PAGE_DIR | before decompressing it, and before any id page of its chunk is decoded, on every read path |
| BLOOM covered-column list (`covered_count` and the id varints) | `covered_crc32c` | BLOOM, right after the ids | before any id is validated or used, in `RlogBloomSection::parse` |
| one BLOOM entry's stored bytes | per-entry `crc32c` | BLOOM container framing | before probing the entry |
| POSTINGS header (`column_id`, `capped`, `stride`, counts, `first_term`s, offsets, for every field) | whole-section `Section.crc32c` | footer section entry | before `PostingsSection::parse`, in `RlogReader::scan` |
| one POSTINGS term block's stored bytes | per-block `crc32c` | POSTINGS sparse-index entry | before decompressing the block a probe lands on |
| KEY_IDX header (`version`, `bucket_bits`, every field's name, type, counts and offsets) | `header_crc32c` | KEY_IDX, right after the header | before any offset in it is followed (ADR-2707) |
| one KEY_IDX field's directory (`ends[]`) | `dir_crc32c` | KEY_IDX, right after the directory | before a bucket range is computed from it |
| one KEY_IDX bucket's stored bytes | `frame_crc32c` | KEY_IDX bucket frame | before decompressing the bucket a probe lands on |

The writer stores a `Section.crc32c` for BLOCKS and BLOOM as for every
section, but `RlogReader::scan` does not verify either. BLOCKS is read by
page and by block, and verifying a whole-section crc would mean fetching
the whole section, defeating the projection; its per-page and per-block
crc32c are the access-path-verifiable equivalents. BLOOM is read whole by
`scan` (one fetch of its stored bytes) when an arm can use it, a `HasWord`
arm, an `AnyHasWord` arm, a `HasWordTree` arm whose tree the bloom can
prove false (not one under a `NOT` root or a lone word with no tokens), or
a string `Equals` of at most 64 bytes, and not at all otherwise; its
checksums are the
covered-list crc and the per-entry crc above: the list crc covers every
byte of the header that decides which columns may prune, and each entry's
crc covers the filter it frames. The remaining bytes, `count` and each
`entry_len`, are checked structurally: the entries must tile the section
exactly, with no trailing bytes.

Version 4's per-page crc32c exists for the same reason one level down. A
reader that fetched two of a hundred columns holds no more than those two
columns' pages, so it cannot verify the block crc without fetching the block
and defeating the projection. Every page it decompresses is covered by its own
checksum instead, and the `enc`/`comp` tags that decide how to interpret it sit
under PAGE_DIR's section crc, so a flipped tag fails a checksum before it can
cause a misdecode.

POSTINGS is read differently: `scan` always reads the section's stored
bytes in full to reach any block within it, so its whole-section
`Section.crc32c` is verified the same way STREAM_DIR's and FIELD_DIR's
is, before `PostingsSection::parse` touches the header. This is the only
protection an out-of-bounds or garbage `first_term`, offset, or count in
the header gets: the structural checks alone (ascending order, cap checks,
exact block tiling) would let a header byte flip route `probe` to the wrong
block as long as ordering and per-block checksums still passed. `probe` adds
a second, independent check for a future reader that fetches one block via
a range read instead of the whole section: it requires the decompressed
block's first term to equal the sparse entry's `first_term`, and every term
in the block to sort below the next entry's `first_term`. The `enc`/`comp`
bytes of a page are covered by the enclosing block's crc, so a flipped tag
fails the crc rather than causing a silent misdecode. Pad bytes between sections are never interpreted and
fall under the whole-object BLAKE3 in the commit record.

## Pruning soundness (invariant)

Extends the ADR-0013 rule to logs: a structure may prune only what it
proves absent.

- Skip-index min/max: a block is dropped only when its bounds prove no
  record matches the ts/stream/numeric predicate.
- POSTINGS is exact, not probabilistic: for an indexed field, a probed
  term's block list is the complete truth, so it may prune all the way to
  zero blocks. An unindexed or capped field's probe reports "no
  information" (not "term absent"), same as a field POSTINGS never heard
  of, and prunes nothing. `RlogReader::scan` applies it between skip-index
  and bloom pruning, so bloom only has to consider whatever POSTINGS
  could not already rule out.
- Bloom negative on a covered column is proof of absence: skip the block.
  Bloom positive, or any probe of a column the covered list omits, is no
  information: scan the block and evaluate the predicate exactly on
  decoded values.
- A disjunction of words on one column (`AnyHasWord`) prunes a block only
  when, for every word, at least one of that word's tokens probes negative.
  Put the other way, the block survives when every token of at least one
  word probes positive. A word with no tokens, or a column the covered list
  omits, prunes nothing for the arm.
- A boolean tree of words on one column (`HasWordTree`, ADR-5086 decision
  3) prunes a block only when the bloom proves the tree false: a leaf word
  is possibly true when every one of its tokens probes positive, a word
  with no tokens and any `NOT` subtree are unknown (a bloom positive is no
  information, so absence under a `NOT` proves nothing), an `AND` is false
  when any child is, and an `OR` only when every child is. A column the
  covered list omits prunes nothing for the arm.
- A body regex, `LIKE` or `ILIKE` match (`BodyMatch`, ADR-5086 decision
  4) consults no bloom and prunes no block: only time/stream/min-max
  pruning applies, and the scan evaluates the match exactly on each
  surviving row's body. Before running the regex on a row it checks the
  literal runs every match must contain, taken from the pattern's parse
  tree; under the `i` flag a run holds only characters whose simple case
  folding class is entirely ASCII (so not `k` or `s`), searched ASCII
  case-insensitively. A row missing a run is rejected without the regex.
- A corrupt BLOOM section (one that fails to parse, including a covered-column
  list that fails its own crc) degrades to scanning without bloom pruning and
  sets `ScanStats`' `bloom_degraded`, never wrong results; an entry that fails
  its own crc only leaves its block unpruned. A missing BLOOM section is not
  a degrade: footer open refuses it as `Corrupted`, as it does a missing
  STREAM_DIR, FIELD_DIR, BLOCKS or SKIP_IDX. A missing POSTINGS
  section, a missing per-field entry, or a corrupt section/entry likewise
  degrades to no postings pruning for the affected arm (`ScanStats`'
  `postings_degraded`), never wrong results. A corrupt or undecodable
  SKIP_IDX is a loud `Corrupted` error, not a degrade: its level-0 entries
  are the only source of block byte ranges and per-block checksums, so
  without it blocks cannot be located at all. Corrupt BLOCKS data is
  likewise a loud `Corrupted` error.

## Validation summary

Every violation is a typed error, never a panic. Two are not `Corrupted`,
because they mean a newer or older build wrote the object rather than that
it is damaged (ADR-4233 decision 4, hazard H5):

- a trailer version outside the reader window is `UnsupportedVersion`;
- a POSTINGS or KEY_IDX section whose grammar version this build does not
  read is `UnsupportedSectionVersion`, from the section's own parser. The
  scan path treats a POSTINGS section that fails to parse, this error
  included, as it treats a corrupt one: no postings pruning, never a wrong
  result.

All other violations are `Corrupted`:

- object smaller than 16 bytes; bad magic; unsupported signal;
  non-zero reserved byte; `footer_len` zero or past the trailer; footer
  crc mismatch; footer proto decode failure.
- duplicate section kind; missing mandatory section; section range out of
  bounds or overflowing; section or page `uncompressed_len` over the cap;
  decompressed length not equal to the declared length; section crc
  mismatch.
- overlong or truncated varint; trailing bytes past a declared structure;
  unsorted STREAM_DIR or FIELD_DIR; entry count over the configured cap;
  unknown field type byte; unknown encoding or compression tag; an unknown
  FIELD_DIR origin byte, or an origin 1 entry whose name does not decode as a
  path or whose type is f64 or bytes; a BODY_PATHS entry in a version 5 footer,
  one with no key, an empty key or an unknown type, one given twice, more
  entries than the column cap, or a list that is not exactly the origin 1
  entries; a STREAM_DIR
  attribute set nested past the attribute depth rule, or an `attrs_raw` value
  nested past the `attrs_raw` reader's bounds, or an attribute set, map or
  list in either holding more than 2^20 entries ("Attribute nesting depth"
  above).
- codec: id out of dictionary range; delta/double-delta accumulation
  overflow; FOR `bit_width > 64` or packed length mismatch; a codec not
  consuming exactly its bytes; a GCD i64 page with `gcd < 2`, an inner tag
  outside 1 to 6, a negative quotient, or a quotient whose product with
  `gcd` overflows u64; a column reference on any column but `observed_ts`,
  naming any column but `ts`, whose target was not decoded, or whose
  presence differs from its target's; a row-group dictionary page that is
  empty, over 65,536 entries, not strictly ascending, truncated, or followed
  by trailing bytes; a dictionary id page whose length is not exactly its
  ids at the derived width, or with an id `>= dict_count`.
- bloom: `covered_count` over the object's column count; covered ids not
  strictly ascending, or a dynamic id FIELD_DIR does not name; `m_bits` not a
  multiple of 512 or below 512; `k = 0`; `bits` length wrong; entry crc
  mismatch; entry index out of range.
- postings: whole-section crc mismatch (checked before the header is
  parsed at all); unknown section grammar version; field count or one
  field's term/block count over its cap; non-ascending `column_id`
  across fields or `first_term` within a field; a term block's declared
  `uncompressed_len` over its cap; a `block_offset` that does not exactly
  continue the running cursor (catches both an offset past the section
  and a gap or overlap between blocks); a term block's crc mismatch or a
  decompressed length not equal to its declared `uncompressed_len`; a
  decompressed block's first term not equal to its sparse-index entry's
  `first_term`, or any term in it not sorting below the next entry's
  `first_term`; terms within a decompressed block not ascending, or
  trailing bytes left over once the declared term count is consumed; a
  declared term or posting count the block's remaining bytes cannot
  support.
- key_idx (ADR-2707): header crc mismatch; a `version` other than 1 or 2
  (0 included); `bucket_bits` outside 1 to 16; non-zero reserved
  bytes; `field_count` zero or over 64; field names not ascending or not
  unique; an unknown `key_type`; a header `prefix_len` not equal to the
  footer `Section` entry's copy, a zero `prefix_len` on a kind-9 entry, or
  a `prefix_len` past `len` or over `KEY_IDX_PREFIX_MAX` (4 MiB, checked
  before the first GET); a `dir_offset` outside `[0, prefix_len)` or a
  `buckets_offset` below `prefix_len`; a directory, bucket area or frame
  range outside the section; `ends[]` decreasing or not ending at
  `buckets_len`; frames that do not tile the bucket area exactly;
  directory or frame crc mismatch; a frame `entry_count` over
  `KEY_IDX_BUCKET_MAX_ENTRIES` (2^20) or over the field's `entry_count`
  (both checked before the buffer is allocated); a decompressed length not
  equal to `entry_count x 12`; for a whole-object reader only, per-bucket
  counts that do not sum to the field's `entry_count` (a single-bucket
  probe treats the total as advisory); entries
  not ascending or not unique; a key whose mix does not select the bucket
  it sits in; a block ordinal at or past the object's block count.
- page_dir: whole-section crc mismatch (checked before the section is decoded
  at all, so no offset in it is ever followed unverified); a group count over
  `MAX_BLOCKS`; a group with no blocks or no chunks; a group whose
  `first_block` does not continue where the previous group ended (catches both
  a gap and an overlap in the block partition); a chunk count above what the
  group's blocks could carry pages for (`block_count * MAX_PAGES`);
  non-ascending `column_id` across a group's chunks; a page count outside
  `1..=2 * block_count` (`2 * block_count + 1` for a chunk whose first page
  is a row-group dictionary page); a page other than that dictionary page
  naming a block outside its group or going backwards within a chunk; an
  unknown `enc` tag; a tag 12 page that is not its chunk's first page, names
  a block other than the group's `block_count`, or has no tag 13 page after
  it; a tag 13 page in a chunk with no tag 12 page; a tag 12 or 13 page in a
  chunk whose column is not a string column; an overflowing chunk length
  or extent; a chunk whose extent ends past the BLOCKS section; a total block
  count disagreeing with the SKIP_IDX level-0 entry count; truncation; trailing
  bytes.
- page crc mismatch (since version 4, before the page is decompressed).
- footer: a present `sort_descriptor` with `clustering_generation` 0, an
  unknown bucket width or key column type, or a key column count outside
  1..=4.
- block crc mismatch.
