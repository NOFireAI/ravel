# ADR-5255: A persistent count index of frequent body tokens

Status: Accepted (2026-12-16). Issue #5255, under epic #5060. The number is
the issue number. It is the format ADR that ADR-5165 decision 6 allows. That
decision's condition holds only under the memory reading recorded in
ADR-5165's amendment "the memory reading of the builder-peak gate"
(2026-12-16, PR #5254, on main): the gate reads the builder's tracked bytes,
and process high-water is reported, not gated.
That GO covers the two-pass bench builder, not the builder this ADR ships
(Context; #5165 comment 7754229176). Amends ADR-0849,
ADR-4233, ADR-4747, ADR-5060 and `docs/log-segment-format.md` (see "Other
ADRs and documents this decision changes").

Amends: ADR-0055 (the role table, the `cidx/` prefix), ADR-0118 (option A4's record version note), ADR-0849, ADR-4233, ADR-4747, ADR-5060

Persistent format changes decided here, none of which lands with this
document; each lands with the task that implements it:

- a derived-index container (`didx`, version 1) and its first kind, the count
  index (`.cidx`), under a new key prefix;
- a new `sys/compat` family, `didx`, with a baseline that writes nothing;
- `CompactionRecord` field 12 and format version 3; `RewriteRecord` field 12
  and format version 2;
- an additive field in the `.csnap` part header, with no `csnap` or HEAD
  version change;
- a tokenizer identifier.

This ADR decides the bytes, binding, lifecycle, builder and reader of the
index that ADR-5165 measured as CI(1/16, 4,096), and the go/no-go rules that
decide whether its writer is turned on by default. It authorizes the work in
the order of decision 12 and nothing else.

## Context

File and line citations into code and into the other documents are at main
`83421e67c`. Citations into ADR-0849, ADR-4233, ADR-4747, ADR-5060 and
ADR-5165 are to those files as they stand with this ADR's amendments
applied. ADR-5060 is cited as `5060.md:N` and ADR-5165 as `5165.md:N`, both
under `docs/adrs/`.

### What S1b measured

S1b proper ran the rule CI(1/16, 4,096) on six cells: terms with
`df x 16 > blocks` per compaction output, capped at 4,096 terms per output
(`crates/ravel-bench/src/token_census/count_index.rs:99-104`).

| Cell | ci_share | Build CPU µs/row | Tracked peak | Exactness | `error` indexed in | Source |
|---|---|---|---|---|---|---|
| A: 1B, CLI parts, 280 objects | 0.233 % | 0.44 | 133,091,137 B | 0 mismatches; 93,630,920 indexed + 7,468 scanned = 93,638,388 | 5 of 8 outputs | comment 7748510702 |
| A2: 1B, 5.5 MB parts, 2,580 objects | 0.223 % | 0.48 | 29,405,963 B | 0 mismatches; 93,638,388 indexed, 0 scanned | 8 of 8 | comment 7753545746 |
| C1: HDFS, CLI parts | 0.762 % | 0.82 | 20,601,830 B | 0 mismatches | not registered | comment 7748510702 |
| C2: HDFS, server parts | 0.768 % | 0.82 | 20,626,377 B | 0 mismatches | not registered | comment 7748510702 |
| D1: BGL, CLI parts | 0.750 % | 1.36 | 22,870,596 B | 0 mismatches | not registered | comment 7748510702 |
| D2: BGL, server parts | 0.756 % | 1.37 | 22,872,176 B | 0 mismatches | not registered | comment 7748510702 |

All comments are on #5165. The GO lines were 2.0 %, 2.5 µs/row, 256 MiB
tracked, and equality (`5165.md:362-368`).

More readings from the same runs:

- **The cap.** It binds on A, C and D. On HDFS and BGL the largest output
  passes 4,362 and 16,858 terms. The terms the cap leaves out reach a block
  share of 11 to 13 % on LogHub and 51.5 % on A (comment 7748510702). On A2
  no output reaches the cap: the largest passes 2,617 terms (comment
  7753545746).
- **Fallback on A.** `error` is unindexed in 3 of 8 outputs. Those outputs
  hold 825 blocks with `error`, 9,987,779 body bytes, and 7,468 matching
  rows (comment 7748510702). Two of the 3 fail the 1/16 test; the 4,096
  cap leaves out the third. Step 2 indexed `error` in 6 outputs and the
  capped run in 5 (ADR-5165 memory reading amendment).
- **`payment` (Q02).** On A one output holds it and indexes it. On A2 all 8
  outputs hold it and 1 indexes it: 384,729 rows from the index and
  1,681,957 scanned, from 2,702 blocks and 644,822,562 body bytes. Both
  totals equal 2,066,686 (comment 7753702930).
- **Cold read, cell A (figure 9).** 0.104 s, 21 GETs, 108,784 bytes, the
  index read only. It excludes the scan of the 3 unindexed outputs and is
  not evidence that an exact Q01 runs under 1 s (ADR-5165 memory reading
  amendment). No cold read was run on A2.
- **Process memory.** The probe-only build on A peaked at 373,690,368 B
  resident. That figure includes the binary, the snapshot resolve and whole
  object buffers; no run separates them from the builder (comment
  7748510702). The gate reads tracked bytes, under ADR-5165's memory
  reading amendment.
- **How A2 was compacted.** By `ravel-cli` at `--max-l1-part-bytes 5500000`,
  the cap C2 and D2 used, not by a server at its defaults (comment
  7742628245).

### What S1b did not measure

- **The builder that would ship.** The bench builder makes two passes over
  every block, each one decoding and tokenizing the bodies again. Pass 1
  feeds a count-min sketch of block frequency. Pass 2 counts exact rows for
  every term whose estimate passes the rule
  (`count_index.rs:26-31`, `:1317`; `CI_BOUNDED_PASSES`, `:1535`). Its CPU
  figure subtracts both passes' decode and tokenize. Its candidate set has
  no cap of its own (`count_index.rs:30-31`), so its memory depends on the
  data. ADR-5060 decision 3 requires one tokenization pass, shared with the
  blooms (`5060.md:201-204`). **S1b's CPU and memory GO covers the two-pass
  bench builder, not the builder this ADR ships.** The CPU figure covers the
  counting work; the tracked peaks, 21 MB to 133 MB, are what these corpora
  produced, not a bound (#5165 comment 7754229176). Decision 7 specifies
  the shipping builder, and S1c (decision 11) measures it.
- **#5116 is still open.** ADR-5165 decision 4.2 says it is fixed before
  S1b proper runs. The memory reading amendment does not rely on it, but
  the precondition was not met (#5165 comment 7754229176).
- **A per-object carrier** (figure 12) and **a binding section.** The
  measured object holds no list of the objects it covers and no checksums
  (`count_index.rs:361-380`).
- **An end-to-end Q01** with the index on any cell.

### The scan floor

On the kept 1B tenant a Q01 scan moves at least 3.773 GB, at least 2.0 s of
wire time before 0.46 s of fixed time and before CPU (`5165.md:156-160`).
Q01 takes 9.46 s cold today (median of 5, #5072 comment 7702158815). After
#5147, Q73 takes 2.52 s and 1.72 GB (#5072 comment 7709324948). The full
token index measured STOP: 20.44 % of live bytes on the 1B tenant, 21.80 %
on BGL and 10.92 % on HDFS (#5071 comment 7686554221).

### Code facts this ADR rests on

- **Tokenizer.** Splits on `!char::is_alphanumeric`, folds with
  `char::to_lowercase`, drops non-alphanumeric fold results, truncates to
  the longest char-boundary prefix of at most 64 bytes, keeps duplicates,
  and yields no token at all for a value that is not valid UTF-8
  (`crates/ravel-codec/src/tokenizer.rs:11`, `:65-68`, `:121-136`). No
  tokenizer version exists in production code; the census label is
  `TOKENIZER_ID = "rlog-word-tokenizer"`
  (`crates/ravel-bench/src/token_census.rs:73`).
- **`has_word`.** `PhraseMatcher::new` tokenizes the query word with the same
  `tokens` function, so the query gets the same fold and truncation as a
  stored token (`crates/ravel-logseg/src/phrase.rs:32-37`). One token means
  containment; several tokens mean an in-order contiguous run. An empty word
  matches every value, invalid UTF-8 included; a NULL cell is false; a
  non-UTF-8 value matches no non-empty word (`phrase.rs:39-41`;
  `crates/ravel-sql/src/logs_udf.rs:161-164`).
- **The bloom path skips work a count needs.** One `BloomBuilder` per block
  stages distinct `(column, token)` keys behind two per-block caches:
  `recent_keys` (512 slots) skips a key already staged, and `recent_values`
  (256 slots, values up to 64 bytes) skips tokenizing a value byte-equal to a
  recent one (`crates/ravel-codec/src/bloom.rs:32-36`, `:536-552`,
  `:582-620`). A count taken after either cache undercounts.
- **Compaction encodes some rows more than once.** An exact-encode probe
  encodes a clone of the in-progress part to measure it
  (`PartBuilder::encode_clone_job`, `crates/ravel-maintain/src/rlog.rs:7389`),
  and a two-level merge writes level-1 scratch runs before level 2 writes
  the parts (`rlog.rs:1550`). Compaction uses the writer's row path
  (`crates/ravel-logseg/src/writer.rs:1406-1409`).
- **The part memory target** is a split target of 256 MiB at its floor, not
  a ceiling on resident bytes, derived as the merge memory budget / 8 /
  concurrent merges (`crates/ravel-maintain/src/config.rs:1140-1169`,
  `:1257`).
- **Records.** `CompactionRecord.format_version` is 1, or 2 when
  `superseded_record_key` is set; fields run to 11
  (`proto/ravel/commit.proto:131-152`). `RewriteRecord` is version 1 with
  fields to 11 and supersedes a whole live record of the bucket
  (`commit.proto:303-338`). Both are published by a `CreateIfAbsent` PUT
  (`crates/ravel-maintain/src/publish.rs:306-334`), and a reader refuses an
  unknown record version (`docs/catalog-and-mvcc.md:690-700`).
- **HEAD.** Its version is a function of content: 2 when a part ref carries
  a retired hour, else 1 (`crates/ravel-catalog/src/snapshot_format/head.rs:25-31`).
  ADR-0118 (Accepted, not built) already claims HEAD version 3 for its
  `SnapshotHead` field 14 (`docs/adrs/0118-exact-rollup-tier.md:330-333`).
- **`sys/compat` cannot take a new family today.** `KNOWN_FAMILIES` holds 12
  names (`crates/ravel-catalog/src/compat.rs:105-118`) and no family has
  been added since it was created (`0012b2b1d`). `activate_family` refuses a
  family the record lacks (`compat.rs:612-620`); `compat init` refuses a
  record that differs from what it would write
  (`crates/ravel-maintain/src/compat_init.rs:280`, `:346`); `write_policy`
  answers the family's baseline when the record has no entry
  (`compat.rs:929`, `:955-958`). An older build accepts an unknown family
  name as well formed (`compat.rs:120-128`), and `check_monotone` refuses a
  rewrite that removes an entry or lowers a version (`compat.rs:513-520`).
- **Sweeps.** The unreferenced-part sweep parses every key under `l1/` as a
  part and fails on one that does not parse (`crates/ravel-maintain/src/sweep.rs:3850`).
  The catalog sweep deletes anything under `catalog/<signal>/snap/` and
  `idx/` that HEAD does not name, once older than the protection horizon
  (`docs/catalog-and-mvcc.md:857-875`).
- **Erasure windows are on event time.** A request's optional window is
  `[window_start_ns, window_end_ns)` on event time
  (`proto/ravel/commit.proto:230-236`). The rewrite pass selects a bucket
  when `bucket_may_overlap` holds for the bucket's live event-time bounds,
  and a windowless request overlaps every bucket
  (`crates/ravel-maintain/src/erasure_rewrite.rs:452-469`). `pending_erasure`
  holds every listed `.dreq` whether or not its `.done` exists, and the
  `.dreq` is kept while the superseded-input sweep holds anything its
  rewrites superseded (ADR-4747, `4747-erasure-boundary-for-statistics-bearing-objects.md:176-182`).
  Today's statistics shortcuts refuse tenant-wide while any `.dreq` is
  listed (same lines).
- **A late L0 stays raw for the life of its bucket** and holds a pending
  `.dreq` (ADR-4561 R9 and Consequences, `4561-late-commit-fence.md:118-124`,
  `:242-247`).
- **Memory tests without `unsafe`.** The workspace measures peak live bytes
  with `stats_alloc`'s instrumented allocator in single-test binaries
  (`crates/ravel-logseg/tests/columnar_writer_memory.rs:1-37`).
- **No count shortcut exists for `has_word`.** A `has_word` count scans the
  blocks its blooms keep (`crates/ravel-logseg/src/reader.rs:1030-1080`).

## Decision

### 1. What is built: CI(1/16, 4,096), counts only, logs only

| Part | Decision |
|---|---|
| Unit | One compaction output: the L1 parts that one live `CompactionRecord` or `RewriteRecord` publishes for one (shard, ingest hour) of the logs signal |
| Column and token class | `body`, word tokens of the RLOG tokenizer (decision 2) |
| Vocabulary | Terms with `df x 16 > blocks` over the output's blocks, at most 4,096, chosen by block frequency with ties by term bytes, as measured (`count_index.rs:126-149`). A term the builder did not track from its first occurrence is not eligible (decision 7) |
| Per term | `df`, the output's row total, and per-block row counts as the smaller of a presence bitset plus counts or a dense vector, as measured (`count_index.rs:180-211`) |
| Row sets | None. S1b measured none, and the above-1/16 class alone costs 42.9 % of live bytes as row sets (#5071 comment 7686554221) |
| Signals | Logs only. Alerts and audit RLOG objects get no index |

The row total per term is new against the measured layout. It is one figure
per output, not per object. A reader uses it only when every object of the
output lies wholly inside the statement's window, and then needs the
dictionary entry alone, with no payload read. In every other case the
reader sums per-block counts (decision 9). It adds one varint per term
(predicted: under 20 KB per output at 4,096 terms).

The index is exact for any vocabulary, as ADR-5165 decision 2 argues
(`5165.md:200-210`): every stored count equals the rows of that block whose
body holds the term under the stamped tokenizer, a block is answered by one
path, and a term outside the vocabulary is never answered as zero.

### 2. The tokenizer identifier (ADR-5165 decision 7, decided here)

- **Definition.** `ravel_codec::tokenizer::TOKENIZER_ID`, a struct of two
  parts, beside the tokenizer:
  - `rules: u16`, starting at 1. It moves when any rule of the format
    document's "Tokenizer" section changes: the split, the fold, the dropped
    marks, or the 64-byte truncation.
  - `tables: [u8; 16]`, the first 16 bytes of a blake3 digest over every
    Unicode scalar value `c` of `(c, c.is_alphanumeric(), c.to_lowercase()
    filtered as the tokenizer filters it)`. It is a constant in the source.
- **Pinned by two tests.** `tokenizer_tables_digest_matches_constant`
  recomputes the digest and fails when the toolchain's Unicode answers
  differ from the constant, so a toolchain upgrade that changes a character
  class fails the build until someone moves the identifier on purpose.
  `tokenizer_rules_pin` holds fixed inputs (ASCII, mixed case, Turkish dotted
  capital I, combining marks, CJK, a 65-byte and a 200-byte word, invalid
  UTF-8, empty and NULL) and their token sequences, and fails when output
  changes under the same `rules`.
- **Checked at process start too.** A binary built without the test
  running could carry a stale constant. Each process computes the digest
  once at start, over about 1.1 million scalar values. If it differs from
  the constant, the process builds no index and treats every index as
  `incompatible`, so it scans.
- **Why not the toolchain's Unicode version.** A version moves on upgrades
  that change no answer the tokenizer uses. Each move makes every existing
  index `incompatible`, and this ADR has no rebuild path (decision 8), so
  coverage falls to what is compacted after the move. The digest moves only
  when an answer changes.
- **Stamped and checked.** Every index stores the identifier it was built
  under. A reader whose identifier differs treats the index as
  `incompatible` and scans. It never serves a count built under another
  identifier.
- **Reference answer.** The index counts under the current identifier. A
  bloom scan of an object written under an older identifier can miss rows
  (`docs/log-segment-format.md:1797-1805`). Exactness is judged against the
  per-row match over every block, which is what the census and the
  differential tests compute.

### 3. One container for derived indexes, and its first kind

ADR-5060 asks for one framework before another family (`5060.md:216-218`).
The count index is the first kind of a derived-index container, `didx`. The
`sys/compat` family is the container's, not the kind's.

```
prefix (24 B):   magic "RDX1" | container_version u8 | kind u8 | reserved u16
                 | header_len u32 | dir_len u32 | header_crc32c u32 | dir_crc32c u32
header:          protobuf DerivedIndexHeader (binding, decision 4)
directory:       per section: kind u8, offset u64, len u64, crc32c u32
sections (kind 1, count index):
  OBJECTS        ordered content hashes of the covered objects, with each
                 object's block count (one crc over the section)
  DICT           front-coded dictionary blocks of 128 terms, each a zstd frame
                 with its own crc32c; an entry holds term, df, rows_total,
                 form, payload offset, payload len, payload crc32c
  SPARSE         first term and offset of each DICT block (one crc)
  PAYLOAD        per-term count payloads, each under the crc in its DICT entry
  META           grammar version, rule (divisor, cap), builder budget,
                 builder id (one crc)
trailer (16 B):  prefix_offset u64 | trailer_crc32c u32 | "RDXT"
```

- **Byte order in the object.** The writer stores DICT and PAYLOAD first,
  then OBJECTS, SPARSE and META, then the prefix with the header and the
  directory, then the trailer. `prefix_offset` locates the prefix. A reader
  makes one ranged read of the last 64 KiB. For an output of up to about
  1,700 objects, that read holds the trailer, the prefix, the header, the
  directory, OBJECTS, SPARSE and META. Above that, it makes one more read
  from `prefix_offset` back to the start of OBJECTS. The bound is derived:
  about 36 bytes per object in OBJECTS against 64 KiB less about 3 KB for
  the rest, at 4,096 terms. A server-default full-hour unit has 1,337 to
  1,417 parts (`5060.md:44-45`), under it. This is the bench layout's
  order, whose 4 KiB tail read fetched the sparse index and the metadata
  together (`crates/ravel-bench/src/token_census/count_index.rs:2121-2135`).
- **Checksums on the access path.** Every byte a reader interprets is under
  a crc it checks on the range it fetched: the prefix and header under
  `header_crc32c`, the directory under `dir_crc32c`, each section or frame
  under its own crc, each payload under the crc in its DICT entry, which the
  DICT frame's crc covers. The whole-object blake3 rides in the references
  (decision 5) and is checked only on a whole-object read (erasure
  completion checks, inspectors). A whole-object hash cannot validate a
  partial read (`5060.md:213-215`), and no reader uses it for one.
- **Kind and version.** `container_version` selects the envelope;
  `kind` selects the section grammar; each kind's META carries its own
  grammar version, starting at 1. A reader that does not know the container
  version, the kind, or the grammar version treats the object as
  `incompatible`.
- **Migration path for `.kidx` and `.npost`, not authorized here.** Each can
  become a later kind of the same container under its own ADR. Its binding
  stays the snapshot part's blake3 (ADR-0849 section 1); the header carries
  a `binding_kind` so one container holds both data-object and
  snapshot-part bindings. Each move is a class B change of its own family
  (`kidx`, `npost`): the fold writes the new form once `didx` is active, the
  old envelope (`RKI1`, `RNP1`) is read through the two-version window, and
  a later release drops it by rebuilding from commit records on its first
  fold (ADR-4233 class B). After both move, `kidx` and `npost` stay in
  `KNOWN_FAMILIES` as retired names, because `check_monotone` refuses a
  record rewrite that removes a family (`compat.rs:513-515`).

### 4. Key and binding

- **Key.** `t/<tenant_hash>/<signal>/cidx/<shard>/<ingest_hour>/<input_set_hash16>.<blake3_16>.cidx`.
  A new prefix, a sibling of `l1/` and `c/`. Not a suffix under `l1/`,
  which the unreferenced-part sweep would fail on (`sweep.rs:3850`), and not
  under `catalog/<signal>/idx/`, which the catalog sweep deletes when HEAD
  does not name it (decision 5 explains why HEAD does not). The key is
  derivable from the reference fields, so a reference carries no key
  string.
- **Binding header** (`DerivedIndexHeader`): tenant hash, signal, shard,
  ingest hour, the publishing record's `input_set_hash`, `binding_kind =
  data_objects`, column id, token class, `TOKENIZER_ID`, and the OBJECTS
  section's digest.
- **Validity: a narrowing of ADR-5060 decision 4.** ADR-5060 lets a pack
  stay valid while another served object of the same shard-hour is
  uncovered (`5060.md:250-252`). This ADR is stricter. The index is valid
  for a statement only when all four hold:
  - (a) the set of L1 content hashes the snapshot serves for its (shard,
    ingest hour) equals the set OBJECTS lists
    (`SnapshotEntry.content_hash`, `proto/ravel/catalog.proto`, field 7).
    The comparison runs on the group as resolved, before any window
    pruning, and does not use the snapshot's entry order;
  - (b) the reader supports the container version, kind, grammar version
    and `TOKENIZER_ID`;
  - (c) the header's tenant hash, signal, shard, ingest hour and
    `input_set_hash` equal the reference's and the snapshot's, and the
    OBJECTS section hashes to the header's digest. A mismatch is
    `corrupt`;
  - (d) every range the reader consumes passes its crc.

  A served L1 object the index does not list, or a listed object not
  served, makes it `stale`. The stricter rule is load-bearing in one known
  case. Two live compaction records with disjoint inputs in one bucket both
  serve parts (`docs/catalog-and-mvcc.md:3771-3773`). Under this rule each
  index then goes `stale` and the bucket scans; no per-object argument is
  needed.
- **Ordinals.** A block's ordinal is its position across the objects in
  OBJECTS order, using the block counts in OBJECTS. The block order comes
  from the index, never from the snapshot.

### 5. Carriers: the publishing record, then the folded catalog part

ADR-5060 names the publishing record, then the folded HEAD, as the carriers
(`5060.md:209-212`). This ADR keeps the record and moves the folded
reference from a HEAD field into the `.csnap` part header.

**A recorded deviation.** The approved epic brief says the reference is
carried in "the compaction record and folded HEAD", and ADR-5060 decision 3
lists "a HEAD part field, which raises the HEAD version" among the frozen
boundaries to resolve (`5060.md:223-225`). This ADR resolves that boundary
by not crossing it. The reference reaches the reader through HEAD, which
names the `.csnap` parts, but it is not a HEAD field. The owner decided
this at review (2026-12-16). The reasons, each worked out in the bullets
below:

- HEAD is read by every resolve. A HEAD field grows with outputs, about
  460 KB at 5,760 outputs (derived), on every statement of every signal.
- A HEAD field needs HEAD version 3, which ADR-0118 already claims for its
  field 14 (`docs/adrs/0118-exact-rollup-tier.md:330-333`).
- In the part header the field is additive under the proto-record rule,
  with no `csnap` or HEAD bump, because protection and deletion key on the
  records.

- **`CompactionRecord` field 12, `CountIndexRef count_index`**: kind,
  container version, blake3, size. A record that sets it is
  `format_version` 3. Version 3 means "may carry `superseded_record_key` and
  `count_index`", so a superseding record with an index is also 3.
  - Why a version, not an additive field: an older build that ignores the
    field would not delete the index when its output is superseded, retired
    or erased. Retention and erasure would change, which the additive-field
    rule forbids. An older build refuses a version-3 record instead
    (`docs/catalog-and-mvcc.md:690-700`), which fails closed.
  - A version-3 record without field 12 is refused on decode: the version
    is stamped exactly when the field is set.
- **`RewriteRecord` field 12, same type.** A rewrite that sets it is
  `format_version` 2, for the same reason, and a version-2 rewrite without
  field 12 is refused on decode.
- **Hash domain, supersession and key, keyed on content (normative).** Today
  the code picks the superseding hash domain and the supersession checks by
  `format_version == 2`: `validate_compaction`
  (`crates/ravel-commit/src/record.rs:344-350`) and `seal_divergence`
  (`crates/ravel-catalog/src/seal_divergence.rs:534-538`), among the sites
  that compare with `COMPACTION_SUPERSEDING_FORMAT_VERSION`. Under this ADR
  the rule is:
  - the hash domain, the supersession rule and the record key are decided
    by whether `superseded_record_key` is non-empty, never by
    `format_version`;
  - field 12 is outside every `input_set_hash` preimage, for both record
    types.

  So an index-on v3 record and an index-off v1 record of the same inputs
  share one key, and so do a v3 and a v2 superseding record of the same
  predecessor. Release R changes `validate_compaction`, `seal_divergence`
  and every other site that compares a compaction record's version with 2,
  and the rewrite record's version-1 checks, to follow this rule. Tests:
  `v3_and_v1_records_same_inputs_same_key` and
  `v3_and_v2_superseding_records_same_key`.
- **`.csnap` part header, a new field `repeated CountIndexCatalogRef
  count_indexes`**: shard, ingest hour, `input_set_hash`, kind, container
  version, blake3, size. The fold copies it from the live record of each
  bucket it encodes into the part and carries it with the part when the
  part is not re-encoded.
  - Why this is additive with no `csnap` or HEAD bump: an older fold that
    rebuilds a part without the field leaves the reader to report `missing`
    and scan, so answers are unchanged. Deletion keys on the records, not on
    the catalog (decision 8), so retention, erasure deletion and fencing are
    unchanged. Fewer named references only make ADR-4747's completion check
    easier to meet, and the record-based check of decision 8 still holds.
    In practice an older fold cannot fold a bucket whose record is version
    3, because it refuses the record.
  - Why not a `SnapshotPartRef` field in HEAD (field 10): HEAD is read by
    every resolve, and the reference count grows with outputs. A tenant of
    8 shards with 30 days of hours has 5,760 outputs, about 460 KB of
    references at about 80 bytes each (derived). The `.csnap` parts are
    read by the resolve that needs them. A HEAD field would also need HEAD
    version 3, which ADR-0118 already claims for its field 14.
- **Discovery cost.** The reader finds the index from the part it already
  read. It issues no GET for an output with no reference.

### 6. `sys/compat`: family `didx`, a baseline that writes nothing, activation

- **Family.** `didx` joins `KNOWN_FAMILIES` (13 names). The container's
  writable set in the introducing release is {1}.
- **Regime: a ceiling with no certificate and no rebuild.** It is not class
  B as written, because the fold cannot rebuild an index from commit
  records: a rebuild reads bodies. A writer emits the active container
  version or nothing: with writable {0, 1}, an answer of 0 or a refusal
  means no index. A later release that drops a container version leaves
  every index of that version `incompatible`, so those outputs scan until
  retention or a rewrite replaces them (decision 8). That release's ADR
  states the coverage it gives up. docs/compatibility.md gets a row for this
  regime.
- **Version 0 means "write no index".** `write_policy` answers the baseline
  when the record has no entry, and returns a version only if the caller's
  writable set contains it (`compat.rs:955-960`). Every publisher therefore
  calls it for `didx` with baseline 0 and writable set {0, 1}. An answer of
  0 means "build no index". Any refusal also means no index for that
  output, and the output publishes as it does today. With baseline 0, a
  release that knows `didx` writes nothing until an operator activates it.
  This is the "activated, never just deployed" rule of ADR-5060 decision 3,
  made mechanical. Version 0 is never stored in a record entry, and
  `compat activate` refuses 0 as a target.
- **Adding the entry (amends ADR-4233).** `compat activate didx 1` inserts
  an entry when the record has none, but only for a family the build knows,
  whose baseline is 0, at its first version. `compat init` writes no entry
  for a baseline-0 family, so init's "record differs" check is unchanged for
  existing stores. An older build that rewrites the record for another
  family keeps the unknown entry, because its update edits entries in place
  and `check_monotone` refuses a removal.
- **`rewrite-record` changes regime (an ADR-4233 change).** Today it is
  "Immutable record, single version", and its writer emits the active
  version (`docs/compatibility.md:131`). It becomes a content-versioned
  ceiling, as `compaction-record` is: a rewrite writes version 1 unless it
  carries an index, and version 2 only when it carries one and
  `rewrite-record` is active at 2. Its version-1 reader is not retired. The
  erasure rewrite's record writer in `ravel-maintain`
  (`erasure_rewrite.rs`) changes from "the active version" to "by content".
  docs/compatibility.md's regime table moves the family. Test:
  `rewrite_record_active_2_index_off_writes_v1`.
- **The force-2 re-encode's compat check (an R change).**
  `reencode_compat_run` refuses unless `compaction-record` is active at
  exactly 2 (`crates/ravel-maintain/src/rewrite.rs:1396-1401`;
  `docs/compatibility.md:142-145`). The activation order below raises it to
  3, which would refuse force-2 outright and stop the RLOG format migration
  it exists for (ADR-0066 force 2). Release R changes the check to accept 2
  or 3. The re-encode then emits version 2, or version 3 when it builds an
  index, by content. Its eligibility and its `UpToDate` termination do not
  change (decision 8). Test: `force2_runs_with_compaction_record_active_3`.
- **Activation order.** `compat activate didx 1` refuses unless
  `compaction-record` is active at 3 or more and `rewrite-record` at 2 or
  more. `rewrite-record` 2 itself needs `compaction-record` 3 (see the
  rewrite-record order amendment below). The operator's steps and their
  states:

| Step | Active | What writers emit | What a reader sees |
|---|---|---|---|
| Release R installed on every role | nothing new | v1/v2 records, no index | no references; every output `missing` |
| `compat activate compaction-record 2`, if it is at 1 (activation moves one version at a time) | records may be 2 | still v1: a plain compaction writes 1 by content | unchanged |
| `compat activate compaction-record 3` | records may be 3 | still v1/v2: no record has the field yet | unchanged |
| `compat activate rewrite-record 2` | rewrites may be 2 | still v1 | unchanged |
| `compat activate didx 1` | indexes may be written | v3 records with an index when the writer switch is on (decision 12) | new outputs covered after their fold |

- **Rollback.** Activation cannot be lowered (`compat.rs:507-520`). Rollback
  is two switches inside release R and later:
  - `count_index_reads = off`: every statement scans, no data changes;
  - `count_index_build = off`: new outputs get no index, and their records
    go back to version 1 or 2 by content. Existing indexes stay valid and
    leave with their outputs (decision 8).

- **Binary rollback below release R (owner decision, 2026-12-16).** The
  limit starts earlier than the first version-3 record. It
  starts at `compat activate compaction-record 3`. A build older than R
  cannot write the active version, and it refuses to publish with
  `ActiveVersionNotWritable` (ADR-4233; `docs/compatibility.md:194-198`).
  After the first version-3 record, it also refuses to read that record.
  Activation cannot be lowered, so no step undoes either. The procedure:
  1. Before `compat activate compaction-record 3`, rollback below R is an
     ordinary binary rollback. Nothing R wrote is outside what the older
     build reads.
  2. From that activation on, roll forward only. Turn both switches off
     first, which returns every statement to the scan and stops new
     indexes. Then ship a release at or above R that carries the fix.
  3. The operator guide states this limit before the activation step, and
     `compat activate compaction-record 3` prints it and needs the existing
     role flags.

  This is the cost any record version carries after activation (ADR-4233
  decision 2).

### 7. The builder inside compaction

**Where it runs.** In every publisher of an L1 logs output when `didx` is
active and `count_index_build` is on: compaction, the erasure rewrite, the
force-2 re-encode (`--reencode-compaction-parts`), and `maintain migrate`
when it republishes an output. Each of these writes new parts, and the
index is built from the same encode. No path builds an index for parts it
does not write (decision 8). Nothing on the ingest or acknowledgement path
builds or reads an index. (Since amended for the scatter route and the
writer's block check: see the writer-scope amendment below. The scatter
builder's budget split is in the S3-setup amendment below, and how that budget
reaches the route's sizing is in the scatter-budget amendment below.)

**S1c gates the builder.** S1b's GO does not cover this builder (Context).
S1c measures it in the census, on all six cells, against S1b's bands,
before any writer is wired (decisions 11 and 12). The readers, the protos
and the container do not depend on S1c and proceed in parallel with it.

**One tokenization, counts before dedup.**

- The RLOG writer's row path gains a token sink for the body column. For
  each row it receives the row's body tokens in the order the tokenizer
  emits them, before `recent_keys` and `recent_values` are consulted.
- On a `recent_values` hit the bloom builder does not tokenize. The sink
  then replays the distinct-token list it memoized for that cache slot, so
  the row is still counted once per distinct token. The memo is bounded by
  the cache: 256 slots of values up to 64 bytes, so at most 32 tokens each.
- A row counts once per distinct token, whatever the repeats: a block of
  8,192 rows whose body is `error error` gives `error` a count of 8,192,
  across cache hits (`5060.md:160-162`).
- **Counts follow the bytes that are PUT.** An L1 part can land from either
  of two encodes. The stored-target probe encodes a clone of the part, and
  when it decides to close, its bytes are reused as the closing object
  (`crates/ravel-maintain/src/rlog.rs:6390-6406`; `encode_clone_job`,
  `:7383-7388`; `flush(pre_encoded)`, `:6413-6417`). Otherwise
  `into_encoded` produces the bytes. At server-default part sizes the probe
  path is the common one. (Since amended: a default server runs no probe;
  see the reader-skip and probe-path amendment below.)
  - Every encode of a final part, probe or not, stages its per-block counts
    beside its bytes. (Since amended: a probe stages nothing, and the part
    it closes has its counts read back from its bytes; see the probe
    read-back amendment below.)
  - A probe that decides not to close discards its staging at once
    (`schedule_next_probe` re-probes a growing part), so at most one
    staging per open part is held. (Since amended: a probe opens no
    staging, and one staging is opened per published part; see the probe
    read-back amendment below.)
  - When the part closes, the builder commits the staged counts of the
    encode whose bytes are PUT. (Since amended: for a part a probe closes,
    the committed counts are read back from the probe's bytes, not staged
    by its encode; see the probe read-back amendment below.)
  - Level-1 scratch runs of a two-level merge are not L1 parts and get no
    sink.
  - Test `counts_follow_put_bytes`: one run sets the stored target so low
    that every part closes through the probe-reuse path, one runs with the
    probe off, and one mixes both. Each asserts that every term's index
    count equals the scan of the published parts.
- **Every encoded row counts.** The census counted every row of every block,
  with an empty predicate (`crates/ravel-bench/src/token_census.rs:1465`),
  and the sink does the same. Rows the query path hides are hidden by the
  reader's rules (decision 9), not by the counts.
- **Token blooms off.** The writer stages body tokens only when
  `token_blooms` is on (`crates/ravel-logseg/src/writer.rs:1406-1409`). When
  it is off for an output, the writer still tokenizes each body once for the
  sink. That pass is then the only tokenization of those bodies, and its CPU
  is not shared with a bloom. S5 measures the default, blooms on.

**Algorithm: one pass, exact from first occurrence, bounded by
construction.** The bench builder's second pass is not allowed here
(Context), so the shipping builder is a different algorithm. Its exactness
argument does not depend on the data; its coverage does, and S1c measures
it (decision 11).

1. A table holds, per tracked term, `df`, `rows_total` and its per-block
   counts so far. The term was tracked from its first occurrence in the
   output.
2. A term not in the table is admitted only if the evicted-term filter does
   not hold it. The filter is a bloom of fixed size that receives each term
   the builder evicts. It has no false negatives, so an admitted term has
   not been seen before in this output. A false positive refuses a new term:
   coverage is lost, exactness is not.
3. When the builder's accounted bytes reach its budget, it evicts the
   tracked terms with the lowest block density since admission until it is
   under a low-water mark, and inserts each into the filter. It never
   re-admits a term. Density is `df / max(blocks since first occurrence,
   64)`, ties by term bytes. The floor of 64 blocks keeps a term seen once
   in the current block from outranking an established term: it starts at
   1/64, not 1.
4. At the end of the output it selects CI(1/16, 4,096) among the terms
   still tracked, against the output's total block count.
5. Byte-identical output across two builders is not claimed. Parallel
   workers and their budget shares can change what each one evicts, so it
   changes coverage. Exactness does not depend on it, and decision 8
   handles two builders' different keys. The budget is stamped in META.

**Memory budget.** `count_index_builder_budget_bytes`, default 160 MiB per
concurrent merge. It covers everything the index adds to a compaction: the
tables, the evicted-term filters, the staged counts of open encodes, the
value-cache memo and the encoder. Each evicted-term filter is one fifth of
its builder's share, so 32 MiB at the default with one worker. It is
deducted from the merge memory
budget before the part memory target is derived
(`merge_memory_budget_bytes`, `config.rs:1257`; derivation at `:1313-1340`).
At `--maintain-unit-concurrency` 4 that reserves 640 MiB (derived). Where
the derived part target sits at its 256 MiB floor, the deduction does not
lower the target, so the budget adds to the process's memory there rather
than being taken from the merge's share.

- **The evicted-term filter's error rate.** 32 MiB is 268,435,456 bits. At
  cell A's average of about 25 million distinct terms per output (derived:
  200,909,346 / 8, #5071 comment 7686554221), nearly all evicted, a filter
  with 7 hashes refuses about 0.6 % of new terms (derived). The largest
  output's distinct-term count is not published, and at three times the
  average the rate passes 30 % (derived). With several level-2 workers,
  each filter is a fifth of a smaller share and sees fewer terms. The rate
  per worker is not derived here. A refusal costs coverage only; S1c
  reports refusals per output.

- The bench builder's tracked peak was 133,091,137 B on A's largest output
  (comment 7748510702). That is a figure for a different algorithm, so the
  160 MiB default is predicted, not measured.
- **The test that enforces it.** `count_index_builder_memory_within_budget`,
  a single-test binary in `ravel-maintain` with `stats_alloc`'s instrumented
  allocator, the pattern of `crates/ravel-logseg/tests/columnar_writer_memory.rs`.
  It compacts a fixed corpus twice, index off and on, at the default 160
  MiB budget, through a two-level merge with every part closed by the
  probe. It fails when the peak live bytes of the second run exceed the
  first by more than the budget. That figure includes allocations the
  builder does not account for itself, such as hash-table overhead. The
  corpus has more distinct terms than the budget holds. So that the test
  cannot pass by building nothing, the same run also asserts that the
  record carries field 12, that `count_index_abandoned` is 0, that
  evictions are above 0, and that filter refusals are reported. A variant
  runs with more than one level-2 worker, so per-worker shares are what is
  measured.
- A unit test in the builder asserts that its accounted bytes never pass
  its share after any block.
- The default is gated three ways: this test on every pull request, S1c's
  tracked peak per output, and S5's resident-bytes row, which has a STOP
  band (decision 11).

**Two-level merges and parallel encodes.** Level 2 runs several range
workers at once (`Level2Tasks`, `rlog.rs:4342`, `:4723`). Each worker runs
its own builder over the parts it writes, with an equal share of the
budget. No worker waits for another, and no reorder buffer holds one
worker's counts for another.

- **Ordinals across workers.** OBJECTS is written in `part_index` order,
  and each worker's parts form a contiguous run of that order. A worker's
  local block numbers are placed at the ordinal offset where its first
  part sits in OBJECTS. `counts_follow_put_bytes` runs with more than one
  worker.
- **Merging.** At the end of the output the worker builders merge. A term
  is emitted only if every worker either tracked it from its first
  occurrence in that worker's parts, or never saw it: it is in neither that
  worker's table nor its evicted-term filter. In that case the term's count
  in that worker's blocks is zero, exactly. The CI rule is then applied to
  the merged counts.
- **When a share fills.** Staged counts of an open encode cannot be
  evicted. If they leave a worker's builder no room after eviction, the
  builder abandons the index for the whole output. The record is published
  without field 12, at version 1 or 2 by content, and the compaction counts
  `count_index_abandoned`. Compaction is not blocked, and the output scans.
  Test: `staging_overflow_abandons_index`, which forces overflow and asserts
  that the record has no index and that the compaction completes.
- **Abandonment is a coverage risk, and S1c measures it.** Staging holds a
  whole part's per-block (term, count) pairs before they are admitted. On
  cell A's CLI parts, about 437 blocks per object (derived: 122,241 / 280),
  at up to about 3,000 distinct keys per block (ADR-5060 rejected
  alternatives), that is up to about 1.3 million pairs per part, roughly 30
  to 100 MB with term bytes (derived, order of magnitude). With 4 workers, a
  share leaves 32 MiB after its filter. So large parts may abandon most
  outputs. That answer is exact but has no coverage. S1c gates the
  abandonment rate (decision 11). If it misses, the registered change is
  how staging is held: token hashes instead of term bytes, or closing a
  part early when its staging reaches a cap.

**Crash and competition.** The index is written before the record, by a
`CreateIfAbsent` PUT, like the parts. A crash before the record leaves an
unreferenced index (decision 8). Two builders that compact the same inputs
race on the record's `CreateIfAbsent`. Their indexes may differ (item 5),
so they may have two keys. The record names one, and the other is
unreferenced.

- Field 12 is outside the `input_set_hash` preimage of both records, so two
  builders of one bucket still compute one record key. Otherwise two
  budgets would give two live records for one bucket, which the publish
  protocol treats as an invariant breach
  (`crates/ravel-maintain/src/publish.rs:1-6`).
- The loser of the race verifies the winner's parts and converges, as
  today (`publish.rs:1-6`). It checks that the index the winner names
  exists, does not compare it with its own, and leaves its own index, if
  the key differs, to the unreferenced sweep.

### 8. Lifecycle

The index lives and dies with the output that publishes it. Its protection
and deletion key on the publishing record, as the L1 parts' do, and not on
the catalog. (Since amended for the order the erasure and force-2 builders
land in: see the writer-scope amendment below.)

| Event | What happens to the index | Rule it follows |
|---|---|---|
| Crash before the record is published | Unreferenced. Deleted by the unreferenced-part sweep, extended to list `cidx/`: a record or retention tombstone exists for the bucket, no record names the key, and the key is older than `grace + max_compaction_lifetime`. Test: `crash_before_record_sweeps_orphan_index` | the `l1/` part rule (`docs/deletion-and-gc.md:190`) |
| Competing builders of one bucket | The record's `CreateIfAbsent` picks one winner (decision 7). If both wrote one key, the winner names it. Otherwise the loser's key is unreferenced and goes by the row above. Test: `competing_builders_one_record` | the `l1/` part rule |
| Record published, not yet folded | Named by the record; protected as its parts are | record reference |
| Folded | Also named by the `.csnap` part header; the reader can find it | decision 5 |
| Output superseded by a later compaction, a force-2 re-encode, migrate or an erasure rewrite | Each of these writes new parts and a new index, under its own record's `input_set_hash16`, so the superseding record never names the old key. The superseded-input sweep deletes the old index with the superseded record's parts, past the protection horizon. The existing ADR-0020 blocker, which skips what the live snapshot names (`crates/ravel-maintain/src/sweep.rs:1335-1337`), is extended to the index references in the live part headers. A header reference whose (shard, ingest hour) is listed in that part's `retired_hours` (`SnapshotPartRef` field 9) is not a reference, the rule resolve applies to entries. The gate is shared with retention (`crates/ravel-maintain/src/reachability.rs:1-9`), so without this exclusion a carried part would keep a retired hour's index past retention. Test: `supersession_deletes_index` | the parts' supersession rule |
| Retention tombstone for the bucket | Retention LISTs `cidx/<shard>/<ingest_hour>/` and deletes every key there, named by a record or not. The bucket's LIST-verified emptiness check, made before the tombstone is deleted (`docs/deletion-and-gc.md:191`), includes that prefix, so no orphan outlives the tombstone. Tests: `retention_deletes_index`, `retention_deletes_index_under_retired_hours`, and `retention_crash_between_record_and_index_delete`, which crashes after the record's delete and before the index's, then reruns retention and asserts the prefix LIST is empty | ADR-0019 retention |
| Legal hold | Deletes of the index go in the same delete batches the hold gate checks. Test: `legal_hold_blocks_index_delete` | `docs/deletion-and-gc.md:43-51` |
| Erasure rewrite | The rewrite builds a new index for its output in the same pass, and its record names it. The old index is a carrier of erased data (ADR-5165 decision 8) and leaves with the superseded parts, as in the supersession row | ADR-4747, amended below |
| Tenant offboarding | No tenant purge exists. Deprovisioning is not implemented, and ADR-0019 deferred offboarding (`docs/adrs/0066-format-migration-machinery.md:50`). A tenant's data leaves by retention and erasure, and both cover `cidx/` (the rows above) | ADR-0019, ADR-4747 |

Every row above uses a rule that exists today for the output's parts,
extended to one more key. No row needs a new deletion rule. That holds
because every path that names an index also writes new parts under a new
record. No record names parts that another live record names.

**Encryption.** The dictionary holds body tokens in plain bytes. The store's
KMS routing sends every `t/<hash>/` key through the tenant's key
(`crates/ravel-object-store/src/kms_routing.rs:118-139`), so the index is
encrypted under the tenant's active key epoch as the parts are.
`verify-custody` does not check it today: it walks commit records and lists
`l0/` (`services/ravel-cli/src/maintain.rs:3717-3800`). Step 6 adds a
`cidx/` walk to it (decision 12). Tests: `cidx_put_uses_tenant_key` and
`verify_custody_checks_cidx_epoch`.

**Erasure completion and deletion bounds (amend ADR-4747).**

- **Rule 1 gains no clause.** The fold writes a part's index references
  from the same live records as its entries. A HEAD that names no entry of
  an object the request's rewrites superseded therefore names no reference
  to the superseded record's index. Rule 1's existing entry check covers
  it. Test: `refold_drops_superseded_index_ref`, which pins that coupling.
  Completion does not wait for physical deletion (ADR-4747 rule 2,
  `4747-erasure-boundary-for-statistics-bearing-objects.md:308-310`).
- **Two rows join decision (e)'s table.**
  - A count index named by a superseded record goes by the superseded-input
    sweep, with the record's parts, under row 1's bound: `.done` +
    `protection_horizon` + up to two full sweeps.
  - An unreferenced count index goes by the extended unreferenced-part
    rule. That rule needs a record or a tombstone in the bucket, and it
    reaches interior hours only on the full pass, every
    `DEFAULT_INTERIOR_REVERIFY_NS`, 6 h (`crates/ravel-maintain/src/config.rs:1937`;
    head and tail hours run per tick). Its bound is
    `max(T_write + grace + max_compaction_lifetime, T_first_record) + S_full`,
    where `S_full` is the full-pass interval: about 25 h + 6 h = 31 h after
    the write at the defaults (derived: `DEFAULT_GRACE_NS` 24 h, `:1842`;
    `DEFAULT_MAX_COMPACTION_LIFETIME_NS` 1 h, `:1118`).
- **Why the unreferenced row matters.** A loser of a builder race, or a
  crash before the record over pre-erasure inputs, carries erased rows and
  no record names it. Its write time precedes the rewrite that erases those
  rows, so its bound ends at most about 31 h after that write. That is no
  later than row 1's bound for the superseded index, which counts from
  `.done`, when `protection_horizon + 2 * S_full >= grace +
  max_compaction_lifetime + S_full`. At the defaults that is about 37 h
  against about 31 h (derived: `protection_horizon` is
  `max_query_duration` 1 h + `grace` 24 h + `clock_skew_allowance` 5 min,
  about 25 h, `config.rs:1094`, `:1842`, `:1847`, `:1859-1860`; plus
  2 x 6 h), so it holds. Whether either bound fits the
  deployment's erasure deadline is ADR-4747's question, and this ADR does
  not change it.
- Test: `done_needs_refold_not_index_delete`. It asserts that `.done` is
  written once the refold drops the superseded entries and their index
  reference, while the old index object still exists. That pins both the
  entry coupling and ADR-4747 rule 2.

**Why the index is a carrier.** The old index's counts minus the rebuilt
index's give, per frequent token, the number of erased rows that held it
(`5165.md:555-559`).

**Convergence and rebuild (answers #944 and #858).**

- The index is a derived object that the fold cannot rebuild, so it does
  not converge by fold cadence; #944's premise is right for it. It
  converges by retention, and by those rewrites of its output that run
  anyway: an erasure rewrite of the bucket, and a force-2 re-encode or
  migrate run for format reasons.
- **The writer covers new compactions.** Outputs compacted before `didx`
  activation have no index and scan.
- **This ADR has no rebuild path.** The existing force-2 re-encode cannot
  be one:
  - it returns `UpToDate` unless a part is below the current segment
    version (`crates/ravel-maintain/src/rewrite.rs:1468-1474`, module doc
    `:59-63`), and every output written by R or later is current;
  - it refuses any bucket with a rewrite record (`RewritePresent`,
    `rewrite.rs:1589-1590`);
  - `UpToDate` is the termination condition of the `migrate` walk, so
    making a missing or corrupt index a reason to re-encode would change
    when the walk ends.

  Force-2 keeps its eligibility and termination unchanged. When it runs
  for its own reason with the writer on, it builds an index (decision 6
  lets it run with `compaction-record` at 3). Test:
  `force2_reencode_builds_index_when_it_runs`.
- **What that costs.** An output compacted before activation, an output
  whose index is `missing` or `corrupt`, and every output after a
  `TOKENIZER_ID` or grammar change stay uncovered. They scan until
  retention replaces them or an erasure rewrite touches their bucket. After
  a tokenizer move, coverage falls to the hours compacted since the move
  and returns to full after one retention period (derived). Answers stay
  exact throughout: an uncovered output scans, and it never gets a count
  from an index it cannot validate. A rebuild path needs its own ADR
  (decision 14).
- **Owner decision (2026-12-16).** This coverage loss is accepted. The ADR
  for rebuild and index-only repack is on the backlog, to follow S3.
- A tenant gains coverage hour by hour from activation, and full coverage
  of its retention window after one retention period (derived).

**Not in this ADR: an index-only repack.** ADR-5060 decision 3 says
`repack` rebuilds the index from the parts alone (`5060.md:201-204`).
Building it that way is possible. Publishing it is the problem, because the
record that would name it is immutable. The cheaper path is a superseding
record that names the live record's parts byte for byte, plus a new index.
It needs a new rule on every delete path: an object that the live record of
its bucket names is not deleted. Today's superseded-input sweep skips only
what the live snapshot names (`sweep.rs:1335-1337`). That rule touches every
sweep, so it gets its own ADR together with the repack, an index-only
backfill and any index-driven rebuild (decision 14).

### 9. The reader

**Eligible shape.** `SELECT count(*) FROM logs WHERE has_word(body, w)`,
alone or ANDed with a range on `ts`, where `tokens(w)` yields exactly one
token. The window the reader applies is the intersection of the
statement's `ts` range and the request's own window, which the SQL API
takes beside the statement (#5022 comment 7655864516 used one).

- **"Wholly inside" uses the pushed-down predicate's exact bounds.**
  `BETWEEN` is closed, `<` is open, and so on. An object or block is wholly
  inside when its `[min_event_ts_ns, max_event_ts_ns]` satisfies both
  bounds as written.
- **Validity runs on the unpruned group.** An object outside the window
  still counts in decision 4's set comparison and contributes no rows. If
  validity ran on the pruned set, every partly-outside output would go
  `stale`.

The SQL handler's existing path (`services/ravel-server/src/sql.rs:226` to
`SqlExecutor`) plans it; no other endpoint is added.

| Shape | Served from the index? | What happens |
|---|---|---|
| One-token word, alone | yes, for covered outputs | rows_total per covered output |
| One-token word with a `ts` range, every object of the output wholly inside | yes | rows_total for the output |
| One-token word with a `ts` range, some object of the output not wholly inside | yes, for covered blocks wholly inside the window | rows_total is not used. Objects wholly outside add nothing. For each object wholly inside, the reader sums the per-block counts over that object's ordinal range, taken from OBJECTS' block counts (one payload read). For an object that straddles an edge, its SKIP_IDX level 0 (a tail read, no body page) gives block time bounds: blocks wholly inside use per-block counts, edge blocks are scanned. If SKIP_IDX's block count differs from the one OBJECTS gives for that object, the output is `corrupt` and scans |
| Word that folds or truncates to one token (`ERROR`, `error!`, a 70-byte word) | yes | the query token is what `tokens(w)` yields, as `PhraseMatcher` uses (`phrase.rs:33-37`) |
| Several tokens (`'failed order'`, a phrase) | no | scan; per-token counts cannot answer adjacency |
| Empty word | no | scan, as today; it matches every row, invalid UTF-8 included |
| AND, OR, NOT, minimum-should-match | no | scan; counts per term cannot answer a combination |
| GROUP BY, TopK, other predicates, `severity_text` | no | scan |

Counts only cannot answer a combination or a phrase, so ADR-5060 decision
4's last bullet takes its second branch for every such shape
(`5060.md:270-272`): verify against bodies, which today's scan does.

**One partition, decided after every range is validated.**

1. Resolve the snapshot once: served objects, late L0, retired hours,
   listed `.dreq` requests.
2. Group the served L1 entries by (shard, ingest hour). For each group, take
   the reference from the header of a `.csnap` part that holds an entry of
   the group. The fold copies a reference into every part that holds an
   entry of its group, so discovery does not depend on a group sitting in
   one part. Two different references for one group are `overlapping`,
   whether two parts carry them or one part header carries both.
3. For each referenced index, read the tail (since amended: only for an
   output with a served object the window does not exclude; see the
   reader-skip and probe-path amendment below), which holds the trailer, the
   prefix, the header, the directory, OBJECTS, SPARSE and META for an
   output of up to about 1,700 objects (decision 3; above that, one more
   read from `prefix_offset`), then the DICT block for the query token,
   then the payloads the window needs, checking each range's crc. META carries the count-index
   grammar version, so decision 4 (b) is checked from it before any DICT
   block or payload is read.
4. Only then decide each output's path, once:

| Outcome | Reason counted | Path |
|---|---|---|
| No reference | `missing` | scan |
| Any range fails its crc, a GET fails, the object is absent, or the header's tenant, signal, shard, hour, `input_set_hash` or OBJECTS digest disagrees (decision 4 (c)) | `corrupt` (absent counts as `missing`) | scan |
| OBJECTS differs from the served L1 objects of the group | `stale` | scan |
| Two references claim one served object | `overlapping`, for both | scan; counts are never summed over one object |
| Container version, kind, grammar or `TOKENIZER_ID` unsupported | `incompatible` | scan |
| Valid, the token is not in the vocabulary | `unindexed` | scan |
| Valid and holds the token, a listed `.dreq` overlaps the output | `erasure_pending` | verify: the index picks blocks with a non-zero count, bodies of those blocks are read, pending predicates filter rows |
| Valid, holds the token, no overlapping `.dreq` | none | counts from the index, no body page |

5. Late L0, token-resolved segments and unfolded objects are uncovered by
   construction and scanned. The scan of every uncovered object runs once,
   through the existing scan, restricted to those objects and edge blocks.
6. The answer is the sum of index rows and scan rows. No block contributes
   to both.

Once step 4 has decided, no output changes path. A failure in step 5 is a
scan failure and fails the statement as a scan failure does today.

**Pending erasure, narrowed to the rewrite's own selection.** An output is
refused the shortcut when any listed `.dreq` satisfies `bucket_may_overlap`
for the output's live event-time bounds
(`crates/ravel-maintain/src/erasure_rewrite.rs:452-469`). A windowless
request refuses every output. This is the selection the rewrite uses to
decide which buckets it must erase, so an output it does not select has no
row the request can remove. ADR-5060 and ADR-5165 say "every shard-hour its
window overlaps"; the window is on event time, so this ADR states the rule
on event-time bounds. Today's `.cstat` and stamp shortcuts refuse
tenant-wide (Context); this index does not.

**Why no erasure epoch is needed (ADR-0849 section 5).** ADR-0849 requires
every pack that answers a COUNT to carry a persistent, strictly increasing
erasure epoch. It warns that a rule keyed on listed `.dreq` objects breaks
once a `.dreq` is reaped
(`docs/adrs/0849-snapshot-bound-index-plane.md:517-543`). This index answers
COUNT without an epoch. Content binding does the epoch's job:

1. Between the erasure's acknowledgement and its rewrite, the `.dreq` is
   listed, so every overlapping output takes the verify path.
2. An index built before the rewrite lists the pre-rewrite parts' content
   hashes. It is valid only while the snapshot serves exactly those parts
   (decision 4).
3. The `.dreq` is kept while the superseded-input sweep holds anything its
   rewrites superseded, including an input the live HEAD still names
   (`4747-erasure-boundary-for-statistics-bearing-objects.md:176-182`).
   By the time it is reaped, no snapshot within the protection horizon
   serves the pre-rewrite parts, so the old index can only be `stale`.

The `.dreq` rule covers the window before the rewrite, and the content
binding covers every time after. ADR-0849's amendment records this. Test:
`stale_index_rejected_after_dreq_reaped`: rewrite, fold, reap the `.dreq`,
then the old index fails as `stale`, and the answer equals the scan.

**Any other row filter disables the shortcut.** The shortcut is planned only
when the scan of that object would apply exactly the statement's `has_word`
and window. If the scan plan for a covered object carries any other row
filter, now or in a later change, the object takes the verify path. A test
pins this by adding a filter and checking that the shortcut is refused.

**Fallback reasons** are reported in the statement's `stats` block and as a
counter labelled by reason, beside the existing scan figures.

**Cost of the index read.** Measured on A: 21 GETs, 108,784 bytes, 0.104 s
cold for 8 outputs (comment 7748510702). That probe read a tail of up to
4 KiB holding the sparse index and the metadata, then a DICT block and a
payload (`count_index.rs:2121-2149`), so its figures already include a META
read. Against it, this layout predicts:

- **GETs.** One tail read, one DICT block and, only when per-block counts
  are needed, one payload: 2 GETs per output for a whole-output count and 3
  otherwise, so at most the measured 21 for 8 outputs. An output over about
  1,700 objects adds one GET (predicted).
- **Bytes.** The tail grows from up to 4 KiB to up to 64 KiB, and the read
  stops at the object's start for a smaller object. Per output it adds
  OBJECTS, about 36 bytes per covered object, plus a header, a directory
  and the crcs, a few hundred bytes. META adds no read, and its bytes were
  already in the measured figure. On A2, about 322 objects per output
  (derived: 2,580 / 8), that is about 12 KB per output and 0.1 MB for 8
  outputs, on top of the measured 108,784 bytes (derived). The two figures
  come from different cells: the 108,784 bytes were measured on cell A, and
  the object count is cell A2's. No cold read was run on A2.
- **Payload reads.** Row totals remove the payload read for an output that
  lies wholly inside the window (predicted).

### 10. Worked query

One output `O` for (shard 0, hour `H`), published by compaction record `R`
with parts `P1` (blocks `b0`, `b1`) and `P2` (block `b2`), and index `K`
listing `[blake3(P1), blake3(P2)]`, vocabulary holding `error`. Rows whose
body holds `error`: `r1`, `r2` in `b0`, `r3` in `b2`. `K` stores `b0: 2`,
`b2: 1`, `rows_total = 3`.

A commit `C` landed after the late-commit cutoff and before the fold's seal,
so the folded snapshot serves its L0 object `L` beside `O`. `L` holds one
matching row, `r4`. An erasure request `E` is listed; its window overlaps
`O`'s event-time bounds; it matches `r2` and not `r4`. `E` cannot complete
while the late `L` sits in `H` (ADR-4561 R9), so it stays pending in every
variant. The correct answer is `r1`, `r3`, `r4`: **3**.

```mermaid
flowchart TB
  S["resolve once: HEAD, .csnap parts; serves P1 P2 L; .dreq E listed"] --> G["group L1 entries by shard-hour: O = P1 P2"]
  G --> RD["read K's tail: header, OBJECTS, SPARSE, META; check the grammar version; read the DICT block for 'error'; check each crc"]
  RD --> PT{"partition once"}
  PT -->|"K valid, holds 'error', E overlaps O"| V["erasure_pending: verify path"]
  PT -->|"L is late L0"| U["uncovered by construction: scan L"]
  V --> B["K: b0 count 2, b1 count 0, b2 count 1; read bodies of b0 and b2 only"]
  B --> M["match 'error': r1 r2 r3; E's predicate drops r2: 2"]
  U --> M2["tail, bloom, body of L: r4: 1"]
  M --> SUM["3"]
  M2 --> SUM
```

| Variant | Snapshot serves | Path for `O` | Reads for `O` | Rows |
|---|---|---|---|---|
| As above | `P1`, `P2`, `L` | `erasure_pending`, verified via `K` | `K`: 3 ranged GETs (the tail with header, OBJECTS, SPARSE and META; the DICT block; the payload, which picks the blocks); bodies of `b0`, `b2` | 2 + 1 = **3** |
| `K` deleted | `P1`, `P2`, `L` | `missing`; bloom scan; `E` filters `r2` | tails and blooms; parts under the plan bound are read whole (`5165.md:145-149`) | 2 + 1 = **3** |
| `K`'s DICT block fails its crc | `P1`, `P2`, `L` | `corrupt`; scan | as `missing`, plus the failed range | **3** |
| A second index also lists `P1` | `P1`, `P2`, `L` | `overlapping` for both; scan | as `missing` | **3** |
| `E`'s rewrite `W` published, not yet folded | still `P1`, `P2`, `L` | as the first row | as the first row | **3** |
| Folded after `W`, which wrote `P1'`, `P2'` (no `r2`) and index `K'` | `P1'`, `P2'`, `L`; the part header names `K'`; `K` names a superseded record | `K'` valid; `E` still listed, so `erasure_pending`, verified via `K'` | `K'` reads; bodies of the blocks holding `r1`, `r3` | 2 + 1 = **3** |
| Fault: the part header names `K` while the entries serve `P1'`, `P2'` | `P1'`, `P2'`, `L` | `stale`: `K` lists `blake3(P1)`, which is not served; scan | as `missing` | **3** |
| `K` valid, `error` not in its vocabulary | `P1`, `P2`, `L` | `unindexed`; scan | as `missing` | **3** |
| Counter-example, different data: no `.dreq` listed | `P1`, `P2`, `L` | covered; `rows_total` | `K` only: no body page of `O` | 3 + 1 = 4, correct for that data |

The late row `r4` is counted once in every variant, because no index lists
`L`. The worst case for `O` costs what today's scan costs. The best case
reads no body page of `O`.

Lifecycle of `K` in the same story:

```mermaid
stateDiagram-v2
  [*] --> Written: CreateIfAbsent PUT during compaction
  Written --> Orphan: crash or lost race before R
  Orphan --> [*]: unreferenced-part sweep past grace + max_compaction_lifetime
  Written --> Named: R published (version 3)
  Named --> Folded: fold copies the ref into the .csnap part header
  Folded --> Superseded: rewrite W, force-2 or migrate supersedes R
  Folded --> Retired: retention tombstone for H
  Superseded --> [*]: superseded-input sweep past the protection horizon, hold permitting
  Retired --> [*]: retention delete, hold permitting
```

### 11. Go/no-go rules, pre-registered

Three gates, each read per cell or per run and never averaged. A figure
that is missing or reported twice fails its run. `count_index_build`
defaults to off and stays off unless S1c, S3 and S5 are all GO, read
without the Q07 and rare-indicator rows of S3, which report but do not
gate (owner decision, below). A result
between GO and STOP is neither: the owner registers one change on #5255
before a rerun. On STOP the default stays off, the evidence goes on epic
#5060, and the writer is not enabled anywhere but test fixtures. (S3 and
S5 since amended for the scatter route: see the writer-scope amendment
below.)

**S1c: the shipping builder in the census (report-only, `ravel-bench`).**
The census runs the shipping one-pass builder, fed by the RLOG writer's row
path, on the six S1b cells at the default budget, against S1b's bands, and
compares it with the unbounded census. For each cell it uses that geometry's
production level-2 worker count and production part-closing path, with the
stored-target probe and its reuse, and records both in the cell's stamps. An
abandoned output counts as not indexed in every coverage row. S1c is the gate S1b could not be
for this builder (Context). No writer is wired before it is GO, and the
readers, protos and container proceed in parallel with it (decision 12).
A2, C2 and D2 close parts on the stored-target probe, which a server at its
defaults never runs; three default-server cells, A3, C3 and D3, replace
them as the server-part cells (default-server cells amendment below).
The census's order row is read by the seed-order amendment below.

| Figure | GO band | STOP band | Source |
|---|---|---|---|
| Exactness: indexed terms against the unbounded census; `error` and `payment` sums against their totals | 0 mismatches; 93,638,388 and 2,066,686 | any difference | comment 7748510702; comment 7753702930 |
| `error`: outputs indexed | A at least 5 of 8; A2 8 of 8 (the bench builder's figures); fewer is between | none | comment 7748510702; comment 7753545746 |
| ci_share per cell | at most 2.0 % | above 4.0 % | `5165.md:364` |
| Tracked peak per output | at most the budget, 160 MiB | above the budget (a bug in the accounting) | predicted |
| Build CPU over the same writer encode without the sink, µs/row, median of 5 | at most 2.5 | above 4 | `5060.md:169-170` |
| Terms evicted and terms refused by the filter, per output | reported, no band | none | predicted |
| `count_index_abandoned`: outputs abandoned, per cell | 0 in every cell | any on A2, C2 or D2 (server part sizes; A3, C3 and D3 since the default-server cells amendment); on A, C1 or D1 any abandonment is between | predicted |
| Peak staged bytes per open encode, per cell | reported, no band | none | predicted |

**S3: SearchBench, all 92 statements.**

- Tenant: the 1B SearchBench corpus loaded fresh into an empty bucket
  (never seeded by copy, `5060.md:343`), compacted with `didx` active and
  `count_index_build` on, fully folded. **Compaction method (owner
  decision, 2026-12-16): a server at its default settings.** Not the
  CLI with `--max-l1-part-bytes 5500000`, which is how A2 was compacted
  (comment 7742628245). The server is how production compacts, and S3
  measures what production would serve. The expected part size is 5.42 to
  5.54 MB, as the def4 runs measured (`5060.md:43-46`). (Since amended: the
  load, the boxes and the part-size expectation are replaced by the S3-setup
  amendment below.) The load and its
  expected rows, objects and part-size range are registered on #5255 before
  it starts.
- State stamps before the first round and after the last: objects, L0
  objects (expected 0), live bytes, pending erasure (expected 0), fold
  watermark, outputs with an index (expected all), outputs indexing `error`.
- Box: m8gd.4xlarge with S3 in the same region, the build SHA stamped, at a
  path that names the SHA.
- Cold round: server restart, page-cache drop and `--cache-max-bytes 0
  --decoded-cache-max-bytes 0` before each statement, as #5022 comment
  7655864516 did. Warm round: the same statement again with caches at their
  defaults.
- At least 5 cold and 5 warm rounds of all 92 statements. The 26
  unsupported statements must return the same refusal in every round.
- Reference: the same tenant and build with `count_index_reads = off`,
  every statement, full results compared row by row.
- Every timing target governs a median over the rounds named. With 5
  samples, no tail percentile is inferred; the maximum is reported with no
  band.

| Figure | Statistic | GO band | STOP band | Source |
|---|---|---|---|---|
| Wrong answers, every statement and round, against the forced-scan reference | count | 0 | 1 or more | predicted |
| Timeouts of the 66 supported statements: the driver's `curl --max-time` firing, `RAVEL_SB_CURL_MAX_TIME`, default 3600 s (`benchmarks/searchbench/ravel/lib.sh:182`), with the value used registered on #5255 before the run | count over all rounds | 0 | 1 or more | predicted |
| Body-page reads of blocks wholly inside the window in covered outputs, for eligible counts (Q01; Q02 and Q30 where covered). Edge-block reads of Q30, which decision 9 scans by design, are reported in a separate figure with no band | count from `stats` | 0 | 1 or more | predicted |
| Q01 cold wall | median of the cold rounds | under 1.0 s | above 1.5 s | predicted 0.3 to 0.7 s on this geometry: up to 0.46 s of fixed time before the first body page, which holds resolve and planning (`5165.md:69-70`), plus the index read, 0.104 s for 8 outputs on A (comment 7748510702), plus OBJECTS, the header and META, which ride in the tail read (decision 9, "Cost of the index read": at most 2 GETs per output for Q01, and about 0.1 MB more for 8 outputs on A2, both predicted) |
| Q07 (OR of four words) cold wall | median of the cold rounds | under 3.0 s | none set | predicted miss: counts cannot answer an overlapping OR (decision 9), so Q07 runs the scan with the index on or off; 11.47 s cold before #5064 and #5147 (#5022 comment 7655864516) |
| Rare-indicator statement cold wall | median of the cold rounds | under 0.5 s | none set | predicted miss: a rare token is outside a 1/16 vocabulary by construction, so the bloom scan serves it. No statement in `benchmarks/searchbench/ravel/queries.sql` is tagged as the indicator. Its supported `freq=lo` statements are Q02 (`payment`, one term), Q05 (AND of 8 words) and Q12 (an 8-word phrase), at `queries.sql:28`, `:34`, `:48`; Q35, Q38 and Q45 are unsupported. It is the one of the three with the lowest match count on the 1B tenant, measured by a census dry run and registered on #5255 before S3 (owner decision, below) |
| Index GETs by statements that are not eligible | count from `stats` | 0 | 1 or more | predicted |
| Cold wall of each statement that is not eligible, against the reference | median of the cold rounds | within 10 % or 0.1 s, whichever is larger | none; outside is between | predicted |

The Q07 and rare-indicator rows are the epic's targets and are registered
here as the approved epic brief requires. Nothing this ADR builds serves
either, so their predicted miss says nothing about the index. **Owner decision
(2026-12-16): a miss on either row does not keep the writer's default
off.** Both are still measured and reported in every S3 run.

**The rare-indicator statement (owner decision, 2026-12-16).** Among Q02,
Q05 and Q12, it is the one with the lowest match count on the 1B tenant. A
census dry run measures the three counts, and the choice is registered on
#5255 before S3 starts. A miss goes
to epic #5060 with the mechanism each needs: scan work under ADR-5060
decision 2 for Q07, and an indicator index under its own ADR.

**Mid-frequency terms are reported as scanned.** Under 1/16, a term that
appears in more than a few blocks of an output but in no more than 1/16 of
them is `unindexed` there and scans. S3 reports this per statement as
fallback reasons, with the outputs, blocks and body bytes scanned. Q02 is
the registered case. On A2, `payment` was indexed in 1 of 8 outputs, and
1,681,957 rows and 644,822,562 body bytes were scanned (measured, #5165
comment 7753702930). S3 reports the same figures for its own tenant. They
have no band, because 1/16 is the decided threshold (decision 13).

**S5: compaction cost with the index on.**

| Figure | Statistic | GO band | STOP band | Source |
|---|---|---|---|---|
| Build CPU, paired compactions of the same inputs, index off then on, same build and box | median of 5, process CPU difference per row | at most 2.5 µs/row | above 4 µs/row | `5060.md:169-170` |
| I1 keep-up (ADR-5060 decision 9) with the index on, run after an index-off I1 on the same box | pass or fail | the index-off run passes and the index-on run passes | the index-off run passes and the index-on run fails | `5060.md:392-399` |
| ci_share of the S3 tenant, from the written index sizes | one figure | at most 2.0 % | above 4.0 % | `5165.md:364` |
| Peak resident bytes of the index-on I1 run over the index-off run | one figure | at most budget x concurrent merges | above 2 x budget x concurrent merges; between the two is investigated before any default changes | predicted |

If the index-off I1 run fails, S5 is void, not a miss, and the result goes
to #3853, which owns keep-up. The memory budget itself is gated by the test
in decision 7 on every pull request, not by S5.

### 12. Delivery order: readers and protection before any writer

ADR-5060's ordering rule (`5060.md:231-233`) and #855 apply.

Steps 1 and 2 run in parallel. Step 4 waits on both, and on an S1c GO.
(Steps 4 to 6 since amended: see the writer-scope amendment below, and the
S3-setup amendment below for the flip's force-2 and scatter conditions.)

1. **The builder track, no format.** The tokenizer identifier and its two
   tests. The one-pass builder as a library with its memory test. S1c in
   the census on all six cells. A writer is not wired until S1c is GO.
2. **Release R, readers and protection, in parallel with step 1.** The
   container codec with its fuzz target; the record fields and the readers
   of record versions 3 and 2; the content-keyed hash-domain rule of
   decision 5, at `validate_compaction`, `seal_divergence` and every other
   site that compares a record version with 2; the `.csnap` header field;
   the `didx` family, baseline 0 and the activation change; the
   `rewrite-record` regime change and its writer; `reencode_compat_run`
   accepting `compaction-record` at 2 or 3; the sweep, retention, hold and
   erasure-completion rules of decision 8, each an existing part rule
   extended to the `cidx/` key, with retired hours excluded; the `cidx/` walk
   in `verify-custody` (moved to step 6 by the writer-scope amendment); the
   tokenizer digest check at process start; the
   reader of decision 9; inspectors. Writers exist only as test fixtures.
3. **Mixed-version tests in R**, before activation is possible:
   - `previous_release_refuses_v3_compaction_record`: the previous
     release's image meets a version-3 record, refuses it with its typed
     error and writes nothing (the boundary-lane pattern of ADR-4233
     decision 7);
   - `previous_release_keeps_didx_compat_entry`: an older build activates
     another family and the `didx` entry survives;
   - `old_part_without_field_reads_missing`: a part an older fold wrote
     gives `missing`, and the answer equals the scan;
   - `new_sweeper_old_records`: on a bucket of version 1 and 2 records the
     new sweeper deletes exactly what the old one did;
   - `unknown_grammar_is_incompatible`: an index of a higher grammar version
     gives `incompatible`.
4. **Writer wiring**, in R or later, behind both `didx` activation and
   `count_index_build`, in the four publishers of decision 7. Activation
   happens only after every role runs R, which `compat activate`'s role
   flags record.
5. **S3 and S5** on a build with the writer wired.
6. **Default flip** in its own pull request that cites the S1c, S3 and S5
   results.

Named acceptance tests, each in the task that lands its code:

- `count_before_dedup_8192_identical_bodies` (8,192 `error error` bodies,
  with value-cache hits, count 8,192);
- `counts_follow_put_bytes` (decision 7: every part closed through the
  probe-reuse path, then none, then a mix; every count equals the scan of
  the published parts);
- `staging_overflow_abandons_index` (decision 7);
- `v3_and_v1_records_same_inputs_same_key`,
  `v3_and_v2_superseding_records_same_key`,
  `rewrite_record_active_2_index_off_writes_v1` and
  `force2_runs_with_compaction_record_active_3` (decisions 5 and 6);
- `builder_exact_against_unbounded_census` (property test over random
  corpora, with eviction forced by a small budget);
- `count_index_builder_memory_within_budget` (decision 7);
- `cidx_each_range_validates` (a flipped byte in each section, frame and
  payload gives `corrupt`, never a count) and a `cidx_decode` fuzz target;
- `has_word_count_parity` (zero matches, repeated terms, mixed case,
  Unicode folds, a 65-byte and a 200-byte word, invalid UTF-8 rows, NULL
  bodies, an empty word, a two-token word: the shortcut answer equals the
  scan, and the last three take the scan);
- `windowed_count_parity`: one output whose objects lie inside, straddle
  and lie outside a `ts` window, with `BETWEEN` and with half-open bounds;
  the answer equals the scan, `rows_total` is not used, and the outside
  objects do not make the index `stale`;
- `crash_before_record_sweeps_orphan_index`,
  `competing_builders_one_record`, `supersession_deletes_index`,
  `retention_deletes_index`, `retention_deletes_index_under_retired_hours`,
  `retention_crash_between_record_and_index_delete`,
  `legal_hold_blocks_index_delete`, `erasure_rewrite_rebuilds_index`,
  `refold_drops_superseded_index_ref`,
  `done_needs_refold_not_index_delete` (decision 8);
- `cidx_put_uses_tenant_key`, `verify_custody_checks_cidx_epoch` and
  `force2_reencode_builds_index_when_it_runs` (a force-2 run that is
  eligible for its own reason, with the writer on, publishes a version-3
  record whose index counts equal the scan) (decision 8);
- `shortcut_refused_under_overlapping_dreq`,
  `windowless_dreq_refuses_every_output` and
  `stale_index_rejected_after_dreq_reaped`;
- `header_field_mismatch_is_corrupt` and
  `tokenizer_digest_mismatch_at_start_disables_index` (decisions 2 and 4);
- `other_row_filter_disables_shortcut`;
- `worked_query_variants`: every row of decision 10's table as one
  differential test;
- `q01_zero_body_pages_through_sql_handler`: `POST /api/v1/sql` on a fully
  covered fixture returns the forced-scan answer with zero body pages in
  `stats`;
- `rollback_switches_restore_scan`: with `count_index_reads = off` every
  answer equals the scan and no index GET is issued.

### 13. The cap question

- **Measured.** At CLI part sizes on the 1B corpus (cell A) `error` is
  unindexed in 3 of 8 outputs: 825 blocks, 9,987,779 body bytes, 7,468 rows
  (comment 7748510702). Two of the 3 fail the 1/16 test. The 4,096 cap
  leaves out the third: step 2 indexed `error` in 6 outputs and the capped
  run in 5 (ADR-5165 memory reading amendment). At 5.5 MB parts (A2) no
  output reaches the cap and `error` is indexed in all 8 (comment
  7753545746).
- **What Q01 reads on A with this index.** The index (measured: 21 GETs,
  108,784 bytes, 0.104 s), plus the tail sections of the 3 unindexed
  outputs, plus the body pages of the blocks their blooms keep: at least
  9,987,779 bytes, more with false positives. The tail bytes of those 3
  outputs are not measured; the tenant's tails total 0.452 GB (#5022 comment
  7655864516). No Q01 time on A is predicted here.
- **Decision.** CI(1/16, 4,096) stays as measured. The Q01 under 1 s target
  is predicted on the server-default geometry only, where `error` is fully
  covered, and S3 tests it there. A tenant compacted into large outputs can
  have a frequent term capped out, or under 1/16 in some outputs, and then
  pays the scan for those outputs.
- **Not decided here.** Raising the cap. No cap above 4,096 was measured;
  figure 13 measured thresholds 1/64 and 1/256, not caps (comment
  7753545746). A change needs its own measurement and an amendment.

**The threshold (ADR-5165 decision 8 leaves it here).**

- **Measured.** On A2, ci_share is 0.223 % at 1/16, 0.362 % at 1/64 and
  0.368 % at 1/256 (comment 7753545746). Coverage at 1/64 and 1/256 is not
  in the result comments.
- **What 1/16 gives up.** On A2, `payment` (Q02) is indexed in 1 of 8
  outputs. 384,729 rows come from the index, and 1,681,957 rows and
  644,822,562 body bytes are scanned, from 2,702 blocks in the other 7
  outputs (measured, #5165 comment 7753702930). That is about 386 blocks
  per output (derived: 2,702 / 7). At 5.5 MB parts a fallback reads objects
  whole (`5165.md:145-149`), so Q02 gains little on that geometry. Whether
  those outputs would pass 1/64 depends on their block counts, which are
  not published.
- **Decision (owner, 2026-12-16).** 1/16, as measured end to end.
  Mid-frequency terms such as `payment` are scanned where they fall under
  1/16, and S3 reports them as scanned, by outputs, blocks and body bytes
  (decision 11). S1c reports the shipping builder's coverage at 1/64 as
  information. A different threshold needs its own ADR (decision 14).
- **The carrier.** Figure 12, the per-object variant that was to decide
  the carrier (`5165.md:403`), is not in the result comments. The default
  of one object per output stands.

### 14. What this ADR authorizes, and what needs its own ADR

Authorized, in decision 12's order: the tokenizer identifier; the `didx`
container with the count-index kind; the `cidx/` key prefix; `CompactionRecord`
version 3 and `RewriteRecord` version 2 with field 12; the `.csnap` part
header field; the `didx` family and the ADR-4233 change to add it; the
one-pass builder in the four publishers that write new parts (compaction,
the erasure rewrite, and the force-2 re-encode and migrate when they run
for their own reasons); the changes to record validation, `seal_divergence`,
`reencode_compat_run`, the `rewrite-record` writer and `verify-custody`
that decisions 5, 6 and 8 name; the reader for the
shape of decision 9; the lifecycle rules, each an existing part rule
extended to the `cidx/` key; S1c, S3 and S5.

Each of these needs its own ADR:

- an index-only repack: a superseding record that names the live record's
  parts byte for byte, plus a new index;
- an index-only backfill of outputs compacted before activation, by that
  repack or any other path that does not rewrite parts;
- the delete-path rule both would need: no delete path removes an object
  that the live record of its bucket names;
- any rebuild of an index for a live output: a new force-2 eligibility arm
  for a missing, corrupt or incompatible index, with its own termination
  rule and attempt cap kept apart from the format-floor walk, or another
  path, and how it treats buckets with a rewrite record;
- moving `.kidx` and `.npost` into the container;
- a different cap or threshold;
- row sets, and any count shortcut for AND, OR, NOT, phrases, GROUP BY or
  TopK;
- regex, LIKE and prefix pruning from the index;
- an index for rare tokens or extracted indicators;
- a per-object carrier;
- a count index on any column but `body`, or for alerts and audit;
- references in HEAD itself.

### The format-change procedure, answered

- **Migration classes (ADR-0066 decision 4).**
  - The `.cidx` object: derived, but the fold cannot rebuild it. It
    converges as class A does, by retention and by rewrites of its output
    (decision 8). The convergence plan is decision 8's: coverage grows from
    activation. This ADR has no rebuild path: an output without a valid
    index scans until retention or a rewrite run for another reason
    replaces it.
  - `CompactionRecord` and `RewriteRecord` fields: class C, immutable
    records, a content-versioned higher version exactly when the field is
    set (the `ProvisioningRecord` format_version 4 pattern).
  - The `.csnap` part header field: class B, additive under the proto-record
    rule with no version bump (decision 5 gives the argument).
  - The tokenizer identifier: a value inside the index header, not a
    format of its own.
- **Versions.** `didx` container version 1 and count-index grammar version
  1; `CompactionRecord` version 3; `RewriteRecord` version 2; no HEAD,
  `csnap`, RLOG or commit-record change. Constants are single-sourced:
  `ravel_codec::didx::CONTAINER_VERSIONS`, `COUNT_INDEX_KIND`,
  `COUNT_INDEX_GRAMMAR_VERSION`, `ravel_codec::tokenizer::TOKENIZER_ID`,
  `ravel_commit::record::COMPACTION_COUNT_INDEX_FORMAT_VERSION`,
  `ravel_commit::erasure::REWRITE_COUNT_INDEX_FORMAT_VERSION`. Each gets a
  row in docs/compatibility.md's inventory in the change that adds it.
- **Regime and dual reader.** From the ADR-4233 baseline on. Release R ships
  the reader and the writer for `didx` 1, `compaction-record` {1, 2, 3} and
  `rewrite-record` {1, 2}; its writers emit the old versions until the
  activations of decision 6. Every producer reads its version from the
  policy: compaction, the erasure rewrite, migrate and the force-2
  re-encode. No reader is retired by this ADR.
- **Checksum coverage.** Decision 3: every interpreted byte is under a crc
  checked on its own range; the blake3 in the references covers whole reads;
  the record PUT's crc32c is an upload checksum that no reader checks on
  GET (`crates/ravel-maintain/src/publish.rs:333-334`), so it is not the
  protection. The protection is this: a corrupted blake3, size or key
  field in a record or a part-header reference gives `missing` or
  `corrupt`, or fails decision 4's header checks, and never a count.
- **Fuzz and property tests.** A `cidx_decode` fuzz target over arbitrary
  bytes (no panic, a typed error, never a count from a corrupt range);
  truncation at every section boundary; a payload whose decoded length
  disagrees with `df` or the block count; unsorted or duplicate dictionary
  terms; an OBJECTS count over the limit refused before allocation. The
  record decoders' property tests cover versions 1 to 3 and 1 to 2. Seed
  files are checked in where proptest writes them.
- **Inspectors.** `ravel-cli inspect cidx <key>` prints the prefix, header,
  binding, `TOKENIZER_ID`, rule, budget, term count and the top terms by
  `df`; the record and catalog inspectors print the new fields.
  docs/guides/inspecting-data.md changes in the same task.
- **Changelog.** The fragment names logs as the only signal that carries
  the index, and says alerts and audit carry none
  (`scripts/guards/check-format-bump-release-note.sh`).

## Rejected alternatives

| Alternative | Reason it lost |
|---|---|
| Ship the bench builder: two passes, decoding and tokenizing twice | ADR-5060 decision 3 requires one tokenization pass shared with the blooms (`5060.md:201-204`). The bench's CPU figure subtracts both passes' tokenize, so its real cost in compaction is not measured |
| Two passes over a local spill of each block's token counts | The spill holds every term of the output, about the size of the full index's postings and counts, 7.58 % of live bytes on the 1B tenant (derived: 5.63 + 1.95, #5071 comment 7686554221), on local disk of a disposable process. Not measured |
| Seed the vocabulary from the previous hour's index | The index would depend on another object's history, so two builders of one output could write different bytes for reasons other than the budget. Not measured |
| References in HEAD (`SnapshotPartRef` field 10) | HEAD is read on every resolve and the references grow with outputs, about 460 KB for 5,760 outputs (derived). It needs HEAD version 3, which ADR-0118 claims |
| Key under `catalog/<signal>/idx/` | The catalog sweep deletes what HEAD does not name past the horizon (`docs/catalog-and-mvcc.md:857-865`), so protection before the fold would rest on fold cadence |
| Key as a suffix under `l1/` | The unreferenced-part sweep fails on a key it cannot parse as a part (`sweep.rs:3850`) |
| Record fields with no version bump | An older build would ignore the reference and would not delete the index on supersession, retention or erasure. That changes retention and erasure, which the additive-field rule forbids |
| A family per kind (`cidx`) | ADR-5060 asks for one framework before another family (`5060.md:216-218`). With a per-kind family, `.kidx` and `.npost` would each need one too |
| Counts as a section inside each RLOG object | Per-object routing and an RLOG version bump (ADR-5060 rejected alternatives, `5060.md:416`). Figure 12, the per-object size, is not in the result comments |
| Refuse the shortcut tenant-wide under any `.dreq`, as `.cstat` does | One erasure would turn off the index for the whole tenant until its `.dreq` is swept. The rewrite's own selection (`bucket_may_overlap`) is exact for which outputs a request can change |
| The toolchain's Unicode version as part of the identifier | It moves on upgrades that change no answer the tokenizer uses, and each move leaves every index `incompatible` until retention or an unrelated rewrite replaces it |
| Row sets for the frequent terms | 42.9 % of live bytes for the above-1/16 class alone (#5071 comment 7686554221) |
| Raise the cap now so that `error` is indexed in more outputs on A | No cap above 4,096 was measured. Figure 13 measured thresholds, not caps. The cap accounts for only 1 of the 3 outputs where `error` is unindexed on A; the other 2 fail the 1/16 test (ADR-5165 memory reading amendment) |
| A new record kind that names an index for an existing output | Another key family and record kind. An index-only backfill is left to its own ADR (decision 14) |
| An index-only repack and backfill in this ADR: a superseding record that names the live record's parts byte for byte, plus a new index | It needs a new rule on every delete path, that no object its bucket's live record names is deleted. Today's superseded-input sweep skips only what the live snapshot names (`crates/ravel-maintain/src/sweep.rs:1335-1337`). A rule that touches every sweep is a durability change of its own, so it moves to its own ADR with the repack. This ADR ships the writer for new compactions and no rebuild path |
| Answer a term missing from the vocabulary as zero | Wrong for every term outside the vocabulary; on A it would drop 7,468 rows of `error` (comment 7748510702) |

## Other ADRs and documents this decision changes

| ADR or document | Changed by decision | Change |
|---|---|---|
| ADR-0849 | 3, 4, 5, 9 | A fourth carrier: the publishing record. Binding to data-object content hashes. The derived-index container. Section 5's erasure epoch: this index answers COUNT without one, and decision 9 gives the content-binding argument that replaces it for a data-object-bound index. Dated amendment |
| ADR-4233 | 6 | A family with baseline 0 writes nothing; `compat activate` inserts the entry of a known baseline-0 family at its first version; `init` writes no such entry; `didx` activation requires `compaction-record` at 3 and `rewrite-record` at 2. A regime row for a ceiling with no rebuild. `rewrite-record` moves from "Immutable record, single version" to a content-versioned ceiling. Force-2 runs with `compaction-record` at 2 or 3. Dated amendment |
| ADR-4747 | 8 | No change to rule 1: the entry check covers the index reference, because the fold derives references from the same live records as entries, and rule 2 stands. Decision (e) gains two rows. The index joins the carrier inventory. Dated amendment |
| ADR-5060 | 4, 5, 8, 9 | Decision 4's validity is narrowed: an unlisted served object of the group makes the index `stale`. The folded reference moves from a HEAD part field to the `.csnap` part header. The erasure refusal is stated on event-time overlap. Decision 3's `repack` is not provided: this ADR has no rebuild path, and an index-only repack needs its own ADR. Dated amendment |
| ADR-5165 | none | Decision 8's open items are resolved here; a pointer in its index row in `docs/adrs/README.md` |
| ADR-0118 | none | No change. HEAD version 3 stays its claim; this ADR takes no HEAD version |
| `docs/log-segment-format.md`, "Tokenizer" | 2 | A rule or table change moves `TOKENIZER_ID`, makes every count index `incompatible` until retention or an unrelated rewrite replaces it. Updated by the implementing task |
| `docs/catalog-and-mvcc.md` | 4, 5 | The `cidx/` prefix, the record fields and versions, the `.csnap` header field. Updated by the implementing task |
| `docs/deletion-and-gc.md` | 8 | The index under the unreferenced-part, supersession and retention rules. Updated by the implementing task |
| `docs/compatibility.md` | 6 | The `didx` family, the regime row, the inventory rows. Updated by the implementing task |
| `docs/guides/operations/maintenance.md` | 6 | The activation steps and the binary-rollback limit. Updated by the implementing task |
| `docs/guides/inspecting-data.md` | procedure | `inspect cidx`. Updated by the implementing task |
| README.md | 9 | The count shortcut and the shapes it serves. Updated by the task that flips the default |
| `docs/adrs/README.md` | none | The index row for this ADR and a pointer in ADR-5165's row, in the change that adds this ADR |

## Consequences

- If S1c, S3 and S5 pass, a plain word count over folded, indexed outputs
  reads no body page: Q01 on the server-default geometry, Q02 and Q30 where
  covered. Every other statement is unchanged, and the S3 rules check that
  it is.
- **Q01 under 1 s is predicted on one geometry.** On CLI-sized outputs the
  cap can leave `error` to the scan in some outputs (decision 13). On a live
  tenant the newest hours are L0 or unfolded and scan. Outputs under an
  overlapping `.dreq` take the verify path, and a late L0 keeps a `.dreq`
  pending for the life of its bucket (ADR-4561 R9), so such an output stays
  on the verify path that long.
- **Q07 and the rare indicator are not served.** The epic's targets for
  them need other mechanisms. S3 reports both, and a miss does not keep the
  writer default off (decision 11; owner decision).
- **Mid-frequency terms scan.** Under 1/16, `payment` on A2 is indexed in
  1 of 8 outputs, with 644,822,562 body bytes scanned (#5165 comment
  7753702930). S3 reports such terms as scanned (decision 13).
- **Coverage starts at activation, and nothing rebuilds it.** The writer
  covers new compactions. An existing output gains an index only if an
  erasure rewrite, or a force-2 or migrate run for its own reasons, rewrites
  it. A tokenizer or grammar change leaves every older index `incompatible`
  until retention replaces it. Every such output scans, at today's cost,
  and its answer stays exact. The owner accepted this loss on 2026-12-16;
  repack, backfill and rebuild wait for their own ADR, on the backlog after
  S3.
- **No new deletion rule.** Every lifecycle event uses an existing part
  rule extended to the `cidx/` key (decision 8).
- **A new carrier of erased data.** The erasure rewrite rebuilds the index
  in the same pass. `.done` waits for the refold, as it does today, and not
  for the old index's deletion. The old index is deleted within decision
  (e)'s bound (decision 8).
- **Compaction pays.** Up to 160 MiB per concurrent merge, deducted from
  the part memory target's budget, and the CPU S5 measures. Index bytes:
  0.223 % of live bytes on A2 (comment 7753545746).
- **Rollback is two switches, not a binary downgrade,** once
  `compaction-record` is active at 3 (decision 6). Before that activation,
  a binary rollback below release R is ordinary.
- **#849, #855, #858 and #944.** #855: the record names the index before any
  fold can, and protection keys on the record, so no HEAD or catalog
  reference is needed before the first write. #858: this ADR has no
  backfill path, so #858 stays open for the follow-up ADR. #944:
  this object converges by retention and rewrite, not by fold. #849 stays
  open for the snapshot-bound kinds.
- A failed gate stops this branch only. The evidence, the fallback and what
  would justify revisiting go on epic #5060.

## Amendment (2026-12-17): rewrite-record 2 needs compaction-record 3

<!-- amendment-applies: sections="6. `sys/compat`: family `didx`, a baseline that writes nothing, activation" pointer="rewrite-record order amendment" -->

Decision 6 says binary rollback below release R stays ordinary until
`compat activate compaction-record 3`. As first built, that was not true:
`rewrite-record` 2 could be activated before `compaction-record` 3. A build
older than R writes only `rewrite-record` 1 and takes the family as a
written one, so after that activation a rolled-back build refuses every
erasure rewrite with `ActiveVersionNotWritable`. No data is lost, but
erasure stops until the newer build returns.

`compat activate rewrite-record 2` therefore refuses with
`PrerequisiteNotActive` unless `compaction-record` is active at 3 or more,
checked inside the same compare-and-swap as the write, as the `didx` check
is. The rollback limit then starts at `compaction-record` 3, as decision 6
states, and the operator order in decision 6's table is the only order the
code accepts. Tests: `rewrite_record_2_needs_compaction_record_3` and
`activate_family_checks_order_inside_cas` (#5270).

## Amendment (2026-12-17): S1c's default-server cells A3, C3 and D3

<!-- amendment-applies: sections="11. Go/no-go rules, pre-registered" pointer="default-server cells amendment" -->
<!-- amendment-supersedes: phrase="any on A2, C2 or D2" pointer="default-server cells amendment" -->

Decision 11 runs S1c on each geometry's production part-closing path. A2, C2
and D2 run at the census's `--server-parts`, the 5,500,000-byte stored cap
`ravel-cli` compacted A2 at ("How A2 was compacted"). That cap sits below the
memory target, so every part closes on the stored-target probe. A server at
its default flags sets the stored target equal to its memory target
(`ResolvedL1PartMemoryTarget::apply_to`), so its parts close on the memory
target and no probe runs. It also derives that target from its own memory
budget shared over `--maintain-unit-concurrency` (4) merges, where
`ravel-cli` derives it for one merge. A2, C2 and D2 therefore measure the
CLI at a server-sized cap, not a default server (issue #5263).

S1c adds three cells (default-server cells amendment): A3, C3 and D3 run
A2's, C2's and D2's tenants and expectations at `--default-server-parts`.
A3, C3 and D3 replace A2, C2 and D2 as decision 11's server-part cells, and
A2, C2 and D2 stay runnable as a measurement of an operator-set stored cap
that gates nothing.

The geometry derives what a ravel-server started with default flags and
the count-index writer on derives, through the server's own functions:

- Its memory budget, from a `HostProfile` whose cores, `MemTotal`,
  `MemAvailable`, own resident set and cgroup limit are the
  `--server-host-*` flags, each the census host's own reading when not
  given. On the figures an n2d-standard-8 server logged at startup
  (2026-12-17) it gives the logged 30,266,130,432-byte budget and the
  logged writer-off target of 274,727,936 bytes.
- Its part target with the writer on: decision 7's deduction of 4 x 160 MiB
  from the merge memory budget, then the same derivation. On that host this
  is the 256 MiB floor, and the stored target equals it.
- Each output's admission grant: the unit concurrency, resident ceiling
  and core share the server's admission gives a unit of that output's
  inputs planned while the server ingests, alone. On that host a
  117,000,000-row unit is held on the 3-core share for the scatter route
  (`share_route`, a unit concurrency of 1), and the compactor derives W1
  and W2 on that grant.

Two settings diverge from that server and are stamped. The scatter route
stays off (`scatter_route=off_divergent_from_server`), because it builds no
index: a default server sends a unit that fails the geometry check to the
route first and reports `NOT_BUILT_SCATTER` for it, so for such a unit the
census measures a merge that server would not run. And each output runs
alone, with no other unit's grant held. On A3, C3 and D3 any abandoned
output is STOP, the STOP that A2, C2 and D2 carried before this
amendment, and one more row is gated:

| Figure | GO band | STOP band | Source |
|---|---|---|---|
| `part_closing`, A3, C3 and D3: per output, published parts closed on the memory target, on the stored-target probe, and at the end of a range or input, each read back from the part | no published part closed on a probe | any probe-closed published part, or no output | predicted |

The row counts published parts only. The merge tracker's memory-target
count also counts level-1 scratch runs closing at their run target, so the
census reads each published part's close from the part and refuses a run
whose counts disagree with the tracker's. A single-level output, like a
two-level one, is cut into ranges at 2,500,000 records, and each range
closes the part it holds open at its end.

## Amendment (2026-12-17): probes stage nothing; a probe-closed part is read back

<!-- amendment-applies: sections="7. The builder inside compaction" pointer="probe read-back amendment" -->

Decision 7 had every encode of a final part stage its counts, the
stored-target probe included, and a probe that did not close the part drop
its staging. On the S1c census with a 5.5 MB stored cap, that staging added
43.9 and 75.6 microseconds of CPU per row on two LogHub tenants (2,443 and
1,264 probe encodes per compaction), against 0.77 and 1.84 on the same
tenants with no probe encodes (#5263 comment 7821059471). Decision 11's
STOP band for build CPU is above 4 microseconds per row.

What changes, under "Counts follow the bytes that are PUT":

- A stored-target probe encodes with no sink and stages nothing.
- When a probe's bytes close the part, those bytes are still the published
  object, with no second encode. Its counts are staged by reading the bytes
  back: each block in order, decoding `ts`, `stream_ref` and `body` only,
  one block at a time, and handing each row's body tokens to the same
  staging the writer's sink fills. A row still counts once per distinct
  token. Test `read_back_counts_follow_probe_closed_parts`, on clustered
  inputs whose parts the writer re-sorts by key, with one part closed by
  its first probe and others after several, asserts that every term's count
  in every block equals the scan of the published parts.
- The read-back stages exactly what the writer's sink stages for the same
  rows: the same tokenizer over each body's stored bytes, and a row with no
  token for a body that is empty or not UTF-8, as the writer's byte path
  gives. The writer stores a missing body as an empty one. With the writer
  as the oracle, test `read_back_is_the_writer_on_probe_closed_parts`
  re-encodes each probe-closed part's records through the writer's sink,
  checks the bytes are the probe's, and asserts equal rows and term counts
  in every block; `read_back_stages_what_the_writer_sink_stages` does the
  same for empty, non-UTF-8 and multi-byte bodies and words past the token
  cap, on the row and columnar write paths, with token blooms on and off.
- A read-back that fails to decode the part's own bytes abandons the
  output's index; the part is still published, and one warning names the
  bucket, the output's input-set hash, the part index and the error. Test
  `a_read_back_decode_error_warns_once_and_publishes`.
- A part closed by a memory-target close, and the trailing part, stage
  during the encode that produces their bytes, as before. Level-1 runs get
  no sink, as before.
- One staging is opened per published part. Test
  `probes_stage_nothing_and_closing_probes_are_not_reencoded` asserts, on
  a fixture with 27 probes over 5 parts, that `count_index_stagings` is the
  part count and `count_index_published_encodes` is the probes plus one per
  part no probe closed.

Why read the bytes back instead of staging from the part's buffered
records: the writer re-sorts a part by the output's clustering and cuts its
blocks on an estimated byte size as well as a record count, inside the RLOG
writer. The compactor cannot tell which records a block holds without
re-implementing both, and a copy that drifted would put counts in the wrong
blocks. The bytes that are PUT say it exactly.

What it costs instead: a probe-closed part's bodies are tokenized twice,
once by the probe's token bloom and once on read-back, and its body column
is decompressed once more. That replaces one staging per probe with one
read-back per probe-closed part. Its CPU is predicted, not measured: at
most 2.5 microseconds per row of added build CPU on the probe-closed
cells, to be measured by the S1c rerun pre-registered on #5263. Decision
11's STOP line for build CPU is above 4 microseconds per row. "One
tokenization" in decision 7 holds for parts closed by their own encode
only.

Memory: before the read-back decodes a block, it reserves from the
builder's share an upper bound on what decoding and holding that block
takes, computed from the object's directories alone: the block's row count
from SKIP_IDX and the uncompressed lengths in PAGE_DIR of the pages of the
three columns it decodes, each page counted twice (its decompressed buffer
and the decoded payload), each dictionary page, a row group's (tag 12) and a
block's own (tag 7) alike, at 4 bytes per page byte (the decompressed page,
the entries' own copies, and the decoded dictionary's raw bytes and text
copy) plus 64 bytes per entry (an entry's `Vec` header, its UTF-8 slot while
the dictionary is built and its two offsets, 48 bytes, with margin), the
entries counted as the decoders' cap `MAX_DICT_ENTRIES` (65,536) or the
page's bytes, whichever is smaller, since every entry takes at least one
page byte, 72 bytes per row, 8 bytes per row of the largest block read back so far (the
reader keeps its surviving-rows list's capacity across blocks) and a fixed
slot term. The reader frees a decoded block only
inside the next decode, so the reservation is raised to the next block's
bound before that decode, lowered to it once the block's rows are staged,
and released when the read-back ends. A block whose bound does not fit abandons the index with
`StagingOverflow` before it is decoded (test
`a_read_back_block_that_cannot_fit_is_refused_before_it_is_decoded`); the
compaction still publishes the part
(`a_read_back_block_too_large_for_the_share_abandons_and_publishes`). The
read-back decodes through the reader's columnar exit, which rebuilds no
record, so a stream's resource and scope bytes are not copied into each
row. Test `read_back_memory_stays_within_each_block_bound` measures each
block's decode and staging with nothing charged and asserts it peaks within
the bound reserved for that block, on bodies stored plain, through a row
group dictionary and through a block's own dictionary, and through a row
group dictionary of more than 2 MiB and one at the entry cap with
four-byte entries. A row group dictionary page of 2.1 MiB is read back and
indexed within one of four level-2 workers' 40 MiB shares
(`a_large_row_group_dictionary_reads_back_within_a_level2_share`), where
40 bytes per page byte reserved 85 MiB; test
`a_small_block_after_a_large_one_keeps_the_survivor_peak_reserved` pins the
survivor term after a larger block. The reader's decoded
directories are not charged. A read-back reserves no value-cache memo,
since no writer runs. The probe's encoded object stays in the run
tracker's probe term until the read-back ends (asserted in
`read_back_counts_follow_probe_closed_parts`).

## Amendment (2026-12-18): the reader skips outputs outside the window; a default server runs no probe

<!-- amendment-applies: sections="7. The builder inside compaction|9. The reader" pointer="reader-skip and probe-path amendment" -->

Two statements above no longer match the code.

**Decision 9, step 3.** The reader does not read the tail of every
referenced index. A resolve names every ingest hour from the window's start
to now, so a narrow window far in the past would otherwise read one index
per later output and spend the statement's request limit on hours that
cannot match. An output is read only when the snapshot serves it a level-1
object that the window does not exclude, by the same disjointness test the
scan list uses (inverted bounds are never disjoint). An output skipped this
way adds nothing to the covered count, the scan list or the verify list, and
gets no outcome report. A late L0 segment of its hour belongs to no output
and still reaches the scan list. A forced level-1 segment of its hour that
the window does not exclude keeps the output in the statement, so its index
is read. Tests: `outputs_outside_the_window_are_not_read`,
`forced_segment_in_the_window_keeps_its_output`, `zero_segments` and
`out_of_window_outputs_do_not_spend_the_request_limit` (#5315).

**Decision 7, the probe path.** At a server's default flags the stored-size
target equals the derived memory target, so the memory target closes every
part and no stored-target probe runs
(`derived_defaults_run_zero_probes_and_close_on_the_memory_target`). The
probe path runs only when an operator sets a stored cap below the memory
target. S1c's cells A2, C2 and D2 measured that operator-set cap, which is
why the default-server cells amendment above adds A3, C3 and D3.

## Amendment (2026-12-19): S1c's order row on loader-stamped cells (seed-order amendment)

<!-- amendment-applies: sections="11. Go/no-go rules, pre-registered" pointer="seed-order amendment" -->

The census rebuilds each output's inputs by cutting its rows in ingest
order: observed time, or event time for a row with no observed time
(`ts_fallback_rows`). Its order row counts, per output, the rows keyed
outside the output's ingest hour and the fallback rows. It reads GO when
both are at most 1 per mille of the output's rows
(`S1C_ORDER_MAX_PER_MILLE`) and between above that. It cannot read STOP.

`ravel-cli load` writes the corpus timestamp into both the event-time and
the observed-time column (`services/ravel-cli/src/load/columnar.rs`), so on
a tenant it loaded every row is keyed outside the hour the load ran in. The
first S1c run measured exactly that on A, C1, C2, D1 and D2 (#5263). On
those cells the row is saturated: it shows the loader's stamp, not whether
ingest order differs from an event-time cut.

So on a cell where every output reads `out_of_hour_rows` equal to its
`rows` and `ts_fallback_rows` 0, exactly, the order row reports and does
not gate, and the cell is GO only when every other `ci_decide` line reads
GO. Any other figure, a partial count included, keeps the cell between and
is investigated before a rerun. Cells are never pooled.

The census does not apply this reading. On such a cell it still prints
`ci_decide s1c.order EXPERIMENTAL` and `s1c_decide EXPERIMENTAL`. The
reading is done by hand: the result comment quotes every `s1c_output`
line's `ts_fallback_rows`, `out_of_hour_rows` and `rows` and every other
`ci_decide` line, and states the cell's reading under this amendment next
to the tool's own.

This is the owner's one change before the rerun (decision 11), registered
on #5255, with the predictions on #5263.

An S1c GO read this way covers the builder on parts cut in event-time
order. It makes no claim about real ingest order, where input order moves
the merge's row prediction and so which route a unit takes, and the scatter
route builds no index. S3's tenant is loaded the same way. S5's I1 run
gates the build's cost under real ingest; no gate reads index coverage
there.

## Amendment (2026-12-19): the writer's scope (writer-scope amendment)

<!-- amendment-applies: sections="7. The builder inside compaction|8. Lifecycle|11. Go/no-go rules, pre-registered|12. Delivery order: readers and protection before any writer" pointer="writer-scope amendment" -->

Owner decisions taken before the writer (#5268) is wired.

**Decision 7, the scatter route.** Compaction's scatter route builds no
index: S1c ran with the route off, so no gate covers a builder there. Its
output is published without field 12, at the record version its content
needs, and reported as not built with reason `scatter`
(`count_index::NOT_BUILT_SCATTER`). Turning `count_index_build` on adds no
routing rule and takes no unit off the route (since amended: with the scatter builder on it can; see the scatter-budget amendment below). Queries read such an output as
`missing` and scan it, so the answer is unchanged and only coverage is lost.
A scatter builder is wired only after its own census cell, with the route on
and a tenant ingested in real order, reads GO on decision 11's S1c rows.

**Decision 7, the writer's block check.** The reader compares the block
counts an index lists only for the objects a statement opens. The writer
therefore checks every part before it commits the part's staging: it reads
SKIP_IDX level 0 of the bytes it is about to PUT, takes OBJECTS' block
counts from there, and abandons the index (reason `block_geometry`) when the
staged blocks differ from those bytes in number or in rows per block. The
output is then published without the index. Checking only the total misses
a block shifted from one part to the next, which would give a wrong windowed
count that the reader serves as covered.

**Decision 7, gates on the writer.** A tokenizer digest that fails its check
at process start starts no builder (decision 2). The `didx` answer gates
only the index encode, its PUT and field 12: an answer of 0, a refusal, or
no installed policy publishes the output without the index and never fails
the run. The index is PUT with `CreateIfAbsent` before the record. When that
PUT answers that the key exists, the writer checks the key with a HEAD after
the record is published and PUTs it again if it is absent. That check is not
atomic with the unreferenced-index sweep: a key the sweep listed as an orphan
before the record named it can still be deleted after the HEAD. A record
whose index is absent, for that or any other reason, reads `missing`
(`ravel_query::count_index_read`, a not-found GET) and scans, so the cost is
coverage, never an answer.

**Decision 8, order of the builders.** The erasure rewrite and the force-2
re-encode build their index in later changes than compaction (decision 12
below). Until then each publishes its output without field 12. The
superseded output's index is not named by the new record, the refold drops
its reference, and it leaves with the superseded parts, as in the
supersession row. No answer reads it in between, and no new deletion rule
is needed.

**Decision 11.** S3 runs the scatter route at the server's default. An
output the scatter route wrote does not count against S3's "outputs with an
index (expected all)" stamp; S3 and S5 report outputs by route and by
not-built reason. Each run's predicted scatter share, in outputs and in rows,
is registered with its other predictions before it starts, and the default
flip weighs the measured share against it.

**Decision 12.** Step 4 lands as separate changes, in order: the merge side
(the index result returned from the part build, the tokenizer and block
checks, nothing PUT); publication (the bounded encode, the PUT, field 12,
the `didx` gate, and `maintain migrate`'s republish, which shares that
path); the server switch and the budget deduction; the erasure
rewrite builder; the force-2 builder. S3 and S5 may run once compaction's
writer and the server switch are on main. Step 6, the default flip, also
needs the erasure and force-2 builders, the `cidx/` walk in `verify-custody`
(moved here from step 2), and either a scatter builder at GO or the owner's
acceptance of the scatter share S5 reports. (Since amended: the flip needs
the scatter builder at GO; see the S3-setup amendment below.)

## Amendment (2026-12-21): S3's setup, the scatter builder's budget and the flip conditions (S3-setup amendment)

<!-- amendment-applies: sections="7. The builder inside compaction|11. Go/no-go rules, pre-registered|12. Delivery order: readers and protection before any writer|Amendment (2026-12-19): the writer's scope (writer-scope amendment)" pointer="S3-setup amendment" -->

Owner decisions taken on 2026-12-21, after the five writer steps landed
(#5379, #5384, #5387, #5393, #5395).

**Decision 11, S3's tenant and boxes.** A default server cannot compact the
1B SearchBench corpus loaded into one ingest hour. That load puts about
125M rows in each shard-hour, and S1c cell A3, on this tenant at the
default-server geometry, priced its units at 3,505 to 8,068 s against a
2,160 s admission limit and a 3,600 s `max_compaction_lifetime`. All 8 units
were force-admitted (#5263 comment 7895676462). A strided load does not
help, because the late-commit fence, on by default, classifies a commit by
the store's stamp. S3 therefore runs this way:

- The bucket is keyed, and `compat init` plus the activations
  (`compaction-record` 2 then 3, `rewrite-record` 2, `didx` 1) finish
  before the first load. An unkeyed bucket installs no compat policy and
  publishes no index.
- The corpus is split into 4 slices, loaded with `ravel-cli load` one per
  wall-clock hour. That is a mean of 31.25M and at most about 45.4M rows
  per shard-hour (derived from A3's per-shard counts), under the 48.6M
  rows the admission limit allows at A3's 44.4 µs per row on the 3-core
  share (derived). This keeps the loader's order, which S1c gated.
- Compaction runs on a separate m8gd.2xlarge (8 vCPU, 32 GiB): `ravel-server`
  at its defaults plus `--count-index-build`, the production
  n2d-standard-8 memory profile. Queries run on the m8gd.4xlarge as
  registered.
- The part-size expectation of 5.42 to 5.54 MB is withdrawn. It was the
  logs-bench corpus at about 139 B per row on def4's host, not SearchBench.
  S3 registers the part memory target the compaction server logs at
  startup, and predicts 1,700 to 2,100 parts at a mean of 6.5 to 8.5 MB
  (predicted). A3 measured 1,834 parts for 1B rows at the 256 MiB floor,
  about 7.4 MB each (derived: 13,597,424,992 live bytes / 1,834).
- S3's loader-order tenant is predicted to take the scatter route on 0
  outputs. It does not represent live ingest, so S3 does not measure the
  scatter share. The scatter builder's census cell and S5 do.

The harness for this is #5400, #5401 and #5402.

**Decision 7, the scatter builder's budget.** Live ingest builds every
full-hour unit on the scatter route: def5 planned 21 of 21 units
`share_route` at 120k lines/s (#3853 comment 7691181615), and def13 at
150k lines/s planned every full-hour unit with the route model and built it
with spill workers (#5326 comment 7895556062). So
the scatter route gets a builder (#5340), wired only after its own census
cell reads GO, as the writer-scope amendment requires. A scatter unit's
range workers share one `count_index_builder_budget_bytes` equally, as a
two-level merge's level-2 workers do, so the deduction from the merge
memory budget stays the budget times the concurrent merges (since amended: a scatter unit also reserves the budget in its own ceiling; see the scatter-budget amendment below).

**Decision 12, the flip conditions.**

- *Scatter.* The flip needs the scatter builder at GO. Accepting the share
  is no longer an option: on a live-ingested tenant it would leave almost
  no full-hour unit indexed.
- *Force-2.* The force-2 builder on main (#5395) satisfies the "force-2
  builder" condition. In the shipped binaries it runs only through
  `ravel-cli maintain migrate --reencode-compaction-parts`. ravel-cli
  installs no compat policy, so it publishes no index there (#5396) (since amended: it publishes one with `--count-index-build`; see the CLI-switch amendment below).
  - The re-encode touches only a bucket whose parts are below the target
    version, which happens after an RLOG part-version bump, and no indexed
    output exists before the flip.
  - The CLI compat-policy fix lands before the next RLOG part-version bump.
  - The flip pull request states the interim cost: a force-2 re-encoded
    logs output publishes without its index and is scanned.

## Amendment (2026-12-24): the scatter builder's budget and routing (scatter-budget amendment)

<!-- amendment-applies: sections="7. The builder inside compaction|Amendment (2026-12-19): the writer's scope (writer-scope amendment)|Amendment (2026-12-21): S3's setup, the scatter builder's budget and the flip conditions (S3-setup amendment)" pointer="scatter-budget amendment" -->
<!-- amendment-supersedes: phrase="takes no unit off the route" pointer="scatter-budget amendment" -->
<!-- amendment-supersedes: phrase="stays the budget times the concurrent merges" pointer="scatter-budget amendment" -->

Owner decision of 2026-12-24 (#5438). It records how the scatter builder
wired in #5437 spends its budget, as S5 measured it. The code does not
change.

**Decision 7, the scatter route's routing.** `ravel-server
--count-index-build` also turns on the scatter route's builders
(`CompactorConfig::count_index_scatter_build`).

- With them on, the route takes one `count_index_builder_budget_bytes` out of
  the unit's resident ceiling before it sizes its range workers
  (`scatter_index_budget`, `crates/ravel-maintain/src/rlog/scatter.rs`).
  So the flag can change how many range workers a unit runs.
- A unit whose ceiling cannot hold the budget and one range worker is refused
  as `worker_memory` to the merge it would otherwise run: the two-level merge,
  or the single-level merge for a widened unit (`rlog_scatter_min_unit_rows`
  set, which no shipped binary does). That merge then builds and publishes the
  unit's own index. The writer-scope amendment's "takes no
  unit off the route" no longer holds when the scatter builder is on.

**Decision 7, the memory budget.** The builder budget reaches a scatter unit
in two places:

- **The part-target deduction:** budget times concurrent merges, as the
  S3-setup amendment says. It reserves the full amount only where the memory
  share sets the part target. At the 256 MiB floor it lowers the target only
  down to the floor, and the builders' memory adds to the process (decision
  7, "Memory budget"). It deducts nothing when the target comes from its flag
  or the fallback (`count_index_deduction_bytes`,
  `services/ravel-server/src/config.rs`).
- **The unit's own resident ceiling:** the full budget is taken out again,
  as above.

Neither reservation changes an answer. The cost is headroom. The resident
ceiling is not raised to account for the part-target deduction, so the route
takes the full budget out of it again. The deduction reaches the route's
sizing only through a smaller part target, which lowers each range worker's
need (`range_worker_need`, `ceil(4 x parts x part_target / 3)`). So the two
push the worker count in opposite directions. The S3-setup amendment's
"stays the budget times the concurrent merges" is true of the part-target
deduction only.

**What S5 measured** (#5255 comment 8036753824):

- Under load, every full-hour unit ran 3 range workers and 3 encode tasks
  with the index on, as with it off (16 units each), with 0 route refusals.
- After the load, units ran 8 range workers, and every one published its
  index.
- Peak resident bytes rose by 116.9 MiB at one unit building at a time.

- S5's part target: 274,787,840 B with the writer off (bound by the memory
  share) and 268,435,456 B with it on (at the floor). So the part-target
  deduction took about 6 MB off the target there, not the full budget.

So, on one n2d-standard-8 at the rate S5 holds, with the part target at the
floor, the budget did not change the route's range-worker or encode-task
counts. Each worker's share is smaller by about 53 MiB, and its window
budget by about 35 MiB (the lower part target gives 3 x 6 MB of held parts
back), at 3 workers and the default 160 MiB budget. S5 exercised the
part-target deduction only partly. A host where the memory share sets the
target with the writer on is not measured.

**The owner's decision.** The double reservation stays. Removing one
reservation is a separate optimisation:

- a code change, measured on its own, with range-worker counts and
  `worker_memory` refusals compared across arms;
- it does not gate the default flip (#5269).

## Amendment (2026-12-24): ravel-cli publishes the index of a force-2 re-encode (CLI-switch amendment)

<!-- amendment-applies: sections="Amendment (2026-12-21): S3's setup, the scatter builder's budget and the flip conditions (S3-setup amendment)" pointer="CLI-switch amendment" -->
<!-- amendment-supersedes: phrase="installs no compat policy, so it publishes no index there" pointer="CLI-switch amendment" -->

This records the CLI compat-policy fix that the S3-setup amendment's force-2
condition names (#5396).

**Decision 8, the force-2 re-encode in `ravel-cli`.** `ravel-cli maintain
migrate --reencode-compaction-parts --count-index-build` installs a compat
policy over the store's `sys/compat` for its re-encodes, and builds and
publishes the index of the logs outputs it re-encodes, on a store where
`didx` is active at 1 and `compaction-record` at 3. An output whose index is
abandoned or cannot be PUT is still published, without it. The check is
`ravel_maintain::count_index_publishable`, which `ravel-server` asks at
startup too. A `sys/compat` that cannot be read refuses the run before its
walk.

**Decision 12, the interim cost.** The switch is off by default. A run
without it installs no policy and still publishes a re-encoded logs output
without its index, and counts over that output are scanned. So the interim
cost the flip pull request states holds for a run without the switch.
