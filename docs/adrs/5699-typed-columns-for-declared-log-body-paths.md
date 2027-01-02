# ADR-5699: A declared log body path gets a typed column; the body text stays whole

Status: Accepted (2026-12-30); partly built (the tenant declaration of
decision 9, the function of decision 3, the RLOG 6 object of decision 5,
extraction at ingest flush, decision 7 with the backfill in every rewrite and
the operator job, the columns of decision 6 with block pruning, on every
query surface of the server and in the operator tools, and the `suggest`
command of decision 2; not the statistics or key index of the columns). Measured
on a real object store on 2027-01-01 with uncompacted objects; compacted objects
are not measured (#5963).
Epic #5699.
The number is the epic issue number. It bumps the RLOG trailer to version 6
(class A, family `rlog`) and adds a version-stamped member to the tenant
configuration record.

Amends: none

## Context

An OTLP log body that is a map or an array is turned into canonical JSON
text (`normalize_body`, `crates/ravel-otlp/src/logs_normalize.rs`) and
stored in the one `body` column. A string body is stored verbatim, whether
or not it contains JSON. Nothing parses a body after that: SQL has no JSON
function (`ADMITTED_SCALARS`, `crates/ravel-sql/src/session.rs`), so a
field inside a body can be reached only with `regexp_match` or
`regexp_like` over the whole text. Those run in the reader and prune
nothing.

Record attributes are already columnar. Every `(name, type)` attribute
gets its own typed column in FIELD_DIR, up to 1000 per object, with
overflow in `attrs_raw`. An operator can declare an attribute key per
tenant (ADR-0090), which gives it a named SQL column, pushdown (ADR-0093),
statistics (ADR-0850, ADR-4628) and optionally postings and a key index.
So "shredding" exists for attributes under the name declared columns. It
is missing for bodies only.

Three earlier decisions bound the design:

- ADR-0090 rejects inferring typed columns from what objects contain,
  because two objects can disagree on a key's type.
- ADR-0049 makes postings opt-in per field, "never automatic".
- ADR-0913 rejects workload-derived automatic materialisation.

The canonical body text is a contract: it is documented as byte-identical
for equal bodies, and the bloom filter and `has_word` tokenize it.

The request that started this epic says queries would "avoid parsing JSON
strings at scan time"; no such parsing happens today, so there is nothing
of that kind to remove. The baseline is the regular-expression workaround.
It was measured before this ADR was approved (#5722, `body_path_stage0` in
`ravel-bench`, bands pre-registered on #5699, measured 2026-12-30, report
at `benchmarks/investigations/body-path-stage0/report.txt`): an in-process
scan of 1,000,000 records with 308-byte JSON bodies, the same three fields
read once from typed attribute columns and once by regular expression
over the body.

| Figure | Measured | Source |
|---|---|---|
| Body regex, ns per row | 194 to 288 | report.txt, statements 1 to 4, measured 2026-12-30 |
| Typed column, ns per row | 6.8 to 13.5 | report.txt, statements 1 to 4, measured 2026-12-30 |
| Regex over column, per statement | 19.7, 26.4, 33.9, 21.3 | report.txt, measured 2026-12-30 |
| Full JSON parse plus one path read, ns per row | 998 | report.txt, measured 2026-12-30 |
| Object bytes with the three columns over body only | 1.069 | report.txt, measured 2026-12-30 |

Statement 1's 19.7 is just under its pre-registered band of 20 or more;
the other figures landed inside theirs. These are reader-level ratios,
not SQL speedups. The column side omits the
Arrow build and expression evaluation that SQL pays. Statement 1's 19.7 is
nearer 10 through SQL on this fixture, because SQL sends a declared string
equality through the prune channel, which reads POSTINGS and not the bloom
filter, and the fixture has no POSTINGS. The column side would have to
cost 97 to 144 ns per row for any ratio to fall under 2. The result
comment on #5699 has the full list. Demand was not measured: whether
tenants send structured bodies is read from
`ravel_ingest_body_conversions_total` on a real deployment.

## Decision

```mermaid
flowchart LR
  CFG[tenant config: declared body path, name, type] --> F
  REC[log record whose stored body text is one JSON object] --> F[flush: extract declared paths from the text]
  F --> COL[RLOG 6: typed column, origin = body path]
  F --> BODY[body column: canonical text, unchanged]
  F --> BP[BODY_PATHS: paths this object extracted]
  COL --> RD{object lists the path?}
  BP --> RD
  RD -->|yes| FAST[read the column; skip index and statistics prune]
  RD -->|"no: RLOG 5, or written before the declaration"| SLOW[same function over the body text at scan, counted]
  FAST --> SQL["SQL and ES/QL named column"]
  SLOW --> SQL
```

1. **The measured bottleneck is the per-row body scan.** A field inside a
   body costs 194 to 288 ns per row to test today, at any selectivity,
   and every block is read. The same field in a typed column costs 7 to
   14 ns per row and can be pruned. This epic moves a declared body field
   from the first figure to the second. The pre-registered stop rule (all
   four statements within 2x) did not fire. What stage 0 did not measure,
   object storage requests and wire bytes through the SQL path, is
   measured by the reachability task on a real store, with bands written
   on #5699 before that run. (Done: see the measurement amendment.)

2. **Body paths are declared, not inferred.** A tenant declares a body
   path the way it declares an attribute column: a path (a list of map
   keys; no array index), a type (str, i64 or bool), and the SQL column
   name. ADR-0090 also built `bytes`; a `bytes` body path is refused at
   declaration, because JSON has no bytes token. A tenant may declare at
   most 64 body paths, a limit this epic adds with its own typed
   validation error; attribute declarations have no count limit today
   and get none here (the path limits and the same-path rule are in the
   declaration amendment below). Automatic selection of the most
   frequent keys is rejected below. To make declaring cheap,
   `ravel-cli logs body-paths suggest` (built as `ravel-cli body-path
   suggest`, see the suggest amendment below) reads a bounded sample of a
   tenant's objects and prints the most frequent paths with the types
   seen and the share of records carrying each. It writes nothing.

3. **The column value is a function of the stored body text, and of
   nothing else.** RLOG stores no body kind: a map body and a string body
   that both read `{"a":1}` are the same bytes. So one function,
   `body_path_value(text, path, type)`, defines the value, and ingest,
   the scan fallback (decision 6) and compaction (decision 7) all call
   it. It parses the text as a single JSON object, walks the path through
   nested objects, and returns the value when its JSON token has the
   declared type: a string for str, `true` or `false` for bool, and for
   i64 a number token with no fraction and no exponent that fits in an
   i64. Anything else is null: a body that is not one JSON object, a
   missing key, a token of another type, an array on the path. Nothing is
   cast. When an object repeats a key, which the canonical text allows,
   the first occurrence in text order is taken. Two consequences are
   stated limits: a double that the canonical text prints without a
   fraction is an i64 to this function, and bytes inside a map body read
   as their hex string.

4. **String bodies are covered by the same rule, with no flag.** A string
   body that is a JSON object is extracted exactly as a map body is,
   because the two cannot be told apart once stored and the three callers
   must agree. This covers file-based collection, which delivers JSON as
   strings. The cost is one parse per record at flush, and only for a
   tenant that has declared at least one body path; a body whose first
   non-space byte is not `{` is skipped without parsing. A body that
   starts with `{` and does not parse is counted in
   `ravel_ingest_body_json_parse_failures_total`. The `body` column keeps
   the text as received in every case, so `has_word`, the bloom filter,
   body regular expressions and byte-identity are untouched. Declared
   values are stored twice; three columns added 6.9% to object bytes on
   the stage-0 corpus.

5. **RLOG 6.** Two additions to the object, and one naming rule outside
   it:
   - A FIELD_DIR entry gains `origin: u8` (0 attribute, 1 body path). For
     origin 1 the name is the path, encoded as length-prefixed keys, so
     the body path `["user", "id"]` and an attribute named `user.id` can
     never be the same entry. Entries sort by (origin, name bytes, type).
   - A BODY_PATHS field in `LogFooter`, the protobuf footer that precedes
     the fixed 16-byte trailer and is covered by `footer_crc32c`: every
     `(path, type)` the writer extracted for this object and gave a
     column, present even when no record had a value. It is what lets a reader tell "the
     path was extracted and this row has none" from "this object never
     extracted the path".
   - Outside FIELD_DIR a column is known by name and type only: the
     declared-column stamps in commit records, `.cstat` entries and
     KEY_IDX fields carry no origin. A body-path column therefore appears
     in all three (an ingest flush writes it in none of them yet, see the
     flush amendment below) under a name built from its encoded path inside a
     sub-prefix of the reserved column prefix, which attribute
     declarations may not use (`RESERVED_COLUMN_PREFIX`,
     `check_typed_attr_columns`). That rule binds new declarations only: a
     record stored before it is read, not re-validated, and stays
     readable. If such a record holds an attribute key under the
     sub-prefix, that one declaration is ignored when columns are
     resolved, with a warning; the rest of the record loads. The SQL name
     reaches that identity through the declaration. So when a tenant
     drops an attribute declaration and gives its SQL name to a body
     path, the attribute's old stamps and index entries are not found
     under the body column's identity, and nothing is pruned or answered
     from them. These are string values in existing fields: no proto
     field is added, and an older build finds no declared column of that
     name and ignores the entry.
   Body-path columns take column ids before attribute columns. With at
   most 64 declared paths an ingest flush always has room for them under
   the 1000-column cap, which is unchanged (ADR-0100). A compaction
   output is the union of its inputs' entries, including paths no longer
   declared, and that union is not bounded by 64: a `(path, type)` that
   gets no column is left out of BODY_PATHS, so the reader takes the
   fallback for it and never reads a missing column as null. Every byte
   added is inside the checksummed FIELD_DIR and footer. RLOG 6 follows ADR-4233 class A:
   the release reads and writes {5, 6}, writes 5 until `compat activate`,
   and body-path extraction happens only in a version 6 object. Every
   `rlog` producer writes version 6 once it is active (ingest flush,
   compaction, `maintain migrate`, the force-2 re-encode, erasure, and the
   audit, alert and legal-hold writers); only logs objects ever carry a
   BODY_PATHS entry, and the others write it empty. The `format-drill`
   test version moves from 6 to 7. What the reader checks and what the
   writer refuses is in the RLOG 6 amendment below.

6. **The answer does not depend on when the path was declared.** A
   declared body column is exposed as a named SQL and ES|QL column
   through the existing declared-column overlay (how the overlay builds the list
   is in the server amendment below). For an object whose
   BODY_PATHS lists the path, the reader reads the column, and skip
   index, statistics, postings and key index apply as they do to a
   declared attribute (see the pruning amendment below: statistics and
   key index do not yet). For any other object (RLOG 5, or RLOG 6 written
   before the declaration or before activation) the reader parses that
   object's body text with the function of decision 3. Both routes call
   one function over the same bytes, so they agree by construction, and a
   differential test pins it over generated bodies, including duplicate
   keys, integers beyond 2^53 and string bodies. The fallback's rows and bytes are
   reported in the scan's decode phase as their own figures
   (corrected by the SQL-columns amendment below), and
   `EXPLAIN` names the objects that took it
   (corrected by the SQL-columns amendment below), so a slow query over old
   data is attributable and is not mistaken for a slow column read. An
   object on the fallback route cannot be pruned by the predicate.
   The fallback must not cost more than the workaround it replaces
   (corrected by the fallback-band amendment below). A full JSON
   parse plus one path read measured 998 ns per row, five times the
   regular expression. So `body_path_value` is a single-pass scanner that
   skips every value not on the path and builds no tree, and it is the one
   implementation all three callers use. Its band, predicted, is
   at most the regex route's 194 ns per row on the stage-0 corpus
   (corrected by the fallback-band amendment below); the task
   that builds it adds the figure to `body_path_stage0` and fails outside
   the band. For a declared string column, block pruning through
   SQL needs POSTINGS, which stay opt-in per field (ADR-0049); without
   them the column route still reads every block, at column cost.

7. **Compaction backfills** (built for every rewrite, see the backfill
   amendment below, and for the job, see the operator job amendment
   below). Compaction still
   reads no tenant
   configuration. Its output lists a body path when any input lists it,
   with that input's type. Rows from inputs that do not
   list the path are extracted from their body text by the same function
   ingest uses. That converges a bucket only when one of its inputs
   lists the path. A bucket whose inputs all predate the declaration, or
   are all RLOG 5, has nothing to inherit: compaction and the
   version-driven `maintain migrate` write RLOG 6 with an empty
   BODY_PATHS, and those objects stay on the fallback. They are
   converged by an explicit job, `maintain migrate --body-paths`, which
   reads the tenant's declared body paths and rewrites a logs object
   whose BODY_PATHS lacks one of them, whatever its format version. It
   is the only maintenance path that reads the declaration, and it is
   run by the operator after declaring a path over existing data. Its
   limits are stated, not hidden:
   - It refuses with a typed error unless `rlog` is active at 6. An
     RLOG 5 output cannot carry BODY_PATHS, so the job would rewrite
     every object on every run and change nothing.
   - It gives currently declared paths their columns before paths it
     only inherits from the input. An object whose rewrite would still
     leave a declared path without a column is counted as done and
     reported, not selected again.
   - It uses the rewrite primitives `maintain migrate` has, with their
     refusals. A bucket with a retention tombstone, a rewrite record
     (ADR-1331 blocks it from every migration), a contested overlap or
     more than one compaction record is skipped. Re-encoding compacted
     parts stays behind the existing re-encode switch, which the job
     does not turn on. Every skipped bucket is reported with its reason
     and stays on the fallback; answers there stay correct.
   So the job converges the buckets it can rewrite, and a second run
   over those rewrites nothing. A
   BODY_PATHS entry matches on the full `(path, type)` pair: two inputs
   that list one path with different types yield two entries, each
   backfilled for every row, as per-type splitting already does for
   attributes.

8. **Body columns are not attributes.** They are not visible through
   `attrs[...]`, are not matched by attribute erasure predicates, and are
   not subject to attribute pseudonymization. A body column is derived
   data: erasing or rewriting a record removes its body and its body
   columns together. ADR-2993 keeps bodies out of scope for IP
   pseudonymization; the same holds for columns copied from a body, and
   the privacy guide says that declaring a body path that holds personal
   data makes a second copy of it.

9. **Tenant configuration.** `TypedAttrColumn` gains a source (attribute
   or body path) and the path (replaced by a message of its own in the
   declaration amendment below). An older reader that ignored the source would read
   a body declaration as an attribute declaration and return wrong rows,
   so the record stamps a higher format version exactly when it carries a
   body path, and an older build refuses it. Readers ship
   first (ADR-0066 R1). A record with none is written as today.

### Bands the acceptance tests pin

| Claim | Assertion |
|---|---|
| Route equivalence | column route and fallback route return identical rows for every generated body and declared type |
| Body untouched | `body` bytes of an RLOG 6 object with declared paths equal those of the same records written as RLOG 5 |
| Namespace | an attribute `user.id` and body path `["user","id"]` in one object read as two columns, and `attrs['user.id']` returns the attribute only |
| Backfill | compacting an input without the path and one with it yields one output that lists it, with a non-null value for every row whose body has it |
| Backfill job | an uncompacted bucket of objects written before the declaration lists no path; after `maintain migrate --body-paths` every object lists the declared path and a second run rewrites nothing. The same bucket once compacted is rewritten only with the re-encode switch on, and is skipped and reported with it off |
| Backfill job, gate | with `rlog` active at 5 the job returns the typed error and rewrites no object |
| Backfill job, skips | a bucket holding a rewrite record is skipped and reported with that reason on each run, and its objects still answer through the fallback |
| Legacy key | a stored record with an attribute key under the body sub-prefix still loads; that declaration resolves to no column |
| Redeclared name | an attribute column `status` is dropped and the SQL name `status` given to body path `["status"]`: no segment is pruned and no aggregate answered from the attribute's stamps, `.cstat` entries or KEY_IDX field |
| Limit | a 65th body path and a `bytes` body path are refused at declaration with typed errors |
| Cap | a compaction whose union of body `(path, type)` entries exceeds the column cap leaves the overflow out of BODY_PATHS, and a query on such a path returns the fallback's values |
| Gate | with `rlog` active at 5, a declared body path writes no RLOG 6 object and the query still answers through the fallback |
| Reachability | a map-body log sent to the OTLP HTTP endpoint of `ravel-server` is filtered on a declared body column through the SQL endpoint, and the scan statistics show the column route |

Performance bands for the SQL path on a real store are pre-registered on
#5699 before that run.

## Rejected alternatives

- **Automatic top-K keys per tenant or stream.** Which keys are frequent
  changes between objects, so a column would exist in some objects and
  not others for reasons no operator chose, and two objects can disagree
  on a key's type (ADR-0090's reason). Automatic materialisation is also
  what ADR-0049 and ADR-0913 rejected. The `suggest` command gives the
  operator the same information and leaves the decision with them. With
  the fallback route of decision 6, a later declaration loses nothing.
- **A residual body: remove shredded keys from the stored JSON.** It
  saves the duplicated bytes. It lost because it breaks the canonical
  body contract, changes what `has_word` and the bloom filter see, makes
  every `SELECT body` reassemble text from columns, and makes a
  declaration change alter stored bodies.
- **A binary variant encoding of the whole body.** It replaces the text
  contract for every reader and every tool to speed up access to paths
  nobody declared. Nothing measured asks for that.
- **Only add a `json_get` SQL function.** It gives typed access and no
  pruning, and it parses every row of every object on every query. The
  fallback route is that function, used only where the column is absent.
- **Tell operators to promote body fields to attributes in the collector.**
  It works today and stays documented. It changes the record's
  attributes, it needs a pipeline change per field, and it cannot reach
  data already stored.
- **Reuse plain FIELD_DIR names with a prefix, no version bump.** An
  RLOG 5 reader would expose such a column through `attrs[...]` and match
  it in attribute erasure, and a real attribute could carry the same
  name. "No format change" would be false.
- **Declarable f64 and array indexing in this epic.** f64 declarations
  are accepted in ADR-0101 and not built; JSON numbers with a fraction
  read null at an i64 path until that lands. Array elements need a
  repetition model. Both are stated limits, not silent ones.

## Consequences

- docs/log-segment-format.md, docs/compatibility.md (inventory row for
  RLOG 6), `proto/ravel/sys.proto`, the logs query guide, the operations
  guide and the ravel-cli inspectors change with the tasks that change the
  behaviour. The format bump carries a changelog fragment naming logs,
  alerts and audit, the three signals RLOG carries.
- Migration class A. RLOG 5 objects stay valid. An object answers
  through the fallback until a compaction with a listing input, or
  `maintain migrate --body-paths`, rewrites it; a plain version migrate
  does not move it to the column route.
- Fuzz and property tests cover RLOG 5 and 6, including an unknown origin
  byte, a BODY_PATHS entry with no FIELD_DIR column, and a truncated path
  encoding.
- Ingest parses one JSON object per record for tenants with a declared
  body path, and nothing more for tenants without one. It is measured in
  the buffered acknowledgement mode against a baseline taken before the change.
- Declared values are stored twice.
- Found while researching, not fixed here: docs/log-segment-format.md
  says no query calls the KEY_IDX probe, while
  `crates/ravel-sql/src/logs_pushdown.rs` and ADR-2707's amendment say it
  is wired.

## Amendment (2026-12-30): the fallback's band counts the body decode (issue #5758)

<!-- amendment-applies: sections="Decision" pointer="fallback-band amendment" -->
<!-- amendment-supersedes: phrase="at most the regex route's 194 ns per row" pointer="fallback-band amendment" -->
<!-- amendment-supersedes: phrase="The fallback must not cost more than the workaround it replaces" pointer="fallback-band amendment" -->

Decision 6 held the scanner to the cost of the regex route. That band was
wrong, because the regex route is almost all body decode: decoding the
bodies alone costs 181.8 ns per row and the regex route costs 195.7, so the
match adds about 14. Most of that 14 is a literal pre-check the reader runs
first; the regular expression runs only on rows that pass it. The fallback
decodes the same bodies and then has to validate and walk the whole text.
To meet the band it would have had about 14 ns per row for that; the
scanner alone takes 183.9.
Whole-text validation (decision 3) stays, and so does the scanner.

Three bands replace the first one. `body_path_stage0` prints each figure
once, and no run passes with any of the three outside its band:

| Figure | Band | Value | Source |
|---|---|---|---|
| Scanner alone over bodies in memory, `scan_text_ns_per_row` | at most 250 ns per row | 183.860 | report.txt, measured 2026-12-30 |
| Fallback route over regex route, both with the decode, `scan_over_regex` | at most 2.5 | 2.021 | report.txt, measured 2026-12-30 |
| Full JSON parse over scanner, both without the decode, `parse_over_scan` | at least 3 | 5.529 | report.txt, measured 2026-12-30 |

The figures they are built from, with no band here:

| Figure, ns per row | Value | Source |
|---|---|---|
| Body decode alone, `decode_ns_per_row` | 181.751 | report.txt, measured 2026-12-30 |
| Regex route, `s1_b_ns_per_row` | 195.660 | report.txt, statement 1, measured 2026-12-30 |
| Fallback route, `scan_ns_per_row` | 395.502 | report.txt, measured 2026-12-30 |
| Full JSON parse plus one path read, without the decode, `parse_ns_per_row` | 1016.517 | report.txt, measured 2026-12-30 |

`report.txt` is `benchmarks/investigations/body-path-stage0/report.txt`. It
holds the run these tables cite. The Context table and decision 6 quote the
first run on the same corpus, whose output is that file as of commit
`a61e1c7cd` (#5748), so their figures differ slightly from it.

The three bands were set after the scanner was measured, so they are
regression limits and not predictions. The bench times constant paths; a
path that comes from tenant configuration is the same code and is not
separately timed.

Two things the function fixes that decision 3 did not state. A body nested
more than 128 containers deep is null, the limit `MAX_BODY_JSON_DEPTH`; a
structured body cannot be that deep, because OTLP normalization stops at
100, but a string body is stored as received and can be. And the function
answers one path per call and returns null alike for malformed text, a
missing key and a wrong type. Decision 4's "one parse per record" and its
parse-failure counter therefore need more than this function gives: the
writer task (#5760) adds a form that extracts all declared paths in one
pass and reports whether the text was a valid object, with the same rules
and tested against this one.

The consequence, in plain words: a query that reads a declared body column
from an object without the column costs about twice what the
regular-expression workaround costs on that object, per row (2.02 for the
selective string match measured; 1.97 and 1.65 against the `status` and
`ok` statements of the same report), until
compaction or the backfill job rewrites it (decision 7 says which objects
each one reaches). It costs about a third of what a full parse would: the
decode and the full parse together are 1198 ns per row, the sum of two rows
above. These are reader-level figures over an object in memory, like the
ones in the Context.

## Amendment (2026-12-30): the declaration's proto shape, name and limits (issue #5759)

<!-- amendment-applies: sections="Decision" pointer="declaration amendment" -->
<!-- amendment-supersedes: phrase="`TypedAttrColumn` gains a source (attribute or body path) and the path" pointer="declaration amendment" -->

Decision 9's wording is replaced in one point, and four points it left open are
settled.

1. **A message of its own, in a field of its own.** A declared body path is a
   `BodyPathColumn` (path, type, SQL name) in `TenantConfigRecord` field 16, not
   a `TypedAttrColumn` with a source. Both shapes rely on the version stamp to
   make an older build refuse the record. They differ in a build that reads the
   record: with a source on `TypedAttrColumn`, every consumer of
   `typed_attr_columns` has to filter, and one that forgets reads a body
   declaration as an attribute. With a separate field a consumer that forgets
   sees no body path at all. The record stamps version 5 exactly when it carries
   a body path.
2. **One path has one type.** Declaring a path a second time is refused, with
   the same type or with another. Decision 7 lets an object hold a path under
   two types, which still happens when a tenant removes a path and declares it
   again with another type. Two live declarations would need two KEY_IDX fields
   under one name, and a section's field names are unique without their type.
3. **Path limits.** A path has at most 32 keys (the scanner's limit is 128 open
   containers), and its reserved name is at most 128 bytes, the longest KEY_IDX
   field name. A longer path is refused at declaration. Raising either limit
   later needs no format change: a stored list is read, and entries are removed
   from it, without the limits. Adding a path checks the whole list against
   them.
4. **The reserved name.** It is `__ravel_body:` followed, for each key, by the
   key's length in bytes in decimal, a colon and the key: `["user", "id"]` is
   `__ravel_body:4:user2:id`. It carries no type.
5. **Writers of other fields.** A config write whose body paths no setter
   changed keeps the list of the record it replaces. A stored attribute key
   under the sub-prefix (decision 5) is taken out of the attribute declarations
   when the record is decoded, so no consumer has to filter it, and a write of
   another field puts it back.

A SQL name is compared with the attribute columns of the tenant's record. The
attribute columns a server declares by flag are not in the record, so the SQL
task (#5763) decides what a name used by both resolves to (decided in the server
amendment below).

## Amendment (2026-12-31): RLOG 6 as built (issue #5760)

<!-- amendment-applies: sections="Decision" pointer="RLOG 6 amendment" -->

Decision 5 is built. Nothing gives a production writer a path yet (the ingest
flush does since the flush amendment below, a rewrite since the backfill
amendment below): extraction at flush is #5761, and
the backfill of decision 7 is #5762. Eight points the decision left open are
settled.

1. **BODY_PATHS is `LogFooter` field 19**, a repeated message of the path's keys
   and a type. The type is an enum of its own (`str`, `i64`, `bool`), so a type
   no JSON token has cannot be listed. A reader refuses an object whose list and
   origin 1 FIELD_DIR entries are not the same set, so no reader has to decide
   what a column without an entry, or an entry without a column, means.
2. **A rewrite drops body paths until #5762** (no longer: see the backfill
   amendment below). Compaction, `maintain migrate`,
   its part re-encode and the erasure rewrite write an object with no body-path
   column and an empty BODY_PATHS, even when every input lists the same path,
   and none of an input's body-path fields is named in the output's KEY_IDX.
   Carrying the entry over for one input would answer null for the rows of the
   others. The values are still in the body text, and the fallback of decision 6
   covers the object.
3. **KEY_IDX and the reserved prefix.** A KEY_IDX field is a name with no
   origin, so an attribute stored under a key that starts with `__ravel_body:`
   could take a body path's field name. A version 6 writer leaves such an
   attribute out of KEY_IDX; the attribute's column stays. In a version 5 object
   the field may be there and is the attribute's, so a probe for a body path has
   to find the path in BODY_PATHS first.
4. **One path cannot be key-indexed under two types in one object.** The two
   fields would have one name, and the writer refuses them. BODY_PATHS and
   FIELD_DIR do hold a path under two types, as decision 7 needs, so #5762 must
   index at most one of the two.
5. **BLOOM follows the declared-attribute rule.** A string body-path column is
   covered under `BloomScope::All` only, so under the reduced scope a predicate
   on it prunes through POSTINGS or KEY_IDX, or not at all.
6. **A compaction at 5 accepts a version 6 input.** RSEG refuses an input above
   the version a run writes. RLOG does not: what the rewrite down loses is the
   body-path columns, which every rewrite drops today anyway (one that writes 6
   keeps them since the backfill amendment below). The re-encode of
   compacted parts keeps its own rule for both formats and holds a bucket with a
   part above its target.
7. **At version 5 a declared path costs nothing.** The writer ignores the paths
   it is given, reads no body, and writes the bytes it writes without them.
8. **Two counts, no metric.** The writer reports the bodies that start with `{`
   and do not parse (`WriteStats::bodies_unparsed`) and the paths the column cap
   left out (`WriteStats::body_paths_over_cap`). The metric decision 4 names is
   exported by #5761.

## Amendment (2026-12-31): extraction at the ingest flush (issue #5761)

<!-- amendment-applies: sections="Decision" pointer="flush amendment" -->
<!-- amendment-supersedes: phrase="A body-path column therefore appears in all three" pointer="flush amendment" -->
<!-- amendment-supersedes: phrase="Nothing gives a production writer a path yet" pointer="flush amendment" -->

The ingest log flush gives the writer the tenant's declared body paths when
`rlog` is active at 6. Seven points are settled.

1. **The declaration rides the config read that exists.** The paths come from
   the GET that supplies the indexed fields, with its 60 s horizon, its 1 s
   backoff and its rule that a failed read serves the last values. No request is
   added.
2. **No declaration fails a flush.** A stored list that does not validate is
   logged and extracts nothing, and leaves the rest of the record in force. A
   stored list longer than 64 is cut to its first 64 in declaration order, with
   a warning that says how many were left out.
3. **POSTINGS are asked for by name.** A `str` path gets POSTINGS when the
   tenant's resolved indexed-field list contains its reserved name
   (`__ravel_body:` and the encoded path), so ADR-0049's opt-in per field needs
   no second list and no new field in the declaration. An `i64` or `bool` path
   gets none, whatever the list says. An attribute stored under that same name
   is indexed too, as the list has always asked, in posting lists of its own:
   POSTINGS are per column id.
4. **No stamp and no key index.** Decision 5 says a body-path column appears in
   the declared-column stamps, in `.cstat` and in KEY_IDX. The flush writes it in
   none of them. A column without a stamp is one a reader does not know the
   range of, so its segment is scanned, which is correct. Nothing declares a key
   index on a body path. A later task can add either, under the name decision 5
   gives.
5. **A parse failure is counted once per flush.** The counter of decision 4 rises
   when the object is encoded, by the number of its bodies that start with `{`
   and are not one JSON object, or nest more than 128 deep. A retried PUT adds nothing. A flush abandoned
   after its encode stays counted.
6. **The cells are charged while the flush encodes.** The attribute cells of a
   flush are on the ADR-0069 gauge from admission. The body-path cells are not
   known then, so the flush charges them itself, for the encode, as if no cell
   were null: 520 bytes per row for 64 `i64` paths, computed from 8 bytes and one
   validity bit per cell. It counts lengths, as the attribute estimate does, and
   not the spare capacity of a growing column. The charge does not wait and does not refuse, because
   the rows are already accepted, so the gauge can pass its ceiling by it. The
   working set over the block being encoded is not charged, for body paths as for
   attributes.
7. **One path is never extracted under two types by a flush.** A live
   declaration cannot hold one (declaration amendment, point 2). A path removed
   and declared again under another type gives objects written before and after
   the change, each listing one type.

## Amendment (2026-12-31): the backfill in every rewrite (issue #5762)

<!-- amendment-applies: sections="Decision" pointer="backfill amendment" -->
<!-- amendment-supersedes: phrase="A rewrite drops body paths until #5762" pointer="backfill amendment" -->
<!-- amendment-supersedes: phrase="which every rewrite drops today anyway" pointer="backfill amendment" -->

Decision 7 is built for every rewrite of a log object that writes version 6:
compaction on each of its routes, the L0 migration, the re-encode of compacted
parts, and the erasure rewrite. A bucket in which no object lists a declared path
stays on the fallback until an operator runs `maintain migrate --body-paths` (see
the operator job amendment below). Eight points the decision left open are
settled.

1. **Order.** The output lists the union of the inputs' (path, type) pairs sorted
   by the encoded path's bytes, then by type (`str`, `i64`, `bool`). It is a
   function of the set alone, so a retried merge, or one that reads its inputs in
   another order, writes the same list and column ids. A flush keeps the
   declaration's order, so the two can differ for one set of paths; a reader
   resolves a path through FIELD_DIR and assumes neither.
2. **Values come from the body, for every row.** The writer that extracts at
   flush extracts here too. A cell of an input that lists the path is not copied,
   so a column has one definition and the merge keeps no second code path for the
   rows that have cells already.
3. **POSTINGS are recovered per column.** A `str` path is indexed when an input
   has POSTINGS for that path's own column, found by the read that recovers the
   indexed attributes. An attribute under the path's reserved name is another
   column, and neither gives the other posting lists. The erasure rewrite
   recovers no indexed field and gives body paths none.
4. **No key index.** No path is key-indexed by a rewrite, and an input's field
   under the reserved prefix is left out. KEY_IDX proves absence: a field that is
   named without entries for every row reads as absent from the rest.
5. **Scratch runs list nothing.** The first level of a two-level merge writes
   runs that are read once. Their rows keep the body, so only the published parts
   are extracted, and a body is parsed once for each encode of the part it is in:
   once in all, and once more for each stored-size probe that covers the row and
   does not close its part. The derived defaults run no probe.
6. **Part cutting counts the cells.** The row encode resolves all rows of a part
   before it writes a block, so the cells of a part are live together: 40 bytes
   for each value, twice for an `i64` or a `bool`, whose value is also kept for the
   block statistics. That is 5,120 bytes per row for 64 `i64` paths. The two
   estimates a part is cut on counted none of it. They do now, before any body is
   parsed, as if every listed path were present, up to the number of values the
   body can hold by its length and its `:` bytes. A merge with 64 such paths
   therefore writes more and smaller parts, and took no more heap in the measured
   case, which has no attributes: at a 20 MiB part target the heap maximum was
   45.4 MB with the paths and 46.3 MB without, and 171.5 MB when the cells were
   left out of the estimate (measured on 20,000 records of about 600
   bytes, `filling_64_i64_paths_stays_inside_the_part_memory_target`). With no
   listed path both estimates are what they were. More parts bring a very large
   unit closer to the part-index limit: a unit whose parts average under about a
   ten-thousandth of its records can be refused with `PartRangeWindow`
   (ADR-3853), and an erasure rewrite cannot write more than 10,000 parts.
7. **The cap.** The union is not bounded by the declaration's 64. Past 1000 columns
   the writer lists the first paths in the order of point 1 and leaves the rest
   out of BODY_PATHS, which sends them to the fallback; attributes then go to
   `attrs_raw`. The merge logs the number left out once and does not fail.
8. **BLOOM scope.** A merge recovers the scope from one input's covered list. A
   string body-path column that is not covered now rules out `BloomScope::All`,
   which an input whose string attributes are all covered, or that has none, would
   otherwise read as.

## Amendment (2027-01-01): the operator job (issue #5762)

<!-- amendment-applies: sections="Decision|Amendment (2026-12-31): the backfill in every rewrite (issue #5762)" pointer="operator job amendment" -->
<!-- amendment-supersedes: phrase="the operator job is not built yet" pointer="operator job amendment" -->
<!-- amendment-supersedes: phrase="Until it is built, a bucket in which no object" pointer="operator job amendment" -->

`ravel-cli maintain migrate --body-paths` is built, which completes decision 7.
The job is `ravel_maintain::backfill_body_paths`. Nine points the decision left
open are settled.

1. **Only the job can hand a rewrite a declaration.** The declared paths travel in
   `CompactorConfig::body_path_backfill`. Its type has private fields, so only the
   job's own module can build one that is not empty. Every other rewrite leaves it
   empty, and a compaction's output stays a function of its inputs.
2. **The whole stored list, in declaration order.** The output lists the declared
   pairs first, in the order they are declared, then the rest of the union in the
   order of the backfill amendment. The job does not cut a stored list to 64, as
   the flush does. `body-path declare` refuses a longer one, so the two differ
   only for a record that another writer made.
3. **The column cap.** A declared pair past the 1,000th gets no column from a
   rewrite either. An object that lacks only such pairs is reported and not
   selected. Paths that the output inherits give way to declared ones, and their
   values stay in the body text.
4. **Selection reads footers.** BODY_PATHS is in no catalog record, so the job
   asks for the last 16 KiB of each object that a bucket serves, and for the rest
   of the footer when it is longer. A run with nothing to do pays that again,
   with the bucket's listing and its records. The job keeps no cursor and
   raises no floor: a floor states a format version, and a path can be declared
   after any run.
5. **The primitives do not decide by version for the job.** The L0 migration
   returns early when no record is below the target version, and the re-encode
   when no part is. With the job's paths in the config both go on. The re-encode
   also stops for the job when the live record is not the one whose parts the job
   read. The version walk keeps both returns and does not make that check.
6. **A published record is never taken for the job's own.** A record key is
   derived from the inputs, and for a re-encode also from the record it
   supersedes, not from the path list. A part key holds the hash of the part's
   bytes, so two path lists give two keys. The job plans an L0 migration only for
   a bucket without a compaction record, and a re-encode from its newest record.
   So it finds a record under its own key when another process publishes the same
   inputs between the job's last listing and its record PUT, or when a store
   client repeats a PUT whose first attempt landed. That PUT creates and
   does not overwrite: the other record stays, and the job reports the bucket as
   `converged_on_another_record` and not as rewritten. The next run reads what
   that record serves.
7. **The re-encode needs `compaction-record` active at 2 or 3.** The job runs under
   the store's compat policy, which refuses a superseding record otherwise. That
   ends the run at the bucket, as it does the version walk.
8. **Skips the decision does not name.** A bucket that is not sealed, L0 records
   past the late-commit cutoff, L0 records served beside a compaction record, a
   claim that another process holds, records that change under the run, an input
   the writer refuses, a part index refusal, and an object this build cannot
   read. Each is reported with its reason. Only the objects that cannot be read or
   rewritten make the run fail, after its report.
9. **Indexes.** The job adds no POSTINGS for a path that no input indexes, and it
   builds no count index for any output. A count-index re-encode does not add one
   later, because it takes only parts below the version it writes.

A re-encode adds a link to the bucket's chain of superseding records, and a
`sweep` removes the superseded ones. The catalog refuses to resolve a chain of
more than 64 records. Only a changed declaration makes the job re-encode a bucket
again, so reaching that takes as many changes, each followed by a run, without a
sweep in between.

## Amendment (2027-01-01): body columns in the SQL engine library (issue #5763)

<!-- amendment-applies: sections="Decision" pointer="SQL-columns amendment" -->
<!-- amendment-supersedes: phrase="reported in the scan's decode phase as their own figures" pointer="SQL-columns amendment" -->
<!-- amendment-supersedes: phrase="`EXPLAIN` names the objects that took it" pointer="SQL-columns amendment" -->

Decision 6 is built in three parts. This part is the SQL engine library
(`crates/ravel-sql`, over `crates/ravel-logseg`): given a list with a body
column in it, a statement gets the column's values from every stored object.
Nothing gives it such a list in production (the server does since the server
amendment below). Part two is the server: the
declared-column overlay, the describe route and the tools that read the list.
Part three is pruning: skip index, statistics, postings and key index for a
body column. Until part three, a predicate on a body column is a residual
filter (see the pruning amendment below) and no aggregate over one is answered
from metadata.

Two sentences of decision 6 are corrected:

- **The fallback's figures are the scan's own, not the decode phase's.** A
  statement's cost split has no decode phase (`phase_costs_json` lists
  `resolve`, `plan`, `probe`, `scan`, `keyIndex` and `fetch`), and its entries
  count no rows. The figures are three counters of the scan, and
  `stats.pruning` carries them as `bodyPathFallbackObjects`,
  `bodyPathFallbackRows` and `bodyPathFallbackBodyBytes`. The bytes are the
  body text bytes scanned, decompressed.
- **A plan that ran names the objects, a plain `EXPLAIN` does not.** Which
  route an object takes is in its FIELD_DIR, and a plain `EXPLAIN` opens no
  object. The analysed plan names the first ten fallback objects in key order
  and counts the others.

Seven points the decision left open are settled:

1. **Name, path and type are separate.** A declared column has a source: an
   attribute, whose key is the SQL name, or a body path with its keys. No
   lookup by SQL name finds an attribute, a stamp, a `.cstat` entry, a KEY_IDX
   field or a posting list for a body column.
2. **The pair decides the route.** An object that lists the path at another
   type only is a fallback object. An object that lists the pair is not one, in a
   block without a page of the column either: the block's values are null.
3. **The body is fetched where it is read.** The selection of an object
   without the column has the body in place of it; the selection of an object
   with the column has the body only when the statement reads `body` itself.
   A block that has neither is a typed internal error.
4. **No late materialization.** A TopK that projects or filters on a body
   column is not split into a narrow scan and a row fetch. The fetch builds rows
   from records, and a record does not say which route its object takes.
5. **The Flight ticket carries the source.** A ticket with a body column is
   version 13, over the layout of the version it would otherwise have. A ticket
   without one has the bytes it had. An older worker refuses version 13.
6. **One name, one column.** A list that gives the `logs` table two columns of
   one name, a fixed column's name included, is a typed validation error. Which
   of two declarations wins is for the caller that builds the list.
7. **Width.** The estimate that chooses between a ranged and a whole read
   counts a body column as one column, for a fallback object too, so it
   understates what a fallback object needs. It decides how the bytes are
   fetched and not which.

## Amendment (2027-01-01): a predicate on a body column prunes blocks (issue #5763)

<!-- amendment-applies: sections="Decision" pointer="pruning amendment" -->
<!-- amendment-supersedes: phrase="index, statistics, postings and key index apply as they do to a" pointer="pruning amendment" -->
<!-- amendment-supersedes: phrase="Until part three, a predicate on a body column is a residual" pointer="pruning amendment" -->

Part three of decision 6 is built for what an object says about itself: its skip
index and its postings. The predicate table is in docs/query-engine.md, "Declared
body columns". Three points the decision left open are settled.

1. **An object prunes by the pair it lists, or not at all.** A predicate carries
   the path and the type of its value, in a selector of its own
   (`FieldSel::BodyPath`). It is resolved against the body paths in FIELD_DIR, in
   one function that the reader and the block fetcher share. An object without
   the pair, one that lists the path at another type included, keeps every block:
   its bodies may hold what its directory does not name. A name does not resolve
   a body path, so neither an attribute of the SQL name nor one of the reserved
   encoded name prunes for it. The predicate is prune-only in every object and its
   filter stays above the scan, because the objects on the fallback route are not
   filtered by it.
2. **What describes an object from outside stays unused.** Commit stamps,
   `.cstat` entries, `.npost` postings, `.kidx` leaves and the object's own
   KEY_IDX section are read for no body column. No object is dropped for such a
   predicate before its footer is read, and no aggregate over a body column is
   answered from metadata.
   These records know a column by name, and one written before the reserved prefix
   was reserved can hold an attribute under it, so using one needs the object's
   own list first, which is what opening the footer gives. A distributed slice's
   ticket does not carry the predicate either: a field for it would be a new ticket
   version, and without it a worker reads more blocks and returns the same rows.
3. **The merged-view rule does not apply.** A string equality on an attribute
   prunes nothing in an object that also has a column of that name at another
   type, because `attrs[...]` compares every type as text. A body column has one
   type, a value of another type is null in it, and no SQL surface shows a body
   value as text. So the `(path, str)` column holds every row a string equality
   can keep, whatever else the object lists the path at, and it prunes
   (`a_path_listed_at_another_type_prunes_nothing`, its last part).

## Amendment (2027-01-01): body columns on the server (issue #5763)

<!-- amendment-applies: sections="Decision|Amendment (2026-12-30): the declaration's proto shape, name and limits (issue #5759)|Amendment (2027-01-01): body columns in the SQL engine library (issue #5763)" pointer="server amendment" -->
<!-- amendment-supersedes: phrase="Nothing gives it such a list in production" pointer="server amendment" -->
<!-- amendment-supersedes: phrase="decides what a name used by both resolves to" pointer="server amendment" -->

Part two of decision 6 is built. A server gives the SQL engine a tenant's
declared body paths as columns of `logs`, so SQL, ES|QL, Flight SQL and the MCP
tools can name them. Six points are settled:

1. **The body paths apply whatever the attribute list is.** ADR-0090 gives three
   cases for attributes: the record has a list, the record has an empty list, or
   the record has none and the server's flags apply. The record's body paths
   follow the attribute columns in all three. No flag declares a body path, so the
   record is their only source, and the rule that an empty attribute list means
   no attribute columns says nothing about them. Attributes and body paths come
   from one read of the record and share one cache entry.
2. **The body path has the name.** The record refuses a body path with the name of
   one of its own attribute columns, but it does not know the server's flags. When
   a flag attribute has the SQL name of a body path, the attribute is left out of
   that tenant's list, because the engine refuses a list with two columns of one
   name for every `logs` statement. The attribute stays readable as
   `attrs['<name>']`; a body path has no other name. The server logs the tenant,
   the attribute and the path once per tenant and name in a process.
3. **A stored list that the rules refuse does not fail a query.** It is handled as
   ADR-0090 handles a malformed attribute list: the last good declaration, or the
   flags when there is none, and the stale-fallback counter moves. The whole
   record is set aside, not the one list, so no list mixes an old declaration
   with a new one.
4. **The MCP cursor digest covers the source and the path.** A cursor pins a
   digest of the declared columns (ADR-1374). A body column adds a tag and the
   keys of its path to its bytes, so a walk expires when a name moves from an
   attribute to a body path or reads another path under the same name and type.
   An attribute column has the bytes it had, so a cursor of a tenant without body
   paths is redeemed across the upgrade, and the cursor version does not change.
5. **One mapping.** `tenant_columns` in `ravel-server` turns a record into the
   list, for the server, `ravel-cli sql explain` and the SQL latency bench. The two
   tools see no flags and stop on a refused list instead of falling back.
6. **Describe is an MCP tool and a service call.** `ravel_describe_data` lists a
   body column with the declared columns and adds its path as an array of keys. No
   HTTP route answers a describe call.

## Amendment (2027-01-01): the suggest command as built (issue #5764)

<!-- amendment-applies: sections="Decision" pointer="suggest amendment" -->
<!-- amendment-supersedes: phrase="`ravel-cli logs body-paths suggest`" pointer="suggest amendment" -->

Decision 2 names the command `ravel-cli logs body-paths suggest`. It is
`ravel-cli body-path suggest`, beside `declare`, `list` and `remove`
(`services/ravel-cli/src/body_path_suggest.rs`).

**What a path and a type are.** `walk_body_paths` in `ravel-logseg` visits every
value of a body that is not an object, with the scanner that `body_path_value`
runs, and a property test holds the two to each other on generated bodies. So an
object is not a value and its members are paths, an array is a value of no
declarable type and is not entered, and of a repeated key the first occurrence
counts.

**The share is over the sampled records**, and a record whose body is not JSON is
one of them. A share over the records with a JSON body would call a path common
in a tenant that mostly sends text.

**The sample.** The objects are those of one catalog snapshot over the window, as
`export` resolves it: retention tombstones, superseded objects and pending
erasures are applied as for a query. `--max-objects` (20) of them are chosen by
time: old hours are compacted into few objects and the last hour has one for each
flush and shard, so a choice at even distances in a sorted list would come almost
whole from the last hour. The time of an object is that of its last record, or the
end of the window when that is earlier, because one late record stretches the range
of a new object back over old hours. The span from the first to the last of these
times has one evenly spaced instant for each object to take, and each instant,
oldest first, takes the nearest object not taken yet, of two equally near the
earlier, and at the same time the one with the smaller key. `--max-records` (10,000) is split evenly over the objects
taken, and what a small one has no records for goes to larger ones; a split by
record count would give one compacted object almost all of it. The price is that the
share gives a record of a small object more weight. Inside an object, blocks and
then the records of a block are taken at even distances, because an object is
sorted by log stream. There is no random choice, so the same bucket, window and
limits give the same sample. The output says how many objects the window has, how
many objects and records were read, and which limit left something out.

**What is read.** `--max-objects` does not bound the size of the objects, and
`--max-records` bounds the bodies scanned and not the bytes read: the fetcher has
every block that the window overlaps before the first record is taken. Each object
taken gives at least one record, so a `--max-records` below `--max-objects` limits
the objects too. The output gives the GET
calls of the log objects and the bytes they returned.

**The limit on distinct paths** is 10,000, and 16 MiB of key bytes, for a tenant
that uses identifiers as keys. A path is held from its first record or never, so
the counts of a path that is printed are complete. Some paths first seen after a
limit is reached are left out; a short one can still fit under the limit on key
bytes. The output gives the number of records that had a path the limits left out,
which bounds the count of each missing one. The price is that a frequent path that
first appears late can be missing. The held paths are a tree by key, and each key
of a body is looked up once below the one before it, so the work for a body is
linear in its size.

**Names.** The command printed for the first path that can be declared uses
`body_` and the ASCII letters and digits of the keys in lower case, with a number
when that is taken. No SQL keyword starts with `body_`, so the name needs no
quotes, and it is never `message` or `@timestamp`, which ES|QL reads as the log
body and the record time. `body-path declare` stores those two names if asked,
and prints a note.

**It writes nothing**: no audit object, no claim, no config record. Like `export`
it does not check the lifecycle state of the tenant, and it takes no KMS flag,
because a GET names no key. Its output shows key names, which can be personal
data, and no value.

**The end-to-end proof.** A test of `services/ravel-server` runs the built
`ravel-cli` and `ravel-server` as processes over one S3 endpoint: activate
`rlog` 6, declare, send a map body and a JSON string body, and filter over HTTP
SQL, with the three fallback figures 0 for logs sent after the declaration and
exact for logs sent before it. The measurement of requests and wire bytes on a
real object store (decision 1) is not done and stays open on #5699. (Done since:
see the measurement amendment.)

## Amendment (2027-01-01): the measurement on a real object store (issue #5764)

<!-- amendment-applies: sections="Decision|Amendment (2027-01-01): the suggest command as built (issue #5764)" pointer="measurement amendment" -->
<!-- amendment-supersedes: phrase="is not done and stays open on #5699" pointer="measurement amendment" -->

**On uncompacted objects a declared path saves CPU. It does not save S3 bytes,
requests or wall time.** The run used two tenants with the same 10,000,000
records, 308-byte JSON bodies, S3 Standard in the same region, 16 cores, caches
and maintenance off, and build `eef3e403a`. One tenant declared three paths
before the load. The bands were written on #5699 before the run. All 160 answers
were equal to the generator's counts.

| Figure | Band | Result | Source |
|---|---|---|---|
| Stored log bytes, with the columns over without | 1.02 to 1.15 | 1.087 | result comment 8284839345 on #5699, measured 2027-01-01 |
| Data GETs per object, default fetch policy | 1.0 to 1.1 | 1.0 | result comment 8284839345 on #5699, measured 2027-01-01 |
| Wire bytes, column over regex, default fetch policy | 1.02 to 1.15 | 1.087 | result comment 8284839345 on #5699, measured 2027-01-01 |
| Wire bytes, column over regex, `byte-minimal` | at most 0.35 | 1.079 to 1.081 (miss) | result comment 8284839345 on #5699, measured 2027-01-01 |
| Server CPU, regex over column, default fetch policy | 2 to 25 | 1.90, 2.81, 3.12, 4.51 (the first is a miss) | result comment 8284839345 on #5699, measured 2027-01-01 |
| Data GETs per object, column, `byte-minimal` | 2 to 6 | 2.89, 2.00, 1.98, 1.98 (the last two are misses) | result comment 8284839345 on #5699, measured 2027-01-01 |
| Server CPU, fallback over regex, default fetch policy | 1.2 to 2.5 for the first statement, none for the others | 1.73, 1.59, 1.36, 0.93 | result comment 8284839345 on #5699, measured 2027-01-01 |
| Wall time, regex over column, default fetch policy | 1.0 to 3.0 | 1.00, 0.98, 1.00, 1.05 (the second is a miss; no gain) | result comment 8284839345 on #5699, measured 2027-01-01 |

Where a row has four results, they are in statement order: `user.id` equals a
value, `status` equals a value, `ok` is true, and a count per `status`.

**Why no bytes are saved.** The objects averaged 1.3 to 1.5 MB. The default
policy reads an object whole up to 18,900,000 bytes. `byte-minimal` merges two
ranges that are at most one request cost apart, 1,887,437 bytes
(`effective_coalesce_gap`, `crates/ravel-query/src/log_fetcher.rs`), which is
more than these objects hold, so it read them whole too, after a probe. That
cause is read from the code and the byte counts, not proved by a second variant.

**What this changes.** Nothing in the decisions. It limits the claim: the ratios
of 19.7 to 33.9 in the Context are for the reader alone, and through SQL on a
real store they are 1.9 to 4.5. Logs that answer through the fallback cost more
CPU than the regular expression for three of the four statements, so a
declaration pays once most of the queried logs have the column.

**Not measured:** compacted objects above the break-even, where a query can read
one column (#5963); an indexed path; warm caches; concurrent queries; demand.
