# ADR-5696: Defaults and ADR links are checked by a machine

Status: Accepted (2026-12-30). Issue #5696 (epic). No persistent format
changes.

Amends: ADR-1040 (decision 3)

## Context

Agents read the guides, the specs and the ADRs as instructions. A stale
sentence in one of them is wrong input to the next task. Two classes of
fact still rest on review alone.

**Numeric defaults.** About 250 rows in hand-written tables across 16
documents state a default (a cadence, a cap, a budget, a window), and more
are stated in prose. Five figures are pinned by a test
(`services/ravel-server/tests/consistency_model_defaults.rs`).
`scripts/check_docs.py` cannot evaluate a number (#1655). The two generated
flag pages (`docs/reference/ravel-server-flags.md`,
`docs/reference/ravel-cli-flags.md`) come from the clap definition, but
their Default cell is blank on 152 of 230 server rows and 301 of 361 CLI
rows (measured on `main` at 28ff8b8cd; the CLI figure includes 23
positional-argument rows, all blank, so its flag rows are 278 of 338; both
pages have grown since). A sample of the blank rows shows three kinds: a
switch that is off unless given, an optional value with no default, and an `Option` field that
startup resolves to a constant, where the default is stated only in the
help prose ("Omitted defaults to
`ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL` (10s)").

`ravel-cli load --pipeline-depth` is one such row: its cell is blank, the
default is derived, and `docs/consistency-model.md` still says the loader
default is `--pipeline-depth 1` (#1873, item 3).

A cargo test that reads a guide does not close the gap by itself. CI skips
every compiling job on a change of prose alone unless the changed file is
in the `test_read_docs` list in `.github/workflows/ci.yml`. A pull request
that edits only a guide outside that list would not run the test written to
catch it.

**ADR relationships.** 239 ADR files on `main` at 28ff8b8cd, all with a
status on line 3. A script
over each file's header and index row found 86 pairs where one ADR says it
amends or supersedes another. In 60 of them the older ADR names the newer
one neither in its first 40 lines nor in its index status cell. An agent
that opens the older ADR reads a decision that has moved and is not told.
`scripts/guards/check-amendment-integrity.sh` checks an amendment section
against its own file and never looks at a second ADR. `check_adrindex`
checks that each ADR is listed once and never reads the status cell; ten
rows differ from their file (#4870). The README lists three status values
and the index uses a fourth ("Amended by").

Three open contradictions show the limit of any check keyed on a
declaration. ADR-4233 says a HEAD change always bumps the HEAD version and
ADR-0913 says its HEAD field 12 needs no bump, and neither file names the
other (#4876). ADR-3694 sets a second trigger for scheduling L2 while its
header says it amends ADR-0020 "and nothing else" (#4867). ADRs 0010, 0050
and 0018 state the GC horizon with two terms while the code and the
normative docs have three, and no ADR made that change (#3013).

The feature matrix and the `/metrics` families are already gated (#1656 by
#5023, #1657 by #5024). This ADR leaves both alone.

## Decision

```mermaid
flowchart LR
  subgraph code[Rust, the source of truth]
    clap[clap definitions<br/>ravel-server, ravel-cli]
    reg[documented_defaults<br/>named constants and<br/>startup-resolved defaults]
  end
  subgraph gen[Generated, checked in]
    flags[flag pages<br/>Default cell never blank]
    man[defaults manifests<br/>one per binary]
  end
  subgraph prose[Hand-written]
    guides[guides and specs<br/>pin markers]
    adrs[ADR files and index<br/>Amends / Amended-by lines]
  end
  clap --> flags
  clap --> man
  reg --> flags
  reg --> man
  test[cargo test, bless with<br/>RAVEL_UPDATE_CLI_REFERENCE] -. fails when stale .-> gen
  man --> pin[check_docs.py PIN<br/>no build]
  guides --> pin
  adrs --> link[check_docs.py ADRLINK<br/>no build, whole tree]
  pin --> ci[doc-scripts job: push to main,<br/>pull request, merge queue]
  link --> ci
```

### 1. A defaults manifest per binary, generated from code

Each binary gets a generated manifest beside its flag page under
`docs/reference/`: one for `ravel-server`, one for `ravel-cli`, later one
for `ravel-operator`. One file per binary, so each has one test that writes
it and the tasks that add them do not share a file. A manifest has one row
per default: `key`, `value`, `unit`, `source`. It has two sources.

- Every flag of `ravel-server` and `ravel-cli`, keyed `server:--flag` or
  `cli:<subcommand>:--flag`, from the same `clap::Command` walk that renders
  the flag pages.
- A `documented_defaults()` list in each service crate: named constants a
  document states that are not a flag default (for example
  `clock_skew_allowance`, the GC horizon terms, `max_segments`), and the
  constant an `Option` flag resolves to at startup. Each entry names the
  constant by path, so renaming or removing it fails to compile.

The existing test that keeps a flag page current also keeps that binary's
manifest current, under the same `RAVEL_UPDATE_CLI_REFERENCE` variable. A
changed constant with a stale manifest fails `cargo test`.

The flag pages render from a build with no optional cargo feature, and the
manifest does the same. The test compares only in that build and is
compiled out under any feature that adds a flag, as the flag page test is
today. A flag that exists only in a feature build has no manifest key; a
document that states its default carries `pin-allow` with that reason.
(The constant behind such a flag can still have a row: see the feature
constant amendment below. The constants of two optional crates have a
manifest of their own: see the optional crate amendment below.)

A numeric value is normalised to one base unit per kind (nanoseconds,
bytes, a count, parts per million), so the build-free check compares
integers for those kinds. Binary and decimal byte units are distinct: `GiB`
is 2^30 and `GB` is 10^9, so the GB/GiB slips #1655 names fail. A default
that is not a number (an address, an enum word, a path) has the unit
`text`, and the check compares it as an exact string. A flag with no value
to state has no manifest row: a switch, a required flag, a flag with no
default, and a flag whose default is derived at run time (decision 2).

Operator CRD defaults (68 rows in `docs/guides/kubernetes.md`) join the
manifest through the same list in `ravel-operator`, in a later task than
the two services.

### 2. The Default cell is never blank

Every row of the two flag pages has one of: a value; `off` for a switch;
`none` for an optional flag with no default; `required`; a resolved value
taken from `documented_defaults()` and marked as resolved at startup; or
`derived` for a default computed at run time from the host or from other
flags, as `ravel-cli load --pipeline-depth` is. A `derived` flag is listed
by name in `documented_defaults()` with no value, its help states the
rule, and a document that states a figure for it carries `pin-allow`,
since no one number is the default.

The word in the cell is never a fallback. `off` and `required` follow from
the clap definition. Every other flag with no clap default is listed by
name in `documented_defaults()` as resolved, derived or none, and the
reference test fails on a flag that is not listed, so a new `Option` flag
cannot render as `none` because nobody classified it. The test also fails
on a blank cell, and on a `none` flag whose help says "defaults to",
"default is" or "derived", unless the flag is in the test's exception
list with a reason (a path flag whose help uses "derived" about a key, or
about another flag, has no default of its own). Expected at close: 0 blank cells, whatever the
row count is then.

### 3. Pin markers in hand-written documents

A figure in a guide or spec is tied to a manifest key by a marker on the
same line or table row:

```
| `--shards` | 4 <!-- pin: server:--shards --> |
The horizon defaults to 25 h 5 min <!-- pin: const:gc.default_protection_horizon -->.
```

`check_docs.py` gains rule `PIN`, which needs no build:

- The figure next to a marker, parsed with its unit, equals the manifest
  value for that key. An unknown key, an unparseable figure, or a marker
  with no figure beside it is a finding. For a key whose unit is `text`,
  the code span nearest before the marker, without its backticks, equals
  the manifest value exactly.
- Every data row of a table whose header has a column named "Default" has a
  marker or `<!-- pin-allow: <reason> -->`. A reason is required.
- Outside a table the rule reads a paragraph with its lines joined, so a
  wrapped sentence is one sentence. A sentence in which the word "default"
  or "defaults" (any case) is followed, within six words, by a number is a
  match, and each match has its own marker or allow, placed after that
  number and before the next match. A sentence that states three defaults
  needs three. The number may carry a unit or not: "default 5
  min", "defaults to `--pipeline-depth 1`" and "default 8,192" all match.
  A number that is part of an issue reference (`#123`), an ADR number or a
  dotted version does not count. This is the budget for prose: it catches
  the sentence shape the two wrong figures of #1311 had, and it does not
  try to find a default stated without the word.
- Scope: `docs/guides/**`, `docs/consistency-model.md`, `docs/ingest.md`,
  `docs/catalog-and-mvcc.md`, `docs/deletion-and-gc.md`,
  `docs/query-engine.md`, `docs/object-store-contract.md`,
  `docs/reference/mcp.md`. Generated pages and ADRs are out of scope.
- The rule prints the number of markers checked and fails if it is zero or
  below a floor written in the script, so an edit that makes the rule match
  nothing fails instead of passing.

The documentation gate step in `doc-scripts-rest` runs on every push to
`main`, pull request and merge queue entry, prose-only changes included, so
a pull request that edits only a guide is checked. The manifest is kept
current by a cargo test, so a pull request that edits only a constant is
checked. Neither side depends on the `test_read_docs` list.

This replaces one line of #1655's acceptance. A changed constant fails
`cargo test` on the stale manifest; the guide that disagrees with the
regenerated manifest fails `check_docs.py`, not `cargo test`.
`scripts/gates.sh` does not run `check_docs.py` today. It gains a step that
runs it, so a local merge gate sees both rules.

`consistency_model_defaults.rs` and the record-cache figure guard stay as
they are. Their figures gain markers too; removing the older checks is not
part of this ADR.

### 4. ADR relationships are declared in a fixed form, both ways

Free-form "Amends ADR-N" prose in a status line stays legal to read but no
longer counts. A relationship is declared on its own line in the header
(the text before the first `## `):

```
Amends: ADR-1040 (decision 3), ADR-1658
Supersedes: ADR-0050 (section 6)
Amended-by: ADR-5696
Superseded-by: ADR-0066
```

`check_docs.py` gains rule `ADRLINK`, over the whole tree, with no build
and no git range:

- **Symmetry.** If A has `Amends: ADR-B`, B has `Amended-by: ADR-A`, and
  the reverse. The same for `Supersedes` and `Superseded-by`.
- **Index.** The status cell of an ADR's row in `docs/adrs/README.md`
  starts with the first word of the file's status (Proposed, Accepted or
  Superseded), carries the file's date when the file's status line has one,
  and names every ADR in the file's `Amended-by` and `Superseded-by` lines.
  This is #4870's check, kept. (One row is exempt from part of this: see the
  frozen row amendment below.)
- **Whole supersession.** A file with a `Superseded-by` line that carries
  no parenthesised scope has the status word Superseded.
- **No stragglers.** A header or index row that says "amends", "amended
  by", "supersedes" or "superseded by" followed by an ADR number, with no
  structured line for that pair, is a finding. This is what makes the
  migration complete instead of partial.
- **Every ADR declares.** Every ADR file has an `Amends:` line.
  `Amends: none` is allowed, and the backfill writes it on each file that
  amends nothing. An ADR's number is its issue's number and says nothing
  about when it was written, so the rule has no cut-off: the author of any
  new ADR has to write the word.
- The rule prints the pairs checked and fails below a floor, as `PIN` does.

A whole-tree symmetric rule gives "in the same commit" without a range
check: a pull request that adds the forward line and not the back line is
red, on every event, not only `pull_request`.

The `Amended-by` and `Superseded-by` lines are metadata, not decision text.
Adding one to an Accepted ADR is not an in-place edit of a decision, and
`docs/adrs/README.md` says so. The status list in the README becomes
Proposed, Accepted, Superseded, each with optional qualifiers after the
word; "Amended by" stops being a status and moves to the `Amended-by`
line and the tail of the cell.

The guard and the backfill of all current pairs (86 measured, more once
body-only declarations are read) land in one pull request, since the rule
is red until the tree is symmetric.

### 5. What the link rule does not do, and the three cases it misses

`ADRLINK` checks declared relationships. It cannot find two ADRs that
disagree when neither says so. The three open cases are fixed by hand and
then declared, so the rule holds them from then on:

- **#4876.** ADR-4233 governs. ADR-0913 gets a dated correction section:
  HEAD field 12 raises the HEAD version exactly when a HEAD carries it;
  "no format version bump" stands for the new object kind and key suffix
  only. ADR-4233 gains `Amends: ADR-0913 (section 4a)`.
- **#3013.** ADRs 0010, 0050 and 0018 each get a dated correction section
  giving the three-term horizon and pointing at
  `docs/catalog-and-mvcc.md`. No ADR made the change, so there is no
  `Amended-by` line; the section's marker carries the pointer.
- **#4867.** The owner decided both points at this ADR's approval
  (2026-12-30). ADR-3694 is Accepted, dated 2026-11-13, the day its epic
  closed with decisions 1 to 3 shipped. ADR-0593's gate governs the
  scheduling of L2: L1 bytes above 80% of L0 bytes, which the compaction
  bench reports. ADR-3694 decision 6's second trigger (40% of a
  statement's GETs) was never measured and is withdrawn in a dated section
  of ADR-3694, which also points decision 8's condition at the matrix in
  `docs/query-engine.md`. ADR-0593 decision 5 stands unchanged, so
  ADR-3694 does not declare that it amends it. What survives of ADR-3694
  decision 6 is its two additions to ADR-0593's implementation order
  (resolve the `CompactionRecord` version collision first; keep
  `max_run_span_hours` on L2 parts), so ADR-3694 gains
  `Amends: ADR-0593 (decision 6)` beside ADR-0020, and ADR-0593 the line
  back.
- **#4870.** Nine index rows take their file's wording. The ADR-2023 row
  stays as it is, by the same owner decision: its file's status line has
  no date, so the index rule has no date to compare.

#1873 lists seven items. Read against `main` on 2026-12-30: four are
already fixed (the ADR-1195 row, the `log_router.rs` comment, the operator
crate doc, the stamp writers sentence), one is a ticket's claim and not a
document, and two stand: the listing bound in `docs/guides/ingest.md`
(`now + max_future_skew`, where `window_hour_bounds` adds
`clock_skew_allowance`) and the loader default in
`docs/consistency-model.md`. The listing bound is corrected and pinned.
The loader sentence is corrected to describe the derived depth, with
`pin-allow` if it states a figure, since a derived flag has no key.

## Rejected alternatives

- **Generate the guides' default tables from code.** The tables sit inside
  explanatory prose and carry per-row notes; 16 documents would each need
  generated blocks, and the prose around a block would still state figures.
  A marker pins the figure where it is written and costs one comment.
- **One cargo test per guide, as #1655 proposed.** CI skips compiling jobs
  on prose-only changes unless the file is in a hand-kept list, so the test
  would not run on the edit it exists for. Extending the list makes every
  guide edit pay for a full compile and leaves a list to forget. The
  manifest splits the check so each half runs where its input changes.
- **A registry or macro for `/metrics` families, with a generated
  reference.** #5024 already gates names in both directions with a
  build-free rule. Rewriting 421 literals in `metrics.rs` to move the same
  check into Rust buys no new property.
- **A git-range guard ("a new ADR must touch the ADR it amends").** The
  range guards run on `pull_request` only, cannot see a tree that is
  already asymmetric, and would leave the 60 existing gaps in place.
- **A registry of invariants that an ADR must cite when it changes one.**
  Nothing machine-readable lists the invariants today; CLAUDE.md states
  them as prose. A registry would be a second hand-kept copy, which is the
  problem being removed. `Amends: none` forces the question at authoring
  time at no such cost. This leaves undeclared contradictions to review,
  and section 5 says so.
- **Extend `check-amendment-integrity.sh` across files.** It is 476 lines
  of bash built around one file's sections and markers. The index and
  status parsing already live in `check_docs.py`, with unit tests.

## Consequences

- A constant that a document states cannot change without the manifest and
  the document changing in the same pull request.
- Each new default table row and each prose default needs a marker or a
  written reason. Authors pay one comment per figure.
- `documented_defaults()` is a hand-kept list of which constants are
  documented. A constant left off the list is caught only when a document
  pins a key that does not exist. A default that is neither a flag nor
  listed nor stated with the word "default" is not caught.
- Outside a table, the pin rule needs the word "default" within six words
  before the number, in one sentence. A figure stated before the word ("4
  shards by default"), further from it, or in the next sentence is left to
  review. A reviewer's rough count on the in-scope files found 79 prose
  default lines with a unit and 66 without; both kinds are in the rule.
- No ADR has a structured line today. Every ADR file gains an `Amends:`
  line, and every target of a measured pair gains an `Amended-by` or
  `Superseded-by` line. No decision text changes.
- `scripts/gates.sh` gains a `check_docs.py` step. `bin/agent-cli
  docs-check` runs both rules locally without a build.
- Two ADRs disagreeing without a declaration is still possible. The
  fleet review and the checkpoint review remain the check for that.
- Acceptance figures, each printed once and asserted: 0 blank Default
  cells; 0 asymmetric pairs; 0 index rows that differ; every in-scope
  default row pinned or allowed, with the allow count reported.

## Amendment (2026-12-30, #5701): ADR-2023's index row does not name its amenders

<!-- amendment-applies: sections="4. ADR relationships are declared in a fixed form, both ways" pointer="frozen row amendment" -->

This is the frozen row amendment. Decision 4 says the index status cell
names every ADR in the file's `Amended-by` line, with no exception.
ADR-2023's row is frozen by owner ruling, so it does not name ADR-2414 and
ADR-2677, which amend that ADR.

Only the names of ADR-2023's `Amended-by` line are exempt. Its status word,
the names of a `Superseded-by` line and the lines on both ADRs are checked as
for any other row. A row's date is compared only when the file's status line
carries one. ADR-2023's does not, so the date in its row is not checked. The
exemption list is `ADRLINK_FROZEN_ROWS` in `scripts/check_docs.py`.

Refs: #5701

## Amendment (2026-12-30, #5785): a constant behind a feature-only flag may have a row

<!-- amendment-applies: sections="1. A defaults manifest per binary, generated from code" pointer="feature constant amendment" -->

This is the feature constant amendment. Decision 1 gives no manifest key to
a flag that exists only in a feature build, because the manifest renders
from a build with no optional feature and the flag is not in it. That rule
is about the flag's key. The constant the flag defaults to may have a
`const:` row when the constant itself compiles in every build: the manifest
is then the same in all of them, and a document that states the figure
carries a pin on that key. `const:otap.max_decoded_batch_bytes` is the one
such row today. Its flag, `--otap-max-decoded-batch-bytes`, has no
`server:` key. A constant that is itself behind a feature, or that lives in
an optional crate, has no row, and a document that states it carries
`pin-allow`. (The optional crate amendment below changes this for a crate
with a manifest of its own.)

As built on 2026-12-30: three manifests (183 rows for `ravel-server`, 124
for `ravel-cli`, 31 for `ravel-operator`), 442 pins and 191 allows over 29
documents, and 267 ADR pairs over 247 files. `scripts/check_docs.py` prints
the last three counts on every run and fails below the pin and pair floors
written in it.

Refs: #5785

## Amendment (2026-12-31, #5829): `ravel-mcp` and `ravel-sql` each have a manifest

<!-- amendment-applies: sections="1. A defaults manifest per binary, generated from code|Amendment (2026-12-30, #5785): a constant behind a feature-only flag may have a row" pointer="optional crate amendment" -->

This is the optional crate amendment. Both crates are optional dependencies
of `ravel-server`, so the server's manifest, rendered with no optional
feature, cannot name their constants. The documents stated 13 of them behind
26 `pin-allow` markers, and nothing compared those figures with the code.

Each of the two crates now has a manifest, written and compared by a test in
that crate under the same `RAVEL_UPDATE_CLI_REFERENCE` variable:
`docs/reference/ravel-mcp-defaults.tsv` (keys `const:mcp.*`) and
`docs/reference/ravel-sql-defaults.tsv` (keys `const:sql.*`). The server's
manifest does not change. A constant of another optional crate still has no
row until that crate has a manifest.

What decision 1 protects still holds. A row names only an item that compiles
in every build of its crate, so every build renders the same file. A constant
behind a cargo feature still has no row, and a document that states it
carries `pin-allow`.

Rejected: rendering the server's manifest with the features on, because every
other build would then have to skip the comparison; and stating the response
floor once in `docs/reference/mcp.md` in place of once per tool row, which
would remove 12 of the 26 allows and leave the other 14 unchecked.

As built on 2026-12-31: 8 rows for `ravel-mcp` and 5 for `ravel-sql`, and 514
pins and 188 allows over 30 documents.

Refs: #5829
