# Report-only bench tools

Tools in `crates/ravel-bench` that measure a question and write a report. They
change nothing any crate writes or reads, and they have no pass/fail band of
their own beyond the consistency checks each one states.

## logbody_report

Issue #2977. It measures, over a corpus of log lines, three things a log body
format change would need numbers for before anyone builds it:

1. **Substring needles.** For each needle: the total block count, the blocks
   holding an exact byte-substring match (and the matching line count), the
   blocks the production word-token Bloom keeps when the needle is a single
   token (otherwise `"not applicable: not a single token"`), and the blocks a
   per-block trigram Bloom over the distinct byte trigrams of the block's
   bodies keeps at false-positive targets 1% and 0.1%. `trigram_sizing` gives
   that filter's bytes per block and its share of the compressed object bytes,
   and the false-positive keeps against the exact count. The trigram filter is
   built in the module (`logbody_report::trigram`); there is no production
   trigram index. `trigram_set_blocks` counts the blocks whose exact trigram
   set holds every needle trigram, which is what ADR-0105's exact postings
   (GRAM_IDX, reserved and not implemented) would keep.
2. **Body pages.** Per block: the body page PAGE_DIR records, the block-local
   page the writer computes (tag 1 or 7) and its decode throughput, and a
   template split encoded with the production encoders: the block's distinct
   templates as one string page, each row's template index as one integer
   page, and every variable in row order as one string page. The split rule is
   printed in the report as `body_encoding.template_rule` and is the `RULE`
   constant in `logbody_report::template`. The three pages' sum is compared
   with the block-local page and with PAGE_DIR's body pages plus their
   row-group dictionary pages. Every line is rebuilt from the decoded pages
   and compared byte for byte; `mismatch_count` must be 0.
3. **Integer pages.** For `ts`, `stream_ref`, `severity_num`, and `flags`: the
   PAGE_DIR page size against a FastLanes-style transposed bit-packed layout
   (1024-value vectors, 16 lanes, scalar code; frame-of-reference and
   lane-delta variants), with decode throughput for all three. A FastLanes
   page pads its last vector to 1024 values, so its throughput is given twice:
   over the page's real values, and over `padded_values`, the values it
   unpacks. The two differ only on a page that is not a multiple of 1024
   values, which is every page when `--block-records` is under 1024.
   `observed_ts` is listed under `excluded` when the writer stores it as a
   column reference.

Each record is one corpus line as its body, in one stream, with a strictly
increasing synthetic timestamp; the report's `stamp` states the exact rules.
Records are written with `RlogWriter` at the production block size unless
`--block-records` says otherwise, and read back with `RlogReader`; a body that
reads back different from its line fails the run.

### Running it

```sh
cargo run --release -p ravel-bench --bin logbody_report -- \
  --corpus HDFS.log.gz --needles needles.txt --out logbody-hdfs.json
```

`--corpus` takes plain text or gzip (by the `.gz` extension). `--needles` is
one needle per line, kept verbatim except the line ending; empty lines are
skipped. `--max-lines N` stops early. `--decode-runs` (default 5) sets how many
timed decodes each throughput figure takes the median of. `--block-records`
and `--object-records` override the block size and the records per object.
The binary writes the report even when it finds a problem (an empty section, a
template mismatch), then exits 1; it exits 0 only when every section has
figures and every body rebuilt. A run error (an unreadable input, a body or
integer page that reads back different from what was written) exits 1 without
a report.

The `stamp` section records the corpus path, the line count, the corpus
file's byte count and sha256 (of the file as stored, so of the compressed
bytes for `.gz`), the stored body bytes, the git sha (`GITHUB_SHA`, else `git
rev-parse HEAD` in the working directory, else `unknown`), the CPU model, the
block geometry, and the run date.

A small corpus and needle set live in `crates/ravel-bench/fixtures/logbody/`;
the module's tests run the report over them at 64 records per block.

### Corpora

The intended corpora are the LogHub datasets from
[logpai/loghub](https://github.com/logpai/loghub): HDFS, BGL, and Apache.
They are not checked in. Results are posted on issue #2977, each with its
report's `stamp`.

### REI arm (selected n-gram index)

Issue #3709 (ADR-3692 Plan row T11). With `--rei-needles` and
`--rei-corpus`, the report also measures a REI-style selected-gram block
index against the exact per-block trigram set, over the same blocks, and
prints a pre-registered go/no-go. The selection rule, the two arms, the
figures and the CPU clock are in the module doc of
`crates/ravel-bench/src/logbody/mod.rs`. The selected arm's grams are 3 to 6
byte substrings of the corpus's template needles, kept when at most 10% of
blocks hold them (`--rei-df-threshold`), dropping one a kept shorter
substring already matches block for block, rarest first under a byte cap of
5% of the compressed object bytes (`--rei-budget-share`); `--rei-max-gram`
sets the longest gram (3 to 7). The needles file pins all three per corpus;
a run passing any other value is refused before the corpus is read, and the
report's first line states the values it ran with. An exact residual scan
gives the true holders, and an arm that drops a holding block fails the run.

The needles and every band live in
`crates/ravel-bench/fixtures/logbody/rei_needles.toml`: per corpus (HDFS, BGL,
OpenSSH and Apache from LogHub), its block geometry, five template needles
and one id needle, each with the reason it was chosen. The id needle is the
negative control and is not part of the selection workload. Every figure is
printed once as `rei figure KEY = VALUE band [LOW, HIGH] ok|MISS`; a figure
that is missing, printed twice or outside its band exits 1, after the report
is written.

```sh
cargo run --release -p ravel-bench --bin logbody_report -- \
  --corpus HDFS.log --needles crates/ravel-bench/fixtures/logbody/needles.txt \
  --out hdfs.json --rei-needles crates/ravel-bench/fixtures/logbody/rei_needles.toml \
  --rei-corpus hdfs
cargo run --release -p ravel-bench --bin logbody_report -- \
  --rei-needles crates/ravel-bench/fixtures/logbody/rei_needles.toml \
  --rei-decide hdfs.json bgl.json ssh.json apache.json
```

`--block-records` defaults to the corpus's pre-registered value and a run
with any other value is refused. The per-corpus decision is GO when the
selected arm keeps at most 10% of blocks on at least 3 of the 5 template
needles, its index is at most 5% of the compressed bytes, and its build CPU
is at most twice zstd's over the same blocks. `--rei-decide` reads written
reports and prints the overall line: GO only when every pre-registered corpus
has exactly one report, that report is GO, and it has no band miss; it exits
0 only on GO. The 2026-11-04 run's output is committed as
`crates/ravel-bench/fixtures/logbody/rei_run_2026-11-04.txt`.

## string_fingerprint_report

Issue #3710 (ADR-3692 Plan row T12), the sibling experiment to the REI arm
above (T11): a report-only measurement of a learned, conservative per-block
string summary for equality and `LIKE '%literal%'` predicates on a declared
`Str` column, against the production bloom and `Contains` baselines, with a
pre-registered go/no-go. Nothing outside the report reads or writes the
summary; no production format changes. The hypothesis under test
(arXiv:2507.10391, "Instance-Optimized String Fingerprints") is that a
lightweight, per-workload secondary index can approximate equality and
substring predicates soundly (never a false negative) and generalize past the
workload it was built from.

### The summary

`string_fingerprint::summary` cuts every value of a block into byte grams of
`gram_len` bytes and maps every possible gram to one bit of a per-block
bitset. A gram learned from the training workload owns a bit; every other
gram hashes into a shared fallback region (`Layout::bit_of`,
`summary.rs:100`). A block sets the bit of every gram it holds, and a literal
is pruned on a block when any of its grams maps to a clear bit (`survives`,
`summary.rs:210`). A block holding a value equal to or containing the literal
holds every one of its grams, so the test has no false negative for any
learned set and fallback size (`summary.rs:12-19`); the proptest
`survives_is_exactly_the_subset_test` (`summary.rs:543`) pins that, and
`measure` refuses a summary or baseline that keeps fewer blocks than hold the
literal.

The learned set is chosen greedily: each distinct gram of the training
literals is ranked by the number of training literals holding it times the
number of blocks lacking it (`summary.rs:356-360`), and grams are learned in
that order while `fallback_min_bits` fallback bits still fit the byte budget.
The budget is `budget_share` of the column's zstd-compressed bytes; what the
learned table leaves is spent on whole bytes of bitset per block, so
`summary_bytes_share` is at most `budget_share` by construction and the
question the run answers is what false-positive rate that budget buys.

Relation to arXiv:2507.10391 ("Instance-Optimized String Fingerprints",
Stoian, Thürauf, Zimmerer, van Renen, Kipf). What was checked, on 2026-11-05:
the abstract and the arXiv HTML body. The abstract says only that
fingerprints are a lightweight secondary index approximating `LIKE`
predicates, optimized for a workload by mixed-integer optimization and
generalizing to unseen predicates. The rest of this paragraph comes from the
body: the evaluation attaches a fingerprint column, one fixed-width
fingerprint per row (section 1, "Applications"; a per-partition use is
named there and block-level "string zonemaps" are left to section 4,
Future Work); each character is assigned to exactly one bin, one bit per
bin (section 2, constraint 1b of section 2.1), over single characters, with
larger n-grams also left to section 4; the partition is chosen by a
mixed-integer program solved with Gurobi over a seen workload (sections 2.1
and 3); and a pattern is tested with the subset test, which cannot produce
a false negative (sections 1, 2 and 3.1). This summary keeps the subset test
and the partition of every possible gram into bits (each learned gram is a
bin of one, the hash partitions the rest), and departs in three ways: one
bitset per RLOG block rather than per row, `gram_len`-byte grams rather than
characters, and a greedy rank rather than a solver (`summary.rs:21-31`).

### Workload

Per subject, `string_fingerprint::workload::draw` draws, from the subject's
own values with the pre-registered seed and before the summary is built, a
training set and a disjoint evaluation set: per kind, `literals_per_kind`
literals in each set, half present and half absent
(`workload.rs:254-265`). Present equality literals are values of
`gram_len..=eq_max_len` bytes; absent ones are such a value with one ASCII
letter or digit replaced, kept only when no value equals it. Present `LIKE`
literals are substrings of `like_min_len..=like_max_len` bytes; absent ones
are perturbed the same way, kept only when no block contains them. Every
literal of a kind is distinct, so no evaluation literal was a training
literal; evaluation literals do share grams with training literals, which is
the generalization being tested. They come from the same column, so "unseen"
means a literal not used at build time, not a different distribution.

`seen/*` figures are over the training literals and `unseen/*` over the
evaluation literals, never pooled. Each false-positive share is the pooled
count of (literal, block) pairs where a block that does not hold the literal
is kept, over all such pairs.

### Baselines

Each subject is written as a declared `Str` attribute with `RlogConfig`
defaults (block 8192 records, zstd level 3) and read back through
`ravel_logseg`'s reader:

- Equality: `ScanStats::blocks_after_bloom` per evaluation equality literal
  (`string_fingerprint_report.rs:485`). The writer builds no postings for a
  declared attribute, so equality pruning is skip index plus bloom, and the
  bloom only tests a literal of at most 64 bytes (`BLOOM_EXACT_MAX`,
  `mod.rs:67`). `production/equals/*` covers every evaluation equality
  literal; `bloom/equals/*` and `summary/equals_bloom_testable/*` cover the
  ones the bloom can test, counted in `eval_equals_bloom_testable`.
- `LIKE`: `ScanStats::contains_cells_tested` from a full scan that selects the
  column (`ColumnSelection::fixed_only().with_attr`) and drains every block
  (`string_fingerprint_report.rs:496-518`), and again over only the blocks
  the summary keeps; the rows each scan returns must match the in-module
  truth. `summary/like/cells_tested_share` is the second over the first.

### Decision and saturation

GO per subject requires `unseen/equals/false_positive_share` and
`unseen/like/false_positive_share` both at most 0.10, `summary_bytes_share` at
most 0.01 and `build_cpu_over_zstd` at most 2 (`DECISION_RULE`, `mod.rs:76`).
Saturation is a separate verdict, not a NO-GO leg: the values over 1024 bytes,
cut into blocks the production way and summarized alone, are tested with the
evaluation `LIKE` literals; at most 0.30 false positives is body-eligible,
above it body-ineligible, and a subject with no such value is untested.
Overall GO needs every pre-registered subject GO. A figure outside its
pre-registered band prints `MISS` and does not change the decision; it does
change the exit code (below). Build and
zstd CPU are the report thread's `CLOCK_THREAD_CPUTIME_ID`, both on one
thread.

### Pre-registration and running it

`crates/ravel-bench/fixtures/string_fingerprint/subjects.toml` fixes, per
subject, every run parameter (gram length, budget share, fallback bits, zstd
level, block and object records, line count, seed, workload lengths) and a
prediction with a miss band, an expected-absent reason, or an unpredicted
reason for every figure; its header states the basis of each prediction. It
was committed alone before the first run of this design, and no band was
edited after it. The report prints the parameters on its `params` line and
refuses a parameter flag that differs from the file before it reads the
corpus (`refuse_param_drift`, `string_fingerprint_report.rs:171`), and
likewise a `--corpus-column` other than the subject's registered `column`.
Each run prints a stamp line: git HEAD, `uname -m`, nproc, memory, the
corpus file's name, sha256 and bytes, zstd level and CPU clock. `--decide`
prints a stamp line too: git HEAD and the name and sha256 of every report
file it read.

Where the commits live. The landing rewrites every commit's authorship and
folds the `wip:` commits, so no SHA of the run sequence exists on `main`.
The sequence is kept on origin at
`refs/heads/task/0626efcb-c224-4018-a9bf-558480a98866/result`, and every SHA
below is a commit on that branch: round 0 is 2eee496, the pre-registration
commit is 93ab7d8, and each run was recorded in its own commit after it
(529f286 Apache through 4064e8d Referer, then 048dc32 for `decide.txt`).
A run file's stamp names the commit on that branch the run was made from,
which is the commit before the one that records it: `apache_body.txt` says
93ab7d8, `openssh_body.txt` 529f286, and so on. The stamp in the current
`decide.txt` was written by a later fix round, which regenerated that file
from the committed reports to add the stamp; it names that round's commit,
on that round's task branch, not on the branch above.

Exit codes, also in `--help`:

| Code | Measure mode | `--decide` |
|---|---|---|
| 0 | report written, no structural problem, every figure in its band | overall GO |
| 1 | an error, or a structural problem (a missing, duplicate, unexpected or not-pre-registered figure; the report is still written) | a report could not be read, or the reports are not a decision: a subject missing or reported twice, a report with a problem, or a subject not pre-registered |
| 2 | report written, no structural problem, at least one `MISS` | not used |
| 3 | not used | every subject reported once without a problem, overall NO-GO |

`--decide` also prints each subject's miss and problem counts, one
`string_fingerprint decide subject=... misses=N problems=N` line after the
subject's decision line.

```sh
cargo build --release -p ravel-bench --features parquet-baseline --bin string_fingerprint_report
string_fingerprint_report --describe --corpus-lines HDFS.log
string_fingerprint_report --subject hdfs_body --corpus-lines HDFS.log --out hdfs_body.json
string_fingerprint_report --subject clickbench_url --corpus-parquet hits_0.parquet \
  --corpus-column URL --out clickbench_url.json
string_fingerprint_report --decide apache_body.json openssh_body.json bgl_body.json hdfs_body.json \
  clickbench_url.json clickbench_title.json clickbench_searchphrase.json clickbench_referer.json
```

Subjects: the four LogHub bodies (Apache, OpenSSH, BGL, HDFS from
[Zenodo record 8196385](https://zenodo.org/record/8196385), every line), and
the URL, Title, SearchPhrase and Referer columns ClickBench q21 to q24 filter,
from `hits_compatible/athena_partitioned/hits_0.parquet` (all 1,000,000
rows). Neither corpus is checked in; the sha256 of every file is in
`subjects.toml` and in each run's stamp line.

The ClickBench corpus changed between rounds. Round 0 read a
10,000,000-row prefix of the 14.8 GB `hits.parquet`, a scope reduction its
own pre-registration header records: a full column scan ran about an hour
at the throughput it measured. This round reads `hits_0.parquet`, the first
of the 100 partitions of the same dataset, whole. No commit or
pre-registration of this round states the reason for the switch; what the
record does show is that it trades a row prefix of a file for a whole,
separately published file whose sha256 pins every row read, at a tenth of
the rows. The consequences:

- 123 blocks per ClickBench subject instead of round 0's 1,221, so every
  ClickBench false-positive share is over 123 blocks per literal.
- Every ClickBench saturation arm rests on one block, because every value
  over 1024 bytes fits in one: URL has 36 such values, SearchPhrase 4,
  Referer 99 and Title 2 (`saturation/long_values`; `saturation/blocks` is 1
  on all four).
- Round 0's ClickBench figures are not comparable with these: a different
  file, a tenth of the rows and a tenth of the blocks, besides the redesign
  of the summary itself. The pre-registration took a tenth of round 0's
  compressed bytes as the basis of its byte and bit-count predictions, and
  on Title and SearchPhrase those missed low.

### 2026-11-05 run

Every run's output and JSON report are in
`crates/ravel-bench/fixtures/string_fingerprint/run_2026-11-05/`, one
`<subject>.txt` and `<subject>.json` each, with the `--decide` output in
`decide.txt`. Host: x86_64, 16 CPUs, 32 GB.

Result: **NO-GO overall, NO-GO on all eight subjects.** Every subject fails
the unseen `LIKE` bar and the CPU bar; the bytes bar holds by construction.

| Subject | unseen `=` FP | unseen `LIKE` FP | build CPU / zstd | bytes share | saturation |
|---|---|---|---|---|---|
| apache_body | 0.142 | 0.569 | 7.5 | 0.0100 | untested |
| openssh_body | 0.007 | 0.286 | 11.0 | 0.0100 | untested |
| bgl_body | 0.003 | 0.202 | 9.5 | 0.0100 | untested |
| hdfs_body | 0.058 | 0.259 | 9.2 | 0.0100 | untested |
| clickbench_url | 0.714 | 0.848 | 3.9 | 0.0100 | ineligible (0.364) |
| clickbench_title | 0.485 | 0.453 | 8.0 | 0.0100 | eligible (0.026) |
| clickbench_searchphrase | 0.639 | 0.698 | 3.0 | 0.0099 | ineligible (0.588) |
| clickbench_referer | 0.738 | 0.840 | 3.9 | 0.0100 | ineligible (0.556) |

Against the baselines on the same evaluation literals:

- Equality on the ClickBench columns and Apache, where all 40 evaluation
  literals are bloom-testable: the production bloom keeps 0.011 to 0.017 of
  non-holding blocks, the summary 0.142 (Apache) to 0.738 (Referer). The
  summary's share over the bloom's, per subject: Apache 12x, Title 29x,
  Referer 45x, URL 49x, SearchPhrase 56x. Equal false-positive rate was
  never reached, so no cost-at-equal-rate comparison could be made. The
  report does not measure the bloom's bytes, so `summary_bytes_share` is a
  size figure for the summary alone, not a size comparison with the bloom.
- Equality on OpenSSH, BGL and HDFS: the 64-byte cap on equality literals
  (`eq_max_len = 64`, the bloom's own limit) has one pre-registered
  exception. These three corpora have no line of 64 bytes or fewer
  (`describe` `at_most_64_bytes=0`), so they take `eq_max_len = 1024` and
  their equality literals are whole lines, from corpora in which almost
  every line is distinct (`distinct` equals `values` on OpenSSH; 4
  duplicates in 4,747,963 lines on BGL; 2,118 in 11,175,629 on HDFS). The
  evaluation equality literals are 78 to 149 bytes on OpenSSH, 126 to 271
  on BGL and 118 to 174 on HDFS. The bloom cannot test any of them, so
  production keeps every block (false-positive share 1.0), while the summary
  keeps 0.003 to 0.058: a long, near-unique line has grams most blocks lack.
  The summary fails the CPU bar on all three (9.2 to 11.0).
- `LIKE`: scanning only the summary's kept blocks tests 0.32 (BGL) to 0.94
  (Referer) of the cells the full `Contains` scan tests. The share is below
  1.0 on every subject, so the summary saves `Contains` work everywhere, not
  only on the LogHub equality literals above.

Saturation: every ClickBench saturation verdict rests on one block. The
values over 1024 bytes number 36 on URL, 4 on SearchPhrase, 99 on Referer
and 2 on Title, and each subject's fit in a single block. On URL,
SearchPhrase and Referer that block keeps 0.36 to 0.59 of non-holder pairs,
so the summary reads body-ineligible there; Title's 0.026 reads
body-eligible. One block per verdict is too small a sample to call the
summary body-eligible or body-ineligible in general. The LogHub corpora have
no value over 1024 bytes, so the run cannot answer the saturation question
for log bodies.

Prediction misses: 41, every one printed as `MISS` in the subject's run
file and listed under `checked.misses` in its JSON; no band moved after the
pre-registration commit. Each is the figure, its value and its band:

- apache_body (5): `build_cpu_over_zstd` 7.5 [1, 6]; `seen/equals` 0.035
  [0.1, 0.9]; `summary/equals_bloom_testable` 0.142 [0.3, 1]; `unseen/equals`
  0.142 [0.3, 1]; `unseen/equals_absent` 0.200 [0.4, 1].
- openssh_body (7): `build_cpu_over_zstd` 11.0 [1, 6]; `fallback_density`
  0.438 [0.5, 0.97]; `seen/equals` 0.0079 [0.1, 0.95]; `unseen/equals`
  0.0069 [0.6, 1]; `unseen/equals_absent` 0.0050 [0.6, 1]; `unseen/like`
  0.286 [0.5, 1]; `unseen/like_absent` 0.279 [0.5, 1].
- bgl_body (8): `build_cpu_over_zstd` 9.5 [1, 6]; `fallback_density` 0.222
  [0.4, 0.97]; `seen/equals` 0.0034 [0.1, 0.95];
  `summary/like/cells_tested_share` 0.319 [0.5, 1]; `unseen/equals` 0.0033
  [0.5, 1]; `unseen/equals_absent` 0.0014 [0.5, 1]; `unseen/like` 0.202
  [0.5, 1]; `unseen/like_absent` 0.107 [0.5, 1].
- hdfs_body (7): `build_cpu_over_zstd` 9.2 [1, 6]; `fallback_density` 0.195
  [0.2, 0.85]; `summary/like/cells_tested_share` 0.468 [0.6, 1];
  `unseen/equals` 0.058 [0.7, 1]; `unseen/equals_absent` 0.036 [0.7, 1];
  `unseen/like` 0.259 [0.5, 1]; `unseen/like_absent` 0.133 [0.5, 1].
- clickbench_url: none.
- clickbench_title (7): `bits_per_block` 6,616 [7,300, 13,600];
  `build_cpu_over_zstd` 8.0 [1, 6]; `compressed_bytes` 10,301,520
  [11,300,000, 21,000,000]; `summary/like/cells_tested_share` 0.754 [0.8, 1];
  `unseen/equals_absent` 0.297 [0.4, 1]; `unseen/like` 0.453 [0.5, 1];
  `unseen/like_absent` 0.437 [0.5, 1].
- clickbench_searchphrase (7): `bits_per_block` 408 [900, 2,100];
  `compressed_bytes` 677,428 [1,600,000, 3,100,000];
  `summary/equals_bloom_testable` 0.639 [0.7, 1]; `unseen/equals` 0.639
  [0.7, 1]; `unseen/equals_absent` 0.530 [0.7, 1]; `unseen/like` 0.698
  [0.7, 1]; `unseen/like_absent` 0.623 [0.7, 1].
- clickbench_referer: none.

Every miss is low except `build_cpu_over_zstd`, which was predicted 2.5 and
read 7.5 to 11.0 where it missed. On OpenSSH, BGL and HDFS the fallback
region was sparser than predicted and the false-positive shares came in
under their bands, `unseen/equals` at 1/87 of its band's floor on OpenSSH
and 1/150 on BGL. Title and SearchPhrase compressed to 0.64 and 0.28 of a tenth of
round 0's 10,000,000-row figure, the basis of their byte and bit-count
predictions.

Corrections to round 0 (2eee496 on the task branch named above), whose
figures this run replaces. Its commit
message described a summary built from "the column's frequent 3-grams"; its
vocabulary was drawn from the seen literals (`summary.rs:1-3` at 2eee496).
Its writeup said a production "exact-residual scan" gave the true holders;
its `Contains` baseline selected no column and drained no block, so it tested
no cell. This run computes the holders in-module and requires the production
scan to return the same rows. And it said the unseen measure "tests
generalization directly"; its unseen equality literals always survived by
construction, and its unseen `LIKE` literals were synthetic tokens (such as
`sfp_unseen_like_hdfs_zzqqxyz`), absent from the corpus as substrings, that
shared no 3-gram with the vocabulary, so the summary could not prune them.
Its unseen shares of 1.0 were fixed by design, not measured.

A small corpus and subject spec for the module's own tests live in
`crates/ravel-bench/fixtures/string_fingerprint/` (`corpus.txt`,
`test_subjects.toml`).

## structural_fetch_report and fulltext_sidecar_report

Issue #3711 (ADR-3692 work package 4, Plan row T13): two report-only
experiments with a pre-registered go/no-go each. Nothing outside
`ravel-bench` changes; both use the public APIs of `ravel-logseg`,
`ravel-query` and `ravel-object-store`, and no feature ships.

### Arm 1: structural decode for a journey row fetch

Lance (arXiv:2504.15247) stores small values in independently compressed
mini-blocks of a few KiB with a per-page index of where each starts, so a
point lookup reads one mini-block per column instead of a whole page. RLOG
compresses one page per block per column (8192 rows). The question: for 10
matched rows of a 10 MiB RLOG object whose block set is already known, does a
structural read cut wire bytes to 0.25x or less, with GETs at most 1.5x and a
wall clock no worse, at 30 ms per GET?

Today's side is the production path, run for real: `RlogWriter` writes the
object into a `MemoryStore` behind `InstrumentedStore` and a 30 ms per-GET
delay, `plan_segment_routed` plans with the known block set, and
`scan_accounted_with_tenant_subset_raw` scans every column.

The structural side is a FAITHFUL SIMULATION, not a real decode: no
structural reader exists. Every real page is decompressed, cut into
`ceil(stored / mini_block_bytes)` slices, and each slice recompressed on its
own at the writer's zstd level, so mini-block sizes are measured. A row is
placed in mini-block `floor(row * chunks / rows)` (`mini_block_of`,
`structural_fetch.rs:278`), exact for fixed-width columns and proportional
otherwise; dictionary pages are read whole. The needed ranges are coalesced
(`coalesce`, `structural_fetch.rs:290`: sort, then merge a range starting at
most `gap` bytes past the previous end) and issued as real ranged GETs
against the simulated layout in the same delayed store. The plan is the
production plan plus 4 bytes of index per mini-block. Decode CPU is
modelled as today's measured CPU times the structural decompressed bytes over
today's at the same gap; structural wall is measured GET time plus that CPU.
The latency model has no bandwidth term: a GET costs 30 ms whatever its size,
with at most 16 in flight.

Both sides are measured at four configurations, each with real GETs. The
unprefixed figures are the production default, both sides coalesced at
1,887,437 bytes (`DEFAULT_LOG_REQUEST_COST_BYTES`, the fetcher's effective
gap) on an L0 segment. Ten targets about 1.1 MB apart sit inside that gap,
so both sides span the targets there and `ratio/*` is a layout and
recompression ratio that decides nothing. `gap_64k/*`, `gap_256k/*` and
`gap_1m/*` are both sides at that gap on an L1 segment: today's side is the
production fetcher with `BlockRangeFetcher::with_coalesce_gap` and nothing
else changed, and the structural ranges are coalesced at the same gap. L1
because an L0 read is bridged to at most four runs
(`MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT`) before the coverage crossover is
checked, which spans the targets whatever the gap. `l0_64k/*` is that L0
case at 64 KiB, with the structural ranges bridged to the same four runs by
the same rule (`bound_runs`, a copy of the fetcher's crate-private rule),
reported and not counted. The decision is `gap_64k/ratio/*`.

### Arm 2: compressed full-text sidecar

LogCloud (PVLDB vol. 18, p. 2362) keeps a compressed full-text index (an
FM-index) beside each cold log object so a rare-token search reads a small
index and then only matching rows. This arm measures a different index
than LogCloud's FM-index, one that answers whole-token queries only where
an FM-index also answers substrings: a row-granular inverted index over the
production body tokenizer's tokens, in zstd blocks of 64 prefix-shared terms
with delta-coded row ordinals, plus a block index, the row map (rows per RLOG
block, `RowMap`, `fulltext_sidecar.rs:182`) and an 8-byte trailer. A probe is
one 64 KiB suffix GET and one term-block GET; a hit then fetches its rows
through the production `plan_segment_routed` for the named blocks. The build
and probe are real, not simulated.

The baselines are the production structures on the same objects: the BLOOM
section `RlogWriter` wrote, with its verdict through
`scan_accounted_with_tenant` and `HasWord(body)` over the full time window,
and a POSTINGS section from the production `encode_postings_section` over body
tokens to block indices (production builds no body postings; it is what a
sidecar would replace or stand beside). Every returned row on every path is
checked against the corpus. For a pure `HasWord` query (no `KeyEquals` arm,
no tier-2 routed block set) production narrows by BLOOM only at decode, over
a buffer that already holds every time-candidate block, so its scans move
the whole object whatever the bloom says (findings c and d below). Production
does have a bloom-guided route: on an object above the whole-object bound,
`LogSegmentFetcher::fetch_keyed_plan` places BLOOM and POSTINGS for the
content arms of a query that carries a `KeyEquals` arm or a tier-2 routed
set, and prunes blocks before any BLOCKS byte is read. Only the pure
`HasWord` query lacks it. The decision baseline is that route applied to the
pure `HasWord` query, simulated with real ranged GETs (`guided_rounds`,
`fulltext_sidecar.rs:726`): the production suffix probe, then PAGE_DIR and
BLOOM where the probe missed them, then the pages of the blocks the
production bloom kept, each round coalesced at the request cost. The two
production scans are reported beside it.

The 100 GB scale is extrapolated (`extrapolate`, `fulltext_sidecar.rs:509`):
`S = scale_raw_bytes / (raw_bytes / objects)`; per sampled token, cost =
`sum(measured cost of each object it occurs in) + (S - those objects) *
mean miss cost`; the ratio is the mean sidecar cost over the mean bloom cost
across the 30 tokens. A rare token (at most 3 rows) is assumed to stay that
rare at scale. Deletion: one row holding a term no other row holds is erased,
the object rewritten by the production writer, and the sidecar rebuilt (an
ordinal shift moves every later row, so it cannot be edited in place); the
erased term must be gone and the next row found at its new place.

### Pre-registration and running it

`crates/ravel-bench/fixtures/t13/subjects.toml` fixes every parameter and a
prediction with a band, or an unpredicted reason, for every figure of the
four subjects (HDFS and BGL from LogHub, Zenodo 8196385, one per arm each);
its header states the basis (a calibration on a generated HDFS-shaped corpus
scaled to the LogHub line lengths). It was committed alone (8a4ee91 on the
task branch) before any LogHub run, and no band was edited after it.
Addendum 1 (committed alone, 6fc2c49 on the fix-round branch, before any run
at the new gaps) moves the structural decision to `gap_64k/ratio/*`, adds the
`gap_*`, `l0_64k` and `today/data_over_object` figures with their bands,
and removes the planned-only `floor_gap/*`; its header says what moved and
why. No sidecar band moved. Each binary refuses a `--param` that differs
from the file before it reads the corpus, prints a stamp (git HEAD,
`uname -m`, nproc, memory, corpus name, sha256 and bytes, CPU clock), exits
0 in band, 2 on a band miss, 1 on a problem, and `--decide` exits 0 for GO
and 3 for NO-GO. `--decide` recomputes each report's decision and band
check from its saved figures and the current `subjects.toml`, and refuses a
report whose saved decision or check disagrees, so a JSON edited by hand or
written under an earlier registration cannot decide.

```sh
structural_fetch_report --subject hdfs_structural \
    --corpus-lines HDFS.log --out hdfs_structural.json
fulltext_sidecar_report --subject hdfs_sidecar \
    --corpus-lines HDFS.log --out hdfs_sidecar.json
structural_fetch_report --decide hdfs_structural.json bgl_structural.json
fulltext_sidecar_report --decide hdfs_sidecar.json bgl_sidecar.json
```

### 2026-11-06 run

Outputs, JSON reports and `--decide` output are in
`crates/ravel-bench/fixtures/t13/run_2026-11-06/`. Host: x86_64, 16 CPUs,
32 GB, release build.

Structural arm: **NO-GO under the pre-registered rule, at the bar.** Round
0 decided on `ratio/*` at the production gap, where ten targets about 1.1 MB
apart sit inside the 1,887,437-byte gap and both sides span the targets by
construction, so that ratio measures layout and recompression, not the
structural read. Addendum 1 moved the decision to `gap_64k/ratio/*` on an L1
segment, both sides measured at the same gap with real GETs. The fix-round
executor had no network route to Zenodo, so the two small-gap LogHub runs
were made afterwards on another host from the same commit (b515bb8e1, clean
tree, run stamps in the files): arm64, 15 CPUs, macOS, release build; the
stamp reads `mem_total_kib=0` because the stamp reads `/proc/meminfo`, which
macOS lacks. Bytes and GETs follow from the object layout and do not depend
on the host. Wall does: today's wall is a measured elapsed time that
includes its real decode, and the structural wall adds today's measured
decode CPU scaled by the decompressed-byte ratio. It is dominated by the
simulated 30 ms GET rounds, though: at `gap_64k` today's decode is 22.5 ms
of 150.1 ms on HDFS and 20.4 ms of 149.2 ms on BGL, so with decode taken out
of both sides the ratio is (97.3 − 1.7) / (150.1 − 22.5) = 0.749 on HDFS and
(98.2 − 2.0) / (149.2 − 20.4) = 0.747 on BGL. A host with faster decode moves
`gap_64k/ratio/wall` toward that bound, which is under the 1.0 bar, so the
wall verdict does not depend on this host. The outputs
are in `crates/ravel-bench/fixtures/t13/run_2026-11-06-gaps/`, beside round
0's.

| `gap_64k` figure | hdfs_structural | bgl_structural | Bar |
|---|---|---|---|
| ratio/bytes | 0.2473 (480,525 / 1,943,214) | 0.2507 (437,519 / 1,745,071) | at most 0.25 |
| ratio/gets | 0.958 (23 / 24) | 0.960 (24 / 25) | at most 1.5 |
| ratio/wall | 0.648 | 0.658 | at most 1 |
| decision | GO | NO-GO, on bytes by 0.3 % | |

The overall decision is NO-GO, since the rule needs every subject GO. Read
it as a result at the bar, not a clear miss: the structural read moves about
0.25x today's bytes at the same number of GETs and about 0.65x the wall
time, HDFS passing the bytes bar by 1 % and BGL failing it by 0.3 %. The
pre-registered expectation was NO-GO decided by `gap_64k/ratio/gets`
(predicted 1.64 and 1.71); that did not hold, because today's side at 64 KiB
issued 24 and 25 GETs where 14 were predicted (BGL's 25 misses its band's top
of 24). The sweep shows how much the outcome depends on the gap and the
subject: at `gap_256k` the bytes ratio is 0.198 on HDFS (a miss against a
band of 0.25 to 1, under the bar) and 0.504 on BGL; at `gap_1m` it is 1.07
and 0.89; on an L0 segment at 64 KiB (`l0_64k`, the production bridging cap,
reported only) it is 0.82 and 0.67. A follow-up that wanted to settle the
arm would need more subjects and a gap chosen per object, not one more run
of these two.

The round 0 figures below are the production gap on L0. The ratio rows are
reported as a layout and recompression ratio and decide nothing. Every
`today/plan_bytes` band starts at 262,144 bytes, the fixed suffix probe, so
it can only miss high.

| Figure | hdfs_structural | bgl_structural | Bar |
|---|---|---|---|
| object bytes, rows, blocks | 11,101,600, 540,672, 66 | 11,029,764, 573,440, 70 | |
| today GETs, bytes | 3, 10,647,076 | 2, 11,291,908 | |
| today after the 262,144-byte plan | 2 ranged GETs, 10,384,932 (0.935 of the object) | the whole object, 11,029,764, one GET | |
| today decode CPU, wall (ms) | 27.9, 121.2 | 75.8, 138.0 | |
| structural GETs, bytes | 2, 11,374,888 | 2, 10,025,669 | |
| structural decompressed bytes | 928,318 of 12,039,421 | 1,129,981 of 11,755,333 | |
| structural modelled CPU, wall (ms) | 2.15, 64.4 | 7.28, 69.6 | |
| ratio/bytes (layout ratio) | 1.068 | 0.888 | report |
| ratio/gets | 0.667 | 1.0 | report |
| ratio/wall | 0.532 | 0.504 | report |
| floor_gap ranges, bytes (planned only, no GET issued) | 22, 480,525 | 23, 437,519 | report |

Today's side restricted neither subject's read to the ten target blocks.
The plan is the ranged plan for the known blocks (both objects are above the
9,437,185-byte whole-object bound), but on L0 the fetcher bridges the block
reads to at most four runs, which spans the targets. On HDFS the bridged
read stayed ranged: two data GETs of 10,384,932 bytes. On BGL it crossed the
0.75 coverage crossover and read the whole object, re-reading the plan's
bytes. Why HDFS's bridged read, at 0.935 of the object, stayed under the
crossover was not established here. Round 0's report said the routed plan
"skipped the edge blocks"; it skipped about 7% of the object, not the
untargeted blocks.

Band misses, kept as measured: hdfs `today/bytes` (10,647,076 under
10,747,904) and `today/decode_cpu_ms` (27.9 under 30); bgl
`structural/layout_bytes` (9,756,688 under 10,485,760: BGL recompresses
smaller in 8 KiB mini-blocks), and with it `structural/bytes` and
`ratio/bytes` (0.888 under 0.9). The `floor_gap` figures are planned only,
no GET issued: at 64 KiB the structural plan would move 0.045x (HDFS) and
0.039x (BGL) of round 0's today bytes. They are superseded by the measured
`gap_64k/structural/*` figures, and their GET ratio is not a measured
figure.

The generated 32-block object the exact-figure test pins
(`pins_the_exact_figures_of_a_generated_object`, not a LogHub subject,
deciding nothing) gives a second small-gap reading. At `gap_64k` on L1 today read 14 GETs,
3,742,501 bytes; the structural side 13 GETs, 673,618 bytes (262,144 plan,
6,016 index, 405,458 data): ratio/bytes 0.180, ratio/gets 0.929, GO on that
object. At the production gap it gives 0.989, the round 0 shape, and
`l0_64k` reads the whole object on today's side (2 GETs, 10,846,562 bytes)
against four bridged structural ranges (7,706,827 bytes).

The structural CPU model scales today's measured decode CPU at the same gap.
Where today reads the whole object (BGL above, and on the generated object
the production gap, `gap_1m` and `l0_64k`), its decode CPU is far above a
ranged read's (on the generated object, debug build, about 1,076 ms against
118 ms), so the modelled structural CPU there is inflated too. That does
not touch `gap_64k` on the generated object, where today's read is ranged,
nor the LogHub `gap_64k` reads, which were ranged as predicted:
`gap_64k/today/data_over_object` 0.151 (HDFS) and 0.134 (BGL), inside their
bands of 0.12 to 0.25 and 0.11 to 0.24.

Sidecar arm: **NO-GO overall, NO-GO on both subjects.** The rare-token bytes
bar holds against the bloom-guided route; the size bar fails on both, and the
build CPU bar on BGL.

| Figure | hdfs_sidecar | bgl_sidecar | Bar |
|---|---|---|---|
| objects, lines, raw bytes | 10, 5,242,880, 729,267,580 | 9, 4,718,592, 738,614,793 | |
| object bytes, bloom section | 81,283,745, 3,742,284 | 76,898,472, 8,677,394 | |
| postings bytes, terms | 9,816,814, 1,007,144 | 20,391,383, 4,632,997 | |
| sidecar bytes, entries | 42,354,324, 98,096,683 | 44,624,476, 109,681,304 | |
| sidecar/over_postings | 4.31 FAIL | 2.19 FAIL | <= 1.2 |
| sidecar over BLOOM section | 11.3 | 5.14 | report |
| sidecar over POSTINGS plus BLOOM | 3.12 | 1.54 | report |
| build sidecar, compaction CPU (ms) | 17,527, 14,854 | 32,748, 17,379 | |
| build/cpu_ratio | 1.18 ok | 1.88 FAIL | <= 1.5 |
| rewrite amplification | 1.52 | 1.58 | report |
| rare tokens, rows, candidates | 30, 55, 14,918 | 30, 51, 712,956 | |
| bloom kept, false positive blocks | 256, 226 | 269, 220 | |
| measured bloom-guided GETs, bytes | 947, 385,008,908 | 900, 548,689,582 | |
| measured sidecar GETs, bytes | 630, 283,205,558 | 685, 317,188,706 | |
| production default GETs, bytes | 300, 2,438,512,350 | 300, 2,314,818,480 | |
| crossover off GETs, bytes | 300, 2,438,512,350 | 330, 2,314,733,670 | |
| rare/bytes_ratio_100gb (vs bloom-guided) | 0.0978 ok | 0.0459 ok | <= 0.1 |
| vs production default path | 0.0140 | 0.0104 | report |
| rare/gets_ratio_100gb | 0.658 | 0.699 | report |
| delete rebuild CPU (ms), over compaction | 2,249, 1.50 | 3,075, 1.84 | costed |
| delete sidecar bytes over object | 0.529 | 0.596 | costed |
| delete residual terms (correctness check) | 0 ok | 0 ok | <= 0 |

Extrapolation inputs (both measured): HDFS `S = 1e11 / (729,267,580 / 10) =
1371.24`, mean miss bytes bloom-guided 1,162,157.9, sidecar 107,654.9,
production default 8,097,652.9, mean miss GETs 3.041 and 2.000, giving
1,594,808,053 bloom-guided and 155,984,207 sidecar bytes per token. BGL `S =
1e11 / (738,614,793 / 9) = 1218.50`, miss bytes 1,922,461.3, 80,171.5 and
8,513,742.2, miss GETs 3.120 and 2.178, giving 2,343,501,109 and 107,540,196.
The HDFS ratio sits just under its bar. Its bloom-guided miss cost,
1,162,157.9 bytes, is the 262,144-byte suffix probe, plus the BLOOM section
(374,228.4 bytes on the mean object, 3,742,284 over 10), plus 525,785.5
bytes of PAGE_DIR and kept pages. About 1,369 of the 1,371.24 objects are
misses per token, so the bar sits 34,965,983 bytes per token away: a
bloom-guided miss cost about 25.5 KB (2.2%) lower, or a sidecar miss cost
about 2.6 KB (2.4%) higher, flips the HDFS pass to a fail. BGL has more
room (0.0459). A sidecar hit fetches its rows
through the production routed plan, which reads the whole object below the
plan whole-object bound (about 8 MB per matching pair), while the bloom-guided
route reads only kept pages, so the comparison is conservative against the
sidecar; misses dominate at scale (at most `(1371.24 - 1) * 107,654.9`, about
147.5 of 156.0 MB per HDFS token, since every sampled token matches at least
one object).

Band misses, kept as measured: hdfs `rare/candidates` (14,918: HDFS holds
far fewer tokens on at most three rows than predicted), `rare/rows` (55),
`rare/sidecar_bytes` (283,205,558, the whole-object hit fetch above) and
`rare/bytes_ratio_measured` (0.736); bgl `rare/rows` (51),
`rare/sidecar_bytes` and `rare/bytes_ratio_measured` (0.578) for the same
reason, and `rare/default_path_gets` 300 and `rare/no_crossover_gets` 330
against 270. Those are 270 + 30 and 270 + 2 * 30, which fits exactly one of
the nine objects being above the plan whole-object bound, the case the
registration names. The run did not record per-object sizes, so that count
is inferred from the GET totals, not measured.

The size ratio `sidecar/over_postings` divides by a POSTINGS section built
for this experiment over every body token, with no cap. Production builds no
body postings, and its writer caps a POSTINGS section at 10,000 distinct
terms (`postings_max_distinct`), which every object here exceeds
(`postings/capped_objects` 10 of 10 and 9 of 9), so no production section
of that size exists to compare against. Against the BLOOM section production does write
for the body, the sidecar is 11.3x (HDFS) and 5.14x (BGL); against that
BLOOM section and the experiment's uncapped POSTINGS together, 3.12x and
1.54x.

`delete/residual_terms` (band [0, 0]) is a correctness check fixed by
construction, not a prediction: the sidecar is rebuilt from the rewritten
object, so a residual term means the build itself is wrong.
`delete/erased_only_terms` has a band floor of 0, a count's own floor, so it
can only miss high.

### Production findings to file as issues

These are production behaviours the measurement ran into; none is changed
here, and each is stated as narrowly as the evidence supports. Round 0
listed four "findings outside the experiments"; this list corrects them.

- (a) Calibration observation, not a defect. The log fetcher's coalescing
  gap is `request_cost_bytes.max(DEFAULT_LOG_COALESCE_GAP)`
  (`log_fetcher.rs:5798`), by design under ADR-0904: with the default
  request cost that is 1,887,437 bytes, so ranged reads bridge holes up to
  about 1.8 MiB and the 64 KiB `DEFAULT_LOG_COALESCE_GAP` is only a floor.
  A point lookup of ten blocks about 1.1 MB apart therefore reads one
  range spanning them. Whether 1,887,437 bytes is the right request cost
  for row fetches at 30 ms per GET is the open calibration question.
- (b) The plan's whole-object fallback is triggered by any content, stream
  or POSTINGS arm, not by `HasWord` alone. Above the plan whole-object
  bound such reads are ranged first and then go whole through the coverage
  crossover; below the bound the object is read whole directly. LogHub
  evidence: the HDFS sidecar objects (about 8.1 MB, below the bound) read
  whole on both the default and the crossover-off path, 300 GETs and
  2,438,512,350 bytes each, for 30 rare tokens over 10 objects.
- (c) The 0.75 coverage crossover (`DEFAULT_LOG_COVERAGE_THRESHOLD`) is
  decided after the numeric arms prune blocks and before BLOOM or POSTINGS
  is consulted. On a version-4 object coverage counts the projected page
  bytes, so "a rare-token `HasWord` reads the whole object" holds for an
  all-column or wide projection only; a narrow projection can stay ranged.
  LogHub evidence: the BGL structural object, all columns projected, was
  read whole after the plan (11,029,764 bytes in one GET).
- (d) "The bloom saves decode CPU, never bytes" holds only on the unkeyed
  path (a pure `HasWord`, no `KeyEquals` arm, no tier-2 routed set), where
  BLOOM and POSTINGS are resolved at decode over a buffer that already
  holds every time-candidate block. `fetch_keyed_plan` places BLOOM and
  POSTINGS before any BLOCKS byte and does save bytes. Separately, nothing
  prunes a whole object by token before its suffix is read: there is no
  object-level token pruning. LogHub evidence: on the BGL sidecar objects
  the default path moved 2,314,818,480 bytes and the crossover-off path
  2,314,733,670, 84,810 bytes less over 30 tokens and nine objects.

## token_census

Issue #5062 (ADR-5060 decision 1). It measures what an exact token index over
log bodies would cost for one tenant before any index format exists. It is
report-only: no production path calls it, it writes nothing to the tenant's
store (`--fixture` publishes and folds its fixture tenant in an in-memory store
of its own), and the index it builds exists only in memory. Issue #5071 runs it
against real tenants.

The binary resolves the tenant's logs snapshot through ravel-catalog with
provisioning enforcement on, as the server and the CLI fold build their
catalog, so the tenant's shard-generation history decides which shards each
hour scans; without it a resolve scans one implicit generation and drops every
shard past it. A tenant with a provisioning record needs no `--shard-count`, and
one that disagrees with the record's current generation is refused; a tenant
with no record is refused unless `--shard-count` names its count. The resolve
covers every event time (`i64::MIN` to `i64::MAX`), so no segment is left out
for its event times; the ingest hours listed run from hour 0 to the hour of
now plus the catalog's clock skew allowance (`Catalog::window_hour_bounds`), so
an object whose ingest hour is later than that is not read. It reads only the objects the snapshot
serves and never a superseded L0 object
(`token_census_tenant::fixture_serves_shard_one_and_the_part_and_no_superseded_l0`),
GETs each object whole, and decodes the body column of
every block (with `ts` and `stream_ref`, which every scan decodes) and no other
column.

The census unit is the compaction output, as ADR-5060 decision 3 fixes a
term pack at one derived object per compaction output: the served objects of
one `(shard, ingest_hour_bucket)` pair. The binary groups the snapshot by that
pair, in shard order, then hour, then snapshot order inside a pair
(`token_census::tests::snapshot_order_across_outputs_does_not_change_a_byte`),
and builds one index per output (`crates/ravel-bench/src/token_census.rs`),
with its own dictionary and its own block numbering (the output's objects in
snapshot order, blocks ascending). One output's builders and object bytes are
dropped before the next output starts, so memory is bounded by the largest
output, not the tenant. `peak_tracked_bytes` is the base index builder's
peak for that output; with row sets on, the row-set builder holds a second
index of the same output at the same time, so process memory per output is
about twice that figure. A pair whose objects are all L0 (a bucket left
uncompacted, for example under `min_compaction_inputs`) is not a compaction
output; the census prices it as the output it would become, and the stamp's
`objects_l0` says how much of a tenant that applies to. The binary prints a
`plan` line on stderr before the passes (objects, groups, the largest group's
bytes and objects), so a run killed mid-build still records what it was
building. A term held by two outputs is in both dictionaries
(`token_census::tests::a_term_in_two_outputs_is_in_both_dictionaries`). Each
output encodes every layer:

| layer | encoding | compressed |
|---|---|---|
| dictionary | sorted terms, front coded in blocks of 128, each entry with its block count and the lengths of its postings and counts; a sparse index of each block's first term and offset | each block, and the sparse index, zstd level 3 |
| block postings | per term, a bitset over every block when the term is in more than 1/16 of blocks, else the first block then each gap minus one, bit packed in runs of 128 with one width byte per run | no |
| counts | per term per block, the distinct rows holding the term, minus one, bit packed the same way | no |
| locators | per block: object ordinal, block ordinal, row count, and the body pages' offset into BLOCKS and stored length from PAGE_DIR | zstd level 3 |
| metadata | tokenizer id, each object's blake3 and block count, the layer lengths | no |

Row sets are optional (`--row-sets`, on by default; `--row-sets false` skips
them) and measured apart: per term per block, the rows holding
the term as 13-bit offsets when there are at most 512, else a bitset over the
block's rows, not compressed. The timed index pass builds the base layers only;
row sets are built and timed in a pass of their own. Their bytes are reported by the number of blocks
of one output holding the term, tested in this order: 1 block, 2 to 16, more
than 1/16 of the output's blocks, and 17 up to 1/16. A block of more than 8,192 rows fails the run,
because a 13-bit offset cannot name its rows.

The base index pass also splits its layers by term (issue #5165, report
only: no layer changes encoding). Each term of an output falls in one split
of each of four families:

- `frequency`: the term's frequency class in its output, the four classes
  the row sets use (`df_1`, `df_2_16`, `df_17_to_1_16`, `df_above_1_16`).
- `postings_form`: `bitset` when the term's block postings are a bitset
  (more than 1/16 of the output's blocks), else `packed`. In an output of
  fewer than 272 blocks this is not the frequency class: a term in 2 to 16
  blocks can take a bitset there
  (`token_census::tests::under_272_blocks_the_postings_form_and_the_class_differ`).
- `token_class`: `digit` when the token holds an ASCII digit, else
  `non_ascii` when it holds a non-ASCII byte, else `letters` (the
  tokenizer's ASCII tokens are alphanumeric, so the three cover every token).
- `token_length`: the token's length in bytes, `len_1_4`, `len_5_8`,
  `len_9_16` or `len_17_plus`.

Each split reports its terms, `(term, block)` pairs, block postings bytes and
counts bytes; over one family these sum to `distinct_terms`,
`distinct_term_blocks`, `layer_bytes.block_postings` and `layer_bytes.counts`
exactly, and a unit whose splits do not fails the run
(`token_census::tests::splits_by_frequency_and_token_class_on_the_class_fixture`,
`a_split_family_that_misses_the_base_is_refused`). Each split also reports
`dictionary_bytes`: a dictionary encoded as the base one is, from that split's
terms alone, with postings and counts offsets over that split's terms. These
carry no sum rule: front coding shares prefixes only between neighbouring
terms, and each zstd block and sparse index has its own framing, so the
splits' dictionaries do not add up to the base dictionary. A split that holds
every term of an output reports that output's `layer_bytes.dictionary`, since
it runs the same encoder over the same terms, and a split that holds no term of an output writes no dictionary there
(`token_census::tests::splits_leave_the_base_layers_and_the_peak_byte_identical`).
The splits change no base layer byte, query answer, row set or
`peak_tracked_bytes` (same test). The split phase runs after the base layers
are encoded; the binary reads the CPU clock around it and takes that time out
of the index pass's CPU, and its buffers (each term's postings and counts
lengths, 16 bytes per term, and each split's dictionary encoder) are not in
`peak_tracked_bytes`.

Counting reads the tokenizer's output directly, with a per-term marker of the
last row that counted the term: a row holding a token twice counts once, and no
cache sits between a token and its count. It does not go through
`BloomBuilder`, whose `recent_keys` cache returns before staging a key it saw
recently (`token_census::tests::counts_repeated_tokens_once_per_row_across_dedup_cache_hits`).
Invalid UTF-8 bodies yield no token, as in `ravel_codec::tokenizer`.

### Figures

One stamp line, then one `figure <name> <value>` line per figure. The stamp
carries git HEAD, `uname -m`, nproc, total memory and the tenant hash, and the
state the run measured:

- `shard_count`: the largest shard count of any generation the resolve
  scanned under; `shard_generations`, how many generations it held; and
  `shard_source`, `record` or `flag` (`--shard-count`, for a tenant with no
  provisioning record).
- `watermark_hour`: HEAD's fold watermark, read after the resolve, or `none`
  when the tenant's logs were never folded. Hours at or below it were served
  from folded parts, later hours from a listing.
- `pending_erasure`: the pending erasure requests the snapshot carries. The
  census does not apply them, so its rows, terms and bytes include rows a
  pending request would filter from a query.
- `objects`, `objects_l0`, `objects_l1`: served objects, by level.
- `live_bytes`: the served objects' summed sizes.
- `unit`: `compaction_output`, one index per output; `groups`, the number of
  outputs; `largest_group_rows` and `largest_group_objects`, the rows and
  objects of the output whose index held the most bytes (the one
  `peak_tracked_bytes` reports); and `peak_tracked_bytes_sum`, every output's
  peak summed, which the run never holds at once.
- `ci_sketch_width`, the bounded count index builder's sketch row width
  (`--ci-sketch-width` rounded up to a power of two; above 2^30 the run is
  refused, since the sketch's cell index is a u32 over four rows), and
  `ci_hwm_reset`, whether the process high-water was reset before each
  output's bounded build (see "Count index" below).

The JSON report's `stamp` holds the same fields, and its `groups` array holds
each output's shard, hour, objects, rows, blocks and peak. The fixture tenant
(`token_census_tenant::publish_fixture`) is resharded from 1 shard to 2 at
hour 1; it holds two L0 objects in hour 0, folded; in hour 1, a compaction of
two L0 objects into one L1 part on shard 0, with event times before the epoch,
and one L0 object on shard 1 with event times in 2191; and one pending erasure
request that matches nothing. A resolve over `[0, now]` would serve neither of
hour 1's live objects. On the fixture the stamp
reads `shard_count=2 shard_generations=2 shard_source=record watermark_hour=0
pending_erasure=1 objects=4 objects_l0=3 objects_l1=1 live_bytes=2435
unit=compaction_output groups=3 largest_group_rows=8 largest_group_objects=2
peak_tracked_bytes_sum=4443` (`token_census_cli`); the two L0 objects the
fixture's compaction supersedes (1,107 bytes) are not counted.

The figures are the tenant's: each byte, row-set, row, block and term figure
is the sum over outputs, and each CPU figure the sum of every output's work
in that pass. `peak_tracked_bytes` is the largest output's. The share
denominator is still the tenant's `live_bytes`.

- `live_bytes`, `rows`, `blocks`: the served objects' summed sizes from the
  snapshot, and the rows and blocks decoded.
- `layer_bytes.<layer>` and `layer_share.<layer>` for `dictionary`,
  `block_postings`, `counts`, `locators` and `metadata`: encoded bytes, and
  their share of `live_bytes`.
- `base_index_bytes`, `base_index_share`: the five layers together.
- `row_set_bytes.<class>`, `row_set_share.<class>` for `df_1`, `df_2_16`,
  `df_17_to_1_16` and `df_above_1_16`.
- `row_set_cpu_s_median`: process CPU time of a fourth pass, the index pass
  with row sets built, median over `--repeat`.
- `row_set_cpu_us_per_row`: that pass minus the index median, per row: the CPU
  row sets add, reported apart from the gated figure as their bytes are
  reported apart from `base_index_share`. Diagnostic; the gate never reads it.

`--row-sets false` leaves out the ten `row_set_` figures and the fourth pass;
the figures it leaves out are not reported missing
(`token_census::tests::figures_are_complete_exactly_once`).
- `distinct_terms`, `distinct_term_blocks`: distinct terms and distinct
  (term, block) pairs of each output, summed, so a term in two outputs counts
  twice.
- `split_<figure>.<family>.<split>`, for each figure `terms`, `pairs`,
  `postings_bytes`, `counts_bytes` and `dictionary_bytes` of each split above
  (65 figures), summed over outputs, in the order: family (`frequency`,
  `postings_form`, `token_class`, `token_length`), split as listed, figure as
  listed. Printed and asserted present exactly once like every figure
  (`token_census_cli`).
- `peak_tracked_bytes`: the most bytes the base index pass's own structures
  held at once for any one output, from their capacities, with no row set
  built (`token_census::tests::peak_is_the_largest_outputs_not_the_sum`). It is
  an accounting, not the process RSS. Each output's builders start empty, so
  the peak of an output in the report's `groups` array is that output's own,
  never one carried from an output built before it (#5116;
  `token_census::tests::a_group_reports_its_own_peak_not_the_peak_before_it`,
  and the fixture's groups report 1686, 1554 and 1203 in `token_census_cli`).
- `decode_cpu_s_median`, `tokenize_cpu_s_median`, `index_cpu_s_median`:
  process CPU time of three passes over the same bytes, each the median over
  `--repeat` passes (default 5): decode only; decode plus the tokenizer over
  every body with the index structures off; and decode with the base index
  built (no row sets) plus the encode of its layers. The CPU clock is read
  around each object's work in each pass and around each encode, never around
  a GET, and the order of the passes, the row-set pass included, rotates per
  repeat.
- `build_cpu_us_per_row_incl_tokenize`: index minus decode medians, per row.
  It holds the tokenizer's CPU. Diagnostic; the gate never reads it.
- `build_cpu_us_per_row`: the gated CPU figure, the base index over a
  decode-and-tokenize baseline: index minus tokenize medians, per row.
  ADR-5060 decision 1, as issue #5062 cites it, measures the CPU an index
  adds over the same encode without it, and its decision 3 builds the index
  from the token stream the bloom builder already produces, so tokenizing is
  not a cost the index adds. Row-set CPU is not in it; it is reported apart,
  like row-set bytes.

The three `cpu_us_per_row` figures are differences of medians and noise can
push any of them below zero. A negative or non-finite one is printed with a
`noisy` marker (`figure build_cpu_us_per_row_incl_tokenize -5.755385 noisy`),
and its JSON entry carries `"noisy": true` (a non-finite value is `null`
there) (`token_census::tests::negative_or_non_finite_cpu_per_row_figures_are_marked_noisy`).
A noisy figure refuses a decision only when the decision would rest on it; see
the gate below.

A `--term WORD` adds one `query` line: the blocks and rows the index gives for
the word when it is one token, and `not counted` when it tokenizes to nothing
or to more than one token. For one token the line also carries
`scan_floor_bytes`, the summed stored body length of the blocks holding it,
from each block's locator (the bytes a scan of its body pages must read at
least), and `units.<class>=N`, how many outputs hold the token in each
frequency class; the JSON report's `queries` entry lists each output holding
it with its blocks, scan floor and class
(`token_census::tests::splits_by_frequency_and_token_class_on_the_class_fixture`,
`query_terms_are_answered_and_empty_ones_never_counted`, `token_census_cli`).
On the fixture, `query "ERROR" token="error" blocks=3 rows=4
scan_floor_bytes=86 units.df_1=1 units.df_2_16=1 units.df_17_to_1_16=0
units.df_above_1_16=0`. Each repeat GETs every object once and runs the
passes on those bytes (decode, decode and tokenize, index, and row sets unless
`--row-sets false`), then GETs each output's objects twice more for the
bounded count index build (below), so a run moves three times `--repeat`
times the tenant's live bytes over the wire.

The JSON report (`--out`, default `token_census.json`) holds the stamp, the
figures (each with its `noisy` flag), whether row sets were built, the
decision, the refusal if any, the query answers, each object's key and
blake3, and the count index's per-output builds (`ci_groups`), per-term
figures (`ci_terms`), registered totals checked (`ci_expect_rows`), decision
lines (`ci_decisions`) and whether every count compared equal (`ci_exact`). The exit code is 0 when every figure is present
exactly once with a value, the gate does not refuse and `ci_exact` holds, and
1 otherwise or on any error; a tenant with no live bytes or no rows leaves the
shares or the CPU figures missing and exits 1.

### Count index (issue #5165, ADR-5165 S1b)

Measurement only: no format, and nothing written to the tenant's store. Per
compaction output of `B` blocks, `CI(D, cap)` holds the terms with
`df * D > B`, at most `cap` of them, the most frequent by block count first and
ties by term bytes (`count_index::select_terms`). It carries no locators and
no row sets:

| layer | encoding |
|---|---|
| dictionary | the chosen terms, sorted, front coded in blocks of 128 as the base dictionary is; an entry holds the term's block count, its payload form and payload length; a block's header the payload offset of its first term; each block and the sparse index zstd level 3 |
| payload | per term the smaller of a bitset over all `B` blocks followed by its per-block counts minus one, bit packed in runs of 128, and a dense count vector over all `B` blocks, packed the same way; the bitset on a tie (`count_index::encode_counts`) |
| metadata | tokenizer id, rule id (`df_times_divisor_gt_blocks`), `D`, cap, `B`, term count and the three layer lengths, as varints |
| trailer | the sparse index's and the metadata's lengths, two u32 LE, 8 bytes (`count_index::CI_TRAILER_LEN`) |

The base index pass encodes each output's count index from its own postings
in the timed-apart phase the splits use, so no base layer byte, query answer
or `peak_tracked_bytes` changes
(`count_index::tests::the_count_index_leaves_the_base_layers_and_the_peak_byte_identical`);
the postings it keeps past their encode for that phase are not in
`peak_tracked_bytes`.

The bounded builder (`count_index::BoundedCiBuilder`) builds `CI(16, 4096)`
for one output in two passes over its blocks. The first builds a count-min
sketch of each term's block count: four rows of `--ci-sketch-width` 4-byte
counts (default 2^20), each cell raised at most once per block. The second
tracks a term exactly, from its first block, when the sketch estimate passes
the rule; a sketch never estimates below a term's true block count, so every
term that passes is tracked from its first block. The builder's memory is the
sketch plus the candidates, the terms the sketch cannot rule out. The
candidate set has no cap, so that memory is not bounded by construction: a
narrow sketch or an output with many terms near the threshold tracks more of
them. It is judged by the registered peak band on the two peak figures below,
with the candidate counts reported beside them. After an output's other
passes, with their builders dropped, the binary resets the process high-water
(`/proc/self/clear_refs`), runs the bounded build on a fresh GET of each
object per pass, and compares it with the base pass's index of the same
output: every term passing the rule, its block count and a blake3 of its
counts, and the encoded bytes. A difference is a mismatch
(`count_index::bounded_mismatches`); any mismatch makes `ci_exact` false
(`bounded_counts_equal_the_full_census_per_output_for_late_crossing_terms`,
`bounded_counts_equal_the_census_over_rlog_outputs`,
`a_count_that_differs_is_a_mismatch`).

The count index figures follow the census figures, each printed and asserted
present exactly once (`token_census_cli`):

- `ci_bytes.d<D>` and `ci_share.d<D>` for `D` of 16, 64 and 256, each at cap
  4,096: every output's count index bytes summed (every layer, the 8-byte
  trailer included, so the bytes of the object the probe writes), and their
  share of `live_bytes`.
- `ci_terms_passing_total.d16`, `ci_terms_passing_largest.d16`: terms passing
  the rule before the cap, summed over outputs, and the most in any one
  output; `ci_terms_indexed_total.d16`, after the cap.
- `ci_cap_left_out_block_share_max.d16`: the largest `df / B` of any term the
  cap left out of an output, 0 when it left none out.
- `ci_per_object_bytes.cap<N>` and `ci_per_object_share.cap<N>` for caps 1,024
  and 4,096: the variant with one dictionary per object, each object its own
  block numbering, at `D` 16, each object's index with its own trailer.
- `ci_bounded_candidates_total`: terms the bounded builder tracked exactly,
  summed over outputs; above `ci_terms_passing_total.d16` by the sketch's
  false positives. `ci_bounded_candidates_largest`: the most terms any one
  output's builder tracked exactly.
- `ci_bounded_cpu_s_median`: process CPU of the bounded build per repeat (the
  sketch's allocation, both passes and the encode, never a GET), median over
  `--repeat`; and
  `ci_bounded_cpu_us_per_row`, that median minus twice
  `tokenize_cpu_s_median`, per row, marked `noisy` like the other CPU
  differences. Each of the build's two passes decodes and tokenizes every
  object, so both come off, and the figure is the bounded builder's own work
  over the same decode-and-tokenize baseline `build_cpu_us_per_row` uses
  (`count_index::CI_BOUNDED_PASSES`,
  `the_bounded_cpu_figure_takes_off_both_passes_decode_and_tokenize`).
- `ci_bounded_peak_tracked_bytes`: the largest output's bounded builder peak,
  from its structures' capacities (sketch, candidates, their counts, the
  encoder); each output's builder starts empty (`ci_groups` holds each
  output's). An accounting, not the RSS.
- `ci_bounded_process_hwm_bytes`: the process's `VmHWM` read after each
  output's bounded build, reset before it, the largest over outputs and
  repeats. It holds the whole process (the binary, the census results, freed
  heap the allocator kept), so it bounds the builder from above. The stamp's
  `ci_hwm_reset=false` says the reset failed and the figure is the process's
  since start; a host without `/proc` leaves the figure missing.
- `ci_count_mismatches`: summed over outputs; anything but 0 is a failed run.

Per single-token `--term`, suffixed `.<token>` (figure 6 under the approved
reading): `ci_term_rows_indexed`, rows read back from the encoded index over
the outputs indexing the token; `ci_term_rows_unindexed`, the full census's
rows over the outputs holding it unindexed; `ci_term_rows_sum`, the two
summed; `ci_term_rows_total`, the census's rows over every output;
`ci_term_outputs_indexed`; `ci_term_outputs_unequal`, indexing outputs whose
index rows differ from the census's there; and the fallback floor,
`ci_term_fallback_body_bytes` and `ci_term_fallback_blocks`, the stored body
bytes and blocks holding the token in outputs where it is unindexed. Two
`--term` values with the same token are refused.

`ci_term_rows_unindexed` and `ci_term_rows_total` both come from the census
that built the index, so once every indexing output's rows equal the
census's, the sum equals that total by construction; comparing them proves
nothing. Figure 6's second equality is against a total registered before the
run: `--expect-rows TOKEN=N` (repeatable, `TOKEN` kept as the one token it
tokenizes to, so `ERROR=4` names `error`). The run prints one line per
registered total, `ci_expect_rows token="error" expected=4 rows_sum=4 equal`,
and figure 6 holds when `ci_term_outputs_unequal` is 0 for every term and
every registered total equals its term's `ci_term_rows_sum`
(`count_index::figure_six`). A registered total that differs, or whose token
no `--term` names, makes `ci_exact` false, the exactness line STOP and the
exit code 1
(`a_registered_total_that_differs_from_the_row_sum_stops_exactness`,
`a_registered_total_that_differs_or_names_no_term_fails_the_run`). A token
registered twice, or a value that is not `TOKEN=N`, is refused before any
pass. A run with no `--expect-rows` compares no total, and its exactness
line says so: `expected_totals=0/0`.

On the fixture, every term of its three outputs passes (each output has 1 or
3 blocks): `ci_bytes.d16 446` (each index's 8-byte trailer adds 24 bytes over
the three outputs, so it equals the probe's `probe_ci_bytes`),
`ci_share.d16 0.183162` (446 of 2,435 live bytes), `ci_bytes.d256 449`,
`ci_terms_passing_total.d16 15`, `ci_terms_passing_largest.d16 6`,
`ci_per_object_bytes.cap1024 583` (four objects, each index with its own
trailer, 32 bytes over the 551 without),
`ci_bounded_candidates_largest 6`, and `error` is indexed in both outputs
holding it, `ci_term_rows_sum.error 4`, which `--expect-rows ERROR=4` matches
(`token_census_cli`).

The run then prints the ADR-5165 bands, one `ci_band` line each, and one
`ci_decide` line per cell (`count_index::decision_lines`): `size.d16`,
`size.d64` and `size.d256` on `ci_share` (GO at most 0.02, STOP above 0.04);
`cpu` on `ci_bounded_cpu_us_per_row` (GO at most 2.5, STOP above 4.0,
refused when noisy); `peak.tracked` and `peak.process_hwm` on the two peak
figures (GO at most 256 MiB, STOP above 1 GiB); and `exactness`, GO when
`ci_count_mismatches` is 0 and figure 6 holds, else STOP, with the registered
totals that matched out of those given (`expected_totals=1/1`). The cold read
band (GO at most 0.4 s, STOP above 0.6 s) and figure 9's limits on a Q01 read
(at most 24 GETs and 20 MB, 20,000,000 bytes) are printed here and decided by
`count_index_probe`.

### count_index_probe

What a Q01 count of one term reads from a tenant's count indexes, timed. A
write run resolves the tenant as `token_census` does, builds each output's
`CI(16, 4096)` with the bounded builder, and writes each encoded index
(dictionary blocks, payload, sparse index, metadata, then the sparse index's
and metadata's lengths as two u32 LE) and a `manifest.json` holding each
`--term`'s counts as written under a scratch prefix
(`count-index-probe/<tenant hash>/<pid>` unless `--prefix`). It writes only to
`RAVEL_PROBE_BUCKET`, refused when unset or equal to `RAVEL_S3_BUCKET`
(`count_index::tests::the_probe_refuses_a_scratch_bucket_that_is_the_data_bucket`,
`count_index_probe_cli`), and reads the tenant's data through a store that
refuses every write
(`count_index::tests::the_fixture_probe_writes_nothing_to_the_data_store`).

Per `--term` and repeat it reads every output's index at once: a GET of the
last 4 KiB (the trailer, metadata and sparse index, and the whole index when
it is smaller), then the dictionary block that would hold the token, then the
token's payload, each skipped when an earlier GET already holds its bytes
(`count_index::read_term_counts`). It checks every read against the manifest's
counts and fails on a difference
(`the_probe_reads_back_exactly_the_counts_it_wrote`). It prints one
`probe_read` line per read (GETs, bytes the GETs returned, wall seconds,
outputs holding the token, rows), then the figures `probe_outputs`,
`probe_ci_bytes` and `probe_cold_read_s`, and per token `probe_gets`,
`probe_bytes`, `probe_outputs_hit`, `probe_rows`, `probe_warm_reads` and
`probe_warm_wall_s_median` (`none` when the token had no warm read)
(`count_index::probe_summary`). The manifest read is not in any read's
figures.

The invocation's first read, the first `--term`'s first read, is the cold
read: `probe_cold_read_s` is its wall time and one `probe_decide cold_read`
line decides the cold-read band (GO at most 0.4 s, STOP above 0.6 s) on it
alone. Every later read is warm, the same term's repeats and every read of a
later term (whose tail GETs repeat bytes the first term already read), and
is reported only in that term's warm figures; no median ever decides the
cold band
(`the_probe_decides_the_cold_read_on_the_first_read_and_reports_warm_reads_apart`,
`count_index_probe_cli`). Per token, one `probe_decide q01_read.<token>` line
holds the read to figure 9's registered limits, at most 24 GETs and 20 MB
(20,000,000 bytes) over every output; GO within both, STOP past either, and a
STOP prints `over_limits:` and exits 1. GETs and bytes are the same on every
read of a token, or the run fails.

Unless `--keep`, the run deletes the objects it wrote, each key recorded as
its put succeeds (so a write that fails part way still deletes what it left),
and never lists or deletes anything else under the prefix
(`count_index::probe_delete_keys`,
`a_write_that_fails_part_way_names_the_keys_it_left`,
`the_probe_reads_back_exactly_the_counts_it_wrote`). A `--read-only` run deletes the objects
the write run's manifest records: each output's index, refused unless its key
is the name the probe gives that output under the prefix, and the manifest
itself (`count_index::probe_manifest_keys`, pinned in
`the_probe_reads_back_exactly_the_counts_it_wrote`). On the fixture each output's
index is under 4 KiB, so a read of `error` is 3 GETs and 446 bytes, 2
outputs holding it and 4 rows (`count_index_probe_cli`).

Only the first read after a dropped page cache is cold, and only on a store
that serves from it (a self-hosted S3-compatible store on the same host). A
write run's first read follows its own puts, so it is not cold. The sequence
for a cold read is write, drop, then read:

```sh
# 1. Build and write the indexes, and keep them; this run's reads are warm.
RAVEL_S3_BUCKET=data RAVEL_PROBE_BUCKET=scratch count_index_probe \
    --tenant-hash <hex> --term error --keep
# 2. Drop the page cache on the store's host.
sync; echo 3 | sudo tee /proc/sys/vm/drop_caches
# 3. Read: the first read is cold and decides the band; the other four are
#    warm. Then delete the objects step 1 wrote.
RAVEL_S3_BUCKET=data RAVEL_PROBE_BUCKET=scratch count_index_probe \
    --tenant-hash <hex> --term error --read-only --prefix <printed prefix> \
    --repeat 5
```

To read a second term cold, give step 3 `--keep`, then repeat steps 2 and 3
with that term first; the last step 3 runs without `--keep` and deletes.

### The gate

`--decide` prints one line for the one tenant the run measured; it never
combines corpora. GO when `base_index_share` is at most 0.08 and
`build_cpu_us_per_row` at most 2.5; STOP when the share is above 0.12 or the
CPU above 4.0; EXPERIMENTAL otherwise (`token_census::decide`, ADR-5060
decision 1). Row sets count against the same cap in ADR-5060 but are not part
of `base_index_share` or `build_cpu_us_per_row`; read them from their own
figures.

The gate reads the share first. A share above 0.12 is STOP whatever the CPU
figures say, noisy or not. Otherwise a noisy `build_cpu_us_per_row` refuses:
the run prints `refused:`, takes no decision, writes `refused` into the JSON
report, and exits 1. The diagnostic CPU figures never refuse
(`token_census::tests::a_share_past_the_stop_bound_stops_whatever_the_cpu_figures`,
`a_negative_gated_figure_at_a_go_share_refuses`,
`a_negative_diagnostic_figure_never_refuses`). The fixture's share is 0.219302,
so its run decides STOP on any machine (`token_census_cli`).

```sh
RAVEL_S3_BUCKET=... token_census --tenant-hash <hex> \
    --decide --term error --out tenant.json
token_census --store gcs --gcs-bucket <bucket> --tenant-hash <hex> \
    --output 0/494801 --term error --out one-output.json
token_census --fixture --decide    # the built-in fixture tenant
```

### Selecting outputs and the store (issue #5340)

`--output SHARD/HOUR` runs the named compaction output only, and is
repeatable. `HOUR` is the `ingest_hour_bucket` number, so the pair is the
`shard=` and `hour=` of an `s1c_output` line. It applies to the census passes
and to `--s1c`. The tenant is resolved in full as without the flag; the
outputs not named are then dropped, and their data objects are not read
(`a_gcs_run_writes_nothing_to_the_store`, in the binary's own tests). The
named outputs run by shard, then hour, in whatever order they were given
(`token_census_cli::output_runs_the_named_outputs_only`,
`token_census_s1c::s1c_output_runs_the_named_output_only`). Without the flag
every served output runs.

Refused, with a non-zero exit and nothing on stdout:

- an output the tenant does not serve, by name, also when others named with
  it are served; no output runs
  (`token_census_cli::an_unserved_a_repeated_and_a_malformed_output_are_refused`);
- an output named twice, and a value that is not two numbers (same test);
- `--output` with `--cell A`, `A2` or `A3`, whose registered totals are the
  whole tenant's (`token_census_s1c::cells_with_registered_totals_refuse_output`).
  The other cells register no totals and take it (C1 and S1 in the same
  test).

`--expect-rows` and `--expect-indexed` are held against the selected outputs,
so a whole tenant's total reads unequal on a part of it unless every row of
the token lies in the selected outputs. With `--output`, a `decide` line and a
C or D cell's `ci_decide` lines decide on the selected outputs only; the
stamp's `counts_cover` says which.

The stamp line of both runs ends with four fields, and the JSON report carries
`store`, `outputs_selected` and `counts_cover` too (in `stamp` for the census,
at the top level for `--s1c`):

| field | value |
|---|---|
| `store` | `s3` or `gcs`; `memory` for `--fixture`, which reads its own in-memory store (`--store gcs` still needs `--gcs-bucket` there) |
| `outputs_selected` | `all`, or the selected outputs as `SHARD/HOUR,SHARD/HOUR` |
| `counts_cover` | `all_served_outputs` without `--output`, `selected_outputs_only` with it |
| `rows` | the rows of the outputs run |

Under `counts_cover=selected_outputs_only` the stamp's `objects`,
`objects_l0`, `objects_l1`, `live_bytes`, `groups` and `rows`, and the census
stamp's `largest_group_*` and `peak_tracked_bytes_sum`, count the selected
outputs and are not the tenant's totals. `shard_count`, `shard_generations`,
`shard_source`, `watermark_hour` and `pending_erasure` are the tenant's either
way
(`token_census_tenant::a_selection_narrows_the_counts_and_refuses_an_unserved_output`).

`--store gcs --gcs-bucket NAME` reads the tenant from a GCS bucket through
`GcsStore` at `GcsConfig::new`'s defaults, with Application Default
Credentials: the key file `GOOGLE_APPLICATION_CREDENTIALS` names, else what
the environment supplies. `--gcs-bucket` is required with `--store gcs` and
refused with `--store s3`, the default
(`token_census_cli::the_gcs_bucket_goes_with_the_gcs_store_only`). A run over
GCS issues no PUT and no DELETE to the bucket, checked on a fake GCS endpoint
for the census and `--s1c`, with and without `--output`
(`a_gcs_run_writes_nothing_to_the_store`).

### S1c: the shipping count-index builder (issue #5263, ADR-5255 decision 11)

`--s1c` runs S1c instead of the census passes, over the same served outputs,
or over the ones `--output SHARD/HOUR` names ("Selecting outputs and the
store" above, with `--store gcs`).
Report-only: the tenant's store is only read, and the builder's output stays
in memory. Per output (`token_census::s1c`):

- The output's L0 inputs are re-created by time, as ingest flushes cut them.
  The output's served objects are read twice. The first pass keys every row
  by its observed timestamp (ingest sets it to the receive time when the
  client sends none), or by its event timestamp where the observed one is
  zero. The keyed order is then cut into inputs of `--input-rows` rows,
  65,536 by default. The second pass routes each row to its input, so each
  input spans every stream active in its window. On a fixture of 32 streams
  interleaved in time and served as two stream-sorted parts, every input
  holds all 32 streams and the compactor takes the two-level route
  (`s1c_time_cut_inputs_reach_the_two_level_route`). When an object leaves
  more than 2,097,152 decoded rows held, the seeder encodes its largest open
  inputs aside, and the inputs it writes are byte-identical to an unspilled
  seed's (`s1c_spilled_inputs_are_the_unspilled_inputs`). A row whose key
  falls outside the output's ingest hour, as when a loader set the observed
  time to a historical event time, and a row keyed by its event timestamp
  are each counted. Inputs cut over such rows are cut by event time, not
  ingest order, so the order row below questions the run
  (`out_of_hour_rows_make_order_experimental`).
- The inputs are written with what compaction learns from its inputs, read
  from the served objects: the POSTINGS field names, the KEY_IDX fields, the
  declared columns their records carry (stamped on each input's commit
  record), the sort descriptor and clustering generation, and the bloom
  scope. Objects of one output that disagree on the sort descriptor, the
  clustering generation, a KEY_IDX field's type or a declared column's type
  cannot be reproduced by one set of inputs, and the run is refused with
  the setting named. So is a section that cannot be read, or an input the
  writer refuses (`s1c_seeded_inputs_carry_the_served_settings`,
  `s1c_refuses_a_setting_it_cannot_reproduce`). One `s1c_input_settings`
  line per output prints what was copied.
- `ravel_maintain::compact_bucket` compacts that bucket with
  `count_index_build` on, the default 160 MiB budget and the scatter route
  off, except under `--scatter-route` (the scatter cell, below). `--level2-workers N` pins the level-2 worker
  count W2 to the production value, and each two-level output's builders are
  that count (`s1c_pinned_level2_workers_reach_the_builders`). Without it, on
  the CLI and server-parts geometries, W2 is the compactor's derivation on
  the census host. A `s1c_warning` line then says so, and the stamp reads
  `w2_source=derived_on_census_host`. The CLI
  geometry is a hypothetical writer-on CLI: the RLOG memory target
  `ravel-cli maintain` derives from host memory, net of the builder budget,
  with the stored target following it. The shipped `ravel-cli maintain` has
  no count-index switch and deducts no builder budget, so its own target can
  be higher than this geometry's. `--server-parts` caps parts at 5,500,000 stored bytes, so they close
  on the stored-target probe and its bytes are reused
  (`s1c::tests::the_server_parts_geometry_closes_on_the_probe_cap`).
  `--default-server-parts` derives the part targets and each output's
  admission grant as a ravel-server started with default flags and the
  count-index writer on does (`s1c::derive_default_server_parts`,
  `s1c::server_grant`):
  - Host. `--server-host-cores`, `--server-host-mem-total-bytes`,
    `--server-host-mem-available-bytes`, `--server-host-rss-bytes` and
    `--server-host-cgroup-limit-bytes` (a byte count or `none`) fill the
    server's `HostProfile`; each one not given is the census host's own
    reading (`HostProfile::detect`). The server's `resolve_performance`
    derives its memory budget from them. With the figures an n2d-standard-8
    server logged at startup, the budget is 30,266,130,432 bytes
    (`derived-available`) and the writer-off part target 274,727,936 bytes,
    the memory share of a merge budget of 8,791,293,952 bytes over 4
    merges, as logged (`calibration_host_derives_the_logged_targets`). A
    model that ignores `MemAvailable` derives 313,623,424 bytes there.
  - Builder budget. ADR-5255 decision 7 deducts the builder budget times
    the unit concurrency (4 x 160 MiB) from that merge budget before the
    target is derived: `deduct_count_index_budget`, then
    `ResolvedL1PartMemoryTarget::resolve` and `apply_to`. On the
    calibration host the writer-on target is the 256 MiB floor, and the
    cell runs at it, with the stored target equal to it. The stamp prints
    both targets.
  - Admission. Each output is priced as ravel-server's admission prices a
    unit planned while the server ingests: `decide_admission_under_plan`
    over the server's configuration, its CPU share plan on
    `--server-host-cores` (3 of 8 on the calibration host), its scatter
    route availability and `unit_estimate` over the inputs' commit
    records, called with the route flag `decide_admission_under_plan`
    passes it, with no other unit running. The run takes that grant's unit
    concurrency and resident ceiling and is planned on its cores, so the
    compactor derives W1 and W2 on the grant
    (`w2_source=derived_from_server_grant`) unless `--level2-workers` pins
    W2. On the calibration host admission computes, for a 117,000,000-row
    unit, `share`, a core share of 3 and a unit concurrency of 1, its
    `k = 1` grant priced by the scatter route model at 807.3 s and not
    forced, where it computed `share_route` before the route price; no
    server has logged that unit on this rule. A 3,000-row unit still gets
    `share`, 1 and 3, priced by the two-level model, as that server logged
    for first-hour units. Both are pinned by
    `default_server_runs_each_output_on_its_admission_grant`, and the
    stamp prints the model as `grant_estimate_model`. A census host with
    fewer cores than the grant's plan is refused.
  - Divergences. Without `--scatter-route` the scatter route stays off. A
    default server sends a unit that fails the geometry check to the route
    first (and, with `--count-index-build`, builds that unit's index there),
    so the census measures a
    merge that server would not run for such a unit; the stamp reads
    `scatter_route=off_divergent_from_server`. `--scatter-route` turns the
    route and its builders on (the scatter cell, below). Each output is
    compacted alone, so its grant is a lone unit's.
  - `--default-server-parts` cannot be given with `--server-parts`, and a
    `--server-host-*` flag is refused without it.
- Every S1c compaction runs with `min_compaction_inputs` 1, below the
  production default of 2 (`DEFAULT_MIN_COMPACTION_INPUTS`), and the stamp
  says `min_compaction_inputs=1`
  (`s1c_time_cut_inputs_reach_the_two_level_route`). An output of one served
  object under `--input-rows` rows seeds one input, and at 2 the compactor
  would skip its bucket and measure nothing. The setting only decides whether
  a bucket compacts, so an output seeded into two or more inputs compacts as
  production would. A one-input output is one production leaves uncompacted
  and so unindexed.
- The parts that compaction published are read back in part order and
  censused without a bound. Every indexed term's block count, `rows_total`
  and per-block counts are compared with that census
  (`s1c::exactness_mismatches`, `s1c_flags_a_mismatch`).
- An abandoned or not-built output counts as not indexed in every coverage
  row: its rows are scanned rows and its blocks the census's, never the
  abandoned builder's `total_blocks`
  (`s1c_counts_an_abandoned_output_as_not_indexed`).
- `--repeat` pairs of compactions, index on and index off, are timed with
  process CPU. The index-on arm also times encoding the output's `.cidx`
  object, as production will encode it (`s1c_cpu_includes_the_index_encode`).
  The CPU figure is the median of the per-pair differences, per row
  (`s1c::tests::build_cpu_subtracts_the_index_off_compaction`).

It prints the stamp, at most one `s1c_warning` line, an `s1c_stamp` line,
then per output one `s1c_output` line and one `s1c_input_settings` line, the
builder and CPU split lines (below), the figures, the bands, one `ci_decide s1c.<row>` line per gated row and one
`s1c_decide` line. Each `s1c_output` line is printed once, on stdout; stderr
carries one `s1c_progress` line per output. The `s1c_stamp` line holds the
geometry, budget, memory and stored targets, `level2_workers` and
`w2_source`, the level-2 workers each output ran, the outputs on each route,
`--expect-route`, the seeding (`seed_input_cut=time`, `--input-rows`), any
compactor override (`config_overrides=none` on a census run), the cell, and
how parts closed. `unit_concurrency` is 1 on the CLI and server-parts
geometries and the outputs' granted unit concurrency on the default-server
one, whose stamp also carries the host it was given (`server_host_*`, with
`server_host_flags` naming the fields set by flag), the server's memory
budget and its source, its merge memory budget, the writer-off and
writer-on targets with their bounds and the deduction between them, its
steady CPU plan, `scatter_route=off_divergent_from_server`, and each grant
field (`grant_reason`, `grant_plan_cores`, `grant_usable_cores`,
`grant_unit_concurrency`, `grant_ceiling_bytes`, `grant_core_share`,
`grant_forced`), each the outputs' distinct values in output order
(`default_server_parts_flag_stamps_the_server_derivation`). Each published
part's close is read back from the part (`s1c::part_close`): the memory
target when its records' `estimate_record` sum reaches it, else the
stored-target probe when its bytes reach the stored target, else the end of
its range or input. The run is refused when those counts disagree with the
merge tracker's: the probe count must equal the tracker's, and the memory
count equal it on a single-level output and not exceed it on a two-level
one, whose tracker also counts level-1 scratch runs closing at their run
target (`s1c::tests::part_close_reads_the_target_from_the_part`). The
stamp's `part_closing` is `memory_target` when no published part closed on
a probe, `probe` when none closed on the memory target, `mixed` when both
occur, and `end_only` when every part ended its range or input
(`s1c::tests::part_closing_names_the_targets_that_closed_parts`). The
`s1c_output` line holds the output's `route` (`single`, `two-level` or,
under `--scatter-route`, `scatter`),
`ranges`, the memory-, probe- and end-closed part counts, `probes_run`,
`tracker_memory_target_flushes`, `ts_fallback_rows`, `out_of_hour_rows`
and, on the default-server geometry, its grant. The figure lines, each printed exactly once
(`s1c_fixture_run_prints_every_figure_once_and_exits_zero_on_stop`):
`s1c_outputs`, `s1c_outputs_indexed`, `s1c_two_level_outputs`, `s1c_rows`,
`s1c_blocks`,
`s1c_live_bytes`, `s1c_index_bytes`, `s1c_exactness_mismatches`,
`s1c_order_out_of_hour_rows`, `s1c_order_fallback_rows` (each summed over
outputs), `s1c_expect_rows.<token>` per `--expect-rows`, then per coverage token
`s1c_<token>_outputs_indexed`, `s1c_<token>_rows_indexed` and
`s1c_<token>_rows_scanned`, then `s1c_ci_share`, `s1c_tracked_peak_max`,
`s1c_merge_peak_max`, `s1c_build_cpu_us_per_row`, `s1c_evicted_terms`,
`s1c_room_refusals`, `s1c_filter_refusals`, `s1c_abandoned_outputs`,
`s1c_not_built_outputs`, `s1c_unindexed_blocks` and `s1c_peak_staged_bytes`.
The coverage tokens are the single-token `--term` values, then any token an
`--expect-rows` or `--expect-indexed` names that no `--term` did.
`s1c_index_bytes` is each indexed output's builder output encoded as its
`.cidx` object. `s1c_peak_staged_bytes` is the largest staging any published
part takes, restaged from its rows; parts whose restaging the share refused
are counted in the `s1c_output` line's `staged_capped_parts`. Each part is
restaged at the share its builder had: the budget over the output's level-2
workers W2 for a two-level output, the whole budget for a single-level one,
raised to the builder's minimum. The `s1c_output` line prints it as
`restage_share_bytes`
(`s1c_two_level_parts_restage_at_the_worker_share`).

**Builders and their CPU.** After the `s1c_output` lines the census prints,
for each index-on run, one `s1c_builder_run` line, then one `s1c_builders`
line for the cell, then the `s1c_index_on_cpu` lines. All of it is reported,
none of it gated.

- `s1c_builder_run`: `run` (the repeat, from 1), `route`, `workers` (the
  scatter route's range workers, a two-level output's level-2 workers, or 1
  for a single-level one), `encode_tasks` (the part encodes each range worker
  runs at once, each staging its counts into that worker's builder share; 0 on
  another route), `core_share` (the cores the run's configuration gave the
  unit, which the route sizes its workers and encode tasks with),
  `builders_started`, `share_too_small` (the
  builders refused because their share is under the builder's minimum or
  cannot hold the worker's part of the merge scratch, which
  `CountIndexWorker::new` reserves from it at once: every
  worker of the run, since the shares are equal), `index_abandoned` (0 or 1),
  `builder_share_bytes` (each worker's share, the budget over the workers
  rounded down) and `result`. The builder counts come from the run's
  `CountIndexResult`, not from a log line
  (`a_budget_under_one_builder_counts_every_worker_as_share_too_small`). The
  run is refused when the summed share the builders report is not that many
  equal shares
  (`s1c::tests::a_builder_run_is_refused_when_the_builders_disagree`).
- `s1c_builders`: `range_workers_pin`, `range_workers_source`
  (`range_workers_flag` for a count, `range_workers_max` for `max`) and
  `unloaded_core_share`, each `none` without `--range-workers`, then
  `workers`, `builders_started` and `share_too_small` summed over the
  index-on runs, and `abandoned_outputs`, the outputs any index-on run
  abandoned the index of.
- `s1c_index_on_cpu` (issue #5389): the run's `probe_closed_parts` and its
  process CPU, `index_on_cpu_ns`, split into `read_back_cpu_ns` (opening the
  probe-closed parts and decoding their blocks again), `tokenize_cpu_ns`
  (tokenizing those bodies and staging each row's counts in the builder) and
  `other_cpu_ns`, the total less those two
  (`index_on_cpu_splits_out_the_read_back_of_probe_closed_parts`,
  `index_on_cpu_laps_are_charged_to_their_phase`). The total
  is the index-on run, not the index's added CPU, which is
  `s1c_build_cpu_us_per_row`; divide by the line's `rows` to compare. The
  staging is inside `tokenize_cpu_ns` because the two alternate row by row. A
  fix that reuses the probe's tokens would still stage their counts, so
  `tokenize_cpu_ns` is an upper bound on the tokenizing CPU it saves.
  Only a build with `--features stage-timing` measures it; any other prints
  one line per output reading `split=not_measured`
  (`index_on_cpu_split_is_marked_unmeasured_without_stage_timing`).

The encode tasks, on the `s1c_builder_run` and `s1c_output` lines, are the one
figure still read from a log event, the one the route writes when it has built
the unit: the scatter route reports the count nowhere else.

The gated rows (`s1c::s1c_decide`):

| Row | GO | STOP |
|---|---|---|
| `s1c_exactness_mismatches` | 0 | any |
| `s1c_expect_rows.<token>` | equal to `--expect-rows` | any difference |
| `s1c_<token>_outputs_indexed`, per `--expect-indexed` | at least N; fewer is between | none |
| `s1c_ci_share` | at most 2.0 % | above 4.0 % |
| `s1c_tracked_peak_max` | at most the budget | above it |
| `s1c_build_cpu_us_per_row` | at most 2.5, at `--repeat` 5 or more | above 4, at `--repeat` 5 or more; below 5 repeats, or a negative value, is between |
| `s1c_abandoned_outputs` | 0 | any with `--server-parts` or `--default-server-parts`; otherwise any is between |
| `part_closing`, with `--default-server-parts` only: per output, the published parts closed on the memory target, on a probe and at the end of a range or input | no published part of any output closed on a probe | any probe-closed published part, or no output; the line lists each output as `shard/hour=parts:P,memory:M,probe:Q,end:E,probes:R,ranges:N`, with probes run and ranges reported, not gated |
| `not_built`: `s1c_not_built_outputs` | 0 | none; any output whose builder reported NotBuilt is between and listed as `shard/hour=reason` |
| `route` | `--expect-route single`, `two-level` or `scatter`, every output on it | none; an output off it is between and listed, and `--expect-route any` (the default) is between, except under `--cell S1`, where it prints no route line |
| `w2` | `--level2-workers` given, or `--default-server-parts` (W2 derived on each output's server grant, or set by `--range-workers`) | none; otherwise W2 was derived on the census host and the row is between |
| `order`: `s1c_order_out_of_hour_rows`, `s1c_order_fallback_rows` | each at most 0.1 % of every output's rows | none; an output above it is between and listed as `shard/hour=out_of_hour:fallback/rows` |
| `cell` | `--cell` given (for `--cell S1`, with `--expect-rows` too) | none; without `--cell` it is between |

Every cell counts an output as abandoned, or not built, when any of its
index-on runs abandoned or built no index, not only the first, and checks
exactness on every index-on run. Each `s1c_output` line prints
`abandoned_runs` and `not_built_runs`.

**The scatter cell (`--default-server-parts --scatter-route`, `--cell S1`).**
ADR-5255's writer-scope amendment wires publication of the scatter route's
count index only after a census cell with the route on, over a tenant
ingested in real order, reads GO on these rows. `--scatter-route` turns on
the route and `count_index_scatter_build` on the default-server geometry:
units that fail the geometry check take the route, whose range workers each
build the index with an equal share of one builder budget, and the others
run single-level as before. Divergence: the census runs without admission,
so the route's lifetime check is not run, and an output a server would send
two-level for its estimated lifetime is counted as scatter; the stamp reads
`scatter_lifetime_check=not_run`, `scatter_route=on` and
`count_index_scatter_build=on`, and adds `scatter_outputs`. Each scatter
output's line adds `range_workers` and `encode_tasks` for every run,
`worker_budget_share_derived` (the builders' summed share divided by the
workers, assuming an equal split), `scatter_refused` and `off_route_runs`.

`--range-workers N|max` (issue #5440) runs every unit as the server does with
ingest idle and that unit alone, and sets its scatter range workers, index on
and index off. Without it a unit runs on the grant of a server that is
ingesting. It needs the scatter route and cannot be given with
`--level2-workers` (`range_workers_flag_reaches_the_census_report`).

- The grant is the one `s1c::unloaded_grant` gives: a plan of all
  `--server-host-cores` (`grant_reason=idle_widening`), one unit, so the whole
  merge budget as its ceiling and the unloaded core share, `unit_core_share`
  of those cores
  (`range_worker_pin_sets_the_builders_started_and_their_shares`). The route
  derives its encode tasks as the parts a worker's memory holds, at most the
  core share, so a cell pinned at 8 on 8 cores with room for 7 parts per
  worker runs 7 of them, where the loaded grant's share of 3 gives 3
  (`a_pinned_unit_runs_the_unloaded_servers_encode_tasks`).
- On an idle server admission may still grant a unit that fits its limit in a
  smaller share a unit concurrency above 1, and so fewer cores. The pinned
  cell measures the lone unit at a unit concurrency of 1.
- `max` is the count the route itself derives there: the unloaded core share,
  one range worker per `--server-host-cores` core, lowered to what the ceiling
  holds beside the builder budget and to the unit's ranges
  (`range_workers_max_is_the_simulated_servers_unloaded_share`,
  `a_max_run_starts_the_route_derived_workers`). `range_workers_pin` prints it
  before the ranges are known. It is not the physical cores plus one: that is
  a different limit, which the route puts on its spill workers for a unit on
  the low-priority pool.
- A count above the unloaded core share is refused with the share named, since
  no unit of that host derives it
  (`a_range_worker_count_above_the_unloaded_share_is_refused`).
- A census host with fewer cores than `--server-host-cores` is refused, as for
  any grant that plans more cores than it has.
- The route starts at most one worker per range of the unit, and refuses a
  count whose shares its ceiling does not hold, in which case the unit runs
  two-level and `scatter_refused` says why. Read `workers` on the
  `s1c_builder_run` lines, not the pin.
- `CompactorConfig` has one setting for the route's range workers and a
  two-level merge's `W2`, so an output that runs two-level runs a pinned
  count too, and with `max` the `W2` the compactor derives on the unloaded
  share. The `w2` row names the pin (`w2_source=range_workers_flag` or
  `range_workers_max`), since no production `W2` was given.

Under `--cell S1` the bands above apply unchanged, with these differences:

- The `ci_share` and `cpu` rows decide on the scatter outputs alone
  (`s1c_scatter_ci_share`, `s1c_scatter_build_cpu_us_per_row`); the pooled
  `s1c_ci_share` and `s1c_build_cpu_us_per_row` are reported. With no
  scatter output both rows are between.
- Each output's index-off runs are pinned to the range workers its first
  index-on run started, or to a `--range-workers` count. The index-off run's workers then each get a larger
  share of the ceiling, so its encode tasks can differ. A pair whose workers
  still differ, or that took different routes, is left out of the CPU
  figure and counted in `s1c_cpu_excluded_outputs`.
- `s1c_scatter_outputs`: GO with at least one scatter output; 0 is between
  (a cell where no output took the route measures nothing of the route).
- Under the default `--expect-route any`, S1 prints no route decision
  line: outputs are reported by route, not gated. Given `single`,
  `two-level` or `scatter`, the route row gates as in the other cells, so
  one output on another route makes the cell between.
- S1 has no registered corpus: its totals come from `--expect-rows`, and
  without them the `cell` row is between. With `--output` those are the
  selected outputs' totals, and the decision covers those outputs only.

The CPU row's 5-repeat floor is `s1c::tests::the_cpu_row_decides_only_at_five_repeats`,
the route row's listing `s1c::tests::a_route_mismatch_is_between_and_listed`,
an unchecked route `s1c::tests::route_any_cannot_go`, the not_built row
`s1c::tests::all_not_built_cannot_go`, the w2 row
`s1c::tests::no_pinned_w2_cannot_go`, the order band
`s1c::tests::order_band_is_one_per_mille_of_each_output`, the part-closing
row `s1c::tests::part_closing_row_stops_only_on_a_probe_closed_part` (on
real outputs: `two_level_published_parts_close_on_the_memory_target`, a
two-level output whose tracker counts more memory-target closes than it
published parts, and `single_level_output_of_several_ranges_through_the_band`,
a single-level output cut into several ranges, GO, and the same output
closing parts on probes, STOP), and the cell row
`s1c::tests::no_cell_cannot_go`. So a cell decides GO only with `--cell`,
`--level2-workers` or `--default-server-parts`, `--expect-route single` or
`two-level` (for S1, `--expect-route any` or the route the outputs took),
and no output reported NotBuilt. The order
row questions the measurement, not the index, so it never stops a cell. The
`--fixture` tenant's hour-1 outputs hold rows whose observed times lie
outside hour 1, so its order row is between.

`--cell A|A2|A3|C1|C2|C3|D1|D2|D3` sets what ADR-5255 registers for that
cell. A, A2 and A3 get `--expect-rows error=93638388` and `payment=2066686`.
A gets `--expect-indexed error=5`, and A2 and A3 `error=8`. A2, C2 and D2 get
`--server-parts`, and A3, C3 and D3, the same tenants and expectations as
A2, C2 and D2, get `--default-server-parts` (ADR-5255, default-server cells
amendment); the `--server-host-*` flags may be given with them. The ADR
registers no token totals for C1, C2, C3, D1, D2 or D3, so their rows are
exactness and the bands above. `--cell` cannot be given with
`--expect-rows`, `--expect-indexed`, `--server-parts` or
`--default-server-parts`, and `--cell A`, `A2` and `A3` cannot be given with
`--output`, since their totals are the whole tenant's
(`s1c_cell_presets_the_rows_and_refuses_overrides`,
`cell_a3_runs_at_the_default_server_geometry`,
`s1c::tests::cell_presets_carry_the_adr_rows`).

The cell is GO when every gated row is GO, STOP when any is STOP, and
EXPERIMENTAL otherwise. The exit code is 0 whatever the decision, and 1 on an
error or a figure missing or printed twice (`s1c_missing_figure_fails`). The
JSON report holds the stamps, every output's row, the figures and the
decision lines.

```sh
RAVEL_S3_BUCKET=... token_census --tenant-hash <hex> --s1c --repeat 5 \
    --cell A --level2-workers <W2> --expect-route two-level \
    --term error --out s1c-a.json
token_census --store gcs --gcs-bucket <bucket> --tenant-hash <hex> --s1c \
    --repeat 5 --cell S1 --output 0/494801 --expect-rows error=<N> \
    --out s1c-s1.json
token_census --store gcs --gcs-bucket <bucket> --tenant-hash <hex> --s1c \
    --repeat 5 --cell S1 --range-workers max --expect-rows error=<N> \
    --out s1c-s1-max.json
token_census --fixture --s1c --term error --expect-rows error=4
```

`<N>` is the token's row total over the named outputs.

`<W2>` is the level-2 worker count production compaction runs for that
cell's geometry, read from its request ledger's `level2_workers`; the census
host's derivation is not it.

## range_get_probe

Issue #5355 (ADR-5480 decision 6; ADR-5173, open question 1). It times ranged
GETs of several sizes through the S3 adapter the server uses, to show what a
small ranged GET costs next to a large one. It is report-only: no production
path calls it, and it lists and reads through a store that refuses every write
(`the_probe_store_refuses_a_put`). No run against real storage is recorded
here yet.

The sequence:

1. List every `--prefix` (repeatable) to its last page. A prefix holding no
   object is an error, and an object under two prefixes is listed once
   (`the_listing_is_whole_and_each_key_is_listed_once`). The tool has no default
   prefix: without `--prefix` or `--fixture` it refuses to run
   (`range_get_probe_cli`).
2. Plan every GET of the run from the listing and `--seed`. A cell is one entry
   of `--sizes`: a range size in bytes, or `whole` for a GET of one whole
   object. Each GET draws one of the cell's eligible objects, all equally likely
   whatever their size, then a uniformly random offset at which the range lies
   inside the object (`every_planned_range_lies_inside_its_object`). An object
   smaller than the range is not eligible, and an empty object is not eligible
   for `whole`. The same listing, options and seed give the same plan, and each
   round draws its own objects and offsets
   (`the_seed_decides_the_plan_and_rounds_differ`). A cell with no eligible
   object refuses the run before any GET, naming the cell and the largest
   object (`a_cell_with_no_eligible_object_is_refused_before_any_get`).
3. Run the cells one after another, `--requests` GETs each. Odd rounds run them
   in the order given and even rounds in reverse, so that drift does not land on
   one size (`even_rounds_run_the_cells_in_reverse`). At most `--permits` GETs
   are in flight, bounded by the server's permit type
   (`ravel_query::GetLimiter`), and a permit is held until the GET's body has
   arrived in full (`exactly_the_permitted_gets_are_in_flight`).
4. Check the report against the plan (`range_get_probe::check`), print it, and
   write it as JSON to `--out`.

The adapter is `S3Store` with `S3HttpConfig::default()`. For reads that is the
configuration of a server on its default flags: the server's own default turns
an upload checksum on, which only a write carries. The probe has no option for a
server that sets `--s3-request-stored-checksum` or `--s3-max-whole-read-bytes`
to something else. The connection settings come from the `RAVEL_S3_*` environment
(`ravel_bench::harness::s3_config_from_env`).

### Figures

Each figure is given per cell over all rounds (`all_rounds` in the JSON) and for
each round. The printed lines are `figure <cell>.all.<figure> <value>` and
`figure <cell>.round1.<figure> <value>`. Over all rounds, `wall_s` and every
count but `eligible_objects` are sums over the rounds, and the latencies are
quantiles over every round's GETs.

| Figure | Unit | What it is |
|---|---|---|
| `requests_completed` | GETs | GETs that returned exactly the bytes asked for |
| `eligible_objects` | objects | objects large enough for the cell; the same in every round |
| `bytes_received` | bytes | body bytes of the completed GETs, without headers or bytes a retry sent again |
| `wall_s` | seconds | the first GET's issue to the last body's end |
| `wall_per_get_ms` | milliseconds | `wall_s` over `requests_completed`; not a latency |
| `wall_per_gb_s` | seconds | `wall_s` per 10^9 bytes of `bytes_received` |
| `latency_first_byte_ms_median`, `_p90`, `_p99` | milliseconds | one GET's issue to its response headers |
| `latency_last_byte_ms_median`, `_p90`, `_p99` | milliseconds | one GET's issue to the end of its body |
| `completed_calls` | calls | GET calls the store's own counter saw complete |
| `http_attempts` | HTTP requests | requests sent for those calls, the client's retries included |

`wall_per_get_ms` and the latencies answer different questions. At 32 permits
the wall per GET is about a 32nd of the latency: 64 GETs of 10 ms each take
20 ms of wall, 0.3125 ms a GET
(`wall_per_get_is_not_the_latency_and_wall_is_not_their_sum`).

A latency starts when the GET is issued, after its permit is granted, so it has
no queueing for a permit in it. It includes any retry the S3 client makes
inside the call. Each GET is timed on its own and kept with its cell and round;
no figure is read from the store's shared latency histogram, whose size buckets
would pool neighbouring cells and every round
(`each_latency_figure_is_its_own_quantile_of_its_own_rounds`). Quantiles are
nearest-rank (`quantiles_are_nearest_rank`).

The run has no warm-up. The adapter lists through a client of its own, so the
first cell of round 1 opens its connections inside its own figures, up to
`--permits` of them. At 2,000 requests a p99 has 20 GETs above it, so that
round's p99 can be the time to connect. Read that cell's p99 from the later
rounds.

The last byte of a `whole` GET includes the adapter's check of the body against
the checksum the endpoint sends, if it sends one. A ranged GET has no such
check.

A retry raises `http_attempts` and not `requests_completed`
(`a_retried_s3_get_is_one_completed_request_and_two_attempts`). A `whole` GET of
an object above the adapter's whole-read cap (64 MiB by default) is several
HTTP requests under one permit, so there `http_attempts` passes
`completed_calls` with no retry.

The top of the JSON gives `prefixes`, `objects`, `object_bytes` (their summed
size), `unaddressable_keys` (listed keys that no read can address, left out of
`objects`; a warning on stderr names the count too), `permits`, `requests` (per
cell and round), `round_count` and `seed`, with `git` (the HEAD of the checkout
it runs in), `arch` and `nproc`. A round also gives `position`, the cell's
place in that round's order. The first printed line, `stamp`, holds the
same settings and `planned_bytes`, the body bytes the whole run will read; it
is printed before the first GET.

### Running it

```sh
RAVEL_S3_BUCKET=<bucket> RAVEL_S3_REGION=<region> \
RAVEL_S3_AUTH=instance-role \
range_get_probe --store s3 --prefix 't/<hash>/l/l0/' \
    --sizes 16384,65536,524288,3400000,whole \
    --requests 2000 --permits 32 --rounds 3 --out range_get_probe.json
range_get_probe --fixture --requests 40    # six objects in a memory store
```

The options shown on the first command are the defaults, apart from `--prefix`.
Up to `--permits` bodies are in memory at once, so `whole` over a prefix of
large objects needs `--permits` times their size, and more for an object above
the whole-read cap, whose pieces are held beside the assembled body.

Exit codes: 0 when every cell of every round completed exactly `--requests`
GETs, each with exactly the bytes asked for, and each figure is reported once;
1 otherwise or on any error, a usage error included. The first GET that fails,
or returns another byte count, ends the run with an error naming its cell and
round (`a_short_or_failed_get_ends_the_run_and_names_the_cell`,
`a_failed_s3_get_exits_1_and_names_the_cell`). A run that fails its GETs or its
check prints no figure and writes no report, and leaves an older file at
`--out` as it was.

## store_fault_proxy

Design for issue #5567, task 9a (issue #5694). An HTTP/1.1 reverse proxy that
stands between a ravel-server and its GCS endpoint, holds, fails or drops chosen
object PUTs by rule, and reports what it did. It is a drill tool. Nothing in the
repository runs it but its integration test
(`crates/ravel-bench/tests/store_fault_proxy.rs`, whose tests are named in
brackets below), and it is not built into any server image. Task 9d of the same
design delivers the rest of the drill: the runner, the pod manifest that puts
the proxy in a container beside ravel-server behind the hidden `--gcs-endpoint`
flag, and the checker that reads the report.

Not established: whether real GCS accepts the adapter's requests through a proxy
that rewrites the `Host` header. The tests run against the in-process GCS fake
over plain HTTP. Task 9d checks it on the drill cluster.

### Running it

```sh
store_fault_proxy --listen 127.0.0.1:9000 --admin 127.0.0.1:9001 \
    --upstream https://storage.googleapis.com \
    --rules rules.json --seed 5567 --log faults.jsonl
curl -X POST http://127.0.0.1:9001/arm      # time zero is now
curl http://127.0.0.1:9001/report
```

| Flag | What it is |
|---|---|
| `--listen` | address for store traffic |
| `--admin` | address for `POST /arm` and `GET /report` |
| `--upstream` | base URL every request is forwarded to, `http` or `https` |
| `--rules` | the rule file; a file holding `[]` gives a proxy that only forwards |
| `--seed` | seed of the held positions; required when a rule has a `share` |
| `--log` | a new file for the log; stdout when omitted, which a drill should not do (see "The log") |

It prints the two bound addresses on stderr. On SIGTERM it prints the report as
the last line of stdout and exits 0
(`the_binary_ends_on_sigterm_with_the_report_last`). If a log line could not be
written (`a_log_that_cannot_be_written_is_an_error_at_the_stop`), or the log did
not drain at the stop
(`a_log_that_never_drains_is_an_error_at_the_stop_with_the_report`), it prints
the report and then exits 1. "The log" has the one exception, a stalled stdout.

`POST /arm` sets time zero and answers `{"time_zero_unix_ms": ...}`; a second
one is refused with 409, and any other admin request but `GET /report` is a 404
(`the_admin_address_arms_once_and_knows_two_requests`). Until it is armed no
rule acts and every request is forwarded. The PUTs received before that still
count toward their key's ordinal
(`the_first_rule_met_takes_a_put_in_its_window`).

### What passes through

Method, path, query, headers and body go upstream, and status, headers and body
come back, unchanged but for these
(`an_exchange_is_passed_on_unchanged`):

- `Host` names the upstream, and the hop-by-hop headers of RFC 9110 are left out
  in both directions, with every header that `Connection` names;
- a request that has no `Accept` header gets the HTTP client's `accept: */*`;
- a chunked request body goes up with a `Content-Length`, and trailers are
  dropped.

So the GCS adapter's conditional writes and ranged reads work through the proxy.
`x-goog-if-generation-match` and `Range` reach the upstream with their values, a
second create-if-absent returns `AlreadyExists`, a compare-and-swap with a stale
version returns `PreconditionFailed`, and a ranged get returns its range
(`a_second_create_if_absent_through_the_proxy_already_exists`,
`a_compare_and_swap_through_the_proxy_needs_the_current_version`,
`a_ranged_get_through_the_proxy_returns_its_range`).

A request with no answer from the upstream gets a 502 with an empty body, and a
warning on stderr names its method, its path and the error
(`an_upstream_error_is_a_502_and_is_logged_as_one`). The same holds for a
request whose target the URL client would rewrite, such as one with a `..`
segment; it is not sent
(`a_target_the_url_client_would_rewrite_is_refused_and_not_sent`). Both are
counted in `upstream_errors` of the report. The proxy sets no time limit of its
own on a request and does not send one again.

A request body is read whole into memory before it is forwarded; a response body
is streamed. So each open request holds at most its own request body. The
largest body tested is 64 MiB, in both directions
(`a_64_mib_body_passes_both_ways_and_is_failed_cleanly`).

No header and no body is logged or reported
(`no_header_and_no_body_is_logged_or_reported`).

### The rule file

A JSON array of rules. This one has an example of each action:

```json
[
  {"key_prefix": "t/", "window": {"start_ms": 0, "end_ms": 60000},
   "ordinal": "first", "share": {"held": 3, "block": 13},
   "action": {"hold": {"hold_ms": 5000}, "then": "forward"}},
  {"key_prefix": "t/", "window": {"start_ms": 60000, "end_ms": 120000},
   "ordinal": "any",
   "action": {"hold": {"hold_ms": 20}, "then": {"status": 503}}},
  {"key_prefix": "t/", "window": {"start_ms": 120000, "end_ms": 180000},
   "ordinal": "retry",
   "action": {"hold": {"hold_ms": 5000}, "then": "close"}},
  {"key_prefix": "", "window": {"start_ms": 180000, "end_ms": 190000},
   "ordinal": "any",
   "action": {"hold": "to_window_end", "then": "forward"}}
]
```

| Field | What it is |
|---|---|
| `key_prefix` | matched against the object key: the path after the bucket, percent-decoded; `""` matches every key |
| `window` | `start_ms` inclusive to `end_ms` exclusive, from time zero, judged on arrival; without one the rule is in force from time zero on, with no end |
| `ordinal` | `first`: the first PUT the proxy received for its key since it started; `retry`: any later one; `any` |
| `share` | optional: act on `held` of every `block` requests of the class, not on all |
| `action.hold` | `{"hold_ms": N}`, N ms from arrival (0 is allowed), or `"to_window_end"`, until `end_ms` |
| `action.then` | `"forward"`: send it upstream and return the answer; `{"status": S}`: answer S (200 to 599) with an empty body; `"close"`: close the connection without a response |

A request that is answered with a status or closed never reaches the upstream.
The body is read during the hold, and a hold does not end before the whole body
has arrived, so a body that takes longer than the hold to arrive makes the hold
longer.

Rules act on the one request that writes a whole object: a PUT on
`/{bucket}/{key}` with no `uploadId` in its query
(`a_whole_object_put_is_told_by_method_path_and_query`). Every other request is
forwarded, counted in `other_requests`, and does not move a key's ordinal. Of
the GCS adapter's requests
(`of_the_adapters_requests_only_an_object_put_can_be_held`):

| Request | Can a rule act on it |
|---|---|
| `PUT /{bucket}/{key}` | yes |
| `GET`, `HEAD`, `DELETE /{bucket}/{key}` | no |
| `POST ?uploads`, `PUT ?partNumber=N&uploadId=X`, `POST ?uploadId=X`, `DELETE ?uploadId=X` (multipart upload) | no |
| `GET /storage/v1/b/{bucket}/o` (list), `GET /storage/v1/b/{bucket}/o/{key}` (the second half of a `head`) | no |

The proxy cannot tell who sent a request again. A resend by the store client
inside one store call and a new store call by ingest for the same key both
arrive as a later request for the key, and both are `retry`.

### Classes and shares

A PUT belongs to the class of the first rule, in file order, whose `key_prefix`,
`window` and `ordinal` it meets, and is counted there whether or not the rule
then acts on it. A PUT that meets no rule is in no class
(`the_first_rule_met_takes_a_put_in_its_window`).

The requests of a class are numbered from 0 in arrival order. With a share of
`h` in `b`, request `n` is at position `n mod b` of block `n div b`, and exactly
`h` positions of every block are held. The positions are drawn from the seed,
the rule's index and the block's index alone, so the same seed gives the same
positions in every run (`the_schedule_holds_h_of_every_b`,
`the_schedule_and_its_bounds_are_pinned`). A request at another position is
forwarded at once. The decision is taken on arrival and stands when the client
leaves.

So the held count of a class of N requests is known up to its last block. With
`k = N div b` and `r = N mod b`:

- lowest: `k*h + max(0, h - (b - r))`
- highest: `k*h + min(h, r)`

For 93 requests with 3 held in every 13, `k` is 7 and `r` is 2, which gives 21
to 23.

### The log

One JSON line per request a rule acted on. The line is queued when the request's
outcome is known, before the client gets the answer, and written shortly after,
so a reader can see the answer before the line:

| Field | What it is |
|---|---|
| `arrival_ms` | arrival, from time zero |
| `rule` | the rule's index in the file, from 0 |
| `key` | the object key, percent-decoded |
| `ordinal` | the request's number among the PUTs of its key, from 1 |
| `n` | the request's number in its class, from 0 |
| `action` | the rule's `action` |
| `held_ms` | arrival to the end of the hold, or to the client's leaving |
| `outcome` | see below |

| How the request left | Client gets | Upstream gets | `outcome` |
|---|---|---|---|
| held, then forwarded | the upstream's answer | the request | the upstream's status |
| held, then answered | the rule's status, empty body | nothing | that status |
| held, then closed | a closed connection, no byte | nothing | `"closed"` |
| client left before the hold ended | | nothing | `"client_gone"` |
| held, then forwarded, no upstream answer | 502, empty body | whatever arrived | `"upstream_error"` |

A client that leaves after the hold does not stop the forward: the request goes
upstream to its end and the line has the upstream's status
(`a_client_that_leaves_after_the_hold_does_not_stop_the_forward`). A request
that no rule acted on has no line, also when the upstream gave no answer; the
report counts it in `upstream_errors`
(`every_502_the_proxy_made_is_counted_and_none_of_the_upstreams`).

One thread, which does nothing else, writes the log. It writes and flushes one
line at a time, in the order the requests ended, and no request waits for it: a
log that stalls delays no answer
(`a_stalled_log_stalls_no_request_and_loses_no_line`). The queue in front of the
thread has no cap. What bounds it is that it gets one line for each request a
rule acted on, and none for any other.

At the stop the proxy waits up to 5 s for the queued lines to be written. When
that is not enough the report is still made, with an error that says the log did
not drain, and lines not written by then can be lost when the process exits
(`a_log_that_never_drains_is_an_error_at_the_stop_with_the_report`).

A drill should pass `--log`. Without it the log and the report share stdout, and
when stdout is stalled the report at the end cannot be printed either: the
process blocks on it and does not exit while the stall lasts.

The warnings on stderr do not go through that thread. A stalled stderr can still
delay requests, once an upstream failure has a warning to write.

### The report

One JSON object, the same from `GET /report` and at the end:

| Field | What it is |
|---|---|
| `seed` | `--seed`, or null |
| `time_zero_unix_ms` | wall-clock time of the arming, null before it |
| `rules` | the rules as loaded |
| `classes` | one entry per rule, below |
| `puts_in_no_class` | whole-object PUTs that met no rule, those before the arming included |
| `other_requests` | every other request passed through |
| `upstream_errors` | requests the upstream gave no answer to, so that the proxy made the 502 itself |
| `upstream_bodies_cut` | answers whose head came from the upstream and whose body failed before its end while the proxy passed it on |

| Field of a class | What it is |
|---|---|
| `rule` | the rule's index |
| `class_size` | N, the requests in the class |
| `held_count` | the requests the rule acted on |
| `held_lowest`, `held_highest` | the two bounds above for this N; both are N for a rule with no share |
| `first_arrival_ms`, `last_arrival_ms` | arrival of the first and the last request of the class, null for an empty class |
| `answered_2xx_before_end` | requests of the class, held or not, that got a 2xx before `end_ms`; every 2xx counts for a rule with no window |

`held_count` is counted on arrival, so a request still being held is in it and
has no log line yet
(`a_held_request_is_counted_at_once_and_logged_when_its_client_leaves`). A
request held at SIGTERM is in the last report and gets no line, so the lines can
be fewer than the sum of the held counts by the requests open at the end.

`upstream_errors` and `upstream_bodies_cut` are faults that no rule asked for. A
drill's checker must treat a run where either is not 0 as void. Both are always
in the report, 0 included.

- `upstream_errors` covers every request, those a rule held or did not hold,
  those in no class and those before the arming. A 502 that the upstream itself
  sent is not in it
  (`every_502_the_proxy_made_is_counted_and_none_of_the_upstreams`). A request
  whose client has left is counted too
  (`an_upstream_that_fails_after_the_client_left_is_counted`), and so is one
  whose target the URL client would rewrite.
- `upstream_bodies_cut` is apart from it: such a request got the upstream's
  status, and is not in `upstream_errors`
  (`an_answer_whose_body_is_cut_is_counted_apart_from_a_missing_answer`). A body
  that nobody reads to its failure, because the client left first, is not
  counted.

A request whose forward is still open when the report is made is in neither.

### Refusals

The binary exits 1 and names the field when a rule has an unknown field,
`share.held` is 0 or above `share.block`, `window.end_ms` is not above
`window.start_ms`, `to_window_end` is used with no window, `action.then.status`
is outside 200 to 599, `--seed` is missing while a rule has a share, `--upstream`
is not an HTTP base URL, or the `--log` file exists. A missing flag, `--rules`
included, is a usage error with exit code 2
(`the_binary_refuses_a_bad_rule_file_and_names_the_field`).

## Selective investigations (benchmarks/investigations)

Issue #3699 (ADR-3692 decision 8, T1). Not a `ravel-bench` report: a box
flow that generates a seeded spans and logs corpus, loads it with `ravel-cli
load`, folds it through the key-index state matrix (unfolded, folded
without leaves, folded with leaves, mixed, compaction in flight, erasure in
flight, and many parts over N ingest hours), and runs the statements of
`statements.toml` cold, each cold call after a `ravel-server` restart and
a page-cache drop (required on the S3 lane). Of the 50 statements, 47 are
`cold_only`; the other three (`spans_lookup_norange`, `spans_lookup_1h`,
`logs_trace_1h`) also run warm, repeated against the running server with no
restart.
`evaluate.py` judges every answer against the generator's oracle and every
figure against `benchmarks/investigations/bands.toml` (ADR-3692 Acceptance
rows 1 to 17), and prints pass, fail or incomplete; timing is judged on the
real-S3 lane only. `benchmarks/investigations/README.md`
covers both lanes, and `benchmarks/investigations/investigations.test.sh`,
run by CI's `doc-scripts` job, holds the harness's cases, including a
committed local-lane run under `fixtures/local-smoke/` that it re-evaluates
byte for byte.
