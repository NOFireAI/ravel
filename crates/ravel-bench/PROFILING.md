# Profiling ravel-bench with frame pointers

A release build omits frame pointers. Without them `perf --call-graph dwarf`
and pprof's unwinder cannot unwind inlined generic code, and Ravel's own hot
path lands in `[unknown]`, where it reads as cheap. One profile put 33.95% of
its samples there; the same workload rebuilt with
`-C force-frame-pointers=yes` put 0.00% there, under the attribution rule of
the time (see the unattributed-share check below).

## Build a profiling binary

From `crates/ravel-bench/` (config discovery is by current directory), with
`RUSTFLAGS` unset:

```sh
cd crates/ravel-bench
cargo profile-build            # cargo alias, see .cargo/config.toml
```

The `profile-build` alias is `cargo build --release --features profiling`
with `-C force-frame-pointers=yes` injected via `--config build.rustflags`.
`build.rustflags` propagates the flag to every crate in the build, dependency
crates included; a `build.rs` emitting `cargo:rustc-flags` would reach only
ravel-bench itself and leave the dependency frames (ravel-ingest, ravel-query,
...) as `[unknown]`, which is the exact failure this guards against. Because the
flag is scoped to the alias rather than a `[build]` table, ordinary
`cargo test` and gate runs keep their normal fingerprint.

Cargo discovers `.cargo/config.toml` from the current directory, so the alias
does not exist for a build invoked from the workspace root. There, and for
`cargo run`, pass the flag yourself:

```sh
RUSTFLAGS="-C force-frame-pointers=yes" \
  cargo run --release -p ravel-bench --features profiling --bin ingest_bench -- ...
```

No mechanism inside this crate can force the flag onto that invocation: a
crate-local `.cargo/config.toml` is not read from the workspace root, and a
`build.rs` cannot set codegen flags for its own crate. That is why the guards
below exist and are the actual enforcement, and why they check the produced
binary and the produced profile rather than the build configuration.

Then run a bench bin with the flamegraph output path set:

```sh
RAVEL_BENCH_PROFILE_SVG=/tmp/ingest.svg \
  ../../target/release/ingest_bench --store memory ...
```

## Two guards that fail closed

A build can carry the flag and still emit no prologues if something overrode
it, and a profile can come back unattributable for reasons other than the
build. Both are refused rather than silently produced:

1. **Frame-pointer build check.** Before arming the sampler, a real profiled
   run (`RAVEL_BENCH_PROFILE_SVG` set, `profiling` feature compiled in) scans
   the executable (`PT_LOAD` + `PF_X`) segments of its own binary for x86-64
   frame-pointer prologues (`push %rbp; mov %rsp, %rbp`, the bytes `55 48 89
   e5`), streaming them in 64 KiB chunks. Fewer than `MIN_FP_PROLOGUES` (4,800)
   means the flag did not take effect and the run exits non-zero with a message
   naming the fix. This checks the produced binary, not the build
   configuration: a flag that silently did nothing looks identical to one that
   worked.

   The floor is measured, not guessed. On an x86-64 Linux box, `ingest_bench`
   (the smallest profiling bin) carried 9,739 prologues built with the flag and
   1,519 without it; `query_latency_bench` carried 12,712 with it. 4,800 is
   about half the smallest passing figure and more than three times the failing
   one. A `> 0` check would have passed that 1,519 build.

   Where the check cannot run it says so and continues, rather than skipping
   silently: on a non-x86-64 architecture (the prologue bytes are
   architecture-specific) or a non-ELF64 executable (a macOS host). A failure
   to read the executable at all, on a platform where the check does apply, is
   a refusal.

2. **Unattributed-share check.** When the profile is finished, the share of
   samples that resolved to no application frame (`[unknown]`, `Unknown`, `??`,
   or no symbol) is computed and printed once. If it exceeds
   `MAX_UNATTRIBUTED_SHARE` (2%) the run refuses the profile -- exits non-zero
   without writing the SVG -- with a message naming the measured share, the
   threshold, and the likely cause. The 33.95% profile above fails it by a
   wide margin.

   The 0.00% above was measured under the earlier rule, which counted
   pprof's own unwind frames as attributing a sample. The check now removes
   the leading run of those frames from each stack first
   (`without_sampler_frames`), so a stack whose only resolved frames are that
   leading run counts as unattributed. Removal can only move a sample to
   unattributed, and only in a build where pprof's own frames are not inlined
   into its signal handler: issue #5195 saw such frames at the head of stacks
   in unoptimised builds and in no stack of a release build.

   Separately, and not explained by that removal: the four 2,000,000-line
   reruns of `logs_ingest_alloc` on a release frame-pointer build (issue
   #5195) measured 2.52% to 3.83% unattributed, under either rule. Issue
   #5337 inspected two later runs at 997 Hz, which left 2.5% to 3.8%
   unattributed: 777 of their 778 unattributed samples, over both runs and
   both arms, were in stored stacks whose one recorded leaf was in
   `blake3_compress_in_place_avx512`, hand-written assembly from the `blake3`
   crate with no `.cfi` directives, so no unwind entry covers it. The other
   samples merged into those stacks also had their leaf in code with no
   unwind entry, but not necessarily in that function (see "One leaf per
   stored stack" below). pprof unwinds from `.eh_frame`, stops at
   that leaf, and names the stack's one frame `Unknown`. Such a stored stack
   is now named from its one recorded leaf before the share is computed, and
   its whole count is then attributed, including any merged samples whose
   leaves were elsewhere (see "Leaves named from the symbol table" below). `logs_ingest_alloc` has not been re-measured with that
   rule.

Neither threshold is a bare number: each is a documented constant in
`src/profiling.rs`, pinned by a test so a change is deliberate.

## Reading the stats line and the unattributed table

A session prints one line on stderr when it finishes, if it was active (a
sampler started) and its report could be built: before the table, before the
unattributed-share refusal and before the SVG is written. An inactive session
prints nothing, and a session whose report build fails prints the build error
instead.

```
profiling-stats: {"enforced":false,"expected_samples":768.88,"hz":997,...}
```

The text after the prefix and one space is a JSON object with these keys:

- `label`: the session label.
- `hz`: the sampling rate the session asked for.
- `samples`: samples in the report with sampler frames removed, each weighted
  by its count.
- `process_cpu_s`: process CPU (user plus system, all threads) between the
  sampler start and the report build, in seconds.
- `expected_samples`: `hz` times `process_cpu_s`. It uses process CPU, not
  wall time, because `ITIMER_PROF` ticks on CPU time.
- `samples_ratio`: `samples` over `expected_samples`, or 0.0 when nothing was
  expected. A real-sampler unit test asserts a band of 0.5 to 1.2 for one busy
  thread at 97 Hz.
- `wall_s`: wall time over the same interval.
- `unattributed`, `unattributed_share`: samples no application frame explains,
  and that count over `samples`, both after leaf naming.
- `leaf_named`: the counts of the stored stacks whose interrupted frame was
  named from the executable's symbol table (next section). They count as
  attributed, so they are not in `unattributed`. The name comes from one
  sample's leaf per stored stack, so this count can include samples whose
  leaves were elsewhere (next section, "One leaf per stored stack").
- `enforced`: whether the session exits on an over-threshold profile
  (`from_env` sessions).
- `refused`: `enforced` and `unattributed_share` above 0.02.

`samples_ratio` counts the samples the report kept, so it falls below 1 for
more than one reason and the line does not say which. Three limits are known;
they are not a complete account. In measured `logs_ingest_alloc` runs at
199 Hz (issue #5337) about 530 samples per wall second were delivered, below
any 1000 Hz tick cap, and 29 to 36 percent of the expected samples were still
missing. At 49 Hz the same bench kept 0.88 to 0.92 of the expected samples
(issue #5337, T2 and T9), so `logs_ingest_alloc` defaults to 49 Hz while the
`from_env` lanes keep their own constants (`SAMPLE_HZ` 997, `QUERY_SAMPLE_HZ`
199).

1. The sampler discards a signal on purpose when the interrupted address lies
   in a blocklisted library. The blocklist is `libc`, `libgcc`, `pthread` and
   `vdso`, matched by substring on each loaded object's name, so `libcrypto`
   and `libc++` are dropped too.
2. The signal handler drops a tick when it finds the sampler's lock busy.
3. The kernel checks a process-wide `ITIMER_PROF` on its scheduler tick, so,
   derived from that check rather than measured, it delivers at most about
   one signal per tick, `CONFIG_HZ` per second, whatever `hz` is and however
   many cores are busy. At 997 Hz on a `CONFIG_HZ=250` kernel that caps the
   ratio of one busy thread near 0.25 (250 over 997), and several busy
   threads lower the cap further. This is why the unit test samples at 97 Hz,
   below the tick rate of a 100, 250 or 1000 Hz kernel.

`finish_with_stats` returns the same figures as a `SessionStats`.

## Leaves named from the symbol table

pprof unwinds from `.eh_frame` (ravel-bench builds pprof without its
frame-pointer unwinder). Code that no unwind entry covers, such as
hand-written assembly without `.cfi` directives, stops the unwinder at the
interrupted frame, and pprof's resolution can leave that frame named
`Unknown`. Before anything is counted, a finished session takes each stack
that is unattributed by the rule above, finds its interrupted frame (the
leaf address, described with the table below) and looks that address up in
the running executable's own symbol table. When a symbol holds it, the
interrupted frame is renamed to that symbol, in the stacks the session counts
and in the report the SVG and `LeafShare` are built from, and the stack's
whole count counts as attributed and in `leaf_named`. A stored stack is not
one sample; see "One leaf per stored stack" below for what that means for
every claim in this section.

The lookup reads only the executable (`std::env::current_exe`), never a
shared library. The leaf's runtime address must lie in a mapping of the
executable in `/proc/self/maps`; its file offset is converted to a virtual
address through the `PT_LOAD` header that holds it (offset minus `p_offset`
plus `p_vaddr`). The table is `.symtab`, or `.dynsym` when there is no
`.symtab`; only ELF64 little-endian files are read. A symbol holds the
address by the first rule that applies:

1. a `FUNC` symbol whose `[st_value, st_value + st_size)` holds it, the one
   starting last when several do;
2. a `FUNC` symbol of size 0 at exactly that address;
3. a `NOTYPE` symbol of size 0 in an executable section, from its address up
   to the start of the next indexed symbol (a `FUNC` symbol or another such
   label), or to its section's end when no indexed symbol follows it there.
   A symbol that is not indexed, such as an `OBJECT` or a sized `NOTYPE`,
   does not end the label. This is the label hand-written assembly leaves
   when it declares neither type nor size, and it is the form
   `blake3_compress_in_place_avx512` has in the `blake3` crate's `.S` files,
   so without it the case above stays unnamed.

No symbol whose name starts with `$` is indexed, so none can name a leaf or
end a label: on aarch64 those are the mapping symbols `$x` and `$d`, local
size-0 `NOTYPE` symbols that rule 3 would otherwise match.

A stored stack whose recorded leaf address is missing, outside the
executable, or held by no symbol stays unattributed. The table is read once
per session, only when a stack needs a name, after the sampler has stopped;
a session that cannot read it says so on stderr and names nothing.

A named leaf says which function the one recorded sample of its stored stack
was running. Its callers stay unknown: naming does not unwind any further.
Where the unwinder stopped at that frame, as it does in code without unwind
entries, the SVG shows the name directly under its thread, not under the
code that called it.

One leaf per stored stack. pprof stores a sample on an existing stack when
the thread, the number of captured frames and each frame's enclosing
function address are equal, and a frame with no unwind entry has a NULL
enclosing function address. It keeps the instruction pointers of one of
those samples. So every sample on one thread whose leaf has no unwind entry,
at the same depth, lands in one stored stack, and naming looks up only the
leaf of the sample pprof kept. The name and `leaf_named` describe that one
sample's leaf, but cover the stack's whole count, which can include
unwind-less samples whose leaves were in another unwind-less function, in a
gap between symbols, or in another module. Those samples carry the kept
sample's name and leave the `unattributed` count with it, and the 2% refusal
counts them as attributed. A leaf outside the executable or held by no
symbol keeps its stack unattributed only when it is the kept sample's leaf.
This cannot be undone from pprof's stored stacks. The table's `leaf_addr`
has the same limit (see "What one row is" below).

When `RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV` names a path (profiling feature
only), each session also writes a tab-separated table of its unattributed
samples, to that path with the session label inserted before the extension
(`t.tsv` becomes `t.<label>.tsv`). The columns are:

- `count`: samples the row covers.
- `thread`: thread name, or id when it has no name.
- `frames_unwound`: frames the unwinder captured for the stack, resolved or
  not, including pprof's signal handler and the signal trampoline.
- `frames_kept`: resolved frames left after pprof drops unresolved frames and
  the handler, and after sampler-frame removal.
- `leaf_addr`: the leaf address in hex, or `none`.
- `class`, `module`, `offset`: the mapping that holds the leaf address, from
  `/proc/self/maps`, and the address's offset in the mapped file (hex, or
  `none`).

The leaf address is the instruction pointer of the frame the profiling
signal interrupted, as a runtime address: the unwinder's raw instruction
pointer from pprof's unresolved report, not the address of a resolved symbol.
pprof's resolution drops its handler frame and the frame after it, the signal
trampoline; the leaf is the captured frame after those two. For that frame
the pointer is the interrupted instruction itself, not a return address (the
callers further out carry return addresses), so nothing is subtracted before
the lookup. The handler frame is found by resolving the captured frames
again: a frame that resolves to nothing on its own, and that hides a frame
which does resolve when the two are resolved together, is the handler. The
leaf is `none` when the handler frame cannot be identified this way, even if
it is present (no captured frame resolves on its own to pair it with, or no
frame passes the test), or when the stack ends at the trampoline. A
real-sampler unit test checks that the leaves of at least 90% of the samples
of a busy loop in the test executable land in the executable's mappings and,
resolved alone, name the busy-loop function, so a leaf taken from the handler
frame or from the loop's caller fails it.

The sampler is stopped right after the one snapshot of its stored stacks is
taken, before any of them is resolved, so the resolution, the table and the
SVG are not sampled.

What one row is: pprof stores a sample on an existing stack when the thread,
the number of captured frames and each frame's enclosing function address are
equal (that address is NULL for a frame with no unwind entry), and it keeps
the instruction pointers of one of those samples for the stack. A row joins the stored
stacks with equal `thread`, `frames_unwound`, `frames_kept` and `leaf_addr`,
and its count is the sum of their counts. So `leaf_addr` is the leaf of one
sample of each stack, not of every sample in `count`: the others can
have their leaves elsewhere in the same function, and where a frame's
enclosing function is unknown, in another module. Leaf naming has the same
limit, since it names a stack from this one leaf (see "One leaf per stored
stack" above). Rows come largest count
first. The last line is `total<TAB><sum of counts>`; the stacks and the
stats line come from one snapshot of the sampler, after leaf naming, so it
equals `unattributed` in the stats line, and a stack whose leaf was named has
no row.

The class is `exe` when the mapping is the running executable, tested first.
Otherwise it follows the blocklist's matching: `libc`, `libgcc`, `pthread` or
`vdso` when that name is a substring of the mapping path, tested in that
order, so `libcrypto` is class `libc`. The blocklist matches the name the
dynamic loader reports for each object, the class matches the path in
`/proc/self/maps`. The rest are `other_library` for any other file,
`anonymous` for a mapping with no file or another bracketed name (`[stack]`,
`[heap]`), and `unmapped` when no mapping holds the address or
`/proc/self/maps` could not be read, which is reported on stderr. A row with
no leaf address (`leaf_addr` is `none`) is class `no_leaf`, whether or not
the maps were read. Per-class totals, largest first, are printed on stderr,
`no_leaf` and `unmapped` counted apart.
