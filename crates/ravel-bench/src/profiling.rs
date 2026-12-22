//! Optional CPU flamegraph lane for the ingest and query benchmark cores.
//!
//! This is the workspace's first CPU attribution of any kind: before it, every
//! claim about where ingest or query CPU goes was an argument from code shape,
//! not a measurement (issue #365). It is measurement infrastructure with no
//! production caller: the only thing that starts a `ProfileSession` is a human
//! (or CI) running one of the bench binaries with the environment variable set.
//! No production ingest/query path changes.
//!
//! The lane is gated behind the `profiling` cargo feature so a default build
//! never links `pprof`. When the feature is off this module is a set of no-op
//! stubs, so the bench cores can call it unconditionally.
//!
//! # Usage
//!
//! Set [`PROFILE_ENV`] to the SVG path you want written, then run a bench bin
//! built with `--features profiling`. The sampler brackets only the measured
//! region (it is started after fixture generation and stopped before the report
//! is assembled), so the flamegraph reflects the code under test rather than
//! workload construction. For a dense CPU picture, drive the ingest bench with
//! a high `--points-per-sec` (the total point count is `points-per-sec *
//! duration-secs`, so a value of `0` produces an empty workload and an empty
//! profile). CPU sampling only accrues on-CPU time, so the pacing this implies
//! does not dilute the flamegraph.
//!
//! # Frame pointers, and two refusals (issue #884)
//!
//! A release build omits frame pointers, and without them neither pprof's
//! unwinder nor `perf --call-graph dwarf` can walk out of inlined generic code:
//! Ravel's own hot path lands in `[unknown]`. One such profile put 33.95% of
//! samples there and sent a merge after the wrong call site; the same workload
//! rebuilt with `-C force-frame-pointers=yes` measured 0.00% under the
//! attribution rule of the time (see [`MAX_UNATTRIBUTED_SHARE`]) and exposed
//! the real hot frame. Nothing about the two profiles looked different except
//! the flag.
//!
//! Build with `cargo profile-build` from `crates/ravel-bench` (a cargo alias in
//! that directory's `.cargo/config.toml`, which injects the flag through
//! `build.rustflags` so it reaches dependency crates too), or pass
//! `RUSTFLAGS="-C force-frame-pointers=yes"` on a build invoked from the
//! workspace root, where that alias is not discovered. Nothing inside this crate
//! can force the flag onto a `cargo run -p ravel-bench` launched from the
//! workspace root, so the flag is not the enforcement; these two are:
//!
//! - [`check_fp_prologue_count`] over the executable segments of the running
//!   binary, before the sampler is armed. A build that carries the flag in its
//!   configuration but did not apply it looks exactly like one that did, so the
//!   check reads the produced binary. See [`MIN_FP_PROLOGUES`].
//! - [`check_attribution`] over the finished profile. Above
//!   [`MAX_UNATTRIBUTED_SHARE`] the run exits non-zero instead of writing a
//!   flamegraph nobody should read.
//!
//! # The profiler perturbs the run it profiles
//!
//! This is a signal-based sampler: `pprof` arms `ITIMER_PROF`, and each
//! `SIGPROF` delivery unwinds the stack of the running thread. That unwind is
//! not free and it fires on the same threads doing the ingest/query work, so a
//! profiled run is measurably slower than an unprofiled one. The latency
//! figures a bench core reports while a profile is active (for example the ack
//! p50/p95/p99 in `ingest.rs`) are therefore inflated by the sampler and are
//! worse than the real latencies. Read the flamegraph for CPU *attribution*
//! only; quote latency numbers from an unprofiled run, never from a profiled
//! one.
//!
//! # Known instability under repeated execution
//!
//! A single [`ProfileSession`] holds one `pprof::ProfilerGuard` live across the
//! whole measured region. When that region runs each statement more than once
//! (`sql_latency_bench --runs N` with `N > 1`, where the guard brackets every
//! run of every corpus entry), the profiled process has been observed to
//! segfault; `--runs 1`, and any run with profiling off, is stable (issue
//! #616).
//!
//! The cause is upstream in the sampler, not in this crate's measurement loop
//! or in the SQL engine under test. `pprof` is a signal sampler: each `SIGPROF`
//! delivery unwinds the interrupted thread's stack from inside the signal
//! handler, and that unwind goes through the platform unwinder
//! (`backtrace::trace_unsynchronized`, i.e. libgcc's `_Unwind_Backtrace`),
//! which is not async-signal-safe. `pprof`'s own documentation carries the
//! gperftools warning verbatim: libgcc's unwind "is not safe to use from signal
//! handlers", and a tick that lands while a thread is mid-unwind or holds the
//! loader lock can deadlock or fault. The blocklist passed to the guard
//! mitigates but cannot close this: it only suppresses samples whose
//! interrupted instruction pointer is already inside a blocklisted segment, not
//! one that faults while unwinding out of application code.
//!
//! Why `--runs 3` crosses a line `--runs 1` does not: the plan, the data, and
//! the per-statement work are identical between the two. The only thing more
//! runs change is how long the guard stays armed, and therefore how many
//! async-signal-unsafe unwinds occur. The crash is probabilistic in that count,
//! so more executions raise the odds of one tick landing in the unsafe window.
//! That also means it is not deterministic on every host: it did not reproduce
//! under this crate's own repeated attempts on an aarch64 Linux box (default
//! and widened corpora, `--runs` up to 10, sampling frequency raised well past
//! the default), which is consistent with a probability that varies with
//! architecture, core count, and glibc rather than a fixed trigger. Do not read
//! a clean profiled `--runs 3` on one host as evidence the hazard is absent.
//!
//! Operational guidance: for a profiled pass, use `--runs 1`. One execution per
//! statement already produces a dense CPU flamegraph (the sampler accrues a
//! stack every ~1 ms of on-CPU time), and the latency numbers from a profiled
//! run are unusable anyway (see the section above), so the extra runs buy the
//! profile nothing while adding the exposure that risks the crash. Take latency
//! from a separate unprofiled multi-run pass.
//!
//! `sql_latency_bench` enforces this rather than trusting the operator to
//! remember it: a run with the profiler armed (`PROFILE_ENV` set and the
//! `profiling` feature compiled in) and `--runs > 1` is refused up front by
//! [`runs_supported_with_profiling`] before the guard is built, so the failure
//! is a clear error instead of a segfault partway through the first statement.
//! The profiler alone (`--runs 1`) and repeated runs alone (profiler off) are
//! both unaffected.
//!
//! # Concurrent-query segfault and the query-lane sampling rate (issue #680)
//!
//! The same hazard fires without repeated runs once the measured region goes
//! concurrent. On 2026-08-25 `sql_latency_bench` with `RAVEL_BENCH_PROFILE_SVG`
//! set died with exit 139 (SIGSEGV, no Rust panic) after 42 s, the first time
//! the logs scan lane ran eight segment prunes and eight scan partitions at
//! once; the same sampler had survived a 600 s run while the plan phase was
//! sequential, and the unprofiled run is fine. The mechanism is unchanged: each
//! `SIGPROF` unwind goes through libgcc's async-signal-unsafe path, and the
//! crash probability scales with the number of unwinds landing in the unsafe
//! window per unit of wall-clock. Concurrency multiplies that count without
//! multiplying the guard's lifetime, which is why sequential runs at the same
//! sampling rate survived.
//!
//! The fix lowers the sampling frequency for the query lanes only, from 997 Hz
//! to 199 Hz (`QUERY_SAMPLE_HZ`). This is the lever pprof's own documentation
//! makes available: the signal frequency directly sets how many unsafe unwinds
//! occur per second of on-CPU time, so cutting it about fivefold cuts the
//! exposure by the same factor, while 199 Hz (still twice pprof's default of
//! 99 Hz) keeps the flamegraph dense. The ingest lane keeps 997 Hz because its
//! measured region was sequential when the crash was observed.
//!
//! Two heavier options were considered and rejected for this task. Switching
//! pprof to its `frame-pointer` unwinder would sidestep libgcc entirely, but
//! pprof's README documents that unwinder as nightly-only, requiring
//! `cargo +nightly -Z build-std` to rebuild the standard library with correct
//! frame pointers, and even then "it's also not possible to ensure the safety
//! [...] the program will panic" on a bad frame pointer. That needs a
//! `.cargo/config` and toolchain change outside this crate, and pprof does not
//! document it as signal-safe, so it is not adopted here. Widening the blocklist
//! only suppresses samples whose interrupted instruction pointer already sits in
//! a blocklisted segment; it cannot suppress a fault while unwinding out of
//! application code, and the crash produced no Rust stack to point at new
//! libraries to add.
//!
//! When a flamegraph is needed for a workload that still faults under sampling,
//! `perf record --call-graph dwarf` on the host is the fallback: it unwinds out
//! of process and does not run inside the target's signal handler.

/// Environment variable naming the flamegraph SVG output path. When it is set
/// and the crate was built with the `profiling` feature, a bench core wraps its
/// measured region in a `pprof` CPU sampler and writes the flamegraph there. If
/// it is unset, no profiler is started even when the feature is compiled in.
pub const PROFILE_ENV: &str = "RAVEL_BENCH_PROFILE_SVG";

/// Refuse a profiled run that would execute each statement more than once
/// (issue #616). `pprof`'s signal sampler unwinds through libgcc's
/// async-signal-unsafe path on every `SIGPROF` tick, and the crash is
/// probabilistic in the number of unwinds; more runs of every statement raise
/// that count and the profiled process has been observed to segfault (see the
/// "Known instability under repeated execution" section of this module). One
/// guard around the whole measured region does not close the hazard, so rather
/// than segfault partway through a run this refuses the combination up front:
/// take the flamegraph from `--runs 1` (one execution already fills it) and the
/// latencies from a separate unprofiled multi-run pass.
///
/// Pure so the decision is testable without touching the process environment or
/// arming a real sampler: `profile_requested` is whether a sampler would run
/// (the `profiling` feature is on and [`PROFILE_ENV`] names a path), which
/// [`profile_requested`] resolves for the live path.
pub fn runs_supported_with_profiling(profile_requested: bool, runs: usize) -> Result<(), String> {
    if profile_requested && runs > 1 {
        return Err(format!(
            "--runs > 1 is not supported with {PROFILE_ENV}; the profiler and repeated execution \
             crash together, issue #616"
        ));
    }
    Ok(())
}

/// Whether a CPU sampler would actually run for this process: the `profiling`
/// feature is compiled in and [`PROFILE_ENV`] names a non-empty path. This is
/// the condition [`runs_supported_with_profiling`] gates on. With the feature
/// off no `pprof` guard is ever built, so the env var alone cannot crash a run
/// and this is always `false`.
#[cfg(feature = "profiling")]
pub fn profile_requested() -> bool {
    std::env::var_os(PROFILE_ENV).is_some_and(|v| !v.is_empty())
}

/// See the `profiling`-on variant. No sampler is linked in a default build, so
/// a set [`PROFILE_ENV`] cannot crash a repeated run and nothing is refused.
#[cfg(not(feature = "profiling"))]
pub fn profile_requested() -> bool {
    false
}

/// Maximum share of profile samples that may be unattributed (`[unknown]`)
/// before [`check_attribution`] refuses the profile.
///
/// What was measured, and under which rule. Issue #884: rebuilding one
/// profile with `-C force-frame-pointers=yes` took `[unknown]` from 33.95% to
/// 0.00%. Both figures were taken under the earlier attribution rule, which
/// counted pprof's own unwind frames as attributing a sample. The rule now
/// removes the leading run of those frames first ([`without_sampler_frames`]).
/// That can only move a sample to unattributed, and only in a build where
/// pprof's own frames are not inlined into its signal handler: issue #5195 saw
/// such frames in unoptimised builds and in no stack of a release build.
///
/// Separately, the four 2,000,000-line reruns of `logs_ingest_alloc` on a
/// release frame-pointer build (issue #5195) measured 2.52% to 3.83%
/// unattributed under either rule, above this threshold. Issue #5337
/// inspected two later runs at 997 Hz, which left 2.5% to 3.8% unattributed:
/// 777 of their 778 unattributed samples, over both runs and both arms, were
/// in stored stacks whose one recorded leaf was in
/// `blake3_compress_in_place_avx512` (the other samples merged into those
/// stacks also had a leaf with no unwind entry, not necessarily that one),
/// hand-written assembly with no unwind entry, where pprof's unwinder stops
/// and its resolution
/// names the one frame `Unknown`. Such a stored stack is now named from the
/// executable's symbol table before counting, when the table holds a symbol
/// for its leaf, and its whole count counts as attributed. pprof keeps one
/// sample's leaf per stored stack, and merges unwind-less samples whose real
/// leaves were elsewhere, including other modules, into that stack, so this
/// threshold can count such samples as attributed (see
/// `crates/ravel-bench/PROFILING.md`, "Leaves named from the symbol table").
/// `logs_ingest_alloc` has not been re-measured with that rule.
/// 2% sits an order of magnitude below the 33.95% a build without frame
/// pointers produced. The constant is pinned by a test so loosening it is a
/// deliberate edit, not a silent drift.
pub const MAX_UNATTRIBUTED_SHARE: f64 = 0.02;

/// Whether a resolved frame name attributes a sample to real code.
///
/// A frame the unwinder failed on surfaces under several names depending on the
/// tool that rendered it: `pprof` gives an unresolved frame the placeholder
/// `Unknown` (and drops a frame that yields no symbol at all, leaving an empty
/// name), `perf script` and the folded stacks inferno consumes write
/// `[unknown]`, and an unresolved address can come through as `??`. All of them
/// mean the same thing, so all of them count against the unattributed share.
pub fn frame_is_attributed(name: &str) -> bool {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return false;
    }
    !matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "unknown" | "[unknown]" | "??" | "[unknown]:0"
    )
}

/// Fraction of `total` samples that were unattributed. Returns `0.0` for an
/// empty profile: no samples means nothing to attribute, which is a different
/// failure (an empty workload) from an unattributable one and not what
/// [`check_attribution`] guards.
pub fn unattributed_share(unattributed: u64, total: u64) -> f64 {
    if total == 0 {
        return 0.0;
    }
    unattributed as f64 / total as f64
}

/// Refuse a profile whose unattributed (`[unknown]`) share exceeds
/// [`MAX_UNATTRIBUTED_SHARE`]. Returns the measured share on success so the
/// caller can report it either way; the error names the likely cause (a build
/// without frame pointers) and its fix rather than the symptom, and says a
/// rebuild does not help a build that already has them. See issue #884: this exact ratio, read as "the hash
/// is cheap", was the unwinder failing, and the false negative shipped as #847.
pub fn check_attribution(unattributed: u64, total: u64) -> Result<f64, String> {
    let share = unattributed_share(unattributed, total);
    if share > MAX_UNATTRIBUTED_SHARE {
        return Err(format!(
            "[unknown] is {:.2}% of samples (threshold {:.2}%): this is usually a build without \
             frame pointers, though a verified frame-pointer build of logs_ingest_alloc \
             measured 2.5% to 3.8% (issue #5195). For a build without frame pointers, rebuild \
             with -C force-frame-pointers=yes (`cargo profile-build` from crates/ravel-bench, \
             or RUSTFLAGS=\"-C force-frame-pointers=yes\" on a build invoked from the \
             workspace root). If the build already has them (for logs_ingest_alloc, its \
             frame_pointers check passed), rebuilding will not help. Do not draw \
             conclusions from this profile.",
            share * 100.0,
            MAX_UNATTRIBUTED_SHARE * 100.0
        ));
    }
    Ok(share)
}

/// Whether a sample's stack resolves to at least one application frame: some
/// frame passes [`frame_is_attributed`]. A stack where none does is one the
/// unwinder failed on, the `[unknown]` share [`check_attribution`] guards.
/// [`ProfileSession::finish`] and [`leaf_share`] both decide a sample's
/// attribution through this one rule, over the stack
/// [`without_sampler_frames`] returns.
pub fn stack_is_attributed<S: AsRef<str>>(frames: impl IntoIterator<Item = S>) -> bool {
    frames
        .into_iter()
        .any(|name| frame_is_attributed(name.as_ref()))
}

/// Whether `name` holds `path` starting at a path boundary: at the start of
/// the name or right after a character that cannot be part of a Rust path
/// segment (`<`, a space, `&`, ...). `xpprof::backtrace::` does not hold
/// `pprof::backtrace::`.
fn holds_path(name: &str, path: &str) -> bool {
    name.match_indices(path).any(|(at, _)| {
        name[..at]
            .chars()
            .next_back()
            .is_none_or(|c| !(c.is_alphanumeric() || c == '_'))
    })
}

/// Whether a resolved symbol belongs to pprof's sampler: a path inside
/// pprof's signal handler or its backtrace wrapper (including a generic
/// instantiated over the handler's closure), or the `backtrace` crate's own
/// unwind functions (`backtrace::backtrace::trace`,
/// `backtrace::backtrace::trace_unsynchronized`,
/// `backtrace::backtrace::libunwind::trace`). Matched by path only: a function
/// named `trace` in any other crate is not a sampler symbol.
fn symbol_is_sampler(name: &str) -> bool {
    let name = name.trim();
    holds_path(name, "pprof::profiler::perf_signal_handler")
        || holds_path(name, "pprof::backtrace::")
        || name
            .trim_start_matches('<')
            .starts_with("backtrace::backtrace::")
}

/// Whether one physical frame is the sampler's: its physical function, the
/// last symbol of its inline chain, is a sampler symbol. Functions inlined
/// into that function run as sampler code whatever their names; an
/// unoptimised build resolves the backtrace crate's unwind function inlined
/// there under the bare name `trace`.
fn frame_is_sampler<S: AsRef<str>>(symbols: &[S]) -> bool {
    symbols
        .last()
        .is_some_and(|outer| symbol_is_sampler(outer.as_ref()))
}

/// A sample's physical frames, innermost first, without the sampler's own.
///
/// `frames` is one sample's stack innermost first, each frame its symbols
/// innermost inlined function first. pprof drops the frame of
/// `perf_signal_handler` and the one after it, but when the unwind call is not
/// inlined into the handler the frames of that call stay at the head of the
/// stack, innermost of all. This removes the leading run of frames that
/// [`frame_is_sampler`] accepts and stops at the first frame it does not; a
/// sampler symbol further out is left in place.
pub fn without_sampler_frames(frames: Vec<Vec<String>>) -> Vec<Vec<String>> {
    let skip = frames
        .iter()
        .take_while(|symbols| frame_is_sampler(symbols))
        .count();
    frames.into_iter().skip(skip).collect()
}

/// C allocation entry points, and the Rust allocator shims under their
/// unqualified symbol names.
const ALLOCATOR_NAMES: [&str; 11] = [
    "malloc",
    "calloc",
    "realloc",
    "free",
    "sdallocx",
    "mallocx",
    "rallocx",
    "__rust_alloc",
    "__rust_dealloc",
    "__rust_realloc",
    "__rust_alloc_zeroed",
];

/// The Rust allocator shims, matched as the last segment of an `alloc::alloc`
/// path.
const RUST_SHIM_NAMES: [&str; 4] = [
    "__rust_alloc",
    "__rust_dealloc",
    "__rust_realloc",
    "__rust_alloc_zeroed",
];

/// Prefixes of jemalloc's internal C functions.
const ALLOCATOR_PREFIXES: [&str; 5] = ["je_", "arena_", "tcache_", "extent_", "large_"];

/// Whether a resolved symbol name is an allocator symbol.
///
/// A name with no `::` is treated as a C symbol. That is not always so: an
/// unoptimised build resolves some inlined Rust functions under bare names
/// (the backtrace crate's `trace`), while the release diagnostic in issue
/// #5195 resolved Rust frames as paths. A bare name matches when it contains
/// `_rjem_` (jemalloc's exports under tikv-jemallocator's prefix), starts
/// with one of [`ALLOCATOR_PREFIXES`], or is one of [`ALLOCATOR_NAMES`] or
/// ends in `_` followed by one. A name with `::` is a Rust path and matches only when it
/// is `alloc::alloc::` followed by one of [`RUST_SHIM_NAMES`], so a Rust
/// function such as `ravel_codec::bloom::arena_entry` or `my_crate::x_malloc`
/// is not an allocator symbol.
pub fn frame_is_allocator(name: &str) -> bool {
    let name = name.trim();
    if name.contains("::") {
        return name
            .strip_prefix("alloc::alloc::")
            .is_some_and(|last| RUST_SHIM_NAMES.contains(&last));
    }
    if name.contains("_rjem_") {
        return true;
    }
    if ALLOCATOR_PREFIXES.iter().any(|p| name.starts_with(p)) {
        return true;
    }
    ALLOCATOR_NAMES
        .iter()
        .any(|n| name == *n || name.strip_suffix(n).is_some_and(|head| head.ends_with('_')))
}

/// Per-sample classification of one profile under two rules, from the same
/// samples. Each figure is a sample count weighted by the sample's own count.
///
/// - `matched` (leaf rule): the sample's innermost attributed symbol matched.
/// - `frame_matched` (inline-chain rule): some attributed symbol of the
///   sample's innermost attributed physical frame matched. pprof lists a
///   physical frame's symbols innermost inlined function first, so this
///   counts a sample whose leaf is a function inlined into a matching one.
///   Every sample the leaf rule counts, this rule counts.
/// - `unattributed`: no attributed symbol at all.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LeafShare {
    pub matched: u64,
    pub frame_matched: u64,
    pub unattributed: u64,
    pub total: u64,
}

impl LeafShare {
    /// `matched / total` (leaf rule); `0.0` for an empty profile.
    /// Unattributed samples stay in the denominator.
    pub fn share(&self) -> f64 {
        ratio(self.matched, self.total)
    }

    /// `frame_matched / total` (inline-chain rule); `0.0` for an empty
    /// profile. Unattributed samples stay in the denominator.
    pub fn frame_share(&self) -> f64 {
        ratio(self.frame_matched, self.total)
    }

    /// `unattributed / total`, as [`unattributed_share`] computes it.
    pub fn unattributed_share(&self) -> f64 {
        unattributed_share(self.unattributed, self.total)
    }
}

fn ratio(part: u64, total: u64) -> f64 {
    if total == 0 {
        return 0.0;
    }
    part as f64 / total as f64
}

/// Classify every sample under the leaf rule and the inline-chain rule.
///
/// `samples` yields `(frames, count)`: each sample's physical frames
/// innermost first, each frame's symbols innermost inlined function first,
/// with the sampler's frames already removed ([`without_sampler_frames`]). A
/// sample is unattributed when [`stack_is_attributed`] rejects all its
/// symbols. Otherwise its innermost attributed physical frame is the first
/// frame holding a symbol that passes [`frame_is_attributed`]; the leaf rule
/// asks `classify` about the first such symbol, and the inline-chain rule
/// about every such symbol of that frame. Every sample adds its count to
/// `total` once, unattributed ones included.
pub fn leaf_share<I, S>(samples: I, mut classify: impl FnMut(&str) -> bool) -> LeafShare
where
    I: IntoIterator<Item = (Vec<Vec<S>>, u64)>,
    S: AsRef<str>,
{
    let mut out = LeafShare::default();
    for (frames, count) in samples {
        out.total += count;
        let innermost = frames.iter().find_map(|symbols| {
            let attributed: Vec<&str> = symbols
                .iter()
                .map(AsRef::as_ref)
                .filter(|name| frame_is_attributed(name))
                .collect();
            (!attributed.is_empty()).then_some(attributed)
        });
        let Some(symbols) = innermost else {
            out.unattributed += count;
            continue;
        };
        let mut any = false;
        for (i, name) in symbols.iter().enumerate() {
            if classify(name) {
                if i == 0 {
                    out.matched += count;
                }
                any = true;
                break;
            }
        }
        if any {
            out.frame_matched += count;
        }
    }
    out
}

/// The outcome of checking the running binary for frame pointers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FramePointerCheck {
    /// The executable carries at least [`MIN_FP_PROLOGUES`] prologues.
    Verified { count: usize, exe: String },
    /// The check cannot run on this architecture or executable format.
    Unverifiable(String),
    /// The executable fails the floor, or could not be read where the check
    /// applies.
    Refused(String),
}

/// Check the running executable for frame pointers, as
/// [`ProfileSession::from_env`] does before it arms the sampler. A bench that
/// starts its sessions with [`ProfileSession::to_path`] calls this itself.
pub fn frame_pointer_build_check() -> FramePointerCheck {
    #[cfg(not(target_arch = "x86_64"))]
    {
        FramePointerCheck::Unverifiable(format!(
            "frame-pointer verification does not run on {}: the prologue byte sequence it \
             counts (push %rbp; mov %rsp, %rbp) is x86-64 specific",
            std::env::consts::ARCH
        ))
    }
    #[cfg(target_arch = "x86_64")]
    {
        let exe = match std::env::current_exe() {
            Ok(p) => p,
            Err(err) => {
                return FramePointerCheck::Refused(format!(
                    "could not locate current executable to verify frame pointers: {err}"
                ));
            }
        };
        let count = match count_exe_fp_prologues(&exe) {
            Ok(count) => count,
            Err(msg) if msg.contains("not ELF") => {
                return FramePointerCheck::Unverifiable(format!(
                    "frame-pointer verification cannot run on this executable: {msg}"
                ));
            }
            Err(msg) => return FramePointerCheck::Refused(msg),
        };
        match check_fp_prologue_count(count) {
            Ok(count) => FramePointerCheck::Verified {
                count,
                exe: exe.display().to_string(),
            },
            Err(msg) => FramePointerCheck::Refused(msg),
        }
    }
}

/// The canonical x86-64 frame-pointer function prologue: `push %rbp` (0x55)
/// followed by `mov %rsp, %rbp` (0x48 0x89 0xe5). A `-C force-frame-pointers=yes`
/// build emits this at the head of essentially every non-leaf function; an
/// omit-frame-pointers build emits it for almost none. Scanning for the 4-byte
/// sequence needs no `objdump` and no debug info.
#[cfg(target_arch = "x86_64")]
const FP_PROLOGUE_X86_64: [u8; 4] = [0x55, 0x48, 0x89, 0xe5];

/// Plausibility floor for [`count_fp_prologues`] over a real bench binary's
/// executable segments.
///
/// Derived from measurement, not from taste. On the executor that implemented
/// issue #884 (x86-64 Linux, rustc from `rust-toolchain.toml`), in the PF_X
/// `PT_LOAD` segment of a release build of `ingest_bench` -- the smallest
/// profiling bin in this crate, so the weakest case for any floor:
///
/// | build | prologues | text bytes |
/// |---|---|---|
/// | `cargo profile-build` (`-C force-frame-pointers=yes`) | 9,739 | 8,662,848 |
/// | `cargo build --release --features profiling` (no flag) | 1,519 | 8,702,080 |
///
/// `query_latency_bench`, the other profiling bin, measured 12,712 with the
/// flag. A release build without the flag still emits the sequence for the
/// functions that genuinely need `%rbp`, which is why the no-flag figure is far
/// from zero and why a bare `> 0` check would pass a build the profile cannot
/// attribute.
///
/// The floor is 4,800: about half the 9,739 the weakest frame-pointer build
/// produced (so a bin with fewer functions, or a compiler that inlines more
/// aggressively, still passes), and 3.2x the 1,519 the same bin produced without
/// the flag (so the failure this exists to catch cannot reach it). Pinned by a
/// test.
pub const MIN_FP_PROLOGUES: usize = 4_800;

/// Byte prefix of the executable read to locate its executable segments. The
/// ELF program header table sits immediately after the 64-byte header in every
/// binary rustc/lld produce, so this is generous; the check reports rather than
/// guesses if the table lies past it.
#[cfg(target_arch = "x86_64")]
pub const ELF_HEADER_PREFIX_BYTES: usize = 64 * 1024;

/// Chunk size for [`count_fp_prologues_streamed`]. The executable segment of a
/// bench bin runs to tens of megabytes, and the profiling host is memory-bound
/// (the profiled run itself wants that memory), so the scan streams instead of
/// reading the image into one buffer.
pub const FP_SCAN_CHUNK_BYTES: usize = 64 * 1024;

/// Count canonical x86-64 frame-pointer prologues in a binary image. Pure over
/// the byte slice so it is testable without a real binary; the live check in
/// [`ProfileSession`] scans the executable segments of `std::env::current_exe`
/// through [`count_fp_prologues_streamed`].
#[cfg(target_arch = "x86_64")]
pub fn count_fp_prologues(image: &[u8]) -> usize {
    image
        .windows(FP_PROLOGUE_X86_64.len())
        .filter(|w| *w == FP_PROLOGUE_X86_64)
        .count()
}

/// Count prologues over `len` bytes read from `reader` in `chunk`-sized reads.
///
/// Each chunk keeps the last `FP_PROLOGUE_X86_64.len() - 1` bytes of the
/// previous one, so a prologue straddling a chunk boundary is counted exactly
/// once: a retained tail of 3 bytes cannot hold a 4-byte match on its own, so
/// every match it participates in extends into freshly read bytes and is seen by
/// exactly one iteration. A scan that dropped the carry-over would undercount by
/// up to 3 prologues per chunk boundary, which over a 30 MB segment is hundreds
/// of missed frames.
#[cfg(target_arch = "x86_64")]
pub fn count_fp_prologues_streamed<R: std::io::Read>(
    mut reader: R,
    len: u64,
    chunk: usize,
) -> std::io::Result<usize> {
    let overlap = FP_PROLOGUE_X86_64.len() - 1;
    let chunk = chunk.max(FP_PROLOGUE_X86_64.len());
    let mut scratch = vec![0u8; chunk];
    let mut window: Vec<u8> = Vec::with_capacity(chunk + overlap);
    let mut remaining = len;
    let mut count = 0usize;

    while remaining > 0 {
        let want = chunk.min(usize::try_from(remaining).unwrap_or(chunk));
        let read = reader.read(&mut scratch[..want])?;
        if read == 0 {
            break; // segment shorter than its header claims; count what exists
        }
        remaining -= read as u64;
        window.extend_from_slice(&scratch[..read]);
        count += count_fp_prologues(&window);
        let drop_to = window.len().saturating_sub(overlap);
        window.drain(..drop_to);
    }
    Ok(count)
}

/// Byte offset and length of every executable (`PT_LOAD` with `PF_X`) segment
/// declared by an ELF64 little-endian image, read from a prefix covering its
/// header and program header table.
///
/// The prologue scan reads these ranges only. Scanning the whole file would fold
/// in read-only data, debug info, and the symbol table, where the 4-byte pattern
/// occurs at rates that have nothing to do with whether code carries frame
/// pointers -- the count would move with the amount of debug info, not with the
/// flag under test.
///
/// Returns `Err` with a reason when the image is not an ELF64 LE binary or the
/// header table lies outside `prefix`. That is a "the check cannot run here"
/// answer (a Mach-O host, a truncated read), not a verdict on the binary.
#[cfg(target_arch = "x86_64")]
pub fn elf64_executable_ranges(prefix: &[u8]) -> Result<Vec<(u64, u64)>, String> {
    const EI_NIDENT: usize = 16;
    const ELFCLASS64: u8 = 2;
    const ELFDATA2LSB: u8 = 1;
    const PT_LOAD: u32 = 1;
    const PF_X: u32 = 1;

    if prefix.len() < EI_NIDENT {
        return Err(format!(
            "image is {} bytes, too short for an ELF header",
            prefix.len()
        ));
    }
    if &prefix[..4] != b"\x7fELF" {
        return Err("image is not ELF (no \\x7fELF magic)".to_string());
    }
    if prefix[4] != ELFCLASS64 || prefix[5] != ELFDATA2LSB {
        return Err(format!(
            "image is not ELF64 little-endian (class {}, data {})",
            prefix[4], prefix[5]
        ));
    }
    if prefix.len() < 64 {
        return Err(format!(
            "image is {} bytes, too short for an ELF64 header",
            prefix.len()
        ));
    }

    let u16_at = |off: usize| u16::from_le_bytes([prefix[off], prefix[off + 1]]) as usize;
    let u32_at = |off: usize| {
        u32::from_le_bytes([
            prefix[off],
            prefix[off + 1],
            prefix[off + 2],
            prefix[off + 3],
        ])
    };
    let u64_at = |off: usize| {
        u64::from_le_bytes([
            prefix[off],
            prefix[off + 1],
            prefix[off + 2],
            prefix[off + 3],
            prefix[off + 4],
            prefix[off + 5],
            prefix[off + 6],
            prefix[off + 7],
        ])
    };

    let phoff = usize::try_from(u64_at(0x20)).map_err(|_| "e_phoff exceeds usize".to_string())?;
    let phentsize = u16_at(0x36);
    let phnum = u16_at(0x38);
    if phentsize < 56 {
        return Err(format!("e_phentsize is {phentsize}, too small for ELF64"));
    }
    let table_end = phentsize
        .checked_mul(phnum)
        .and_then(|size| phoff.checked_add(size))
        .ok_or_else(|| "program header table size overflows usize".to_string())?;
    if table_end > prefix.len() {
        return Err(format!(
            "program header table ends at byte {table_end}, past the {} bytes read",
            prefix.len()
        ));
    }

    let mut ranges = Vec::new();
    for i in 0..phnum {
        let base = phoff + i * phentsize;
        if u32_at(base) != PT_LOAD || u32_at(base + 4) & PF_X == 0 {
            continue;
        }
        let offset = u64_at(base + 0x08);
        let filesz = u64_at(base + 0x20);
        if filesz > 0 {
            ranges.push((offset, filesz));
        }
    }
    Ok(ranges)
}

/// Refuse a binary carrying implausibly few frame-pointer prologues, which means
/// the profiling build's `-C force-frame-pointers=yes` did not take effect
/// (something overrode it, or it was never applied). Returns the count on
/// success. See issue #884, deliverable 3: a flag that silently did nothing
/// looks identical to one that worked, so verify the produced binary, not the
/// build configuration.
#[cfg(target_arch = "x86_64")]
pub fn check_fp_prologue_count(count: usize) -> Result<usize, String> {
    if count < MIN_FP_PROLOGUES {
        return Err(format!(
            "profiling build carries only {count} x86-64 frame-pointer prologues in its \
             executable segments (floor {MIN_FP_PROLOGUES}): -C force-frame-pointers=yes did not \
             take effect. Build with `cargo profile-build` from crates/ravel-bench, or with \
             RUSTFLAGS=\"-C force-frame-pointers=yes\" from the workspace root, so the flag \
             reaches every crate. Do not profile this binary: its stacks will not unwind."
        ));
    }
    Ok(count)
}

/// Count frame-pointer prologues in the executable segments of the ELF binary at
/// `path`, streaming each segment in [`FP_SCAN_CHUNK_BYTES`] chunks.
///
/// `Err` means the check could not run (not ELF64 LE, or the file could not be
/// read); the caller decides whether that is a refusal or a reported skip.
#[cfg(target_arch = "x86_64")]
pub fn count_exe_fp_prologues(path: &std::path::Path) -> Result<usize, String> {
    use std::io::{Read, Seek, SeekFrom};

    let mut file = std::fs::File::open(path)
        .map_err(|err| format!("cannot open {}: {err}", path.display()))?;
    let mut prefix = vec![0u8; ELF_HEADER_PREFIX_BYTES];
    let mut filled = 0usize;
    while filled < prefix.len() {
        let read = file
            .read(&mut prefix[filled..])
            .map_err(|err| format!("cannot read {}: {err}", path.display()))?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    prefix.truncate(filled);

    let ranges = elf64_executable_ranges(&prefix)?;
    if ranges.is_empty() {
        return Err(format!(
            "{} declares no executable PT_LOAD segment",
            path.display()
        ));
    }

    let mut count = 0usize;
    for (offset, len) in ranges {
        file.seek(SeekFrom::Start(offset))
            .map_err(|err| format!("cannot seek {} to {offset}: {err}", path.display()))?;
        count += count_fp_prologues_streamed(&mut file, len, FP_SCAN_CHUNK_BYTES)
            .map_err(|err| format!("cannot scan {} at {offset}: {err}", path.display()))?;
    }
    Ok(count)
}

/// Prefix of the one machine-readable line a finished session prints on
/// stderr.
pub const STATS_LINE_PREFIX: &str = "profiling-stats:";

/// Environment variable naming the unattributed-sample table. The session label
/// is inserted before the path's extension.
pub const UNATTRIBUTED_TSV_ENV: &str = "RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV";

/// What one finished profiling session measured about itself: the figures
/// behind the `profiling-stats:` line.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionStats {
    pub label: String,
    /// Sampling rate the session asked for.
    pub hz: i32,
    /// Samples in the report, sampler frames removed, each weighted by its
    /// count. See [`SessionStats::samples_ratio`] for the samples the sampler
    /// never records.
    pub samples: u64,
    /// Samples no application frame explains ([`stack_is_attributed`]),
    /// counted after leaf naming.
    pub unattributed: u64,
    /// The counts of the stored stacks whose interrupted frame pprof left
    /// unnamed and that were named from the executable's symbol table
    /// instead (see PROFILING.md, "Leaves named from the symbol table").
    /// The name comes from the leaf of one sample per stored stack: pprof
    /// merges unwind-less samples on one thread at one depth into one stored
    /// stack, so the count can include samples whose leaves were in another
    /// function, in a gap or in another module. All of it counts as
    /// attributed.
    pub leaf_named: u64,
    /// Process CPU (user plus system, every thread) between sampler start and
    /// the report build.
    pub process_cpu_ns: u64,
    /// Wall time over the same interval.
    pub wall_ns: u64,
    /// Whether the session refuses an over-threshold profile.
    pub enforced: bool,
}

impl SessionStats {
    /// Samples an `ITIMER_PROF` sampler at `hz` would take over the process
    /// CPU time if every timer expiry became a sample: `hz` times process CPU
    /// seconds.
    pub fn expected_samples(&self) -> f64 {
        f64::from(self.hz) * (self.process_cpu_ns as f64 / 1e9)
    }

    /// `samples / expected_samples`; `0.0` when nothing was expected.
    ///
    /// The figure counts samples the report kept, so it falls below 1 for
    /// more than one reason and does not say which. The known limits are in
    /// `crates/ravel-bench/PROFILING.md`, "Reading the stats line and the
    /// unattributed table".
    pub fn samples_ratio(&self) -> f64 {
        let expected = self.expected_samples();
        if expected == 0.0 {
            return 0.0;
        }
        self.samples as f64 / expected
    }

    /// `unattributed / samples`, as [`unattributed_share`] computes it.
    pub fn unattributed_share(&self) -> f64 {
        unattributed_share(self.unattributed, self.samples)
    }

    /// Whether an enforced session refuses this profile: enforced and the
    /// share is above [`MAX_UNATTRIBUTED_SHARE`].
    pub fn refused(&self) -> bool {
        self.enforced && self.unattributed_share() > MAX_UNATTRIBUTED_SHARE
    }

    /// One line: [`STATS_LINE_PREFIX`], a space, then a JSON object.
    pub fn to_line(&self) -> String {
        let object = serde_json::json!({
            "label": self.label,
            "hz": self.hz,
            "samples": self.samples,
            "process_cpu_s": self.process_cpu_ns as f64 / 1e9,
            "expected_samples": self.expected_samples(),
            "samples_ratio": self.samples_ratio(),
            "wall_s": self.wall_ns as f64 / 1e9,
            "unattributed": self.unattributed,
            "leaf_named": self.leaf_named,
            "unattributed_share": self.unattributed_share(),
            "enforced": self.enforced,
            "refused": self.refused(),
        });
        format!("{STATS_LINE_PREFIX} {object}")
    }
}

/// Sampling frequency in Hz for the ingest lane. 997 (a prime near 1 kHz)
/// avoids aliasing against any periodic timer in the workload.
#[cfg(feature = "profiling")]
const SAMPLE_HZ: std::os::raw::c_int = 997;

/// Sampling frequency in Hz for the query lanes (`sql_latency_bench`,
/// `query_latency_bench`). Deliberately lower than the ingest lane; see the
/// "Concurrent-query segfault" section of the module doc (issue #680). 199 is a
/// prime near 200 Hz and still twice pprof's own default frequency of 99 Hz, so
/// the flamegraph stays dense while the count of async-signal-unsafe unwinds per
/// second of on-CPU time drops about fivefold.
#[cfg(feature = "profiling")]
const QUERY_SAMPLE_HZ: std::os::raw::c_int = 199;

#[cfg(feature = "profiling")]
mod imp {
    use std::collections::HashMap;
    use std::io::Write;
    use std::os::raw::c_int;
    use std::path::{Path, PathBuf};
    use std::time::Instant;

    use super::{PROFILE_ENV, QUERY_SAMPLE_HZ, SAMPLE_HZ, SessionStats, UNATTRIBUTED_TSV_ENV};
    use crate::profiling_modules::{
        BLOCKLIST, RawSample, class_totals, parse_maps, render_tsv, table_path_for,
        unattributed_kept_depth, unattributed_rows,
    };
    use crate::profiling_symtab::{ExeSymbols, name_leaf};

    /// Process CPU time in nanoseconds, user plus system over every thread.
    fn process_cpu_ns() -> u64 {
        let ts = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
        let secs = u64::try_from(ts.tv_sec).unwrap_or(0);
        let nanos = u64::try_from(ts.tv_nsec).unwrap_or(0);
        secs.saturating_mul(1_000_000_000).saturating_add(nanos)
    }

    /// The table path for `label` when [`UNATTRIBUTED_TSV_ENV`] names one.
    fn table_path_from_env(label: &str) -> Option<PathBuf> {
        let path = std::env::var_os(UNATTRIBUTED_TSV_ENV).filter(|v| !v.is_empty())?;
        Some(table_path_for(Path::new(&path), label))
    }

    /// One snapshot of the collector: pprof's resolved report and, joined with
    /// it stack for stack, the stored stacks the report was merged from.
    pub(super) struct Collected {
        pub(super) report: pprof::Report,
        pub(super) stacks: Vec<RawSample>,
    }

    /// Takes one snapshot of the collector (`build_unresolved`) and then
    /// drops `guard`, which disarms the timer and stops the sampler, so the
    /// symbol resolution, the table and the SVG that follow take no samples.
    pub(super) fn snapshot(
        guard: pprof::ProfilerGuard<'static>,
    ) -> pprof::Result<pprof::UnresolvedReport> {
        let unresolved = guard.report().build_unresolved();
        drop(guard);
        unresolved
    }

    /// How many frames pprof's resolution keeps for the captured frames at
    /// the given indices.
    pub(super) type ResolvedLen<'a> = Box<dyn FnMut(&[usize]) -> usize + 'a>;

    /// One stored stack before naming: pprof's resolution of it, the
    /// captured instruction pointers innermost first, how many frames
    /// pprof's resolution keeps for a subset of them (as for
    /// [`crate::profiling_modules::signal_leaf_index`]), and its sample count.
    pub(super) struct Captured<'a> {
        pub(super) resolved: pprof::Frames,
        pub(super) ips: Vec<u64>,
        pub(super) resolved_len: ResolvedLen<'a>,
        pub(super) thread: String,
        pub(super) count: isize,
    }

    /// Resolves each stored stack of a [`snapshot`] with pprof's own
    /// resolution (`Frames::from`) and passes them to [`collect`]. `stacks`
    /// follows the iteration order of `unresolved.data`.
    pub(super) fn resolve(
        unresolved: &pprof::UnresolvedReport,
        want_leaf: impl Fn(&[Vec<String>]) -> bool,
        lookup: &mut dyn FnMut(u64) -> Option<String>,
    ) -> Collected {
        let captured = unresolved.data.iter().map(|(key, count)| {
            let resolved = pprof::Frames::from(key.clone());
            Captured {
                thread: resolved.thread_name_or_id(),
                resolved,
                ips: key.frames.iter().map(|f| f.ip() as usize as u64).collect(),
                resolved_len: Box::new(move |indices: &[usize]| {
                    let mut probe = key.clone();
                    probe.frames.clear();
                    for &i in indices {
                        if let Some(frame) = key.frames.get(i) {
                            probe.frames.push(frame.clone());
                        }
                    }
                    pprof::Frames::from(probe).frames.len()
                }),
                count: *count,
            }
        });
        let report = pprof::Report {
            data: HashMap::new(),
            timing: unresolved.timing.clone(),
        };
        collect(report, captured, want_leaf, lookup)
    }

    /// Names the interrupted frame of every unattributed stack whose leaf
    /// `lookup` names ([`name_leaf`]), then merges the stacks into `report`
    /// the way `ReportBuilder::build` does, so the stored stacks and the
    /// report, and every figure counted from either, hold the same names.
    /// The leaf address is computed for every unattributed stack and for
    /// any other `want_leaf` accepts, since it resolves frames again.
    pub(super) fn collect<'a>(
        mut report: pprof::Report,
        captured: impl IntoIterator<Item = Captured<'a>>,
        want_leaf: impl Fn(&[Vec<String>]) -> bool,
        lookup: &mut dyn FnMut(u64) -> Option<String>,
    ) -> Collected {
        let names = |resolved: &pprof::Frames| -> Vec<Vec<String>> {
            resolved
                .frames
                .iter()
                .map(|symbols| symbols.iter().map(|s| s.name()).collect())
                .collect()
        };
        let mut stacks = Vec::new();
        for item in captured {
            let Captured {
                mut resolved,
                ips,
                resolved_len,
                thread,
                count,
            } = item;
            let mut frames = names(&resolved);
            let naming = name_leaf(&frames, &ips, resolved_len, want_leaf(&frames), lookup);
            let mut leaf_named = false;
            if let Some(rename) = naming.rename {
                let symbol = pprof::Symbol {
                    name: Some(rename.name.clone().into_bytes()),
                    addr: None,
                    lineno: None,
                    filename: None,
                };
                if rename.apply(&mut resolved.frames, symbol) {
                    frames = names(&resolved);
                    leaf_named = true;
                }
            }
            stacks.push(RawSample {
                thread,
                frames,
                frames_unwound: ips.len(),
                leaf_addr: naming.leaf_addr,
                leaf_named,
                count: count.max(0) as u64,
            });
            *report.data.entry(resolved).or_default() += count;
        }
        Collected { report, stacks }
    }

    /// Writes the unattributed-sample table for `stacks` to `path` and the
    /// per-class totals to `out`. A failure is reported and does not fail the
    /// session.
    pub(super) fn write_unattributed_table(
        stacks: &[RawSample],
        path: &Path,
        expected_total: u64,
        out: &mut dyn Write,
    ) {
        let maps = std::fs::read_to_string("/proc/self/maps")
            .map_err(|err| err.to_string())
            .and_then(|text| parse_maps(&text).map_err(|err| err.to_string()));
        let entries = match maps {
            Ok(entries) => Some(entries),
            Err(err) => {
                let _ = writeln!(
                    out,
                    "profiling: cannot read /proc/self/maps ({err}); every row with a leaf address is class unmapped"
                );
                None
            }
        };
        let exe = std::env::current_exe()
            .map(|p| p.display().to_string())
            .unwrap_or_default();
        let rows = unattributed_rows(stacks.iter().cloned(), entries.as_deref(), &exe);
        let total: u64 = rows.iter().map(|r| r.count).sum();
        if total != expected_total {
            let _ = writeln!(
                out,
                "profiling: table total {total} differs from the {expected_total} unattributed samples counted"
            );
        }
        match std::fs::write(path, render_tsv(&rows)) {
            Ok(()) => {
                let classes: Vec<String> = class_totals(&rows)
                    .into_iter()
                    .map(|(class, n)| format!("{class}={n}"))
                    .collect();
                let _ = writeln!(
                    out,
                    "profiling: wrote {total} unattributed samples to {}; by module class: {}",
                    path.display(),
                    if classes.is_empty() {
                        "none".to_string()
                    } else {
                        classes.join(" ")
                    }
                );
            }
            Err(err) => {
                let _ = writeln!(
                    out,
                    "profiling: could not write unattributed table {}: {err}",
                    path.display()
                );
            }
        }
    }

    /// Verify the running bench binary was built with frame pointers before a
    /// real profiled run arms the sampler (issue #884, deliverable 3). A build
    /// that carries `-C force-frame-pointers=yes` in its configuration but did
    /// not actually apply it (an override, a stale binary) looks identical to
    /// one that worked until the flamegraph comes back as `[unknown]`, so this
    /// checks the produced binary rather than trusting the build: it counts
    /// x86-64 frame-pointer prologues in the executable segments of
    /// `current_exe` and refuses below [`super::MIN_FP_PROLOGUES`].
    ///
    /// Two outcomes other than pass/refuse, neither of them silent:
    ///
    /// - The check cannot run at all here (an architecture whose prologue is not
    ///   the x86-64 sequence, or an executable that is not ELF64 LE, such as a
    ///   Mach-O host). It says so on stderr and the run continues unverified.
    ///   Refusing would make the lane unusable on those platforms for a hazard
    ///   this check is simply not able to speak to.
    /// - The executable cannot be located or read on a platform where the check
    ///   does apply. That is a failure of the check, not an absence of it, so it
    ///   refuses: arming the sampler would produce exactly the unattributable
    ///   profile this exists to prevent.
    fn enforce_frame_pointer_build() {
        match super::frame_pointer_build_check() {
            super::FramePointerCheck::Verified { count, exe } => {
                eprintln!(
                    "profiling: verified {count} frame-pointer prologues (floor {}) in {exe}",
                    super::MIN_FP_PROLOGUES
                );
            }
            super::FramePointerCheck::Unverifiable(msg) => {
                eprintln!(
                    "profiling: {msg}. Continuing UNVERIFIED; if the profile comes back mostly \
                     [unknown], rebuild with -C force-frame-pointers=yes."
                );
            }
            super::FramePointerCheck::Refused(msg) => {
                eprintln!(
                    "profiling: {msg}. Refusing to profile: an unverified build produces an \
                     unattributable profile."
                );
                std::process::exit(1);
            }
        }
    }

    /// Count total and unattributed samples in a resolved report. A stack is
    /// unattributed when it resolves to no application frame: `pprof` drops a
    /// frame that yields no symbol at all and gives an unresolved frame a
    /// placeholder name, so a stack with no frame [`super::frame_is_attributed`]
    /// accepts, once the sampler's own frames are removed, is one the unwinder
    /// failed on -- the `[unknown]` share this guards. Counted over the stored
    /// stacks the report was merged from, which gives the report's counts:
    /// the rule reads only the resolved frames, and merging sums counts of
    /// stacks with equal resolved frames. Returns `(unattributed, total)`.
    fn attribution_counts(stacks: &[RawSample]) -> (u64, u64) {
        let mut total: u64 = 0;
        let mut unattributed: u64 = 0;
        for stack in stacks {
            total += stack.count;
            if unattributed_kept_depth(&stack.frames).0 {
                unattributed += stack.count;
            }
        }
        (unattributed, total)
    }

    /// The report's samples as `(frames, count)`, physical frames innermost
    /// first, with the sampler's own leading frames removed
    /// ([`super::without_sampler_frames`]). pprof stores a sample's frames
    /// innermost first, and each frame's symbols innermost inlined function
    /// first.
    pub(super) fn report_samples(
        report: &pprof::Report,
    ) -> impl Iterator<Item = (Vec<Vec<String>>, u64)> + '_ {
        report.data.iter().map(|(frames, count)| {
            let frames = frames
                .frames
                .iter()
                .map(|symbols| symbols.iter().map(|s| s.name()).collect())
                .collect();
            (
                super::without_sampler_frames(frames),
                (*count).max(0) as u64,
            )
        })
    }

    /// The query lanes run their statements across many worker threads
    /// concurrently, and each `SIGPROF` tick unwinds through libgcc, which is
    /// not async-signal-safe, so more concurrent unwinds per second of
    /// wall-clock raise the odds of a fault (issue #680). Sample those lanes
    /// slower. The ingest lane, whose measured region was sequential when the
    /// crash was observed, keeps the higher rate.
    fn sample_hz_for(label: &str) -> c_int {
        if label.contains("sql") || label.contains("query") {
            QUERY_SAMPLE_HZ
        } else {
            SAMPLE_HZ
        }
    }

    /// An active (or inert) profiling session. Created via
    /// [`ProfileSession::from_env`], [`ProfileSession::to_path`] or
    /// [`ProfileSession::to_path_with_hz`]; call
    /// [`ProfileSession::finish`] once the measured region ends to write the
    /// SVG. Holds a `pprof::ProfilerGuard` only while sampling.
    pub struct ProfileSession {
        pub(super) active: Option<Active>,
    }

    pub(super) struct Active {
        pub(super) guard: pprof::ProfilerGuard<'static>,
        meta: Meta,
        /// Process CPU and wall clock readings taken right after the guard.
        cpu_start_ns: u64,
        wall_start: Instant,
    }

    /// What a session needs at finish besides the sampler.
    pub(super) struct Meta {
        pub(super) path: PathBuf,
        pub(super) label: String,
        /// Whether [`ProfileSession::finish`] exits the process when the
        /// unattributed-share check fails. True for a real profiled run started
        /// from [`ProfileSession::from_env`] (refuse a profile that cannot
        /// attribute itself), false for [`ProfileSession::to_path`] callers such
        /// as this crate's own tests (report the share, do not kill the run).
        pub(super) enforce: bool,
        pub(super) hz: c_int,
        /// Where to write the unattributed-sample table, if anywhere.
        pub(super) table: Option<PathBuf>,
    }

    impl ProfileSession {
        /// Starts a session iff [`PROFILE_ENV`] names a path; otherwise returns
        /// an inert session whose `finish` does nothing.
        ///
        /// Before arming the sampler it verifies the running binary was built
        /// with frame pointers (issue #884): a profile off a binary without them
        /// is worthless, so refuse up front rather than produce it. This is the
        /// real-run path, so its profile is enforced -- `finish` refuses a
        /// profile that cannot attribute itself.
        ///
        /// See issue #680: the sampler must survive a concurrent query plan.
        pub fn from_env(label: &str) -> Self {
            match std::env::var_os(PROFILE_ENV) {
                Some(p) if !p.is_empty() => {
                    enforce_frame_pointer_build();
                    Self::build(
                        label,
                        PathBuf::from(p),
                        true,
                        sample_hz_for(label),
                        table_path_from_env(label),
                    )
                }
                _ => ProfileSession { active: None },
            }
        }

        /// Whether a sampler is currently running (a session that resolved a
        /// path and built a guard). Bench cores read this to switch off their
        /// own concurrent instrumentation while profiling: pprof samples every
        /// on-CPU thread for the life of the guard, so a poller or sampler
        /// running alongside the code under test lands in the same flamegraph.
        pub fn is_active(&self) -> bool {
            self.active.is_some()
        }

        /// Starts a session writing to an explicit path. It does not read
        /// [`PROFILE_ENV`]; it does read [`UNATTRIBUTED_TSV_ENV`] for the
        /// unattributed table, as every session does. Used by the crate's own
        /// test and by any caller that has already resolved an output path.
        /// Does not enforce the
        /// unattributed-share check on `finish` (it reports the share instead)
        /// nor the frame-pointer build check, so a test can drive the sampler
        /// without the process exiting under it.
        pub fn to_path(label: &str, path: PathBuf) -> Self {
            Self::build(
                label,
                path,
                false,
                sample_hz_for(label),
                table_path_from_env(label),
            )
        }

        /// [`to_path`](Self::to_path) at an explicit sampling rate in Hz
        /// instead of the rate the label selects. A rate below 1 starts no
        /// sampler and returns an inert session.
        pub fn to_path_with_hz(label: &str, path: PathBuf, hz: c_int) -> Self {
            if hz < 1 {
                eprintln!("profiling: sampling rate {hz} Hz is below 1; no sampler started");
                return ProfileSession { active: None };
            }
            Self::build(label, path, false, hz, table_path_from_env(label))
        }

        /// Shared constructor for [`from_env`](Self::from_env),
        /// [`to_path`](Self::to_path) and
        /// [`to_path_with_hz`](Self::to_path_with_hz). `enforce` records
        /// whether `finish` refuses (exits) or merely reports when the profile
        /// fails the attribution check.
        pub(super) fn build(
            label: &str,
            path: PathBuf,
            enforce: bool,
            hz: c_int,
            table: Option<PathBuf>,
        ) -> Self {
            match pprof::ProfilerGuardBuilder::default()
                .frequency(hz)
                .blocklist(&BLOCKLIST)
                .build()
            {
                Ok(guard) => {
                    eprintln!("profiling: sampling '{label}' at {hz} Hz");
                    ProfileSession {
                        active: Some(Active {
                            guard,
                            meta: Meta {
                                path,
                                label: label.to_string(),
                                enforce,
                                hz,
                                table,
                            },
                            cpu_start_ns: process_cpu_ns(),
                            wall_start: Instant::now(),
                        }),
                    }
                }
                Err(err) => {
                    eprintln!("profiling: could not start sampler: {err}");
                    ProfileSession { active: None }
                }
            }
        }

        /// Stops sampling and writes the flamegraph SVG. Errors are reported to
        /// stderr and swallowed rather than propagated, so a profiling failure
        /// never discards the run's own report. Returns the written path when a
        /// session was active and the write succeeded.
        pub fn finish(self) -> Option<PathBuf> {
            self.finish_report().and_then(|(_, written, _)| written)
        }

        /// Does what [`finish`](Self::finish) does and returns the
        /// [`SessionStats`] printed on the `profiling-stats:` line. `None` when
        /// no session was active or the report could not be built.
        pub fn finish_with_stats(self) -> Option<SessionStats> {
            self.finish_report().map(|(_, _, stats)| stats)
        }

        /// Does what [`finish`](Self::finish) does (the attribution check, with
        /// the same refusal on the enforced path, and the SVG) and also returns
        /// [`super::leaf_share`] of the profile under `classify`, by the leaf
        /// rule and the inline-chain rule from the same samples. `None` when no
        /// session was active or the report could not be built; a failed SVG
        /// write is reported and does not discard the share.
        pub fn finish_with_leaf_share(
            self,
            classify: impl FnMut(&str) -> bool,
        ) -> Option<super::LeafShare> {
            let (report, _, _) = self.finish_report()?;
            Some(super::leaf_share(report_samples(&report), classify))
        }

        /// Stops sampling, runs the attribution check, and writes the SVG.
        /// Returns the report and the written path, if the write succeeded.
        /// Writes to stderr and exits the process on an enforced refusal.
        pub(super) fn finish_report(
            self,
        ) -> Option<(pprof::Report, Option<PathBuf>, SessionStats)> {
            self.finish_report_to(&mut std::io::stderr(), &mut |code| std::process::exit(code))
        }

        /// [`finish_report`](Self::finish_report) with its output written to
        /// `out` and its refusal passed to `exit`.
        pub(super) fn finish_report_to(
            self,
            out: &mut dyn Write,
            exit: &mut dyn FnMut(i32),
        ) -> Option<(pprof::Report, Option<PathBuf>, SessionStats)> {
            let Active {
                guard,
                meta,
                cpu_start_ns,
                wall_start,
            } = self.active?;
            let process_cpu_ns = process_cpu_ns().saturating_sub(cpu_start_ns);
            let wall_ns = u64::try_from(wall_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
            let unresolved = match snapshot(guard) {
                Ok(unresolved) => unresolved,
                Err(err) => {
                    let _ = writeln!(out, "profiling: could not build report: {err}");
                    return None;
                }
            };
            let mut symbols: Option<Result<ExeSymbols, String>> = None;
            let collected = resolve(&unresolved, |_| false, &mut |addr| {
                symbols
                    .get_or_insert_with(ExeSymbols::load)
                    .as_ref()
                    .ok()?
                    .name_at(addr)
                    .map(str::to_string)
            });
            if let Some(Err(err)) = &symbols {
                let _ = writeln!(
                    out,
                    "profiling: cannot read the executable's symbol table ({err}); unattributed leaves stay unnamed"
                );
            }
            finish_collected(meta, collected, process_cpu_ns, wall_ns, out, exit)
        }
    }

    /// The steps of [`ProfileSession::finish_report_to`] after the snapshot:
    /// the stats line, the table, the attribution check and its refusal, then
    /// the SVG. When `exit` returns, as a test's hook does, the refusal still
    /// ends the finish before the SVG step.
    pub(super) fn finish_collected(
        meta: Meta,
        collected: Collected,
        process_cpu_ns: u64,
        wall_ns: u64,
        out: &mut dyn Write,
        exit: &mut dyn FnMut(i32),
    ) -> Option<(pprof::Report, Option<PathBuf>, SessionStats)> {
        let Collected { report, stacks } = collected;
        // Refuse a profile that cannot attribute itself (issue #884). On the
        // enforced (real-run) path a failure exits the process before the
        // SVG is written, so a bogus flamegraph is never mistaken for a
        // finding; the unenforced path (tests, direct callers) reports the
        // share and continues.
        let (unattributed, total) = attribution_counts(&stacks);
        let leaf_named = stacks
            .iter()
            .filter(|s| s.leaf_named)
            .map(|s| s.count)
            .sum();
        let stats = SessionStats {
            label: meta.label.clone(),
            hz: meta.hz,
            samples: total,
            unattributed,
            leaf_named,
            process_cpu_ns,
            wall_ns,
            enforced: meta.enforce,
        };
        let _ = writeln!(out, "{}", stats.to_line());
        if let Some(table) = &meta.table {
            write_unattributed_table(&stacks, table, unattributed, out);
        }
        match super::check_attribution(unattributed, total) {
            Ok(share) => {
                let _ = writeln!(
                    out,
                    "profiling: {:.2}% of {total} samples unattributed (threshold {:.2}%)",
                    share * 100.0,
                    super::MAX_UNATTRIBUTED_SHARE * 100.0
                );
            }
            Err(msg) => {
                let _ = writeln!(out, "profiling: {msg}");
                if meta.enforce {
                    exit(1);
                    return Some((report, None, stats));
                }
            }
        }
        let file = match std::fs::File::create(&meta.path) {
            Ok(file) => file,
            Err(err) => {
                let _ = writeln!(
                    out,
                    "profiling: could not create {}: {err}",
                    meta.path.display()
                );
                return Some((report, None, stats));
            }
        };
        let written = match report.flamegraph(file) {
            Ok(()) => {
                let _ = writeln!(
                    out,
                    "profiling: wrote '{}' flamegraph to {}",
                    meta.label,
                    meta.path.display()
                );
                Some(meta.path)
            }
            Err(err) => {
                let _ = writeln!(out, "profiling: could not write flamegraph: {err}");
                None
            }
        };
        Some((report, written, stats))
    }
}

#[cfg(not(feature = "profiling"))]
mod imp {
    use std::path::PathBuf;

    use super::PROFILE_ENV;

    /// No-op stub used when the `profiling` feature is off, so the bench cores
    /// can call the profiling API unconditionally without linking `pprof`.
    pub struct ProfileSession;

    impl ProfileSession {
        pub fn from_env(_label: &str) -> Self {
            if std::env::var_os(PROFILE_ENV).is_some_and(|v| !v.is_empty()) {
                eprintln!(
                    "profiling: {PROFILE_ENV} is set but this binary was built without the \
                     `profiling` feature; no flamegraph will be written. Rebuild with \
                     `--features profiling`."
                );
            }
            ProfileSession
        }

        pub fn to_path(_label: &str, _path: PathBuf) -> Self {
            ProfileSession
        }

        pub fn to_path_with_hz(_label: &str, _path: PathBuf, _hz: std::os::raw::c_int) -> Self {
            ProfileSession
        }

        pub fn is_active(&self) -> bool {
            false
        }

        pub fn finish(self) -> Option<PathBuf> {
            None
        }

        pub fn finish_with_leaf_share(
            self,
            _classify: impl FnMut(&str) -> bool,
        ) -> Option<super::LeafShare> {
            None
        }

        pub fn finish_with_stats(self) -> Option<super::SessionStats> {
            None
        }
    }
}

pub use imp::ProfileSession;

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod manifest_tests {
    /// Guards that `pprof` cannot leak into a default build: it must be an
    /// `optional` dependency, and the only feature that activates it must be
    /// `profiling`. A mechanical read of this crate's own manifest, so it runs
    /// under the default `cargo test` (which does not link `pprof`) and needs
    /// no `cargo tree` subprocess. Equivalent to the `cargo tree -p
    /// ravel-bench` check the task calls for, but enforced in CI on every run.
    #[test]
    fn pprof_is_optional_and_only_behind_the_profiling_feature() {
        let manifest = include_str!("../Cargo.toml");

        let dep_line = manifest
            .lines()
            .find(|l| l.trim_start().starts_with("pprof ="))
            .expect("pprof dependency line present in Cargo.toml");
        assert!(
            dep_line.contains("optional = true"),
            "pprof must be an optional dependency so a default build never links it; got: {dep_line}"
        );

        // No feature other than `profiling` may activate pprof (as `dep:pprof`
        // or by bare name). Scan the [features] table line by line.
        let mut in_features = false;
        let mut current_feature = String::new();
        for line in manifest.lines() {
            let trimmed = line.trim();
            if trimmed == "[features]" {
                in_features = true;
                continue;
            }
            if in_features && trimmed.starts_with('[') {
                break; // left the [features] table
            }
            if !in_features {
                continue;
            }
            if let Some((name, _)) = trimmed.split_once('=') {
                let name = name.trim();
                if !name.is_empty() && !name.starts_with('#') {
                    current_feature = name.to_string();
                }
            }
            if trimmed.contains("pprof") && !trimmed.starts_with('#') {
                assert_eq!(
                    current_feature, "profiling",
                    "pprof may only be activated by the `profiling` feature, found under `{current_feature}`: {trimmed}"
                );
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod refusal_tests {
    use super::{PROFILE_ENV, runs_supported_with_profiling};

    /// A profiled run (`RAVEL_BENCH_PROFILE_SVG` set, sampler linked) with
    /// `--runs > 1` is refused up front with the exact message, rather than
    /// segfaulting partway through the run (issue #616). Reverting the guard to
    /// an unconditional `Ok(())` makes the first assertion fail. The decision is
    /// pure so it needs no live sampler or process-env mutation.
    #[test]
    fn repeated_runs_refused_only_when_profiling() {
        // The offending combination: profiler on and more than one run.
        let err = runs_supported_with_profiling(true, 3)
            .expect_err("a profiled multi-run pass must be refused");
        assert_eq!(
            err,
            format!(
                "--runs > 1 is not supported with {PROFILE_ENV}; the profiler and repeated \
                 execution crash together, issue #616"
            )
        );

        // Either alone is fine: a single profiled run is the supported profiling
        // path, and repeated runs with the profiler off are stable.
        assert!(
            runs_supported_with_profiling(true, 1).is_ok(),
            "one profiled run is the supported flamegraph path"
        );
        assert!(
            runs_supported_with_profiling(false, 3).is_ok(),
            "repeated runs are stable when no sampler is armed"
        );
        // A boundary: exactly one run is never refused, profiler or not.
        assert!(runs_supported_with_profiling(false, 1).is_ok());
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod attribution_tests {
    use super::{MAX_UNATTRIBUTED_SHARE, check_attribution, unattributed_share};

    /// The threshold is pinned so a change is a deliberate edit that fails this
    /// test, not a silent loosening (issue #884). If this fails, the constant
    /// moved: justify the new value in its doc comment before updating the pin.
    #[test]
    fn threshold_is_pinned() {
        assert_eq!(MAX_UNATTRIBUTED_SHARE, 0.02);
    }

    /// The check must reject the exact ratio that caused the damage (33.95%) and
    /// name the cause -- a build without frame pointers -- since the whole value
    /// of the message is telling the next operator what to do. Asserting only on
    /// an obviously-bad 90% input would let 33.95% through.
    #[test]
    fn rejects_the_damaging_ratio_and_names_the_cause() {
        let err = check_attribution(3395, 10_000).expect_err("33.95% unattributed must be refused");
        assert!(
            err.contains("33.95% of samples"),
            "message must report the measured share, got: {err}"
        );
        assert!(
            err.contains("frame pointers"),
            "message must name the likely cause, got: {err}"
        );
        assert!(
            err.contains("usually a build without frame pointers")
                && err.contains("frame-pointer build of logs_ingest_alloc measured 2.5% to 3.8%"),
            "message must not overstate the cause, got: {err}"
        );
        assert!(
            err.contains(
                "For a build without frame pointers, rebuild with -C force-frame-pointers=yes"
            ),
            "message must name the fix for a build without frame pointers, got: {err}"
        );
        assert!(
            err.contains("If the build already has them (for logs_ingest_alloc, its frame_pointers check passed), rebuilding will not help.")
                && err.contains("Do not draw conclusions from this profile."),
            "message must not send a frame-pointer build to rebuild, got: {err}"
        );
        assert!(
            err.contains("(threshold 2.00%)"),
            "message must keep the threshold, got: {err}"
        );
    }

    /// The refusal message is the deliverable, not just the non-zero exit: it
    /// must state the measured share AND the threshold it violated, so an
    /// operator reading only stderr knows both numbers (issue #884,
    /// deliverable 2). Dropping either interpolation from the message fails
    /// here.
    #[test]
    fn refusal_message_names_the_measured_share_and_the_threshold() {
        let err = check_attribution(1_000, 4_000).expect_err("25% unattributed must be refused");
        assert!(
            err.contains("25.00% of samples"),
            "message must state the measured share, got: {err}"
        );
        assert!(
            err.contains("threshold 2.00%"),
            "message must state the threshold, got: {err}"
        );
        assert!(
            err.contains("Do not draw conclusions from this profile"),
            "message must say the profile is unusable, got: {err}"
        );
    }

    /// A synthetic summary either side of the 2% line: 2.01% is refused, 1.99%
    /// passes and reports its share back (issue #884, deliverable 4). Flipping
    /// the comparison in `check_attribution` to `>=` leaves this passing, so the
    /// pair below is the discriminating case, not decoration: relaxing it to
    /// `share > 0.03` fails the first assertion and tightening it to
    /// `share > 0.015` fails the second.
    #[test]
    fn synthetic_summary_fails_at_2_01_and_passes_at_1_99() {
        // 20_100 of 1_000_000 samples = 2.01% -> refused.
        let over = check_attribution(20_100, 1_000_000)
            .expect_err("2.01% is over the threshold and must be refused");
        assert!(
            over.contains("2.01% of samples"),
            "message must state the measured 2.01%, got: {over}"
        );

        // 19_900 of 1_000_000 samples = 1.99% -> accepted, share returned.
        let under = check_attribution(19_900, 1_000_000).expect("1.99% is under the threshold");
        assert!(
            (under - 0.0199).abs() < 1e-12,
            "share reported back is 1.99%, got {under}"
        );
    }

    /// Every placeholder an unresolved frame arrives under counts as
    /// unattributed, whichever tool rendered it; a real symbol does not.
    #[test]
    fn placeholder_frame_names_are_unattributed() {
        for name in [
            "",
            "  ",
            "Unknown",
            "unknown",
            "[unknown]",
            "??",
            "[UNKNOWN]",
        ] {
            assert!(
                !super::frame_is_attributed(name),
                "{name:?} is an unresolved frame"
            );
        }
        for name in [
            "ravel_types::series::hash_one",
            "__memmove_avx_unaligned_erms",
        ] {
            assert!(
                super::frame_is_attributed(name),
                "{name:?} is a resolved frame"
            );
        }
    }

    /// The boundary is what matters: a check that only rejects 90% would let
    /// 30% through. Exactly at the threshold passes (`>` not `>=`), one sample
    /// over fails, and the pass case reports the measured share.
    #[test]
    fn boundary_at_the_threshold() {
        // Exactly 2.00% (200 / 10_000): at the threshold, not over it -> pass.
        let at = check_attribution(200, 10_000).expect("exactly at threshold passes");
        assert!(
            (at - 0.02).abs() < 1e-12,
            "share reported back is 2%, got {at}"
        );

        // One sample over 2.00% (201 / 10_000 = 2.01%) -> fail.
        let over = check_attribution(201, 10_000);
        assert!(
            over.is_err(),
            "201/10000 = 2.01% is over the 2% threshold and must fail, got {over:?}"
        );

        // Well under -> pass.
        assert!(
            check_attribution(100, 10_000).is_ok(),
            "1% is under the threshold"
        );

        // Empty profile is not an attribution failure.
        assert_eq!(check_attribution(0, 0).expect("empty profile passes"), 0.0);
    }

    #[test]
    fn share_is_zero_for_empty_profile() {
        assert_eq!(unattributed_share(0, 0), 0.0);
        assert_eq!(unattributed_share(1, 4), 0.25);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    /// pprof runs one profiler per process; the profiled tests take turns.
    #[cfg(feature = "profiling")]
    pub(super) static PROFILER: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn frames(stack: &[&[&str]]) -> Vec<Vec<String>> {
        stack
            .iter()
            .map(|symbols| symbols.iter().map(|s| s.to_string()).collect())
            .collect()
    }

    fn sample(stack: &[&[&str]], count: u64) -> (Vec<Vec<String>>, u64) {
        (frames(stack), count)
    }

    /// Only the innermost attributed frame decides a match; unattributed
    /// samples count in the total and never match.
    #[test]
    fn leaf_share_counts_only_allocator_leaves() {
        let samples = vec![
            // Innermost frame is the allocator: matched, 7.
            sample(
                &[
                    &["_rjem_sdallocx"],
                    &["ravel_ingest::buffer::push"],
                    &["main"],
                ],
                7,
            ),
            // malloc is a caller, not the leaf: not matched, 5.
            sample(
                &[&["ravel_otlp::decode::walk"], &["_rjem_malloc"], &["main"]],
                5,
            ),
            // Unresolved leaf, next frame is the allocator: matched, 3.
            sample(&[&["Unknown"], &["_rjem_malloc"], &["ravel_ingest::x"]], 3),
            // No attributed frame: unattributed, 2.
            sample(&[&["Unknown"], &["[unknown]"], &["??"]], 2),
            // Outermost frame is an allocator name, leaf is not: not matched, 11.
            sample(
                &[
                    &["ravel_logseg::encode"],
                    &["ravel_ingest::flush"],
                    &["free"],
                ],
                11,
            ),
        ];
        let got = leaf_share(samples, frame_is_allocator);
        assert_eq!(
            got,
            LeafShare {
                matched: 10,
                frame_matched: 10,
                unattributed: 2,
                total: 28,
            }
        );
        assert_eq!(got.share().to_bits(), (10.0f64 / 28.0).to_bits());
        assert_eq!(got.frame_share().to_bits(), (10.0f64 / 28.0).to_bits());
        assert_eq!(
            got.unattributed_share().to_bits(),
            (2.0f64 / 28.0).to_bits()
        );
        assert_eq!(LeafShare::default().share().to_bits(), 0.0f64.to_bits());
        assert_eq!(
            LeafShare::default().frame_share().to_bits(),
            0.0f64.to_bits()
        );
    }

    /// The inline-chain rule matches a jemalloc internal inlined into an
    /// `_rjem_` entry point, which the leaf rule misses, and only in the
    /// innermost attributed physical frame: a user frame innermost, with an
    /// allocator frame as its caller, matches under neither rule.
    #[test]
    fn inline_chain_rule_reads_the_innermost_physical_frame_only() {
        let samples = vec![
            // One physical frame, isdalloct inlined into _rjem_sdallocx: chain
            // rule only, 4.
            sample(
                &[&["isdalloct", "_rjem_sdallocx"], &["ravel_ingest::push"]],
                4,
            ),
            // User frame innermost, allocator frame its caller: neither, 3.
            sample(&[&["user_fn"], &["_rjem_malloc"], &["main"]], 3),
            // Unresolved innermost frame; the next physical frame is isfree
            // inlined into _rjem_free: chain rule only, 2.
            sample(&[&["Unknown"], &["isfree", "_rjem_free"], &["main"]], 2),
        ];
        let got = leaf_share(samples, frame_is_allocator);
        assert_eq!(
            got,
            LeafShare {
                matched: 0,
                frame_matched: 6,
                unattributed: 0,
                total: 9,
            }
        );
        assert_eq!(got.frame_share().to_bits(), (6.0f64 / 9.0).to_bits());
        assert_eq!(got.share().to_bits(), 0.0f64.to_bits());
    }

    /// C symbols match by the `_rjem_`, prefix, name and suffix rules; Rust
    /// paths match only as `alloc::alloc::` shims, so a Rust function whose
    /// last segment looks like a jemalloc internal or ends in `_free` does not.
    #[test]
    fn frame_is_allocator_matches_c_symbols_and_rust_shims_only() {
        for name in [
            "malloc",
            "calloc",
            "realloc",
            "free",
            "sdallocx",
            "mallocx",
            "rallocx",
            "do_rallocx",
            "__rust_alloc",
            "__rust_dealloc",
            "__rust_realloc",
            "__rust_alloc_zeroed",
            "_rjem_malloc",
            "_rjem_sdallocx",
            "_rjem_je_malloc_default",
            "je_arena_malloc_hard",
            "je_arena_ralloc",
            "arena_dalloc_small",
            "tcache_bin_flush_small",
            "extent_alloc_wrapper",
            "large_dalloc",
            "alloc::alloc::__rust_alloc",
            "alloc::alloc::__rust_dealloc",
            "alloc::alloc::__rust_realloc",
            "alloc::alloc::__rust_alloc_zeroed",
        ] {
            assert!(
                frame_is_allocator(name),
                "{name} should be an allocator frame"
            );
        }
        for name in [
            "ravel_codec::bloom::arena_entry",
            "my_crate::foo_free",
            "my_crate::x_malloc",
            "my_crate::je_thing",
            "my_crate::free",
            "std::sys::free",
            "my_crate::__rust_alloc",
            "isdalloct",
            "free_list_push",
            "malloc_usable_report",
            "my_crate::freeze",
            "premallocate",
            "dlmalloc",
            "ravel_ingest::buffer::push",
            "alloc::vec::Vec<T>::push",
            "__rust_alloc::helper",
            "",
        ] {
            assert!(
                !frame_is_allocator(name),
                "{name} should not be an allocator frame"
            );
        }
    }

    /// The lane produces a non-empty SVG flamegraph for a short CPU-bound run.
    /// Only compiled with the `profiling` feature, so the default `cargo test`
    /// neither runs it nor links `pprof`.
    #[cfg(feature = "profiling")]
    #[test]
    fn profiling_lane_writes_non_empty_svg() {
        let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
        let dir = std::env::temp_dir();
        let path = dir.join(format!(
            "ravel-bench-profiling-test-{}.svg",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);

        let session = ProfileSession::to_path("unit-test", path.clone());
        // Busy-spin so the CPU sampler collects at least a few stacks. This has
        // to burn real on-CPU time; a sleep would accrue no ITIMER_PROF ticks.
        let mut acc: u64 = 0;
        for i in 0..50_000_000u64 {
            acc = acc.wrapping_add(i).wrapping_mul(2_654_435_761);
        }
        std::hint::black_box(acc);
        let written = session.finish();

        assert_eq!(written.as_deref(), Some(path.as_path()));
        let bytes = std::fs::read(&path).expect("read written flamegraph");
        assert!(!bytes.is_empty(), "flamegraph SVG must not be empty");
        let head = String::from_utf8_lossy(&bytes[..bytes.len().min(256)]);
        assert!(
            head.contains("<svg") || head.contains("<?xml"),
            "written file should be an SVG document, got: {head}"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[cfg(feature = "profiling")]
    #[inline(never)]
    fn spin_for_the_leaf_order_test(iterations: u64) -> u64 {
        // Plain operators only, so no callee can be the leaf even unoptimised.
        let mut acc: u64 = 1;
        let mut i: u64 = 0;
        while i < iterations {
            acc = (acc ^ i) % 1_000_000_007 * 31;
            i += 1;
        }
        acc
    }

    /// pprof's frame order as `finish_with_leaf_share` flattens it: the
    /// innermost attributed frame of most samples of a busy loop that calls
    /// nothing is the loop's own function. Read outermost first, the leaf would
    /// be the thread entry; with pprof's own head frames left in, `trace`.
    #[cfg(feature = "profiling")]
    #[test]
    fn leaf_is_the_innermost_frame_of_a_real_profile() {
        let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
        let path = std::env::temp_dir().join(format!(
            "ravel-bench-leaf-order-test-{}.svg",
            std::process::id()
        ));
        let session = ProfileSession::to_path("leaf-order-test", path.clone());
        std::hint::black_box(spin_for_the_leaf_order_test(std::hint::black_box(
            200_000_000,
        )));
        let got = session
            .finish_with_leaf_share(|leaf| leaf.contains("spin_for_the_leaf_order_test"))
            .expect("an active session returns a share");
        let _ = std::fs::remove_file(&path);
        assert!(got.total >= 50, "too few samples to judge: {got:?}");
        assert!(
            got.share() > 0.5,
            "the spin function is the leaf of {} of {} samples: {got:?}",
            got.matched,
            got.total
        );
    }

    /// The leading run of sampler frames goes, matched by pprof's and the
    /// backtrace crate's paths.
    #[test]
    fn leading_sampler_frames_are_removed() {
        // The head of every sample of an unoptimised build on x86_64, as
        // pprof 0.15 resolves it: the bare `trace` is inlined into a frame
        // whose physical function is instantiated over pprof's handler.
        let debug_head = frames(&[
            &[
                "trace",
                "trace_unsynchronized<pprof::profiler::perf_signal_handler::{closure_env#0}>",
            ],
            &[
                "<pprof::backtrace::backtrace_rs::Trace as pprof::backtrace::Trace>::trace::<pprof::profiler::perf_signal_handler::{closure#0}>",
            ],
            &["ravel_bench::profiling::tests::spin_for_the_leaf_order_test"],
            &["main"],
        ]);
        assert_eq!(
            without_sampler_frames(debug_head),
            frames(&[
                &["ravel_bench::profiling::tests::spin_for_the_leaf_order_test"],
                &["main"]
            ])
        );
        let stack = frames(&[
            &["backtrace::backtrace::libunwind::trace"],
            &[
                "backtrace::backtrace::trace_unsynchronized::<pprof::profiler::perf_signal_handler::{closure#0}>",
            ],
            &[
                "<pprof::backtrace::backtrace_rs::Trace as pprof::backtrace::Trace>::trace::<pprof::profiler::perf_signal_handler::{closure#0}>",
            ],
            &["spec_next<u64>", "ravel_ingest::push"],
            &["main"],
        ]);
        assert_eq!(
            without_sampler_frames(stack),
            frames(&[&["spec_next<u64>", "ravel_ingest::push"], &["main"]])
        );
        let plain = frames(&[
            &["_rjem_malloc"],
            &["std::sys::backtrace::__rust_begin_short_backtrace::<F, ()>"],
            &["xpprof::backtrace::walk"],
        ]);
        assert_eq!(without_sampler_frames(plain.clone()), plain);
    }

    /// The backtrace crate's trace frame alone at the head is a sampler frame.
    #[test]
    fn backtrace_crate_trace_frame_alone_at_the_head_is_removed() {
        let stack = frames(&[
            &["backtrace::backtrace::trace::<F>"],
            &["ravel_ingest::push"],
        ]);
        assert_eq!(
            without_sampler_frames(stack),
            frames(&[&["ravel_ingest::push"]])
        );
    }

    /// A user function named `trace` at the leaf is not a sampler frame, and
    /// stripping stops there even with a sampler frame further out.
    #[test]
    fn user_trace_at_the_leaf_survives() {
        for leaf in ["trace", "my_crate::trace", "my_crate::backtrace::trace"] {
            let stack = frames(&[
                &[leaf],
                &["<pprof::backtrace::backtrace_rs::Trace as pprof::backtrace::Trace>::trace"],
                &["main"],
            ]);
            assert_eq!(without_sampler_frames(stack.clone()), stack, "{leaf}");
        }
        // A bare `trace` inlined into a user function stays with it.
        let inlined = frames(&[
            &["trace", "my_crate::run"],
            &["backtrace::backtrace::trace::<F>"],
        ]);
        assert_eq!(without_sampler_frames(inlined.clone()), inlined);
    }

    /// A sampler frame below (outside) a user frame stays.
    #[test]
    fn sampler_frame_below_a_user_frame_is_kept() {
        for sampler in [
            "backtrace::backtrace::trace_unsynchronized::<F>",
            "<pprof::backtrace::backtrace_rs::Trace as pprof::backtrace::Trace>::trace",
        ] {
            let stack = frames(&[&["ravel_ingest::push"], &[sampler], &["main"]]);
            assert_eq!(without_sampler_frames(stack.clone()), stack, "{sampler}");
        }
    }

    /// A stack whose only named frames are the sampler's is unattributed
    /// once they are removed. Without the removal it counts as attributed,
    /// which is why an enforced run can be refused now where it passed
    /// before.
    #[test]
    fn stack_of_only_sampler_frames_is_unattributed() {
        let stack = frames(&[
            &["<pprof::backtrace::backtrace_rs::Trace as pprof::backtrace::Trace>::trace"],
            &["backtrace::backtrace::trace_unsynchronized::<F>"],
            &["Unknown"],
            &[],
        ]);
        assert!(stack_is_attributed(stack.iter().flatten()));
        let stripped = without_sampler_frames(stack);
        assert!(!stack_is_attributed(stripped.iter().flatten()));
        assert_eq!(
            leaf_share(vec![(stripped, 5)], frame_is_allocator),
            LeafShare {
                matched: 0,
                frame_matched: 0,
                unattributed: 5,
                total: 5,
            }
        );
    }

    /// `finish` and `leaf_share` share the attribution rule.
    #[test]
    fn stack_attribution_rule_matches_frame_is_attributed() {
        assert!(!stack_is_attributed(["Unknown", "", "??", "[unknown]"]));
        assert!(stack_is_attributed(["Unknown", "main"]));
        assert!(!stack_is_attributed(Vec::<String>::new()));
    }

    /// One injected stack for [`imp::collect`]: its resolved frame names,
    /// captured addresses, the handler's index and which other captured
    /// frames resolve on their own, and its count.
    #[cfg(feature = "profiling")]
    fn captured(
        names: &[&str],
        ips: Vec<u64>,
        handler: usize,
        resolves: &'static [usize],
        count: isize,
    ) -> imp::Captured<'static> {
        let symbol = |name: &str| pprof::Symbol {
            name: Some(name.as_bytes().to_vec()),
            addr: None,
            lineno: None,
            filename: None,
        };
        imp::Captured {
            resolved: pprof::Frames {
                frames: names.iter().map(|n| vec![symbol(n)]).collect(),
                thread_name: "worker".to_string(),
                thread_id: 1,
                sample_timestamp: std::time::UNIX_EPOCH,
            },
            ips,
            resolved_len: Box::new(crate::profiling_symtab::tests::fake_resolved_len(
                handler, resolves,
            )),
            thread: "worker".to_string(),
            count,
        }
    }

    /// Acceptance for issue #5337: an `Unknown` stored stack whose interrupted
    /// frame lies in a function of the executable's symbol table is named, in the
    /// stored stacks and in the report, so the stats line, [`LeafShare`],
    /// the unattributed table and the SVG all count it as attributed. A leaf
    /// that is missing, in a gap or outside the executable stays
    /// unattributed, and an attributed stack is untouched. The handler and
    /// trampoline addresses sit inside other functions than the leaf.
    #[cfg(feature = "profiling")]
    #[test]
    fn an_unknown_leaf_is_named_from_the_symbol_table() {
        use crate::profiling_symtab::tests::{EXE, image, maps, runtime};
        use crate::profiling_symtab::{ElfSymbols, name_at_runtime};

        const BLAKE3: &str = "blake3_compress_in_place_avx512";
        let syms = ElfSymbols::from_image(&image()).expect("synthetic image");
        let maps = maps();
        let mut lookups = Vec::new();
        let mut lookup = |addr: u64| {
            lookups.push(addr);
            name_at_runtime(&maps, EXE, &syms, addr).map(str::to_string)
        };
        let handler = runtime(0x40_1210);
        let trampoline = runtime(0x40_1110);
        let in_blake3 = runtime(0x40_1650);
        let in_gap = runtime(0x40_1180);
        let in_library = 0x7f12_0000_0100;
        // Captured as pprof does for code with no unwind entry: handler,
        // trampoline, interrupted frame; only the last resolves, to
        // `Unknown`.
        let input = vec![
            captured(&["ravel::work", "main"], vec![1, 2, 3, 4], 0, &[2, 3], 900),
            captured(
                &["Unknown"],
                vec![handler, trampoline, in_blake3],
                0,
                &[2],
                30,
            ),
            captured(&["Unknown"], vec![handler, trampoline], 0, &[], 5),
            captured(&["Unknown"], vec![handler, trampoline, in_gap], 0, &[2], 4),
            captured(
                &["Unknown"],
                vec![handler, trampoline, in_library],
                0,
                &[2],
                3,
            ),
            captured(
                &["ravel::hash"],
                vec![handler, trampoline, in_blake3],
                0,
                &[2],
                58,
            ),
        ];

        let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
        let svg =
            std::env::temp_dir().join(format!("ravel-bench-named-leaf-{}.svg", std::process::id()));
        let tsv = svg.with_extension("tsv");
        let session = ProfileSession::to_path_with_hz("named-leaf", svg.clone(), 97);
        let active = session.active.expect("active session");
        let mut report = imp::snapshot(active.guard)
            .map(|unresolved| imp::resolve(&unresolved, |_| false, &mut |_| None).report)
            .expect("snapshot");
        report.data.clear();

        let collected = imp::collect(report, input, |_| false, &mut lookup);
        assert_eq!(
            lookups,
            vec![in_blake3, in_gap, in_library],
            "only unattributed stacks with a leaf are looked up"
        );
        let leaves: Vec<(Vec<Vec<String>>, Option<u64>, bool)> = collected
            .stacks
            .iter()
            .map(|s| (s.frames.clone(), s.leaf_addr, s.leaf_named))
            .collect();
        assert_eq!(
            leaves,
            vec![
                (frames(&[&["ravel::work"], &["main"]]), None, false),
                (frames(&[&[BLAKE3]]), Some(in_blake3), true),
                (frames(&[&["Unknown"]]), None, false),
                (frames(&[&["Unknown"]]), Some(in_gap), false),
                (frames(&[&["Unknown"]]), Some(in_library), false),
                (frames(&[&["ravel::hash"]]), None, false),
            ]
        );
        let named_in_report: Vec<isize> = collected
            .report
            .data
            .iter()
            .filter(|(f, _)| f.frames.iter().flatten().any(|s| s.name() == BLAKE3))
            .map(|(_, c)| *c)
            .collect();
        assert_eq!(named_in_report, vec![30], "the report holds the name");

        let meta = imp::Meta {
            path: svg.clone(),
            label: "named-leaf".to_string(),
            enforce: true,
            hz: 97,
            table: Some(tsv.clone()),
        };
        let mut out = Vec::new();
        let mut exits = Vec::new();
        let (report, written, stats) = imp::finish_collected(
            meta,
            collected,
            1_000_000_000,
            1_000_000_000,
            &mut out,
            &mut |code| exits.push(code),
        )
        .expect("finished");
        let text = String::from_utf8(out).expect("utf-8");
        let table = std::fs::read_to_string(&tsv).expect("table written");
        let svg_text = std::fs::read_to_string(&svg).expect("svg written");
        let _ = std::fs::remove_file(&tsv);
        let _ = std::fs::remove_file(&svg);

        // 42 of 1000 unattributed before naming would refuse at 4.2%; 12
        // after naming passes.
        assert_eq!(exits, Vec::<i32>::new(), "{text}");
        assert_eq!(written, Some(svg));
        assert!(svg_text.contains(BLAKE3), "the SVG shows the name");
        let line = text
            .lines()
            .find_map(|l| l.strip_prefix("profiling-stats: "))
            .expect("stats line");
        let v: serde_json::Value = serde_json::from_str(line).expect("json");
        assert_eq!(v["samples"], 1_000, "{line}");
        assert_eq!(v["unattributed"], 12, "{line}");
        assert_eq!(v["leaf_named"], 30, "{line}");
        assert_eq!(v["refused"], false, "{line}");
        assert_eq!(
            (stats.samples, stats.unattributed, stats.leaf_named),
            (1_000, 12, 30)
        );
        let leaf = leaf_share(imp::report_samples(&report), |n| n == BLAKE3);
        assert_eq!(
            (leaf.total, leaf.unattributed, leaf.matched),
            (1_000, 12, 30),
            "LeafShare agrees with the stats line"
        );
        assert_eq!(table.lines().last(), Some("total\t12"), "{table}");
        assert!(
            !table.contains(&format!("{in_blake3:#x}")),
            "a named leaf has no table row: {table}"
        );
    }
}

#[cfg(all(test, target_arch = "x86_64"))]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod frame_pointer_tests {
    use super::{
        FP_PROLOGUE_X86_64, FP_SCAN_CHUNK_BYTES, MIN_FP_PROLOGUES, check_fp_prologue_count,
        count_exe_fp_prologues, count_fp_prologues, count_fp_prologues_streamed,
        elf64_executable_ranges,
    };

    /// The floor is pinned so lowering it is a deliberate edit that fails this
    /// test (issue #884, deliverable 3). It is derived from measurement: 9,739
    /// prologues in a `cargo profile-build --bin ingest_bench` binary against
    /// 1,519 in the same bin built without the flag, so the floor sits at about
    /// half the frame-pointer figure and above three times the other. See
    /// `MIN_FP_PROLOGUES`.
    #[test]
    fn floor_is_pinned() {
        assert_eq!(MIN_FP_PROLOGUES, 4_800);
        // Both measured builds must land on the correct side of this floor,
        // which is the whole point of not writing `> 0`.
        assert!(check_fp_prologue_count(1_519).is_err(), "no-flag build");
        assert!(check_fp_prologue_count(9_739).is_ok(), "ingest_bench, flag");
        assert!(
            check_fp_prologue_count(12_712).is_ok(),
            "query_latency_bench, flag"
        );
    }

    /// A buffer holding exactly N non-overlapping prologues counts as N, and
    /// bytes that are not the pattern are not counted.
    #[test]
    fn counts_exact_prologues() {
        let mut image = Vec::new();
        for _ in 0..5 {
            image.extend_from_slice(&FP_PROLOGUE_X86_64);
            // Filler that is not the prologue between occurrences.
            image.extend_from_slice(&[0x90, 0x90, 0x90]);
        }
        assert_eq!(count_fp_prologues(&image), 5);
        assert_eq!(count_fp_prologues(&[0x90; 64]), 0);
        assert_eq!(count_fp_prologues(&[]), 0);
    }

    /// Build a fixture of `len` filler bytes with a prologue planted at each
    /// offset in `at`.
    fn fixture_with_prologues_at(len: usize, at: &[usize]) -> Vec<u8> {
        let mut image = vec![0x90u8; len];
        for &offset in at {
            image[offset..offset + FP_PROLOGUE_X86_64.len()].copy_from_slice(&FP_PROLOGUE_X86_64);
        }
        image
    }

    /// The streamed scan counts a known byte string exactly, including a
    /// prologue that straddles a chunk boundary. A carry-over of fewer than 3
    /// bytes (or none) misses the straddling one and this fails; the whole-slice
    /// count is the oracle it must agree with.
    #[test]
    fn streamed_scan_counts_across_chunk_boundaries() {
        let chunk = 16usize;
        // Offsets: one wholly inside chunk 0, one straddling the 0/1 boundary
        // (starts at 14, ends at 17), one wholly inside chunk 2, one straddling
        // the 2/3 boundary by a single byte (starts at 47, ends at 50).
        let at = [4usize, 14, 34, 47];
        let image = fixture_with_prologues_at(64, &at);

        assert_eq!(count_fp_prologues(&image), at.len(), "whole-slice oracle");
        assert_eq!(
            count_fp_prologues_streamed(image.as_slice(), image.len() as u64, chunk)
                .expect("streamed scan over an in-memory fixture"),
            at.len(),
            "streamed scan must agree with the whole-slice count"
        );

        // Also at a chunk size of exactly the pattern length, where every
        // boundary is a potential straddle, and at the production chunk size,
        // where none is.
        for chunk in [4usize, FP_SCAN_CHUNK_BYTES] {
            assert_eq!(
                count_fp_prologues_streamed(image.as_slice(), image.len() as u64, chunk)
                    .expect("streamed scan"),
                at.len(),
                "chunk size {chunk} must not change the count"
            );
        }

        // A prologue that begins inside the scanned range but ends past it is
        // NOT counted: only whole occurrences inside the range count. The
        // fixture is 66 bytes with a prologue at 62; the scan is told 64.
        let straddles_the_end = fixture_with_prologues_at(66, &[62]);
        assert_eq!(count_fp_prologues(&straddles_the_end[..64]), 0, "oracle");
        assert_eq!(
            count_fp_prologues_streamed(straddles_the_end.as_slice(), 64, chunk)
                .expect("streamed scan"),
            0
        );
    }

    /// The plausibility floor separates a frame-pointer build from an
    /// omit-frame-pointers one at the boundary specifically: exactly
    /// `MIN_FP_PROLOGUES` passes, one fewer fails and reports the count it saw.
    #[test]
    fn boundary_at_the_floor() {
        // Exactly at the floor -> pass, returns the count.
        assert_eq!(
            check_fp_prologue_count(MIN_FP_PROLOGUES).expect("at the floor passes"),
            MIN_FP_PROLOGUES
        );

        // One below the floor -> fail, and the message reports the shortfall
        // and the fix.
        let err =
            check_fp_prologue_count(MIN_FP_PROLOGUES - 1).expect_err("below the floor must fail");
        assert!(
            err.contains(&format!("only {} x86-64", MIN_FP_PROLOGUES - 1)),
            "message must report the count it saw, got: {err}"
        );
        assert!(
            err.contains(&format!("floor {MIN_FP_PROLOGUES}")),
            "message must report the floor it violated, got: {err}"
        );
        assert!(
            err.contains("-C force-frame-pointers=yes"),
            "message must name the fix, got: {err}"
        );

        // A stripped binary (near zero prologues) fails hard.
        assert!(check_fp_prologue_count(0).is_err());
    }

    /// Minimal ELF64 LE image: a 64-byte header plus `segments` program headers,
    /// each `(p_type, p_flags, p_offset, p_filesz)`, and `body` appended after
    /// the table.
    fn elf64_image(segments: &[(u32, u32, u64, u64)], body: &[u8]) -> Vec<u8> {
        const PHENTSIZE: usize = 56;
        let phoff: u64 = 64;
        let mut image = vec![0u8; 64];
        image[..4].copy_from_slice(b"\x7fELF");
        image[4] = 2; // ELFCLASS64
        image[5] = 1; // ELFDATA2LSB
        image[0x20..0x28].copy_from_slice(&phoff.to_le_bytes());
        image[0x36..0x38].copy_from_slice(&(PHENTSIZE as u16).to_le_bytes());
        image[0x38..0x3a].copy_from_slice(&(segments.len() as u16).to_le_bytes());
        for &(p_type, p_flags, p_offset, p_filesz) in segments {
            let mut phdr = vec![0u8; PHENTSIZE];
            phdr[0..4].copy_from_slice(&p_type.to_le_bytes());
            phdr[4..8].copy_from_slice(&p_flags.to_le_bytes());
            phdr[0x08..0x10].copy_from_slice(&p_offset.to_le_bytes());
            phdr[0x20..0x28].copy_from_slice(&p_filesz.to_le_bytes());
            image.extend_from_slice(&phdr);
        }
        assert_eq!(
            image.len(),
            64 + segments.len() * PHENTSIZE,
            "phdr table must end where the body begins"
        );
        image.extend_from_slice(body);
        image
    }

    /// Only executable `PT_LOAD` segments are scanned. A non-executable load
    /// segment (rodata, where the 4-byte pattern occurs for reasons unrelated to
    /// frame pointers) must not contribute.
    #[test]
    fn only_executable_load_segments_are_scanned() {
        const PT_LOAD: u32 = 1;
        const PT_NOTE: u32 = 4;
        const PF_X: u32 = 1;
        const PF_R: u32 = 4;

        let ranges = elf64_executable_ranges(&elf64_image(
            &[
                (PT_LOAD, PF_R, 0x1000, 0x400),        // rodata: skipped
                (PT_LOAD, PF_R | PF_X, 0x2000, 0x800), // text: scanned
                (PT_NOTE, PF_X, 0x3000, 0x100),        // not PT_LOAD: skipped
                (PT_LOAD, PF_R | PF_X, 0x4000, 0),     // empty: skipped
            ],
            &[],
        ))
        .expect("parse synthetic ELF64");
        assert_eq!(ranges, vec![(0x2000, 0x800)]);
    }

    /// A non-ELF or non-ELF64 image is reported as "the check cannot run here",
    /// with a reason, not as a verdict on the binary. The live path keys the
    /// continue-unverified branch off this wording.
    #[test]
    fn non_elf_images_report_that_the_check_cannot_run() {
        // A 64-bit Mach-O header (the macOS case), long enough that the
        // too-short branch cannot be what rejects it.
        let mut macho = vec![0u8; 32];
        macho[..8].copy_from_slice(&[0xcf, 0xfa, 0xed, 0xfe, 0x07, 0x00, 0x00, 0x01]);
        let err = elf64_executable_ranges(&macho).expect_err("Mach-O is not ELF");
        assert!(err.contains("not ELF"), "got: {err}");

        let mut elf32 = elf64_image(&[], &[]);
        elf32[4] = 1; // ELFCLASS32
        let err = elf64_executable_ranges(&elf32).expect_err("ELF32 is not scanned");
        assert!(err.contains("not ELF64"), "got: {err}");

        let err = elf64_executable_ranges(&[]).expect_err("empty image");
        assert!(err.contains("too short"), "got: {err}");
    }

    /// End to end over a file on disk: the scan reads the executable segment of
    /// a synthetic ELF64 binary and counts exactly the prologues planted there,
    /// ignoring the identical bytes planted in its non-executable segment.
    #[test]
    fn counts_prologues_in_a_file_on_disk() {
        const PT_LOAD: u32 = 1;
        const PF_X: u32 = 1;
        const PF_R: u32 = 4;

        // Body layout after the header + one 56-byte phdr table entry pair:
        // rodata at offset 0x200 (len 0x100, 7 prologues, must be ignored),
        // text at offset 0x400 (len 0x200, 3 prologues, must be counted).
        let mut body = vec![0x90u8; 0x600];
        let plant = |body: &mut Vec<u8>, base: usize, offsets: &[usize]| {
            for &off in offsets {
                let at = base + off;
                body[at..at + FP_PROLOGUE_X86_64.len()].copy_from_slice(&FP_PROLOGUE_X86_64);
            }
        };
        // Body starts at file offset 0x80 (64-byte header + 2 x 56-byte phdrs =
        // 176 = 0xb0); index into `body` is file_offset - 0xb0.
        let body_base = 64 + 2 * 56;
        plant(&mut body, 0x200 - body_base, &[0, 8, 16, 24, 32, 40, 48]);
        plant(&mut body, 0x400 - body_base, &[0, 100, 0x1fc]);

        let image = elf64_image(
            &[
                (PT_LOAD, PF_R, 0x200, 0x100),
                (PT_LOAD, PF_R | PF_X, 0x400, 0x200),
            ],
            &body,
        );

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("synthetic-elf");
        std::fs::write(&path, &image).expect("write fixture binary");

        assert_eq!(
            count_exe_fp_prologues(&path).expect("scan the fixture"),
            3,
            "only the executable segment's prologues count"
        );
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod stats_tests {
    use super::*;

    fn stats(samples: u64, unattributed: u64, enforced: bool) -> SessionStats {
        SessionStats {
            label: "unit".to_string(),
            hz: 199,
            samples,
            unattributed,
            leaf_named: 0,
            // CPU and wall differ by four times so a wall-based figure fails.
            process_cpu_ns: 10_000_000_000,
            wall_ns: 40_000_000_000,
            enforced,
        }
    }

    #[test]
    fn expected_samples_use_process_cpu_not_wall() {
        let s = stats(1_400, 0, false);
        assert_eq!(s.expected_samples(), 1_990.0);
        assert_eq!(format!("{:.4}", s.samples_ratio()), "0.7035");
        let none = SessionStats {
            process_cpu_ns: 0,
            ..stats(1_400, 0, false)
        };
        assert_eq!(none.expected_samples(), 0.0);
        assert_eq!(none.samples_ratio(), 0.0);
    }

    #[test]
    fn refused_only_when_enforced_and_above_the_threshold() {
        assert!(stats(1_000, 21, true).refused());
        assert!(
            !stats(1_000, 20, true).refused(),
            "exactly 0.02 is not above"
        );
        assert!(!stats(1_000, 21, false).refused(), "not enforced");
        assert!(!stats(0, 0, true).refused());
    }

    #[test]
    fn stats_line_is_emitted_once_with_ratio_and_refusal() {
        let s = SessionStats {
            leaf_named: 7,
            ..stats(1_400, 42, true)
        };
        let line = s.to_line();
        assert!(!line.contains('\n'));
        assert_eq!(line.matches(STATS_LINE_PREFIX).count(), 1);
        let json = line
            .strip_prefix("profiling-stats: ")
            .expect("prefix and one space");
        let value: serde_json::Value = serde_json::from_str(json).expect("JSON after the prefix");
        let object = value.as_object().expect("an object");
        let keys = [
            "label",
            "hz",
            "samples",
            "process_cpu_s",
            "expected_samples",
            "samples_ratio",
            "wall_s",
            "unattributed",
            "leaf_named",
            "unattributed_share",
            "enforced",
            "refused",
        ];
        assert_eq!(object.len(), keys.len());
        for key in keys {
            assert!(object.contains_key(key), "missing {key}");
            assert_eq!(line.matches(&format!("\"{key}\":")).count(), 1, "{key}");
        }
        assert_eq!(object["label"], "unit");
        assert_eq!(object["hz"], 199);
        assert_eq!(object["samples"], 1_400);
        assert_eq!(object["process_cpu_s"], 10.0);
        assert_eq!(object["wall_s"], 40.0);
        assert_eq!(object["expected_samples"], 1_990.0);
        assert_eq!(object["unattributed"], 42);
        assert_eq!(object["leaf_named"], 7);
        assert_eq!(object["unattributed_share"], 42.0 / 1_400.0);
        assert_eq!(object["enforced"], true);
        assert_eq!(object["refused"], true);
        assert_eq!(
            format!("{:.4}", object["samples_ratio"].as_f64().unwrap()),
            "0.7035"
        );
    }

    #[cfg(feature = "profiling")]
    mod real {
        use std::cell::RefCell;
        use std::rc::Rc;
        use std::time::{Duration, Instant};

        use super::super::tests::PROFILER;
        use super::super::*;
        use crate::profiling_modules::{
            CLASS_EXE, CLASS_NO_LEAF, RawSample, classify_module, locate, parse_maps,
        };

        #[inline(never)]
        fn spin(iterations: u64) -> u64 {
            let mut acc: u64 = 1;
            let mut i: u64 = 0;
            while i < iterations {
                acc = (acc ^ i) % 1_000_000_007 * 31;
                i += 1;
            }
            acc
        }

        fn tmp(name: &str) -> std::path::PathBuf {
            std::env::temp_dir().join(format!("ravel-bench-{name}-{}", std::process::id()))
        }

        /// Burns CPU on the calling thread for `wall` in a function of this
        /// executable whose inner loop calls nothing, not even a range
        /// iterator, which an unoptimised build would leave out of line.
        #[inline(never)]
        fn spin_for(wall: Duration) -> u64 {
            let start = Instant::now();
            let mut acc: u64 = 1;
            while start.elapsed() < wall {
                let mut i: u64 = 0;
                while i < 100_000 {
                    acc = (acc ^ i) % 1_000_000_007 * 31;
                    i += 1;
                }
                acc = std::hint::black_box(acc);
            }
            acc
        }

        #[test]
        fn real_sampler_stats_match_the_report() {
            let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
            let svg = tmp("stats.svg");
            // 97 Hz, below the scheduler tick rate that caps delivery; see
            // the tick limit in PROFILING.md, "Reading the stats line".
            let session = ProfileSession::to_path_with_hz("stats-test", svg.clone(), 97);
            std::hint::black_box(spin_for(Duration::from_millis(1_500)));
            let (report, _, stats) = session.finish_report().expect("active session");
            let _ = std::fs::remove_file(&svg);
            let summed: u64 = imp::report_samples(&report).map(|(_, c)| c).sum();
            assert_eq!(stats.samples, summed);
            assert!(stats.samples > 0);
            assert!(stats.process_cpu_ns > 0);
            assert!(stats.wall_ns > 0);
            assert_eq!(stats.hz, 97);
            let ratio = stats.samples_ratio();
            assert!(
                (0.5..=1.2).contains(&ratio),
                "ITIMER_PROF samples track process CPU: {}",
                stats.to_line()
            );
            assert!(!stats.enforced);
            eprintln!("{}", stats.to_line());
        }

        /// The leaf address the table uses is the interrupted instruction, as
        /// a runtime address: for a busy loop, the leaves of at least 90% of
        /// all samples, attributed or not, sit in the executable's own
        /// mappings and resolve to `spin_for` itself. `spin_for` is
        /// `#[inline(never)]`, and its address range is bounded by symbol
        /// resolution: the leaf frame alone, resolved by pprof the way the
        /// table's leaf search resolves it, must name `spin_for` in its
        /// inline chain. The handler frame, or `spin_for`'s caller, would
        /// resolve to another function.
        #[test]
        fn leaf_addresses_of_a_busy_loop_land_in_spin_for() {
            let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
            let svg = tmp("leaf-addr.svg");
            let session = ProfileSession::to_path_with_hz("leaf-addr-test", svg, 997);
            std::hint::black_box(spin_for(Duration::from_millis(1_500)));
            let active = session.active.expect("active session");
            let unresolved = imp::snapshot(active.guard).expect("snapshot");
            let collected = imp::resolve(&unresolved, |_| true, &mut |_| None);
            let maps = std::fs::read_to_string("/proc/self/maps").expect("maps");
            let entries = parse_maps(&maps).expect("parse maps");
            let exe = std::env::current_exe()
                .expect("current exe")
                .display()
                .to_string();
            let mut total: u64 = 0;
            let mut in_exe: u64 = 0;
            let mut in_spin_for: u64 = 0;
            assert_eq!(unresolved.data.len(), collected.stacks.len());
            for ((key, _), stack) in unresolved.data.iter().zip(&collected.stacks) {
                total += stack.count;
                let Some(addr) = stack.leaf_addr else {
                    continue;
                };
                let class = locate(&entries, addr).map(|l| classify_module(&l.path, &exe));
                if class == Some(CLASS_EXE) {
                    in_exe += stack.count;
                }
                let Some(i) = key
                    .frames
                    .iter()
                    .position(|f| f.ip() as usize as u64 == addr)
                else {
                    continue;
                };
                let mut probe = key.clone();
                probe.frames.clear();
                probe.frames.push(key.frames[i].clone());
                let names_spin_for = pprof::Frames::from(probe)
                    .frames
                    .iter()
                    .flatten()
                    .any(|symbol| symbol.name().split("::").any(|part| part == "spin_for"));
                if names_spin_for {
                    in_spin_for += stack.count;
                }
            }
            // 1.5 s of one busy thread gives about 150 samples even where the
            // scheduler tick caps the rate at 100 Hz.
            assert!(total >= 100, "too few samples to judge: {total}");
            assert!(
                in_exe * 10 >= total * 9,
                "{in_exe} of {total} sample leaves located in {exe}"
            );
            assert!(
                in_spin_for * 10 >= total * 9,
                "{in_spin_for} of {total} sample leaves resolve to spin_for"
            );
        }

        /// Hashes 64-byte inputs with `blake3`, whose x86-64 compression
        /// runs in hand-written assembly with no unwind entries on a host
        /// with AVX-512 or AVX2. Every stack named from the symbol table
        /// names the executable's own symbol for its leaf, and attributed and
        /// unattributed samples add up to the total (named samples are part
        /// of the attributed ones). Whether
        /// any stack is named depends on the host's CPU, so that is printed,
        /// not asserted.
        #[test]
        fn named_leaves_of_a_real_profile_come_from_the_executable() {
            let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
            let symbols = crate::profiling_symtab::ExeSymbols::load().expect("exe symbols");
            let svg = tmp("blake3.svg");
            let session = ProfileSession::to_path_with_hz("blake3-test", svg.clone(), 97);
            let start = Instant::now();
            let mut input = [0u8; 64];
            let mut hashes: u64 = 0;
            while start.elapsed() < Duration::from_millis(2_000) {
                for _ in 0..1_000 {
                    let out = blake3::hash(std::hint::black_box(&input));
                    input[..32].copy_from_slice(out.as_bytes());
                    hashes += 1;
                }
            }
            let active = session.active.expect("active session");
            let unresolved = imp::snapshot(active.guard).expect("snapshot");
            let collected = imp::resolve(&unresolved, |_| false, &mut |addr| {
                symbols.name_at(addr).map(str::to_string)
            });
            let maps = parse_maps(&std::fs::read_to_string("/proc/self/maps").expect("maps"))
                .expect("parse maps");
            let mut named: u64 = 0;
            let mut attributed: u64 = 0;
            let mut names = std::collections::BTreeSet::new();
            for stack in &collected.stacks {
                let (unattributed, _) =
                    crate::profiling_modules::unattributed_kept_depth(&stack.frames);
                if !unattributed {
                    attributed += stack.count;
                }
                if !stack.leaf_named {
                    continue;
                }
                named += stack.count;
                assert!(!unattributed, "a named stack is attributed: {stack:?}");
                let addr = stack.leaf_addr.expect("a named stack has a leaf");
                let module = locate(&maps, addr).map(|l| l.path);
                assert_eq!(module.as_deref(), Some(symbols.exe()), "{stack:?}");
                let name = symbols.name_at(addr).expect("the leaf has a symbol");
                names.insert(name.to_string());
                let shown = pprof::Symbol {
                    name: Some(name.as_bytes().to_vec()),
                    addr: None,
                    lineno: None,
                    filename: None,
                }
                .name();
                assert!(
                    stack.frames.iter().any(|f| f == &vec![shown.clone()]),
                    "{shown} in {stack:?}"
                );
            }
            let mut out = Vec::new();
            let (_, _, stats) = imp::finish_collected(
                meta("blake3-test", &svg, false),
                collected,
                1_000_000_000,
                1_000_000_000,
                &mut out,
                &mut |code| panic!("exit {code}"),
            )
            .expect("finished");
            let _ = std::fs::remove_file(&svg);
            assert_eq!(stats.leaf_named, named);
            assert_eq!(stats.unattributed + attributed, stats.samples);
            // Nothing is asserted about how many samples arrive: a starved
            // runner can deliver few or none, and the invariants above hold
            // for any count.
            eprintln!(
                "blake3 profile: {hashes} hashes, {} samples, {named} named ({names:?}), {} unattributed, {} symbols in {}",
                stats.samples,
                stats.unattributed,
                symbols.symbols().len(),
                symbols.exe()
            );
        }

        /// A writer that appends to a log shared with the exit hook.
        struct Log(Rc<RefCell<String>>);

        impl std::io::Write for Log {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.borrow_mut().push_str(&String::from_utf8_lossy(buf));
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        fn stack(frames: &[&str], count: u64, leaf_addr: Option<u64>) -> RawSample {
            RawSample {
                thread: "t".to_string(),
                frames: frames.iter().map(|f| vec![f.to_string()]).collect(),
                frames_unwound: frames.len() + 3,
                leaf_addr,
                leaf_named: false,
                count,
            }
        }

        /// 100 samples, `unattributed` of them on a stack with no application
        /// frame.
        fn stacks(unattributed: u64) -> Vec<RawSample> {
            vec![
                stack(&["ravel::work", "main"], 100 - unattributed, None),
                stack(&["Unknown"], unattributed, None),
            ]
        }

        /// A snapshot holding `stacks`, with a report from a real sampler
        /// for the SVG step.
        fn collected_with(stacks: Vec<RawSample>) -> imp::Collected {
            let session = ProfileSession::to_path_with_hz("snapshot", tmp("unused.svg"), 97);
            let active = session.active.expect("active session");
            let unresolved = imp::snapshot(active.guard).expect("snapshot");
            let mut collected = imp::resolve(&unresolved, |_| false, &mut |_| None);
            collected.stacks = stacks;
            collected
        }

        fn meta(label: &str, svg: &std::path::Path, enforce: bool) -> imp::Meta {
            imp::Meta {
                path: svg.to_path_buf(),
                label: label.to_string(),
                enforce,
                hz: 97,
                table: None,
            }
        }

        fn stats_lines(text: &str) -> usize {
            text.lines()
                .filter(|l| l.starts_with(STATS_LINE_PREFIX))
                .count()
        }

        #[test]
        fn stats_line_is_written_once_per_finished_session() {
            let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
            for (enforce, unattributed) in [(false, 0), (false, 50), (true, 0), (true, 50)] {
                let svg = tmp(&format!("once-{enforce}-{unattributed}.svg"));
                let mut out = Vec::new();
                let mut exits = 0;
                let got = imp::finish_collected(
                    meta("once", &svg, enforce),
                    collected_with(stacks(unattributed)),
                    1_000_000_000,
                    1_000_000_000,
                    &mut out,
                    &mut |_| exits += 1,
                );
                let _ = std::fs::remove_file(&svg);
                let text = String::from_utf8(out).expect("utf-8");
                assert_eq!(stats_lines(&text), 1, "enforce {enforce}: {text}");
                assert_eq!(exits, u32::from(enforce && unattributed > 2), "{text}");
                let (_, _, stats) = got.expect("finished");
                assert_eq!((stats.samples, stats.unattributed), (100, unattributed));
            }
            // The real path, from the sampler through the snapshot.
            let svg = tmp("once-real.svg");
            let session = ProfileSession::to_path_with_hz("once-real", svg.clone(), 97);
            std::hint::black_box(spin_for(Duration::from_millis(200)));
            let mut out = Vec::new();
            let got = session.finish_report_to(&mut out, &mut |code| panic!("exit {code}"));
            let _ = std::fs::remove_file(&svg);
            assert!(got.is_some());
            let text = String::from_utf8(out).expect("utf-8");
            assert_eq!(stats_lines(&text), 1, "{text}");
        }

        #[test]
        fn enforced_refusal_writes_the_stats_line_before_exit_and_svg() {
            let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
            let svg = tmp("refused.svg");
            let _ = std::fs::remove_file(&svg);
            let log = Rc::new(RefCell::new(String::new()));
            let mut out = Log(Rc::clone(&log));
            let exit_log = Rc::clone(&log);
            let mut codes = Vec::new();
            let got = imp::finish_collected(
                meta("refused", &svg, true),
                collected_with(stacks(3)),
                1_000_000_000,
                1_000_000_000,
                &mut out,
                &mut |code| {
                    codes.push(code);
                    exit_log.borrow_mut().push_str("<exit>\n");
                },
            );
            let text = log.borrow().clone();
            assert_eq!(codes, vec![1], "{text}");
            let stats_at = text.find(STATS_LINE_PREFIX).expect("stats line");
            let exit_at = text.find("<exit>").expect("exit hook called");
            assert!(stats_at < exit_at, "{text}");
            assert_eq!(stats_lines(&text), 1, "{text}");
            assert!(!text.contains("flamegraph"), "{text}");
            assert!(!svg.exists(), "no SVG after a refusal");
            let (_, written, stats) = got.expect("finished");
            assert_eq!(written, None);
            assert!(stats.refused());
            assert_eq!(stats.unattributed_share(), 0.03);
        }

        /// The readings `finish_report_to` passes on, injected: process CPU of
        /// four busy threads, four times wall time. The printed expected count
        /// is `hz` times the CPU seconds, and wall time does not enter it.
        #[test]
        fn expected_samples_follow_injected_process_cpu_not_wall() {
            let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
            let cpu_ns: u64 = 2_000_000_000;
            let mut expected = Vec::new();
            for wall_ns in [cpu_ns / 4, cpu_ns / 8] {
                let svg = tmp(&format!("cpu-{wall_ns}.svg"));
                let mut out = Vec::new();
                let got = imp::finish_collected(
                    meta("cpu", &svg, false),
                    collected_with(stacks(0)),
                    cpu_ns,
                    wall_ns,
                    &mut out,
                    &mut |code| panic!("exit {code}"),
                );
                let _ = std::fs::remove_file(&svg);
                let text = String::from_utf8(out).expect("utf-8");
                let (_, _, stats) = got.expect("finished");
                assert_eq!((stats.process_cpu_ns, stats.wall_ns), (cpu_ns, wall_ns));
                assert_eq!(stats.expected_samples(), 97.0 * 2.0, "{text}");
                let line = text
                    .lines()
                    .find_map(|l| l.strip_prefix("profiling-stats: "))
                    .expect("stats line");
                let v: serde_json::Value = serde_json::from_str(line).expect("json");
                assert_eq!(v["process_cpu_s"].as_f64(), Some(2.0), "{line}");
                assert_eq!(v["wall_s"].as_f64(), Some(wall_ns as f64 / 1e9), "{line}");
                assert_eq!(v["expected_samples"].as_f64(), Some(194.0), "{line}");
                assert_eq!(v["samples_ratio"].as_f64(), Some(100.0 / 194.0), "{line}");
                expected.push(stats.expected_samples().to_bits());
            }
            assert_eq!(
                expected[0], expected[1],
                "wall time changed the expected count"
            );
        }

        /// The table writer, fed stacks that hold unattributed ones, writes a
        /// row per unattributed shape and a footer equal to their count.
        #[test]
        fn table_writer_footer_equals_the_unattributed_rows() {
            let tsv = tmp("writer.tsv");
            let exe_addr = spin_for as fn(Duration) -> u64 as usize as u64;
            let input = vec![
                stack(&["ravel::work"], 50, Some(exe_addr)),
                stack(&["Unknown"], 3, Some(exe_addr)),
                stack(&[], 4, None),
            ];
            let mut out = Vec::new();
            imp::write_unattributed_table(&input, &tsv, 7, &mut out);
            let text = std::fs::read_to_string(&tsv).expect("table written");
            let _ = std::fs::remove_file(&tsv);
            let msgs = String::from_utf8(out).expect("utf-8");
            assert!(!msgs.contains("differs"), "{msgs}");
            assert!(msgs.contains("by module class: no_leaf=4 exe=3"), "{msgs}");
            let lines: Vec<&str> = text.lines().collect();
            assert_eq!(lines.len(), 1 + 2 + 1, "{text}");
            assert_eq!(lines[0], crate::profiling_modules::TSV_HEADER);
            let rows: Vec<Vec<&str>> = lines[1..3]
                .iter()
                .map(|l| l.split('\t').collect())
                .collect();
            assert_eq!(rows[0][0], "4");
            assert_eq!(rows[0][4], "none");
            assert_eq!(rows[0][5], CLASS_NO_LEAF);
            assert_eq!(rows[1][0], "3");
            assert_eq!(rows[1][4], format!("{exe_addr:#x}"));
            assert_eq!(rows[1][5], CLASS_EXE);
            assert_eq!(lines[3], "total\t7");
        }

        #[test]
        fn finish_with_stats_returns_the_printed_stats() {
            let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
            let svg = tmp("stats2.svg");
            let session = ProfileSession::to_path_with_hz("stats-test-2", svg.clone(), 199);
            std::hint::black_box(spin(std::hint::black_box(100_000_000)));
            let stats = session.finish_with_stats().expect("active session");
            let _ = std::fs::remove_file(&svg);
            assert_eq!(stats.label, "stats-test-2");
            assert_eq!(stats.hz, 199);
            assert!(stats.samples > 0);
            assert!(stats.process_cpu_ns > 0);
        }

        #[test]
        fn table_footer_total_equals_unattributed() {
            let _turn = PROFILER.lock().unwrap_or_else(|e| e.into_inner());
            let svg = tmp("table.svg");
            let tsv = tmp("table.tsv");
            let session = imp::ProfileSession::build(
                "table-test",
                svg.clone(),
                false,
                997,
                Some(tsv.clone()),
            );
            std::hint::black_box(spin(std::hint::black_box(200_000_000)));
            let stats = session.finish_with_stats().expect("active session");
            let text = std::fs::read_to_string(&tsv).expect("table written");
            let _ = std::fs::remove_file(&svg);
            let _ = std::fs::remove_file(&tsv);
            let mut lines = text.lines();
            assert_eq!(lines.next(), Some(crate::profiling_modules::TSV_HEADER));
            let footer = text.lines().last().expect("footer");
            assert_eq!(footer, format!("total\t{}", stats.unattributed));
            let row_sum: u64 = text
                .lines()
                .skip(1)
                .filter(|l| !l.starts_with("total\t"))
                .map(|l| l.split('\t').next().unwrap().parse::<u64>().unwrap())
                .sum();
            assert_eq!(row_sum, stats.unattributed);
        }
    }
}
