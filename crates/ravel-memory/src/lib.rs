//! Process-wide memory accountant (ADR-1170 decision 1).
//!
//! This crate exposes two shapes over one counter. `MemoryBudget`'s
//! `try_reserve`/`reserve_unchecked`/`release` methods are direct counter
//! operations for a caller that manages its own lifetime (ravel-sql).
//! `MemoryBudget::reserve` returns a `Reservation`, an RAII guard that
//! releases its size on drop, for a caller that wants the accounting tied
//! to a value's lifetime (ravel-query). Ownership rule: whoever holds the
//! buffer holds the guard, so a `Reservation` is constructed from an
//! `Arc<MemoryBudget>` and travels with the buffer it accounts for across
//! threads and tasks, rather than borrowing the budget for a scope.
//!
//! `MemoryBudget` bounds the sum of allocations that were explicitly
//! reserved through it. It is not an RSS ceiling: memory never routed
//! through a `try_reserve`/`reserve`/`reserve_unchecked` call is invisible
//! to it (ADR-1170 constraint 4).
//!
//! Each budget also carries a memory gate (ADR-2633, as amended for issue
//! #2806): a flag that, while closed, makes every `try_reserve` of more than
//! zero bytes refuse with [`ExhaustionCause::HostMemory`], whatever the
//! ledger holds. See [`MemoryBudget::set_host_memory_gate`].
//!
//! A budget can carry one evictor (ADR-3326 decision 4): a callback a refused
//! `try_reserve` asks to free memory before the refusal stands. See
//! [`MemoryBudget::register_evictor`].

use std::cell::Cell;
use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, OnceLock};

/// A process-wide (or scope-wide) accounting of reserved bytes against a
/// fixed limit. All operations are lock-free and safe to call from any
/// number of threads concurrently.
pub struct MemoryBudget {
    limit: u64,
    reserved: AtomicU64,
    fetch_reserved: AtomicU64,
    handoff_overlap: AtomicU64,
    gate: ResidentGate,
    refusals: RefusalCounts,
    /// The evictor and the slack it is asked for beyond each shortfall.
    evictor: OnceLock<(Box<Evictor>, u64)>,
}

/// A pressure evictor: asked to free at least the given number of bytes held
/// on the budget, for a refusal of the given cause, it returns the bytes it
/// actually freed. It must count only bytes whose reservations it has already
/// released.
pub type Evictor = dyn Fn(u64, ExhaustionCause) -> u64 + Send + Sync;

impl fmt::Debug for MemoryBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryBudget")
            .field("limit", &self.limit)
            .field("reserved", &self.reserved)
            .field("fetch_reserved", &self.fetch_reserved)
            .field("handoff_overlap", &self.handoff_overlap)
            .field("gate", &self.gate)
            .field("refusals", &self.refusals)
            .field("evictor", &self.evictor.get().is_some())
            .finish()
    }
}

thread_local! {
    /// Set while this thread runs an evictor, so a reservation the evictor
    /// itself makes cannot call back into one.
    static EVICTING: Cell<bool> = const { Cell::new(false) };
}

/// Holds [`EVICTING`] set for its lifetime; `None` when it was already set.
struct EvictingGuard;

impl EvictingGuard {
    fn enter() -> Option<Self> {
        EVICTING.with(|flag| (!flag.replace(true)).then_some(EvictingGuard))
    }
}

impl Drop for EvictingGuard {
    fn drop(&mut self) {
        EVICTING.with(|flag| flag.set(false));
    }
}

/// The memory gate's state (ADR-2633 section 1, as amended for issues #2806
/// and #2838): whether it is open, the last host available-memory reading,
/// and the floor it was compared against.
///
/// Written only by [`MemoryBudget::set_host_memory_gate`], whose caller is
/// the server's memory-gate sampler thread (ADR-2633 task 2, issue #2730). A
/// process with the gate off never starts the sampler, so its budget stays
/// open and `try_reserve` behaves as it did before the gate.
///
/// The caller decides `open`: the sampler closes the gate only after a run
/// of consecutive readings below the floor, so a reading below the floor
/// can sit beside an open flag while that run is short. A closed flag
/// always sits beside a reading below the floor, which is what the refusal
/// path's re-check rests on.
///
/// The reading and the floor are two independent relaxed stores, so a
/// reader can see the reading of one setter call beside the floor of the
/// next. The floor is fixed for the process's life, which is what keeps the
/// pair consistent: the server resolves it once at startup and passes the
/// same value on every call.
///
/// The 128-byte alignment gives the group a block of its own, apart from
/// `reserved`: a check site's load of `open` never shares a cache line with
/// a reservation's CAS, and `set_host_memory_gate` is the only writer to
/// the line. 128 rather than 64 covers adjacent-line prefetch on x86_64 and
/// the 128-byte lines of some aarch64 cores.
#[derive(Debug)]
#[repr(align(128))]
struct ResidentGate {
    open: AtomicBool,
    available: AtomicU64,
    floor: AtomicU64,
}

/// Refusals of `try_reserve`, by cause, on a block of their own so a burst
/// of refusals does not contend with the reservation CAS or the gate flag.
#[derive(Debug)]
#[repr(align(128))]
struct RefusalCounts {
    accounted: AtomicU64,
    gate: AtomicU64,
}

impl MemoryBudget {
    /// Builds a budget that admits at most `limit` reserved bytes at a time.
    /// The memory gate starts open, with a reading and floor of 0.
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            reserved: AtomicU64::new(0),
            fetch_reserved: AtomicU64::new(0),
            handoff_overlap: AtomicU64::new(0),
            gate: ResidentGate {
                open: AtomicBool::new(true),
                available: AtomicU64::new(0),
                floor: AtomicU64::new(0),
            },
            refusals: RefusalCounts {
                accounted: AtomicU64::new(0),
                gate: AtomicU64::new(0),
            },
            evictor: OnceLock::new(),
        }
    }

    /// Registers this budget's one evictor. Returns the evictor back when one
    /// is already registered.
    ///
    /// Once registered, a `try_reserve` (and so a [`reserve`]) that its gate or
    /// ledger check would refuse first calls the evictor with the shortfall
    /// plus `slack` and checks once more; the refusal stands, and is counted,
    /// only if that second check refuses too. The slack covers reservations
    /// other threads make between the eviction and the retry. For a ledger
    /// refusal the shortfall is the bytes over `limit`, and the second check
    /// is the ordinary one. For a gate refusal it is the larger of the request
    /// plus the bytes the host reading is below the floor and the ledger's own
    /// shortfall; when the evictor freed at least that much (slack not
    /// included), the second check waives the gate (which only the sampler
    /// reopens) and applies the ledger alone.
    /// [`reserve_best_effort`] never calls the evictor, and neither does a
    /// reservation made while this thread is already running one.
    ///
    /// [`reserve`]: MemoryBudget::reserve
    /// [`reserve_best_effort`]: MemoryBudget::reserve_best_effort
    pub fn register_evictor(&self, evictor: Box<Evictor>, slack: u64) -> Result<(), Box<Evictor>> {
        self.evictor
            .set((evictor, slack))
            .map_err(|(evictor, _)| evictor)
    }

    /// Records a host available-memory reading, the floor it was compared
    /// against, and whether the gate is open. This is the gate's only
    /// writer; the server's sampler thread calls it once per sample with
    /// the final reading of that sample and its decision (ADR-2633 section
    /// 2, as amended for issues #2806 and #2838: closed once enough
    /// consecutive readings were below the floor, open again on the first
    /// reading at or above it), and a test can call it to hold the gate
    /// closed.
    ///
    /// A closed gate must come with `available < floor`: the refusal path
    /// re-reads the two figures and admits when they show the gate open,
    /// so a caller that closes on a reading at or above the floor gets no
    /// refusals. The gate is disabled by never calling this.
    pub fn set_host_memory_gate(&self, open: bool, available: u64, floor: u64) {
        self.gate.available.store(available, Ordering::Relaxed);
        self.gate.floor.store(floor, Ordering::Relaxed);
        // Release pairs with the acquire fence on the refusal path, so a
        // refusal reads each figure from this call or a later one; see the
        // `ResidentGate` doc for why the pair stays consistent.
        self.gate.open.store(open, Ordering::Release);
    }

    /// Whether the memory gate is open. A relaxed load: the check sites
    /// need the flag, not an ordering with the reading or the floor.
    pub fn gate_open(&self) -> bool {
        self.gate.open.load(Ordering::Relaxed)
    }

    /// The host available-memory reading of the last
    /// [`set_host_memory_gate`] call, 0 before the first.
    ///
    /// [`set_host_memory_gate`]: MemoryBudget::set_host_memory_gate
    pub fn gate_available(&self) -> u64 {
        self.gate.available.load(Ordering::Relaxed)
    }

    /// The floor of the last [`set_host_memory_gate`] call, 0 before the
    /// first.
    ///
    /// [`set_host_memory_gate`]: MemoryBudget::set_host_memory_gate
    pub fn gate_floor(&self) -> u64 {
        self.gate.floor.load(Ordering::Relaxed)
    }

    /// `try_reserve` calls (including those made by [`reserve`]) refused
    /// because the ledger would exceed `limit`: the
    /// [`ExhaustionCause::Accounted`] refusals. A [`reserve_best_effort`]
    /// refusal is not counted here.
    ///
    /// [`reserve`]: MemoryBudget::reserve
    /// [`reserve_best_effort`]: MemoryBudget::reserve_best_effort
    pub fn accounted_refusals(&self) -> u64 {
        self.refusals.accounted.load(Ordering::Relaxed)
    }

    /// `try_reserve` calls (including those made by [`reserve`]) refused
    /// because the memory gate was closed: the
    /// [`ExhaustionCause::HostMemory`] refusals. A [`reserve_best_effort`]
    /// refusal is not counted here.
    ///
    /// [`reserve`]: MemoryBudget::reserve
    /// [`reserve_best_effort`]: MemoryBudget::reserve_best_effort
    pub fn gate_refusals(&self) -> u64 {
        self.refusals.gate.load(Ordering::Relaxed)
    }

    /// Builds a budget that never refuses a reservation for any total that
    /// fits in a `u64`. At the `u64` ceiling it refuses rather than
    /// miscounts: see [`try_reserve`]'s overflow rule.
    ///
    /// [`try_reserve`]: MemoryBudget::try_reserve
    pub fn unlimited() -> Self {
        Self::new(u64::MAX)
    }

    /// The configured limit.
    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// Bytes currently reserved.
    pub fn reserved(&self) -> u64 {
        self.reserved.load(Ordering::Acquire)
    }

    /// Bytes currently counted as handed off (see [`note_handoff`]): the
    /// summed sizes of live [`Reservation`]s on which
    /// [`Reservation::mark_handed_off`] was called, each at its full size from
    /// the mark until the reservation drops. The fetch layer marks a
    /// reservation when the bytes it covers go through a consumer with its own
    /// byte ledger (the read cache), so this is how much of `fetch_reserved()`
    /// that other ledger also counts. It is a subset of `fetch_reserved()` when
    /// no reservation is changing, never an addition to `reserved()`.
    ///
    /// [`note_handoff`]: MemoryBudget::note_handoff
    pub fn handoff_overlap(&self) -> u64 {
        self.handoff_overlap.load(Ordering::Acquire)
    }

    /// Bytes currently held by a live [`Reservation`], a subset of
    /// `reserved()`. This is the one list of who holds them:
    ///
    /// - `SegmentFetcher`, `LogSegmentFetcher` and `SpanSegmentFetcher`, through
    ///   [`reserve`];
    /// - the DDL footer reads `ravel-parquet`'s `snapshot_location` makes for
    ///   `CREATE EXTERNAL TABLE`, through [`reserve`];
    /// - `ravel-promql`'s range-query selector cache, one reservation per
    ///   cached selector read, through [`reserve_best_effort`]. Its entries are
    ///   evaluator memory rather than fetch buffers, but are counted here;
    /// - `ravel-catalog`'s snapshot-part, postings and column-statistics
    ///   decodes, through [`reserve`] (`Catalog::with_memory_budget`); a
    ///   decoded part or postings entry keeps its reservation while cached;
    /// - `ravel-server`'s on-demand fold (`fold_on_demand`), one reservation
    ///   per entry-set comparison for its entry id sets, sized from the entry
    ///   counts `HEAD` declares for the differing parts, through
    ///   [`reserve_best_effort`], held until the comparison answers;
    /// - `ravel-logseg`'s decoded column-block cache, one reservation per
    ///   admitted entry, through [`reserve_best_effort_keeping`], held while
    ///   the entry is resident or a scan still holds it. Its size is set by
    ///   `--decoded-cache-max-bytes`, not by in-flight work;
    /// - `ravel-catalog`'s commit-record and compaction-record caches, one
    ///   reservation per held entry and one per stored L0 derivation, through
    ///   [`reserve_best_effort`], held while the entry is cached. Their total
    ///   is bounded by `--catalog-record-cache-max-bytes`, except where the
    ///   per-cache floors hold entries above it (ADR-3513, the record-cache
    ///   charge amendment).
    ///
    /// `try_reserve` and `reserve_unchecked` (the raw counter API SQL's
    /// `TenantMemoryAccountant` uses exclusively) never touch this counter, so
    /// it never counts SQL execution's share.
    ///
    /// [`reserve`]: MemoryBudget::reserve
    /// [`reserve_best_effort`]: MemoryBudget::reserve_best_effort
    /// [`reserve_best_effort_keeping`]: MemoryBudget::reserve_best_effort_keeping
    pub fn fetch_reserved(&self) -> u64 {
        self.fetch_reserved.load(Ordering::Acquire)
    }

    /// Bytes reserved by everything other than the fetch layer:
    /// `reserved()` minus `fetch_reserved()`, saturating. The raw counter API
    /// is this budget's only other reserver, so this is SQL's share, without
    /// SQL needing its own counter or any change to `ravel-sql`.
    ///
    /// The two counters are separate atomics, not updated together. [`reserve`]
    /// adds to `reserved` before `fetch_reserved`, and dropping a
    /// [`Reservation`] clears `fetch_reserved` before `reserved`, so the
    /// counters never hold a state that puts this below SQL's share. They sum
    /// to the reserved total when no reservation is changing. While fetch
    /// reservations are being made or dropped, this method's two separate
    /// loads can skew a reading by the summed sizes of the reservations that
    /// changed between them, in either direction.
    ///
    /// [`reserve`]: MemoryBudget::reserve
    pub fn sql_reserved(&self) -> u64 {
        self.reserved().saturating_sub(self.fetch_reserved())
    }

    /// Reserves `n` bytes if the memory gate is open and doing so would
    /// not exceed `limit`. On success, `reserved()` grows by exactly `n`. On
    /// failure, `reserved()` does not change and exactly one of
    /// [`accounted_refusals`] and [`gate_refusals`] grows by one.
    ///
    /// Gate rule: while the gate is closed, any `n > 0` is refused with
    /// [`ExhaustionCause::HostMemory`] before the reservation CAS runs, unless
    /// the reading and floor it then loads show the gate already reopened. A
    /// zero-byte reservation is always admitted by the gate (the ledger
    /// still refuses it when it is already over `limit`).
    ///
    /// Overflow rule: a total that would not fit in a `u64` is refused
    /// with `Err`, regardless of `limit` (so `unlimited()`, whose limit is
    /// `u64::MAX`, still refuses at the ceiling instead of recording fewer
    /// bytes than it admitted).
    ///
    /// Eviction rule: with an evictor registered, either refusal first asks it
    /// to free the shortfall plus its slack and checks once more (see
    /// [`register_evictor`]).
    ///
    /// [`accounted_refusals`]: MemoryBudget::accounted_refusals
    /// [`gate_refusals`]: MemoryBudget::gate_refusals
    /// [`register_evictor`]: MemoryBudget::register_evictor
    pub fn try_reserve(&self, n: u64) -> Result<(), MemoryExhausted> {
        match self.admit(n) {
            Ok(()) => Ok(()),
            Err(refusal) => self
                .evict_and_retry(n, refusal)
                .inspect_err(|refusal| self.count_refusal(refusal)),
        }
    }

    /// The registered evictor's one chance to turn `refusal` into an
    /// admission; see [`register_evictor`] for the shortfall and the retry.
    ///
    /// [`register_evictor`]: MemoryBudget::register_evictor
    #[cold]
    #[inline(never)]
    fn evict_and_retry(&self, n: u64, refusal: MemoryExhausted) -> Result<(), MemoryExhausted> {
        let Some((evictor, slack)) = self.evictor.get() else {
            return Err(refusal);
        };
        let Some(guard) = EvictingGuard::enter() else {
            return Err(refusal);
        };
        let ledger_shortfall = refusal
            .reserved
            .checked_add(n)
            .map_or(u64::MAX, |total| total.saturating_sub(self.limit));
        let shortfall = match refusal.cause {
            ExhaustionCause::Accounted => ledger_shortfall,
            ExhaustionCause::HostMemory { available, floor } => floor
                .saturating_sub(available)
                .saturating_add(n)
                .max(ledger_shortfall),
        };
        let freed = evictor(shortfall.saturating_add(*slack), refusal.cause);
        drop(guard);
        let retried = match refusal.cause {
            ExhaustionCause::HostMemory { .. } if freed >= shortfall => self.admit_ledger(n),
            _ => self.admit(n),
        };
        if let Err(standing) = &retried {
            tracing::warn!(
                target: "ravel_memory",
                requested = n,
                freed,
                reserved = standing.reserved,
                limit = standing.limit,
                cause = standing.cause.name(),
                "reservation refused after the pressure evictor ran"
            );
        }
        retried
    }

    /// `try_reserve`'s gate and ledger checks, counting nothing: the one
    /// admission rule `try_reserve` and [`reserve_best_effort`] share.
    ///
    /// [`reserve_best_effort`]: MemoryBudget::reserve_best_effort
    fn admit(&self, n: u64) -> Result<(), MemoryExhausted> {
        if n > 0
            && !self.gate_open()
            && let Some(refusal) = self.refuse_host_memory(n)
        {
            return Err(refusal);
        }
        self.admit_ledger(n)
    }

    /// The ledger half of [`admit`]: the limit and overflow rules alone.
    ///
    /// [`admit`]: MemoryBudget::admit
    fn admit_ledger(&self, n: u64) -> Result<(), MemoryExhausted> {
        self.admit_ledger_under(n, self.limit)
    }

    /// [`admit_ledger`] against `ceiling` (at most `limit`) in place of
    /// `limit`: the check and the CAS are one step, so concurrent callers
    /// never take the ledger past `ceiling` together. A refusal still reports
    /// `limit`.
    ///
    /// [`admit_ledger`]: MemoryBudget::admit_ledger
    fn admit_ledger_under(&self, n: u64, ceiling: u64) -> Result<(), MemoryExhausted> {
        let mut current = self.reserved.load(Ordering::Acquire);
        loop {
            let next = match current.checked_add(n) {
                Some(next) if next <= ceiling => next,
                _ => {
                    return Err(MemoryExhausted {
                        requested: n,
                        reserved: current,
                        limit: self.limit,
                        cause: ExhaustionCause::Accounted,
                    });
                }
            };
            match self.reserved.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(observed) => current = observed,
            }
        }
    }

    /// Moves the refusal counter of `refusal`'s cause by one.
    fn count_refusal(&self, refusal: &MemoryExhausted) {
        let counter = match refusal.cause {
            ExhaustionCause::Accounted => &self.refusals.accounted,
            ExhaustionCause::HostMemory { .. } => &self.refusals.gate,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// The gate refusal of an `n`-byte admission, out of line so the
    /// open-gate path carries none of it. `None` when the figures read here
    /// show the gate reopened after the caller saw it closed: the caller
    /// then goes on to the ledger.
    #[cold]
    #[inline(never)]
    fn refuse_host_memory(&self, n: u64) -> Option<MemoryExhausted> {
        // Pairs with the release store in `set_host_memory_gate`: each
        // figure below is from the write that closed the gate or a later
        // one; see the `ResidentGate` doc for why the pair stays consistent.
        fence(Ordering::Acquire);
        let available = self.gate_available();
        let floor = self.gate_floor();
        if available >= floor {
            return None;
        }
        Some(MemoryExhausted {
            requested: n,
            reserved: self.reserved.load(Ordering::Relaxed),
            limit: self.limit,
            cause: ExhaustionCause::HostMemory { available, floor },
        })
    }

    /// Unconditionally reserves `n` bytes, ignoring `limit`, and returns
    /// the new total so a caller can detect a breach itself. This is the
    /// infallible-grow path: it never fails, it saturates instead of
    /// wrapping. Saturating at the `u64` ceiling here is a caller bug the
    /// counter cannot repair: a `reserve_unchecked` call that pins the
    /// counter at `u64::MAX` makes every later `try_reserve` on this
    /// budget refuse (per its overflow rule above), which is the closest
    /// this type can come to surfacing the caller's error.
    ///
    /// The memory gate does not apply here: a closed gate neither refuses
    /// nor counts this call.
    pub fn reserve_unchecked(&self, n: u64) -> u64 {
        let mut current = self.reserved.load(Ordering::Acquire);
        loop {
            let next = current.saturating_add(n);
            match self.reserved.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return next,
                Err(observed) => current = observed,
            }
        }
    }

    /// Releases `n` previously reserved bytes. Saturates at zero rather
    /// than underflowing: a release larger than what is outstanding is a
    /// caller bug, and this method does not report it as an error.
    pub fn release(&self, n: u64) {
        let mut current = self.reserved.load(Ordering::Acquire);
        loop {
            let next = current.saturating_sub(n);
            match self.reserved.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    /// Notes that `n` bytes are currently double-counted across two
    /// ledgers (the fetch-layer handoff overlap from ADR-1170). Saturating
    /// add; the semantics of when to call this belong to the fetch layer.
    pub fn note_handoff(&self, n: u64) {
        let mut current = self.handoff_overlap.load(Ordering::Acquire);
        loop {
            let next = current.saturating_add(n);
            match self.handoff_overlap.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    /// Clears `n` bytes previously noted with [`note_handoff`]. Saturating
    /// subtract.
    ///
    /// [`note_handoff`]: MemoryBudget::note_handoff
    pub fn clear_handoff(&self, n: u64) {
        let mut current = self.handoff_overlap.load(Ordering::Acquire);
        loop {
            let next = current.saturating_sub(n);
            match self.handoff_overlap.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    /// Grows `fetch_reserved` by `n`. Saturating add, mirroring
    /// `reserve_unchecked`: called only from [`reserve`] and
    /// [`reserve_best_effort`] right after `n` was admitted against `limit`,
    /// so saturation here is unreachable in practice, not a silent-miscount
    /// path.
    ///
    /// [`reserve`]: MemoryBudget::reserve
    /// [`reserve_best_effort`]: MemoryBudget::reserve_best_effort
    fn note_fetch_reserved(&self, n: u64) {
        let mut current = self.fetch_reserved.load(Ordering::Acquire);
        loop {
            let next = current.saturating_add(n);
            match self.fetch_reserved.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    /// Shrinks `fetch_reserved` by `n`. Saturating subtract, called only
    /// from [`Reservation`]'s `Drop`.
    fn clear_fetch_reserved(&self, n: u64) {
        let mut current = self.fetch_reserved.load(Ordering::Acquire);
        loop {
            let next = current.saturating_sub(n);
            match self.fetch_reserved.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    /// Reserves `n` bytes and returns a guard that releases them on drop.
    /// Takes `self` as `&Arc<Self>` so the returned [`Reservation`] owns
    /// its own `Arc` clone and can travel with the buffer it accounts for
    /// across threads and tasks, rather than being tied to a borrow scope.
    /// Also grows `fetch_reserved()` by `n` (see [`fetch_reserved`] for who
    /// holds these reservations).
    ///
    /// [`fetch_reserved`]: MemoryBudget::fetch_reserved
    pub fn reserve(self: &Arc<Self>, n: u64) -> Result<Reservation, MemoryExhausted> {
        self.try_reserve(n)?;
        Ok(self.fetch_reservation(n))
    }

    /// [`reserve`] for a caller whose refusal is not a failure: one that
    /// falls back to a path holding less memory and reports the fallback
    /// itself. It admits and refuses exactly as [`reserve`] does (the same
    /// gate rule, ledger limit and overflow rule, the same `MemoryExhausted`)
    /// and grows `fetch_reserved()` the same way, but a refusal moves neither
    /// [`accounted_refusals`] nor [`gate_refusals`]: a fallback that fails
    /// nothing does not read as a failure in those counters.
    ///
    /// [`reserve`]: MemoryBudget::reserve
    /// [`accounted_refusals`]: MemoryBudget::accounted_refusals
    /// [`gate_refusals`]: MemoryBudget::gate_refusals
    pub fn reserve_best_effort(self: &Arc<Self>, n: u64) -> Result<Reservation, MemoryExhausted> {
        self.admit(n)?;
        Ok(self.fetch_reservation(n))
    }

    /// [`reserve_best_effort`] that also keeps at least `headroom` bytes
    /// unreserved after the reservation: it admits only while the gate is
    /// open and `reserved() + n <= limit - headroom`. The headroom check and
    /// the reservation are one CAS, so concurrent callers cannot all pass a
    /// check only one of them fits. A refusal for the headroom alone is an
    /// [`ExhaustionCause::Accounted`] one whose `reserved + requested` is
    /// still within `limit`. Like [`reserve_best_effort`], it never calls the
    /// evictor and counts no refusal.
    ///
    /// [`reserve_best_effort`]: MemoryBudget::reserve_best_effort
    pub fn reserve_best_effort_keeping(
        self: &Arc<Self>,
        n: u64,
        headroom: u64,
    ) -> Result<Reservation, MemoryExhausted> {
        if n > 0
            && !self.gate_open()
            && let Some(refusal) = self.refuse_host_memory(n)
        {
            return Err(refusal);
        }
        self.admit_ledger_under(n, self.limit.saturating_sub(headroom))?;
        Ok(self.fetch_reservation(n))
    }

    /// Bytes the ledger could still admit: `limit - reserved()`, saturating
    /// at 0 when a `reserve_unchecked` caller took it past `limit`.
    pub fn unreserved(&self) -> u64 {
        self.limit.saturating_sub(self.reserved())
    }

    /// A guard over `n` bytes already admitted to the ledger, counted in
    /// `fetch_reserved()`.
    fn fetch_reservation(self: &Arc<Self>, n: u64) -> Reservation {
        self.note_fetch_reserved(n);
        Reservation {
            budget: Arc::clone(self),
            size: n,
            handed_off: false,
        }
    }
}

/// An RAII guard over a reservation made against a [`MemoryBudget`].
/// Releases exactly its size when dropped. Not `Clone`: a reservation
/// represents one exclusive claim on the budget.
#[derive(Debug)]
pub struct Reservation {
    budget: Arc<MemoryBudget>,
    size: u64,
    handed_off: bool,
}

impl Reservation {
    /// The number of bytes this guard holds reserved.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Marks this reservation's bytes as handed off to another ledger,
    /// calling [`MemoryBudget::note_handoff`] exactly once no matter how
    /// many times this is called. On drop, the corresponding
    /// `clear_handoff` runs only if this was called.
    pub fn mark_handed_off(&mut self) {
        if !self.handed_off {
            self.budget.note_handoff(self.size);
            self.handed_off = true;
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        // Innermost share first: the hand-off overlap is part of the fetch
        // share, which is part of the total, so each counter is cleared before
        // the one that contains it.
        if self.handed_off {
            self.budget.clear_handoff(self.size);
        }
        self.budget.clear_fetch_reserved(self.size);
        self.budget.release(self.size);
    }
}

/// A `try_reserve`, `reserve` or `reserve_best_effort` call was refused, for the reason `cause`
/// names. Carries no strings, keys, or tenant values by construction: only
/// figures.
///
/// `requested`, `reserved` and `limit` are filled for both causes:
/// `reserved` is the ledger's total as the refusal read it. For a
/// [`ExhaustionCause::HostMemory`] refusal they do not explain the refusal
/// (the ledger is usually far from `limit` when the gate closes); the cause
/// carries the figures that do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryExhausted {
    pub requested: u64,
    pub reserved: u64,
    pub limit: u64,
    pub cause: ExhaustionCause,
}

/// Why a reservation was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExhaustionCause {
    /// The ledger would have exceeded its limit (or overflowed a `u64`).
    Accounted,
    /// The memory gate was closed. `available` and `floor` are the gate's
    /// figures as the refusal read them: the host's available memory in
    /// bytes, and the floor it is below.
    HostMemory { available: u64, floor: u64 },
}

impl ExhaustionCause {
    /// The cause's name in log fields: `limit` or `host_gate`.
    pub fn name(&self) -> &'static str {
        match self {
            ExhaustionCause::Accounted => "limit",
            ExhaustionCause::HostMemory { .. } => "host_gate",
        }
    }
}

impl fmt::Display for MemoryExhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.cause {
            ExhaustionCause::Accounted => write!(
                f,
                "memory exhausted: requested {} bytes, {} of {} byte limit already reserved",
                self.requested, self.reserved, self.limit
            ),
            ExhaustionCause::HostMemory { available, floor } => write!(
                f,
                "memory exhausted: host available memory {available} bytes is below the \
                 {floor} byte floor (requested {})",
                self.requested
            ),
        }
    }
}

impl Error for MemoryExhausted {}

/// The bytes a decode of a `declared`-byte body (a section, frame, part,
/// postings or column-statistics object) may allocate under a decoder whose
/// ceiling is `ceiling`: the declared length itself, or 0 when it is over the
/// ceiling, since the decoder refuses an oversized one before it allocates
/// anything (ADR-1702 decision 6).
///
/// Charging the ceiling instead turns that refusal into a budget refusal
/// whenever the budget has less than the ceiling free, which reports memory
/// pressure where an oversized object was, replaces the decoder's own typed
/// error with a retryable one, and takes the caller down a different path (a
/// catalog resolve fails instead of falling back to listing) than the
/// decoder's refusal would. Charging 0 leaves the outcome to the decoder only
/// while the budget is within its limit: a budget already over it (a
/// `reserve_unchecked` caller can put it there) refuses even a 0-byte
/// reservation.
#[must_use]
pub fn decoded_charge(declared: u64, ceiling: u64) -> u64 {
    if declared > ceiling { 0 } else { declared }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn try_reserve_succeeds_up_to_limit_then_fails() {
        let budget = MemoryBudget::new(100);
        budget.try_reserve(60).expect("60 of 100 fits");
        budget.try_reserve(40).expect("100 of 100 fits exactly");
        let before = budget.reserved();
        let err = budget.try_reserve(1).expect_err("101 of 100 must not fit");
        assert_eq!(err.requested, 1);
        assert_eq!(err.reserved, 100);
        assert_eq!(err.limit, 100);
        assert_eq!(budget.reserved(), before);
    }

    #[test]
    fn try_reserve_over_limit_from_zero_fails_and_counts_nothing() {
        let budget = MemoryBudget::new(100);
        let err = budget
            .try_reserve(101)
            .expect_err("101 of 100 must not fit");
        assert_eq!(err.requested, 101);
        assert_eq!(err.reserved, 0);
        assert_eq!(err.limit, 100);
        assert_eq!(budget.reserved(), 0);
    }

    /// Discriminates the CAS loop from a fetch_add-then-rollback
    /// implementation: a losing thread must observe no change at all, not
    /// a transient over-admit that gets corrected after the fact.
    /// Replacing the CAS loop in `try_reserve` with a bare `fetch_add`
    /// followed by a check-and-subtract makes this test flaky/fail, since
    /// the losing thread's rollback runs after other threads may have
    /// already observed the bogus intermediate total.
    #[test]
    fn concurrent_try_reserve_rolls_back_losing_attempt_cleanly() {
        let budget = Arc::new(MemoryBudget::new(100));
        budget.try_reserve(60).expect("60 of 100 fits");

        let budget_b = Arc::clone(&budget);
        let b = thread::spawn(move || budget_b.try_reserve(110));
        let budget_c = Arc::clone(&budget);
        let c = thread::spawn(move || budget_c.try_reserve(40));

        let b_result = b.join().expect("thread B panicked");
        let c_result = c.join().expect("thread C panicked");

        assert!(b_result.is_err(), "60 + 110 must not fit in 100");
        assert!(c_result.is_ok(), "60 + 40 must fit in 100 exactly");
        assert_eq!(budget.reserved(), 100);
    }

    #[test]
    fn reserve_unchecked_breaches_limit_and_release_recovers() {
        let budget = MemoryBudget::new(100);
        let total = budget.reserve_unchecked(150);
        assert_eq!(total, 150);
        assert_eq!(budget.reserved(), 150);

        budget.release(100);
        assert_eq!(budget.reserved(), 50);
        budget
            .try_reserve(50)
            .expect("50 of 100 fits after release");
        assert_eq!(budget.reserved(), 100);
    }

    #[test]
    fn reservation_drop_releases_exact_size_either_order() {
        let budget = Arc::new(MemoryBudget::new(100));
        let a = budget.reserve(30).expect("30 fits");
        let b = budget.reserve(70).expect("70 fits");
        assert_eq!(budget.reserved(), 100);
        drop(a);
        assert_eq!(budget.reserved(), 70);
        drop(b);
        assert_eq!(budget.reserved(), 0);

        let a = budget.reserve(30).expect("30 fits");
        let b = budget.reserve(70).expect("70 fits");
        assert_eq!(budget.reserved(), 100);
        drop(b);
        assert_eq!(budget.reserved(), 30);
        drop(a);
        assert_eq!(budget.reserved(), 0);
    }

    #[test]
    fn concurrent_try_reserve_admits_exactly_the_limit() {
        let budget = Arc::new(MemoryBudget::new(32));
        let handles: Vec<_> = (0..64)
            .map(|_| {
                let budget = Arc::clone(&budget);
                thread::spawn(move || budget.try_reserve(1).is_ok())
            })
            .collect();
        let ok_count = handles
            .into_iter()
            .map(|h| h.join().expect("thread panicked"))
            .filter(|ok| *ok)
            .count();
        assert_eq!(ok_count, 32);
        assert_eq!(budget.reserved(), 32);
    }

    #[test]
    fn unlimited_never_fails_and_counts_exactly() {
        let budget = MemoryBudget::unlimited();
        let half = u64::MAX / 2;
        budget.try_reserve(half).expect("unlimited never fails");
        budget.try_reserve(half).expect("unlimited never fails");
        assert_eq!(budget.reserved(), u64::MAX - 1);

        // At the u64 ceiling, unlimited() refuses rather than miscounts.
        let err = budget
            .try_reserve(2)
            .expect_err("u64::MAX - 1 + 2 overflows u64 and must be refused");
        assert_eq!(err.requested, 2);
        assert_eq!(err.reserved, u64::MAX - 1);
        assert_eq!(err.limit, u64::MAX);
        assert_eq!(budget.reserved(), u64::MAX - 1);

        budget
            .try_reserve(1)
            .expect("u64::MAX - 1 + 1 fits exactly at the ceiling");
        assert_eq!(budget.reserved(), u64::MAX);
    }

    #[test]
    fn reserve_unchecked_saturates_at_ceiling() {
        let budget = MemoryBudget::new(100);
        assert_eq!(budget.reserve_unchecked(u64::MAX), u64::MAX);
        assert_eq!(budget.reserve_unchecked(1), u64::MAX);
        assert_eq!(budget.reserved(), u64::MAX);
    }

    #[test]
    fn clear_handoff_past_zero_saturates() {
        let budget = MemoryBudget::new(100);
        budget.note_handoff(5);
        budget.clear_handoff(10);
        assert_eq!(budget.handoff_overlap(), 0);
    }

    #[test]
    fn release_past_zero_saturates() {
        let budget = MemoryBudget::new(100);
        budget.try_reserve(10).expect("10 of 100 fits");
        budget.release(50);
        assert_eq!(budget.reserved(), 0);
    }

    #[test]
    fn reservation_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Reservation>();
    }

    /// `fetch_reserved()` counts only the RAII path; `try_reserve` (SQL's
    /// raw counter API) grows `reserved()` without moving it, so
    /// `sql_reserved()` isolates SQL's share even though both reservers
    /// share one `MemoryBudget`.
    #[test]
    fn fetch_reserved_counts_only_the_raii_path() {
        let budget = Arc::new(MemoryBudget::new(200));
        budget.try_reserve(50).expect("50 of 200 fits");
        assert_eq!(budget.reserved(), 50);
        assert_eq!(budget.fetch_reserved(), 0, "raw try_reserve is not fetch");
        assert_eq!(budget.sql_reserved(), 50);

        let guard = budget.reserve(30).expect("30 of 150 remaining fits");
        assert_eq!(budget.reserved(), 80);
        assert_eq!(
            budget.fetch_reserved(),
            30,
            "reserve()'s RAII path must grow fetch_reserved by exactly its size"
        );
        assert_eq!(
            budget.sql_reserved(),
            50,
            "the earlier try_reserve share must be unaffected by the new fetch reservation"
        );

        drop(guard);
        assert_eq!(budget.reserved(), 50);
        assert_eq!(
            budget.fetch_reserved(),
            0,
            "dropping the Reservation must release fetch_reserved back to 0"
        );
        assert_eq!(budget.sql_reserved(), 50);
    }

    #[test]
    fn handoff_notes_once_and_clears_on_drop() {
        let budget = Arc::new(MemoryBudget::new(100));
        let mut guard = budget.reserve(40).expect("40 fits");
        guard.mark_handed_off();
        guard.mark_handed_off();
        assert_eq!(budget.handoff_overlap(), 40);
        drop(guard);
        assert_eq!(budget.handoff_overlap(), 0);

        let guard = budget.reserve(40).expect("40 fits");
        assert_eq!(budget.handoff_overlap(), 0);
        drop(guard);
        assert_eq!(budget.handoff_overlap(), 0);
    }

    /// A closed gate refuses with the host-memory cause before the
    /// reservation CAS runs, on a ledger that has room.
    ///
    /// FLIP: move the gate check in `try_reserve` after the CAS (refusing
    /// once `compare_exchange_weak` succeeds) and `reserved()` reads 11, not
    /// 10. Make it part of the ledger's limit arm instead and
    /// `try_reserve(1)` is admitted, since 11 of 100 fits.
    #[test]
    fn a_closed_gate_refuses_with_the_host_memory_cause_and_reserves_nothing() {
        let budget = MemoryBudget::new(100);
        budget.try_reserve(10).expect("the gate starts open");
        assert!(budget.gate_open());

        budget.set_host_memory_gate(false, 300, 500);
        assert!(!budget.gate_open());
        assert_eq!(budget.gate_available(), 300);
        assert_eq!(budget.gate_floor(), 500);

        let err = budget
            .try_reserve(1)
            .expect_err("a closed gate refuses one byte");
        assert_eq!(
            err,
            MemoryExhausted {
                requested: 1,
                reserved: 10,
                limit: 100,
                cause: ExhaustionCause::HostMemory {
                    available: 300,
                    floor: 500,
                },
            }
        );
        assert_eq!(budget.reserved(), 10, "a gate refusal reserves nothing");

        budget
            .try_reserve(0)
            .expect("a zero-byte reservation passes a closed gate");
        assert_eq!(budget.reserved(), 10);
    }

    /// The setter stores the caller's decision, not one of its own: a
    /// reading below the floor written open (the sampler's short sub-floor
    /// run, issue #2838) admits, and the same reading written closed
    /// refuses.
    ///
    /// FLIP: derive the flag in `set_host_memory_gate` (`open.store(available
    /// >= floor)`) and the first `gate_open()` assertion fails.
    #[test]
    fn the_setter_stores_the_callers_decision() {
        let budget = Arc::new(MemoryBudget::new(100));
        budget.set_host_memory_gate(true, 499, 500);
        assert!(
            budget.gate_open(),
            "a sub-floor reading written open stays open"
        );
        assert_eq!(budget.gate_available(), 499);
        assert_eq!(budget.gate_floor(), 500);
        let guard = budget.reserve(1).expect("an open gate admits");
        assert_eq!(budget.reserved(), 1);
        drop(guard);

        budget.set_host_memory_gate(false, 499, 500);
        assert!(
            !budget.gate_open(),
            "the same reading written closed closes"
        );
        budget
            .reserve(1)
            .expect_err("reserve goes through the closed gate");

        budget.set_host_memory_gate(true, 1_000, 500);
        assert!(
            budget.gate_open(),
            "a reading above the floor written open reopens"
        );
        budget.try_reserve(100).expect("the whole limit fits again");
    }

    /// Each refusal kind moves its own counter by exactly one.
    ///
    /// FLIP: count both causes in one counter (`refusals.accounted` for the
    /// `HostMemory` arm of `count_refusal`) and the first
    /// `gate_refusals()` assertion reads 0, the `accounted_refusals()` one 1.
    #[test]
    fn each_refusal_kind_moves_only_its_own_counter() {
        let budget = Arc::new(MemoryBudget::new(100));
        assert_eq!(
            (budget.accounted_refusals(), budget.gate_refusals()),
            (0, 0)
        );

        budget.set_host_memory_gate(false, 4, 5);
        budget.try_reserve(1).expect_err("closed");
        assert_eq!(budget.gate_refusals(), 1);
        assert_eq!(budget.accounted_refusals(), 0);
        budget.try_reserve(0).expect("zero bytes pass the gate");
        assert_eq!(
            (budget.accounted_refusals(), budget.gate_refusals()),
            (0, 1),
            "an admitted call counts nothing"
        );

        budget.set_host_memory_gate(true, 10, 5);
        let err = budget.try_reserve(101).expect_err("101 of 100");
        assert_eq!(
            err,
            MemoryExhausted {
                requested: 101,
                reserved: 0,
                limit: 100,
                cause: ExhaustionCause::Accounted,
            },
            "an open gate leaves the accounted refusal as it was"
        );
        assert_eq!(budget.accounted_refusals(), 1);
        assert_eq!(budget.gate_refusals(), 1);

        budget
            .reserve(101)
            .expect_err("reserve refuses the same way");
        assert_eq!(
            (budget.accounted_refusals(), budget.gate_refusals()),
            (2, 1)
        );
    }

    /// `reserve_best_effort` refuses exactly where `try_reserve` does (ledger
    /// full, gate closed, overflow at `u64::MAX`), with the same error, and
    /// counts none of its refusals; `try_reserve` on the same state still
    /// counts. On success it grows `fetch_reserved()` like `reserve`.
    ///
    /// FLIP: call `try_reserve` instead of `admit` in `reserve_best_effort`
    /// and the first `(accounted_refusals(), gate_refusals())` assertion
    /// reads `(1, 0)`. Skip the gate check in it and the closed-gate
    /// `expect_err` is admitted.
    #[test]
    fn best_effort_refuses_where_try_reserve_does_and_counts_nothing() {
        let counters =
            |budget: &MemoryBudget| (budget.accounted_refusals(), budget.gate_refusals());

        let budget = Arc::new(MemoryBudget::new(100));
        let held = budget.reserve_best_effort(60).expect("60 of 100 fits");
        assert_eq!(budget.reserved(), 60);
        assert_eq!(budget.fetch_reserved(), 60, "grows the fetch share");
        let full = budget.reserve_best_effort(41).expect_err("101 of 100");
        assert_eq!(counters(&budget), (0, 0), "a full ledger counts nothing");
        assert_eq!(budget.reserved(), 60);
        assert_eq!(budget.try_reserve(41).expect_err("101 of 100"), full);
        assert_eq!(counters(&budget), (1, 0), "try_reserve still counts");
        let fits = budget.reserve_best_effort(40).expect("100 of 100 fits");
        assert_eq!(budget.fetch_reserved(), 100);
        drop((held, fits));
        assert_eq!((budget.reserved(), budget.fetch_reserved()), (0, 0));

        budget.set_host_memory_gate(false, 4, 5);
        let closed = budget
            .reserve_best_effort(1)
            .expect_err("a closed gate refuses the best-effort path too");
        assert_eq!(
            closed.cause,
            ExhaustionCause::HostMemory {
                available: 4,
                floor: 5
            }
        );
        assert_eq!(counters(&budget), (1, 0), "a closed gate counts nothing");
        assert_eq!(budget.try_reserve(1).expect_err("closed"), closed);
        assert_eq!(counters(&budget), (1, 1), "try_reserve still counts");
        drop(
            budget
                .reserve_best_effort(0)
                .expect("zero bytes pass the gate"),
        );

        let unlimited = Arc::new(MemoryBudget::unlimited());
        unlimited.try_reserve(u64::MAX - 1).expect("fits");
        let overflow = unlimited
            .reserve_best_effort(2)
            .expect_err("u64::MAX - 1 + 2 overflows u64");
        assert_eq!(overflow.cause, ExhaustionCause::Accounted);
        assert_eq!(counters(&unlimited), (0, 0), "an overflow counts nothing");
        assert_eq!(unlimited.try_reserve(2).expect_err("overflows"), overflow);
        assert_eq!(counters(&unlimited), (1, 0), "try_reserve still counts");
        let last = unlimited
            .reserve_best_effort(1)
            .expect("u64::MAX fits exactly");
        assert_eq!(unlimited.reserved(), u64::MAX);
        assert_eq!(unlimited.fetch_reserved(), 1);
        drop(last);
    }

    /// A caller that loaded the flag closed while the setter was reopening
    /// it goes on to the ledger rather than reporting a reading at or above
    /// the floor as "below" it. The flag is stored directly to hold that
    /// window open.
    #[test]
    fn a_closed_flag_with_a_reading_at_the_floor_admits_and_counts_nothing() {
        let budget = MemoryBudget::new(100);
        budget.set_host_memory_gate(true, 500, 500);
        budget.gate.open.store(false, Ordering::Relaxed);
        budget
            .try_reserve(1)
            .expect("the figures show the gate open");
        assert_eq!(budget.reserved(), 1);
        assert_eq!(
            (budget.accounted_refusals(), budget.gate_refusals()),
            (0, 0)
        );
    }

    #[test]
    fn reserve_unchecked_ignores_a_closed_gate() {
        let budget = MemoryBudget::new(100);
        budget.set_host_memory_gate(false, 4, 5);
        assert_eq!(budget.reserve_unchecked(30), 30);
        assert_eq!(budget.reserved(), 30);
        assert_eq!(
            (budget.accounted_refusals(), budget.gate_refusals()),
            (0, 0)
        );
    }

    #[test]
    fn display_names_each_cause() {
        let accounted = MemoryExhausted {
            requested: 3,
            reserved: 98,
            limit: 100,
            cause: ExhaustionCause::Accounted,
        };
        assert_eq!(
            accounted.to_string(),
            "memory exhausted: requested 3 bytes, 98 of 100 byte limit already reserved"
        );
        let host_memory = MemoryExhausted {
            requested: 3,
            reserved: 98,
            limit: 100,
            cause: ExhaustionCause::HostMemory {
                available: 300,
                floor: 500,
            },
        };
        assert_eq!(
            host_memory.to_string(),
            "memory exhausted: host available memory 300 bytes is below the 500 byte \
             floor (requested 3)"
        );
    }

    /// The gate block is 128-aligned and 128 bytes, so no other field of the
    /// budget can fall on its cache line, `reserved`'s included.
    #[test]
    fn the_gate_state_sits_on_a_block_of_its_own() {
        assert_eq!(std::mem::align_of::<ResidentGate>(), 128);
        assert_eq!(std::mem::size_of::<ResidentGate>(), 128);
        assert_eq!(std::mem::align_of::<RefusalCounts>(), 128);
        let budget = MemoryBudget::new(1);
        let base = std::ptr::from_ref(&budget).addr();
        let gate = std::ptr::from_ref(&budget.gate).addr() - base;
        let reserved = std::ptr::from_ref(&budget.reserved).addr() - base;
        assert!(
            reserved / 128 != gate / 128,
            "reserved at offset {reserved} shares the gate's block at {gate}"
        );
    }

    /// An evictor over a held reservation: each call records the bytes it was
    /// asked for, then, when `frees`, drops `held` and reports its size.
    fn evictor_over(
        held: Reservation,
        frees: bool,
        asked: Arc<std::sync::Mutex<Vec<u64>>>,
    ) -> Box<Evictor> {
        let held = std::sync::Mutex::new(Some(held));
        Box::new(move |want, _| {
            asked.lock().expect("asked").push(want);
            if !frees {
                return 0;
            }
            held.lock().expect("held").take().map_or(0, |r| r.size())
        })
    }

    /// At the limit, a refused reservation is admitted when the evictor frees
    /// enough, asked for exactly the bytes over the limit; one that frees too
    /// little leaves the refusal standing and counted; with no evictor the
    /// refusal is as before.
    ///
    /// FLIP: return `Err(refusal)` at the top of `evict_and_retry` and the
    /// first `expect` fails.
    #[test]
    fn an_evictor_turns_a_ledger_refusal_into_an_admission_only_when_it_frees_enough() {
        let budget = Arc::new(MemoryBudget::new(100));
        let held = budget.reserve(80).expect("80 of 100");
        budget.try_reserve(20).expect("100 of 100");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        assert!(
            budget
                .register_evictor(evictor_over(held, true, Arc::clone(&asked)), 0)
                .is_ok()
        );
        budget
            .try_reserve(30)
            .expect("the evictor frees 80, so 30 fits");
        assert_eq!(*asked.lock().expect("asked"), vec![30]);
        assert_eq!(budget.reserved(), 50);
        assert_eq!(budget.accounted_refusals(), 0);

        let starved = Arc::new(MemoryBudget::new(100));
        let held = starved.reserve(80).expect("80 of 100");
        starved.try_reserve(20).expect("100 of 100");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        assert!(
            starved
                .register_evictor(evictor_over(held, false, Arc::clone(&asked)), 0)
                .is_ok()
        );
        let err = starved.try_reserve(30).expect_err("nothing freed");
        assert_eq!(err.cause, ExhaustionCause::Accounted);
        assert_eq!(*asked.lock().expect("asked"), vec![30]);
        assert_eq!(starved.reserved(), 100);
        assert_eq!(starved.accounted_refusals(), 1);

        let bare = Arc::new(MemoryBudget::new(100));
        bare.try_reserve(100).expect("100 of 100");
        assert_eq!(
            bare.try_reserve(30).expect_err("no evictor"),
            MemoryExhausted {
                requested: 30,
                reserved: 100,
                limit: 100,
                cause: ExhaustionCause::Accounted,
            }
        );
        assert_eq!(bare.accounted_refusals(), 1);
    }

    /// `reserve` goes through `try_reserve`, so it reaches the evictor too.
    #[test]
    fn reserve_reaches_the_evictor() {
        let budget = Arc::new(MemoryBudget::new(100));
        let held = budget.reserve(100).expect("100 of 100");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        assert!(
            budget
                .register_evictor(evictor_over(held, true, Arc::clone(&asked)), 0)
                .is_ok()
        );
        let r = budget.reserve(40).expect("the evictor frees 100");
        assert_eq!(*asked.lock().expect("asked"), vec![40]);
        assert_eq!(budget.fetch_reserved(), 40);
        drop(r);
    }

    /// A closed gate refusal asks the evictor for the request plus the bytes
    /// the host is below its floor, and admits through the ledger alone when
    /// that much was freed; a shorter free keeps the gate refusal.
    #[test]
    fn an_evictor_turns_a_gate_refusal_into_an_admission_only_when_it_frees_enough() {
        let budget = Arc::new(MemoryBudget::new(1_000));
        let held = budget.reserve(500).expect("500 of 1000");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        assert!(
            budget
                .register_evictor(evictor_over(held, true, Arc::clone(&asked)), 0)
                .is_ok()
        );
        budget.set_host_memory_gate(false, 300, 600);
        budget
            .try_reserve(10)
            .expect("500 freed covers 300 below the floor plus 10");
        assert_eq!(*asked.lock().expect("asked"), vec![310]);
        assert_eq!(budget.reserved(), 10);
        assert_eq!(budget.gate_refusals(), 0);

        let short = Arc::new(MemoryBudget::new(1_000));
        let held = short.reserve(100).expect("100 of 1000");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        assert!(
            short
                .register_evictor(evictor_over(held, true, Arc::clone(&asked)), 0)
                .is_ok()
        );
        short.set_host_memory_gate(false, 300, 600);
        let err = short
            .try_reserve(10)
            .expect_err("100 freed is short of 310");
        assert!(matches!(err.cause, ExhaustionCause::HostMemory { .. }));
        assert_eq!(*asked.lock().expect("asked"), vec![310]);
        assert_eq!(short.reserved(), 0, "the evictor still released its 100");
        assert_eq!(short.gate_refusals(), 1);

        let bare = Arc::new(MemoryBudget::new(1_000));
        bare.set_host_memory_gate(false, 300, 600);
        bare.try_reserve(10).expect_err("no evictor, closed gate");
        assert_eq!(bare.gate_refusals(), 1);
    }

    /// `reserve_best_effort` and `reserve_best_effort_keeping` refuse without
    /// asking the evictor.
    ///
    /// FLIP: call `try_reserve` in place of `admit` in `reserve_best_effort`
    /// and `asked` is `[1]`.
    #[test]
    fn best_effort_never_calls_the_evictor() {
        let budget = Arc::new(MemoryBudget::new(100));
        let held = budget.reserve(100).expect("100 of 100");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        assert!(
            budget
                .register_evictor(evictor_over(held, true, Arc::clone(&asked)), 0)
                .is_ok()
        );
        budget
            .reserve_best_effort(1)
            .expect_err("a full ledger refuses the best-effort path");
        budget
            .reserve_best_effort_keeping(1, 0)
            .expect_err("a full ledger refuses the keeping path");
        budget.set_host_memory_gate(false, 4, 5);
        budget
            .reserve_best_effort(0)
            .expect("zero bytes pass the closed gate");
        budget
            .reserve_best_effort(1)
            .expect_err("a closed gate refuses the best-effort path");
        assert!(asked.lock().expect("asked").is_empty());
        assert_eq!(budget.reserved(), 100);
    }

    /// A reservation the evictor makes while it runs does not call back into
    /// it, and a second registration is handed back.
    #[test]
    fn the_evictor_is_not_reentered_and_registers_once() {
        let budget = Arc::new(MemoryBudget::new(10));
        budget.try_reserve(10).expect("10 of 10");
        let calls = Arc::new(AtomicU64::new(0));
        let inner = Arc::downgrade(&budget);
        let counted = Arc::clone(&calls);
        assert!(
            budget
                .register_evictor(
                    Box::new(move |_, _| {
                        counted.fetch_add(1, Ordering::Relaxed);
                        if let Some(budget) = inner.upgrade() {
                            budget.try_reserve(1).expect_err("nested: still full");
                        }
                        0
                    }),
                    0
                )
                .is_ok()
        );
        budget.try_reserve(1).expect_err("nothing freed");
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(budget.register_evictor(Box::new(|_, _| 0), 0).is_err());
    }

    /// A refused reservation asks the evictor for its shortfall plus the
    /// slack it was registered with, for a ledger refusal and a gate refusal
    /// alike; the gate is still waived on the shortfall alone.
    ///
    /// FLIP: pass `shortfall` alone to the evictor in `evict_and_retry` and
    /// `asked` is `[30]`, then `[310]`.
    #[test]
    fn a_refusal_asks_the_evictor_for_the_shortfall_plus_the_slack() {
        let budget = Arc::new(MemoryBudget::new(100));
        let held = budget.reserve(80).expect("80 of 100");
        budget.try_reserve(20).expect("100 of 100");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        assert!(
            budget
                .register_evictor(evictor_over(held, true, Arc::clone(&asked)), 25)
                .is_ok()
        );
        budget.try_reserve(30).expect("the evictor frees 80");
        assert_eq!(*asked.lock().expect("asked"), vec![30 + 25]);
        assert_eq!(budget.reserved(), 50);

        let gated = Arc::new(MemoryBudget::new(1_000));
        let held = gated.reserve(320).expect("320 of 1000");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        assert!(
            gated
                .register_evictor(evictor_over(held, true, Arc::clone(&asked)), 25)
                .is_ok()
        );
        gated.set_host_memory_gate(false, 300, 600);
        gated
            .try_reserve(10)
            .expect("320 freed covers the 310 shortfall, though not 335");
        assert_eq!(*asked.lock().expect("asked"), vec![310 + 25]);
        assert_eq!(gated.reserved(), 10);
        assert_eq!(gated.gate_refusals(), 0);
    }

    /// Holder threads keep the budget full, a reservation is refused, and the
    /// evictor releases pooled 10-byte entries until it has freed what it was
    /// asked. Before it returns, and so before the refused caller's retry, it
    /// runs another thread's `try_reserve` of 50 bytes to completion: more
    /// than the zero bytes an exact-shortfall eviction leaves over, less than
    /// the 100-byte slack. Running that reservation on a joined thread inside
    /// the evictor fixes the interleaving, so the test is deterministic. Both
    /// reservations are admitted.
    ///
    /// FLIP: pass `shortfall` alone to the evictor in `evict_and_retry` and
    /// the evictor frees 200, the other thread takes 50, and the retry is
    /// refused with 150 free: the first `expect` fails.
    #[test]
    fn a_reservation_between_eviction_and_retry_leaves_the_retry_enough() {
        const LIMIT: u64 = 1_000;
        const SLACK: u64 = 100;
        const BETWEEN: u64 = 50;
        let budget = Arc::new(MemoryBudget::new(LIMIT));
        let holders: Vec<Reservation> = (0..4)
            .map(|_| {
                let budget = Arc::clone(&budget);
                thread::spawn(move || budget.reserve(150).expect("150 per holder"))
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().expect("holder"))
            .collect();
        let pool: Vec<Reservation> = (0..40)
            .map(|_| budget.reserve(10).expect("pooled entry"))
            .collect();
        assert_eq!(budget.unreserved(), 0);

        let pool = std::sync::Mutex::new(pool);
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let between = Arc::new(std::sync::Mutex::new(Vec::new()));
        let weak = Arc::downgrade(&budget);
        let (asked_in, between_in) = (Arc::clone(&asked), Arc::clone(&between));
        assert!(
            budget
                .register_evictor(
                    Box::new(move |want, _| {
                        asked_in.lock().expect("asked").push(want);
                        let mut freed = 0;
                        let mut pool = pool.lock().expect("pool");
                        while freed < want {
                            let Some(entry) = pool.pop() else { break };
                            freed += entry.size();
                        }
                        drop(pool);
                        if let Some(budget) = weak.upgrade() {
                            let other = thread::spawn(move || budget.reserve(BETWEEN))
                                .join()
                                .expect("other thread");
                            between_in.lock().expect("between").push(other);
                        }
                        freed
                    }),
                    SLACK,
                )
                .is_ok()
        );

        let refused = budget
            .reserve(200)
            .expect("the retry finds the shortfall after the other thread's 50");
        assert_eq!(*asked.lock().expect("asked"), vec![200 + SLACK]);
        let between = std::mem::take(&mut *between.lock().expect("between"));
        assert_eq!(between.len(), 1, "one reservation ran in between");
        assert!(between[0].is_ok(), "the in-between reservation is admitted");
        assert_eq!(budget.reserved(), LIMIT - 300 + BETWEEN + 200);
        assert_eq!(budget.accounted_refusals(), 0);
        drop((refused, between, holders));
    }

    /// A budget of `limit` with `limit - free` bytes already reserved.
    fn budget_with_free(limit: u64, free: u64) -> Arc<MemoryBudget> {
        let budget = Arc::new(MemoryBudget::new(limit));
        budget.reserve_unchecked(limit - free);
        assert_eq!(budget.unreserved(), free);
        budget
    }

    /// `reserve_best_effort_keeping` refuses exactly when the reservation would
    /// leave fewer than `headroom` bytes unreserved: one byte under refuses
    /// (reporting a total still within the limit), at the headroom and one
    /// byte over admit. A closed gate refuses even with the headroom met.
    #[test]
    fn keeping_refuses_exactly_below_the_headroom() {
        const HEADROOM: u64 = 1_000;
        const N: u64 = 100;
        let under = budget_with_free(10_000, HEADROOM + N - 1);
        let err = under
            .reserve_best_effort_keeping(N, HEADROOM)
            .expect_err("one byte under the headroom");
        assert_eq!(err.cause, ExhaustionCause::Accounted);
        assert!(err.reserved + err.requested <= err.limit, "{err:?}");
        assert_eq!(under.unreserved(), HEADROOM + N - 1, "nothing reserved");
        assert_eq!(under.accounted_refusals(), 0, "best effort counts nothing");

        let at = budget_with_free(10_000, HEADROOM + N);
        let r = at
            .reserve_best_effort_keeping(N, HEADROOM)
            .expect("exactly at the headroom");
        assert_eq!(at.unreserved(), HEADROOM);
        assert_eq!(at.fetch_reserved(), N);
        drop(r);

        let over = budget_with_free(10_000, HEADROOM + N + 1);
        let _r = over
            .reserve_best_effort_keeping(N, HEADROOM)
            .expect("one byte above the headroom");
        assert_eq!(over.unreserved(), HEADROOM + 1);

        let gated = budget_with_free(10_000, 5_000);
        gated.set_host_memory_gate(false, 4, 5);
        let err = gated
            .reserve_best_effort_keeping(N, HEADROOM)
            .expect_err("closed gate");
        assert!(matches!(err.cause, ExhaustionCause::HostMemory { .. }));
    }

    /// N threads racing `reserve_best_effort_keeping` on a budget with room
    /// for one reservation above the headroom (and `n - 1` bytes to spare)
    /// admit exactly one, and the headroom holds. A check read apart from the
    /// CAS would let several pass.
    #[test]
    fn concurrent_keeping_reservations_never_eat_into_the_headroom() {
        const HEADROOM: u64 = 1 << 30;
        const N: u64 = 4_096;
        const THREADS: usize = 16;
        for _ in 0..200 {
            let budget = budget_with_free(4 << 30, HEADROOM + 2 * N - 1);
            let barrier = std::sync::Barrier::new(THREADS);
            let admitted: Vec<Reservation> = thread::scope(|s| {
                let handles: Vec<_> = (0..THREADS)
                    .map(|_| {
                        s.spawn(|| {
                            barrier.wait();
                            budget.reserve_best_effort_keeping(N, HEADROOM).ok()
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .filter_map(|h| h.join().expect("thread"))
                    .collect()
            });
            assert_eq!(admitted.len(), 1);
            assert_eq!(budget.unreserved(), HEADROOM + N - 1);
            assert!(budget.unreserved() >= HEADROOM);
        }
    }

    #[test]
    fn decoded_charge_is_the_declared_length_up_to_the_ceiling_and_zero_over_it() {
        assert_eq!(decoded_charge(4_095, 4_096), 4_095, "under the ceiling");
        assert_eq!(decoded_charge(4_096, 4_096), 4_096, "equal to the ceiling");
        assert_eq!(decoded_charge(4_097, 4_096), 0, "over the ceiling");
        assert_eq!(decoded_charge(u64::MAX, 4_096), 0, "far over the ceiling");
        assert_eq!(decoded_charge(0, 0), 0, "ceiling 0, nothing declared");
        assert_eq!(decoded_charge(1, 0), 0, "ceiling 0, one byte declared");
    }
}
