//! The default maintain scratch directory: establishing it at startup,
//! capping it, establishing a fresh one when it changes under the process,
//! and reclaiming the ones dead processes left (ADR-3853, scatter default
//! amendment).
//!
//! A process that runs the maintenance loop (`--mode maintain`, or
//! `--mode all` without `--disable-maintenance`) given neither
//! `--maintain-scratch-dir` nor `--no-maintain-scratch-dir` scratches under
//! `ravel-maintain-scratch-<pid>-<suffix>` in the system temporary directory
//! ([`crate::config::default_maintain_scratch_dir`]), the suffix 64 random
//! bits, so no other local user can create the path first. That directory is
//! shared and may be read-only or hostile, so the default is best effort
//! ([`establish_maintain_scratch`]): the process uses a directory only once
//! [`secure_default_scratch_dir`] has created it owner-only, with a create
//! that fails if anything is at the path, and holds its owner lock
//! ([`OWNER_LOCK_FILE`]); otherwise it logs one warning and runs with no
//! scratch directory. No step follows a symlink at the path's final
//! component.
//!
//! The directory's device and inode are recorded on the compactor as an
//! established root ([`ravel_maintain::EstablishedScratchRoot`]):
//! ravel-maintain does not create it, and refuses a unit when the path no
//! longer names that directory. Before each maintenance pass the process
//! reads such a refusal back and establishes a fresh directory
//! ([`DefaultScratch::recover`]).
//!
//! A restarted process names a new directory, so each restart would leave
//! the old one behind. Once its own directory is secured, the process removes
//! every sibling the default naming produced that this user owns and whose
//! owner lock it can take, whatever process id the sibling's name carries: a
//! restarted container usually runs under the id its previous run had
//! ([`sweep_stale_default_scratch_dirs`]).

use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use ravel_maintain::{EstablishedRoot, EstablishedScratchRoot, ScratchRootIdentity};
use rustix::fs::{Mode, OFlags};
use rustix::io::Errno;

use crate::config::MaintainScratchDirSource;

/// The name prefix of a default scratch directory; the process id, a dash
/// and the suffix follow.
pub const DEFAULT_SCRATCH_DIR_PREFIX: &str = "ravel-maintain-scratch-";

/// The lowercase hex digits of a default scratch directory's random suffix:
/// 64 bits.
pub const DEFAULT_SCRATCH_SUFFIX_DIGITS: usize = 16;

/// The lock file a process holds in its default scratch directory from
/// before the directory has its default name until the process exits or
/// replaces the directory. A sweep removes a sibling only while holding that
/// sibling's owner lock, so it never removes a directory a running process
/// holds.
pub const OWNER_LOCK_FILE: &str = "ravel-scratch-owner.lock";

/// What [`secure_default_scratch_dir`] appends to a default name for the
/// directory it builds before the directory has that name. No such name
/// matches [`default_scratch_dir_pid`], so a sweep never examines it.
pub const STAGING_SUFFIX: &str = ".staging";

/// How many names [`secure_default_scratch_dir`] tries before it gives up:
/// one per name that already exists, or whose directory was removed, locked
/// or moved by another process of this user before this one held it under
/// the name. The pause comes before a try that follows one of the last
/// kind.
pub const SECURE_ATTEMPTS: u32 = 8;
const SECURE_RETRY_PAUSE: std::time::Duration = std::time::Duration::from_millis(100);

/// A default scratch directory this process created and secured, with its
/// owner lock held. Dropping it releases the lock and leaves the directory in
/// place.
#[derive(Debug)]
pub struct DefaultScratchDir {
    path: PathBuf,
    identity: ScratchRootIdentity,
    _owner_lock: std::fs::File,
}

impl DefaultScratchDir {
    /// The directory.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The directory's device, inode and owner as created.
    pub fn identity(&self) -> ScratchRootIdentity {
        self.identity
    }
}

/// What a process with the default directory established holds for the life
/// of the process: the established root its compactor reads, and the owner
/// lock of the directory that root names.
#[derive(Debug)]
pub struct DefaultScratch {
    temp_dir: PathBuf,
    max_bytes: u64,
    root: Arc<EstablishedScratchRoot>,
    held: Mutex<Option<DefaultScratchDir>>,
}

/// What [`DefaultScratch::recover`] did after a unit refused the established
/// root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScratchRecovery {
    /// A fresh directory, `dir`, replaced `previous`, where a unit had found
    /// `found`.
    Reestablished {
        previous: PathBuf,
        found: String,
        dir: PathBuf,
    },
    /// No fresh directory could be established, for `reason`: the process
    /// runs without a scratch directory from here on.
    Abandoned {
        previous: PathBuf,
        found: String,
        reason: String,
    },
}

impl DefaultScratch {
    /// The directory units write under now; `None` once a fresh one could
    /// not be established.
    pub fn path(&self) -> Option<PathBuf> {
        self.root.current().map(|root| root.path)
    }

    /// The established root the compactor reads.
    pub fn root(&self) -> &Arc<EstablishedScratchRoot> {
        &self.root
    }

    /// Run before each maintenance pass. When a unit refused the established
    /// root since the last call, establish a fresh default directory under
    /// the same temporary directory by [`secure_default_scratch_dir`], make
    /// it the established root and hold its owner lock in place of the old
    /// one, logging one warning that names the old directory, what the unit
    /// found and the new directory. When that fails, the process runs without
    /// a scratch directory, with one warning naming the reason, and no later
    /// call tries again. One call establishes at most one directory, so a
    /// process establishes at most one per pass. The cap set at startup is
    /// kept. `None` when no unit refused the root.
    pub fn recover(&self, host: &ScratchHost<'_>) -> Option<ScratchRecovery> {
        let refusal = self.root.take_refusal()?;
        let previous = refusal.path;
        let found = refusal.found.to_string();
        let candidate =
            crate::config::default_maintain_scratch_dir(&self.temp_dir, host.pid, (host.suffix)());
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        match secure_default_scratch_dir(&candidate, host) {
            Ok(fresh) => {
                let dir = fresh.path().to_path_buf();
                self.root.replace(Some(EstablishedRoot {
                    path: dir.clone(),
                    identity: fresh.identity(),
                }));
                *held = Some(fresh);
                let available_bytes = (host.available_bytes)(&dir).ok();
                tracing::warn!(
                    previous = %previous.display(),
                    found = %found,
                    dir = %dir.display(),
                    max_bytes = self.max_bytes,
                    available_bytes,
                    "maintenance: the default scratch directory is no longer the directory this \
                     process created, so it established a fresh one; units that needed scratch \
                     in the pass that found it were refused under \
                     reason=\"scratch_root_changed\""
                );
                Some(ScratchRecovery::Reestablished {
                    previous,
                    found,
                    dir,
                })
            }
            Err(reason) => {
                self.root.replace(None);
                *held = None;
                tracing::warn!(
                    previous = %previous.display(),
                    found = %found,
                    reason = %reason,
                    "maintenance: the default scratch directory is no longer the directory this \
                     process created and a fresh one cannot be established, so this process \
                     runs without a scratch directory and units that need one are refused; pass \
                     --maintain-scratch-dir to give it one"
                );
                Some(ScratchRecovery::Abandoned {
                    previous,
                    found,
                    reason,
                })
            }
        }
    }
}

/// [`DefaultScratch::recover`] for this host, run on tokio's blocking pool so
/// its mkdir, open, lock and statvfs calls and its retry pause never stall an
/// async worker. The caller's tracing dispatcher goes with it, so the
/// warning reaches the caller's subscriber. Awaiting it before a pass keeps
/// the at-most-one-directory-per-pass rule. A panic in `recover` resumes in
/// the caller, as it would have inline.
pub async fn recover_off_worker(scratch: Arc<DefaultScratch>) -> Option<ScratchRecovery> {
    recover_on_blocking_pool(scratch, ScratchHost::system).await
}

/// [`recover_off_worker`] with the host `host` builds.
async fn recover_on_blocking_pool(
    scratch: Arc<DefaultScratch>,
    host: fn() -> ScratchHost<'static>,
) -> Option<ScratchRecovery> {
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let job = move || tracing::dispatcher::with_default(&dispatch, || scratch.recover(&host()));
    match tokio::task::spawn_blocking(job).await {
        Ok(recovery) => recovery,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => {
            tracing::warn!(
                error = %e,
                "maintenance: the default scratch directory check before this pass did not run"
            );
            None
        }
    }
}

/// Why a sweep left a matching sibling in place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkipReason {
    /// The sibling belongs to another user, whose uid this is.
    NotOwned(u32),
    /// The sibling has no owner lock file. [`secure_default_scratch_dir`]
    /// gives a directory its default name only with the file in it and
    /// locked, so this one was not made that way; the sweep does not create
    /// the file and leaves the sibling.
    NoOwnerLock,
    /// Another process holds the sibling's owner lock.
    Locked,
    /// The sibling could not be opened, locked or removed, or its path named
    /// another directory once the lock was held.
    Error(String),
}

/// What one sweep did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScratchSweepReport {
    /// The directories removed.
    pub removed: Vec<PathBuf>,
    /// The bytes of regular files the removed directories held.
    pub removed_bytes: u64,
    /// The matching directories left in place, with the reason.
    pub skipped: Vec<(PathBuf, SkipReason)>,
}

/// What [`establish_maintain_scratch`] reads from the host, so a test can
/// stand in for each: this process's id and effective uid, the bytes
/// available on a path's filesystem, and the random suffix of a default
/// directory's name.
pub struct ScratchHost<'a> {
    pub pid: u32,
    pub uid: u32,
    pub available_bytes: &'a dyn Fn(&Path) -> std::io::Result<u64>,
    pub suffix: &'a dyn Fn() -> u64,
}

impl ScratchHost<'static> {
    /// This process on this host.
    pub fn system() -> Self {
        ScratchHost {
            pid: std::process::id(),
            uid: rustix::process::geteuid().as_raw(),
            available_bytes: &available_bytes,
            suffix: &random_suffix,
        }
    }
}

/// 64 bits from the thread's random generator, which the operating system's
/// entropy seeds.
pub fn random_suffix() -> u64 {
    rand::random()
}

/// The process id a default scratch directory name carries, or `None` when
/// `name` is not exactly `ravel-maintain-scratch-<pid>-<suffix>` as
/// [`crate::config::default_maintain_scratch_dir`] writes it: the id in
/// decimal digits with no sign and no leading zero, then a dash and
/// [`DEFAULT_SCRATCH_SUFFIX_DIGITS`] lowercase hex digits, nothing after
/// them.
pub fn default_scratch_dir_pid(name: &str) -> Option<u32> {
    let (digits, suffix) = name
        .strip_prefix(DEFAULT_SCRATCH_DIR_PREFIX)?
        .split_once('-')?;
    let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    if suffix.len() != DEFAULT_SCRATCH_SUFFIX_DIGITS || !suffix.bytes().all(hex) {
        return None;
    }
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let pid: u32 = digits.parse().ok()?;
    (pid.to_string() == digits).then_some(pid)
}

/// `f_bavail * f_frsize` of the filesystem holding `path`: the bytes an
/// unprivileged user may still write there.
pub fn available_bytes(path: &Path) -> std::io::Result<u64> {
    let stat = rustix::fs::statvfs(path)?;
    Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
}

/// The cap a default scratch directory gets when `--maintain-scratch-max-bytes`
/// is not given: half of `available` bytes, rounded down.
pub fn default_scratch_cap(available: u64) -> u64 {
    available / 2
}

/// The startup step `main` runs: set up the scratch directory
/// [`crate::config::Cli::resolve_maintain_scratch_dir_in`] resolves for
/// `cli`, with a default candidate under `temp_dir` named for `host`, through
/// [`establish_maintain_scratch`]. A process that does not run the
/// maintenance loop ([`crate::config::Cli::runs_maintenance`]) resolves no
/// directory, so it creates none, sweeps no sibling and logs nothing here.
pub fn establish_startup_scratch(
    cli: &crate::config::Cli,
    compactor: &mut ravel_maintain::CompactorConfig,
    temp_dir: &Path,
    host: &ScratchHost<'_>,
) -> anyhow::Result<Option<Arc<DefaultScratch>>> {
    let resolved = cli.resolve_maintain_scratch_dir_in(temp_dir, host.pid, (host.suffix)());
    establish_maintain_scratch(compactor, resolved, host)
}

/// Set up the scratch directory `resolved` names for a process that runs the
/// maintenance loop, writing the outcome into `compactor`. For the default directory,
/// return what the process holds for its life: the caller keeps it and calls
/// [`DefaultScratch::recover`] before each maintenance pass.
///
/// A configured directory is created as before and a failure is an error.
/// The default directory is best effort: when it cannot be secured, swept
/// around or capped, this logs one warning naming the reason, clears
/// `compactor.scratch_dir` and returns `Ok(None)`, so the process runs as one
/// with no scratch directory does. Once secured, the sweep runs and, without
/// `--maintain-scratch-max-bytes`, the cap is set to
/// [`default_scratch_cap`] of the bytes available on the directory's
/// filesystem after the sweep; one line logs the directory, the cap and the
/// bytes available. The directory's identity goes on the compactor as its
/// established root.
pub fn establish_maintain_scratch(
    compactor: &mut ravel_maintain::CompactorConfig,
    resolved: Option<(PathBuf, MaintainScratchDirSource)>,
    host: &ScratchHost<'_>,
) -> anyhow::Result<Option<Arc<DefaultScratch>>> {
    let Some((dir, source)) = resolved else {
        return Ok(None);
    };
    match source {
        MaintainScratchDirSource::Configured => {
            crate::config::prepare_maintain_scratch_dir(&dir)?;
            tracing::info!(
                dir = %dir.display(),
                source = source.name(),
                max_bytes = ?compactor.scratch_max_bytes,
                scatter_route = compactor.rlog_scatter_route,
                "maintenance: scratch directory resolved"
            );
            Ok(None)
        }
        MaintainScratchDirSource::Default => match establish_default(compactor, &dir, host) {
            Ok(held) => Ok(Some(Arc::new(held))),
            Err(reason) => {
                compactor.scratch_dir = None;
                compactor.established_scratch_root = None;
                tracing::warn!(
                    dir = %dir.display(),
                    reason = %reason,
                    "maintenance: the default scratch directory cannot be used, so this process \
                     runs without a scratch directory and units that need one are refused; pass \
                     --maintain-scratch-dir to give it one, or --no-maintain-scratch-dir to \
                     silence this"
                );
                Ok(None)
            }
        },
    }
}

/// [`establish_maintain_scratch`] for the default directory first named
/// `dir`: the reason it cannot be used, or what the process holds.
fn establish_default(
    compactor: &mut ravel_maintain::CompactorConfig,
    dir: &Path,
    host: &ScratchHost<'_>,
) -> Result<DefaultScratch, String> {
    let held = secure_default_scratch_dir(dir, host)?;
    let dir = held.path().to_path_buf();
    let temp_dir = dir
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", dir.display()))?
        .to_path_buf();
    match sweep_stale_default_scratch_dirs(&temp_dir, Some(held.identity()), host.uid) {
        Ok(report) => tracing::info!(
            removed = report.removed.len(),
            removed_dirs = ?report.removed,
            removed_bytes = report.removed_bytes,
            skipped = report.skipped.len(),
            skipped_dirs = ?report.skipped,
            "maintenance: reclaimed stale default scratch directories"
        ),
        Err(e) => tracing::warn!(
            error = %e,
            "maintenance: could not list the temporary directory for stale default scratch directories"
        ),
    }
    let available = (host.available_bytes)(&dir);
    let (max_bytes, max_bytes_source) = match compactor.scratch_max_bytes {
        Some(max_bytes) => (max_bytes, "configured"),
        None => {
            let available = available
                .as_ref()
                .map_err(|e| format!("statvfs {}: {e}", dir.display()))?;
            let cap = default_scratch_cap(*available);
            if cap == 0 {
                return Err(format!(
                    "{} has {available} bytes available, and half of that is no room",
                    dir.display()
                ));
            }
            (cap, "default: half the available bytes")
        }
    };
    let root = Arc::new(EstablishedScratchRoot::new(EstablishedRoot {
        path: dir.clone(),
        identity: held.identity(),
    }));
    compactor.scratch_dir = Some(dir.clone());
    compactor.scratch_max_bytes = Some(max_bytes);
    compactor.established_scratch_root = Some(Arc::clone(&root));
    tracing::info!(
        dir = %dir.display(),
        source = MaintainScratchDirSource::Default.name(),
        max_bytes,
        max_bytes_source,
        available_bytes = available.ok(),
        scatter_route = compactor.rlog_scatter_route,
        "maintenance: scratch directory resolved"
    );
    Ok(DefaultScratch {
        temp_dir,
        max_bytes,
        root,
        held: Mutex::new(Some(held)),
    })
}

/// Create a default scratch directory owner-only (0700), first at `first`
/// and then at fresh names [`crate::config::default_maintain_scratch_dir`]
/// gives for `host`'s process id and suffixes, and take its owner lock: `Err`
/// names why none can be used.
///
/// The temporary directory holding `first` must exist and, when other users
/// may write to it, carry the sticky bit, so no other user can rename or
/// remove an entry this user owns. The directory is built under the name
/// with [`STAGING_SUFFIX`] appended, by a create that fails if anything
/// exists at that path; it is opened without following a symlink and must
/// be owned by `host.uid` with no group or other permission bits. The owner
/// lock is created inside it without following a symlink and taken, and only
/// then is the directory renamed to the default name, by a rename that fails
/// if anything exists there. So a directory has its default name only with
/// its owner lock held, and a sweep, which examines default names only,
/// never meets one whose lock its creator has yet to take. A path that
/// exists is never used: the next try takes a fresh name, up to
/// [`SECURE_ATTEMPTS`] names in all. Once renamed, the path must still name
/// the directory the lock was taken in; a directory removed, locked or moved
/// by another process of this user before that sends this to a fresh name
/// after a pause.
pub fn secure_default_scratch_dir(
    first: &Path,
    host: &ScratchHost<'_>,
) -> Result<DefaultScratchDir, String> {
    secure_default_scratch_dir_with(first, host, &mut || {})
}

/// [`secure_default_scratch_dir`], calling `before_lock` in each try after
/// the owner lock file exists and before it is locked.
fn secure_default_scratch_dir_with(
    first: &Path,
    host: &ScratchHost<'_>,
    before_lock: &mut dyn FnMut(),
) -> Result<DefaultScratchDir, String> {
    let temp_dir = first
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", first.display()))?;
    check_temp_dir(temp_dir)?;
    let mut existed = 0u32;
    let mut contended = 0u32;
    let mut candidate = first.to_path_buf();
    for attempt in 0..SECURE_ATTEMPTS {
        if attempt > 0 {
            candidate =
                crate::config::default_maintain_scratch_dir(temp_dir, host.pid, (host.suffix)());
        }
        match secure_once(&candidate, host.uid, before_lock)? {
            Attempt::Secured(held) => return Ok(held),
            Attempt::Existed => existed += 1,
            Attempt::Contended => {
                contended += 1;
                std::thread::sleep(SECURE_RETRY_PAUSE);
            }
        }
    }
    Err(format!(
        "{}: no default scratch directory secured in {SECURE_ATTEMPTS} attempts: {existed} \
         names already existed, and {contended} directories were removed or locked by another \
         process before this one held them",
        temp_dir.display()
    ))
}

/// The temporary directory must be a directory that other users cannot
/// rename entries in: not writable by group or other, or sticky.
fn check_temp_dir(temp_dir: &Path) -> Result<(), String> {
    let meta = std::fs::metadata(temp_dir)
        .map_err(|e| format!("temporary directory {}: {e}", temp_dir.display()))?;
    if !meta.is_dir() {
        return Err(format!(
            "temporary directory {} is not a directory",
            temp_dir.display()
        ));
    }
    let mode = meta.mode();
    if mode & 0o022 != 0 && mode & 0o1000 == 0 {
        return Err(format!(
            "temporary directory {} has mode {:o}: writable by other users without the sticky bit",
            temp_dir.display(),
            mode & 0o7777
        ));
    }
    Ok(())
}

/// One try of [`secure_default_scratch_dir`].
enum Attempt {
    Secured(DefaultScratchDir),
    /// Something already existed at the path or its staging path.
    Existed,
    /// The directory was removed, locked or moved by another process before
    /// this one held it under the path.
    Contended,
}

/// `path` with [`STAGING_SUFFIX`] appended to its final component.
fn staging_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(STAGING_SUFFIX);
    PathBuf::from(name)
}

fn secure_once(
    path: &Path,
    own_uid: u32,
    before_lock: &mut dyn FnMut(),
) -> Result<Attempt, String> {
    let staging = staging_path(path);
    match std::fs::DirBuilder::new().mode(0o700).create(&staging) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(Attempt::Existed),
        Err(e) => return Err(format!("create {}: {e}", staging.display())),
    }
    let dir = match open_dir_nofollow(&staging) {
        Ok(dir) => dir,
        Err(e) if e == Errno::NOENT => return Ok(Attempt::Contended),
        Err(e) => {
            return Err(format!(
                "open {} without following a symlink: {e}",
                staging.display()
            ));
        }
    };
    let meta = dir
        .metadata()
        .map_err(|e| format!("stat {}: {e}", staging.display()))?;
    let outcome = lock_and_publish(&dir, &meta, &staging, path, own_uid, before_lock);
    if !matches!(outcome, Ok(Attempt::Secured(_))) && names_dir(&staging, &meta) {
        let _ = std::fs::remove_dir_all(&staging);
    }
    outcome
}

/// The part of [`secure_once`] after the staging directory `dir` (`meta`, at
/// `staging`) is open: check it, take its owner lock and rename it to `path`.
fn lock_and_publish(
    dir: &std::fs::File,
    meta: &std::fs::Metadata,
    staging: &Path,
    path: &Path,
    own_uid: u32,
    before_lock: &mut dyn FnMut(),
) -> Result<Attempt, String> {
    if meta.uid() != own_uid {
        return Err(format!(
            "{} is owned by uid {}, not this process's uid {own_uid}",
            staging.display(),
            meta.uid()
        ));
    }
    if meta.mode() & 0o077 != 0 {
        return Err(format!(
            "{} has mode {:o}: group or other permissions are set",
            staging.display(),
            meta.mode() & 0o7777
        ));
    }
    let lock_path = staging.join(OWNER_LOCK_FILE);
    let lock = rustix::fs::openat(
        dir,
        OWNER_LOCK_FILE,
        OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )
    .map(std::fs::File::from)
    .map_err(|e| format!("open {}: {e}", lock_path.display()))?;
    before_lock();
    match lock.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Ok(Attempt::Contended),
        Err(std::fs::TryLockError::Error(e)) => {
            return Err(format!("lock {}: {e}", lock_path.display()));
        }
    }
    if !names_dir(staging, meta) {
        return Ok(Attempt::Contended);
    }
    match rustix::fs::renameat_with(
        rustix::fs::CWD,
        staging,
        rustix::fs::CWD,
        path,
        rustix::fs::RenameFlags::NOREPLACE,
    ) {
        Ok(()) => {}
        Err(e) if e == Errno::EXIST => return Ok(Attempt::Existed),
        Err(e) if e == Errno::NOENT => return Ok(Attempt::Contended),
        Err(e) => {
            return Err(format!(
                "rename {} to {} without replacing: {e}",
                staging.display(),
                path.display()
            ));
        }
    }
    if !names_dir(path, meta) {
        return Ok(Attempt::Contended);
    }
    Ok(Attempt::Secured(DefaultScratchDir {
        path: path.to_path_buf(),
        identity: ScratchRootIdentity::of(meta),
        _owner_lock: lock,
    }))
}

/// Open `path` as a directory, failing rather than following a symlink at
/// its final component and rather than blocking on a special file.
fn open_dir_nofollow(path: &Path) -> rustix::io::Result<std::fs::File> {
    rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(std::fs::File::from)
}

/// Whether `path`, not followed, is still the directory `meta` describes.
fn names_dir(path: &Path, meta: &std::fs::Metadata) -> bool {
    std::fs::symlink_metadata(path)
        .is_ok_and(|now| now.is_dir() && now.dev() == meta.dev() && now.ino() == meta.ino())
}

/// Remove every directory directly under `temp_dir` named
/// `ravel-maintain-scratch-<pid>-<suffix>` whose owner is gone, except the
/// one this process established, `own` (its device and inode; `None` before
/// the process has one).
///
/// The owner lock decides, not the process id in the name: a restarted
/// container usually runs under the id its previous run had, and an
/// unrelated process can hold a dead owner's id. A sibling is examined only
/// through a descriptor opened without following a symlink. The one whose
/// device and inode are `own`'s is left without its lock being opened and is
/// not reported. Of the rest, only a directory owned by `own_uid` is
/// examined further; one another user owns is skipped. The sibling's
/// [`OWNER_LOCK_FILE`] is opened without following a symlink and never
/// created: a sibling without one is skipped. A sibling whose lock another
/// open file holds is skipped. The sibling is removed only while the sweep
/// holds that lock and its path still names the directory the lock is in.
/// Entries that are not real directories (files, symlinks) and names that do
/// not match exactly ([`default_scratch_dir_pid`]) are not touched or
/// reported.
///
/// This is safe against a process starting at the same moment because
/// [`secure_default_scratch_dir`] takes a directory's owner lock while the
/// directory still has its staging name, which this sweep never examines,
/// and gives it the default name only after: every directory under a
/// default name has either a live owner holding its lock or none.
///
/// An error on one sibling skips that sibling. An error reading one entry of
/// the listing skips that entry (a directory stream that ends at its first
/// error ends the walk there); only a failure to open `temp_dir` fails the
/// sweep.
pub fn sweep_stale_default_scratch_dirs(
    temp_dir: &Path,
    own: Option<ScratchRootIdentity>,
    own_uid: u32,
) -> std::io::Result<ScratchSweepReport> {
    let mut report = ScratchSweepReport::default();
    for entry in std::fs::read_dir(temp_dir)? {
        let Ok(entry) = entry else {
            continue;
        };
        let name = entry.file_name();
        if name.to_str().and_then(default_scratch_dir_pid).is_none() {
            continue;
        }
        let path = entry.path();
        match sweep_sibling(&path, own, own_uid) {
            None => {}
            Some(Ok(bytes)) => {
                report.removed_bytes = report.removed_bytes.saturating_add(bytes);
                report.removed.push(path);
            }
            Some(Err(reason)) => report.skipped.push((path, reason)),
        }
    }
    Ok(report)
}

/// One sibling of [`sweep_stale_default_scratch_dirs`]: `None` when it is not
/// a real directory or is `own`, otherwise the bytes removed or why it was
/// left.
fn sweep_sibling(
    path: &Path,
    own: Option<ScratchRootIdentity>,
    own_uid: u32,
) -> Option<Result<u64, SkipReason>> {
    let error = |what: &str, e: &dyn std::fmt::Display| SkipReason::Error(format!("{what}: {e}"));
    if !std::fs::symlink_metadata(path).is_ok_and(|m| m.is_dir()) {
        return None;
    }
    let dir = match open_dir_nofollow(path) {
        Ok(dir) => dir,
        Err(e) if e == Errno::LOOP || e == Errno::NOTDIR || e == Errno::NOENT => return None,
        Err(e) => return Some(Err(error("open", &e))),
    };
    let meta = match dir.metadata() {
        Ok(meta) => meta,
        Err(e) => return Some(Err(error("stat", &e))),
    };
    if own.is_some_and(|own| own.dev == meta.dev() && own.ino == meta.ino()) {
        return None;
    }
    if meta.uid() != own_uid {
        return Some(Err(SkipReason::NotOwned(meta.uid())));
    }
    let lock = match rustix::fs::openat(
        &dir,
        OWNER_LOCK_FILE,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => std::fs::File::from(fd),
        Err(e) if e == Errno::NOENT => return Some(Err(SkipReason::NoOwnerLock)),
        Err(e) => return Some(Err(error("open owner lock", &e))),
    };
    match lock.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Some(Err(SkipReason::Locked)),
        Err(std::fs::TryLockError::Error(e)) => return Some(Err(error("lock", &e))),
    }
    if !names_dir(path, &meta) {
        return Some(Err(SkipReason::Error(
            "the path named another directory once the lock was held".to_string(),
        )));
    }
    let bytes = file_bytes(path);
    if let Err(e) = std::fs::remove_dir_all(path) {
        return Some(Err(error("remove", &e)));
    }
    drop(lock);
    Some(Ok(bytes))
}

/// The total length of the regular files under `dir`, without following
/// symlinks. Unreadable entries count as zero.
fn file_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&next) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(meta) = std::fs::symlink_metadata(entry.path()) else {
                continue;
            };
            if meta.file_type().is_dir() {
                pending.push(entry.path());
            } else if meta.file_type().is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{Arc, Mutex};

    use super::*;

    fn own_uid() -> u32 {
        rustix::process::geteuid().as_raw()
    }

    /// The process id every test host and name in this module uses.
    const PID: u32 = 4_000_000_100;

    /// `ravel-maintain-scratch-<pid>-<suffix>` under `root`.
    fn named(root: &Path, pid: u32, suffix: u64) -> PathBuf {
        crate::config::default_maintain_scratch_dir(root, pid, suffix)
    }

    fn sibling(root: &Path, name: &str) -> PathBuf {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).expect("create sibling");
        dir
    }

    /// A sibling as a dead process left it: its owner lock file, released.
    fn stale_sibling(root: &Path, name: &str) -> PathBuf {
        let dir = sibling(root, name);
        std::fs::write(dir.join(OWNER_LOCK_FILE), b"").expect("owner lock file");
        dir
    }

    fn file_name(path: &Path) -> String {
        path.file_name()
            .expect("name")
            .to_str()
            .expect("utf-8")
            .to_string()
    }

    fn mode(path: &Path) -> u32 {
        std::fs::symlink_metadata(path).expect("stat").mode() & 0o7777
    }

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
    }

    /// Whether another open file description can take `path`'s lock now.
    fn lock_is_free(path: &Path) -> bool {
        let file = std::fs::File::open(path).expect("open lock");
        file.try_lock().is_ok()
    }

    #[derive(Clone, Default)]
    struct CapturedLog(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log lock").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl CapturedLog {
        fn lines(&self, level: &str) -> Vec<String> {
            let bytes = self.0.lock().expect("log lock").clone();
            String::from_utf8(bytes)
                .expect("utf-8 log")
                .lines()
                .filter(|line| line.contains(level))
                .map(str::to_string)
                .collect()
        }
    }

    /// Run `f` with every event at INFO and above written to the returned
    /// log.
    fn capture<R>(f: impl FnOnce() -> R) -> (R, CapturedLog) {
        let log = CapturedLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .finish();
        let out = tracing::subscriber::with_default(subscriber, f);
        (out, log)
    }

    fn available(bytes: u64) -> impl Fn(&Path) -> std::io::Result<u64> {
        move |_| Ok(bytes)
    }

    /// Suffixes 1, 2, 3, ... in turn.
    fn counting() -> impl Fn() -> u64 {
        let next = std::sync::atomic::AtomicU64::new(1);
        move || next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// A host with [`PID`], this process's uid, no running sibling and
    /// `suffix` for fresh names.
    fn host<'a>(
        available_bytes: &'a dyn Fn(&Path) -> std::io::Result<u64>,
        suffix: &'a dyn Fn() -> u64,
    ) -> ScratchHost<'a> {
        ScratchHost {
            pid: PID,
            uid: own_uid(),
            available_bytes,
            suffix,
        }
    }

    fn establish(
        resolved: Option<(PathBuf, MaintainScratchDirSource)>,
        max_bytes: Option<u64>,
        available_bytes: &dyn Fn(&Path) -> std::io::Result<u64>,
    ) -> (
        anyhow::Result<Option<Arc<DefaultScratch>>>,
        ravel_maintain::CompactorConfig,
        CapturedLog,
    ) {
        let mut compactor = ravel_maintain::CompactorConfig {
            scratch_dir: resolved.as_ref().map(|(dir, _)| dir.clone()),
            scratch_max_bytes: max_bytes,
            ..ravel_maintain::CompactorConfig::default()
        };
        let suffix = counting();
        let host = host(available_bytes, &suffix);
        let (out, log) = capture(|| establish_maintain_scratch(&mut compactor, resolved, &host));
        (out, compactor, log)
    }

    fn default_in(root: &Path) -> Option<(PathBuf, MaintainScratchDirSource)> {
        Some((named(root, PID, 0xfeed), MaintainScratchDirSource::Default))
    }

    /// The text of `name=` in a log line, up to the next space.
    fn field<'a>(line: &'a str, name: &str) -> &'a str {
        let needle = format!(" {name}=");
        let at = line
            .find(&needle)
            .unwrap_or_else(|| panic!("{name} in {line}"));
        let rest = &line[at + needle.len()..];
        rest.split(' ').next().unwrap_or(rest)
    }

    /// The name filter matches only what the default naming writes: a
    /// canonical decimal id, a dash and sixteen lowercase hex digits.
    ///
    /// Distinguishing: a filter that still reads the id-only name of the
    /// previous shape matches `ravel-maintain-scratch-7`.
    #[test]
    fn only_exact_default_names_carry_a_pid() {
        assert_eq!(
            default_scratch_dir_pid("ravel-maintain-scratch-7-00000000000000ff"),
            Some(7)
        );
        assert_eq!(
            default_scratch_dir_pid("ravel-maintain-scratch-4294967295-0123456789abcdef"),
            Some(u32::MAX)
        );
        assert_eq!(
            default_scratch_dir_pid(&file_name(&named(Path::new("/t"), 41, u64::MAX))),
            Some(41)
        );
        for name in [
            "ravel-maintain-scratch-",
            "ravel-maintain-scratch-7",
            "ravel-maintain-scratch-7-",
            "ravel-maintain-scratch-abc-00000000000000ff",
            "ravel-maintain-scratch-12-old",
            "ravel-maintain-scratch-12-00000000000000FF",
            "ravel-maintain-scratch-12-0000000000000ff",
            "ravel-maintain-scratch-12-000000000000000ff",
            "ravel-maintain-scratch-12-00000000000000ff-old",
            "ravel-maintain-scratch-12-00000000000000fg",
            "ravel-maintain-scratch-012-00000000000000ff",
            "ravel-maintain-scratch-+12-00000000000000ff",
            "ravel-maintain-scratch-4294967296-00000000000000ff",
            "xravel-maintain-scratch-12-00000000000000ff",
            "ravel-maintain-scratch12-00000000000000ff",
        ] {
            assert_eq!(default_scratch_dir_pid(name), None, "{name}");
        }
    }

    /// The default directory is created owner-only at the first name, its
    /// identity is the directory's own, and its owner lock is held while the
    /// returned value lives and released when it drops. A second secure from
    /// the same first name does not use the existing directory: it takes the
    /// next name.
    ///
    /// Distinguishing: a create without `mode(0o700)` leaves the directory at
    /// 0755 under the usual umask; one that accepts an existing private
    /// directory returns the first path again.
    #[test]
    fn the_default_directory_is_created_owner_only_and_locked() {
        let root = tempfile::tempdir().expect("tempdir");
        let first = named(root.path(), PID, 0xa);
        let suffix = counting();
        let none = available(0);
        let host = host(&none, &suffix);
        let held = secure_default_scratch_dir(&first, &host).expect("secured");
        assert_eq!(held.path(), first);
        assert_eq!(mode(&first), 0o700);
        let meta = std::fs::symlink_metadata(&first).expect("stat");
        assert_eq!(held.identity(), ScratchRootIdentity::of(&meta));
        assert!(!lock_is_free(&first.join(OWNER_LOCK_FILE)));
        drop(held);
        assert!(lock_is_free(&first.join(OWNER_LOCK_FILE)));

        let again = secure_default_scratch_dir(&first, &host).expect("a fresh name");
        assert_eq!(again.path(), named(root.path(), PID, 1));
        assert_eq!(mode(again.path()), 0o700);
    }

    /// Whatever exists at the first name (a symlink to a private directory
    /// of this user, a private directory, a directory open to others, a
    /// file) is not used, not followed and not written into: the directory
    /// is secured at the next name.
    ///
    /// Distinguishing: a create that accepts an existing path through
    /// `create_dir_all` and opens it following symlinks secures the first
    /// name.
    #[test]
    fn an_existing_path_at_the_name_is_never_used() {
        let root = tempfile::tempdir().expect("tempdir");
        let target = sibling(root.path(), "target");
        set_mode(&target, 0o700);
        for (n, existing) in ["symlink", "private", "open", "file"]
            .into_iter()
            .enumerate()
        {
            let first = named(root.path(), PID, 0x100 + n as u64);
            match existing {
                "symlink" => std::os::unix::fs::symlink(&target, &first).expect("symlink"),
                "private" => {
                    std::fs::create_dir(&first).expect("mkdir");
                    set_mode(&first, 0o700);
                }
                "open" => {
                    std::fs::create_dir(&first).expect("mkdir");
                    set_mode(&first, 0o750);
                }
                _ => std::fs::write(&first, b"x").expect("write"),
            }
            let suffix = move || 0x200 + n as u64;
            let none = available(0);
            let held = secure_default_scratch_dir(&first, &host(&none, &suffix))
                .unwrap_or_else(|e| panic!("{existing}: {e}"));
            assert_eq!(held.path(), named(root.path(), PID, 0x200 + n as u64));
            if existing != "file" {
                assert_eq!(
                    std::fs::read_dir(&first).expect("list").count(),
                    0,
                    "{existing}: nothing created at the existing path"
                );
            }
        }
        assert_eq!(std::fs::read_dir(&target).expect("list").count(), 0);
        let staging: Vec<_> = std::fs::read_dir(root.path())
            .expect("list")
            .map(|e| file_name(&e.expect("entry").path()))
            .filter(|name| name.ends_with(STAGING_SUFFIX))
            .collect();
        assert!(staging.is_empty(), "staging left behind: {staging:?}");
    }

    /// A directory another local user created at the name the previous
    /// release would have chosen, `ravel-maintain-scratch-<pid>`, does not
    /// stop the process: it establishes its own directory under a random
    /// suffix and leaves the other one alone.
    ///
    /// Distinguishing: with the suffix removed from the name, every try
    /// meets the pre-created directory and the process runs without scratch.
    #[test]
    fn a_directory_at_the_old_predictable_name_does_not_stop_the_process() {
        let root = tempfile::tempdir().expect("tempdir");
        let squatted = sibling(root.path(), &format!("{DEFAULT_SCRATCH_DIR_PREFIX}{PID}"));
        set_mode(&squatted, 0o777);
        let resolved = Some((
            crate::config::default_maintain_scratch_dir(root.path(), PID, random_suffix()),
            MaintainScratchDirSource::Default,
        ));
        let (out, compactor, log) = establish(resolved, None, &available(1 << 30));
        let held = out.expect("startup").expect("established");
        let dir = held.path().expect("a directory");
        assert_ne!(dir, squatted);
        assert_eq!(default_scratch_dir_pid(&file_name(&dir)), Some(PID));
        assert_eq!(compactor.scratch_dir.as_deref(), Some(dir.as_path()));
        assert!(log.lines("WARN").is_empty(), "{:?}", log.lines("WARN"));
        assert_eq!(std::fs::read_dir(&squatted).expect("list").count(), 0);
    }

    /// Names are tried a bounded number of times: when every name exists,
    /// securing fails after [`SECURE_ATTEMPTS`] tries and says so; when only
    /// the first exists, the second is used.
    #[test]
    fn colliding_names_are_retried_a_bounded_number_of_times() {
        let root = tempfile::tempdir().expect("tempdir");
        let taken = sibling(root.path(), &file_name(&named(root.path(), PID, 7)));
        let always_seven = || 7;
        let none = available(0);
        let err = secure_default_scratch_dir(&taken, &host(&none, &always_seven))
            .expect_err("every name exists");
        assert!(
            err.contains(&format!("{SECURE_ATTEMPTS} attempts"))
                && err.contains(&format!("{SECURE_ATTEMPTS} names already existed")),
            "{err}"
        );

        let suffix = counting();
        let held = secure_default_scratch_dir(&taken, &host(&none, &suffix)).expect("secured");
        assert_eq!(held.path(), named(root.path(), PID, 1));
    }

    /// A temporary directory others may write to without the sticky bit is
    /// refused, since another user could rename the default directory away.
    #[test]
    fn a_shared_temp_dir_without_the_sticky_bit_is_refused() {
        let root = tempfile::tempdir().expect("tempdir");
        let shared = sibling(root.path(), "shared");
        set_mode(&shared, 0o777);
        let path = named(&shared, PID, 1);
        let suffix = counting();
        let none = available(0);
        let err = secure_default_scratch_dir(&path, &host(&none, &suffix)).expect_err("refused");
        assert!(err.contains("without the sticky bit"), "{err}");
        assert!(!path.exists());

        set_mode(&shared, 0o1777);
        secure_default_scratch_dir(&path, &host(&none, &suffix))
            .expect("a sticky shared directory serves");
    }

    /// Two processes with one id in two pid namespaces over one temporary
    /// directory, both starting from the same first name, get two
    /// directories.
    #[test]
    fn two_processes_with_one_id_get_two_directories() {
        let root = tempfile::tempdir().expect("tempdir");
        let first = named(root.path(), PID, 0xb);
        let suffix = counting();
        let none = available(0);
        let one = secure_default_scratch_dir(&first, &host(&none, &suffix)).expect("one");
        let two = secure_default_scratch_dir(&first, &host(&none, &suffix)).expect("two");
        assert_ne!(one.path(), two.path());
    }

    /// A temporary directory that is missing, is a file or (unless this runs
    /// as root, which writes anywhere) is read-only: the process starts with
    /// no scratch directory and logs exactly one warning, carrying the
    /// directory in `dir=` and the reason in `reason=`. The cap is left
    /// unset.
    ///
    /// Distinguishing: the strict create the configured directory gets
    /// returns an error here; a warning per step logs two for the missing
    /// directory (the create and the sweep's listing).
    #[test]
    fn an_unusable_temp_dir_starts_without_scratch_and_warns_once() {
        let root = tempfile::tempdir().expect("tempdir");
        let file = root.path().join("a-file");
        std::fs::write(&file, b"x").expect("write");
        let read_only = sibling(root.path(), "read-only");
        set_mode(&read_only, 0o500);
        let mut temp_dirs = vec![
            (root.path().join("missing"), "No such file"),
            (file, "is not a directory"),
        ];
        if own_uid() != 0 {
            temp_dirs.push((read_only.clone(), "Permission denied"));
        }
        for (temp_dir, reason) in temp_dirs {
            let resolved = default_in(&temp_dir);
            let dir = resolved.as_ref().expect("resolved").0.clone();
            let (out, compactor, log) = establish(resolved, None, &available(1 << 30));
            assert!(out.expect("startup goes on").is_none());
            assert_eq!(compactor.scratch_dir, None, "{}", temp_dir.display());
            assert!(compactor.established_scratch_root.is_none());
            assert_eq!(compactor.scratch_max_bytes, None);
            let warnings = log.lines("WARN");
            assert_eq!(warnings.len(), 1, "{warnings:?}");
            assert_eq!(field(&warnings[0], "dir"), dir.display().to_string());
            assert!(field(&warnings[0], "reason").len() > 1, "{warnings:?}");
            assert!(warnings[0].contains(reason), "{warnings:?}");
        }
        set_mode(&read_only, 0o700);
    }

    /// A configured directory that cannot be created still stops startup.
    #[test]
    fn a_configured_directory_that_cannot_be_created_is_an_error() {
        let root = tempfile::tempdir().expect("tempdir");
        let file = root.path().join("a-file");
        std::fs::write(&file, b"x").expect("write");
        let resolved = Some((file.join("scratch"), MaintainScratchDirSource::Configured));
        let (out, _, _) = establish(resolved, None, &available(1 << 30));
        let err = out.expect_err("a configured directory is strict");
        assert!(
            err.to_string().contains("maintain scratch directory"),
            "{err:#}"
        );
    }

    /// The default directory's cap is half the bytes available on its
    /// filesystem, rounded down, and exactly one line, the resolved line,
    /// logs the directory in `dir=`, the cap in `max_bytes=` and the figure
    /// it was derived from in `available_bytes=`. The directory is the
    /// compactor's established root. A configured cap is kept. Half of one
    /// byte is no room, and the process runs without scratch.
    ///
    /// Distinguishing: leaving the cap unset for the default directory fails
    /// the first assertion; a cap of the whole figure fails it too; a line
    /// without the available figure fails the field assertion.
    #[test]
    fn the_default_cap_is_half_the_available_bytes() {
        let root = tempfile::tempdir().expect("tempdir");
        let resolved = default_in(root.path());
        let dir = resolved.as_ref().expect("resolved").0.clone();
        let (out, compactor, log) = establish(resolved.clone(), None, &available(10_000_001));
        let held = out.expect("established").expect("secured");
        assert_eq!(compactor.scratch_max_bytes, Some(5_000_000));
        assert_eq!(compactor.scratch_dir.as_deref(), Some(dir.as_path()));
        let root_now = compactor
            .established_scratch_root
            .as_ref()
            .expect("established root")
            .current()
            .expect("a current root");
        assert_eq!(root_now.path, dir);
        assert_eq!(
            root_now.identity,
            ScratchRootIdentity::of(&std::fs::symlink_metadata(&dir).expect("stat"))
        );
        let resolved_lines: Vec<_> = log
            .lines("INFO")
            .into_iter()
            .filter(|line| line.contains("scratch directory resolved"))
            .collect();
        assert_eq!(resolved_lines.len(), 1, "{resolved_lines:?}");
        assert_eq!(field(&resolved_lines[0], "dir"), dir.display().to_string());
        assert_eq!(field(&resolved_lines[0], "max_bytes"), "5000000");
        assert_eq!(field(&resolved_lines[0], "available_bytes"), "10000001");
        assert!(log.lines("WARN").is_empty());
        drop(held);
        std::fs::remove_dir_all(&dir).expect("clear");

        let (out, compactor, log) = establish(resolved.clone(), Some(4096), &available(10_000_001));
        assert!(out.expect("established").is_some());
        assert_eq!(compactor.scratch_max_bytes, Some(4096));
        let line = log
            .lines("INFO")
            .into_iter()
            .find(|line| line.contains("scratch directory resolved"))
            .expect("resolved line");
        assert_eq!(field(&line, "max_bytes"), "4096");
        assert_eq!(field(&line, "available_bytes"), "10000001");

        let (out, compactor, log) = establish(resolved, None, &available(1));
        assert!(out.expect("startup goes on").is_none());
        assert_eq!(
            (compactor.scratch_dir, compactor.scratch_max_bytes),
            (None, None)
        );
        assert_eq!(log.lines("WARN").len(), 1);
        assert_eq!(default_scratch_cap(u64::MAX), u64::MAX / 2);
    }

    /// A configured `--maintain-scratch-dir` runs no sweep, gets no default
    /// cap and is not an established root: a stale default sibling in its
    /// parent stays.
    #[test]
    fn a_configured_directory_triggers_no_sweep_and_no_cap() {
        let root = tempfile::tempdir().expect("tempdir");
        let stale = stale_sibling(
            root.path(),
            &file_name(&named(root.path(), 4_000_000_007, 1)),
        );
        let resolved = Some((
            root.path().join("configured"),
            MaintainScratchDirSource::Configured,
        ));
        let (out, compactor, _) = establish(resolved, None, &available(1 << 30));
        assert!(out.expect("established").is_none());
        assert!(stale.is_dir());
        assert_eq!(compactor.scratch_max_bytes, None);
        assert!(compactor.established_scratch_root.is_none());
        assert!(root.path().join("configured").is_dir());

        let (out, _, _) = establish(default_in(root.path()), None, &available(1 << 30));
        assert!(out.expect("established").is_some());
        assert!(!stale.exists(), "the default directory sweeps");
    }

    /// After a unit refused the established root (here: the directory was
    /// removed), the next `recover` establishes a fresh directory, makes it
    /// the root the compactor reads, holds its owner lock and logs exactly
    /// one warning naming the old directory, what was found and the new
    /// directory. A call with no refusal since does nothing.
    ///
    /// Distinguishing: a `recover` that does not re-establish leaves the
    /// compactor's root at the removed path.
    #[test]
    fn a_refused_root_is_replaced_by_a_fresh_directory() {
        let root = tempfile::tempdir().expect("tempdir");
        let (out, compactor, _) = establish(default_in(root.path()), None, &available(1 << 30));
        let scratch = out.expect("startup").expect("established");
        let old = scratch.path().expect("a directory");
        let handle = compactor
            .established_scratch_root
            .clone()
            .expect("established root");
        assert!(Arc::ptr_eq(&handle, scratch.root()));
        let none = available(1 << 30);
        let suffix = counting();
        let host = host(&none, &suffix);
        assert_eq!(scratch.recover(&host), None, "no refusal yet");

        std::fs::remove_dir_all(&old).expect("remove the directory");
        let found = ravel_maintain::verify_established_root(&handle.current().expect("root"))
            .expect_err("removed");
        handle.record_refusal(&old, &found);
        let (recovered, log) = capture(|| scratch.recover(&host));
        let Some(ScratchRecovery::Reestablished {
            previous,
            found: got,
            dir,
        }) = recovered
        else {
            panic!("{recovered:?}");
        };
        assert_eq!(previous, old);
        assert_eq!(got, found.to_string());
        assert_ne!(dir, old);
        assert!(!old.exists(), "the old path is not created again");
        assert_eq!(mode(&dir), 0o700);
        assert!(!lock_is_free(&dir.join(OWNER_LOCK_FILE)));
        let now = handle.current().expect("a current root");
        assert_eq!(now.path, dir);
        ravel_maintain::verify_established_root(&now).expect("the fresh root verifies");
        let warnings = log.lines("WARN");
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(field(&warnings[0], "previous"), old.display().to_string());
        assert_eq!(field(&warnings[0], "dir"), dir.display().to_string());
        assert!(
            warnings[0].contains("found=nothing at the path"),
            "{warnings:?}"
        );
        assert_eq!(scratch.recover(&host), None, "one refusal, one recovery");
    }

    /// The startup step follows `Cli::runs_maintenance`: the default mode,
    /// `--mode all` and `--mode maintain` establish the default directory
    /// under the temporary directory, sweep the stale sibling there and log
    /// the one `scratch directory resolved` line naming it; `all
    /// --disable-maintenance`, `query` and `gateway` establish none, leave the
    /// sibling and log nothing.
    ///
    /// Distinguishing: a resolver gated on the mode not being `query`
    /// establishes one in `gateway`; one gated on `maintain` or `all` alone
    /// establishes one under `--disable-maintenance`; one gated on `maintain`
    /// alone establishes none in the default mode.
    #[test]
    fn startup_establishes_the_default_only_where_the_maintenance_loop_runs() {
        use clap::Parser;
        for (args, establishes) in [
            (&[][..], true),
            (&["--mode", "all"][..], true),
            (&["--mode", "maintain"][..], true),
            (&["--mode", "all", "--disable-maintenance"][..], false),
            (&["--mode", "query"][..], false),
            (&["--mode", "gateway"][..], false),
        ] {
            let root = tempfile::tempdir().expect("tempdir");
            let stale = stale_sibling(
                root.path(),
                &file_name(&named(root.path(), 4_000_000_009, 1)),
            );
            let mut argv = vec!["ravel-server"];
            argv.extend_from_slice(args);
            let cli = crate::config::Cli::try_parse_from(argv).expect("flags parse");
            let mut compactor = ravel_maintain::CompactorConfig::default();
            let bytes = available(10_000_000);
            let suffix = counting();
            let host = host(&bytes, &suffix);
            let (out, log) =
                capture(|| establish_startup_scratch(&cli, &mut compactor, root.path(), &host));
            let held = out.expect("startup goes on");
            let resolved_lines: Vec<_> = log
                .lines("INFO")
                .into_iter()
                .filter(|line| line.contains("scratch directory resolved"))
                .collect();
            if establishes {
                let held = held.unwrap_or_else(|| panic!("{args:?}: established"));
                let dir = held.path().expect("a directory");
                assert_eq!(dir.parent(), Some(root.path()), "{args:?}");
                assert_eq!(compactor.scratch_dir.as_deref(), Some(dir.as_path()));
                assert_eq!(resolved_lines.len(), 1, "{args:?}: {resolved_lines:?}");
                assert_eq!(field(&resolved_lines[0], "dir"), dir.display().to_string());
                assert!(!stale.exists(), "{args:?}: the sweep ran");
            } else {
                assert!(held.is_none(), "{args:?}");
                assert_eq!(compactor.scratch_dir, None, "{args:?}");
                assert!(log.lines("").is_empty(), "{args:?}: {:?}", log.lines(""));
                let entries: Vec<_> = std::fs::read_dir(root.path())
                    .expect("read root")
                    .map(|e| e.expect("entry").path())
                    .collect();
                assert_eq!(entries, vec![stale.clone()], "{args:?}");
                assert!(stale.join(OWNER_LOCK_FILE).exists(), "{args:?}");
            }
        }
    }

    /// The thread the last [`recording_host`] read the available bytes on.
    static RECOVER_THREAD: Mutex<Option<std::thread::ThreadId>> = Mutex::new(None);

    fn recording_available(_: &Path) -> std::io::Result<u64> {
        *RECOVER_THREAD.lock().expect("thread lock") = Some(std::thread::current().id());
        Ok(1 << 30)
    }

    /// A host like [`host`] whose available-bytes read records its thread.
    fn recording_host() -> ScratchHost<'static> {
        ScratchHost {
            pid: PID,
            uid: own_uid(),
            available_bytes: &recording_available,
            suffix: &random_suffix,
        }
    }

    /// The maintenance loop's recovery runs on the blocking pool, not on the
    /// async worker that awaits it, and its warning still reaches the
    /// awaiting task's subscriber. It keeps `recover`'s rule: one refusal,
    /// one fresh directory, and a second call does nothing.
    ///
    /// Distinguishing: calling `scratch.recover(&host())` inline on the
    /// worker records the test's own thread.
    #[tokio::test(flavor = "current_thread")]
    async fn the_loop_recovers_on_the_blocking_pool() {
        let root = tempfile::tempdir().expect("tempdir");
        let (out, compactor, _) = establish(default_in(root.path()), None, &available(1 << 30));
        let scratch = out.expect("startup").expect("established");
        let old = scratch.path().expect("a directory");
        let handle = compactor
            .established_scratch_root
            .clone()
            .expect("established root");
        std::fs::remove_dir_all(&old).expect("remove the directory");
        handle.record_refusal(&old, &ravel_maintain::ScratchRootMismatch::Missing);

        let log = CapturedLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        let recovered = recover_on_blocking_pool(Arc::clone(&scratch), recording_host).await;
        drop(guard);

        let Some(ScratchRecovery::Reestablished { previous, dir, .. }) = recovered else {
            panic!("{recovered:?}");
        };
        assert_eq!(previous, old);
        assert_eq!(scratch.path(), Some(dir));
        let ran_on = RECOVER_THREAD
            .lock()
            .expect("thread lock")
            .expect("recorded");
        assert_ne!(ran_on, std::thread::current().id(), "ran on the worker");
        assert_eq!(log.lines("WARN").len(), 1, "{:?}", log.lines("WARN"));
        assert_eq!(
            recover_on_blocking_pool(scratch, recording_host).await,
            None,
            "one refusal, one recovery"
        );
    }

    /// When no fresh directory can be established after a refusal, the
    /// process runs without a scratch directory, with one warning carrying
    /// the reason, and a later call does nothing.
    #[test]
    fn a_failed_recovery_leaves_the_process_without_scratch() {
        let root = tempfile::tempdir().expect("tempdir");
        let temp = sibling(root.path(), "temp");
        let (out, compactor, _) = establish(default_in(&temp), None, &available(1 << 30));
        let scratch = out.expect("startup").expect("established");
        let old = scratch.path().expect("a directory");
        let handle = compactor
            .established_scratch_root
            .clone()
            .expect("established root");
        std::fs::remove_dir_all(&temp).expect("remove the temporary directory");
        handle.record_refusal(&old, &ravel_maintain::ScratchRootMismatch::Missing);
        let none = available(1 << 30);
        let suffix = counting();
        let host = host(&none, &suffix);
        let (recovered, log) = capture(|| scratch.recover(&host));
        assert!(
            matches!(&recovered, Some(ScratchRecovery::Abandoned { reason, .. }) if reason.contains("No such file")),
            "{recovered:?}"
        );
        assert_eq!(handle.current(), None);
        assert_eq!(scratch.path(), None);
        assert_eq!(log.lines("WARN").len(), 1);
        assert_eq!(scratch.recover(&host), None);
        assert!(!temp.exists());
    }

    /// A stale sibling with scratch in it is removed, and the report counts
    /// it and the exact bytes of its files, the lock files included.
    #[test]
    fn a_stale_sibling_with_files_is_removed() {
        let root = tempfile::tempdir().expect("tempdir");
        let stale = stale_sibling(
            root.path(),
            &file_name(&named(root.path(), 4_000_000_001, 1)),
        );
        std::fs::create_dir_all(stale.join("rlog-merge-1")).expect("unit dir");
        std::fs::write(stale.join("rlog-merge-1").join("run"), vec![0u8; 1000]).expect("write");
        std::fs::write(stale.join("ravel-scratch.lock"), b"").expect("lock file");
        std::fs::write(stale.join("extent"), vec![0u8; 24]).expect("write");

        let report = sweep_stale_default_scratch_dirs(root.path(), None, own_uid()).expect("sweep");
        assert!(!stale.exists());
        assert_eq!(report.removed, vec![stale]);
        assert_eq!(report.removed_bytes, 1024);
        assert!(report.skipped.is_empty(), "{:?}", report.skipped);
    }

    /// The id of a running process: this test process's own, which runs by
    /// construction.
    fn running_id() -> u32 {
        std::process::id()
    }

    /// An id no running process can have: Linux caps process ids at 2^22.
    const DEAD_ID: u32 = 4_000_000_002;

    /// A sibling whose owner lock is held survives and is reported as
    /// skipped, whatever its name's id: one named for an id no process can
    /// have, and one named for a running process's id. flock locks conflict
    /// between open file descriptions, so the locks this test holds stand for
    /// other processes'.
    ///
    /// Distinguishing: a sweep that decides by the id alone, removing a
    /// sibling whose id is not running without taking its lock, removes the
    /// first; one that removes without taking the lock removes both.
    #[test]
    fn a_sibling_whose_owner_lock_is_held_survives_whatever_its_id() {
        let root = tempfile::tempdir().expect("tempdir");
        let suffix = counting();
        let none = available(0);
        let mut held = Vec::new();
        let mut expected = Vec::new();
        for (pid, n) in [(DEAD_ID, 2), (running_id(), 3)] {
            let live = named(root.path(), pid, n);
            let host = ScratchHost {
                pid,
                ..host(&none, &suffix)
            };
            let owner = secure_default_scratch_dir(&live, &host).expect("secured");
            assert_eq!(owner.path(), live);
            std::fs::write(live.join("extent"), b"live scratch").expect("write");
            held.push(owner);
            expected.push((live, SkipReason::Locked));
        }

        let mut report =
            sweep_stale_default_scratch_dirs(root.path(), None, own_uid()).expect("sweep");
        report.skipped.sort_by(|a, b| a.0.cmp(&b.0));
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        for (live, _) in &expected {
            assert!(live.join("extent").is_file(), "{}", live.display());
        }
        assert!(report.removed.is_empty(), "{:?}", report.removed);
        assert_eq!(report.removed_bytes, 0);
        assert_eq!(report.skipped, expected);
        drop(held);
    }

    /// A stale sibling named for a running process's id, whose owner lock is
    /// free, is removed: the id in a name is no veto. The id is this test
    /// process's own, running by construction, as an unrelated live process
    /// that took a dead owner's id would be.
    ///
    /// Distinguishing: a sweep that leaves a sibling whose id `/proc` reports
    /// running leaves this one and reports it.
    #[test]
    fn a_stale_sibling_named_for_a_running_id_is_removed() {
        let root = tempfile::tempdir().expect("tempdir");
        let stale = stale_sibling(
            root.path(),
            &file_name(&named(root.path(), running_id(), 4)),
        );
        std::fs::write(stale.join("extent"), vec![0u8; 7]).expect("write");

        let report = sweep_stale_default_scratch_dirs(root.path(), None, own_uid()).expect("sweep");
        assert!(!stale.exists());
        assert_eq!(report.removed, vec![stale]);
        assert_eq!(report.removed_bytes, 7);
        assert!(report.skipped.is_empty(), "{:?}", report.skipped);
    }

    /// At startup, a stale sibling named for this process's own id, whose
    /// owner lock is free, is removed, while the directory the process just
    /// established, named for the same id, stays.
    ///
    /// Distinguishing: a sweep that skips every sibling named for its own id
    /// leaves the stale one.
    #[test]
    fn a_stale_sibling_named_for_this_process_id_is_removed() {
        let root = tempfile::tempdir().expect("tempdir");
        let stale = stale_sibling(root.path(), &file_name(&named(root.path(), PID, 5)));
        std::fs::write(stale.join("extent"), b"crashed unit").expect("write");

        let (out, _, _) = establish(default_in(root.path()), None, &available(1 << 30));
        let scratch = out.expect("startup").expect("established");
        let own = scratch.path().expect("a directory");
        assert_eq!(default_scratch_dir_pid(&file_name(&own)), Some(PID));
        assert!(!stale.exists(), "the stale sibling with this id is removed");
        assert!(own.is_dir());
        assert!(!lock_is_free(&own.join(OWNER_LOCK_FILE)));
    }

    /// The directory this process established is left by its own sweep run
    /// after it was established, without its lock being opened and without
    /// being reported, while a stale sibling beside it is removed. Before the
    /// process has a directory there is nothing to skip: a sweep given none
    /// meets the same directory, finds its lock held and reports it.
    ///
    /// Distinguishing: a sweep without the identity skip opens the
    /// directory's owner lock and reports it as `Locked`.
    #[test]
    fn this_process_s_own_directory_is_never_swept_by_its_own_sweep() {
        let root = tempfile::tempdir().expect("tempdir");
        let (out, _, _) = establish(default_in(root.path()), None, &available(1 << 30));
        let scratch = out.expect("startup").expect("established");
        let own = scratch.path().expect("a directory");
        std::fs::write(own.join("extent"), b"in use").expect("write");
        let identity = scratch.root().current().expect("a current root").identity;
        let stale = stale_sibling(root.path(), &file_name(&named(root.path(), PID, 6)));

        let report = sweep_stale_default_scratch_dirs(root.path(), Some(identity), own_uid())
            .expect("sweep");
        assert_eq!(report.removed, vec![stale]);
        assert!(report.skipped.is_empty(), "{:?}", report.skipped);
        assert!(own.join("extent").is_file());
        assert!(!lock_is_free(&own.join(OWNER_LOCK_FILE)));

        let before = sweep_stale_default_scratch_dirs(root.path(), None, own_uid()).expect("sweep");
        assert_eq!(before.removed, Vec::<PathBuf>::new());
        assert_eq!(before.skipped, vec![(own.clone(), SkipReason::Locked)]);
        assert!(own.join("extent").is_file());
    }

    /// A sweep that runs while another process is securing a directory,
    /// after that process created the owner lock file and before it took the
    /// lock, does not see the directory under a default name, so it neither
    /// removes nor reports it, and the securing process gets its first name.
    /// The staging directory does not outlive the secure.
    ///
    /// Distinguishing: a secure that creates the directory at its default
    /// name and locks it there lets the sweep take the free lock and remove
    /// the directory, and the secure moves to a fresh name.
    #[test]
    fn a_directory_being_secured_is_invisible_to_a_sweep_until_locked() {
        let root = tempfile::tempdir().expect("tempdir");
        let first = named(root.path(), PID, 0xc);
        let suffix = counting();
        let none = available(0);
        let mut seen = None;
        let held = secure_default_scratch_dir_with(&first, &host(&none, &suffix), &mut || {
            seen = Some(
                sweep_stale_default_scratch_dirs(root.path(), None, own_uid())
                    .expect("sweep mid-secure"),
            );
        })
        .expect("secured");
        assert_eq!(seen, Some(ScratchSweepReport::default()));
        assert_eq!(held.path(), first);
        assert!(!lock_is_free(&first.join(OWNER_LOCK_FILE)));
        let names: Vec<_> = std::fs::read_dir(root.path())
            .expect("list")
            .map(|e| e.expect("entry").file_name())
            .collect();
        assert_eq!(names, vec![first.file_name().expect("name").to_owned()]);
    }

    /// The container shape: a process starts, writes scratch into its default
    /// directory and stops without cleanup; a process started again under
    /// the same id removes that directory and reports it on its one startup
    /// sweep line.
    ///
    /// Distinguishing: a sweep that skips every sibling named for its own id
    /// leaves the first run's directory and reports `removed=0`.
    #[test]
    fn a_restarted_container_reclaims_its_previous_directory() {
        let root = tempfile::tempdir().expect("tempdir");
        let (out, _, _) = establish(default_in(root.path()), None, &available(1 << 30));
        let first_run = out.expect("startup").expect("established");
        let first = first_run.path().expect("a directory");
        std::fs::write(first.join("extent"), vec![0u8; 100]).expect("write");
        drop(first_run);
        assert!(first.join("extent").is_file(), "stopped without cleanup");

        let (out, _, log) = establish(default_in(root.path()), None, &available(1 << 30));
        let second_run = out.expect("startup").expect("established");
        let second = second_run.path().expect("a directory");
        assert_ne!(second, first);
        assert_eq!(default_scratch_dir_pid(&file_name(&second)), Some(PID));
        assert!(!first.exists(), "the previous run's directory is removed");
        let sweep_lines: Vec<_> = log
            .lines("INFO")
            .into_iter()
            .filter(|line| line.contains("reclaimed stale default scratch directories"))
            .collect();
        assert_eq!(sweep_lines.len(), 1, "{sweep_lines:?}");
        assert_eq!(field(&sweep_lines[0], "removed"), "1");
        assert_eq!(field(&sweep_lines[0], "removed_bytes"), "100");
        assert_eq!(
            field(&sweep_lines[0], "removed_dirs"),
            format!("[{:?}]", first)
        );
    }

    /// A sibling with no owner lock file is left, and the sweep creates no
    /// lock file in it.
    ///
    /// Distinguishing: an open with `create(true)`, as the sweep had, creates
    /// the file and removes the sibling.
    #[test]
    fn a_sibling_without_an_owner_lock_is_left_and_gets_none() {
        let root = tempfile::tempdir().expect("tempdir");
        let bare = sibling(
            root.path(),
            &file_name(&named(root.path(), 4_000_000_008, 8)),
        );
        std::fs::write(bare.join("extent"), b"x").expect("write");

        let report = sweep_stale_default_scratch_dirs(root.path(), None, own_uid()).expect("sweep");
        assert!(bare.join("extent").is_file());
        assert!(!bare.join(OWNER_LOCK_FILE).exists());
        assert!(!bare.join("ravel-scratch.lock").exists());
        assert_eq!(report.skipped, vec![(bare, SkipReason::NoOwnerLock)]);
    }

    /// A sibling another user owns is left without its lock being opened,
    /// simulated by sweeping as another uid.
    ///
    /// Distinguishing: dropping the owner check removes the sibling.
    #[test]
    fn a_sibling_another_user_owns_is_left() {
        let root = tempfile::tempdir().expect("tempdir");
        let foreign = stale_sibling(
            root.path(),
            &file_name(&named(root.path(), 4_000_000_009, 9)),
        );
        let other_uid = own_uid().wrapping_add(1);

        let report = sweep_stale_default_scratch_dirs(root.path(), None, other_uid).expect("sweep");
        assert!(foreign.join(OWNER_LOCK_FILE).is_file());
        assert_eq!(
            report.skipped,
            vec![(foreign, SkipReason::NotOwned(own_uid()))]
        );
        assert!(report.removed.is_empty());
    }

    /// An owner lock that is a symlink is not followed: the sweep neither
    /// opens nor locks its target, and the sibling is left.
    ///
    /// Distinguishing: an open without `O_NOFOLLOW` locks the target file
    /// and removes the sibling.
    #[test]
    fn a_symlinked_owner_lock_is_not_followed() {
        let root = tempfile::tempdir().expect("tempdir");
        let target = root.path().join("victim");
        std::fs::write(&target, b"keep").expect("write");
        let dir = sibling(
            root.path(),
            &file_name(&named(root.path(), 4_000_000_010, 10)),
        );
        std::os::unix::fs::symlink(&target, dir.join(OWNER_LOCK_FILE)).expect("symlink");

        let report = sweep_stale_default_scratch_dirs(root.path(), None, own_uid()).expect("sweep");
        assert!(dir.is_dir());
        assert_eq!(std::fs::read(&target).expect("read"), b"keep");
        assert!(lock_is_free(&target));
        assert_eq!(report.skipped.len(), 1, "{:?}", report.skipped);
        assert!(
            matches!(&report.skipped[0].1, SkipReason::Error(e) if e.starts_with("open owner lock")),
            "{:?}",
            report.skipped
        );
    }

    /// Near-miss names (the previous id-only shape among them), a matching
    /// name that is a file, and a matching name that is a symlink to a
    /// directory are all untouched, and none is reported. Nothing is created
    /// in the symlink's target.
    ///
    /// Distinguishing: a filter that matches the prefix only removes the
    /// near-miss directories; a sweep that follows the symlink removes the
    /// target's contents.
    #[test]
    fn near_miss_names_files_and_symlinks_are_untouched() {
        let root = tempfile::tempdir().expect("tempdir");
        let mut kept = Vec::new();
        for name in [
            "ravel-maintain-scratch-12",
            "ravel-maintain-scratch-abc",
            "ravel-maintain-scratch-12-old",
            "ravel-maintain-scratch-012-00000000000000ff",
            "ravel-maintain-scratch-12-00000000000000FF",
            "other-dir",
        ] {
            let dir = stale_sibling(root.path(), name);
            std::fs::write(dir.join("data"), b"keep").expect("write");
            kept.push(dir.join("data"));
        }
        let file = named(root.path(), 4_000_000_005, 11);
        std::fs::write(&file, b"a file").expect("write");
        let target = sibling(root.path(), "target");
        std::fs::write(target.join("data"), b"keep").expect("write");
        let link = named(root.path(), 4_000_000_006, 12);
        std::os::unix::fs::symlink(&target, &link).expect("symlink");

        let report = sweep_stale_default_scratch_dirs(root.path(), None, own_uid()).expect("sweep");
        for path in &kept {
            assert!(path.is_file(), "{}", path.display());
        }
        assert!(file.is_file());
        assert!(link.exists());
        assert!(target.join("data").is_file());
        assert!(!target.join(OWNER_LOCK_FILE).exists());
        assert!(!target.join("ravel-scratch.lock").exists());
        assert_eq!(report, ScratchSweepReport::default());
    }
}
