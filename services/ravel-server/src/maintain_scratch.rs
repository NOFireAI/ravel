//! The default maintain scratch directory: securing it at startup, capping
//! it, and reclaiming the ones dead processes left (ADR-3853, scatter default
//! amendment).
//!
//! A `--mode maintain` process without `--maintain-scratch-dir` or
//! `--no-maintain-scratch-dir` scratches under `ravel-maintain-scratch-<pid>`
//! in the system temporary directory
//! ([`crate::config::default_maintain_scratch_dir`]). That directory is shared
//! and may be read-only or hostile, so the default is best effort
//! ([`establish_maintain_scratch`]): the process uses it only once
//! [`secure_default_scratch_dir`] has created it owner-only, or verified an
//! existing one, and holds its owner lock ([`OWNER_LOCK_FILE`]); otherwise it
//! logs one warning and runs with no scratch directory. No step follows a
//! symlink at the path's final component.
//!
//! A process restarted under a new id resolves a new directory, so each
//! restart would leave the old one behind. Once its own directory is secured,
//! the process removes every sibling the default naming produced that this
//! user owns and whose owner lock it can take
//! ([`sweep_stale_default_scratch_dirs`]).

use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};

use rustix::fs::{Mode, OFlags};
use rustix::io::Errno;

use crate::config::MaintainScratchDirSource;

/// The name prefix of a default scratch directory; the process id follows.
pub const DEFAULT_SCRATCH_DIR_PREFIX: &str = "ravel-maintain-scratch-";

/// The lock file a process holds in its default scratch directory from the
/// moment it secures the directory until it exits. A sweep removes a sibling
/// only while holding that sibling's owner lock, so it never removes a
/// directory a running process has secured.
pub const OWNER_LOCK_FILE: &str = "ravel-scratch-owner.lock";

/// How many times [`secure_default_scratch_dir`] tries before it gives up on
/// a directory whose owner lock another process holds, and the pause between
/// tries. A sweep holds a sibling's lock only while it removes the sibling.
const SECURE_ATTEMPTS: u32 = 5;
const SECURE_RETRY_PAUSE: std::time::Duration = std::time::Duration::from_millis(100);

/// The default scratch directory this process secured, with its owner lock
/// held. Dropping it releases the lock and leaves the directory in place.
#[derive(Debug)]
pub struct DefaultScratchDir {
    path: PathBuf,
    _owner_lock: std::fs::File,
}

impl DefaultScratchDir {
    /// The directory.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Why a sweep left a matching sibling in place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkipReason {
    /// The sibling belongs to another user, whose uid this is.
    NotOwned(u32),
    /// A running process has the id the sibling is named for.
    ProcessAlive,
    /// The sibling has no owner lock file. The sweep does not create one, and
    /// cannot tell a process that died before taking its lock from one that
    /// is taking it now, so it leaves the sibling.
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
/// stand in for each: this process's id and effective uid, whether a process
/// id is running, and the bytes available on a path's filesystem.
pub struct ScratchHost<'a> {
    pub pid: u32,
    pub uid: u32,
    pub pid_alive: &'a dyn Fn(u32) -> bool,
    pub available_bytes: &'a dyn Fn(&Path) -> std::io::Result<u64>,
}

impl ScratchHost<'static> {
    /// This process on this host.
    pub fn system() -> Self {
        ScratchHost {
            pid: std::process::id(),
            uid: rustix::process::geteuid().as_raw(),
            pid_alive: &pid_is_alive,
            available_bytes: &available_bytes,
        }
    }
}

/// The process id a default scratch directory name carries, or `None` when
/// `name` is not exactly `ravel-maintain-scratch-<pid>` as
/// [`crate::config::default_maintain_scratch_dir`] writes it: decimal digits
/// only, no sign, no leading zero, nothing after them.
pub fn default_scratch_dir_pid(name: &str) -> Option<u32> {
    let digits = name.strip_prefix(DEFAULT_SCRATCH_DIR_PREFIX)?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let pid: u32 = digits.parse().ok()?;
    (pid.to_string() == digits).then_some(pid)
}

/// Whether a running process has id `pid`, read from `/proc`. Where `/proc`
/// is not mounted this answers `false` and the owner lock alone decides.
pub fn pid_is_alive(pid: u32) -> bool {
    Path::new("/proc/self").exists() && Path::new("/proc").join(pid.to_string()).exists()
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

/// Set up the scratch directory `resolved` names for a `--mode maintain`
/// process, writing the outcome into `compactor`, and return the default
/// directory's owner lock, which the caller holds for the life of the
/// process.
///
/// A configured directory is created as before and a failure is an error.
/// The default directory is best effort: when it cannot be secured, swept
/// around or capped, this logs one warning naming the reason, clears
/// `compactor.scratch_dir` and returns `Ok(None)`, so the process runs as one
/// with no scratch directory does. Once secured, the sweep runs and, without
/// `--maintain-scratch-max-bytes`, the cap is set to
/// [`default_scratch_cap`] of the bytes available on the directory's
/// filesystem after the sweep.
pub fn establish_maintain_scratch(
    compactor: &mut ravel_maintain::CompactorConfig,
    resolved: Option<(PathBuf, MaintainScratchDirSource)>,
    host: &ScratchHost<'_>,
) -> anyhow::Result<Option<DefaultScratchDir>> {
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
            Ok(held) => Ok(Some(held)),
            Err(reason) => {
                compactor.scratch_dir = None;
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

/// [`establish_maintain_scratch`] for the default directory `dir`: the
/// reason it cannot be used, or its held owner lock.
fn establish_default(
    compactor: &mut ravel_maintain::CompactorConfig,
    dir: &Path,
    host: &ScratchHost<'_>,
) -> Result<DefaultScratchDir, String> {
    let held = secure_default_scratch_dir(dir, host.uid)?;
    if let Some(temp_dir) = dir.parent() {
        match sweep_stale_default_scratch_dirs(temp_dir, host.pid, host.uid, host.pid_alive) {
            Ok(report) => tracing::info!(
                removed = report.removed.len(),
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
    }
    let (max_bytes, max_bytes_source) = match compactor.scratch_max_bytes {
        Some(max_bytes) => (max_bytes, "configured"),
        None => {
            let available = (host.available_bytes)(dir)
                .map_err(|e| format!("statvfs {}: {e}", dir.display()))?;
            let cap = default_scratch_cap(available);
            if cap == 0 {
                return Err(format!(
                    "{} has {available} bytes available, and half of that is no room",
                    dir.display()
                ));
            }
            (cap, "default: half the available bytes")
        }
    };
    compactor.scratch_max_bytes = Some(max_bytes);
    tracing::info!(
        dir = %dir.display(),
        source = MaintainScratchDirSource::Default.name(),
        max_bytes,
        max_bytes_source,
        scatter_route = compactor.rlog_scatter_route,
        "maintenance: scratch directory resolved"
    );
    Ok(held)
}

/// Create the default scratch directory `path` owner-only (0700), or verify
/// the one already there, and take its owner lock: `Err` names why it cannot
/// be used.
///
/// The temporary directory holding `path` must exist and, when other users
/// may write to it, carry the sticky bit, so no other user can rename or
/// remove an entry this user owns. The create fails if anything exists at
/// `path`. An existing path is used only when it is a real directory (not a
/// symlink, which is never followed) owned by `own_uid` with no group or
/// other permission bits. The owner lock is opened inside the directory
/// without following a symlink. Once it is held, `path` must still name the
/// directory it was taken in; a sweep that removed the directory meanwhile
/// sends this round again, up to [`SECURE_ATTEMPTS`] times.
pub fn secure_default_scratch_dir(path: &Path, own_uid: u32) -> Result<DefaultScratchDir, String> {
    let temp_dir = path
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", path.display()))?;
    check_temp_dir(temp_dir)?;
    for attempt in 0..SECURE_ATTEMPTS {
        if attempt > 0 {
            std::thread::sleep(SECURE_RETRY_PAUSE);
        }
        if let Some(held) = secure_once(path, own_uid)? {
            return Ok(held);
        }
    }
    Err(format!(
        "{}: another process held its owner lock on each of {SECURE_ATTEMPTS} attempts",
        path.display()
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

/// One round of [`secure_default_scratch_dir`]: `Ok(None)` when another
/// process holds the owner lock or removed the directory during the round.
fn secure_once(path: &Path, own_uid: u32) -> Result<Option<DefaultScratchDir>, String> {
    match std::fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(format!("create {}: {e}", path.display())),
    }
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(format!("{} is a symlink", path.display()));
        }
        Ok(meta) if !meta.is_dir() => {
            return Err(format!("{} is not a directory", path.display()));
        }
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("stat {}: {e}", path.display())),
    }
    let dir = match open_dir_nofollow(path) {
        Ok(dir) => dir,
        Err(e) if e == Errno::NOENT => return Ok(None),
        Err(e) => {
            return Err(format!(
                "open {} without following a symlink: {e}",
                path.display()
            ));
        }
    };
    let meta = dir
        .metadata()
        .map_err(|e| format!("stat {}: {e}", path.display()))?;
    if meta.uid() != own_uid {
        return Err(format!(
            "{} is owned by uid {}, not this process's uid {own_uid}",
            path.display(),
            meta.uid()
        ));
    }
    if meta.mode() & 0o077 != 0 {
        return Err(format!(
            "{} has mode {:o}: group or other permissions are set",
            path.display(),
            meta.mode() & 0o7777
        ));
    }
    let lock_path = path.join(OWNER_LOCK_FILE);
    let lock = rustix::fs::openat(
        &dir,
        OWNER_LOCK_FILE,
        OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )
    .map(std::fs::File::from)
    .map_err(|e| format!("open {}: {e}", lock_path.display()))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
        Err(std::fs::TryLockError::Error(e)) => {
            return Err(format!("lock {}: {e}", lock_path.display()));
        }
    }
    if !names_dir(path, &meta) {
        return Ok(None);
    }
    Ok(Some(DefaultScratchDir {
        path: path.to_path_buf(),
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
/// `ravel-maintain-scratch-<pid>` whose owner is gone, leaving this
/// process's own (`own_pid`) alone.
///
/// A sibling is examined only through a descriptor opened without following
/// a symlink, and only when it is a directory owned by `own_uid`; one another
/// user owns is skipped. A sibling whose id `pid_alive` reports running is
/// skipped. The sibling's [`OWNER_LOCK_FILE`] is opened without following a
/// symlink and never created: a sibling without one is skipped. The sibling
/// is removed only while the sweep holds that lock and its path still names
/// the directory the lock is in; a process holding the lock is never swept.
/// Entries that are not real directories (files, symlinks) and names that do
/// not match exactly are not touched or reported.
///
/// An error on one sibling skips that sibling. An error reading one entry of
/// the listing skips that entry (a directory stream that ends at its first
/// error ends the walk there); only a failure to open `temp_dir` fails the
/// sweep.
pub fn sweep_stale_default_scratch_dirs(
    temp_dir: &Path,
    own_pid: u32,
    own_uid: u32,
    pid_alive: impl Fn(u32) -> bool,
) -> std::io::Result<ScratchSweepReport> {
    let mut report = ScratchSweepReport::default();
    for entry in std::fs::read_dir(temp_dir)? {
        let Ok(entry) = entry else {
            continue;
        };
        let name = entry.file_name();
        let Some(pid) = name.to_str().and_then(default_scratch_dir_pid) else {
            continue;
        };
        if pid == own_pid {
            continue;
        }
        let path = entry.path();
        match sweep_sibling(&path, pid, own_uid, &pid_alive) {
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
/// a real directory, otherwise the bytes removed or why it was left.
fn sweep_sibling(
    path: &Path,
    pid: u32,
    own_uid: u32,
    pid_alive: &impl Fn(u32) -> bool,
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
    if meta.uid() != own_uid {
        return Some(Err(SkipReason::NotOwned(meta.uid())));
    }
    if pid_alive(pid) {
        return Some(Err(SkipReason::ProcessAlive));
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
