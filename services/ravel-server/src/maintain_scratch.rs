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

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{Arc, Mutex};

    use super::*;

    fn nobody_alive(_: u32) -> bool {
        false
    }

    fn own_uid() -> u32 {
        rustix::process::geteuid().as_raw()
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

    fn host(available: u64) -> impl Fn(&Path) -> std::io::Result<u64> {
        move |_| Ok(available)
    }

    fn establish(
        resolved: Option<(PathBuf, MaintainScratchDirSource)>,
        max_bytes: Option<u64>,
        available: &dyn Fn(&Path) -> std::io::Result<u64>,
    ) -> (
        anyhow::Result<Option<DefaultScratchDir>>,
        ravel_maintain::CompactorConfig,
        CapturedLog,
    ) {
        let mut compactor = ravel_maintain::CompactorConfig {
            scratch_dir: resolved.as_ref().map(|(dir, _)| dir.clone()),
            scratch_max_bytes: max_bytes,
            ..ravel_maintain::CompactorConfig::default()
        };
        let host = ScratchHost {
            pid: 1,
            uid: own_uid(),
            pid_alive: &nobody_alive,
            available_bytes: available,
        };
        let (out, log) = capture(|| establish_maintain_scratch(&mut compactor, resolved, &host));
        (out, compactor, log)
    }

    fn default_in(root: &Path) -> Option<(PathBuf, MaintainScratchDirSource)> {
        Some((
            crate::config::default_maintain_scratch_dir(root, 4_000_000_100),
            MaintainScratchDirSource::Default,
        ))
    }

    /// The name filter matches only what the default naming writes.
    #[test]
    fn only_exact_default_names_carry_a_pid() {
        assert_eq!(default_scratch_dir_pid("ravel-maintain-scratch-7"), Some(7));
        assert_eq!(
            default_scratch_dir_pid("ravel-maintain-scratch-4294967295"),
            Some(u32::MAX)
        );
        for name in [
            "ravel-maintain-scratch-",
            "ravel-maintain-scratch-abc",
            "ravel-maintain-scratch-12-old",
            "ravel-maintain-scratch-12old",
            "ravel-maintain-scratch-012",
            "ravel-maintain-scratch-+12",
            "ravel-maintain-scratch-4294967296",
            "xravel-maintain-scratch-12",
            "ravel-maintain-scratch12",
        ] {
            assert_eq!(default_scratch_dir_pid(name), None, "{name}");
        }
    }

    /// The default directory is created owner-only and its owner lock is
    /// held while the returned value lives, and released when it drops.
    ///
    /// Distinguishing: a create without `mode(0o700)` leaves the directory at
    /// 0755 under the usual umask.
    #[test]
    fn the_default_directory_is_created_owner_only_and_locked() {
        let root = tempfile::tempdir().expect("tempdir");
        let path = root.path().join("ravel-maintain-scratch-4000000101");
        let held = secure_default_scratch_dir(&path, own_uid()).expect("secured");
        assert_eq!(held.path(), path);
        assert_eq!(mode(&path), 0o700);
        assert!(!lock_is_free(&path.join(OWNER_LOCK_FILE)));
        drop(held);
        assert!(lock_is_free(&path.join(OWNER_LOCK_FILE)));

        let again = secure_default_scratch_dir(&path, own_uid())
            .expect("an existing private directory of this user is used");
        assert_eq!(again.path(), path);
    }

    /// A symlink at the default path is neither followed nor used, whether
    /// its target is a private directory of this user or not, and nothing is
    /// created in the target.
    ///
    /// Distinguishing: a create that accepts an existing path through
    /// `create_dir_all` and opens it following symlinks secures the target.
    #[test]
    fn a_symlink_at_the_default_path_is_not_followed() {
        let root = tempfile::tempdir().expect("tempdir");
        let target = sibling(root.path(), "target");
        set_mode(&target, 0o700);
        let path = root.path().join("ravel-maintain-scratch-4000000102");
        std::os::unix::fs::symlink(&target, &path).expect("symlink");

        let err = secure_default_scratch_dir(&path, own_uid()).expect_err("refused");
        assert!(err.contains("is a symlink"), "{err}");
        assert_eq!(
            std::fs::read_dir(&target).expect("list target").count(),
            0,
            "nothing created in the symlink's target"
        );
        assert!(
            std::fs::symlink_metadata(&path)
                .expect("lstat")
                .is_symlink()
        );
    }

    /// An existing directory with any group or other permission bit, or one
    /// another user owns, is not used; a regular file at the path is not
    /// either.
    ///
    /// Distinguishing: dropping the mode check secures the 0750 and 0701
    /// directories; dropping the owner check secures the one checked against
    /// another uid.
    #[test]
    fn an_existing_path_that_is_not_private_is_not_used() {
        let root = tempfile::tempdir().expect("tempdir");
        for (name, dir_mode) in [
            ("ravel-maintain-scratch-4000000103", 0o750),
            ("ravel-maintain-scratch-4000000104", 0o701),
            ("ravel-maintain-scratch-4000000105", 0o720),
        ] {
            let path = sibling(root.path(), name);
            set_mode(&path, dir_mode);
            let err = secure_default_scratch_dir(&path, own_uid()).expect_err("refused");
            assert!(err.contains("group or other permissions"), "{err}");
            assert!(!path.join(OWNER_LOCK_FILE).exists());
        }

        let foreign = sibling(root.path(), "ravel-maintain-scratch-4000000106");
        set_mode(&foreign, 0o700);
        let other_uid = own_uid().wrapping_add(1);
        let err = secure_default_scratch_dir(&foreign, other_uid).expect_err("refused");
        assert!(err.contains("is owned by uid"), "{err}");
        assert!(!foreign.join(OWNER_LOCK_FILE).exists());

        let file = root.path().join("ravel-maintain-scratch-4000000107");
        std::fs::write(&file, b"x").expect("write");
        let err = secure_default_scratch_dir(&file, own_uid()).expect_err("refused");
        assert!(err.contains("is not a directory"), "{err}");
    }

    /// A temporary directory others may write to without the sticky bit is
    /// refused, since another user could rename the default directory away.
    #[test]
    fn a_shared_temp_dir_without_the_sticky_bit_is_refused() {
        let root = tempfile::tempdir().expect("tempdir");
        let shared = sibling(root.path(), "shared");
        set_mode(&shared, 0o777);
        let path = shared.join("ravel-maintain-scratch-4000000108");
        let err = secure_default_scratch_dir(&path, own_uid()).expect_err("refused");
        assert!(err.contains("without the sticky bit"), "{err}");
        assert!(!path.exists());

        set_mode(&shared, 0o1777);
        secure_default_scratch_dir(&path, own_uid()).expect("a sticky shared directory serves");
    }

    /// A directory whose owner lock another process holds (two processes
    /// with one id, in two pid namespaces over one temporary directory) is
    /// not used.
    #[test]
    fn a_directory_whose_owner_lock_is_held_is_not_used() {
        let root = tempfile::tempdir().expect("tempdir");
        let path = root.path().join("ravel-maintain-scratch-4000000109");
        let first = secure_default_scratch_dir(&path, own_uid()).expect("secured");
        let err = secure_default_scratch_dir(&path, own_uid()).expect_err("refused");
        assert!(err.contains("held its owner lock"), "{err}");
        drop(first);
    }

    /// A temporary directory that is missing, is a file or (unless this runs
    /// as root, which writes anywhere) is read-only: the process starts with
    /// no scratch directory and logs exactly one warning, naming the
    /// directory and the reason. The cap is left unset.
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
            let (out, compactor, log) = establish(resolved, None, &host(1 << 30));
            assert!(out.expect("startup goes on").is_none());
            assert_eq!(compactor.scratch_dir, None, "{}", temp_dir.display());
            assert_eq!(compactor.scratch_max_bytes, None);
            let warnings = log.lines("WARN");
            assert_eq!(warnings.len(), 1, "{warnings:?}");
            assert!(
                warnings[0].contains(&dir.display().to_string()),
                "{warnings:?}"
            );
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
        let (out, _, _) = establish(resolved, None, &host(1 << 30));
        let err = out.expect_err("a configured directory is strict");
        assert!(
            err.to_string().contains("maintain scratch directory"),
            "{err:#}"
        );
    }

    /// The default directory's cap is half the bytes available on its
    /// filesystem, rounded down, and the resolved line logs it with the
    /// directory. A configured cap is kept. Half of one byte is no room, and
    /// the process runs without scratch.
    ///
    /// Distinguishing: leaving the cap unset for the default directory fails
    /// the first assertion; a cap of the whole figure fails it too.
    #[test]
    fn the_default_cap_is_half_the_available_bytes() {
        let root = tempfile::tempdir().expect("tempdir");
        let resolved = default_in(root.path());
        let dir = resolved.as_ref().expect("resolved").0.clone();
        let (out, compactor, log) = establish(resolved.clone(), None, &host(10_000_001));
        let held = out.expect("established").expect("secured");
        assert_eq!(compactor.scratch_max_bytes, Some(5_000_000));
        assert_eq!(compactor.scratch_dir.as_deref(), Some(dir.as_path()));
        let resolved_lines: Vec<_> = log
            .lines("INFO")
            .into_iter()
            .filter(|line| line.contains("scratch directory resolved"))
            .collect();
        assert_eq!(resolved_lines.len(), 1, "{resolved_lines:?}");
        assert!(
            resolved_lines[0].contains("max_bytes=5000000")
                && resolved_lines[0].contains(&dir.display().to_string()),
            "{resolved_lines:?}"
        );
        assert!(log.lines("WARN").is_empty());
        drop(held);

        let (out, compactor, _) = establish(resolved.clone(), Some(4096), &host(10_000_001));
        assert!(out.expect("established").is_some());
        assert_eq!(compactor.scratch_max_bytes, Some(4096));

        let (out, compactor, log) = establish(resolved, None, &host(1));
        assert!(out.expect("startup goes on").is_none());
        assert_eq!(
            (compactor.scratch_dir, compactor.scratch_max_bytes),
            (None, None)
        );
        assert_eq!(log.lines("WARN").len(), 1);
        assert_eq!(default_scratch_cap(u64::MAX), u64::MAX / 2);
    }

    /// A configured `--maintain-scratch-dir` runs no sweep and gets no
    /// default cap: a stale default sibling in its parent stays.
    #[test]
    fn a_configured_directory_triggers_no_sweep_and_no_cap() {
        let root = tempfile::tempdir().expect("tempdir");
        let stale = stale_sibling(root.path(), "ravel-maintain-scratch-4000000007");
        let resolved = Some((
            root.path().join("configured"),
            MaintainScratchDirSource::Configured,
        ));
        let (out, compactor, _) = establish(resolved, None, &host(1 << 30));
        assert!(out.expect("established").is_none());
        assert!(stale.is_dir());
        assert_eq!(compactor.scratch_max_bytes, None);
        assert!(root.path().join("configured").is_dir());

        let (out, _, _) = establish(default_in(root.path()), None, &host(1 << 30));
        assert!(out.expect("established").is_some());
        assert!(!stale.exists(), "the default directory sweeps");
    }

    /// A stale sibling with scratch in it is removed, and the report counts
    /// it and the exact bytes of its files, the lock files included.
    #[test]
    fn a_stale_sibling_with_files_is_removed() {
        let root = tempfile::tempdir().expect("tempdir");
        let stale = stale_sibling(root.path(), "ravel-maintain-scratch-4000000001");
        std::fs::create_dir_all(stale.join("rlog-merge-1")).expect("unit dir");
        std::fs::write(stale.join("rlog-merge-1").join("run"), vec![0u8; 1000]).expect("write");
        std::fs::write(stale.join("ravel-scratch.lock"), b"").expect("lock file");
        std::fs::write(stale.join("extent"), vec![0u8; 24]).expect("write");

        let report = sweep_stale_default_scratch_dirs(root.path(), 1, own_uid(), nobody_alive)
            .expect("sweep");
        assert!(!stale.exists());
        assert_eq!(report.removed, vec![stale]);
        assert_eq!(report.removed_bytes, 1024);
        assert!(report.skipped.is_empty(), "{:?}", report.skipped);
    }

    /// A sibling whose owner lock is held survives and is reported as
    /// skipped. flock locks conflict between open file descriptions, so the
    /// lock this test holds stands for another process's.
    ///
    /// Distinguishing: removing a sibling without taking its lock removes
    /// this one.
    #[test]
    fn a_sibling_whose_owner_lock_is_held_survives() {
        let root = tempfile::tempdir().expect("tempdir");
        let live = root.path().join("ravel-maintain-scratch-4000000002");
        let held = secure_default_scratch_dir(&live, own_uid()).expect("secured");
        std::fs::write(live.join("extent"), b"live scratch").expect("write");

        let report = sweep_stale_default_scratch_dirs(root.path(), 1, own_uid(), nobody_alive)
            .expect("sweep");
        assert!(live.join("extent").is_file());
        assert!(report.removed.is_empty(), "{:?}", report.removed);
        assert_eq!(report.removed_bytes, 0);
        assert_eq!(report.skipped, vec![(live, SkipReason::Locked)]);
        drop(held);
    }

    /// A sibling named for a running process survives without its lock being
    /// touched. This process's own directory survives too.
    #[test]
    fn a_sibling_of_a_running_process_and_our_own_survive() {
        let root = tempfile::tempdir().expect("tempdir");
        let running = stale_sibling(root.path(), "ravel-maintain-scratch-4000000003");
        let own = stale_sibling(root.path(), "ravel-maintain-scratch-4000000004");

        let report =
            sweep_stale_default_scratch_dirs(root.path(), 4_000_000_004, own_uid(), |pid| {
                pid == 4_000_000_003
            })
            .expect("sweep");
        assert!(running.is_dir());
        assert!(own.is_dir());
        assert!(report.removed.is_empty(), "{:?}", report.removed);
        assert_eq!(report.skipped, vec![(running, SkipReason::ProcessAlive)]);
    }

    /// A sibling with no owner lock file is left, and the sweep creates no
    /// lock file in it.
    ///
    /// Distinguishing: an open with `create(true)`, as the sweep had, creates
    /// the file and removes the sibling.
    #[test]
    fn a_sibling_without_an_owner_lock_is_left_and_gets_none() {
        let root = tempfile::tempdir().expect("tempdir");
        let bare = sibling(root.path(), "ravel-maintain-scratch-4000000008");
        std::fs::write(bare.join("extent"), b"x").expect("write");

        let report = sweep_stale_default_scratch_dirs(root.path(), 1, own_uid(), nobody_alive)
            .expect("sweep");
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
        let foreign = stale_sibling(root.path(), "ravel-maintain-scratch-4000000009");
        let other_uid = own_uid().wrapping_add(1);

        let report = sweep_stale_default_scratch_dirs(root.path(), 1, other_uid, nobody_alive)
            .expect("sweep");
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
        let dir = sibling(root.path(), "ravel-maintain-scratch-4000000010");
        std::os::unix::fs::symlink(&target, dir.join(OWNER_LOCK_FILE)).expect("symlink");

        let report = sweep_stale_default_scratch_dirs(root.path(), 1, own_uid(), nobody_alive)
            .expect("sweep");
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

    /// Near-miss names, a matching name that is a file, and a matching name
    /// that is a symlink to a directory are all untouched, and none is
    /// reported. Nothing is created in the symlink's target.
    ///
    /// Distinguishing: a filter that matches the prefix only removes the
    /// `-abc` and `-12-old` directories; a sweep that follows the symlink
    /// removes the target's contents.
    #[test]
    fn near_miss_names_files_and_symlinks_are_untouched() {
        let root = tempfile::tempdir().expect("tempdir");
        let mut kept = Vec::new();
        for name in [
            "ravel-maintain-scratch-abc",
            "ravel-maintain-scratch-12-old",
            "ravel-maintain-scratch-012",
            "other-dir",
        ] {
            let dir = stale_sibling(root.path(), name);
            std::fs::write(dir.join("data"), b"keep").expect("write");
            kept.push(dir.join("data"));
        }
        let file = root.path().join("ravel-maintain-scratch-4000000005");
        std::fs::write(&file, b"a file").expect("write");
        let target = sibling(root.path(), "target");
        std::fs::write(target.join("data"), b"keep").expect("write");
        let link = root.path().join("ravel-maintain-scratch-4000000006");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");

        let report = sweep_stale_default_scratch_dirs(root.path(), 1, own_uid(), nobody_alive)
            .expect("sweep");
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
