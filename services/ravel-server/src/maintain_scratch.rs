//! Reclaiming default maintain scratch directories that dead processes left
//! (ADR-3853, scatter default amendment).
//!
//! A `--mode maintain` process without `--maintain-scratch-dir` scratches
//! under `ravel-maintain-scratch-<pid>` in the system temporary directory
//! ([`crate::config::default_maintain_scratch_dir`]). A process restarted
//! under a new id resolves a new directory, so each restart would leave the
//! old one behind. At startup, and only when the default directory is in
//! use, [`sweep_stale_default_scratch_dirs`] removes every sibling the
//! default naming produced whose owner is gone.
//!
//! The owner is gone when the sibling's `ravel-scratch.lock` can be locked
//! (the lock ADR-3853 D2 takes for the life of the process) and, where
//! `/proc` is mounted, no running process has the id in its name. The second
//! check covers a live process that has not yet run its first merge, which
//! is when it takes the lock.

use std::path::{Path, PathBuf};

use crate::config::MaintainScratchDirSource;

/// The name prefix of a default scratch directory; the process id follows.
pub const DEFAULT_SCRATCH_DIR_PREFIX: &str = "ravel-maintain-scratch-";

/// The lock file ravel-maintain's `lock_scratch_dir` holds in a scratch
/// directory for the life of the process that uses it.
const SCRATCH_LOCK_FILE: &str = "ravel-scratch.lock";

/// Why a sweep left a matching sibling in place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkipReason {
    /// Another process holds the sibling's scratch lock.
    Locked,
    /// A running process has the id the sibling is named for.
    ProcessAlive,
    /// The lock could not be opened or taken, or the removal failed.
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
/// is not mounted this answers `false` and the scratch lock alone decides.
pub fn pid_is_alive(pid: u32) -> bool {
    Path::new("/proc/self").exists() && Path::new("/proc").join(pid.to_string()).exists()
}

/// Run the startup sweep for a scratch directory that came from `source`:
/// `None` for a configured directory, which is never swept around, and the
/// sweep's outcome for the default one.
pub fn sweep_for_source(
    source: MaintainScratchDirSource,
    temp_dir: &Path,
    own_pid: u32,
    pid_alive: impl Fn(u32) -> bool,
) -> Option<std::io::Result<ScratchSweepReport>> {
    match source {
        MaintainScratchDirSource::Configured => None,
        MaintainScratchDirSource::Default => Some(sweep_stale_default_scratch_dirs(
            temp_dir, own_pid, pid_alive,
        )),
    }
}

/// Remove every directory directly under `temp_dir` named
/// `ravel-maintain-scratch-<pid>` whose owner is gone, leaving this
/// process's own (`own_pid`) alone.
///
/// A sibling is removed only while this process holds its scratch lock, so a
/// process that holds the lock is never swept. A sibling whose id
/// `pid_alive` reports running is skipped without touching its lock. Entries
/// that are not real directories (files, symlinks) and names that do not
/// match exactly are not touched. An error on one sibling skips that sibling;
/// only a failure to list `temp_dir` fails the sweep.
pub fn sweep_stale_default_scratch_dirs(
    temp_dir: &Path,
    own_pid: u32,
    pid_alive: impl Fn(u32) -> bool,
) -> std::io::Result<ScratchSweepReport> {
    let mut report = ScratchSweepReport::default();
    for entry in std::fs::read_dir(temp_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(pid) = name.to_str().and_then(default_scratch_dir_pid) else {
            continue;
        };
        if pid == own_pid {
            continue;
        }
        let path = entry.path();
        let is_dir = std::fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_dir());
        if !is_dir {
            continue;
        }
        if pid_alive(pid) {
            report.skipped.push((path, SkipReason::ProcessAlive));
            continue;
        }
        match remove_if_unlocked(&path) {
            Ok(Some(bytes)) => {
                report.removed_bytes = report.removed_bytes.saturating_add(bytes);
                report.removed.push(path);
            }
            Ok(None) => report.skipped.push((path, SkipReason::Locked)),
            Err(e) => report
                .skipped
                .push((path, SkipReason::Error(e.to_string()))),
        }
    }
    Ok(report)
}

/// Take `dir`'s scratch lock without blocking and, holding it, remove `dir`.
/// `Ok(None)` when another holder has the lock; otherwise the bytes removed.
fn remove_if_unlocked(dir: &Path) -> std::io::Result<Option<u64>> {
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(SCRATCH_LOCK_FILE))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
        Err(std::fs::TryLockError::Error(e)) => return Err(e),
    }
    let bytes = file_bytes(dir);
    std::fs::remove_dir_all(dir)?;
    drop(lock);
    Ok(Some(bytes))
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
    use super::*;

    fn nobody_alive(_: u32) -> bool {
        false
    }

    fn sibling(root: &Path, name: &str) -> PathBuf {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).expect("create sibling");
        dir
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

    /// A stale sibling with scratch in it is removed, and the report counts
    /// it and the exact bytes of its files, the lock file included.
    #[test]
    fn a_stale_sibling_with_files_is_removed() {
        let root = tempfile::tempdir().expect("tempdir");
        let stale = sibling(root.path(), "ravel-maintain-scratch-4000000001");
        std::fs::create_dir_all(stale.join("rlog-merge-1")).expect("unit dir");
        std::fs::write(stale.join("rlog-merge-1").join("run"), vec![0u8; 1000]).expect("write");
        std::fs::write(stale.join(SCRATCH_LOCK_FILE), b"").expect("lock file");
        std::fs::write(stale.join("extent"), vec![0u8; 24]).expect("write");

        let report = sweep_stale_default_scratch_dirs(root.path(), 1, nobody_alive).expect("sweep");
        assert!(!stale.exists());
        assert_eq!(report.removed, vec![stale]);
        assert_eq!(report.removed_bytes, 1024);
        assert!(report.skipped.is_empty(), "{:?}", report.skipped);
    }

    /// A sibling whose scratch lock is held survives and is reported as
    /// skipped. flock locks conflict between open file descriptions, so the
    /// lock this test holds on a second descriptor stands for another
    /// process's.
    ///
    /// Distinguishing: removing a sibling without taking its lock removes
    /// this one.
    #[test]
    fn a_sibling_whose_lock_is_held_survives() {
        let root = tempfile::tempdir().expect("tempdir");
        let live = sibling(root.path(), "ravel-maintain-scratch-4000000002");
        std::fs::write(live.join("extent"), b"live scratch").expect("write");
        let held = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(live.join(SCRATCH_LOCK_FILE))
            .expect("open lock");
        held.try_lock().expect("hold the lock");

        let report = sweep_stale_default_scratch_dirs(root.path(), 1, nobody_alive).expect("sweep");
        assert!(live.join("extent").is_file());
        assert!(report.removed.is_empty(), "{:?}", report.removed);
        assert_eq!(report.removed_bytes, 0);
        assert_eq!(report.skipped, vec![(live, SkipReason::Locked)]);
        drop(held);
    }

    /// An unlocked sibling named for a running process survives without its
    /// lock being touched, because a live process takes the lock only at its
    /// first merge. This process's own directory survives too.
    #[test]
    fn a_sibling_of_a_running_process_and_our_own_survive() {
        let root = tempfile::tempdir().expect("tempdir");
        let running = sibling(root.path(), "ravel-maintain-scratch-4000000003");
        let own = sibling(root.path(), "ravel-maintain-scratch-4000000004");

        let report = sweep_stale_default_scratch_dirs(root.path(), 4_000_000_004, |pid| {
            pid == 4_000_000_003
        })
        .expect("sweep");
        assert!(running.is_dir());
        assert!(!running.join(SCRATCH_LOCK_FILE).exists());
        assert!(own.is_dir());
        assert!(report.removed.is_empty(), "{:?}", report.removed);
        assert_eq!(report.skipped, vec![(running, SkipReason::ProcessAlive)]);
    }

    /// Near-miss names, a matching name that is a file, and a matching name
    /// that is a symlink to a directory are all untouched, and none is
    /// reported.
    ///
    /// Distinguishing: a filter that matches the prefix only removes the
    /// `-abc` and `-12-old` directories.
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
            let dir = sibling(root.path(), name);
            std::fs::write(dir.join("data"), b"keep").expect("write");
            kept.push(dir.join("data"));
        }
        let file = root.path().join("ravel-maintain-scratch-4000000005");
        std::fs::write(&file, b"a file").expect("write");
        let target = sibling(root.path(), "target");
        std::fs::write(target.join("data"), b"keep").expect("write");
        let link = root.path().join("ravel-maintain-scratch-4000000006");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");

        let report = sweep_stale_default_scratch_dirs(root.path(), 1, nobody_alive).expect("sweep");
        for path in &kept {
            assert!(path.is_file(), "{}", path.display());
        }
        assert!(file.is_file());
        assert!(link.exists());
        assert!(target.join("data").is_file());
        assert!(!target.join(SCRATCH_LOCK_FILE).exists());
        assert_eq!(report, ScratchSweepReport::default());
    }

    /// A configured `--maintain-scratch-dir` runs no sweep: a stale default
    /// sibling in the temporary directory stays. The default source sweeps
    /// the same tree.
    #[test]
    fn a_configured_directory_triggers_no_sweep() {
        let root = tempfile::tempdir().expect("tempdir");
        let stale = sibling(root.path(), "ravel-maintain-scratch-4000000007");

        let none = sweep_for_source(
            MaintainScratchDirSource::Configured,
            root.path(),
            1,
            nobody_alive,
        );
        assert!(none.is_none());
        assert!(stale.is_dir());

        let report = sweep_for_source(
            MaintainScratchDirSource::Default,
            root.path(),
            1,
            nobody_alive,
        )
        .expect("the default source sweeps")
        .expect("sweep");
        assert_eq!(report.removed, vec![stale.clone()]);
        assert!(!stale.exists());
    }
}
