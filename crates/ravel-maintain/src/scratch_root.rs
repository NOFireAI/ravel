//! The scratch root a unit writes under, and the check an established root
//! passes before a unit writes there (ADR-3853, scatter default amendment).
//!
//! A configured root ([`crate::CompactorConfig::scratch_dir`] alone) is
//! created on demand. An established root
//! ([`crate::CompactorConfig::established_scratch_root`]) is one the embedding
//! process created at a path others can reach, such as the system temporary
//! directory: it is never created here, and a unit writes under it only while
//! the path still names the directory its establish step recorded
//! ([`verify_established_root`]).

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use rustix::fs::{Mode, OFlags};
use rustix::io::Errno;

/// What the establish step recorded about the directory it created.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScratchRootIdentity {
    /// The device the directory is on.
    pub dev: u64,
    /// Its inode on that device.
    pub ino: u64,
    /// The uid that owns it: the process's effective uid.
    pub uid: u32,
}

impl ScratchRootIdentity {
    /// The identity `meta` describes.
    pub fn of(meta: &std::fs::Metadata) -> Self {
        ScratchRootIdentity {
            dev: meta.dev(),
            ino: meta.ino(),
            uid: meta.uid(),
        }
    }
}

/// An established root: its path and the identity recorded when it was
/// created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EstablishedRoot {
    pub path: PathBuf,
    pub identity: ScratchRootIdentity,
}

/// A refusal of the established root `path`, and what was found there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScratchRootRefusal {
    pub path: PathBuf,
    pub found: ScratchRootMismatch,
}

#[derive(Debug, Default)]
struct RootState {
    current: Option<EstablishedRoot>,
    refusal: Option<ScratchRootRefusal>,
}

/// The process's established scratch root, shared by every clone of the
/// [`crate::CompactorConfig`] that carries it. The establish step replaces it
/// ([`Self::replace`]); a unit that finds it changed records the refusal
/// ([`Self::take_refusal`] reads it back).
#[derive(Debug, Default)]
pub struct EstablishedScratchRoot {
    state: Mutex<RootState>,
}

impl EstablishedScratchRoot {
    /// A handle on `root`.
    pub fn new(root: EstablishedRoot) -> Self {
        EstablishedScratchRoot {
            state: Mutex::new(RootState {
                current: Some(root),
                refusal: None,
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, RootState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The root units use now; `None` when the process has none.
    pub fn current(&self) -> Option<EstablishedRoot> {
        self.state().current.clone()
    }

    /// Make `next` the root units use, and forget any recorded refusal.
    pub fn replace(&self, next: Option<EstablishedRoot>) {
        let mut state = self.state();
        state.current = next;
        state.refusal = None;
    }

    /// Record that a unit refused the root `path` for `found`. The first
    /// refusal of the current root is kept; one of a root already replaced is
    /// ignored.
    pub fn record_refusal(&self, path: &Path, found: &ScratchRootMismatch) {
        let mut state = self.state();
        let is_current = state.current.as_ref().is_some_and(|root| root.path == path);
        if is_current && state.refusal.is_none() {
            state.refusal = Some(ScratchRootRefusal {
                path: path.to_path_buf(),
                found: found.clone(),
            });
        }
    }

    /// The refusal recorded against the current root since it was set, once.
    pub fn take_refusal(&self) -> Option<ScratchRootRefusal> {
        self.state().refusal.take()
    }
}

/// What an established root's path named when a unit checked it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScratchRootMismatch {
    /// Nothing is at the path.
    Missing,
    /// A symlink is at the path. It is not followed.
    Symlink,
    /// Something other than a directory is at the path.
    NotADirectory,
    /// Another directory is at the path.
    Replaced { dev: u64, ino: u64 },
    /// The directory belongs to another uid.
    NotOwned { uid: u32 },
    /// The directory carries group or other permission bits.
    Mode { mode: u32 },
    /// The path could not be opened or examined.
    Unreadable(String),
}

impl std::fmt::Display for ScratchRootMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ScratchRootMismatch::Missing => f.write_str("nothing at the path"),
            ScratchRootMismatch::Symlink => f.write_str("a symlink"),
            ScratchRootMismatch::NotADirectory => f.write_str("not a directory"),
            ScratchRootMismatch::Replaced { dev, ino } => {
                write!(f, "another directory (device {dev}, inode {ino})")
            }
            ScratchRootMismatch::NotOwned { uid } => write!(f, "a directory owned by uid {uid}"),
            ScratchRootMismatch::Mode { mode } => {
                write!(f, "a directory with mode {mode:o}, open to group or other")
            }
            ScratchRootMismatch::Unreadable(e) => write!(f, "an unreadable path: {e}"),
        }
    }
}

/// Open `root.path` as a directory without following a symlink at its final
/// component, and return the descriptor only when it is the directory
/// `root.identity` recorded: the same device and inode, owned by the recorded
/// uid, with no group or other permission bits.
pub fn verify_established_root(
    root: &EstablishedRoot,
) -> Result<std::fs::File, ScratchRootMismatch> {
    let dir = match rustix::fs::open(
        &root.path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => std::fs::File::from(fd),
        Err(e) if e == Errno::NOENT => return Err(ScratchRootMismatch::Missing),
        Err(e) if e == Errno::LOOP || e == Errno::NOTDIR => {
            return Err(match std::fs::symlink_metadata(&root.path) {
                Ok(meta) if meta.file_type().is_symlink() => ScratchRootMismatch::Symlink,
                Ok(_) => ScratchRootMismatch::NotADirectory,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => ScratchRootMismatch::Missing,
                Err(e) => ScratchRootMismatch::Unreadable(format!("lstat: {e}")),
            });
        }
        Err(e) => return Err(ScratchRootMismatch::Unreadable(format!("open: {e}"))),
    };
    let meta = dir
        .metadata()
        .map_err(|e| ScratchRootMismatch::Unreadable(format!("stat: {e}")))?;
    if meta.dev() != root.identity.dev || meta.ino() != root.identity.ino {
        return Err(ScratchRootMismatch::Replaced {
            dev: meta.dev(),
            ino: meta.ino(),
        });
    }
    if meta.uid() != root.identity.uid {
        return Err(ScratchRootMismatch::NotOwned { uid: meta.uid() });
    }
    if meta.mode() & 0o077 != 0 {
        return Err(ScratchRootMismatch::Mode {
            mode: meta.mode() & 0o7777,
        });
    }
    Ok(dir)
}

/// The root one unit writes under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ScratchRoot {
    /// [`crate::CompactorConfig::scratch_dir`], created on demand.
    Configured(PathBuf),
    /// The established root current when the unit started.
    Established(EstablishedRoot),
}

impl ScratchRoot {
    pub(crate) fn path(&self) -> &Path {
        match self {
            ScratchRoot::Configured(path) => path,
            ScratchRoot::Established(root) => &root.path,
        }
    }

    pub(crate) fn established(&self) -> Option<&EstablishedRoot> {
        match self {
            ScratchRoot::Configured(_) => None,
            ScratchRoot::Established(root) => Some(root),
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn established(path: &Path) -> EstablishedRoot {
        let meta = std::fs::symlink_metadata(path).expect("stat");
        EstablishedRoot {
            path: path.to_path_buf(),
            identity: ScratchRootIdentity::of(&meta),
        }
    }

    fn private_dir(path: &Path) {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .expect("mkdir");
    }

    #[test]
    fn the_recorded_directory_verifies() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("root");
        private_dir(&path);
        verify_established_root(&established(&path)).expect("the same directory");
    }

    /// A chmod of the recorded directory opening it to group or other is a
    /// mismatch; so is a recorded uid the directory no longer has.
    #[test]
    fn mode_and_owner_are_checked() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("root");
        private_dir(&path);
        let root = established(&path);
        let mut other = root.clone();
        other.identity.uid = root.identity.uid.wrapping_add(1);
        assert_eq!(
            verify_established_root(&other).expect_err("owner"),
            ScratchRootMismatch::NotOwned {
                uid: root.identity.uid
            }
        );
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o750)).expect("chmod");
        assert_eq!(
            verify_established_root(&root).expect_err("mode"),
            ScratchRootMismatch::Mode { mode: 0o750 }
        );
    }

    /// A refusal is kept once per current root, is ignored for a root
    /// already replaced, and is forgotten by a replace.
    #[test]
    fn a_refusal_is_recorded_once_for_the_current_root() {
        let first = EstablishedRoot {
            path: PathBuf::from("/a"),
            identity: ScratchRootIdentity {
                dev: 1,
                ino: 2,
                uid: 3,
            },
        };
        let handle = EstablishedScratchRoot::new(first.clone());
        handle.record_refusal(Path::new("/other"), &ScratchRootMismatch::Missing);
        assert_eq!(handle.take_refusal(), None);
        handle.record_refusal(Path::new("/a"), &ScratchRootMismatch::Missing);
        handle.record_refusal(Path::new("/a"), &ScratchRootMismatch::Symlink);
        assert_eq!(
            handle.take_refusal(),
            Some(ScratchRootRefusal {
                path: PathBuf::from("/a"),
                found: ScratchRootMismatch::Missing
            })
        );
        assert_eq!(handle.take_refusal(), None);
        handle.record_refusal(Path::new("/a"), &ScratchRootMismatch::Missing);
        handle.replace(None);
        assert_eq!(handle.take_refusal(), None);
        assert_eq!(handle.current(), None);
    }
}
