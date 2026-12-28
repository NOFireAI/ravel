//! This process's own cgroup, for its memory limit and its headroom.
//!
//! `/proc/self/cgroup` names the cgroup and `/proc/self/mountinfo` names where
//! its hierarchy is mounted. Together they give a chain of directories: the
//! process's own cgroup, then each parent up to the mount point. Reading files
//! at the root of `/sys/fs/cgroup` instead finds the process's own limit only
//! when that root is the process's own cgroup, as in a private cgroup
//! namespace; a systemd unit with `MemoryMax=` and no namespace sits below it.
//!
//! The chain ends at the mount point, so a limit set above the root of a
//! private cgroup namespace, or above a bind-mounted cgroup, is not visible
//! here and is not accounted for.
//!
//! When several mounts of the hierarchy hold the process's own cgroup, the
//! chain is built under the one with the shortest root, whose directories reach
//! furthest up: a bind mount of the cgroup alone would hide its ancestors'
//! limits.

use std::path::{Path, PathBuf};

use crate::config::parse_cgroup_memory_limit;

const PROC_SELF_CGROUP: &str = "proc/self/cgroup";
const PROC_SELF_MOUNTINFO: &str = "proc/self/mountinfo";
const FALLBACK_V2_DIR: &str = "sys/fs/cgroup";
const FALLBACK_V1_DIR: &str = "sys/fs/cgroup/memory";

/// Which cgroup hierarchy accounts this process's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CgroupVersion {
    /// The v1 `memory` controller's hierarchy. A hybrid host is this one.
    V1,
    /// The unified v2 hierarchy.
    V2,
}

impl CgroupVersion {
    fn limit_file(self) -> &'static str {
        match self {
            Self::V1 => "memory.limit_in_bytes",
            Self::V2 => "memory.max",
        }
    }

    fn usage_file(self) -> &'static str {
        match self {
            Self::V1 => "memory.usage_in_bytes",
            Self::V2 => "memory.current",
        }
    }

    /// The `memory.stat` key of the inactive file pages the headroom adds back.
    fn inactive_file_key(self) -> &'static str {
        match self {
            Self::V1 => "total_inactive_file",
            Self::V2 => "inactive_file",
        }
    }
}

/// Why the chain is one of the fixed directories instead of the process's own
/// cgroup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CgroupFallback {
    /// `/proc/self/cgroup` could not be read.
    CgroupFileUnreadable,
    /// `/proc/self/cgroup` has neither a v1 `memory` line nor a `0::` line, or
    /// the line it has does not carry an absolute path.
    CgroupFileUnparsed,
    /// The cgroup path has a `..` component, as for a cgroup outside this
    /// process's cgroup namespace (cgroup_namespaces(7)).
    ParentComponentInPath,
    /// `/proc/self/mountinfo` could not be read.
    MountInfoUnreadable,
    /// No well-formed line of `/proc/self/mountinfo` mounts the hierarchy.
    NoMatchingMount,
    /// The hierarchy is mounted, but no mount's root is the cgroup path or an
    /// ancestor of it.
    MountRootNotPrefix,
    /// A mount's root is the cgroup path or an ancestor of it, but the
    /// directory of the process's own cgroup exists under no such mount.
    LeafMissing,
}

/// A finite memory limit and the cgroup directory that sets it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CgroupLimit {
    /// The limit in bytes.
    pub bytes: u64,
    /// The directory whose limit file holds it.
    pub dir: PathBuf,
}

/// This process's cgroup chain under a filesystem root (`/` for the process
/// itself, a fixture directory in a test).
#[derive(Debug, Clone)]
pub struct CgroupMemory {
    root: PathBuf,
    /// What `/proc/self/cgroup` held when `chain` was resolved; `None` when it
    /// could not be read.
    resolved_from: Option<Vec<u8>>,
    chain: Chain,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Chain {
    version: CgroupVersion,
    /// Leaf first, mount point last.
    dirs: Vec<PathBuf>,
    fallback: Option<CgroupFallback>,
}

impl CgroupMemory {
    /// Resolve the chain of the process that `<root>/proc/self` describes.
    ///
    /// When that is not possible the chain is one fixed directory and
    /// [`fallback`](Self::fallback) says why: `<root>/sys/fs/cgroup` read as
    /// v2 if its `memory.max` is finite now, else `<root>/sys/fs/cgroup/memory`
    /// read as v1, whether or not that directory exists.
    pub fn resolve(root: impl Into<PathBuf>) -> Self {
        let root = root.into();
        let contents = std::fs::read(root.join(PROC_SELF_CGROUP)).ok();
        Self::resolve_from(root, contents)
    }

    fn resolve_from(root: PathBuf, contents: Option<Vec<u8>>) -> Self {
        let chain = match resolve_own_chain(&root, contents.as_deref()) {
            Ok(chain) => chain,
            Err(reason) => fallback_chain(&root, reason),
        };
        Self {
            root,
            resolved_from: contents,
            chain,
        }
    }

    /// The smallest finite limit over the chain as its files read now, from
    /// the directory nearest the leaf when several hold it. A directory whose
    /// limit file is missing or not finite is skipped.
    pub fn limit(&self) -> Option<CgroupLimit> {
        // `min_by_key` keeps the first of equal minima.
        self.limited_dirs()
            .into_iter()
            .min_by_key(|limit| limit.bytes)
    }

    /// Each directory of the chain that carries a finite limit now, with that
    /// limit, in chain order: nearest the leaf first.
    pub fn limited_dirs(&self) -> Vec<CgroupLimit> {
        let version = self.chain.version;
        self.chain
            .dirs
            .iter()
            .filter_map(|dir| {
                Some(CgroupLimit {
                    bytes: read_limit(dir, version)?,
                    dir: dir.clone(),
                })
            })
            .collect()
    }

    /// The memory left under the chain's limits, counting inactive file pages
    /// as free: the smallest of limit plus inactive file pages minus usage over
    /// the directories with a finite limit, each term read from one directory.
    /// A limited directory whose usage or stat file is missing or malformed is
    /// left out; `None` when no directory gives a term.
    ///
    /// Every file is read on each call. The chain is resolved again first when
    /// `/proc/self/cgroup` no longer holds what the chain was resolved from,
    /// so a process moved to another cgroup is followed.
    pub fn headroom_bytes(&mut self) -> Option<u64> {
        self.follow_move();
        let version = self.chain.version;
        self.chain
            .dirs
            .iter()
            .filter_map(|dir| read_headroom(dir, version))
            .min()
    }

    /// The chain's directories, the process's own cgroup first and the mount
    /// point last.
    pub fn dirs(&self) -> &[PathBuf] {
        &self.chain.dirs
    }

    /// The hierarchy the chain is in.
    pub fn version(&self) -> CgroupVersion {
        self.chain.version
    }

    /// Why the chain is a fixed directory, or `None` when it is the process's
    /// own.
    pub fn fallback(&self) -> Option<CgroupFallback> {
        self.chain.fallback
    }

    fn follow_move(&mut self) {
        let Ok(contents) = std::fs::read(self.root.join(PROC_SELF_CGROUP)) else {
            return;
        };
        if self.resolved_from.as_deref() != Some(contents.as_slice()) {
            *self = Self::resolve_from(std::mem::take(&mut self.root), Some(contents));
        }
    }
}

fn resolve_own_chain(root: &Path, contents: Option<&[u8]>) -> Result<Chain, CgroupFallback> {
    let contents = contents.ok_or(CgroupFallback::CgroupFileUnreadable)?;
    let (version, cgroup_path) = parse_proc_cgroup(&String::from_utf8_lossy(contents))
        .ok_or(CgroupFallback::CgroupFileUnparsed)?;
    let cgroup_path: Vec<&str> = components(&cgroup_path).collect();
    if cgroup_path.contains(&"..") {
        return Err(CgroupFallback::ParentComponentInPath);
    }

    // Lossy, so one unrelated mount with a name that is not UTF-8 does not
    // hide the cgroup mount.
    let mountinfo = std::fs::read(root.join(PROC_SELF_MOUNTINFO))
        .map_err(|_| CgroupFallback::MountInfoUnreadable)?;
    let mounts = parse_mountinfo(&String::from_utf8_lossy(&mountinfo), version);
    if mounts.is_empty() {
        return Err(CgroupFallback::NoMatchingMount);
    }
    let mut chosen: Option<(usize, Vec<PathBuf>)> = None;
    let mut root_is_prefix = false;
    for mount in &mounts {
        let mount_root: Vec<&str> = components(&mount.root).collect();
        let Some(below) = cgroup_path.strip_prefix(mount_root.as_slice()) else {
            continue;
        };
        root_is_prefix = true;
        // Strictly shorter, so the first mount in the file wins a tie.
        if chosen
            .as_ref()
            .is_some_and(|(shortest, _)| mount_root.len() >= *shortest)
        {
            continue;
        }
        let mut dir = root.to_path_buf();
        dir.extend(components(&mount.mount_point));
        let mut dirs = vec![dir.clone()];
        for component in below {
            dir.push(component);
            dirs.push(dir.clone());
        }
        if dir.is_dir() {
            chosen = Some((mount_root.len(), dirs));
        }
    }
    let Some((_, mut dirs)) = chosen else {
        return Err(if root_is_prefix {
            CgroupFallback::LeafMissing
        } else {
            CgroupFallback::MountRootNotPrefix
        });
    };
    dirs.reverse();
    Ok(Chain {
        version,
        dirs,
        fallback: None,
    })
}

fn fallback_chain(root: &Path, reason: CgroupFallback) -> Chain {
    let v2 = root.join(FALLBACK_V2_DIR);
    let (version, dir) = if read_limit(&v2, CgroupVersion::V2).is_some() {
        (CgroupVersion::V2, v2)
    } else {
        (CgroupVersion::V1, root.join(FALLBACK_V1_DIR))
    };
    Chain {
        version,
        dirs: vec![dir],
        fallback: Some(reason),
    }
}

fn components(path: &str) -> impl Iterator<Item = &str> {
    path.split('/').filter(|component| !component.is_empty())
}

/// The hierarchy that accounts memory and the process's absolute path in it. A
/// v1 `memory` line wins over a `0::` line wherever each stands: on a hybrid
/// host the controller is bound to v1.
fn parse_proc_cgroup(contents: &str) -> Option<(CgroupVersion, String)> {
    let mut v2_path = None;
    for line in contents.lines() {
        let mut fields = line.splitn(3, ':');
        let (Some(id), Some(controllers), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if controllers.split(',').any(|name| name == "memory") {
            return absolute(path).map(|path| (CgroupVersion::V1, path));
        }
        if id == "0" && controllers.is_empty() && v2_path.is_none() {
            v2_path = Some(path);
        }
    }
    absolute(v2_path?).map(|path| (CgroupVersion::V2, path))
}

fn absolute(path: &str) -> Option<String> {
    path.starts_with('/').then(|| path.to_owned())
}

#[derive(Debug, PartialEq, Eq)]
struct CgroupMount {
    root: String,
    mount_point: String,
}

/// The mounts of `version`'s memory hierarchy, in file order. A line that does
/// not parse is skipped.
fn parse_mountinfo(contents: &str, version: CgroupVersion) -> Vec<CgroupMount> {
    contents
        .lines()
        .filter_map(|line| parse_mountinfo_line(line, version))
        .collect()
}

fn parse_mountinfo_line(line: &str, version: CgroupVersion) -> Option<CgroupMount> {
    // id, parent id, device, root, mount point, mount options, then zero or
    // more optional fields, "-", filesystem type, source, super options.
    let fields: Vec<&str> = line.split(' ').collect();
    let optional = fields.get(6..)?;
    let separator = optional.iter().position(|field| *field == "-")?;
    let [fs_type, _source, super_options] = optional.get(separator + 1..)? else {
        return None;
    };
    let matches = match version {
        CgroupVersion::V2 => *fs_type == "cgroup2",
        CgroupVersion::V1 => {
            *fs_type == "cgroup" && super_options.split(',').any(|option| option == "memory")
        }
    };
    if !matches {
        return None;
    }
    Some(CgroupMount {
        root: decode_octal_escapes(fields.get(3)?)?,
        mount_point: decode_octal_escapes(fields.get(4)?)?,
    })
}

/// Decode `\ooo` escapes (`\040` is a space). A backslash that does not start
/// one is kept. `None` when the decoded bytes are not UTF-8.
fn decode_octal_escapes(field: &str) -> Option<String> {
    let mut decoded = Vec::with_capacity(field.len());
    let mut rest = field.as_bytes();
    while let Some((&first, tail)) = rest.split_first() {
        if let [
            b'\\',
            a @ b'0'..=b'3',
            b @ b'0'..=b'7',
            c @ b'0'..=b'7',
            after @ ..,
        ] = rest
        {
            decoded.push((a - b'0') * 64 + (b - b'0') * 8 + (c - b'0'));
            rest = after;
        } else {
            decoded.push(first);
            rest = tail;
        }
    }
    String::from_utf8(decoded).ok()
}

fn read_limit(dir: &Path, version: CgroupVersion) -> Option<u64> {
    let contents = std::fs::read_to_string(dir.join(version.limit_file())).ok()?;
    parse_cgroup_memory_limit(&contents)
}

fn read_headroom(dir: &Path, version: CgroupVersion) -> Option<u64> {
    let limit = read_limit(dir, version)?;
    let usage: u64 = std::fs::read_to_string(dir.join(version.usage_file()))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let stat = std::fs::read_to_string(dir.join("memory.stat")).ok()?;
    let inactive_file = parse_stat_value(&stat, version.inactive_file_key())?;
    Some(limit.saturating_add(inactive_file).saturating_sub(usage))
}

/// The value of the `memory.stat` line whose whole first token is `key`.
fn parse_stat_value(stat: &str, key: &str) -> Option<u64> {
    stat.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        (fields.next() == Some(key)).then(|| fields.next()?.parse().ok())?
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use proptest::prelude::*;

    use super::*;

    const V2_AT_ROOT: &str =
        "30 25 0:26 / /sys/fs/cgroup rw,nosuid shared:4 - cgroup2 cgroup2 rw,nsdelegate\n";
    const V1_AT_ROOT: &str =
        "33 25 0:30 / /sys/fs/cgroup/memory rw,nosuid shared:7 - cgroup cgroup rw,memory\n";

    struct Fixture {
        root: tempfile::TempDir,
    }

    impl Fixture {
        fn new(proc_cgroup: &str, mountinfo: &str) -> Self {
            let fixture = Self::empty();
            fixture.write(PROC_SELF_CGROUP, proc_cgroup);
            fixture.write(PROC_SELF_MOUNTINFO, mountinfo);
            fixture
        }

        fn empty() -> Self {
            Self {
                root: tempfile::tempdir().expect("temporary root"),
            }
        }

        fn path(&self, relative: &str) -> PathBuf {
            self.root.path().join(relative)
        }

        fn mkdir(&self, relative: &str) {
            std::fs::create_dir_all(self.path(relative)).expect("create fixture directory");
        }

        fn write(&self, relative: &str, contents: impl AsRef<[u8]>) {
            let path = self.path(relative);
            std::fs::create_dir_all(path.parent().expect("a parent")).expect("create parent");
            std::fs::write(path, contents).expect("write fixture file");
        }

        /// A v2 cgroup directory with the three files headroom reads.
        fn v2_cgroup(&self, dir: &str, max: &str, current: &str, stat: &str) {
            self.write(&format!("{dir}/memory.max"), max);
            self.write(&format!("{dir}/memory.current"), current);
            self.write(&format!("{dir}/memory.stat"), stat);
        }

        fn resolve(&self) -> CgroupMemory {
            CgroupMemory::resolve(self.root.path())
        }

        #[track_caller]
        fn assert_resolves(
            &self,
            version: CgroupVersion,
            dirs: &[&str],
            fallback: Option<CgroupFallback>,
            limit: Option<(u64, &str)>,
        ) {
            let memory = self.resolve();
            let expected: Vec<PathBuf> = dirs.iter().map(|dir| self.path(dir)).collect();
            assert_eq!(memory.dirs(), expected);
            assert_eq!(memory.version(), version);
            assert_eq!(memory.fallback(), fallback);
            let expected = limit.map(|(bytes, dir)| CgroupLimit {
                bytes,
                dir: self.path(dir),
            });
            assert_eq!(memory.limit(), expected);
        }

        /// Both fixed files are finite: v2 is read first. Without the v2 file,
        /// and again with it unlimited, the v1 path is read.
        #[track_caller]
        fn assert_falls_back(&self, reason: CgroupFallback) {
            self.write("sys/fs/cgroup/memory.max", "700000000\n");
            self.write("sys/fs/cgroup/memory/memory.limit_in_bytes", "600000000\n");
            self.assert_resolves(
                CgroupVersion::V2,
                &["sys/fs/cgroup"],
                Some(reason),
                Some((700_000_000, "sys/fs/cgroup")),
            );
            let v1 = || {
                self.assert_resolves(
                    CgroupVersion::V1,
                    &["sys/fs/cgroup/memory"],
                    Some(reason),
                    Some((600_000_000, "sys/fs/cgroup/memory")),
                );
            };
            self.write("sys/fs/cgroup/memory.max", "max\n");
            v1();
            std::fs::remove_file(self.path("sys/fs/cgroup/memory.max")).expect("remove memory.max");
            v1();
        }
    }

    const UNIT: &str = "sys/fs/cgroup/system.slice/ravel.service";
    const SLICE: &str = "sys/fs/cgroup/system.slice";
    const MOUNT: &str = "sys/fs/cgroup";
    const V1_MOUNT: &str = "sys/fs/cgroup/memory";

    /// The systemd unit with no cgroup namespace, with these two limit files.
    fn systemd_unit(unit_max: &str, slice_max: &str) -> Fixture {
        let fixture = Fixture::new("0::/system.slice/ravel.service\n", V2_AT_ROOT);
        fixture.write(&format!("{UNIT}/memory.max"), unit_max);
        fixture.write(&format!("{SLICE}/memory.max"), slice_max);
        fixture
    }

    #[track_caller]
    fn assert_systemd_limit(fixture: &Fixture, bytes: u64, dir: &str) {
        fixture.assert_resolves(
            CgroupVersion::V2,
            &[UNIT, SLICE, MOUNT],
            None,
            Some((bytes, dir)),
        );
    }

    #[test]
    fn systemd_unit_without_namespace_reads_its_own_limit() {
        let fixture = systemd_unit("1992294400\n", "max\n");
        // 3,983,164 kB is 4,078,759,936 bytes.
        fixture.write("proc/meminfo", "MemTotal:        3983164 kB\n");
        assert_eq!(
            crate::config::host_memory_total_bytes_at(fixture.root.path()),
            Some(1_992_294_400)
        );
        assert_systemd_limit(&fixture, 1_992_294_400, UNIT);

        // The fixture's MemTotal is the figure without the limit.
        fixture.write(&format!("{UNIT}/memory.max"), "max\n");
        assert_eq!(
            crate::config::host_memory_total_bytes_at(fixture.root.path()),
            Some(4_078_759_936)
        );
    }

    #[test]
    fn a_limit_only_on_the_slice_is_read() {
        assert_systemd_limit(&systemd_unit("max\n", "3000000000\n"), 3_000_000_000, SLICE);
    }

    #[test]
    fn a_smaller_ancestor_limit_wins() {
        let fixture = systemd_unit("3000000000\n", "2000000000\n");
        assert_systemd_limit(&fixture, 2_000_000_000, SLICE);
    }

    #[test]
    fn a_larger_ancestor_limit_does_not_win() {
        let fixture = systemd_unit("2000000000\n", "3000000000\n");
        assert_systemd_limit(&fixture, 2_000_000_000, UNIT);
    }

    #[test]
    fn equal_limits_report_the_directory_nearest_the_leaf() {
        let fixture = systemd_unit("2000000000\n", "2000000000\n");
        assert_systemd_limit(&fixture, 2_000_000_000, UNIT);
    }

    #[test]
    fn no_finite_limit_is_none() {
        let fixture = systemd_unit("max\n", "max\n");
        fixture.assert_resolves(CgroupVersion::V2, &[UNIT, SLICE, MOUNT], None, None);
    }

    #[test]
    fn a_v2_private_namespace_is_a_chain_of_the_mount_point() {
        let fixture = Fixture::new("0::/\n", V2_AT_ROOT);
        fixture.write("sys/fs/cgroup/memory.max", "1500000000\n");
        fixture.assert_resolves(
            CgroupVersion::V2,
            &[MOUNT],
            None,
            Some((1_500_000_000, MOUNT)),
        );
    }

    #[test]
    fn a_v1_bind_mounted_cgroup_strips_the_mount_root() {
        let fixture = Fixture::new(
            "7:memory:/docker/abc\n",
            "33 25 0:30 /docker/abc /sys/fs/cgroup/memory ro master:7 - cgroup cgroup rw,memory\n",
        );
        fixture.write(&format!("{V1_MOUNT}/memory.limit_in_bytes"), "1100000000\n");
        fixture.assert_resolves(
            CgroupVersion::V1,
            &[V1_MOUNT],
            None,
            Some((1_100_000_000, V1_MOUNT)),
        );
    }

    #[test]
    fn a_child_of_a_bind_mounted_cgroup_keeps_its_own_part_of_the_path() {
        let fixture = Fixture::new(
            "7:memory:/docker/abc/child\n",
            "33 25 0:30 /docker/abc /sys/fs/cgroup/memory ro - cgroup cgroup rw,memory\n",
        );
        let child = "sys/fs/cgroup/memory/child";
        fixture.write(&format!("{child}/memory.limit_in_bytes"), "1100000000\n");
        fixture.assert_resolves(
            CgroupVersion::V1,
            &[child, V1_MOUNT],
            None,
            Some((1_100_000_000, child)),
        );
    }

    #[test]
    fn a_v1_cgroup_without_a_bind_mount_walks_to_the_mount_point() {
        let fixture = Fixture::new("7:memory:/docker/abc\n", V1_AT_ROOT);
        let leaf = "sys/fs/cgroup/memory/docker/abc";
        fixture.write(&format!("{leaf}/memory.limit_in_bytes"), "1200000000\n");
        // The v1 no-limit sentinel, which the root of a v1 hierarchy holds.
        fixture.write(
            &format!("{V1_MOUNT}/memory.limit_in_bytes"),
            "9223372036854771712\n",
        );
        fixture.assert_resolves(
            CgroupVersion::V1,
            &[leaf, "sys/fs/cgroup/memory/docker", V1_MOUNT],
            None,
            Some((1_200_000_000, leaf)),
        );
    }

    #[test]
    fn a_v1_memory_controller_mounted_with_others_is_found() {
        for controllers in ["cpu,memory", "memory,hugetlb"] {
            // The first mount carries an option that only contains the word.
            let mountinfo = format!(
                "32 25 0:29 / /sys/fs/cgroup/other rw - cgroup cgroup rw,name=memory\n\
                 33 25 0:30 / /sys/fs/cgroup/{controllers} rw - cgroup cgroup rw,{controllers}\n"
            );
            let fixture = Fixture::new(
                &format!("8:memory_x:/wrong\n7:{controllers}:/job\n"),
                &mountinfo,
            );
            let mount = format!("sys/fs/cgroup/{controllers}");
            let leaf = format!("{mount}/job");
            fixture.write(&format!("{leaf}/memory.limit_in_bytes"), "1300000000\n");
            fixture.assert_resolves(
                CgroupVersion::V1,
                &[&leaf, &mount],
                None,
                Some((1_300_000_000, &leaf)),
            );
        }
    }

    #[test]
    fn a_hybrid_host_reads_the_v1_memory_hierarchy() {
        let v2 = "42 32 0:28 / /sys/fs/cgroup/unified rw - cgroup2 cgroup2 rw\n";
        for lines in ["0::/job\n7:memory:/job\n", "7:memory:/job\n0::/job\n"] {
            let fixture = Fixture::new(lines, &format!("{v2}{V1_AT_ROOT}"));
            fixture.write("sys/fs/cgroup/unified/job/memory.max", "900000000\n");
            let leaf = "sys/fs/cgroup/memory/job";
            fixture.write(&format!("{leaf}/memory.limit_in_bytes"), "1400000000\n");
            fixture.assert_resolves(
                CgroupVersion::V1,
                &[leaf, V1_MOUNT],
                None,
                Some((1_400_000_000, leaf)),
            );
        }
    }

    #[test]
    fn the_mount_with_the_shortest_prefix_root_is_taken() {
        let fixture = Fixture::new(
            "0::/a/b\n",
            "30 25 0:26 /x /mnt/x rw - cgroup2 cgroup2 rw\n\
             31 25 0:26 /a /mnt/a rw - cgroup2 cgroup2 rw\n\
             32 25 0:26 / /mnt/all rw - cgroup2 cgroup2 rw\n\
             33 25 0:26 / /mnt/again rw - cgroup2 cgroup2 rw\n",
        );
        fixture.write("mnt/a/b/memory.max", "1500000000\n");
        fixture.write("mnt/all/a/b/memory.max", "1600000000\n");
        // The same root later in the file does not win the tie.
        fixture.write("mnt/again/a/b/memory.max", "1700000000\n");
        fixture.assert_resolves(
            CgroupVersion::V2,
            &["mnt/all/a/b", "mnt/all/a", "mnt/all"],
            None,
            Some((1_600_000_000, "mnt/all/a/b")),
        );

        // Without the leaf under either mount of `/`, the longer root is used.
        for mount in ["mnt/all", "mnt/again"] {
            std::fs::remove_dir_all(fixture.path(mount)).expect("remove the mount's tree");
        }
        fixture.assert_resolves(
            CgroupVersion::V2,
            &["mnt/a/b", "mnt/a"],
            None,
            Some((1_500_000_000, "mnt/a/b")),
        );
    }

    #[test]
    fn a_bind_mount_of_the_own_cgroup_does_not_hide_an_ancestor_limit() {
        let fixture = Fixture::new(
            "0::/a/b\n",
            "30 25 0:26 /a/b /mnt/own rw - cgroup2 cgroup2 rw\n\
             31 25 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
        );
        fixture.write("mnt/own/memory.max", "max\n");
        fixture.write("sys/fs/cgroup/a/b/memory.max", "max\n");
        fixture.write("sys/fs/cgroup/a/memory.max", "1800000000\n");
        fixture.assert_resolves(
            CgroupVersion::V2,
            &["sys/fs/cgroup/a/b", "sys/fs/cgroup/a", MOUNT],
            None,
            Some((1_800_000_000, "sys/fs/cgroup/a")),
        );
    }

    #[test]
    fn limited_dirs_lists_each_finite_limit_in_chain_order() {
        let fixture = systemd_unit("3000000000\n", "2000000000\n");
        let memory = fixture.resolve();
        let limit = |bytes, dir| CgroupLimit {
            bytes,
            dir: fixture.path(dir),
        };
        assert_eq!(
            memory.limited_dirs(),
            [limit(3_000_000_000, UNIT), limit(2_000_000_000, SLICE)]
        );
        // The files are read again on each call.
        fixture.write(&format!("{UNIT}/memory.max"), "max\n");
        fixture.write(&format!("{MOUNT}/memory.max"), "2500000000\n");
        assert_eq!(
            memory.limited_dirs(),
            [limit(2_000_000_000, SLICE), limit(2_500_000_000, MOUNT)]
        );
        fixture.write(&format!("{SLICE}/memory.max"), "max\n");
        fixture.write(&format!("{MOUNT}/memory.max"), "max\n");
        assert_eq!(memory.limited_dirs(), []);
    }

    #[test]
    fn a_mount_point_and_root_with_octal_escapes_are_decoded() {
        let fixture = Fixture::new(
            "0::/my slice/job\n",
            "30 25 0:26 /my\\040slice /mnt/c\\040group\\134x rw - cgroup2 cgroup2 rw\n",
        );
        let leaf = "mnt/c group\\x/job";
        fixture.write(&format!("{leaf}/memory.max"), "1700000000\n");
        fixture.assert_resolves(
            CgroupVersion::V2,
            &[leaf, "mnt/c group\\x"],
            None,
            Some((1_700_000_000, leaf)),
        );
    }

    #[test]
    fn an_unrelated_mount_that_is_not_utf8_does_not_hide_the_cgroup_mount() {
        let fixture = systemd_unit("1992294400\n", "max\n");
        let mut mountinfo = b"29 25 8:1 / /mnt/\xff rw - ext4 /dev/sda1 rw\n".to_vec();
        mountinfo.extend_from_slice(V2_AT_ROOT.as_bytes());
        fixture.write(PROC_SELF_MOUNTINFO, mountinfo);
        assert_systemd_limit(&fixture, 1_992_294_400, UNIT);
    }

    #[test]
    fn a_mount_root_that_is_no_component_prefix_falls_back() {
        let fixture = Fixture::new(
            "7:memory:/docker/abcdef\n",
            "33 25 0:30 /docker/abc /sys/fs/cgroup/memory ro - cgroup cgroup rw,memory\n",
        );
        fixture.assert_falls_back(CgroupFallback::MountRootNotPrefix);
    }

    #[test]
    fn a_parent_component_in_the_cgroup_path_falls_back() {
        let fixture = Fixture::new("0::/../other\n", V2_AT_ROOT);
        // The path would resolve if it were followed.
        fixture.mkdir("sys/fs/other");
        fixture.assert_falls_back(CgroupFallback::ParentComponentInPath);
    }

    #[test]
    fn a_missing_leaf_directory_falls_back() {
        let fixture = Fixture::new("0::/system.slice/gone.service\n", V2_AT_ROOT);
        fixture.mkdir(SLICE);
        fixture.assert_falls_back(CgroupFallback::LeafMissing);
    }

    #[test]
    fn an_unreadable_proc_self_cgroup_falls_back() {
        let fixture = Fixture::empty();
        fixture.write(PROC_SELF_MOUNTINFO, V2_AT_ROOT);
        fixture.assert_falls_back(CgroupFallback::CgroupFileUnreadable);
    }

    #[test]
    fn a_proc_self_cgroup_without_a_usable_line_falls_back() {
        for contents in ["", "3:cpu:/job\n", "0::job\n", "7:memory:\n0::/job\n"] {
            Fixture::new(contents, V2_AT_ROOT)
                .assert_falls_back(CgroupFallback::CgroupFileUnparsed);
        }
    }

    #[test]
    fn an_unreadable_mountinfo_falls_back() {
        let fixture = Fixture::empty();
        fixture.write(PROC_SELF_CGROUP, "0::/\n");
        fixture.assert_falls_back(CgroupFallback::MountInfoUnreadable);
    }

    #[test]
    fn a_mountinfo_without_the_hierarchy_falls_back() {
        for mountinfo in ["", V1_AT_ROOT, "30 25 0:26 / /sys/fs/cgroup rw cgroup2\n"] {
            Fixture::new("0::/\n", mountinfo).assert_falls_back(CgroupFallback::NoMatchingMount);
        }
    }

    #[test]
    fn headroom_is_the_smallest_over_the_chain_each_from_its_own_directory() {
        let fixture = Fixture::new("0::/system.slice/ravel.service\n", V2_AT_ROOT);
        // 8,000 + 500 - 1,000 = 7,500.
        fixture.v2_cgroup(UNIT, "8000\n", "1000\n", "anon 5\ninactive_file 500\n");
        // 10,000 + 300 - 9,000 = 1,300.
        fixture.v2_cgroup(SLICE, "10000\n", "9000\n", "inactive_file 300\n");
        assert_eq!(fixture.resolve().headroom_bytes(), Some(1_300));

        // Every file is read again on the next call.
        let mut memory = fixture.resolve();
        assert_eq!(memory.headroom_bytes(), Some(1_300));
        fixture.write(&format!("{SLICE}/memory.current"), "9100\n");
        assert_eq!(memory.headroom_bytes(), Some(1_200));
        fixture.write(&format!("{SLICE}/memory.stat"), "inactive_file 350\n");
        assert_eq!(memory.headroom_bytes(), Some(1_250));
        fixture.write(&format!("{SLICE}/memory.max"), "max\n");
        assert_eq!(memory.headroom_bytes(), Some(7_500));
    }

    #[test]
    fn headroom_leaves_out_a_limited_directory_it_cannot_read() {
        let fixture = Fixture::new("0::/system.slice/ravel.service\n", V2_AT_ROOT);
        fixture.v2_cgroup(UNIT, "8000\n", "1000\n", "inactive_file 500\n");
        for (current, stat) in [
            ("9000\n", "inactive_file lots\n"),
            ("9000\n", "inactive_file\n"),
            ("9000\n", "total_inactive_file 300\n"),
            ("9000\n", ""),
            ("many\n", "inactive_file 300\n"),
        ] {
            fixture.v2_cgroup(SLICE, "10000\n", current, stat);
            assert_eq!(fixture.resolve().headroom_bytes(), Some(7_500));
        }
        for missing in ["memory.current", "memory.stat"] {
            fixture.v2_cgroup(SLICE, "10000\n", "9000\n", "inactive_file 300\n");
            assert_eq!(fixture.resolve().headroom_bytes(), Some(1_300));
            std::fs::remove_file(fixture.path(&format!("{SLICE}/{missing}"))).expect("remove");
            assert_eq!(fixture.resolve().headroom_bytes(), Some(7_500));
        }
        // The only other term gone too: no directory yields one.
        fixture.write(&format!("{UNIT}/memory.stat"), "");
        assert_eq!(fixture.resolve().headroom_bytes(), None);
    }

    #[test]
    fn headroom_saturates_at_zero_and_does_not_overflow() {
        let fixture = Fixture::new("0::/\n", V2_AT_ROOT);
        fixture.v2_cgroup(MOUNT, "8000\n", "9000\n", "inactive_file 500\n");
        assert_eq!(fixture.resolve().headroom_bytes(), Some(0));
        fixture.v2_cgroup(
            MOUNT,
            "8000\n",
            "1000\n",
            "inactive_file 18446744073709551615\n",
        );
        assert_eq!(fixture.resolve().headroom_bytes(), Some(u64::MAX - 1_000));
    }

    #[test]
    fn headroom_without_a_finite_limit_is_none() {
        let fixture = Fixture::new("0::/system.slice/ravel.service\n", V2_AT_ROOT);
        fixture.v2_cgroup(UNIT, "max\n", "1000\n", "inactive_file 500\n");
        fixture.v2_cgroup(SLICE, "max\n", "9000\n", "inactive_file 300\n");
        assert_eq!(fixture.resolve().headroom_bytes(), None);
    }

    /// Both orders of the two keys, so neither a prefix nor a suffix match
    /// reads the right figure for either version.
    #[test]
    fn headroom_reads_the_stat_key_of_its_version() {
        for stat in [
            "inactive_file 500\ntotal_inactive_file 700\n",
            "total_inactive_file 700\ninactive_file 500\n",
        ] {
            let v2 = Fixture::new("0::/\n", V2_AT_ROOT);
            v2.v2_cgroup(MOUNT, "8000\n", "1000\n", stat);
            assert_eq!(v2.resolve().headroom_bytes(), Some(7_500));

            let v1 = Fixture::new("7:memory:/\n", V1_AT_ROOT);
            v1.write(&format!("{V1_MOUNT}/memory.limit_in_bytes"), "8000\n");
            v1.write(&format!("{V1_MOUNT}/memory.usage_in_bytes"), "1000\n");
            v1.write(&format!("{V1_MOUNT}/memory.stat"), stat);
            assert_eq!(v1.resolve().headroom_bytes(), Some(7_700));
        }
    }

    #[test]
    fn headroom_follows_a_move_to_another_cgroup() {
        let fixture = Fixture::new("0::/a\n", V2_AT_ROOT);
        fixture.v2_cgroup("sys/fs/cgroup/a", "8000\n", "1000\n", "inactive_file 500\n");
        fixture.v2_cgroup("sys/fs/cgroup/b", "6000\n", "2000\n", "inactive_file 100\n");
        let mut memory = fixture.resolve();
        assert_eq!(memory.headroom_bytes(), Some(7_500));

        fixture.write(PROC_SELF_CGROUP, "0::/b\n");
        assert_eq!(memory.headroom_bytes(), Some(4_100));
        assert_eq!(
            memory.dirs(),
            [fixture.path("sys/fs/cgroup/b"), fixture.path(MOUNT)]
        );
        assert_eq!(memory.fallback(), None);

        // Unreadable on a later call: the current chain stays.
        std::fs::remove_file(fixture.path(PROC_SELF_CGROUP)).expect("remove");
        assert_eq!(memory.headroom_bytes(), Some(4_100));
        assert_eq!(memory.fallback(), None);
    }

    /// The mount table is read again only when `/proc/self/cgroup` differs.
    #[test]
    fn headroom_keeps_the_chain_while_proc_self_cgroup_is_unchanged() {
        let fixture = Fixture::new("0::/a\n", V2_AT_ROOT);
        fixture.v2_cgroup("sys/fs/cgroup/a", "8000\n", "1000\n", "inactive_file 500\n");
        let mut memory = fixture.resolve();
        fixture.write(PROC_SELF_MOUNTINFO, "");
        assert_eq!(memory.headroom_bytes(), Some(7_500));
        assert_eq!(memory.fallback(), None);

        fixture.write(PROC_SELF_CGROUP, "0::/a\n3:cpu:/\n");
        assert_eq!(memory.headroom_bytes(), None);
        assert_eq!(memory.fallback(), Some(CgroupFallback::NoMatchingMount));
    }

    #[test]
    fn a_chain_that_fell_back_on_an_unreadable_file_is_resolved_once_it_reads() {
        let fixture = Fixture::empty();
        fixture.write(PROC_SELF_MOUNTINFO, V2_AT_ROOT);
        fixture.v2_cgroup("sys/fs/cgroup/a", "8000\n", "1000\n", "inactive_file 500\n");
        let mut memory = fixture.resolve();
        assert_eq!(
            memory.fallback(),
            Some(CgroupFallback::CgroupFileUnreadable)
        );
        fixture.write(PROC_SELF_CGROUP, "0::/a\n");
        assert_eq!(memory.headroom_bytes(), Some(7_500));
        assert_eq!(memory.fallback(), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn this_process_resolves_to_directories_that_exist() {
        let memory = CgroupMemory::resolve("/");
        assert!(!memory.dirs().is_empty());
        // A fallback chain names a fixed path whether or not it exists.
        if memory.fallback().is_some() {
            return;
        }
        for dir in memory.dirs() {
            assert!(dir.is_dir(), "{} in {memory:?}", dir.display());
        }
    }

    /// Text that is arbitrary, or close to what the kernel writes.
    fn proc_cgroup_text() -> impl Strategy<Value = Vec<u8>> {
        let line = (
            prop_oneof![Just("0"), Just("7"), Just("")],
            prop_oneof![Just(""), Just("memory"), Just("cpu,memory"), Just("cpu")],
            "(/(a|b|\\.\\.|x y)){0,3}/?",
        )
            .prop_map(|(id, controllers, path)| format!("{id}:{controllers}:{path}\n"));
        prop_oneof![
            any::<Vec<u8>>(),
            any::<String>().prop_map(String::into_bytes),
            proptest::collection::vec(line, 0..4).prop_map(|lines| lines.concat().into_bytes()),
        ]
    }

    fn mountinfo_text() -> impl Strategy<Value = Vec<u8>> {
        let line = (
            "(/(a|b|x\\\\040y)){0,2}/?",
            prop_oneof![Just("/m"), Just("/"), Just("/m\\377"), Just("/m\\04")],
            prop_oneof![Just(""), Just("shared:1 "), Just("shared:1 master:2 ")],
            prop_oneof![Just("- "), Just("")],
            prop_oneof![Just("cgroup"), Just("cgroup2"), Just("ext4")],
            prop_oneof![Just("rw,memory"), Just("rw"), Just("")],
        )
            .prop_map(|(root, point, optional, separator, fs_type, options)| {
                format!("1 2 0:3 {root} {point} rw {optional}{separator}{fs_type} none {options}\n")
            });
        prop_oneof![
            any::<Vec<u8>>(),
            any::<String>().prop_map(String::into_bytes),
            proptest::collection::vec(line, 0..4).prop_map(|lines| lines.concat().into_bytes()),
        ]
    }

    proptest! {
        #[test]
        fn parsers_accept_any_string(contents in any::<String>(), field in "[\\\\0-9a-z é]{0,24}") {
            let _ = parse_proc_cgroup(&contents);
            let _ = parse_mountinfo(&contents, CgroupVersion::V1);
            let _ = parse_mountinfo(&contents, CgroupVersion::V2);
            let _ = parse_stat_value(&contents, "inactive_file");
            let _ = decode_octal_escapes(&contents);
            let _ = decode_octal_escapes(&field);
        }

        #[test]
        fn any_proc_contents_resolve_to_a_chain_or_a_typed_fallback(
            proc_cgroup in proc_cgroup_text(),
            mountinfo in mountinfo_text(),
        ) {
            let fixture = Fixture::empty();
            fixture.write(PROC_SELF_CGROUP, proc_cgroup);
            fixture.write(PROC_SELF_MOUNTINFO, mountinfo);
            fixture.mkdir("m/a/b");
            fixture.mkdir("m/x y");
            let memory = fixture.resolve();
            if memory.fallback().is_some() {
                // Neither fixed directory exists, so the v1 path is the chain.
                prop_assert_eq!(memory.version(), CgroupVersion::V1);
                prop_assert_eq!(memory.dirs(), [fixture.path(V1_MOUNT)]);
            } else {
                prop_assert!(!memory.dirs().is_empty());
                for dir in memory.dirs() {
                    prop_assert!(dir.is_dir());
                    prop_assert!(dir.starts_with(fixture.root.path()));
                }
                for pair in memory.dirs().windows(2) {
                    prop_assert_eq!(pair[0].parent(), Some(pair[1].as_path()));
                }
            }
        }

        /// Any well-formed pair of files gives exactly the chain built from
        /// the names: `below` under the mount point, and `above` stripped.
        #[test]
        fn a_well_formed_mount_gives_the_exact_chain(
            above in proptest::collection::vec("[a-z][a-z .:\\\\]{0,6}", 0..3),
            below in proptest::collection::vec("[a-z][a-z .:\\\\]{0,6}", 0..4),
        ) {
            let escape = |name: &String| name.replace('\\', "\\134").replace(' ', "\\040");
            let join = |names: Vec<String>| format!("/{}", names.join("/"));
            let cgroup = join(above.iter().chain(&below).cloned().collect());
            let mount_root = join(above.iter().map(escape).collect());
            let fixture = Fixture::new(
                &format!("0::{cgroup}\n"),
                &format!("30 25 0:26 {mount_root} /m rw shared:4 - cgroup2 cgroup2 rw\n"),
            );
            let mut expected = vec![fixture.path("m")];
            for name in &below {
                expected.push(expected[expected.len() - 1].join(name));
            }
            expected.reverse();
            std::fs::create_dir_all(&expected[0]).expect("create the leaf");
            let memory = fixture.resolve();
            prop_assert_eq!(memory.fallback(), None);
            prop_assert_eq!(memory.version(), CgroupVersion::V2);
            prop_assert_eq!(memory.dirs(), expected);
        }
    }
}
