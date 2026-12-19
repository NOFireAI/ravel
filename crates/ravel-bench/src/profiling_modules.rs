//! Maps a raw instruction address to a loaded module, and renders the table of
//! unattributed profile samples (issue #5337).
//!
//! Everything here is pure over text and numbers, so it compiles and is tested
//! without the `profiling` feature. The sampler side that feeds it lives in
//! `profiling.rs`.

use std::collections::BTreeMap;
use std::fmt;

/// Module class for the running executable.
pub const CLASS_EXE: &str = "exe";
/// Module class for the C library.
pub const CLASS_LIBC: &str = "libc";
/// Module class for libgcc (`libgcc_s`).
pub const CLASS_LIBGCC: &str = "libgcc";
/// Module class for libpthread.
pub const CLASS_PTHREAD: &str = "pthread";
/// Module class for the kernel's vDSO.
pub const CLASS_VDSO: &str = "vdso";
/// Module class for any other file-backed mapping.
pub const CLASS_OTHER_LIBRARY: &str = "other_library";
/// Module class for a mapping with no file behind it (heap, stack, mmap).
pub const CLASS_ANONYMOUS: &str = "anonymous";
/// Module class for an address that no mapping contains, or when the mapping
/// table could not be read.
pub const CLASS_UNMAPPED: &str = "unmapped";

/// One line of `/proc/self/maps`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MapEntry {
    pub start: u64,
    pub end: u64,
    pub perms: String,
    /// Offset of the mapping's first byte in the backing file.
    pub offset: u64,
    /// Backing path, a bracketed name such as `[vdso]`, or empty.
    pub path: String,
}

/// A malformed line in a maps table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MapsParseError {
    /// 1-based line number.
    pub line: usize,
    pub reason: String,
}

impl fmt::Display for MapsParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "maps line {}: {}", self.line, self.reason)
    }
}

impl std::error::Error for MapsParseError {}

/// Where an address sits: the mapping's path, the offset of the address inside
/// the mapped file, and the mapping's permissions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Located {
    pub path: String,
    pub offset: u64,
    pub perms: String,
}

/// Splits off the next whitespace-delimited field, returning it and the rest.
fn next_field(s: &str) -> Option<(&str, &str)> {
    let s = s.trim_start();
    if s.is_empty() {
        return None;
    }
    let end = s.find(char::is_whitespace).unwrap_or(s.len());
    Some((&s[..end], &s[end..]))
}

fn parse_line(text: &str) -> Result<MapEntry, String> {
    let (range, rest) = next_field(text).ok_or("empty line")?;
    let (perms, rest) = next_field(rest).ok_or("missing permissions")?;
    let (offset, rest) = next_field(rest).ok_or("missing file offset")?;
    let (_dev, rest) = next_field(rest).ok_or("missing device")?;
    let (_inode, rest) = next_field(rest).ok_or("missing inode")?;
    let (start, end) = range.split_once('-').ok_or("address range has no '-'")?;
    let start = u64::from_str_radix(start, 16).map_err(|_| "start address is not hex")?;
    let end = u64::from_str_radix(end, 16).map_err(|_| "end address is not hex")?;
    if end < start {
        return Err("range ends before it starts".to_string());
    }
    let offset = u64::from_str_radix(offset, 16).map_err(|_| "file offset is not hex")?;
    Ok(MapEntry {
        start,
        end,
        perms: perms.to_string(),
        offset,
        path: rest.trim().to_string(),
    })
}

/// Parses the text of `/proc/self/maps`. The first bad line stops the parse
/// with an error naming its number.
pub fn parse_maps(text: &str) -> Result<Vec<MapEntry>, MapsParseError> {
    text.lines()
        .enumerate()
        .map(|(i, line)| {
            parse_line(line).map_err(|reason| MapsParseError {
                line: i + 1,
                reason,
            })
        })
        .collect()
}

/// The mapping holding `addr`, with the address's offset inside the mapped
/// file (`addr - start + file offset`). `None` when no mapping holds it.
pub fn locate(entries: &[MapEntry], addr: u64) -> Option<Located> {
    let entry = entries.iter().find(|e| e.start <= addr && addr < e.end)?;
    Some(Located {
        path: entry.path.clone(),
        offset: (addr - entry.start).checked_add(entry.offset)?,
        perms: entry.perms.clone(),
    })
}

/// The class of a mapping path. `exe` is the running executable's path as the
/// caller knows it; a path equal to it is class `exe`. The library classes
/// follow the names the sampler's blocklist uses (`libc`, `libgcc`, `pthread`,
/// `vdso`), matched on the file name.
pub fn classify_module(path: &str, exe: &str) -> &'static str {
    if path.is_empty() {
        return CLASS_ANONYMOUS;
    }
    if path == "[vdso]" {
        return CLASS_VDSO;
    }
    if path.starts_with('[') {
        return CLASS_ANONYMOUS;
    }
    if path == exe {
        return CLASS_EXE;
    }
    let name = path.rsplit('/').next().unwrap_or(path);
    if name.starts_with("libc.") || name.starts_with("libc-") {
        CLASS_LIBC
    } else if name.starts_with("libgcc_s") {
        CLASS_LIBGCC
    } else if name.starts_with("libpthread") {
        CLASS_PTHREAD
    } else {
        CLASS_OTHER_LIBRARY
    }
}

/// One frame symbol of a raw sample: its resolved name and instruction address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawSymbol {
    pub name: String,
    pub addr: Option<u64>,
}

/// One distinct sample stack as the sampler reported it, before sampler-frame
/// removal: physical frames innermost first, each frame's symbols innermost
/// inlined function first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawSample {
    pub thread: String,
    pub frames: Vec<Vec<RawSymbol>>,
    pub count: u64,
}

/// One row of the unattributed table: a distinct stack shape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableRow {
    pub count: u64,
    pub thread: String,
    /// Physical frames before sampler-frame removal.
    pub depth_raw: usize,
    /// Physical frames after sampler-frame removal.
    pub depth: usize,
    pub leaf_addr: Option<u64>,
    pub class: &'static str,
    pub module: String,
    pub offset: Option<u64>,
}

/// Rows for the samples that no attributed frame explains, using the same
/// rule as the unattributed share ([`crate::profiling::stack_is_attributed`]
/// over [`crate::profiling::without_sampler_frames`]). Samples with the same
/// thread, depths and leaf address merge into one row. `entries` is `None`
/// when the maps table could not be read; every row is then class `unmapped`.
/// Rows come largest count first.
pub fn unattributed_rows(
    samples: impl IntoIterator<Item = RawSample>,
    entries: Option<&[MapEntry]>,
    exe: &str,
) -> Vec<TableRow> {
    type Key = (String, usize, usize, Option<u64>);
    let mut merged: BTreeMap<Key, u64> = BTreeMap::new();
    for sample in samples {
        let names: Vec<Vec<String>> = sample
            .frames
            .iter()
            .map(|symbols| symbols.iter().map(|s| s.name.clone()).collect())
            .collect();
        let depth_raw = names.len();
        let kept = crate::profiling::without_sampler_frames(names);
        if crate::profiling::stack_is_attributed(kept.iter().flatten()) {
            continue;
        }
        let depth = kept.len();
        let leaf_addr = sample
            .frames
            .get(depth_raw - depth)
            .and_then(|f| f.first())
            .and_then(|s| s.addr);
        let key = (sample.thread, depth_raw, depth, leaf_addr);
        *merged.entry(key).or_default() += sample.count;
    }
    let mut rows: Vec<TableRow> = merged
        .into_iter()
        .map(|((thread, depth_raw, depth, leaf_addr), count)| {
            let located = entries
                .zip(leaf_addr)
                .and_then(|(entries, addr)| locate(entries, addr));
            let (class, module, offset) = match located {
                Some(l) => (classify_module(&l.path, exe), l.path, Some(l.offset)),
                None => (CLASS_UNMAPPED, String::new(), None),
            };
            TableRow {
                count,
                thread,
                depth_raw,
                depth,
                leaf_addr,
                class,
                module,
                offset,
            }
        })
        .collect();
    rows.sort_by_key(|r| std::cmp::Reverse(r.count));
    rows
}

/// Header row of the table, without the line end.
pub const TSV_HEADER: &str = "count\tthread\tdepth_raw\tdepth\tleaf_addr\tclass\tmodule\toffset";

fn tsv_text(s: &str) -> String {
    s.chars()
        .map(|c| {
            if matches!(c, '\t' | '\n' | '\r') {
                ' '
            } else {
                c
            }
        })
        .collect()
}

fn hex_or_none(v: Option<u64>) -> String {
    v.map_or_else(|| "none".to_string(), |v| format!("{v:#x}"))
}

/// The table: header, one row per [`TableRow`], then a footer line
/// `total<TAB><sum of counts>`.
pub fn render_tsv(rows: &[TableRow]) -> String {
    let mut out = String::from(TSV_HEADER);
    out.push('\n');
    let mut total: u64 = 0;
    for row in rows {
        total += row.count;
        let module = if row.module.is_empty() {
            "none".to_string()
        } else {
            tsv_text(&row.module)
        };
        out.push_str(&format!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
            row.count,
            tsv_text(&row.thread),
            row.depth_raw,
            row.depth,
            hex_or_none(row.leaf_addr),
            row.class,
            module,
            hex_or_none(row.offset),
        ));
    }
    out.push_str(&format!("total\t{total}\n"));
    out
}

/// Sample counts per module class, largest first, ties by class name.
pub fn class_totals(rows: &[TableRow]) -> Vec<(&'static str, u64)> {
    let mut by_class: BTreeMap<&'static str, u64> = BTreeMap::new();
    for row in rows {
        *by_class.entry(row.class).or_default() += row.count;
    }
    let mut totals: Vec<_> = by_class.into_iter().collect();
    totals.sort_by_key(|t| std::cmp::Reverse(t.1));
    totals
}

/// `path` with `label` inserted before the extension, so two sessions in one
/// process write different files: `t.tsv` and `ingest` give `t.ingest.tsv`. A
/// path with no extension gets `.label` appended. Characters of the label
/// outside `[A-Za-z0-9_-]` become `_`.
pub fn table_path_for(path: &std::path::Path, label: &str) -> std::path::PathBuf {
    let label: String = label
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    let name = match path.extension() {
        Some(ext) => format!("{stem}.{label}.{}", ext.to_string_lossy()),
        None => format!("{stem}.{label}"),
    };
    path.with_file_name(name)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    const MAPS: &str = "\
55d0a0000000-55d0a0100000 r--p 00000000 fd:01 100 /opt/bench/ingest_bench
55d0a0100000-55d0a0500000 r-xp 00100000 fd:01 100 /opt/bench/ingest_bench
7f1200000000-7f1200200000 r--p 00000000 fd:01 200 /usr/lib/x86_64-linux-gnu/libc.so.6
7f1200200000-7f1200300000 r-xp 00028000 fd:01 200 /usr/lib/x86_64-linux-gnu/libc.so.6
7f12ffff0000-7f12ffff2000 r-xp 00000000 00:00 0                          [vdso]
7f1300000000-7f1300021000 rw-p 00000000 00:00 0
7ffd10000000-7ffd10021000 rw-p 00000000 00:00 0                          [stack]
";

    #[test]
    fn parses_every_mapping_kind() {
        let entries = parse_maps(MAPS).unwrap();
        assert_eq!(entries.len(), 7);
        assert_eq!(entries[1].offset, 0x100000);
        assert_eq!(entries[1].perms, "r-xp");
        assert_eq!(entries[4].path, "[vdso]");
        assert_eq!(entries[5].path, "");
    }

    #[test]
    fn locate_adds_the_file_offset_of_the_second_exe_mapping() {
        let entries = parse_maps(MAPS).unwrap();
        let got = locate(&entries, 0x55d0a0100000 + 0x1234).unwrap();
        assert_eq!(got.path, "/opt/bench/ingest_bench");
        assert_eq!(got.offset, 0x100000 + 0x1234);
        assert_eq!(got.perms, "r-xp");
        let libc = locate(&entries, 0x7f1200200000 + 0x10).unwrap();
        assert_eq!(libc.offset, 0x28000 + 0x10);
    }

    #[test]
    fn address_between_mappings_is_none() {
        let entries = parse_maps(MAPS).unwrap();
        assert_eq!(locate(&entries, 0x7f1200300000), None);
        assert_eq!(locate(&entries, 0x10), None);
    }

    #[test]
    fn malformed_line_names_its_number() {
        let text = format!("{MAPS}not a maps line\n");
        let err = parse_maps(&text).unwrap_err();
        assert_eq!(err.line, 8);
        assert!(err.to_string().contains("line 8"), "{err}");
        let err = parse_maps("zz-10 r-xp 0 00:00 0\n").unwrap_err();
        assert_eq!(err.line, 1);
        assert_eq!(parse_maps("").unwrap(), Vec::new());
    }

    #[test]
    fn classes_follow_the_path() {
        let exe = "/opt/bench/ingest_bench";
        for (path, want) in [
            (exe, CLASS_EXE),
            ("/usr/lib/x86_64-linux-gnu/libc.so.6", CLASS_LIBC),
            ("/lib/libc-2.31.so", CLASS_LIBC),
            ("/lib/libgcc_s.so.1", CLASS_LIBGCC),
            ("/lib/libpthread.so.0", CLASS_PTHREAD),
            ("[vdso]", CLASS_VDSO),
            ("[stack]", CLASS_ANONYMOUS),
            ("", CLASS_ANONYMOUS),
            ("/usr/lib/libz.so.1", CLASS_OTHER_LIBRARY),
        ] {
            assert_eq!(classify_module(path, exe), want, "{path}");
        }
        assert_eq!(
            classify_module("/opt/bench/ingest_bench", "/other"),
            CLASS_OTHER_LIBRARY
        );
    }

    fn sym(name: &str, addr: Option<u64>) -> RawSymbol {
        RawSymbol {
            name: name.to_string(),
            addr,
        }
    }

    fn sample(frames: Vec<Vec<RawSymbol>>, count: u64) -> RawSample {
        RawSample {
            thread: "worker".to_string(),
            frames,
            count,
        }
    }

    #[test]
    fn rows_keep_only_unattributed_stacks_and_sum_to_their_count() {
        let entries = parse_maps(MAPS).unwrap();
        let exe = "/opt/bench/ingest_bench";
        let sampler = || vec![sym("pprof::backtrace::trace", Some(0x1))];
        let samples = vec![
            // attributed: dropped
            sample(vec![vec![sym("ravel::work", Some(0x55d0a0100010))]], 50),
            // unresolved leaf in libc, behind one sampler frame
            sample(
                vec![sampler(), vec![sym("Unknown", Some(0x7f1200200000 + 0x40))]],
                3,
            ),
            // same shape again: merges
            sample(
                vec![sampler(), vec![sym("Unknown", Some(0x7f1200200000 + 0x40))]],
                4,
            ),
            // unresolved, no address
            sample(vec![vec![sym("", None)]], 2),
            // unresolved, address outside every mapping
            sample(vec![vec![sym("[unknown]", Some(0x42))]], 1),
        ];
        let rows = unattributed_rows(samples, Some(&entries), exe);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].count, 7);
        assert_eq!((rows[0].depth_raw, rows[0].depth), (2, 1));
        assert_eq!(rows[0].class, CLASS_LIBC);
        assert_eq!(rows[0].offset, Some(0x28000 + 0x40));
        assert_eq!(rows[1].leaf_addr, None);
        assert_eq!(rows[1].class, CLASS_UNMAPPED);
        assert_eq!(rows[2].class, CLASS_UNMAPPED);
        let tsv = render_tsv(&rows);
        assert!(tsv.starts_with(TSV_HEADER), "{tsv}");
        assert_eq!(tsv.lines().last(), Some("total\t10"));
        assert_eq!(tsv.lines().count(), 1 + 3 + 1);
        assert_eq!(
            class_totals(&rows),
            vec![(CLASS_LIBC, 7), (CLASS_UNMAPPED, 3)]
        );
    }

    #[test]
    fn unreadable_maps_make_every_row_unmapped() {
        let rows = unattributed_rows(
            vec![sample(vec![vec![sym("Unknown", Some(0x55d0a0100010))]], 5)],
            None,
            "/x",
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].class, CLASS_UNMAPPED);
        assert_eq!(rows[0].leaf_addr, Some(0x55d0a0100010));
    }

    #[test]
    fn table_path_gets_the_label_before_the_extension() {
        let p = std::path::Path::new("/tmp/out/t.tsv");
        assert_eq!(
            table_path_for(p, "ingest"),
            std::path::PathBuf::from("/tmp/out/t.ingest.tsv")
        );
        assert_eq!(
            table_path_for(std::path::Path::new("t"), "a b"),
            std::path::PathBuf::from("t.a_b")
        );
    }

    mod prop {
        use super::super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn arbitrary_bytes_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..512)) {
                let text = String::from_utf8_lossy(&bytes);
                if let Ok(entries) = parse_maps(&text) {
                    for e in &entries {
                        let _ = locate(&entries, e.start);
                    }
                }
            }
        }
    }
}
