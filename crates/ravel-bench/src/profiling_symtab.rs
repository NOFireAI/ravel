//! Names a runtime address in the running executable from the executable's
//! own ELF symbol table, for the profile stacks pprof leaves unnamed (issue
//! #5337).
//!
//! pprof unwinds from `.eh_frame`. Code with no unwind entry, such as the
//! hand-written assembly of the `blake3` crate, stops the unwinder at the
//! interrupted frame, and pprof's resolution gives that stack one frame named
//! `Unknown`. The function is still in the executable's `.symtab`, so
//! [`ExeSymbols`] reads it from there. Only ELF64 little-endian images are
//! read; anything else gives no name.
//!
//! Everything here is safe Rust over bytes. Nothing in this module keeps it
//! out of a signal handler: that it runs only after the sampler has stopped
//! is the caller's guarantee (`snapshot` in `profiling.rs` drops the
//! profiler guard before anything is resolved, and [`ExeSymbols`] is loaded
//! lazily inside that resolution's lookup).
//!
//! A name given here describes one address. pprof keeps one sample's
//! instruction pointers per stored stack, so a caller that names a stored
//! stack from its leaf names every sample merged into it (see
//! `crates/ravel-bench/PROFILING.md`, "Leaves named from the symbol table").

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use crate::profiling_modules::{
    MapEntry, locate, parse_maps, signal_leaf_index, unattributed_kept_depth,
};

const PT_LOAD: u32 = 1;
const SHT_SYMTAB: u32 = 2;
const SHT_DYNSYM: u32 = 11;
const STT_NOTYPE: u8 = 0;
const STT_FUNC: u8 = 2;
const SHN_UNDEF: u16 = 0;
const SHF_EXECINSTR: u64 = 0x4;
const EHDR_SIZE: usize = 64;
const PHDR_SIZE: usize = 56;
const SHDR_SIZE: usize = 64;
const SYM_SIZE: usize = 24;

/// One `PT_LOAD` program header: where a run of file bytes is mapped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoadSegment {
    pub offset: u64,
    pub vaddr: u64,
    pub filesz: u64,
}

/// What addresses a symbol covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Extent {
    /// A `FUNC` symbol with a size: `[st_value, st_value + st_size)`.
    Sized,
    /// A `FUNC` symbol of size 0: its own address only.
    Exact,
    /// A size-0 `NOTYPE` symbol in an executable section, the label
    /// hand-written assembly leaves when it declares no type or size: from
    /// its address to the start of the next indexed symbol (a `FUNC` symbol
    /// or another label), or to its section's end when none follows in it.
    /// Other symbols, such as an `OBJECT` or a sized `NOTYPE`, do not end
    /// it.
    Label,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FuncSymbol {
    start: u64,
    /// Exclusive end.
    end: u64,
    extent: Extent,
    name: String,
}

/// The `PT_LOAD` segments and code symbols of one ELF64 little-endian
/// image, indexed for lookup by virtual address.
#[derive(Clone, Debug, Default)]
pub struct ElfSymbols {
    loads: Vec<LoadSegment>,
    /// Sorted by start address.
    funcs: Vec<FuncSymbol>,
    /// `reach[i]` is the largest exclusive end among `funcs[..=i]`.
    reach: Vec<u64>,
}

fn u16_at(b: &[u8], off: usize) -> Result<u16, String> {
    b.get(off..off + 2)
        .and_then(|s| s.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| format!("read of 2 bytes at {off} past the end"))
}

fn u32_at(b: &[u8], off: usize) -> Result<u32, String> {
    b.get(off..off + 4)
        .and_then(|s| s.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| format!("read of 4 bytes at {off} past the end"))
}

fn u64_at(b: &[u8], off: usize) -> Result<u64, String> {
    b.get(off..off + 8)
        .and_then(|s| s.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| format!("read of 8 bytes at {off} past the end"))
}

fn table_len(count: u64, entry: usize) -> Result<usize, String> {
    usize::try_from(count)
        .ok()
        .and_then(|n| n.checked_mul(entry))
        .ok_or_else(|| "table size overflows usize".to_string())
}

/// A section header's type, file offset, size and linked section.
struct Section {
    kind: u32,
    flags: u64,
    addr: u64,
    offset: u64,
    size: u64,
    link: u32,
}

impl ElfSymbols {
    /// Parses an image held in memory.
    pub fn from_image(image: &[u8]) -> Result<Self, String> {
        Self::parse(&mut |offset, len| {
            usize::try_from(offset)
                .ok()
                .and_then(|start| image.get(start..start.checked_add(len)?))
                .map(<[u8]>::to_vec)
                .ok_or_else(|| format!("{len} bytes at {offset} lie past the image end"))
        })
    }

    /// Parses the file at `path`, reading only its headers and symbol and
    /// string tables.
    pub fn from_file(path: &Path) -> Result<Self, String> {
        let mut file = std::fs::File::open(path)
            .map_err(|err| format!("cannot open {}: {err}", path.display()))?;
        let file_len = file
            .metadata()
            .map_err(|err| format!("cannot stat {}: {err}", path.display()))?
            .len();
        Self::parse(&mut |offset, len| {
            let end = offset.checked_add(len as u64);
            if end.is_none_or(|end| end > file_len) {
                return Err(format!(
                    "{len} bytes at {offset} lie past the {file_len}-byte file"
                ));
            }
            let mut buf = vec![0u8; len];
            file.seek(SeekFrom::Start(offset))
                .and_then(|_| file.read_exact(&mut buf))
                .map_err(|err| format!("cannot read {len} bytes at {offset}: {err}"))?;
            Ok(buf)
        })
    }

    /// Parses through `read(offset, len)`, which returns exactly `len` bytes
    /// at file offset `offset` or an error.
    fn parse(read: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>) -> Result<Self, String> {
        let ehdr = read(0, EHDR_SIZE).map_err(|err| format!("no ELF64 header: {err}"))?;
        if ehdr.get(..4) != Some(b"\x7fELF".as_slice()) {
            return Err("image is not ELF (no \\x7fELF magic)".to_string());
        }
        if ehdr.get(4) != Some(&2) || ehdr.get(5) != Some(&1) {
            return Err("image is not ELF64 little-endian".to_string());
        }
        let phoff = u64_at(&ehdr, 0x20)?;
        let shoff = u64_at(&ehdr, 0x28)?;
        let phentsize = usize::from(u16_at(&ehdr, 0x36)?);
        let phnum = u64::from(u16_at(&ehdr, 0x38)?);
        let shentsize = usize::from(u16_at(&ehdr, 0x3A)?);
        let mut shnum = u64::from(u16_at(&ehdr, 0x3C)?);

        let mut loads = Vec::new();
        if phnum > 0 {
            if phentsize < PHDR_SIZE {
                return Err(format!("e_phentsize is {phentsize}, too small for ELF64"));
            }
            let table = read(phoff, table_len(phnum, phentsize)?)?;
            for chunk in table.chunks_exact(phentsize) {
                if u32_at(chunk, 0)? == PT_LOAD {
                    loads.push(LoadSegment {
                        offset: u64_at(chunk, 0x08)?,
                        vaddr: u64_at(chunk, 0x10)?,
                        filesz: u64_at(chunk, 0x20)?,
                    });
                }
            }
        }

        if shoff == 0 {
            return Ok(Self::index(loads, Vec::new()));
        }
        if shentsize < SHDR_SIZE {
            return Err(format!("e_shentsize is {shentsize}, too small for ELF64"));
        }
        if shnum == 0 {
            // Extended numbering: the count is section 0's sh_size.
            shnum = u64_at(&read(shoff, shentsize)?, 0x20)?;
        }
        let table = read(shoff, table_len(shnum, shentsize)?)?;
        let mut sections = Vec::new();
        for chunk in table.chunks_exact(shentsize) {
            sections.push(Section {
                kind: u32_at(chunk, 0x04)?,
                flags: u64_at(chunk, 0x08)?,
                addr: u64_at(chunk, 0x10)?,
                offset: u64_at(chunk, 0x18)?,
                size: u64_at(chunk, 0x20)?,
                link: u32_at(chunk, 0x28)?,
            });
        }
        let symtab = sections
            .iter()
            .find(|s| s.kind == SHT_SYMTAB)
            .or_else(|| sections.iter().find(|s| s.kind == SHT_DYNSYM));
        let Some(symtab) = symtab else {
            return Ok(Self::index(loads, Vec::new()));
        };
        let strtab = usize::try_from(symtab.link)
            .ok()
            .and_then(|i| sections.get(i))
            .ok_or_else(|| format!("symbol table links to missing section {}", symtab.link))?;
        let syms = read(
            symtab.offset,
            table_len(symtab.size / SYM_SIZE as u64, SYM_SIZE)?,
        )?;
        let strings = read(strtab.offset, table_len(strtab.size, 1)?)?;

        let mut funcs = Vec::new();
        for sym in syms.as_chunks::<SYM_SIZE>().0 {
            let kind = sym.get(4).copied().unwrap_or(0) & 0xf;
            let shndx = u16_at(sym, 6)?;
            if shndx == SHN_UNDEF {
                continue;
            }
            let name_at = usize::try_from(u32_at(sym, 0)?).unwrap_or(usize::MAX);
            let Some(tail) = strings.get(name_at..) else {
                continue;
            };
            let len = tail.iter().position(|&b| b == 0).unwrap_or(tail.len());
            let name = String::from_utf8_lossy(&tail[..len]).into_owned();
            // Any name with a leading `$` is skipped, on every architecture
            // and for every symbol type: on ARM it marks a mapping symbol
            // (`$x`, `$d`), a local size-0 NOTYPE symbol that is not a
            // function. Rust identifiers cannot contain `$` and mangled Rust
            // symbols start with `_ZN` or `_R`, so only an `export_name`
            // starting with `$`, or a C identifier starting with `$` (a GCC
            // extension), would be skipped.
            if name.is_empty() || name.starts_with('$') {
                continue;
            }
            let start = u64_at(sym, 8)?;
            let size = u64_at(sym, 16)?;
            let (extent, end) = match (kind, size) {
                (STT_FUNC, 0) => (Extent::Exact, start.saturating_add(1)),
                (STT_FUNC, size) => (Extent::Sized, start.saturating_add(size)),
                (STT_NOTYPE, 0) => {
                    let Some(section) = sections.get(usize::from(shndx)) else {
                        continue;
                    };
                    let section_end = section.addr.saturating_add(section.size);
                    if section.flags & SHF_EXECINSTR == 0
                        || start < section.addr
                        || start >= section_end
                    {
                        continue;
                    }
                    (Extent::Label, section_end)
                }
                _ => continue,
            };
            funcs.push(FuncSymbol {
                start,
                end,
                extent,
                name,
            });
        }
        Ok(Self::index(loads, funcs))
    }

    fn index(loads: Vec<LoadSegment>, mut funcs: Vec<FuncSymbol>) -> Self {
        funcs.sort_by(|a, b| a.start.cmp(&b.start).then_with(|| a.name.cmp(&b.name)));
        let next_starts: Vec<Option<u64>> = funcs
            .iter()
            .map(|f| {
                let after = funcs.partition_point(|g| g.start <= f.start);
                funcs.get(after).map(|g| g.start)
            })
            .collect();
        for (f, next) in funcs.iter_mut().zip(next_starts) {
            if let (Extent::Label, Some(next)) = (f.extent, next) {
                f.end = f.end.min(next);
            }
        }
        let mut reach = Vec::with_capacity(funcs.len());
        let mut max = 0u64;
        for f in &funcs {
            max = max.max(f.end);
            reach.push(max);
        }
        ElfSymbols {
            loads,
            funcs,
            reach,
        }
    }

    /// Number of symbols indexed: `FUNC` symbols and code labels, neither
    /// named with a leading `$`.
    pub fn len(&self) -> usize {
        self.funcs.len()
    }

    /// Whether no symbol was indexed.
    pub fn is_empty(&self) -> bool {
        self.funcs.is_empty()
    }

    /// The virtual address of file offset `offset`: `offset - p_offset +
    /// p_vaddr` of the `PT_LOAD` segment whose file bytes hold it.
    pub fn vaddr_of_offset(&self, offset: u64) -> Option<u64> {
        let seg = self
            .loads
            .iter()
            .find(|s| s.offset <= offset && offset - s.offset < s.filesz)?;
        (offset - seg.offset).checked_add(seg.vaddr)
    }

    /// The name of the symbol holding `vaddr`, by the first rule that
    /// gives one:
    ///
    /// 1. a `FUNC` symbol whose `[st_value, st_value + st_size)` holds it,
    ///    the one starting last when several do;
    /// 2. a `FUNC` symbol of size 0 at exactly `vaddr`;
    /// 3. a size-0 `NOTYPE` symbol in an executable section at or before
    ///    `vaddr`, with no other indexed symbol (a `FUNC` symbol or another
    ///    such label) starting after it and at or before `vaddr`, and `vaddr`
    ///    inside the same section. A symbol that is not indexed, such as an
    ///    `OBJECT` or a sized `NOTYPE`, does not end the label, so code with
    ///    no indexed symbol after it is named up to the section end.
    ///
    /// No symbol whose name starts with `$` is indexed: on aarch64 those are
    /// the mapping symbols `$x` and `$d`, which would otherwise match rule 3.
    pub fn name_at_vaddr(&self, vaddr: u64) -> Option<&str> {
        let upto = self.funcs.partition_point(|f| f.start <= vaddr);
        let mut exact = None;
        let mut label = None;
        for i in (0..upto).rev() {
            if self.reach.get(i).is_none_or(|&r| r <= vaddr) {
                break;
            }
            let f = self.funcs.get(i)?;
            if vaddr >= f.end {
                continue;
            }
            match f.extent {
                Extent::Sized => return Some(&f.name),
                Extent::Exact => {
                    exact = exact.or(Some(f.name.as_str()));
                }
                Extent::Label => {
                    label = label.or(Some(f.name.as_str()));
                }
            }
        }
        exact.or(label)
    }
}

/// The name of the executable function holding runtime address `addr`:
/// the mapping in `maps` that holds it must be backed by `exe`, its file
/// offset is converted to a virtual address through the `PT_LOAD` headers,
/// and the address is looked up in `symbols`.
pub fn name_at_runtime<'a>(
    maps: &[MapEntry],
    exe: &str,
    symbols: &'a ElfSymbols,
    addr: u64,
) -> Option<&'a str> {
    let located = locate(maps, addr)?;
    if located.path != exe {
        return None;
    }
    symbols.name_at_vaddr(symbols.vaddr_of_offset(located.offset)?)
}

/// The running executable's mappings and symbol table, read once.
#[derive(Clone, Debug)]
pub struct ExeSymbols {
    exe: String,
    maps: Vec<MapEntry>,
    symbols: ElfSymbols,
}

impl ExeSymbols {
    /// Reads `/proc/self/maps` and the symbol table of
    /// [`std::env::current_exe`].
    pub fn load() -> Result<Self, String> {
        let exe = std::env::current_exe().map_err(|err| format!("no current_exe: {err}"))?;
        let maps = std::fs::read_to_string("/proc/self/maps")
            .map_err(|err| format!("cannot read /proc/self/maps: {err}"))
            .and_then(|text| parse_maps(&text).map_err(|err| err.to_string()))?;
        let symbols = ElfSymbols::from_file(&exe)?;
        Ok(ExeSymbols {
            exe: exe.display().to_string(),
            maps,
            symbols,
        })
    }

    /// See [`name_at_runtime`].
    pub fn name_at(&self, addr: u64) -> Option<&str> {
        name_at_runtime(&self.maps, &self.exe, &self.symbols, addr)
    }

    /// The executable's path as `/proc/self/maps` is matched against it.
    pub fn exe(&self) -> &str {
        &self.exe
    }

    /// The indexed symbol table.
    pub fn symbols(&self) -> &ElfSymbols {
        &self.symbols
    }
}

/// How to give one stack's interrupted frame a name: put a frame holding
/// `name` at resolved position `at`, replacing the frame there when
/// `replace`, inserting it otherwise (the interrupted frame resolved to no
/// symbol and pprof dropped it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeafRename {
    pub at: usize,
    pub replace: bool,
    pub name: String,
}

impl LeafRename {
    /// Applies the rename to a stack's resolved frames. Returns `false`, and
    /// leaves `frames` as it was, when `at` lies outside them.
    pub fn apply<T>(&self, frames: &mut Vec<Vec<T>>, symbol: T) -> bool {
        if self.replace {
            match frames.get_mut(self.at) {
                Some(frame) => {
                    *frame = vec![symbol];
                    true
                }
                None => false,
            }
        } else if self.at <= frames.len() {
            frames.insert(self.at, vec![symbol]);
            true
        } else {
            false
        }
    }
}

/// The leaf address of one captured stack and, for an unattributed stack,
/// the rename that names its interrupted frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeafNaming {
    pub leaf_addr: Option<u64>,
    pub rename: Option<LeafRename>,
}

/// Finds the interrupted frame of one captured stack and, when the stack is
/// unattributed and `lookup` names that frame's address, how to rename it.
///
/// `frames` is the stack as pprof resolved it, `ips` the captured instruction
/// pointers innermost first, and `resolved_len` is as for
/// [`signal_leaf_index`]. The leaf address is found for an unattributed
/// stack, and for any other when `want_leaf` is set. An attributed stack is
/// never renamed, and neither is a stack with no interrupted frame or whose
/// leaf `lookup` does not name.
pub fn name_leaf(
    frames: &[Vec<String>],
    ips: &[u64],
    mut resolved_len: impl FnMut(&[usize]) -> usize,
    want_leaf: bool,
    lookup: &mut dyn FnMut(u64) -> Option<String>,
) -> LeafNaming {
    let unattributed = unattributed_kept_depth(frames).0;
    let none = LeafNaming {
        leaf_addr: None,
        rename: None,
    };
    if !(unattributed || want_leaf) {
        return none;
    }
    let Some(leaf) = signal_leaf_index(ips.len(), &mut resolved_len) else {
        return none;
    };
    let Some(&addr) = ips.get(leaf) else {
        return none;
    };
    let mut naming = LeafNaming {
        leaf_addr: Some(addr),
        rename: None,
    };
    if !unattributed {
        return naming;
    }
    let Some(name) = lookup(addr) else {
        return naming;
    };
    let mut indices: Vec<usize> = (0..leaf).collect();
    let at = resolved_len(&indices);
    indices.push(leaf);
    let replace = resolved_len(&indices) > at;
    naming.rename = Some(LeafRename { at, replace, name });
    naming
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
pub(crate) mod tests {
    use super::*;

    /// One `PT_LOAD` at file offset 0x1000, mapped at 0x401000, so a file
    /// offset is never its own virtual address.
    pub(crate) const LOAD_OFFSET: u64 = 0x1000;
    pub(crate) const LOAD_VADDR: u64 = 0x40_1000;
    pub(crate) const LOAD_SIZE: u64 = 0x1000;

    /// Section indices of the synthetic image.
    const TEXT: u16 = 1;
    const DATA: u16 = 4;

    /// `(name, st_value, st_size, st_info, st_shndx)` of the synthetic
    /// image's symbols. `.text` spans the whole `PT_LOAD`, 0x401000 to
    /// 0x402000; `.data` starts at 0x402000.
    pub(crate) const SYMBOLS: [(&str, u64, u64, u8, u16); 8] = [
        ("first_fn", 0x40_1100, 0x40, STT_FUNC, TEXT),
        ("second_fn", 0x40_1200, 0x80, STT_FUNC, TEXT),
        ("zero_size_fn", 0x40_1300, 0, STT_FUNC, TEXT),
        // An object, not a function: never a name.
        ("a_global", 0x40_1400, 0x100, 1, TEXT),
        // Hand-written assembly: no type and no size, as blake3's are.
        (
            "blake3_compress_in_place_avx512",
            0x40_1600,
            0,
            STT_NOTYPE,
            TEXT,
        ),
        ("after_label_fn", 0x40_1900, 0x10, STT_FUNC, TEXT),
        ("tail_label", 0x40_1f00, 0, STT_NOTYPE, TEXT),
        // A label outside code: never a name.
        ("data_label", 0x40_2010, 0, STT_NOTYPE, DATA),
    ];

    /// A synthetic ELF64 LE image: header, one `PT_LOAD`, section headers
    /// for `.text`, `.symtab` with [`SYMBOLS`], its `.strtab`, and `.data`.
    /// A decoy function sits at the file offset (as a virtual address) of
    /// `first_fn`, so a lookup that skips the `PT_LOAD` conversion names
    /// the decoy instead.
    pub(crate) fn image() -> Vec<u8> {
        let mut symbols: Vec<(&str, u64, u64, u8, u16)> = SYMBOLS.to_vec();
        symbols.push(("decoy_at_file_offset", 0x1100, 0x40, STT_FUNC, TEXT));
        image_with(&symbols)
    }

    /// The synthetic image's layout with `symbols` as its `.symtab`.
    fn image_with(symbols: &[(&str, u64, u64, u8, u16)]) -> Vec<u8> {
        let mut strtab = vec![0u8];
        let mut symtab = vec![0u8; SYM_SIZE];
        for (name, value, size, info, shndx) in symbols {
            let name_off = strtab.len() as u32;
            strtab.extend_from_slice(name.as_bytes());
            strtab.push(0);
            let mut sym = vec![0u8; SYM_SIZE];
            sym[0..4].copy_from_slice(&name_off.to_le_bytes());
            sym[4] = *info;
            sym[6..8].copy_from_slice(&shndx.to_le_bytes());
            sym[8..16].copy_from_slice(&value.to_le_bytes());
            sym[16..24].copy_from_slice(&size.to_le_bytes());
            symtab.extend_from_slice(&sym);
        }
        let phoff = EHDR_SIZE;
        let symtab_off = phoff + PHDR_SIZE;
        let strtab_off = symtab_off + symtab.len();
        let shoff = strtab_off + strtab.len();
        let mut img = vec![0u8; EHDR_SIZE];
        img[0..4].copy_from_slice(b"\x7fELF");
        img[4] = 2;
        img[5] = 1;
        img[6] = 1;
        img[0x20..0x28].copy_from_slice(&(phoff as u64).to_le_bytes());
        img[0x28..0x30].copy_from_slice(&(shoff as u64).to_le_bytes());
        img[0x36..0x38].copy_from_slice(&(PHDR_SIZE as u16).to_le_bytes());
        img[0x38..0x3A].copy_from_slice(&1u16.to_le_bytes());
        img[0x3A..0x3C].copy_from_slice(&(SHDR_SIZE as u16).to_le_bytes());
        img[0x3C..0x3E].copy_from_slice(&5u16.to_le_bytes());
        let mut ph = vec![0u8; PHDR_SIZE];
        ph[0..4].copy_from_slice(&PT_LOAD.to_le_bytes());
        ph[4..8].copy_from_slice(&5u32.to_le_bytes());
        ph[0x08..0x10].copy_from_slice(&LOAD_OFFSET.to_le_bytes());
        ph[0x10..0x18].copy_from_slice(&LOAD_VADDR.to_le_bytes());
        ph[0x18..0x20].copy_from_slice(&LOAD_VADDR.to_le_bytes());
        ph[0x20..0x28].copy_from_slice(&LOAD_SIZE.to_le_bytes());
        ph[0x28..0x30].copy_from_slice(&LOAD_SIZE.to_le_bytes());
        img.extend_from_slice(&ph);
        img.extend_from_slice(&symtab);
        img.extend_from_slice(&strtab);
        let section = |kind: u32, flags: u64, addr: u64, off: u64, size: u64, link: u32| {
            let mut sh = vec![0u8; SHDR_SIZE];
            sh[4..8].copy_from_slice(&kind.to_le_bytes());
            sh[0x08..0x10].copy_from_slice(&flags.to_le_bytes());
            sh[0x10..0x18].copy_from_slice(&addr.to_le_bytes());
            sh[0x18..0x20].copy_from_slice(&off.to_le_bytes());
            sh[0x20..0x28].copy_from_slice(&size.to_le_bytes());
            sh[0x28..0x2C].copy_from_slice(&link.to_le_bytes());
            sh
        };
        const PROGBITS: u32 = 1;
        const ALLOC: u64 = 0x2;
        const WRITE: u64 = 0x1;
        img.extend_from_slice(&section(0, 0, 0, 0, 0, 0));
        img.extend_from_slice(&section(
            PROGBITS,
            ALLOC | SHF_EXECINSTR,
            LOAD_VADDR,
            LOAD_OFFSET,
            LOAD_SIZE,
            0,
        ));
        img.extend_from_slice(&section(
            SHT_SYMTAB,
            0,
            0,
            symtab_off as u64,
            symtab.len() as u64,
            3,
        ));
        img.extend_from_slice(&section(3, 0, 0, strtab_off as u64, strtab.len() as u64, 0));
        img.extend_from_slice(&section(
            PROGBITS,
            ALLOC | WRITE,
            LOAD_VADDR + LOAD_SIZE,
            LOAD_OFFSET + LOAD_SIZE,
            0x100,
            0,
        ));
        img
    }

    /// The executable mapped at 0x7f00_0000_0000 from file offset
    /// [`LOAD_OFFSET`], plus a library mapping.
    pub(crate) const EXE: &str = "/opt/bench/synthetic";
    pub(crate) const EXE_BASE: u64 = 0x7f00_0000_0000;
    pub(crate) fn maps() -> Vec<MapEntry> {
        parse_maps(&format!(
            "{:x}-{:x} r-xp {LOAD_OFFSET:08x} fd:01 7 {EXE}\n\
             7f1200000000-7f1200100000 r-xp 00000000 fd:01 8 /usr/lib/libother.so\n",
            EXE_BASE,
            EXE_BASE + LOAD_SIZE,
        ))
        .unwrap()
    }

    /// The runtime address of virtual address `vaddr` in the synthetic image.
    pub(crate) fn runtime(vaddr: u64) -> u64 {
        EXE_BASE + (vaddr - LOAD_VADDR)
    }

    #[test]
    fn lookup_by_virtual_address() {
        let syms = ElfSymbols::from_image(&image()).unwrap();
        assert_eq!(syms.len(), 7, "five FUNC symbols, two code labels");
        let at = |v| syms.name_at_vaddr(v);
        assert_eq!(at(0x40_1100), Some("first_fn"), "at the start");
        assert_eq!(at(0x40_113f), Some("first_fn"), "last byte inside");
        assert_eq!(at(0x40_1140), None, "end is exclusive, gap after it");
        assert_eq!(at(0x40_1180), None, "in the gap");
        assert_eq!(at(0x40_1250), Some("second_fn"));
        assert_eq!(at(0x40_10ff), None, "before the first symbol in .text");
        assert_eq!(at(0x1100), Some("decoy_at_file_offset"));
        assert_eq!(
            at(0x40_1300),
            Some("zero_size_fn"),
            "zero size at its address"
        );
        assert_eq!(at(0x40_1301), None, "zero size one past its address");
        assert_eq!(at(0x40_1450), None, "an OBJECT symbol is not a name");
        assert_eq!(at(0), None, "before every symbol");
    }

    #[test]
    fn a_code_label_runs_to_the_next_symbol_or_its_section_end() {
        let syms = ElfSymbols::from_image(&image()).unwrap();
        let at = |v| syms.name_at_vaddr(v);
        const LABEL: Option<&str> = Some("blake3_compress_in_place_avx512");
        assert_eq!(at(0x40_1600), LABEL, "at the label");
        assert_eq!(at(0x40_1650), LABEL);
        assert_eq!(at(0x40_18ff), LABEL, "last byte before the next symbol");
        assert_eq!(at(0x40_1900), Some("after_label_fn"), "the next symbol");
        assert_eq!(at(0x40_1910), None, "a sized function's end is a gap");
        assert_eq!(at(0x40_1fff), Some("tail_label"), "last byte of .text");
        assert_eq!(at(0x40_2000), None, "past .text");
        assert_eq!(at(0x40_2010), None, "a label outside code is not a name");
    }

    #[test]
    fn a_non_indexed_symbol_does_not_end_a_code_label() {
        const OBJECT: u8 = 1;
        let syms = ElfSymbols::from_image(&image_with(&[
            ("asm_label", 0x40_1100, 0, STT_NOTYPE, TEXT),
            ("table_in_text", 0x40_1200, 0x40, OBJECT, TEXT),
            ("sized_notype", 0x40_1300, 0x40, STT_NOTYPE, TEXT),
            ("next_fn", 0x40_1800, 0x10, STT_FUNC, TEXT),
            ("last_label", 0x40_1a00, 0, STT_NOTYPE, TEXT),
            ("constant_after", 0x40_1c00, 0x10, OBJECT, TEXT),
        ]))
        .unwrap();
        assert_eq!(syms.len(), 3, "one FUNC symbol, two code labels");
        let at = |v| syms.name_at_vaddr(v);
        assert_eq!(at(0x40_1210), Some("asm_label"), "over the OBJECT");
        assert_eq!(at(0x40_1310), Some("asm_label"), "over the sized NOTYPE");
        assert_eq!(at(0x40_17ff), Some("asm_label"), "up to the FUNC symbol");
        assert_eq!(at(0x40_1800), Some("next_fn"));
        assert_eq!(at(0x40_1c08), Some("last_label"), "over a later OBJECT");
        assert_eq!(at(0x40_1fff), Some("last_label"), "to the section end");
        assert_eq!(at(0x40_2000), None, "past .text");
    }

    #[test]
    fn mapping_symbols_are_not_indexed() {
        let syms = ElfSymbols::from_image(&image_with(&[
            ("asm_fn", 0x40_1100, 0, STT_NOTYPE, TEXT),
            ("$x", 0x40_1180, 0, STT_NOTYPE, TEXT),
            ("$d", 0x40_1400, 0, STT_NOTYPE, TEXT),
            ("$x.42", 0x40_1500, 0, STT_NOTYPE, TEXT),
            ("next_fn", 0x40_1800, 0x10, STT_FUNC, TEXT),
        ]))
        .unwrap();
        assert_eq!(syms.len(), 2, "mapping symbols are skipped");
        let at = |v| syms.name_at_vaddr(v);
        assert_eq!(at(0x40_1180), Some("asm_fn"), "not the $x label");
        assert_eq!(at(0x40_1400), Some("asm_fn"), "not the $d label");
        assert_eq!(at(0x40_1510), Some("asm_fn"), "not the $x.42 label");
        assert_eq!(at(0x40_1800), Some("next_fn"));
    }

    #[test]
    fn runtime_addresses_go_through_the_load_header() {
        let syms = ElfSymbols::from_image(&image()).unwrap();
        assert_eq!(syms.vaddr_of_offset(0x1100), Some(0x40_1100));
        assert_eq!(syms.vaddr_of_offset(LOAD_OFFSET + LOAD_SIZE), None);
        assert_eq!(syms.vaddr_of_offset(0xfff), None);
        let maps = maps();
        let name = |v| name_at_runtime(&maps, EXE, &syms, runtime(v));
        assert_eq!(name(0x40_1110), Some("first_fn"));
        assert_eq!(name(0x40_1600), Some("blake3_compress_in_place_avx512"));
        assert_eq!(name(0x40_1180), None, "gap");
        assert_eq!(
            name_at_runtime(&maps, EXE, &syms, 0x7f12_0000_0100),
            None,
            "outside the executable"
        );
        assert_eq!(name_at_runtime(&maps, EXE, &syms, 0x1000), None, "unmapped");
    }

    #[test]
    fn non_elf_images_give_no_symbols() {
        assert!(ElfSymbols::from_image(b"not an elf image at all, long enough").is_err());
        assert!(ElfSymbols::from_image(b"\x7fEL").is_err());
        let mut elf32 = image();
        elf32[4] = 1;
        assert!(ElfSymbols::from_image(&elf32).is_err());
        let mut big_endian = image();
        big_endian[5] = 2;
        assert!(ElfSymbols::from_image(&big_endian).is_err());
        let mut truncated = image();
        truncated.truncate(truncated.len() - 1);
        assert!(ElfSymbols::from_image(&truncated).is_err());
    }

    #[test]
    fn the_file_reader_matches_the_image_reader() {
        let path =
            std::env::temp_dir().join(format!("ravel-bench-symtab-{}.elf", std::process::id()));
        std::fs::write(&path, image()).unwrap();
        let from_file = ElfSymbols::from_file(&path);
        let _ = std::fs::remove_file(&path);
        let from_file = from_file.unwrap();
        assert_eq!(from_file.len(), 7);
        assert_eq!(from_file.name_at_vaddr(0x40_1250), Some("second_fn"));
    }

    /// `resolved_len` for a captured stack whose handler sits at `handler`:
    /// pprof drops the handler and the frame after it, and of the other
    /// frames only those in `resolves` resolve to a symbol on their own.
    pub(crate) fn fake_resolved_len(
        handler: usize,
        resolves: &'static [usize],
    ) -> impl FnMut(&[usize]) -> usize {
        move |indices: &[usize]| {
            let mut n = 0;
            let mut it = indices.iter();
            while let Some(&i) = it.next() {
                if i == handler {
                    it.next();
                    continue;
                }
                if resolves.contains(&i) {
                    n += 1;
                }
            }
            n
        }
    }

    fn lookup_in(syms: &ElfSymbols, maps: &[MapEntry]) -> impl FnMut(u64) -> Option<String> {
        move |addr| name_at_runtime(maps, EXE, syms, addr).map(str::to_string)
    }

    #[test]
    fn only_an_unattributed_stack_with_a_named_leaf_is_renamed() {
        let syms = ElfSymbols::from_image(&image()).unwrap();
        let maps = maps();
        let mut lookup = lookup_in(&syms, &maps);
        // Two sampler frames, the handler at index 2, the trampoline at 3, the
        // interrupted frame at 4. Handler and trampoline sit in other
        // functions than the leaf.
        let ips = [
            runtime(0x40_1110),
            runtime(0x40_1110),
            runtime(0x40_1210),
            runtime(0x40_1220),
            runtime(0x40_1610),
            runtime(0x40_1110),
        ];
        let unknown = vec![vec!["Unknown".to_string()]];
        // Frames 0, 1, 4 and 5 resolve; 4 is the leaf, at resolved index 2.
        let got = name_leaf(
            &unknown,
            &ips,
            fake_resolved_len(2, &[0, 1, 4, 5]),
            false,
            &mut lookup,
        );
        assert_eq!(got.leaf_addr, Some(ips[4]));
        assert_eq!(
            got.rename,
            Some(LeafRename {
                at: 2,
                replace: true,
                name: "blake3_compress_in_place_avx512".to_string()
            })
        );
        // The leaf resolved to nothing and was dropped: insert it after the
        // one resolved frame before it.
        let got = name_leaf(
            &unknown,
            &ips,
            fake_resolved_len(2, &[0, 5]),
            false,
            &mut lookup,
        );
        assert_eq!(got.rename.map(|r| (r.at, r.replace)), Some((1, false)));
        // A leaf in a gap between symbols keeps the stack unattributed.
        let mut gap = ips;
        gap[4] = runtime(0x40_1180);
        let got = name_leaf(
            &unknown,
            &gap,
            fake_resolved_len(2, &[0, 4]),
            false,
            &mut lookup,
        );
        assert_eq!((got.leaf_addr, got.rename), (Some(gap[4]), None));
        // A leaf outside the executable does too.
        let mut lib = ips;
        lib[4] = 0x7f12_0000_0100;
        let got = name_leaf(
            &unknown,
            &lib,
            fake_resolved_len(2, &[0, 4]),
            false,
            &mut lookup,
        );
        assert_eq!((got.leaf_addr, got.rename), (Some(lib[4]), None));
        // No interrupted frame: the stack ends at the trampoline.
        let got = name_leaf(
            &unknown,
            &ips[..4],
            fake_resolved_len(2, &[0, 1]),
            false,
            &mut lookup,
        );
        assert_eq!(
            got,
            LeafNaming {
                leaf_addr: None,
                rename: None
            }
        );
        // An attributed stack keeps its frames.
        let named = vec![vec!["ravel::work".to_string()]];
        let got = name_leaf(
            &named,
            &ips,
            fake_resolved_len(2, &[0, 4]),
            false,
            &mut lookup,
        );
        assert_eq!(
            got,
            LeafNaming {
                leaf_addr: None,
                rename: None
            }
        );
        let got = name_leaf(
            &named,
            &ips,
            fake_resolved_len(2, &[0, 4]),
            true,
            &mut lookup,
        );
        assert_eq!((got.leaf_addr, got.rename), (Some(ips[4]), None));
    }

    #[test]
    fn rename_replaces_or_inserts_inside_the_stack_only() {
        let mut frames = vec![vec!["a", "b"], vec!["c"]];
        let replace = LeafRename {
            at: 1,
            replace: true,
            name: String::new(),
        };
        assert!(replace.apply(&mut frames, "x"));
        assert_eq!(frames, vec![vec!["a", "b"], vec!["x"]]);
        let insert = LeafRename {
            at: 2,
            replace: false,
            name: String::new(),
        };
        assert!(insert.apply(&mut frames, "y"));
        assert_eq!(frames, vec![vec!["a", "b"], vec!["x"], vec!["y"]]);
        let past = LeafRename {
            at: 3,
            replace: true,
            name: String::new(),
        };
        assert!(!past.apply(&mut frames, "z"));
        let far = LeafRename {
            at: 4,
            replace: false,
            name: String::new(),
        };
        assert!(!far.apply(&mut frames, "z"));
        assert_eq!(frames.len(), 3);
    }
}
