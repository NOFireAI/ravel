//! `ravel-cli inspect cidx`: reads one count-index object (`.cidx`, ADR-5255)
//! the way a query reader does, through ranged reads: one tail read of
//! [`didx::TAIL_READ_BYTES`], then the range a [`TailRead::NeedMore`] names,
//! then, with `--term`, the term's DICT block and payload, and with
//! `--verify`, the bytes before the tail. docs/catalog-and-mvcc.md,
//! "Derived-index objects", is the layout.

use std::fmt::Write as _;
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use prost::Message;
use ravel_codec::didx::{
    self, CountIndexBinding, DidxError, ParsedTail, TAIL_READ_BYTES, TRAILER_LEN, TailRead,
};
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_proto::catalog::v1::DerivedIndexHeader;
use serde::Serialize;

use crate::store::{StoreArgs, build_store};

/// Exit code for an object a check found corrupt ([`DidxError::Corrupt`]).
pub const EXIT_CORRUPT: i32 = 3;
/// Exit code for a well-formed object this build does not read
/// ([`DidxError::Incompatible`]).
pub const EXIT_INCOMPATIBLE: i32 = 4;
/// Exit code for a whole object whose blake3 differs from `--expect-blake3`.
pub const EXIT_BLAKE3_MISMATCH: i32 = 5;

/// Where the object's bytes come from.
pub enum CidxSource {
    Store {
        store: Arc<dyn ObjectStoreBackend>,
        key: String,
    },
    File(PathBuf),
}

impl CidxSource {
    /// A local file when `key_or_path` names one, otherwise a key in the
    /// configured store, as [`crate::store::read_bytes`] decides.
    pub fn resolve(args: &StoreArgs, key_or_path: &str) -> anyhow::Result<Self> {
        if Path::new(key_or_path).is_file() {
            return Ok(Self::File(PathBuf::from(key_or_path)));
        }
        if !ravel_object_store::is_addressable_key(key_or_path) {
            return Err(
                anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::NotFound)).context(
                    format!("{key_or_path:?} is not a readable file nor an addressable key"),
                ),
            );
        }
        Ok(Self::Store {
            store: build_store(args)?,
            key: key_or_path.to_string(),
        })
    }

    /// The object's last `n` bytes (all of it when smaller) and its size.
    async fn suffix(&self, n: u64) -> anyhow::Result<(Vec<u8>, u64)> {
        match self {
            Self::Store { store, key } => {
                let got = store
                    .get(key, GetRange::Suffix(n))
                    .await
                    .map_err(|e| anyhow::anyhow!("failed to fetch {key}: {e}"))?;
                Ok((got.data.to_vec(), got.total_size))
            }
            Self::File(path) => {
                let mut f = std::fs::File::open(path)
                    .map_err(|e| anyhow::anyhow!("failed to open {}: {e}", path.display()))?;
                let size = f.metadata()?.len();
                let start = size.saturating_sub(n);
                let bytes = read_file_range(&mut f, start..size)?;
                Ok((bytes, size))
            }
        }
    }

    /// Exactly the bytes of `r`.
    async fn range(&self, r: Range<u64>) -> anyhow::Result<Vec<u8>> {
        let bytes = match self {
            Self::Store { store, key } => store
                .get(key, GetRange::Range(r.start, r.end))
                .await
                .map_err(|e| {
                    anyhow::anyhow!("failed to fetch {key} [{}, {}): {e}", r.start, r.end)
                })?
                .data
                .to_vec(),
            Self::File(path) => {
                let mut f = std::fs::File::open(path)
                    .map_err(|e| anyhow::anyhow!("failed to open {}: {e}", path.display()))?;
                read_file_range(&mut f, r.clone())?
            }
        };
        if bytes.len() as u64 != r.end - r.start {
            anyhow::bail!(
                "read [{}, {}) returned {} bytes; the object changed under the read",
                r.start,
                r.end,
                bytes.len()
            );
        }
        Ok(bytes)
    }
}

fn read_file_range(f: &mut std::fs::File, r: Range<u64>) -> anyhow::Result<Vec<u8>> {
    let len = usize::try_from(r.end - r.start)?;
    let mut bytes = vec![0u8; len];
    f.seek(SeekFrom::Start(r.start))?;
    f.read_exact(&mut bytes)?;
    Ok(bytes)
}

/// What `inspect cidx` does beyond the tail read.
#[derive(Debug, Clone, Default)]
pub struct CidxInspectOptions {
    /// Look this term up, as its exact bytes.
    pub term: Option<String>,
    /// Read the rest of the object and run every whole-object check.
    pub verify: bool,
    /// With `verify`, the whole object's expected blake3.
    pub expect_blake3: Option<[u8; 32]>,
}

/// Why `inspect cidx` failed; [`Self::exit_code`] maps each to its code.
#[derive(Debug, thiserror::Error)]
pub enum CidxInspectError {
    #[error(transparent)]
    Didx(#[from] DidxError),
    #[error("blake3 {found}, expected {expected}")]
    Blake3Mismatch { found: String, expected: String },
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

impl CidxInspectError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Didx(DidxError::Corrupt { .. }) => EXIT_CORRUPT,
            Self::Didx(DidxError::Incompatible { .. }) => EXIT_INCOMPATIBLE,
            Self::Blake3Mismatch { .. } => EXIT_BLAKE3_MISMATCH,
            Self::Didx(_) | Self::Other(_) => 1,
        }
    }
}

/// One ranged read the inspector issued, in issue order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxRead {
    /// `tail`, `need_more`, `dict_block`, `payload` or `head`.
    pub purpose: &'static str,
    pub start: u64,
    pub end: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxObject {
    pub content_hash: String,
    pub block_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxBinding {
    pub tenant_hash: String,
    pub signal: u32,
    pub shard: u32,
    pub ingest_hour: u32,
    pub input_set_hash: String,
    pub binding_kind: i32,
    pub column_id: String,
    pub token_class: i32,
    pub tokenizer_rules: u32,
    pub tokenizer_tables: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxMeta {
    pub rule_divisor: u64,
    pub rule_cap: u64,
    pub builder_budget_bytes: u64,
    pub builder_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxBlockCount {
    pub block: u64,
    pub rows: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxTerm {
    pub term: String,
    pub indexed: bool,
    pub df: Option<u64>,
    pub rows_total: Option<u64>,
    pub blocks: Vec<CidxBlockCount>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxCrc {
    pub section: String,
    pub stored: u32,
    pub computed: u32,
    pub ok: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxVerify {
    pub blake3: String,
    /// `None` without `--expect-blake3`.
    pub blake3_matches: Option<bool>,
    pub crcs: Vec<CidxCrc>,
    /// Dictionary entries and payloads `verify_whole` decoded, on success.
    pub entries_verified: Option<u64>,
    /// `verify_whole`'s typed error, on failure.
    pub error: Option<String>,
}

/// Everything `inspect cidx` reports; the text and `--json` forms both
/// render this.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxReport {
    pub object_size: u64,
    pub container_version: u8,
    pub kind: u8,
    pub grammar_version: u16,
    pub binding: CidxBinding,
    pub objects: Vec<CidxObject>,
    pub total_blocks: u64,
    pub meta: CidxMeta,
    pub term_count: u64,
    pub dict_blocks: usize,
    pub reads: Vec<CidxRead>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub term: Option<CidxTerm>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verify: Option<CidxVerify>,
}

/// The bytes read so far: a suffix of the object.
struct Held {
    bytes: Vec<u8>,
    start: u64,
}

impl Held {
    fn slice(&self, r: &Range<u64>) -> Option<&[u8]> {
        if r.start < self.start {
            return None;
        }
        let s = usize::try_from(r.start - self.start).ok()?;
        let e = usize::try_from(r.end - self.start).ok()?;
        self.bytes.get(s..e)
    }
}

/// The binding the held header states, read without any check so the parse
/// can then check every field, the binding included, against itself. `None`
/// when the header is not in the held bytes or does not decode; the parse
/// then reports why, or asks for more bytes, before it reaches the binding.
fn peek_binding(held: &Held, object_size: u64) -> Option<CountIndexBinding> {
    let trailer = held.slice(&(object_size.checked_sub(TRAILER_LEN as u64)?..object_size))?;
    let prefix_offset = u64::from_le_bytes(trailer.get(..8)?.try_into().ok()?);
    let prefix_end = prefix_offset.checked_add(didx::PREFIX_LEN as u64)?;
    let prefix = held.slice(&(prefix_offset..prefix_end))?;
    let header_len = u64::from(u32::from_le_bytes(prefix.get(8..12)?.try_into().ok()?));
    let header = held.slice(&(prefix_end..prefix_end.checked_add(header_len)?))?;
    let h = DerivedIndexHeader::decode(header).ok()?;
    Some(CountIndexBinding {
        tenant_hash: h.tenant_hash.as_slice().try_into().ok()?,
        signal: h.signal,
        shard: h.shard,
        ingest_hour: h.ingest_hour,
        input_set_hash: h.input_set_hash.as_slice().try_into().ok()?,
    })
}

const NO_BINDING: CountIndexBinding = CountIndexBinding {
    tenant_hash: [0; 16],
    signal: 0,
    shard: 0,
    ingest_hour: 0,
    input_set_hash: [0; 32],
};

async fn fetch(
    source: &CidxSource,
    reads: &mut Vec<CidxRead>,
    purpose: &'static str,
    r: Range<u64>,
) -> anyhow::Result<Vec<u8>> {
    reads.push(CidxRead {
        purpose,
        start: r.start,
        end: r.end,
    });
    source.range(r).await
}

/// The bytes of `r`, from the held suffix when it covers them.
async fn bytes_of(
    source: &CidxSource,
    held: &Held,
    reads: &mut Vec<CidxRead>,
    purpose: &'static str,
    r: Range<u64>,
) -> anyhow::Result<Vec<u8>> {
    match held.slice(&r) {
        Some(b) => Ok(b.to_vec()),
        None => fetch(source, reads, purpose, r).await,
    }
}

/// Inspects one `.cidx` object. Every error a check of the codec raises is
/// returned as [`CidxInspectError::Didx`]; a failed `--verify` returns the
/// report with [`CidxVerify::error`] set, and [`exit_code_for`] gives its
/// code.
pub async fn inspect_cidx(
    source: &CidxSource,
    opts: &CidxInspectOptions,
) -> Result<CidxReport, CidxInspectError> {
    let mut reads = Vec::new();
    let (tail, object_size) = source.suffix(TAIL_READ_BYTES).await?;
    reads.push(CidxRead {
        purpose: "tail",
        start: object_size - tail.len() as u64,
        end: object_size,
    });
    let mut held = Held {
        start: object_size - tail.len() as u64,
        bytes: tail,
    };
    let parsed: Box<ParsedTail> = loop {
        let binding = peek_binding(&held, object_size).unwrap_or(NO_BINDING);
        match didx::parse_tail(&held.bytes, object_size, &binding)? {
            TailRead::Parsed(p) => break p,
            TailRead::NeedMore(r) => {
                if r.end != held.start || r.start >= r.end {
                    return Err(anyhow::anyhow!(
                        "parse asked for [{}, {}) with [{}, {object_size}) held",
                        r.start,
                        r.end,
                        held.start
                    )
                    .into());
                }
                let mut more = fetch(source, &mut reads, "need_more", r.clone()).await?;
                more.extend_from_slice(&held.bytes);
                held = Held {
                    bytes: more,
                    start: r.start,
                };
            }
        }
    };

    let term = match &opts.term {
        Some(word) => Some(lookup(source, &held, &mut reads, &parsed, word).await?),
        None => None,
    };
    let verify = if opts.verify {
        Some(verify(source, &held, &mut reads, &parsed, opts.expect_blake3).await?)
    } else {
        None
    };

    let h = &parsed.header;
    let meta = parsed.meta();
    Ok(CidxReport {
        object_size,
        container_version: parsed.container_version,
        kind: parsed.kind,
        grammar_version: meta.grammar_version,
        binding: CidxBinding {
            tenant_hash: hex::encode(&h.tenant_hash),
            signal: h.signal,
            shard: h.shard,
            ingest_hour: h.ingest_hour,
            input_set_hash: hex::encode(&h.input_set_hash),
            binding_kind: h.binding_kind,
            column_id: h.column_id.clone(),
            token_class: h.token_class,
            tokenizer_rules: h.tokenizer_rules,
            tokenizer_tables: hex::encode(&h.tokenizer_tables),
        },
        objects: parsed
            .objects
            .iter()
            .map(|o| CidxObject {
                content_hash: hex::encode(o.content_hash),
                block_count: o.block_count,
            })
            .collect(),
        total_blocks: meta.total_blocks,
        meta: CidxMeta {
            rule_divisor: meta.divisor,
            rule_cap: meta.cap,
            builder_budget_bytes: meta.builder_budget_bytes,
            builder_id: meta.builder_id.clone(),
        },
        term_count: meta.term_count,
        dict_blocks: parsed.dict_block_count(),
        reads,
        term,
        verify,
    })
}

async fn lookup(
    source: &CidxSource,
    held: &Held,
    reads: &mut Vec<CidxRead>,
    parsed: &ParsedTail,
    word: &str,
) -> Result<CidxTerm, CidxInspectError> {
    let not_indexed = || CidxTerm {
        term: word.to_string(),
        indexed: false,
        df: None,
        rows_total: None,
        blocks: Vec::new(),
    };
    let term = word.as_bytes();
    let Some(block) = parsed.dict_block_for(term) else {
        return Ok(not_indexed());
    };
    let block_bytes = bytes_of(source, held, reads, "dict_block", block.range.clone()).await?;
    let Some(entry) = parsed.lookup_term(&block, &block_bytes, term)? else {
        return Ok(not_indexed());
    };
    let payload = bytes_of(source, held, reads, "payload", parsed.payload_range(&entry)).await?;
    let counts = parsed.decode_payload(&payload, &entry)?;
    let mut blocks = Vec::new();
    for pair in counts.iter() {
        let (block, rows) = pair.map_err(|e| DidxError::Corrupt {
            section: didx::Section::Payload,
            reason: format!("counts: {e}"),
        })?;
        blocks.push(CidxBlockCount { block, rows });
    }
    Ok(CidxTerm {
        term: word.to_string(),
        indexed: true,
        df: Some(entry.df),
        rows_total: Some(entry.rows_total),
        blocks,
    })
}

fn le_u32_at(b: &[u8], at: usize) -> u32 {
    let mut a = [0u8; 4];
    a.copy_from_slice(&b[at..at + 4]);
    u32::from_le_bytes(a)
}

async fn verify(
    source: &CidxSource,
    held: &Held,
    reads: &mut Vec<CidxRead>,
    parsed: &ParsedTail,
    expect_blake3: Option<[u8; 32]>,
) -> Result<CidxVerify, CidxInspectError> {
    let mut object = if held.start > 0 {
        fetch(source, reads, "head", 0..held.start).await?
    } else {
        Vec::new()
    };
    object.extend_from_slice(&held.bytes);
    let blake3 = *blake3::hash(&object).as_bytes();

    // The trailer, prefix and directory fit: `parse_tail` checked them.
    let size = object.len();
    let trailer = &object[size - TRAILER_LEN..];
    let prefix_at = usize::try_from(parsed.prefix_offset)
        .map_err(|_| anyhow::anyhow!("prefix offset does not fit usize"))?;
    let prefix = &object[prefix_at..prefix_at + didx::PREFIX_LEN];
    let header_end = prefix_at + didx::PREFIX_LEN + le_u32_at(prefix, 8) as usize;
    let header = &object[prefix_at + didx::PREFIX_LEN..header_end];
    let directory = &object[header_end..size - TRAILER_LEN];
    let crc = |section: &str, stored: u32, computed: u32| CidxCrc {
        section: section.to_string(),
        stored,
        computed,
        ok: stored == computed,
    };
    let mut crcs = vec![
        crc(
            "trailer",
            le_u32_at(trailer, 8),
            crc32c::crc32c(&trailer[..8]),
        ),
        crc(
            "header",
            le_u32_at(prefix, 16),
            crc32c::crc32c_append(crc32c::crc32c(&prefix[..16]), header),
        ),
        crc(
            "directory",
            le_u32_at(prefix, 20),
            crc32c::crc32c(directory),
        ),
    ];
    for e in parsed.directory() {
        let name = match e.kind {
            didx::section_kind::OBJECTS => "OBJECTS",
            didx::section_kind::DICT => "DICT",
            didx::section_kind::SPARSE => "SPARSE",
            didx::section_kind::PAYLOAD => "PAYLOAD",
            didx::section_kind::META => "META",
            _ => "unknown",
        };
        let bytes = usize::try_from(e.offset)
            .ok()
            .zip(usize::try_from(e.offset + e.len).ok())
            .and_then(|(s, end)| object.get(s..end))
            .ok_or_else(|| anyhow::anyhow!("section {name} runs past the object"))?;
        crcs.push(crc(name, e.crc32c, crc32c::crc32c(bytes)));
    }
    let (entries_verified, error) = match parsed.verify_whole(&object) {
        Ok(entries) => (Some(entries.len() as u64), None),
        Err(e) => (None, Some(e)),
    };
    let report = CidxVerify {
        blake3: hex::encode(blake3),
        blake3_matches: expect_blake3.map(|want| want == blake3),
        crcs,
        entries_verified,
        error: error.as_ref().map(ToString::to_string),
    };
    Ok(report)
}

/// The exit code a finished report calls for: a failed whole-object check
/// first, then a blake3 that differs from `--expect-blake3`.
pub fn exit_code_for(report: &CidxReport) -> i32 {
    match &report.verify {
        Some(v) if v.error.is_some() => EXIT_CORRUPT,
        Some(v) if v.blake3_matches == Some(false) => EXIT_BLAKE3_MISMATCH,
        _ => 0,
    }
}

/// The report as text, one field per line.
pub fn render_text(r: &CidxReport) -> String {
    let mut o = String::new();
    let b = &r.binding;
    let _ = writeln!(o, "object_size: {}", r.object_size);
    let _ = writeln!(o, "container_version: {}", r.container_version);
    let _ = writeln!(o, "kind: {}", r.kind);
    let _ = writeln!(o, "grammar_version: {}", r.grammar_version);
    let _ = writeln!(o, "tenant_hash: {}", b.tenant_hash);
    let _ = writeln!(o, "signal: {}", b.signal);
    let _ = writeln!(o, "shard: {}", b.shard);
    let _ = writeln!(o, "ingest_hour: {}", b.ingest_hour);
    let _ = writeln!(o, "input_set_hash: {}", b.input_set_hash);
    let _ = writeln!(o, "binding_kind: {}", b.binding_kind);
    let _ = writeln!(o, "column_id: {}", b.column_id);
    let _ = writeln!(o, "token_class: {}", b.token_class);
    let _ = writeln!(
        o,
        "tokenizer_id: rules={} tables={}",
        b.tokenizer_rules, b.tokenizer_tables
    );
    let _ = writeln!(o, "objects: {}", r.objects.len());
    for obj in &r.objects {
        let _ = writeln!(
            o,
            "  object content_hash={} block_count={}",
            obj.content_hash, obj.block_count
        );
    }
    let _ = writeln!(o, "total_blocks: {}", r.total_blocks);
    let _ = writeln!(
        o,
        "rule: CI(1/{}, {})",
        r.meta.rule_divisor, r.meta.rule_cap
    );
    let _ = writeln!(o, "builder_budget_bytes: {}", r.meta.builder_budget_bytes);
    let _ = writeln!(o, "builder_id: {}", r.meta.builder_id);
    let _ = writeln!(o, "term_count: {}", r.term_count);
    let _ = writeln!(o, "dict_blocks: {}", r.dict_blocks);
    for read in &r.reads {
        let _ = writeln!(o, "read: {} [{}, {})", read.purpose, read.start, read.end);
    }
    if let Some(t) = &r.term {
        match (t.df, t.rows_total) {
            (Some(df), Some(rows_total)) if t.indexed => {
                let _ = writeln!(o, "term {:?}: df={df} rows_total={rows_total}", t.term);
                for c in &t.blocks {
                    let _ = writeln!(o, "  block={} rows={}", c.block, c.rows);
                }
            }
            _ => {
                let _ = writeln!(o, "term {:?}: not indexed", t.term);
            }
        }
    }
    if let Some(v) = &r.verify {
        let _ = writeln!(o, "blake3: {}", v.blake3);
        match v.blake3_matches {
            Some(true) => {
                let _ = writeln!(o, "blake3_expected: match");
            }
            Some(false) => {
                let _ = writeln!(o, "blake3_expected: MISMATCH");
            }
            None => {}
        }
        for c in &v.crcs {
            let _ = writeln!(
                o,
                "crc32c {}: stored={:#010x} computed={:#010x} {}",
                c.section,
                c.stored,
                c.computed,
                if c.ok { "ok" } else { "MISMATCH" }
            );
        }
        match (&v.entries_verified, &v.error) {
            (Some(n), _) => {
                let _ = writeln!(o, "verify: ok, {n} entries and payloads decoded");
            }
            (None, Some(e)) => {
                let _ = writeln!(o, "verify: FAILED: {e}");
            }
            (None, None) => {}
        }
    }
    o
}

/// Parses a 64-digit hex blake3.
pub fn parse_blake3(s: &str) -> Result<[u8; 32], String> {
    let bytes = hex::decode(s).map_err(|e| format!("not hex: {e}"))?;
    bytes
        .try_into()
        .map_err(|b: Vec<u8>| format!("{} bytes, expected 32", b.len()))
}
