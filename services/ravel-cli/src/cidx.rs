//! `ravel-cli inspect cidx`: reads one count-index object (`.cidx`, ADR-5255)
//! the way a query reader does, through ranged reads: one tail read of
//! [`didx::TAIL_READ_BYTES`], then the range a [`TailRead::NeedMore`] names,
//! then, with `--term`, the term's DICT block and payload, with `--top`, the
//! DICT section, and with `--verify`, every byte not yet held.
//! docs/catalog-and-mvcc.md, "Derived-index objects", is the layout.

use std::collections::BTreeMap;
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

/// Exit code for a usage error, as clap uses it.
pub const EXIT_USAGE: i32 = 2;
/// Exit code for an object a check found corrupt ([`DidxError::Corrupt`]),
/// or whose header binding differs from its key.
pub const EXIT_CORRUPT: i32 = 3;
/// Exit code for a well-formed object this build does not read
/// ([`DidxError::Incompatible`]).
pub const EXIT_INCOMPATIBLE: i32 = 4;
/// Exit code for a whole object whose blake3 differs from `--expect-blake3`.
pub const EXIT_BLAKE3_MISMATCH: i32 = 5;

/// The key fields [`check_key`] compares, in key order.
pub const KEY_FIELDS: [&str; 6] = [
    "tenant",
    "signal",
    "shard",
    "hour",
    "input_set_hash",
    "blake3",
];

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
            store: build_store(args)?.harness(),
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

    fn key(&self) -> Option<&str> {
        match self {
            Self::Store { key, .. } => Some(key),
            Self::File(_) => None,
        }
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
    /// Look this word up, folded by the tokenizer as `has_word` folds it.
    pub term: Option<String>,
    /// Print this many terms with the highest df.
    pub top: Option<usize>,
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
    /// The key's binding differs from the header's, or cannot be compared.
    #[error("key does not match the header binding: {0}")]
    KeyMismatch(String),
    #[error("{0}")]
    Usage(String),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

impl CidxInspectError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Didx(DidxError::Corrupt { .. }) | Self::KeyMismatch(_) => EXIT_CORRUPT,
            Self::Didx(DidxError::Incompatible { .. }) => EXIT_INCOMPATIBLE,
            Self::Blake3Mismatch { .. } => EXIT_BLAKE3_MISMATCH,
            Self::Usage(_) => EXIT_USAGE,
            Self::Didx(_) | Self::Other(_) => 1,
        }
    }
}

/// One ranged read the inspector issued, in issue order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxRead {
    /// `tail`, `need_more`, `dict_block`, `payload`, `dict` or `head`.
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

/// What the binding was checked against.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxKeyCheck {
    /// The store key, `None` for a local file.
    pub key: Option<String>,
    /// The fields of [`KEY_FIELDS`] the key was compared on and matched;
    /// empty for a local file.
    pub checked: Vec<&'static str>,
    /// The blake3 segment's mismatch, recorded only when `--verify` already
    /// found the object corrupt; any other mismatch fails the command.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mismatch: Option<String>,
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
    /// The word as given.
    pub input: String,
    /// The word as the tokenizer folds it; the dictionary is searched for this.
    pub term: String,
    pub has_entry: bool,
    pub df: Option<u64>,
    pub rows_total: Option<u64>,
    pub blocks: Vec<CidxBlockCount>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CidxTopTerm {
    pub term: String,
    pub df: u64,
    pub rows_total: u64,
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
    pub key_check: CidxKeyCheck,
    pub objects: Vec<CidxObject>,
    pub total_blocks: u64,
    pub meta: CidxMeta,
    pub term_count: u64,
    pub dict_blocks: usize,
    pub reads: Vec<CidxRead>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub term: Option<CidxTerm>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub top: Option<Vec<CidxTopTerm>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verify: Option<CidxVerify>,
}

/// Every byte range read so far, keyed by start. Ranges never overlap:
/// [`ensure`] fetches only the gaps.
#[derive(Default)]
struct Held {
    chunks: BTreeMap<u64, Vec<u8>>,
}

impl Held {
    /// The parts of `r` no held range covers, in order.
    fn gaps(&self, r: &Range<u64>) -> Vec<Range<u64>> {
        let mut gaps = Vec::new();
        let mut at = r.start;
        for (&start, bytes) in self.chunks.range(..r.end) {
            let end = start + bytes.len() as u64;
            if end <= at {
                continue;
            }
            if start > at {
                gaps.push(at..start);
            }
            at = end;
        }
        if at < r.end {
            gaps.push(at..r.end);
        }
        gaps
    }

    /// The bytes of `r`, `None` when any of them is not held.
    fn slice(&self, r: &Range<u64>) -> Option<Vec<u8>> {
        if !self.gaps(r).is_empty() {
            return None;
        }
        let mut out = vec![0u8; usize::try_from(r.end - r.start).ok()?];
        for (&start, bytes) in self.chunks.range(..r.end) {
            let end = start + bytes.len() as u64;
            let (s, e) = (start.max(r.start), end.min(r.end));
            if s >= e {
                continue;
            }
            let src =
                bytes.get(usize::try_from(s - start).ok()?..usize::try_from(e - start).ok()?)?;
            out.get_mut(usize::try_from(s - r.start).ok()?..usize::try_from(e - r.start).ok()?)?
                .copy_from_slice(src);
        }
        Some(out)
    }
}

/// The bytes of `r`, fetching only the parts not already held, one read per
/// gap, each recorded under `purpose`.
async fn ensure(
    source: &CidxSource,
    held: &mut Held,
    reads: &mut Vec<CidxRead>,
    purpose: &'static str,
    r: Range<u64>,
) -> anyhow::Result<Vec<u8>> {
    for gap in held.gaps(&r) {
        reads.push(CidxRead {
            purpose,
            start: gap.start,
            end: gap.end,
        });
        let bytes = source.range(gap.clone()).await?;
        held.chunks.insert(gap.start, bytes);
    }
    held.slice(&r)
        .ok_or_else(|| anyhow::anyhow!("[{}, {}) not held after its reads", r.start, r.end))
}

/// What the held header states about the binding, read before the parse so
/// the parse can be handed the header's own binding.
enum Peek {
    Binding(CountIndexBinding),
    /// The header is not held or does not decode; the parse says why, or
    /// asks for more bytes, before it reaches the binding.
    Unread,
    /// The header decodes but a binding field has the wrong length.
    Malformed(String),
}

fn peek_binding(tail: &[u8], tail_start: u64, object_size: u64) -> Peek {
    let at = |r: Range<u64>| -> Option<&[u8]> {
        let s = usize::try_from(r.start.checked_sub(tail_start)?).ok()?;
        let e = usize::try_from(r.end.checked_sub(tail_start)?).ok()?;
        tail.get(s..e)
    };
    let header = || -> Option<DerivedIndexHeader> {
        let trailer = at(object_size.checked_sub(TRAILER_LEN as u64)?..object_size)?;
        let prefix_offset = u64::from_le_bytes(trailer.get(..8)?.try_into().ok()?);
        let prefix_end = prefix_offset.checked_add(didx::PREFIX_LEN as u64)?;
        let prefix = at(prefix_offset..prefix_end)?;
        let header_len = u64::from(u32::from_le_bytes(prefix.get(8..12)?.try_into().ok()?));
        DerivedIndexHeader::decode(at(prefix_end..prefix_end.checked_add(header_len)?)?).ok()
    };
    let Some(h) = header() else {
        return Peek::Unread;
    };
    let tenant_hash: Result<[u8; 16], _> = h.tenant_hash.as_slice().try_into();
    let input_set_hash: Result<[u8; 32], _> = h.input_set_hash.as_slice().try_into();
    match (tenant_hash, input_set_hash) {
        (Ok(tenant_hash), Ok(input_set_hash)) => Peek::Binding(CountIndexBinding {
            tenant_hash,
            signal: h.signal,
            shard: h.shard,
            ingest_hour: h.ingest_hour,
            input_set_hash,
        }),
        (Err(_), _) => Peek::Malformed(format!(
            "header tenant_hash is {} bytes, expected 16",
            h.tenant_hash.len()
        )),
        (_, Err(_)) => Peek::Malformed(format!(
            "header input_set_hash is {} bytes, expected 32",
            h.input_set_hash.len()
        )),
    }
}

/// Stands in for the header's binding when the peek has none. The parse then
/// fails before the binding check (header not held or not decodable), or at it
/// (a field of the wrong length), and [`parse`] replaces that error with what
/// is wrong.
const PLACEHOLDER_BINDING: CountIndexBinding = CountIndexBinding {
    tenant_hash: [0; 16],
    signal: 0,
    shard: 0,
    ingest_hour: 0,
    input_set_hash: [0; 32],
};

/// Runs `parse_tail` over the held suffix from `tail_start`, fetching each
/// range it asks for.
async fn parse(
    source: &CidxSource,
    held: &mut Held,
    reads: &mut Vec<CidxRead>,
    mut tail_start: u64,
    object_size: u64,
) -> Result<Box<ParsedTail>, CidxInspectError> {
    loop {
        let tail = held
            .slice(&(tail_start..object_size))
            .ok_or_else(|| anyhow::anyhow!("the tail from {tail_start} is not held"))?;
        let (binding, malformed) = match peek_binding(&tail, tail_start, object_size) {
            Peek::Binding(b) => (b, None),
            Peek::Unread => (PLACEHOLDER_BINDING, None),
            Peek::Malformed(reason) => (PLACEHOLDER_BINDING, Some(reason)),
        };
        let read =
            didx::parse_tail(&tail, object_size, &binding).map_err(|e| match (e, &malformed) {
                (
                    DidxError::Corrupt {
                        section: section @ didx::Section::Header,
                        reason,
                    },
                    Some(why),
                ) if reason.ends_with("differs from the expected binding") => DidxError::Corrupt {
                    section,
                    reason: why.clone(),
                },
                (e, _) => e,
            })?;
        match read {
            TailRead::Parsed(p) => return Ok(p),
            TailRead::NeedMore(r) => {
                if r.end != tail_start || r.start >= r.end {
                    return Err(anyhow::anyhow!(
                        "parse asked for [{}, {}) with [{tail_start}, {object_size}) held",
                        r.start,
                        r.end,
                    )
                    .into());
                }
                ensure(source, held, reads, "need_more", r.clone()).await?;
                tail_start = r.start;
            }
        }
    }
}

/// Splits a `.cidx` key into its named segments, `None` when it does not
/// have the key's shape.
fn key_segments(key: &str) -> Option<[(&'static str, &str); 9]> {
    let parts: Vec<&str> = key.split('/').collect();
    let [t, tenant, signal, dir, shard, hour, file] = parts.as_slice() else {
        return None;
    };
    let names: Vec<&str> = file.split('.').collect();
    let [input_set_hash, blake3, suffix] = names.as_slice() else {
        return None;
    };
    Some([
        ("leading t", t),
        ("tenant", tenant),
        ("signal", signal),
        ("cidx directory", dir),
        ("shard", shard),
        ("hour", hour),
        ("input_set_hash", input_set_hash),
        ("blake3", blake3),
        ("cidx suffix", suffix),
    ])
}

/// Rebuilds the key from the header's binding and `blake3`, and compares it
/// with `key` segment by segment; the blake3 segment only when `blake3` is
/// given. Returns the fields of [`KEY_FIELDS`] compared.
fn check_key(
    key: &str,
    h: &DerivedIndexHeader,
    blake3: Option<&[u8; 32]>,
) -> Result<Vec<&'static str>, CidxInspectError> {
    let mismatch = |m: String| CidxInspectError::KeyMismatch(m);
    let tenant_hash: [u8; 16] = h.tenant_hash.as_slice().try_into().map_err(|_| {
        mismatch(format!(
            "header tenant_hash is {} bytes",
            h.tenant_hash.len()
        ))
    })?;
    let input_set_hash: [u8; 32] = h.input_set_hash.as_slice().try_into().map_err(|_| {
        mismatch(format!(
            "header input_set_hash is {} bytes",
            h.input_set_hash.len()
        ))
    })?;
    let signal = i32::try_from(h.signal)
        .ok()
        .and_then(|s| ravel_commit::signal::from_proto(s).ok())
        .ok_or_else(|| {
            mismatch(format!(
                "segment signal: header signal {} names no signal",
                h.signal
            ))
        })?;
    let want = didx::cidx_key(
        &tenant_hash,
        signal.key_prefix(),
        h.shard,
        h.ingest_hour,
        &input_set_hash,
        blake3.unwrap_or(&[0; 32]),
    )
    .map_err(|e| mismatch(e.to_string()))?;
    let shape = "t/<tenant>/<signal>/cidx/<shard>/<hour>/<input_set_hash16>.<blake3_16>.cidx";
    let given = key_segments(key)
        .ok_or_else(|| mismatch(format!("key {key:?} does not have the shape {shape}")))?;
    let want = key_segments(&want)
        .ok_or_else(|| anyhow::anyhow!("rebuilt key {want:?} does not have the shape {shape}"))?;
    for ((name, got), (_, expected)) in given.iter().zip(want.iter()) {
        if *name == "blake3" && blake3.is_none() {
            continue;
        }
        if got != expected {
            return Err(mismatch(format!(
                "segment {name}: key has {got:?}, the header gives {expected:?}"
            )));
        }
    }
    Ok(KEY_FIELDS
        .iter()
        .copied()
        .filter(|f| *f != "blake3" || blake3.is_some())
        .collect())
}

/// The one token `word` folds to, as `has_word` folds its argument.
fn fold_term(word: &str) -> Result<String, CidxInspectError> {
    let tokens = ravel_codec::tokenizer::tokens(word);
    match tokens.as_slice() {
        [one] => String::from_utf8(one.clone())
            .map_err(|e| anyhow::anyhow!("token of {word:?} is not UTF-8: {e}").into()),
        [] => Err(CidxInspectError::Usage(format!(
            "--term {word:?} folds to no word"
        ))),
        many => Err(CidxInspectError::Usage(format!(
            "--term {word:?} folds to {} words ({}); give one",
            many.len(),
            many.iter()
                .map(|t| format!("{:?}", String::from_utf8_lossy(t)))
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

/// Inspects one `.cidx` object. Every error a check of the codec raises is
/// returned as [`CidxInspectError::Didx`]; a failed `--verify` returns the
/// report with [`CidxVerify::error`] set, and [`exit_code_for`] gives its
/// code. A key whose blake3 segment then differs keeps that report, with the
/// mismatch in [`CidxKeyCheck::mismatch`].
pub async fn inspect_cidx(
    source: &CidxSource,
    opts: &CidxInspectOptions,
) -> Result<CidxReport, CidxInspectError> {
    let folded = opts.term.as_deref().map(fold_term).transpose()?;
    let mut reads = Vec::new();
    let (tail, object_size) = source.suffix(TAIL_READ_BYTES).await?;
    let tail_start = object_size.checked_sub(tail.len() as u64).ok_or_else(|| {
        anyhow::anyhow!(
            "the store returned {} bytes of an object it sized at {object_size}",
            tail.len()
        )
    })?;
    reads.push(CidxRead {
        purpose: "tail",
        start: tail_start,
        end: object_size,
    });
    let mut held = Held::default();
    held.chunks.insert(tail_start, tail);
    let parsed = parse(source, &mut held, &mut reads, tail_start, object_size).await?;

    let mut checked = match source.key() {
        Some(key) => check_key(key, &parsed.header, None)?,
        None => Vec::new(),
    };

    let term = match (&opts.term, folded) {
        (Some(word), Some(folded)) => {
            Some(lookup(source, &mut held, &mut reads, &parsed, word, folded).await?)
        }
        _ => None,
    };
    let top = match opts.top {
        Some(n) => Some(top_terms(source, &mut held, &mut reads, &parsed, n).await?),
        None => None,
    };
    let mut key_mismatch = None;
    let verify = if opts.verify {
        let (v, blake3) =
            verify(source, &mut held, &mut reads, &parsed, opts.expect_blake3).await?;
        if let Some(key) = source.key() {
            match check_key(key, &parsed.header, Some(&blake3)) {
                Ok(c) => checked = c,
                // A corrupt object's blake3 cannot match its key; the
                // verify report stays the first cause.
                Err(CidxInspectError::KeyMismatch(m)) if v.error.is_some() => {
                    key_mismatch = Some(m);
                }
                Err(e) => return Err(e),
            }
        }
        Some(v)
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
        key_check: CidxKeyCheck {
            key: source.key().map(str::to_string),
            checked,
            mismatch: key_mismatch,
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
        top,
        verify,
    })
}

async fn lookup(
    source: &CidxSource,
    held: &mut Held,
    reads: &mut Vec<CidxRead>,
    parsed: &ParsedTail,
    word: &str,
    folded: String,
) -> Result<CidxTerm, CidxInspectError> {
    let no_entry = |term: String| CidxTerm {
        input: word.to_string(),
        term,
        has_entry: false,
        df: None,
        rows_total: None,
        blocks: Vec::new(),
    };
    let Some(block) = parsed.dict_block_for(folded.as_bytes()) else {
        return Ok(no_entry(folded));
    };
    let block_bytes = ensure(source, held, reads, "dict_block", block.range.clone()).await?;
    let Some(entry) = parsed.lookup_term(&block, &block_bytes, folded.as_bytes())? else {
        return Ok(no_entry(folded));
    };
    let payload = ensure(source, held, reads, "payload", parsed.payload_range(&entry)).await?;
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
        input: word.to_string(),
        term: folded,
        has_entry: true,
        df: Some(entry.df),
        rows_total: Some(entry.rows_total),
        blocks,
    })
}

/// The `n` entries with the highest df, ties by term bytes, read from every
/// DICT block.
async fn top_terms(
    source: &CidxSource,
    held: &mut Held,
    reads: &mut Vec<CidxRead>,
    parsed: &ParsedTail,
    n: usize,
) -> Result<Vec<CidxTopTerm>, CidxInspectError> {
    let blocks: Vec<_> = (0..parsed.dict_block_count())
        .filter_map(|i| parsed.dict_block(i))
        .collect();
    let (Some(first), Some(last)) = (blocks.first(), blocks.last()) else {
        return Ok(Vec::new());
    };
    let dict = first.range.start..last.range.end;
    let bytes = ensure(source, held, reads, "dict", dict.clone()).await?;
    let mut entries = Vec::new();
    for block in &blocks {
        let at = |o: u64| usize::try_from(o - dict.start);
        let s = at(block.range.start).map_err(anyhow::Error::from)?;
        let e = at(block.range.end).map_err(anyhow::Error::from)?;
        let slice = bytes
            .get(s..e)
            .ok_or_else(|| anyhow::anyhow!("DICT block {} past DICT", block.index))?;
        entries.extend(parsed.dict_entries(block, slice)?);
    }
    entries.sort_by(|a, b| b.df.cmp(&a.df).then_with(|| a.term.cmp(&b.term)));
    Ok(entries
        .into_iter()
        .take(n)
        .map(|e| CidxTopTerm {
            term: String::from_utf8_lossy(&e.term).into_owned(),
            df: e.df,
            rows_total: e.rows_total,
        })
        .collect())
}

fn le_u32_at(b: &[u8], at: usize) -> u32 {
    let mut a = [0u8; 4];
    a.copy_from_slice(&b[at..at + 4]);
    u32::from_le_bytes(a)
}

async fn verify(
    source: &CidxSource,
    held: &mut Held,
    reads: &mut Vec<CidxRead>,
    parsed: &ParsedTail,
    expect_blake3: Option<[u8; 32]>,
) -> Result<(CidxVerify, [u8; 32]), CidxInspectError> {
    let object = ensure(source, held, reads, "head", 0..parsed.object_size).await?;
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
    Ok((report, blake3))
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
    match &r.key_check.key {
        None => {
            let _ = writeln!(
                o,
                "key_binding: not checked against a key (a local file has none): {}",
                KEY_FIELDS.join(", ")
            );
        }
        Some(_) => {
            let _ = write!(
                o,
                "key_binding: matches the key on {}",
                r.key_check.checked.join(", ")
            );
            if r.key_check.mismatch.is_some() {
                let _ = write!(o, "; blake3 differs, reported after verify");
            } else if !r.key_check.checked.contains(&"blake3") {
                let _ = write!(o, "; blake3 not checked without --verify");
            }
            let _ = writeln!(o);
        }
    }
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
        let _ = writeln!(o, "term_input: {:?} folds to {:?}", t.input, t.term);
        match (t.df, t.rows_total) {
            (Some(df), Some(rows_total)) if t.has_entry => {
                let _ = writeln!(o, "term {:?}: df={df} rows_total={rows_total}", t.term);
                for c in &t.blocks {
                    let _ = writeln!(o, "  block={} rows={}", c.block, c.rows);
                }
            }
            _ => {
                let _ = writeln!(o, "no entry for {:?}", t.term);
            }
        }
    }
    if let Some(top) = &r.top {
        let _ = writeln!(o, "top_terms: {}", top.len());
        for t in top {
            let _ = writeln!(
                o,
                "  top {:?}: df={} rows_total={}",
                t.term, t.df, t.rows_total
            );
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
        if let Some(m) = &r.key_check.mismatch {
            let _ = writeln!(o, "key_binding: MISMATCH: {m}");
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
