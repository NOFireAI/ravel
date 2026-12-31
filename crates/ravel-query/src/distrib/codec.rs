//! Wire codec for the ADR-0071 distributed read fan-out.
//!
//! Maps the in-memory query shapes to and from the frozen `ravel.queryfrag.v1`
//! protobuf messages (`ravel_proto::queryfrag::v1`). Every mapping
//! here is total and typed: an unknown protocol version, a malformed series id,
//! an unknown enum discriminant, or a run whose timestamp and value columns
//! disagree in length is a [`CodecError`], never a panic and never a silently
//! dropped or corrupted sample.
//!
//! # Bit-exactness
//!
//! Sample values cross the wire as raw `f64` bit patterns (`value_bits`,
//! proto `fixed64`), encoded with [`f64::to_bits`] and restored with
//! [`f64::from_bits`], never as proto doubles and never through any float
//! arithmetic or comparison. NaN payloads, signalling NaNs, `-0.0`, and the
//! staleness marker therefore survive the round trip byte-for-byte, exactly as
//! the local read path preserves them (docs/segment-format.md). Timestamps
//! cross as zig-zag deltas (proto `sint64`); the delta arithmetic uses
//! `wrapping_sub`/`wrapping_add` so an `i64::MIN`/`i64::MAX` timestamp pair
//! round-trips without overflow.

use ravel_catalog::{SegmentLevel, SegmentRef};
use ravel_promql::{LabelMatcher, MatchOp};
use ravel_proto::queryfrag::v1 as pb;
use ravel_types::accounting::{AccountedOp, QueryAccountingSnapshot};
use ravel_types::{Label, LabelSet, SeriesId, Signal};

use ravel_logseg::LogRecord;
use ravel_rspan::{SpanRecord, StatusCode};
use ravel_segment::{HistogramCounts, HistogramSpan, HistogramValue, ResetHint, ValueKind};
use ravel_types::logstream::{AttrValue, LogStreamId};

use crate::config::{DEFAULT_MAX_SAMPLES, EngineConfig};
use crate::erasure::ErasurePredicate;
use crate::fetcher::{FetchedHistogramSeries, FetchedSeriesSoa, SamplePriority};
use crate::phase_accounting::QueryPhase;
use crate::span_fetcher::SpanRow;

/// The queryfrag protocol version this build speaks. A `FetchRequest` carrying
/// any other value is rejected by [`check_protocol_version`] so the coordinator
/// falls back to fully local execution (ADR-0071 version-skew rule), never
/// misinterprets a future frame layout.
///
/// Bumped 1 -> 2 for the ADR-0071 amendment: the shared bearer token on
/// `Pinned` fetches is replaced by a per-tenant, per-query fragment capability
/// ([`FragmentClaims`]). Bumped 2 -> 3 for ADR-0096: `Run` and `HistogramRun`
/// carry the four packed per-sample provenance columns and `HistogramRun`
/// carries typed `HistogramRecord`s, and both encoders now emit them, so a
/// run-merged scalar run and a native-histogram run cross the wire bit-exactly
/// (issue #379, the epic's final commit). This is a version bump on an existing
/// versioned wire field, not a frozen persistent-format change. A version-skewed
/// worker is dropped at routing time (never a hard error), so a rolling deploy
/// degrades to coordinator-local execution, never to a wrong answer.
///
/// Bumped 3 -> 4 for ADR-0103 (epic #64): the coordinator now sets
/// `FetchRequest.partial_aggregate` live on an eligible instant
/// `count_over_time` query, and `MergedSource` consumes the reply through
/// `query_precomputed_count`. The `PartialAggregateRequest`/`PartialAggregate`
/// frame additions and their decode-side support landed earlier with no
/// behavior change (the ADR-0096 staging pattern); this bump activates them,
/// together with the consumer, in one commit. This is load-bearing: the
/// worker's pushdown branch returns the partial INSTEAD OF raw runs, so a
/// build that sent the request without a consumer would silently see zero raw
/// series and no replacement. A version-3 worker seeing a version-4 request
/// returns `Unsupported` through [`check_protocol_version`], which the
/// coordinator maps to a silent local fallback, so a rolling deploy degrades
/// to raw fetch, never a corrupt answer -- the same pattern as the 2 -> 3
/// bump above.
///
/// Bumped 4 -> 5 for ADR-1689 decision 3: SQL slice `DoGet` moves onto the
/// dedicated fragment listener, and a worker with `--fragment-listener` refuses
/// slice tickets on its public listener. No queryfrag frame changes; the bump
/// exists so the routing-time version filter keeps both lanes from dialing a
/// worker that serves slices on the other listener. A skewed worker's slices
/// run coordinator-local, exactly as for the bumps above.
///
/// Bumped 5 -> 6 for ADR-5698 decision 8: `SeriesFrame` and `HistogramFrame`
/// carry the temporality of their samples, and a worker now returns delta
/// series, one temporality per frame, instead of refusing them. A version-5
/// coordinator would drop the field and read delta samples as cumulative, so
/// the bump is what keeps it from receiving one: the worker answers its
/// request `Unsupported` before fetching anything. An absent field on a
/// version-6 frame reads as cumulative, which the same exact match makes safe:
/// a frame arrives only from a worker that accepted a version-6 request, and
/// such a worker sets the field on every delta frame.
pub const PROTOCOL_VERSION: u32 = 6;

/// The ceiling on how many response frames a coordinator accepts for ONE slice
/// before refusing it (issue #1687 part B). Paired with the per-slice byte cap
/// [`slice_byte_cap`] resolves, this is what bounds the memory a remote can
/// make a coordinator hold.
///
/// A conforming worker emits one frame per returned run (one per
/// (series, segment) pair for scalars, one per native-histogram series, or one
/// per partial aggregate on the pushdown path) plus one terminal summary, so
/// this is a ceiling on runs, not on distinct series: at
/// `EngineConfig::default`'s `max_series` of 10_000 a slice would have to carry
/// full-cardinality runs from more than 104 segments to reach it. It is not a
/// bound no legitimate slice can cross -- a slice packing enough segments can,
/// and is then refused as a budget error naming both counts, the same class of
/// refusal as a bytes-scanned trip -- but a slice that large costs the
/// coordinator more memory than it can hold decoded anyway, which is the bound
/// this exists to enforce.
///
/// A count cap is needed on top of the byte cap because an empty frame costs 2
/// wire bytes: at that size [`MAX_SLICE_RESPONSE_BYTES`] alone would admit
/// 115165824 frames, so the byte cap does not bound a frame count at the sizes
/// a remote chooses.
pub const MAX_SLICE_RESPONSE_FRAMES: usize = 1 << 20;

/// The wire cost of one scalar sample at its NARROWEST: a 1-byte zig-zag
/// `ts_delta` plus an 8-byte `fixed64` `value_bits`, both inside packed
/// columns, so neither carries a tag of its own.
///
/// A floor, not a bound. `ts_delta` is a varint, so a run whose samples sit far
/// apart in time pays more; [`WIRE_BYTES_PER_SAMPLE_WIDEST`] is the other end.
///
/// Pinned by `distrib::slice_cap_tests::a_stock_config_decodes_under_the_absolute_byte_cap`,
/// which asserts 4096 samples at this shape encode to 36_912 bytes: 4096 * 9
/// plus [`WIRE_BYTES_PER_FRAME`].
pub const WIRE_BYTES_PER_SAMPLE_NARROWEST: u64 = 9;

/// The wire cost of one scalar sample at its WIDEST: a `ts_delta` whose zig-zag
/// fills all 10 bytes a `sint64` varint can take, plus the fixed 8 bytes of
/// `value_bits`. No scalar sample's own two columns can cost more than this.
///
/// Pinned by `slice_cap_tests::the_wire_ceiling_admits_a_slice_at_the_sample_budget`
/// below, which encodes a run of `ts_delta: i64::MIN` (zig-zag `u64::MAX`, the
/// widest varint there is) and asserts the per-sample figure.
pub const WIRE_BYTES_PER_SAMPLE_WIDEST: u64 = 18;

/// The wire bytes one response frame costs beside its samples, at the shape
/// the two tests above pin: the frame, series-frame, run, `series_id` and
/// single-`__name__`-label framing around the two packed sample columns, in a
/// 4096-sample frame that encodes to 36_912 bytes (4096 * 9 + 48).
///
/// One pinned shape's framing, not an upper bound over every frame. A frame
/// with more or longer labels spends more, and so does a larger one: each
/// packed column carries a length-delimiter varint that widens with its own
/// payload, which is why
/// `slice_cap_tests::the_wire_ceiling_admits_a_slice_at_the_sample_budget`
/// pins the per-sample figures as a marginal rate and this one at a fixed
/// size. [`MAX_SLICE_RESPONSE_BYTES`] spends it as headroom for framing, not
/// as an exact accounting of it.
pub const WIRE_BYTES_PER_FRAME: u64 = 48;

/// The absolute ceiling on the wire bytes a coordinator accepts for ONE slice
/// (issue #1687). Not a tuning knob: it is fixed, no configuration raises or
/// lowers it, and it applies on a deployment that configured nothing.
/// [`slice_byte_cap`] returns it for every config.
///
/// # Where the number comes from
///
/// Derived from the sample budget rather than picked, so the two limits cannot
/// drift apart:
///
/// ```text
/// DEFAULT_MAX_SAMPLES * WIRE_BYTES_PER_SAMPLE_WIDEST   10_000_000 * 18 = 180_000_000
/// + MAX_SLICE_RESPONSE_FRAMES * WIRE_BYTES_PER_FRAME  +  1_048_576 * 48 =  50_331_648
///                                                      = 230_331_648 bytes
/// ```
///
/// A worker is authorized to return [`DEFAULT_MAX_SAMPLES`] samples in one
/// slice: on the federation path it enforces exactly that over what a
/// resolve-scope slice is about to return
/// (`distrib::service::QueryFragmentService::resolve_scope_count_refusal`), and
/// on the intra-cluster path nothing bounds a single slice's response below it
/// either. So a ceiling under the wire size of a slice at that budget refuses
/// queries this deployment's own configured limits permit. The first term is
/// that wire size at the widest a sample can encode; the second is the framing
/// for a slice spread over as many frames as [`MAX_SLICE_RESPONSE_FRAMES`]
/// admits, at [`WIRE_BYTES_PER_FRAME`] each.
///
/// It is still not a bound no slice can cross, and it is not meant to be: a run
/// whose per-sample provenance columns are present (`Run` fields 6-9,
/// `proto/ravel/queryfrag.proto`) carries four more packed columns per sample,
/// and a frame with many or long labels spends more framing than the pinned
/// figure. A slice that does cross is refused as a budget error naming both
/// figures, the same class of refusal as a bytes-scanned trip.
///
/// # What it is independent of
///
/// `EngineConfig::max_bytes_scanned` is a STORE-byte budget enforced on a
/// different path (over `total_s3_bytes` as slices complete) and is not the
/// same measure: since #1725 each slice carries the query's whole
/// `max_bytes_scanned` as its own store-byte budget, so a slice may
/// legitimately scan that many compressed store bytes, and a scalar sample
/// costs at least [`WIRE_BYTES_PER_SAMPLE_NARROWEST`] wire bytes uncompressed.
/// Letting the store budget lower this cap would refuse a slice that stayed
/// inside the budget its operator configured, quoting a wire figure nobody set.
///
/// # What multiplies it
///
/// The cap is PER SLICE, and every in-flight slice decodes through its own
/// decoder holding the full cap, so what a coordinator can hold at once is this
/// figure times the number of decoders in flight. That multiplier differs by
/// path and neither spelling of it is
/// [`DEFAULT_MAX_PARALLEL_SLICES`](super::partition::DEFAULT_MAX_PARALLEL_SLICES)
/// alone; docs/guides/distributed-query.md states both, and
/// `the_documented_fan_out_worst_case_matches_the_constants` pins the figures
/// it quotes.
pub const MAX_SLICE_RESPONSE_BYTES: u64 = DEFAULT_MAX_SAMPLES as u64 * WIRE_BYTES_PER_SAMPLE_WIDEST
    + MAX_SLICE_RESPONSE_FRAMES as u64 * WIRE_BYTES_PER_FRAME;

/// The per-slice wire-byte cap a coordinator running `config` applies:
/// [`MAX_SLICE_RESPONSE_BYTES`], for every config.
///
/// The parameter is deliberately unread. This is the single place that decides
/// a coordinator's wire cap, and what it decides is that nothing in the
/// coordinator's configuration moves it: `max_bytes_scanned` is a store-byte
/// budget, not a wire-byte one, and coupling the two here refused a slice that
/// scanned inside its configured budget while its response frames, a larger
/// and separately counted quantity, crossed the same number. Taking the
/// config keeps that decision expressible against a real `EngineConfig` in a
/// test rather than stated only in prose.
pub fn slice_byte_cap(_config: &EngineConfig) -> u64 {
    MAX_SLICE_RESPONSE_BYTES
}

/// The fragment-capability claim-set version (ADR-0071 amendment, decision 2).
/// Distinct from [`PROTOCOL_VERSION`]: it versions the canonical claim encoding
/// [`encode_claims`] produces and the MAC covers, so the claim layout can evolve
/// under its own number without moving the wire protocol version. A verifier
/// recomputes the MAC over the exact bytes the minter signed, so a mismatched
/// claim version simply fails the MAC check.
pub const CAPABILITY_VERSION: u32 = 1;

/// The fixed width of the canonical claim encoding [`encode_claims`] produces:
/// `capability_version` (u32) + `tenant_hash` (16) + `signal` (u32) +
/// `query_id` (16) + `expires_unix_ns` (i64), big-endian, no padding.
pub const CAPABILITY_CLAIMS_LEN: usize = 4 + 16 + 4 + 16 + 8;

/// The width of the keyed-BLAKE3 MAC appended to the claims.
pub const CAPABILITY_MAC_LEN: usize = 32;

/// The total on-wire width of a fragment capability: the canonical claims
/// followed by their MAC.
pub const CAPABILITY_LEN: usize = CAPABILITY_CLAIMS_LEN + CAPABILITY_MAC_LEN;

/// The claim set of a fragment capability (ADR-0071 amendment, decision 2): the
/// exact authority a `Pinned` fetch carries, naming one tenant, one signal, one
/// query, and an absolute expiry. Transient, never stored. A capability is these
/// claims in their canonical fixed-width encoding followed by a keyed-BLAKE3 MAC
/// over that encoding; the worker recomputes the MAC and requires the request's
/// `tenant_hash`/`signal`/`query_id` to equal the claims, so a capability minted
/// for one tenant cannot authorize a fetch that names another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FragmentClaims {
    /// The claim-set version ([`CAPABILITY_VERSION`]).
    pub capability_version: u32,
    /// The 16-byte tenant hash the capability authorizes.
    pub tenant_hash: [u8; 16],
    /// The signal discriminant ([`signal_to_u32`]) the capability authorizes.
    pub signal: u32,
    /// The 16-byte query id the capability is scoped to.
    pub query_id: [u8; 16],
    /// The absolute deadline, in unix nanoseconds, past which the capability is
    /// rejected. The coordinator sets this to the query's own deadline, so
    /// expiry reuses the clock the protocol already enforces cluster-wide.
    pub expires_unix_ns: i64,
}

/// The canonical fixed-width big-endian encoding of a claim set. Total and
/// infallible: the same claims always produce the same [`CAPABILITY_CLAIMS_LEN`]
/// bytes, so the minter and every verifier compute the MAC over identical input.
fn encode_claims(claims: &FragmentClaims) -> [u8; CAPABILITY_CLAIMS_LEN] {
    let mut out = [0u8; CAPABILITY_CLAIMS_LEN];
    out[0..4].copy_from_slice(&claims.capability_version.to_be_bytes());
    out[4..20].copy_from_slice(&claims.tenant_hash);
    out[20..24].copy_from_slice(&claims.signal.to_be_bytes());
    out[24..40].copy_from_slice(&claims.query_id);
    out[40..48].copy_from_slice(&claims.expires_unix_ns.to_be_bytes());
    out
}

/// The keyed-BLAKE3 MAC of a claim set under `key`. BLAKE3 is the workspace's
/// content-hash primitive; this is its keyed/MAC mode, the same construction
/// `ravel_catalog::auth_token_map` and `ravel_query::http::tenant` use. The MAC
/// covers the canonical claim bytes, so any flipped claim byte changes the MAC.
pub fn capability_mac(key: &[u8; 32], claims: &FragmentClaims) -> [u8; 32] {
    *blake3::keyed_hash(key, &encode_claims(claims)).as_bytes()
}

/// Mint a capability: the canonical claims followed by their MAC under `key`.
/// The coordinator mints one per query and attaches it to every slice; the bytes
/// are transient wire only, never stored. Deterministic in `(key, claims)`, so a
/// re-dispatch of the same slice mints byte-identical bytes.
pub fn mint_capability(key: &[u8; 32], claims: &FragmentClaims) -> Vec<u8> {
    let mut out = Vec::with_capacity(CAPABILITY_LEN);
    out.extend_from_slice(&encode_claims(claims));
    out.extend_from_slice(&capability_mac(key, claims));
    out
}

/// Split a capability's on-wire bytes into its claims and presented MAC, without
/// verifying the MAC (the verifier recomputes it with [`capability_mac`] and
/// compares in constant time). A capability of any other length is a typed
/// error, never a truncated or zero-padded claim set.
pub fn decode_capability(bytes: &[u8]) -> Result<(FragmentClaims, [u8; 32]), CodecError> {
    if bytes.len() != CAPABILITY_LEN {
        return Err(CodecError::BadCapabilityLength { got: bytes.len() });
    }
    let (claim_bytes, mac_bytes) = bytes.split_at(CAPABILITY_CLAIMS_LEN);
    let capability_version = u32::from_be_bytes(claim_bytes[0..4].try_into().unwrap_or_default());
    let tenant_hash: [u8; 16] = claim_bytes[4..20].try_into().unwrap_or_default();
    let signal = u32::from_be_bytes(claim_bytes[20..24].try_into().unwrap_or_default());
    let query_id: [u8; 16] = claim_bytes[24..40].try_into().unwrap_or_default();
    let expires_unix_ns = i64::from_be_bytes(claim_bytes[40..48].try_into().unwrap_or_default());
    let mac: [u8; 32] = mac_bytes
        .try_into()
        .map_err(|_| CodecError::BadCapabilityLength { got: bytes.len() })?;
    Ok((
        FragmentClaims {
            capability_version,
            tenant_hash,
            signal,
            query_id,
            expires_unix_ns,
        },
        mac,
    ))
}

/// A queryfrag message could not be mapped to or from its in-memory shape.
/// Every variant names a specific malformation; none is recoverable by
/// retrying the same bytes, so the coordinator treats a decode failure as a
/// corrupt slice (fail the query), distinct from a version mismatch (fall back
/// to local).
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum CodecError {
    #[error("unknown queryfrag protocol version {got}, this build speaks {expected}")]
    UnknownProtocolVersion { got: u32, expected: u32 },
    #[error("series id is {got} bytes, expected 16")]
    BadSeriesId { got: usize },
    #[error("segment content hash is {got} bytes, expected 32")]
    BadContentHash { got: usize },
    #[error("run has {timestamps} timestamp deltas but {values} value words")]
    RunLengthMismatch { timestamps: usize, values: usize },
    #[error(
        "run provenance columns disagree in length: prov_created_delta {created}, \
         prov_epoch_delta {epoch}, prov_seq_delta {seq}, prov_in_page_index \
         {in_page_index}, samples {samples}"
    )]
    ProvenanceLengthMismatch {
        created: usize,
        epoch: usize,
        seq: usize,
        in_page_index: usize,
        samples: usize,
    },
    #[error("unknown label-matcher op discriminant {0}")]
    UnknownMatcherOp(i32),
    #[error("regex matcher {name:?} pattern {pattern:?} did not compile: {reason}")]
    InvalidRegex {
        name: String,
        pattern: String,
        reason: String,
    },
    #[error("unknown signal discriminant {0}")]
    UnknownSignal(u32),
    #[error("unknown temporality discriminant {0}")]
    UnknownTemporality(i32),
    #[error("unknown status code discriminant {0}")]
    UnknownStatusCode(i32),
    #[error("frame carried no `frame` oneof variant")]
    EmptyFrame,
    #[error("summary frame carried no accounting snapshot")]
    MissingAccounting,
    #[error("summary frame carried no status")]
    MissingStatus,
    #[error("series labels invalid: {0}")]
    InvalidLabels(String),
    #[error("segment level discriminant {0} is neither L0 (0) nor L1 (1)")]
    UnknownSegmentLevel(u32),
    #[error("fragment capability is {got} bytes, expected {CAPABILITY_LEN}")]
    BadCapabilityLength { got: usize },
    #[error("log stream id is {got} bytes, expected 16")]
    BadStreamId { got: usize },
    #[error("log trace id is {got} bytes, expected 16 (or 0 for absent)")]
    BadTraceId { got: usize },
    #[error("log span id is {got} bytes, expected 8 (or 0 for absent)")]
    BadSpanId { got: usize },
    #[error("log severity number {got} does not fit in a u8")]
    SeverityOutOfRange { got: u32 },
    #[error("log attribute carried no value")]
    MissingAttrValue,
    #[error("span trace id is {got} bytes, expected 16")]
    BadSpanTraceId { got: usize },
    #[error("span id is {got} bytes, expected 8")]
    BadSpanSpanId { got: usize },
    #[error("span parent id is {got} bytes, expected 8 (or 0 for absent)")]
    BadSpanParentId { got: usize },
    #[error("span status code {got} is not a known OTLP StatusCode (0 Unset, 1 Ok, 2 Error)")]
    UnknownSpanStatusCode { got: u32 },
    #[error("histogram record carried no `counts` oneof variant")]
    MissingHistogramCounts,
    #[error("unknown histogram reset-hint discriminant {0}")]
    UnknownResetHint(i32),
    #[error("histogram run has {timestamps} timestamp deltas but {records} records")]
    HistogramRunLengthMismatch { timestamps: usize, records: usize },
    #[error("histogram span has length 0 (every span must cover at least one bucket)")]
    HistogramSpanLengthZero,
    #[error("histogram scale {scale} is below the -53 custom-boundary minimum")]
    HistogramScaleTooSmall { scale: i32 },
    #[error(
        "histogram custom_values must be present, non-empty, and strictly ascending iff \
         scale == -53"
    )]
    HistogramCustomValuesMismatch,
    #[error("histogram side has {buckets} bucket counts but its spans cover {spans} buckets")]
    HistogramBucketCountMismatch { spans: u64, buckets: usize },
    #[error("histogram count is less than its zero_count or its total bucket count")]
    HistogramCountInconsistent,
    /// The remote streamed more response frames for one slice than the
    /// coordinator accepts (issue #1687 part B). `frames` is the count
    /// including the frame that crossed the cap; the coordinator stops reading
    /// the stream there, so no frame past it is ever held.
    #[error(
        "slice stream carried {frames} response frames, exceeding the coordinator's cap of \
         {max} frames for one slice"
    )]
    SliceFrameCapExceeded { frames: usize, max: usize },
    /// The remote streamed more response bytes for one slice than
    /// [`MAX_SLICE_RESPONSE_BYTES`] allows (issue #1687 part B). `bytes`
    /// counts the protobuf-encoded length of every frame received so far,
    /// including the one that crossed the cap; it is a wire-frame figure, not
    /// S3 bytes and not decoded in-memory size.
    #[error(
        "slice stream carried {bytes} response frame bytes, exceeding the coordinator's cap of \
         {max} bytes for one slice"
    )]
    SliceByteCapExceeded { bytes: u64, max: u64 },
}

/// Rejects any protocol version this build does not speak. `Ok(())` only for
/// the exact [`PROTOCOL_VERSION`]; the caller maps `Err` to a silent local
/// fallback (ADR-0071), so version skew degrades gracefully rather than
/// erroring a user's query.
pub fn check_protocol_version(got: u32) -> Result<(), CodecError> {
    if got == PROTOCOL_VERSION {
        Ok(())
    } else {
        Err(CodecError::UnknownProtocolVersion {
            got,
            expected: PROTOCOL_VERSION,
        })
    }
}

// ---- Signal <-> u32 -------------------------------------------------------

/// Maps a [`Signal`] to its wire discriminant. Explicit, not `as u32`: the
/// enum has no `#[repr]`, and the wire contract must not shift if a variant is
/// ever inserted (persistent-contract discipline applied to a transient wire).
pub fn signal_to_u32(signal: Signal) -> u32 {
    match signal {
        Signal::Metrics => 0,
        Signal::Logs => 1,
        Signal::Spans => 2,
        Signal::Profiles => 3,
        Signal::Alerts => 4,
        Signal::Audit => 5,
    }
}

/// Inverse of [`signal_to_u32`]; an unrecognized discriminant is a typed
/// error, never a silent default to `Metrics`.
pub fn signal_from_u32(raw: u32) -> Result<Signal, CodecError> {
    match raw {
        0 => Ok(Signal::Metrics),
        1 => Ok(Signal::Logs),
        2 => Ok(Signal::Spans),
        3 => Ok(Signal::Profiles),
        4 => Ok(Signal::Alerts),
        5 => Ok(Signal::Audit),
        other => Err(CodecError::UnknownSignal(other)),
    }
}

// ---- SeriesFrame <-> FetchedSeriesSoa -------------------------------------

/// Encodes one decoded per-segment scalar series as a `SeriesFrame` carrying a
/// single run. A `FetchedSeriesSoa` is one series' samples from one segment, so
/// it maps to exactly one [`pb::Run`]; the labels are written once. Timestamps
/// become zig-zag deltas (delta-from-zero for the first), values become raw
/// bit patterns.
///
/// `pb::Run` now carries the four packed per-sample provenance columns
/// (`prov_created_delta`/`prov_epoch_delta`/`prov_seq_delta`/
/// `prov_in_page_index`, ADR-0096 decision 1), so a run-merged run's
/// per-sample dedup priority column
/// ([`FetchedSeriesSoa::per_sample_priorities`]) is representable on the wire.
/// When the column is `Some`, its samples' keys are delta-encoded into those
/// four fields; when `None` the four fields stay empty and, because proto3
/// omits empty packed repeated fields, the run encodes byte-identical to one
/// predating this change.
///
/// As of [`PROTOCOL_VERSION`] 3 (ADR-0096 decision 3 step 4, issue #379) this
/// encoder is live on the distributed fetch path: the service-level refusal that
/// once handed a `per_sample_priorities`-bearing slice to the coordinator's
/// local fallback is gone, so a merged L1 run's column crosses the wire here and
/// [`decode_series_frame`] restores it. The version gate ([`check_protocol_version`]
/// at the request level, and the intra-cluster routing filter) guarantees only a
/// coordinator speaking version 3 ever receives such a frame, so the column is
/// never silently dropped by an older decoder.
pub fn encode_series_frame(series: &FetchedSeriesSoa) -> pb::SeriesFrame {
    let (prov_created_delta, prov_epoch_delta, prov_seq_delta, prov_in_page_index) =
        encode_sample_priorities(&series.per_sample_priorities);
    pb::SeriesFrame {
        series_id: series.series_id.0.to_vec(),
        labels: encode_labels(&series.labels),
        runs: vec![pb::Run {
            created_unix_ns: series.created_unix_ns,
            writer_epoch: series.writer_epoch,
            writer_seq: series.writer_seq,
            ts_delta: encode_ts_deltas(&series.timestamps),
            value_bits: series.values.iter().map(|v| v.to_bits()).collect(),
            prov_created_delta,
            prov_epoch_delta,
            prov_seq_delta,
            prov_in_page_index,
        }],
        temporality: encode_temporality(series.value_kind),
    }
}

/// The frame temporality of a stored value kind. Whether the kind is scalar or
/// histogram is the frame type's to say.
fn encode_temporality(kind: ValueKind) -> i32 {
    let temporality = if kind.is_delta() {
        pb::Temporality::Delta
    } else {
        pb::Temporality::Cumulative
    };
    temporality as i32
}

/// Whether a frame's samples are delta. A value this build does not know is
/// [`CodecError::UnknownTemporality`], never read as cumulative.
fn decode_is_delta(temporality: i32) -> Result<bool, CodecError> {
    match pb::Temporality::try_from(temporality) {
        Ok(pb::Temporality::Cumulative) => Ok(false),
        Ok(pb::Temporality::Delta) => Ok(true),
        Err(_) => Err(CodecError::UnknownTemporality(temporality)),
    }
}

/// Decodes a `SeriesFrame` back into one [`FetchedSeriesSoa`] per run, so a
/// frame that batched several segments' runs of one series id fans back out to
/// the same per-segment shapes the local path produces. The series id and
/// labels are shared across the frame's runs.
pub fn decode_series_frame(frame: pb::SeriesFrame) -> Result<Vec<FetchedSeriesSoa>, CodecError> {
    let value_kind = if decode_is_delta(frame.temporality)? {
        ValueKind::DeltaScalar
    } else {
        ValueKind::Scalar
    };
    let series_id = decode_series_id(&frame.series_id)?;
    let labels = decode_labels(frame.labels)?;
    frame
        .runs
        .into_iter()
        .map(|run| {
            if run.ts_delta.len() != run.value_bits.len() {
                return Err(CodecError::RunLengthMismatch {
                    timestamps: run.ts_delta.len(),
                    values: run.value_bits.len(),
                });
            }
            let per_sample_priorities = decode_sample_priorities(
                &run.prov_created_delta,
                &run.prov_epoch_delta,
                &run.prov_seq_delta,
                &run.prov_in_page_index,
                run.ts_delta.len(),
            )?;
            Ok(FetchedSeriesSoa {
                series_id,
                labels: labels.clone(),
                timestamps: decode_ts_deltas(&run.ts_delta),
                values: run.value_bits.iter().map(|b| f64::from_bits(*b)).collect(),
                created_unix_ns: run.created_unix_ns,
                writer_epoch: run.writer_epoch,
                writer_seq: run.writer_seq,
                per_sample_priorities,
                value_kind,
            })
        })
        .collect()
}

/// Zig-zag delta encoding: the first entry is the delta from zero, each later
/// entry the delta from its predecessor. `wrapping_sub` keeps `i64` extremes
/// reversible (prost applies the sint64 zig-zag transform on the wire).
fn encode_ts_deltas(timestamps: &[i64]) -> Vec<i64> {
    let mut out = Vec::with_capacity(timestamps.len());
    let mut prev: i64 = 0;
    for &ts in timestamps {
        out.push(ts.wrapping_sub(prev));
        prev = ts;
    }
    out
}

/// Inverse of [`encode_ts_deltas`]: a running `wrapping_add` prefix sum.
fn decode_ts_deltas(deltas: &[i64]) -> Vec<i64> {
    let mut out = Vec::with_capacity(deltas.len());
    let mut acc: i64 = 0;
    for &d in deltas {
        acc = acc.wrapping_add(d);
        out.push(acc);
    }
    out
}

/// The `u64`-domain twin of [`encode_ts_deltas`] for the `writer_epoch` and
/// `writer_seq` provenance columns. Each value crosses the delta-transform
/// boundary as `v as i64`, a two's-complement bit reinterpretation, never a
/// numeric conversion: `u64 as i64` and its inverse `i64 as u64` are total
/// bitcasts, so every one of the `2^64` possible `u64`s maps to a distinct
/// `i64` bit pattern and back. The `wrapping_sub` delta then operates on that
/// bit pattern, and `wrapping_sub`/`wrapping_add` are bit-identical across
/// `i64` and `u64` (one two's-complement adder). So the round trip through
/// [`decode_u64_deltas`] recovers every original `u64` exactly; the dedup key
/// cannot be silently corrupted at this boundary. prost then applies the
/// sint64 zig-zag transform over the `i64` we hand it, reversed on decode.
fn encode_u64_deltas(values: &[u64]) -> Vec<i64> {
    let mut out = Vec::with_capacity(values.len());
    let mut prev: i64 = 0;
    for &v in values {
        let cur = v as i64;
        out.push(cur.wrapping_sub(prev));
        prev = cur;
    }
    out
}

/// Inverse of [`encode_u64_deltas`]: a running `wrapping_add` prefix sum whose
/// `i64` accumulator is reinterpreted back to `u64` per element.
fn decode_u64_deltas(deltas: &[i64]) -> Vec<u64> {
    let mut out = Vec::with_capacity(deltas.len());
    let mut acc: i64 = 0;
    for &d in deltas {
        acc = acc.wrapping_add(d);
        out.push(acc as u64);
    }
    out
}

/// Encodes the optional per-sample provenance column into the four packed run
/// columns (ADR-0096 decision 1). `None` yields four empty vecs, which proto3
/// omits from the wire entirely, so a run-wide run stays byte-identical to one
/// predating these fields. `Some` yields the four parallel columns:
/// `created`/`epoch`/`seq` delta-transformed (the first two through the signed
/// transform, the `u64` pair through [`encode_u64_deltas`]) and
/// `in_page_index` copied verbatim (`uint32`, not delta-transformed).
fn encode_sample_priorities(
    priorities: &Option<Vec<SamplePriority>>,
) -> (Vec<i64>, Vec<i64>, Vec<i64>, Vec<u32>) {
    match priorities {
        None => (Vec::new(), Vec::new(), Vec::new(), Vec::new()),
        Some(ps) => {
            let created: Vec<i64> = ps.iter().map(|p| p.created_unix_ns).collect();
            let epoch: Vec<u64> = ps.iter().map(|p| p.writer_epoch).collect();
            let seq: Vec<u64> = ps.iter().map(|p| p.writer_seq).collect();
            let in_page_index: Vec<u32> = ps.iter().map(|p| p.in_page_index).collect();
            (
                encode_ts_deltas(&created),
                encode_u64_deltas(&epoch),
                encode_u64_deltas(&seq),
                in_page_index,
            )
        }
    }
}

/// Inverse of [`encode_sample_priorities`]. All four columns empty decodes to
/// `None` (run-wide provenance). If any is non-empty, all four must be present
/// and every column's length must equal `sample_count` (the run's `ts_delta`
/// length); an all-or-nothing disagreement is a typed
/// [`CodecError::ProvenanceLengthMismatch`], mirroring
/// [`CodecError::RunLengthMismatch`], never a truncated or fabricated key.
fn decode_sample_priorities(
    created_delta: &[i64],
    epoch_delta: &[i64],
    seq_delta: &[i64],
    in_page_index: &[u32],
    sample_count: usize,
) -> Result<Option<Vec<SamplePriority>>, CodecError> {
    if created_delta.is_empty()
        && epoch_delta.is_empty()
        && seq_delta.is_empty()
        && in_page_index.is_empty()
    {
        return Ok(None);
    }
    if created_delta.len() != sample_count
        || epoch_delta.len() != sample_count
        || seq_delta.len() != sample_count
        || in_page_index.len() != sample_count
    {
        return Err(CodecError::ProvenanceLengthMismatch {
            created: created_delta.len(),
            epoch: epoch_delta.len(),
            seq: seq_delta.len(),
            in_page_index: in_page_index.len(),
            samples: sample_count,
        });
    }
    let created = decode_ts_deltas(created_delta);
    let epoch = decode_u64_deltas(epoch_delta);
    let seq = decode_u64_deltas(seq_delta);
    let priorities = (0..sample_count)
        .map(|i| SamplePriority {
            created_unix_ns: created[i],
            writer_epoch: epoch[i],
            writer_seq: seq[i],
            in_page_index: in_page_index[i],
        })
        .collect();
    Ok(Some(priorities))
}

// ---- HistogramRecord <-> ravel_segment::HistogramValue --------------------

/// Encodes decoded native-histogram samples as typed [`pb::HistogramRecord`]s
/// (ADR-0096 decision 2), mirroring [`HistogramValue`] field for field. Every
/// `f64` crosses as its [`f64::to_bits`] pattern (proto `fixed64`), never a
/// proto double, so NaN payloads, signalling NaNs, and `-0.0` survive the wire
/// byte-for-byte, the same discipline [`encode_series_frame`] applies to scalar
/// sample values.
///
/// `sum: None` stays distinct from a present value (proto3 `optional`).
/// `custom_values: None` maps to an empty repeated field, which proto3 omits;
/// on decode an empty field is read back as `None`. For a well-formed
/// histogram this is lossless: a `Some` custom-values set is never empty (it is
/// present iff `scale == -53`, with ascending boundaries), so the only value
/// that maps to the empty wire form is `None`.
///
/// As of [`PROTOCOL_VERSION`] 3 (ADR-0096 decision 3 step 4, #379) this encoder
/// is live: the worker's histogram-slice refusal is gone, so a native-histogram
/// series' records cross the wire here and [`decode_histogram_records`] restores
/// them. It is also proven structurally by this module's round-trip property
/// test against [`HistogramValue`].
pub fn encode_histogram_records(values: &[HistogramValue]) -> Vec<pb::HistogramRecord> {
    values.iter().map(encode_histogram_record).collect()
}

fn encode_histogram_record(value: &HistogramValue) -> pb::HistogramRecord {
    pb::HistogramRecord {
        scale: value.scale,
        zero_threshold_bits: value.zero_threshold.to_bits(),
        sum_bits: value.sum.map(f64::to_bits),
        custom_values_bits: value
            .custom_values
            .as_ref()
            .map(|bounds| bounds.iter().map(|b| b.to_bits()).collect())
            .unwrap_or_default(),
        positive_spans: value
            .positive_spans
            .iter()
            .map(encode_histogram_span)
            .collect(),
        negative_spans: value
            .negative_spans
            .iter()
            .map(encode_histogram_span)
            .collect(),
        counts: Some(encode_histogram_counts(&value.counts)),
        reset_hint: encode_reset_hint(value.reset_hint) as i32,
    }
}

/// Inverse of [`encode_histogram_records`]. Every malformation is a typed
/// [`CodecError`], never a panic or a silently defaulted field: a record with
/// no `counts` oneof member is [`CodecError::MissingHistogramCounts`], and an
/// unknown reset-hint discriminant is [`CodecError::UnknownResetHint`].
pub fn decode_histogram_records(
    records: &[pb::HistogramRecord],
) -> Result<Vec<HistogramValue>, CodecError> {
    records.iter().map(decode_histogram_record).collect()
}

fn decode_histogram_record(record: &pb::HistogramRecord) -> Result<HistogramValue, CodecError> {
    let counts = record
        .counts
        .as_ref()
        .ok_or(CodecError::MissingHistogramCounts)?;
    // An empty repeated field is absent on the wire (proto3), so it decodes to
    // `None`; a non-empty one to `Some`. See `encode_histogram_records` on why
    // this is lossless for a well-formed histogram.
    let custom_values = if record.custom_values_bits.is_empty() {
        None
    } else {
        Some(
            record
                .custom_values_bits
                .iter()
                .map(|b| f64::from_bits(*b))
                .collect(),
        )
    };
    Ok(HistogramValue {
        scale: record.scale,
        zero_threshold: f64::from_bits(record.zero_threshold_bits),
        sum: record.sum_bits.map(f64::from_bits),
        custom_values,
        positive_spans: record
            .positive_spans
            .iter()
            .map(decode_histogram_span)
            .collect(),
        negative_spans: record
            .negative_spans
            .iter()
            .map(decode_histogram_span)
            .collect(),
        counts: decode_histogram_counts(counts),
        reset_hint: decode_reset_hint(record.reset_hint)?,
    })
}

fn encode_histogram_span(span: &HistogramSpan) -> pb::HistogramSpan {
    pb::HistogramSpan {
        offset: span.offset,
        length: span.length,
    }
}

fn decode_histogram_span(span: &pb::HistogramSpan) -> HistogramSpan {
    HistogramSpan {
        offset: span.offset,
        length: span.length,
    }
}

/// Encodes the counts variant, carrying every float as its [`f64::to_bits`]
/// pattern so `-0.0` and NaN bucket counts survive exactly (the float variant
/// really does hold arbitrary `f64` counts after exponential-histogram scaling).
fn encode_histogram_counts(counts: &HistogramCounts) -> pb::histogram_record::Counts {
    use pb::histogram_record::Counts;
    match counts {
        HistogramCounts::Int {
            zero_count,
            count,
            positive,
            negative,
        } => Counts::IntCounts(pb::HistogramCountsInt {
            zero_count: *zero_count,
            count: *count,
            positive: positive.clone(),
            negative: negative.clone(),
        }),
        HistogramCounts::Float {
            zero_count,
            count,
            positive,
            negative,
        } => Counts::FloatCounts(pb::HistogramCountsFloat {
            zero_count_bits: zero_count.to_bits(),
            count_bits: count.to_bits(),
            positive_bits: positive.iter().map(|v| v.to_bits()).collect(),
            negative_bits: negative.iter().map(|v| v.to_bits()).collect(),
        }),
    }
}

fn decode_histogram_counts(counts: &pb::histogram_record::Counts) -> HistogramCounts {
    use pb::histogram_record::Counts;
    match counts {
        Counts::IntCounts(c) => HistogramCounts::Int {
            zero_count: c.zero_count,
            count: c.count,
            positive: c.positive.clone(),
            negative: c.negative.clone(),
        },
        Counts::FloatCounts(c) => HistogramCounts::Float {
            zero_count: f64::from_bits(c.zero_count_bits),
            count: f64::from_bits(c.count_bits),
            positive: c.positive_bits.iter().map(|b| f64::from_bits(*b)).collect(),
            negative: c.negative_bits.iter().map(|b| f64::from_bits(*b)).collect(),
        },
    }
}

/// Maps a [`ResetHint`] to its wire enum. Explicit, not `as i32`: mirrors
/// [`signal_to_u32`]'s discipline so the wire contract does not shift if a
/// variant is ever inserted into either enum.
fn encode_reset_hint(hint: ResetHint) -> pb::histogram_record::ResetHint {
    use pb::histogram_record::ResetHint as Pb;
    match hint {
        ResetHint::Unknown => Pb::Unknown,
        ResetHint::Yes => Pb::Yes,
        ResetHint::No => Pb::No,
        ResetHint::Gauge => Pb::Gauge,
    }
}

/// Inverse of [`encode_reset_hint`]; an unrecognized discriminant is a typed
/// error, never a silent default to `Unknown`.
fn decode_reset_hint(raw: i32) -> Result<ResetHint, CodecError> {
    use pb::histogram_record::ResetHint as Pb;
    match Pb::try_from(raw).map_err(|_| CodecError::UnknownResetHint(raw))? {
        Pb::Unknown => Ok(ResetHint::Unknown),
        Pb::Yes => Ok(ResetHint::Yes),
        Pb::No => Ok(ResetHint::No),
        Pb::Gauge => Ok(ResetHint::Gauge),
    }
}

// ---- HistogramFrame <-> FetchedHistogramSeries ----------------------------

/// Encodes one decoded per-segment histogram series as a `HistogramFrame`
/// carrying a single run, mirroring [`encode_series_frame`]. A
/// [`FetchedHistogramSeries`] is one series' histogram samples from one segment
/// (the fetch path produces one run per segment per series, the same as
/// scalar), so it maps to exactly one [`pb::HistogramRun`]; the labels are
/// written once. Timestamps become zig-zag deltas via [`encode_ts_deltas`], the
/// values become typed [`pb::HistogramRecord`]s via [`encode_histogram_records`]
/// (every `f64` as its `to_bits` pattern), and the optional per-sample
/// provenance column crosses through the same four packed columns
/// [`encode_series_frame`] uses ([`encode_sample_priorities`]).
///
/// As of [`PROTOCOL_VERSION`] 3 (ADR-0096 decision 3 step 4) this is live on the
/// distributed fetch path: the worker's histogram-slice refusal and the
/// coordinator's `Hist`-frame refusal are both gone, so a real `Hist` frame
/// crosses the wire here and [`decode_histogram_frame`] restores it. The version
/// gate means only a version-3 coordinator ever receives one. The round trip is
/// also exercised by this module's tests.
pub fn encode_histogram_frame(series: &FetchedHistogramSeries) -> pb::HistogramFrame {
    let (prov_created_delta, prov_epoch_delta, prov_seq_delta, prov_in_page_index) =
        encode_sample_priorities(&series.per_sample_priorities);
    pb::HistogramFrame {
        series_id: series.series_id.0.to_vec(),
        labels: encode_labels(&series.labels),
        runs: vec![pb::HistogramRun {
            created_unix_ns: series.created_unix_ns,
            writer_epoch: series.writer_epoch,
            writer_seq: series.writer_seq,
            ts_delta: encode_ts_deltas(&series.timestamps),
            prov_created_delta,
            prov_epoch_delta,
            prov_seq_delta,
            prov_in_page_index,
            records: encode_histogram_records(&series.values),
        }],
        temporality: encode_temporality(series.value_kind),
    }
}

/// Decodes a `HistogramFrame` back into one [`FetchedHistogramSeries`] per run,
/// mirroring [`decode_series_frame`]. Beyond the record-level decode
/// ([`decode_histogram_records`]) and the shared run-length/provenance-length
/// checks, every decoded [`HistogramValue`] is passed through
/// [`validate_histogram_value`], which ports `ravel-segment`'s reader-side
/// structural invariants to the wire (`crates/ravel-segment/src/reader.rs`,
/// `decode_histogram_record`): a record that could not have come from a
/// well-formed RSEG histogram is a typed [`CodecError`], never a silently-wrong
/// value handed to the coordinator's histogram merge.
pub fn decode_histogram_frame(
    frame: pb::HistogramFrame,
) -> Result<Vec<FetchedHistogramSeries>, CodecError> {
    let value_kind = if decode_is_delta(frame.temporality)? {
        ValueKind::DeltaHistogram
    } else {
        ValueKind::Histogram
    };
    let series_id = decode_series_id(&frame.series_id)?;
    let labels = decode_labels(frame.labels)?;
    frame
        .runs
        .into_iter()
        .map(|run| {
            if run.records.len() != run.ts_delta.len() {
                return Err(CodecError::HistogramRunLengthMismatch {
                    timestamps: run.ts_delta.len(),
                    records: run.records.len(),
                });
            }
            let per_sample_priorities = decode_sample_priorities(
                &run.prov_created_delta,
                &run.prov_epoch_delta,
                &run.prov_seq_delta,
                &run.prov_in_page_index,
                run.ts_delta.len(),
            )?;
            let values = decode_histogram_records(&run.records)?;
            for value in &values {
                validate_histogram_value(value)?;
            }
            Ok(FetchedHistogramSeries {
                series_id,
                labels: labels.clone(),
                timestamps: decode_ts_deltas(&run.ts_delta),
                values,
                created_unix_ns: run.created_unix_ns,
                writer_epoch: run.writer_epoch,
                writer_seq: run.writer_seq,
                per_sample_priorities,
                value_kind,
            })
        })
        .collect()
}

/// Ports `ravel-segment`'s reader-side structural invariants
/// (`crates/ravel-segment/src/reader.rs`, `decode_histogram_record`) to the wire
/// decoder, which otherwise has none. The comparisons match the reader's
/// exactly, including the float count check's `<` form so NaN/Inf bucket counts
/// (legal per docs/segment-format.md section 3.5) pass through unchanged rather
/// than being rejected: a NaN comparison is always false, so the check accepts
/// them the same way the reader does. Each malformation is its own typed
/// [`CodecError`], never a panic and never a value the merge would tie-break on
/// wrongly.
fn validate_histogram_value(value: &HistogramValue) -> Result<(), CodecError> {
    if value.scale < -53 {
        return Err(CodecError::HistogramScaleTooSmall { scale: value.scale });
    }
    // custom_values present, non-empty, and strictly ascending iff scale == -53;
    // absent otherwise. `<` on f64 matches the reader's strict-ascending check.
    match &value.custom_values {
        Some(bounds) if value.scale == -53 => {
            if bounds.is_empty() || !bounds.windows(2).all(|w| w[0] < w[1]) {
                return Err(CodecError::HistogramCustomValuesMismatch);
            }
        }
        None if value.scale != -53 => {}
        _ => return Err(CodecError::HistogramCustomValuesMismatch),
    }
    let positive_len = hist_span_bucket_total(&value.positive_spans)?;
    let negative_len = hist_span_bucket_total(&value.negative_spans)?;
    match &value.counts {
        HistogramCounts::Int {
            zero_count,
            count,
            positive,
            negative,
        } => {
            check_bucket_len(positive_len, positive.len())?;
            check_bucket_len(negative_len, negative.len())?;
            let mut total: u64 = 0;
            for &v in positive.iter().chain(negative.iter()) {
                total = total
                    .checked_add(v)
                    .ok_or(CodecError::HistogramCountInconsistent)?;
            }
            if *count < *zero_count || *count < total {
                return Err(CodecError::HistogramCountInconsistent);
            }
        }
        HistogramCounts::Float {
            zero_count,
            count,
            positive,
            negative,
        } => {
            check_bucket_len(positive_len, positive.len())?;
            check_bucket_len(negative_len, negative.len())?;
            let mut total = 0.0f64;
            for &v in positive.iter().chain(negative.iter()) {
                total += v;
            }
            if *count < *zero_count || *count < total {
                return Err(CodecError::HistogramCountInconsistent);
            }
        }
    }
    Ok(())
}

/// The total bucket count one side's spans cover (`sum(length)`), rejecting a
/// zero-length span the same way the reader's `decode_hist_spans` does
/// (`HistogramSpanLengthZero`). `saturating_add` cannot overflow in practice
/// (each length is a `u32` and a real histogram has a handful of spans); if it
/// ever saturated, the bucket-length check downstream would reject the record
/// as a [`CodecError::HistogramBucketCountMismatch`] rather than wrapping.
fn hist_span_bucket_total(spans: &[HistogramSpan]) -> Result<u64, CodecError> {
    let mut total: u64 = 0;
    for span in spans {
        if span.length == 0 {
            return Err(CodecError::HistogramSpanLengthZero);
        }
        total = total.saturating_add(u64::from(span.length));
    }
    Ok(total)
}

/// A histogram side's bucket-count vector must be exactly as long as its spans
/// cover, mirroring the reader decoding exactly `sum(length)` counts per side.
fn check_bucket_len(spans: u64, buckets: usize) -> Result<(), CodecError> {
    if buckets as u64 != spans {
        return Err(CodecError::HistogramBucketCountMismatch { spans, buckets });
    }
    Ok(())
}

fn decode_series_id(bytes: &[u8]) -> Result<SeriesId, CodecError> {
    let arr: [u8; 16] = bytes
        .try_into()
        .map_err(|_| CodecError::BadSeriesId { got: bytes.len() })?;
    Ok(SeriesId(arr))
}

fn encode_labels(labels: &LabelSet) -> Vec<pb::Label> {
    labels
        .iter()
        .map(|l| pb::Label {
            name: l.name.clone(),
            value: l.value.clone(),
        })
        .collect()
}

fn decode_labels(labels: Vec<pb::Label>) -> Result<LabelSet, CodecError> {
    let pairs = labels
        .into_iter()
        .map(|l| Label {
            name: l.name,
            value: l.value,
        })
        .collect();
    LabelSet::new(pairs).map_err(|e| CodecError::InvalidLabels(e.to_string()))
}

// ---- PartialAggregate <-> in-memory partial -------------------------------

/// One worker-computed partial aggregate for a single group (ADR-0103
/// decision 2): the group's series identity plus whichever of `count`, `min`,
/// and `max` the query asked for. A bare group enumeration carries all three
/// as `None`, which is why each is an `Option` rather than a sentinel: an
/// absent count must stay distinct from a present zero, and an absent bound
/// from a present `0.0`.
///
/// `min`/`max` are held as `f64` and cross the wire as raw bit patterns, never
/// proto doubles, so NaN payloads and `-0.0` survive byte-for-byte. Nothing
/// here compares them; the coordinator's fold uses the `total_cmp` total order
/// ADR-0023's min/max UDAF already defines.
#[derive(Debug, Clone)]
pub struct PartialAggregate {
    /// Canonical series identity of the group.
    pub series_id: SeriesId,
    /// The group's labels, the same shape [`pb::SeriesFrame`] carries.
    pub labels: LabelSet,
    /// Sample count for this group on this worker, when the query asked for it.
    pub count: Option<u64>,
    /// Minimum value for this group on this worker, when the query asked for it.
    pub min: Option<f64>,
    /// Maximum value for this group on this worker, when the query asked for it.
    pub max: Option<f64>,
}

/// Encodes one partial aggregate as a `PartialAggregate` frame, mirroring
/// [`encode_series_frame`]'s shape: the series id as its raw 16 bytes, the
/// labels through [`encode_labels`], and each present bound as its
/// [`f64::to_bits`] pattern. An absent field stays absent on the wire (proto3
/// `optional`), never a zero sentinel.
///
/// The worker's slice path is this encoder's call site (ADR-0103 decision 2,
/// `service.rs`): a Metrics slice whose request carries a
/// [`pb::PartialAggregateRequest`] emits one of these per series instead of its
/// raw series frames. Not yet reachable from a real query, though: no
/// coordinator sets that request field until the planner integration lands.
pub fn encode_partial_aggregate(partial: &PartialAggregate) -> pb::PartialAggregate {
    pb::PartialAggregate {
        series_id: partial.series_id.0.to_vec(),
        labels: encode_labels(&partial.labels),
        count: partial.count,
        min_bits: partial.min.map(f64::to_bits),
        max_bits: partial.max.map(f64::to_bits),
    }
}

/// Inverse of [`encode_partial_aggregate`]. A mis-sized series id or an invalid
/// label set is a typed [`CodecError`], never a panic. The bounds are restored
/// with [`f64::from_bits`] and never touched by float arithmetic or comparison,
/// so a NaN payload or a `-0.0` bound comes back exactly as the worker computed
/// it.
pub fn decode_partial_aggregate(
    frame: pb::PartialAggregate,
) -> Result<PartialAggregate, CodecError> {
    Ok(PartialAggregate {
        series_id: decode_series_id(&frame.series_id)?,
        labels: decode_labels(frame.labels)?,
        count: frame.count,
        min: frame.min_bits.map(f64::from_bits),
        max: frame.max_bits.map(f64::from_bits),
    })
}

// ---- LogRecordFrame <-> ravel_logseg::LogRecord ---------------------------

/// Encodes one decoded RLOG record as a `LogRecordFrame`, field for field. The
/// worker produces the record through the same `LogSegmentFetcher`/`RlogReader`
/// funnel the local path uses, so the shipped per-segment merged view (the
/// verbatim `stream_attrs` resource+scope blob plus the per-record `attrs`) is
/// byte-identical to what a local read produces; the coordinator never
/// re-derives attribute merging. `f64` attribute values cross as raw bit
/// patterns, never proto doubles, so NaN payloads and `-0.0` survive the wire,
/// the same discipline the scalar path applies to sample values.
pub fn encode_log_record(record: &LogRecord) -> pb::LogRecordFrame {
    pb::LogRecordFrame {
        stream_id: record.stream_id.0.to_vec(),
        stream_attrs: record.stream_attrs.clone(),
        ts_ns: record.ts_ns,
        observed_ts_ns: record.observed_ts_ns,
        severity_num: u32::from(record.severity_num),
        severity_text: record.severity_text.clone(),
        body: record.body.clone(),
        // An absent id is the empty byte string; a present one is its fixed
        // width. A real all-zero id is still its full 16/8 bytes, so it is
        // distinguishable from absent (which is zero bytes).
        trace_id: record.trace_id.map(|t| t.to_vec()).unwrap_or_default(),
        span_id: record.span_id.map(|s| s.to_vec()).unwrap_or_default(),
        flags: record.flags,
        attrs: record.attrs.iter().map(encode_log_attr).collect(),
    }
}

/// Inverse of [`encode_log_record`]. Every malformation (a mis-sized stream,
/// trace, or span id, a severity past `u8`, or an attribute with no value) is a
/// typed [`CodecError`], never a panic or a silently truncated record.
pub fn decode_log_record(frame: pb::LogRecordFrame) -> Result<LogRecord, CodecError> {
    let stream_id = decode_log_stream_id(&frame.stream_id)?;
    let trace_id = decode_trace_id(&frame.trace_id)?;
    let span_id = decode_span_id(&frame.span_id)?;
    let severity_num =
        u8::try_from(frame.severity_num).map_err(|_| CodecError::SeverityOutOfRange {
            got: frame.severity_num,
        })?;
    let attrs = frame
        .attrs
        .into_iter()
        .map(decode_log_attr)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(LogRecord {
        stream_id,
        stream_attrs: frame.stream_attrs,
        ts_ns: frame.ts_ns,
        observed_ts_ns: frame.observed_ts_ns,
        severity_num,
        severity_text: frame.severity_text,
        body: frame.body,
        trace_id,
        span_id,
        flags: frame.flags,
        attrs,
    })
}

fn encode_log_attr(attr: &(String, AttrValue)) -> pb::LogAttr {
    pb::LogAttr {
        key: attr.0.clone(),
        value: Some(encode_attr_value(&attr.1)),
    }
}

fn decode_log_attr(attr: pb::LogAttr) -> Result<(String, AttrValue), CodecError> {
    let value = attr.value.ok_or(CodecError::MissingAttrValue)?;
    Ok((attr.key, decode_attr_value(value)?))
}

/// Encodes one attribute value, recursing through lists and maps. `f64` is
/// carried as `to_bits` (proto `fixed64`), never a double, so every bit
/// pattern (NaN payloads, `-0.0`) round-trips exactly.
fn encode_attr_value(value: &AttrValue) -> pb::LogAttrValue {
    use pb::log_attr_value::Value;
    let inner = match value {
        AttrValue::Str(s) => Value::Str(s.clone()),
        AttrValue::I64(v) => Value::Int(*v),
        AttrValue::F64(f) => Value::DoubleBits(f.to_bits()),
        AttrValue::Bool(b) => Value::Boolean(*b),
        AttrValue::Bytes(b) => Value::BytesVal(b.clone()),
        AttrValue::List(items) => Value::List(pb::LogAttrList {
            items: items.iter().map(encode_attr_value).collect(),
        }),
        AttrValue::Map(entries) => Value::Map(pb::LogAttrMap {
            entries: entries.iter().map(encode_log_attr).collect(),
        }),
    };
    pb::LogAttrValue { value: Some(inner) }
}

/// Inverse of [`encode_attr_value`]. An attribute value with no oneof variant
/// set is [`CodecError::MissingAttrValue`], never a silent default.
fn decode_attr_value(value: pb::LogAttrValue) -> Result<AttrValue, CodecError> {
    use pb::log_attr_value::Value;
    let inner = value.value.ok_or(CodecError::MissingAttrValue)?;
    Ok(match inner {
        Value::Str(s) => AttrValue::Str(s),
        Value::Int(v) => AttrValue::I64(v),
        Value::DoubleBits(b) => AttrValue::F64(f64::from_bits(b)),
        Value::Boolean(b) => AttrValue::Bool(b),
        Value::BytesVal(b) => AttrValue::Bytes(b),
        Value::List(l) => AttrValue::List(
            l.items
                .into_iter()
                .map(decode_attr_value)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        Value::Map(m) => AttrValue::Map(
            m.entries
                .into_iter()
                .map(decode_log_attr)
                .collect::<Result<Vec<_>, _>>()?,
        ),
    })
}

fn decode_log_stream_id(bytes: &[u8]) -> Result<LogStreamId, CodecError> {
    let arr: [u8; 16] = bytes
        .try_into()
        .map_err(|_| CodecError::BadStreamId { got: bytes.len() })?;
    Ok(LogStreamId(arr))
}

/// Decodes an optional trace id: an empty byte string is `None`, a 16-byte
/// string is `Some`, and any other length is a typed error.
fn decode_trace_id(bytes: &[u8]) -> Result<Option<[u8; 16]>, CodecError> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let arr: [u8; 16] = bytes
        .try_into()
        .map_err(|_| CodecError::BadTraceId { got: bytes.len() })?;
    Ok(Some(arr))
}

/// Decodes an optional span id: an empty byte string is `None`, an 8-byte
/// string is `Some`, and any other length is a typed error.
fn decode_span_id(bytes: &[u8]) -> Result<Option<[u8; 8]>, CodecError> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let arr: [u8; 8] = bytes
        .try_into()
        .map_err(|_| CodecError::BadSpanId { got: bytes.len() })?;
    Ok(Some(arr))
}

// ---- SpanFrame <-> SpanRow ------------------------------------------------

/// Encodes one decoded RSPAN span (its rebuilt [`SpanRecord`] plus the lifted
/// `service_name` column, ADR-0054) as a [`pb::SpanFrame`], field for field. The
/// worker produces the row through the same [`SpanSegmentFetcher`] funnel a
/// local `spans` read uses, so the shipped per-span merged `attrs` view is
/// byte-identical to what a local read produces; the coordinator never
/// re-derives attribute merging. Span attribute values are always strings (the
/// RSPAN merged-attrs map is `Map<Utf8, Utf8>`), so no bit-pattern discipline is
/// needed here as it is for `f64` log/metric values.
///
/// [`SpanRecord`]: ravel_rspan::SpanRecord
/// [`SpanSegmentFetcher`]: crate::span_fetcher::SpanSegmentFetcher
pub fn encode_span_frame(row: &SpanRow) -> pb::SpanFrame {
    let record = &row.record;
    pb::SpanFrame {
        trace_id: record.trace_id.to_vec(),
        span_id: record.span_id.to_vec(),
        // An absent parent (a root span) is the empty byte string; a present one
        // is its fixed 8 bytes. A real all-zero parent id is still its full 8
        // bytes, so it stays distinguishable from absent.
        parent_span_id: record
            .parent_span_id
            .map(|p| p.to_vec())
            .unwrap_or_default(),
        name: record.name.clone(),
        start_ts_ns: record.start_ts_ns,
        end_ts_ns: record.end_ts_ns,
        status_code: u32::from(record.status_code.to_u8()),
        status_message: record.status_message.clone(),
        attrs: record
            .attrs
            .iter()
            .map(|(key, value)| pb::SpanAttr {
                key: key.clone(),
                value: value.clone(),
            })
            .collect(),
        service_name: row.service_name.clone(),
    }
}

/// Inverse of [`encode_span_frame`]. Every malformation (a mis-sized trace,
/// span, or parent id, or a status code discriminant this build does not model)
/// is a typed [`CodecError`], never a panic or a silently truncated span. The
/// `status_message`/`service_name` proto3 `optional`s round-trip `None` vs
/// `Some("")` exactly.
pub fn decode_span_frame(frame: pb::SpanFrame) -> Result<SpanRow, CodecError> {
    let trace_id: [u8; 16] =
        frame
            .trace_id
            .as_slice()
            .try_into()
            .map_err(|_| CodecError::BadSpanTraceId {
                got: frame.trace_id.len(),
            })?;
    let span_id: [u8; 8] =
        frame
            .span_id
            .as_slice()
            .try_into()
            .map_err(|_| CodecError::BadSpanSpanId {
                got: frame.span_id.len(),
            })?;
    let parent_span_id = decode_parent_span_id(&frame.parent_span_id)?;
    let status_code = decode_span_status_code(frame.status_code)?;
    let attrs = frame
        .attrs
        .into_iter()
        .map(|a| (a.key, a.value))
        .collect::<Vec<_>>();
    Ok(SpanRow {
        record: SpanRecord {
            trace_id,
            span_id,
            parent_span_id,
            name: frame.name,
            start_ts_ns: frame.start_ts_ns,
            end_ts_ns: frame.end_ts_ns,
            status_code,
            status_message: frame.status_message,
            attrs,
        },
        service_name: frame.service_name,
    })
}

/// Decodes an optional parent span id: an empty byte string is `None` (a root
/// span), an 8-byte string is `Some`, and any other length is a typed error.
fn decode_parent_span_id(bytes: &[u8]) -> Result<Option<[u8; 8]>, CodecError> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let arr: [u8; 8] = bytes
        .try_into()
        .map_err(|_| CodecError::BadSpanParentId { got: bytes.len() })?;
    Ok(Some(arr))
}

/// Decodes a span's OTLP status code. The wire carries the byte widened to a
/// `u32`; a value past `u8` or one [`StatusCode::from_u8`] does not model is a
/// typed error, never a silent default to `Unset`.
fn decode_span_status_code(raw: u32) -> Result<StatusCode, CodecError> {
    let byte = u8::try_from(raw).map_err(|_| CodecError::UnknownSpanStatusCode { got: raw })?;
    StatusCode::from_u8(byte).ok_or(CodecError::UnknownSpanStatusCode { got: raw })
}

// ---- LabelMatcher <-> pb::LabelMatcher ------------------------------------

/// Encodes PromQL matchers to their wire form. The raw literal/pattern text
/// (`LabelMatcher::value`) travels verbatim; a `Re`/`Nre` worker recompiles the
/// identical anchored regex on decode, so matching is byte-identical to local.
pub fn encode_matchers(matchers: &[LabelMatcher]) -> Vec<pb::LabelMatcher> {
    matchers
        .iter()
        .map(|m| {
            let op = match m.op {
                MatchOp::Eq => pb::label_matcher::Op::Eq,
                MatchOp::Ne => pb::label_matcher::Op::Neq,
                MatchOp::Re(_) => pb::label_matcher::Op::Re,
                MatchOp::Nre(_) => pb::label_matcher::Op::Nre,
            };
            pb::LabelMatcher {
                name: m.name.clone(),
                op: op as i32,
                value: m.value.clone(),
            }
        })
        .collect()
}

/// Inverse of [`encode_matchers`]. An unrecognized op discriminant, or a
/// regex operand that fails to recompile, is a typed error.
pub fn decode_matchers(matchers: Vec<pb::LabelMatcher>) -> Result<Vec<LabelMatcher>, CodecError> {
    matchers
        .into_iter()
        .map(|m| {
            let op = pb::label_matcher::Op::try_from(m.op)
                .map_err(|_| CodecError::UnknownMatcherOp(m.op))?;
            let to_regex_err =
                |name: &str, pattern: &str, reason: String| CodecError::InvalidRegex {
                    name: name.to_string(),
                    pattern: pattern.to_string(),
                    reason,
                };
            match op {
                pb::label_matcher::Op::Eq => Ok(LabelMatcher::equal(m.name, m.value)),
                pb::label_matcher::Op::Neq => Ok(LabelMatcher::not_equal(m.name, m.value)),
                pb::label_matcher::Op::Re => LabelMatcher::regex(&m.name, &m.value)
                    .map_err(|e| to_regex_err(&m.name, &m.value, e.reason)),
                pb::label_matcher::Op::Nre => LabelMatcher::not_regex(&m.name, &m.value)
                    .map_err(|e| to_regex_err(&m.name, &m.value, e.reason)),
            }
        })
        .collect()
}

// ---- ErasurePredicate <-> pb::ErasurePredicate ----------------------------

/// Encodes a resolved snapshot's pending erasure predicates for a slice's
/// request, so the worker applies the identical post-decode exclusion the local
/// path applies (ADR-0064, ADR-0071).
pub fn encode_erasure(predicates: &[ErasurePredicate]) -> Vec<pb::ErasurePredicate> {
    predicates
        .iter()
        .map(|p| pb::ErasurePredicate {
            equals: p
                .matchers()
                .iter()
                .map(|(name, value)| pb::LabelEquals {
                    name: name.clone(),
                    value: value.clone(),
                })
                .collect(),
            window_start_ns: p.window_start_ns(),
            window_end_ns: p.window_end_ns(),
        })
        .collect()
}

/// Inverse of [`encode_erasure`]. Total: any well-formed proto predicate maps
/// back to an [`ErasurePredicate`] (the empty-matcher fail-safe lives in the
/// erasure module, not here).
pub fn decode_erasure(predicates: Vec<pb::ErasurePredicate>) -> Vec<ErasurePredicate> {
    predicates
        .into_iter()
        .map(|p| {
            let matchers = p.equals.into_iter().map(|e| (e.name, e.value)).collect();
            ErasurePredicate::new(matchers, p.window_start_ns, p.window_end_ns)
        })
        .collect()
}

// ---- SegmentRef -> SegmentIdentity ----------------------------------------

/// Encodes a resolved [`SegmentRef`] as the wire identity a slice ships. Only
/// the durable identity fields cross; the worker reconstructs the object key
/// and verifies the fetched footer against this identity (ADR-0071
/// reconstruct-don't-trust), so the coordinator never ships a trusted key.
///
/// The reverse map is not provided here: an identity carries only the durable
/// key fields, so a full `SegmentRef` needs the segment's own commit (or
/// compaction) record. The worker's
/// [`ReconstructingSegmentResolver`](crate::distrib::service::ReconstructingSegmentResolver)
/// rebuilds that record's key from the identity, GETs and verifies it, and
/// builds the ref from the record; the identity's `segment_format_version` is
/// not read there, since the record states the segment's own version.
pub fn encode_segment_identity(seg: &SegmentRef) -> pb::SegmentIdentity {
    let (level, input_set_hash, part_index) = match &seg.level {
        SegmentLevel::L0 => (0u32, Vec::new(), 0u32),
        SegmentLevel::L1 {
            input_set_hash,
            part_index,
        } => (1u32, input_set_hash.to_vec(), *part_index),
    };
    pb::SegmentIdentity {
        level,
        shard: seg.shard,
        ingest_hour_bucket: seg.ingest_hour_bucket,
        writer_id: seg.writer_id.to_string(),
        writer_epoch: seg.writer_epoch,
        writer_seq: seg.writer_seq,
        input_set_hash,
        part_index,
        content_hash: seg.content_hash.to_vec(),
        object_size: seg.object_size,
        // The segment's own version, from the ref: a snapshot can hold both
        // versions of the reader's window.
        segment_format_version: seg.segment_format_version,
    }
}

/// The 32-byte content hash a worker keys on to resolve a shipped identity back
/// to the pinned `SegmentRef` it must fetch. A hash of any other length is a
/// typed error, never a truncated or zero-padded key.
pub fn identity_content_hash(identity: &pb::SegmentIdentity) -> Result<[u8; 32], CodecError> {
    identity
        .content_hash
        .as_slice()
        .try_into()
        .map_err(|_| CodecError::BadContentHash {
            got: identity.content_hash.len(),
        })
}

// ---- QueryAccountingSnapshot <-> pb::QueryAccountingSnapshot --------------

/// Flattens the in-memory accounting snapshot into its wire form. The per-op
/// `s3_requests`/`s3_bytes` arrays flatten in [`AccountedOp`] index order
/// (Get, List, Head), matching the proto's field layout.
pub fn encode_accounting(snap: &QueryAccountingSnapshot) -> pb::QueryAccountingSnapshot {
    pb::QueryAccountingSnapshot {
        s3_get_requests: snap.s3_requests(AccountedOp::Get),
        s3_list_requests: snap.s3_requests(AccountedOp::List),
        s3_head_requests: snap.s3_requests(AccountedOp::Head),
        s3_get_bytes: snap.s3_bytes(AccountedOp::Get),
        s3_list_bytes: snap.s3_bytes(AccountedOp::List),
        s3_head_bytes: snap.s3_bytes(AccountedOp::Head),
        cache_hits: snap.cache_hits,
        cache_misses: snap.cache_misses,
        cache_bytes: snap.cache_bytes,
        decompressed_bytes: snap.decompressed_bytes,
        segments_opened: snap.segments_opened,
        segments_pruned: snap.segments_pruned,
        series_matched: snap.series_matched,
        bytes_reused: snap.bytes_reused,
        data_objects_touched: snap.data_objects_touched,
        peak_intermediate_bytes: snap.peak_intermediate_bytes,
        s3_get_extra_requests: snap.s3_get_extra_requests(),
    }
}

/// Inverse of [`encode_accounting`]. Total and infallible: every field is a
/// plain `u64`.
///
/// `s3_get_extra_requests` is wire field 17 (ADR-5171 decision 3). A message
/// with no field 17, which is what a worker built before the field sends,
/// decodes to 0 extra requests. A coordinator that folds such a summary adds
/// nothing for that slice, so its figure for the query leaves that worker's
/// extra GET requests out.
pub fn decode_accounting(snap: pb::QueryAccountingSnapshot) -> QueryAccountingSnapshot {
    let mut s3_requests = [0u64; ravel_types::accounting::ACCOUNTED_OP_COUNT];
    let mut s3_bytes = [0u64; ravel_types::accounting::ACCOUNTED_OP_COUNT];
    s3_requests[AccountedOp::Get.index()] = snap.s3_get_requests;
    s3_requests[AccountedOp::List.index()] = snap.s3_list_requests;
    s3_requests[AccountedOp::Head.index()] = snap.s3_head_requests;
    s3_bytes[AccountedOp::Get.index()] = snap.s3_get_bytes;
    s3_bytes[AccountedOp::List.index()] = snap.s3_list_bytes;
    s3_bytes[AccountedOp::Head.index()] = snap.s3_head_bytes;
    QueryAccountingSnapshot {
        s3_requests,
        s3_bytes,
        s3_get_extra_requests: snap.s3_get_extra_requests,
        cache_hits: snap.cache_hits,
        cache_misses: snap.cache_misses,
        cache_bytes: snap.cache_bytes,
        // Process-local: a worker's late serves come from its own read cache's
        // single flight and are not on the wire proto. Decoded back as zero.
        late_served_bytes: 0,
        // Process-local, same reason as `page_bytes_fetched` below: not
        // carried on the wire proto, so a remote slice's exact-record count
        // is not visible to the coordinator. Decoded back as zero.
        commit_record_cache_hits: 0,
        decompressed_bytes: snap.decompressed_bytes,
        segments_opened: snap.segments_opened,
        segments_pruned: snap.segments_pruned,
        series_matched: snap.series_matched,
        bytes_reused: snap.bytes_reused,
        // `page_bytes_fetched`/`page_bytes_decoded` (ADR-0107 decision 4) and
        // `logs_whole_object_opens`/`logs_ranged_opens` (ADR-0904 decision 5)
        // are process-local accounting and are NOT carried on this wire form;
        // adding them would be its own ADR-gated change. The ADR-0071 fan-out
        // coordinator therefore does not aggregate a remote worker's page-byte
        // or opens-by-shape totals; single-process queries account them in
        // full. Decoded back as zero below.
        //
        // `data_objects_touched` IS carried (field 16, the ADR-0996 decision-3
        // additive change): slices partition by shard, so slice object sets
        // are disjoint and the coordinator's sum is an exact distinct count.
        // An old peer omits the field, prost decodes 0, and the merged figure
        // degrades to the coordinator's own count -- never inflated.
        page_bytes_fetched: 0,
        page_bytes_decoded: 0,
        logs_whole_object_opens: 0,
        logs_ranged_opens: 0,
        data_objects_touched: snap.data_objects_touched,
        peak_intermediate_bytes: snap.peak_intermediate_bytes,
        // Not on the wire form: a worker reads under its own handle's intent,
        // which is interactive, and its report carries no classification.
        access_intent: ravel_types::accounting::AccessIntent::Interactive,
    }
}

// ---- Status ---------------------------------------------------------------

/// Decodes a summary's status code discriminant to the typed enum. An
/// unrecognized code is an error (the coordinator cannot know how to react to a
/// status it does not model), never a silent success.
pub fn decode_status_code(raw: i32) -> Result<pb::status::Code, CodecError> {
    pb::status::Code::try_from(raw).map_err(|_| CodecError::UnknownStatusCode(raw))
}

// ---- SliceReport <-> WorkerSliceReport -------------------------------------

/// One phase of a [`WorkerSliceReport`], in integer nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorkerPhase {
    /// The summed duration of the phase's intervals.
    pub busy_ns: u64,
    /// The wall time covered by at least one of its intervals.
    pub union_ns: u64,
    /// GET limiter and read gate waits; `None` where the worker does not
    /// measure them.
    pub wait_ns: Option<u64>,
    /// Synchronous decode sections; `None` where the worker does not measure
    /// them.
    pub compute_ns: Option<u64>,
    /// GETs issued at the worker fetcher's GET funnel inside the phase.
    pub get_requests: u64,
    /// Wire bytes those GETs transferred.
    pub get_wire_bytes: u64,
}

/// What a worker measured while it ran one slice (`Summary` field 7,
/// ADR-4802). Nothing in it is charged to a series, sample or
/// memory budget or read to compute an answer; its bytes count toward the
/// slice byte cap with the summary frame. The coordinator charges the slice's
/// GETs to the phases it names (ADR-5559 decision 4), never more of them than
/// the summary's own accounting holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorkerSliceReport {
    /// From the start of the slice's pinned resolve to the reading this report
    /// was built at.
    pub wall_ns: u64,
    /// Each phase the worker reported, indexed by [`QueryPhase::index`];
    /// `None` for a phase it did not report.
    pub phases: [Option<WorkerPhase>; QueryPhase::ALL.len()],
    /// The pushdown reduce; `None` on a slice that ran none.
    pub reduce_ns: Option<u64>,
    /// The highest reserved bytes of the worker's fetch memory budget seen at
    /// any of the slice's clock readings. The budget is process-wide.
    pub peak_reserved_bytes: u64,
    /// The pinned resolve's record GETs, which no budget is charged with.
    pub record_get_requests: u64,
    /// Wire bytes those record GETs transferred.
    pub record_get_wire_bytes: u64,
    /// Clock readings the worker made for this report.
    pub timer_reads: u64,
}

impl WorkerSliceReport {
    /// `phase`'s figures, if the worker reported it.
    pub fn phase(&self, phase: QueryPhase) -> Option<WorkerPhase> {
        self.phases[phase.index()]
    }
}

/// Encodes a worker's slice report, one `PhaseReport` per reported phase in
/// [`QueryPhase::ALL`] order.
pub fn encode_slice_report(report: &WorkerSliceReport) -> pb::SliceReport {
    let phases = QueryPhase::ALL
        .iter()
        .filter_map(|phase| {
            report.phase(*phase).map(|times| pb::PhaseReport {
                phase: phase.name().to_string(),
                busy_ns: times.busy_ns,
                union_ns: times.union_ns,
                wait_ns: times.wait_ns,
                compute_ns: times.compute_ns,
                get_requests: times.get_requests,
                get_wire_bytes: times.get_wire_bytes,
            })
        })
        .collect();
    pb::SliceReport {
        wall_ns: report.wall_ns,
        phases,
        reduce_ns: report.reduce_ns,
        peak_reserved_bytes: report.peak_reserved_bytes,
        record_get_requests: report.record_get_requests,
        record_get_wire_bytes: report.record_get_wire_bytes,
        timer_reads: report.timer_reads,
    }
}

/// Decodes `Summary` field 7. An absent field is `None`, a summary from a
/// worker that reported nothing, never a zero report. A phase entry whose name
/// is not a [`QueryPhase::name`] is skipped, and of two entries with one name
/// the first is kept. The GETs of a skipped entry are still in the summary's
/// accounting, so the coordinator counts them as unattributed
/// ([`crate::UnattributedGets`]). Infallible: the report changes no answer, so
/// nothing in it can fail a slice.
pub fn decode_slice_report(report: Option<pb::SliceReport>) -> Option<WorkerSliceReport> {
    let report = report?;
    let mut phases = [None; QueryPhase::ALL.len()];
    for entry in report.phases {
        let Some(phase) = QueryPhase::ALL
            .into_iter()
            .find(|phase| phase.name() == entry.phase)
        else {
            continue;
        };
        let slot = &mut phases[phase.index()];
        if slot.is_none() {
            *slot = Some(WorkerPhase {
                busy_ns: entry.busy_ns,
                union_ns: entry.union_ns,
                wait_ns: entry.wait_ns,
                compute_ns: entry.compute_ns,
                get_requests: entry.get_requests,
                get_wire_bytes: entry.get_wire_bytes,
            });
        }
    }
    Some(WorkerSliceReport {
        wall_ns: report.wall_ns,
        phases,
        reduce_ns: report.reduce_ns,
        peak_reserved_bytes: report.peak_reserved_bytes,
        record_get_requests: report.record_get_requests,
        record_get_wire_bytes: report.record_get_wire_bytes,
        timer_reads: report.timer_reads,
    })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn label_set(pairs: &[(&str, &str)]) -> LabelSet {
        LabelSet::new(
            pairs
                .iter()
                .map(|(n, v)| Label {
                    name: (*n).to_string(),
                    value: (*v).to_string(),
                })
                .collect(),
        )
        .expect("valid labels")
    }

    /// A frame round-trips one run back to a single [`FetchedSeriesSoa`] whose
    /// timestamps and value bit patterns are byte-identical to the original.
    /// The property drives arbitrary `i64` timestamps (negatives and extremes,
    /// exercising the `wrapping` delta arithmetic) and arbitrary `u64` value
    /// words fed through [`f64::from_bits`] (so NaN payloads, signalling NaNs,
    /// and `-0.0` all appear) -- the exact bit-exactness the local read path
    /// guarantees (docs/segment-format.md).
    fn arb_soa() -> impl Strategy<Value = FetchedSeriesSoa> {
        let cols = prop::collection::vec((any::<i64>(), any::<u64>()), 0..24);
        (
            any::<[u8; 16]>(),
            cols,
            any::<i64>(),
            any::<u64>(),
            any::<u64>(),
        )
            .prop_map(|(id, cols, created, epoch, seq)| {
                let timestamps = cols.iter().map(|(t, _)| *t).collect();
                let values = cols.iter().map(|(_, v)| f64::from_bits(*v)).collect();
                FetchedSeriesSoa {
                    value_kind: ravel_segment::ValueKind::Scalar,
                    series_id: SeriesId(id),
                    labels: label_set(&[("__name__", "m"), ("k", "v")]),
                    timestamps,
                    values,
                    created_unix_ns: created,
                    writer_epoch: epoch,
                    writer_seq: seq,
                    per_sample_priorities: None,
                }
            })
    }

    /// A `u64` generator weighted toward the values that break a bitcast-based
    /// delta transform if it is ever rewritten as a numeric conversion: the two
    /// signed-domain extremes and the sign-bit boundary. Uniform `any::<u64>()`
    /// alone essentially never lands on them.
    fn arb_boundary_u64() -> impl Strategy<Value = u64> {
        prop_oneof![
            2 => any::<u64>(),
            1 => prop::sample::select(vec![
                u64::MAX,
                u64::MAX - 1,
                i64::MAX as u64,
                1u64 << 63,
                i64::MIN as u64,
                0u64,
                1u64,
            ]),
        ]
    }

    /// [`arb_soa`] plus a per-sample provenance column, present about half the
    /// time and always the same length as the timestamps column. A sibling
    /// strategy rather than a change to `arb_soa` itself: the run-wide-only
    /// coverage `series_frame_round_trips_bit_for_bit` already provides stays
    /// exactly as it was, and the length coupling lives in one place.
    fn arb_soa_with_priorities() -> impl Strategy<Value = FetchedSeriesSoa> {
        arb_soa().prop_flat_map(|soa| {
            let n = soa.timestamps.len();
            let column = prop::collection::vec(
                (
                    any::<i64>(),
                    arb_boundary_u64(),
                    arb_boundary_u64(),
                    any::<u32>(),
                ),
                n..=n,
            );
            (Just(soa), prop::option::of(column)).prop_map(|(mut soa, ps)| {
                soa.per_sample_priorities = ps.map(|rows| {
                    rows.into_iter()
                        .map(
                            |(created_unix_ns, writer_epoch, writer_seq, in_page_index)| {
                                SamplePriority {
                                    created_unix_ns,
                                    writer_epoch,
                                    writer_seq,
                                    in_page_index,
                                }
                            },
                        )
                        .collect()
                });
                soa
            })
        })
    }

    proptest! {
        #[test]
        fn series_frame_round_trips_bit_for_bit(soa in arb_soa()) {
            let frame = encode_series_frame(&soa);
            let decoded = decode_series_frame(frame).expect("decode");
            prop_assert_eq!(decoded.len(), 1);
            let got = &decoded[0];
            prop_assert_eq!(got.series_id, soa.series_id);
            prop_assert_eq!(&got.labels, &soa.labels);
            prop_assert_eq!(got.created_unix_ns, soa.created_unix_ns);
            prop_assert_eq!(got.writer_epoch, soa.writer_epoch);
            prop_assert_eq!(got.writer_seq, soa.writer_seq);
            prop_assert_eq!(&got.timestamps, &soa.timestamps);
            prop_assert_eq!(got.values.len(), soa.values.len());
            for (a, b) in got.values.iter().zip(soa.values.iter()) {
                // Bit-exact, never `==`: -0.0 and NaN must compare by pattern.
                prop_assert_eq!(a.to_bits(), b.to_bits());
            }
        }

        #[test]
        fn ts_deltas_round_trip_over_i64_extremes(ts in prop::collection::vec(any::<i64>(), 0..32)) {
            let restored = decode_ts_deltas(&encode_ts_deltas(&ts));
            prop_assert_eq!(restored, ts);
        }

        /// The `u64` twin of the property above. The transform crosses the
        /// signed domain by bitcast, so the generator is weighted toward the
        /// sign-bit boundary and both signed extremes.
        #[test]
        fn u64_deltas_round_trip_over_u64_extremes(
            values in prop::collection::vec(arb_boundary_u64(), 0..32)
        ) {
            let restored = decode_u64_deltas(&encode_u64_deltas(&values));
            prop_assert_eq!(restored, values);
        }

        /// A per-sample provenance column survives the real prost encode/decode
        /// path field for field. These are integers, so `==` is the right
        /// comparison (unlike the value column's bit-pattern check above).
        #[test]
        fn series_frame_round_trips_per_sample_priorities(soa in arb_soa_with_priorities()) {
            let decoded = decode_series_frame(encode_series_frame(&soa)).expect("decode");
            prop_assert_eq!(decoded.len(), 1);
            let got = decoded[0].per_sample_priorities.as_ref();
            // An empty column is indistinguishable from absent on the wire:
            // proto3 omits empty repeated fields, so a zero-sample `Some`
            // decodes to `None` by design (see `decode_sample_priorities`).
            let want = soa
                .per_sample_priorities
                .as_ref()
                .filter(|ps| !ps.is_empty());
            match (got, want) {
                (Some(a), Some(b)) => {
                    prop_assert_eq!(a.len(), b.len());
                    for (x, y) in a.iter().zip(b.iter()) {
                        prop_assert_eq!(x.created_unix_ns, y.created_unix_ns);
                        prop_assert_eq!(x.writer_epoch, y.writer_epoch);
                        prop_assert_eq!(x.writer_seq, y.writer_seq);
                        prop_assert_eq!(x.in_page_index, y.in_page_index);
                    }
                }
                (None, None) => {}
                (a, b) => prop_assert!(
                    false,
                    "provenance presence changed on the wire: got {:?}, want {:?}",
                    a.map(|v| v.len()),
                    b.map(|v| v.len())
                ),
            }
        }
    }

    #[test]
    fn explicit_special_values_survive_round_trip() {
        // The values a naive `==`/`f64` codec would corrupt: quiet NaN,
        // signalling NaN, a NaN with a payload, negative zero, and the
        // ADR-0007 staleness marker bit pattern.
        let specials = [
            f64::NAN,
            f64::from_bits(0x7ff0_0000_0000_0001), // signalling NaN
            f64::from_bits(0x7ff8_0000_dead_beef), // NaN with payload
            -0.0_f64,
            0.0_f64,
            f64::from_bits(0x7ff0_0000_0000_0002), // staleness-marker-like
        ];
        let soa = FetchedSeriesSoa {
            value_kind: ravel_segment::ValueKind::Scalar,
            series_id: SeriesId([9u8; 16]),
            labels: label_set(&[("__name__", "special")]),
            timestamps: (0..specials.len() as i64).map(|i| i * 1_000).collect(),
            values: specials.to_vec(),
            created_unix_ns: 7,
            writer_epoch: 1,
            writer_seq: 2,
            per_sample_priorities: None,
        };
        let decoded = decode_series_frame(encode_series_frame(&soa)).expect("decode");
        assert_eq!(decoded.len(), 1);
        for (a, b) in decoded[0].values.iter().zip(specials.iter()) {
            assert_eq!(
                a.to_bits(),
                b.to_bits(),
                "special f64 corrupted on the wire"
            );
        }
    }

    /// ADR-5698 decision 8: the protocol version is 6 now that a frame carries
    /// its samples' temporality -- see the doc comment on `PROTOCOL_VERSION`.
    #[test]
    fn protocol_version_is_six() {
        assert_eq!(PROTOCOL_VERSION, 6);
    }

    #[test]
    fn unknown_protocol_version_is_typed_error() {
        assert_eq!(check_protocol_version(PROTOCOL_VERSION), Ok(()));
        assert_eq!(
            check_protocol_version(PROTOCOL_VERSION + 1),
            Err(CodecError::UnknownProtocolVersion {
                got: PROTOCOL_VERSION + 1,
                expected: PROTOCOL_VERSION,
            })
        );
        assert_eq!(
            check_protocol_version(0),
            Err(CodecError::UnknownProtocolVersion {
                got: 0,
                expected: PROTOCOL_VERSION,
            })
        );
    }

    fn partial(count: Option<u64>, min: Option<f64>, max: Option<f64>) -> PartialAggregate {
        PartialAggregate {
            series_id: SeriesId([7u8; 16]),
            labels: label_set(&[("__name__", "m"), ("k", "v")]),
            count,
            min,
            max,
        }
    }

    fn assert_partial_round_trip(original: &PartialAggregate) {
        let frame = encode_partial_aggregate(original);
        let got = decode_partial_aggregate(frame).expect("decode");
        assert_eq!(got.series_id, original.series_id);
        assert_eq!(&got.labels, &original.labels);
        assert_eq!(got.count, original.count);
        // Bit-exact, never `==`: -0.0 and NaN must compare by pattern, and an
        // absent bound must stay absent rather than becoming a present zero.
        assert_eq!(
            got.min.map(f64::to_bits),
            original.min.map(f64::to_bits),
            "min bit pattern corrupted on the wire"
        );
        assert_eq!(
            got.max.map(f64::to_bits),
            original.max.map(f64::to_bits),
            "max bit pattern corrupted on the wire"
        );
    }

    /// Every shape the ADR-0103 frame carries round-trips: a count-only
    /// partial, a min/max-only partial, all three present, and the bare group
    /// enumeration with none of them. A present zero count and a present `0.0`
    /// bound stay distinct from absence, which is what the proto3 `optional`
    /// fields exist for.
    #[test]
    fn partial_aggregate_round_trips_every_shape() {
        assert_partial_round_trip(&partial(Some(42), None, None));
        assert_partial_round_trip(&partial(None, Some(-3.5), Some(9.25)));
        assert_partial_round_trip(&partial(Some(7), Some(-3.5), Some(9.25)));
        assert_partial_round_trip(&partial(None, None, None));
        assert_partial_round_trip(&partial(Some(0), Some(0.0), Some(0.0)));
    }

    /// The bounds cross as raw bit patterns, so the values a proto double would
    /// mangle survive: NaN payloads, a signalling NaN, both infinities, and the
    /// two zeros (a `-0.0` min is not a `0.0` min).
    #[test]
    fn partial_aggregate_preserves_special_f64_bit_patterns() {
        let specials = [
            f64::NAN,
            f64::from_bits(0x7ff8_0000_dead_beef),
            f64::from_bits(0x7ff0_0000_0000_0001),
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0f64,
            0.0f64,
        ];
        for &min in &specials {
            for &max in &specials {
                assert_partial_round_trip(&partial(Some(1), Some(min), Some(max)));
            }
        }
    }

    proptest! {
        /// Arbitrary `u64` words fed through [`f64::from_bits`] cover the whole
        /// f64 domain including every NaN payload and `-0.0`; presence is
        /// driven independently per field so absence is exercised too.
        #[test]
        fn partial_aggregate_round_trips_bit_for_bit(
            id in any::<[u8; 16]>(),
            count in prop::option::of(any::<u64>()),
            min_bits in prop::option::of(any::<u64>()),
            max_bits in prop::option::of(any::<u64>()),
        ) {
            let original = PartialAggregate {
                series_id: SeriesId(id),
                labels: label_set(&[("__name__", "m"), ("k", "v")]),
                count,
                min: min_bits.map(f64::from_bits),
                max: max_bits.map(f64::from_bits),
            };
            let got = decode_partial_aggregate(encode_partial_aggregate(&original))
                .expect("decode");
            prop_assert_eq!(got.series_id, original.series_id);
            prop_assert_eq!(&got.labels, &original.labels);
            prop_assert_eq!(got.count, original.count);
            prop_assert_eq!(got.min.map(f64::to_bits), min_bits);
            prop_assert_eq!(got.max.map(f64::to_bits), max_bits);
        }
    }

    /// A `PartialAggregate` whose series id is not 16 bytes is a typed error,
    /// never a panic, exactly as a malformed `SeriesFrame` id is.
    #[test]
    fn partial_aggregate_bad_series_id_is_typed_error() {
        let frame = pb::PartialAggregate {
            series_id: vec![0u8; 8],
            labels: Vec::new(),
            count: Some(1),
            min_bits: None,
            max_bits: None,
        };
        let err = decode_partial_aggregate(frame).expect_err("mis-sized series id");
        assert_eq!(err, CodecError::BadSeriesId { got: 8 });
    }

    /// Every kind crosses the wire as its own kind, and a frame whose
    /// temporality this build does not know is the typed error, never read as
    /// cumulative. An absent field reads as cumulative.
    #[test]
    fn a_frame_with_an_unknown_temporality_is_a_typed_error() {
        use prost::Message;

        let histogram = |value_kind| FetchedHistogramSeries {
            series_id: SeriesId([1; 16]),
            labels: LabelSet::default(),
            timestamps: vec![1_000],
            values: vec![sample_histogram_int()],
            value_kind,
            created_unix_ns: 1,
            writer_epoch: 1,
            writer_seq: 1,
            per_sample_priorities: None,
        };
        let scalar = |value_kind| FetchedSeriesSoa {
            series_id: SeriesId([1; 16]),
            labels: LabelSet::default(),
            timestamps: vec![1_000],
            values: vec![1.0],
            value_kind,
            created_unix_ns: 1,
            writer_epoch: 1,
            writer_seq: 1,
            per_sample_priorities: None,
        };
        for kind in [ValueKind::Scalar, ValueKind::DeltaScalar] {
            let bytes = encode_series_frame(&scalar(kind)).encode_to_vec();
            let frame = pb::SeriesFrame::decode(bytes.as_slice()).expect("decode");
            let runs = decode_series_frame(frame).expect("a known temporality");
            assert_eq!(runs[0].value_kind, kind);
        }
        for kind in [ValueKind::Histogram, ValueKind::DeltaHistogram] {
            let bytes = encode_histogram_frame(&histogram(kind)).encode_to_vec();
            let frame = pb::HistogramFrame::decode(bytes.as_slice()).expect("decode");
            let runs = decode_histogram_frame(frame).expect("a known temporality");
            assert_eq!(runs[0].value_kind, kind);
        }
        for unknown in [2, -1, i32::MAX] {
            let frame = pb::SeriesFrame {
                temporality: unknown,
                ..encode_series_frame(&scalar(ValueKind::Scalar))
            };
            assert_eq!(
                decode_series_frame(frame).expect_err("unknown temporality"),
                CodecError::UnknownTemporality(unknown)
            );
            let frame = pb::HistogramFrame {
                temporality: unknown,
                ..encode_histogram_frame(&histogram(ValueKind::Histogram))
            };
            assert_eq!(
                decode_histogram_frame(frame).expect_err("unknown temporality"),
                CodecError::UnknownTemporality(unknown)
            );
        }
        let absent = pb::SeriesFrame {
            series_id: vec![1; 16],
            runs: vec![pb::Run::default()],
            ..Default::default()
        };
        assert_eq!(
            decode_series_frame(absent).expect("decode")[0].value_kind,
            ValueKind::Scalar
        );
    }

    #[test]
    fn run_length_mismatch_is_typed_error() {
        // A hand-built frame whose ts_delta and value_bits columns disagree
        // must decode to a typed error, never a panic or a truncated series.
        let frame = pb::SeriesFrame {
            temporality: pb::Temporality::Cumulative as i32,
            series_id: vec![0u8; 16],
            labels: vec![pb::Label {
                name: "__name__".to_string(),
                value: "m".to_string(),
            }],
            runs: vec![pb::Run {
                created_unix_ns: 0,
                writer_epoch: 0,
                writer_seq: 0,
                ts_delta: vec![1, 2, 3],
                value_bits: vec![1, 2],
                ..Default::default()
            }],
        };
        assert!(matches!(
            decode_series_frame(frame),
            Err(CodecError::RunLengthMismatch {
                timestamps: 3,
                values: 2,
            })
        ));
    }

    /// A run whose `per_sample_priorities` is `Some` round-trips its four
    /// provenance columns losslessly through the real wire (encode -> prost
    /// bytes -> prost decode -> codec decode). The fixture drives negative
    /// `created` deltas (1000 -> 900 -> -50), a decreasing `writer_seq`
    /// (negative signed deltas), and a `writer_epoch` reaching `u64::MAX` (the
    /// value the two's-complement `u64`->`sint64` reinterpretation is most
    /// likely to corrupt if the boundary cast were numeric rather than a
    /// bitcast), so the key survives across the full delta transform.
    #[test]
    fn series_run_carries_per_sample_provenance_round_trip() {
        use prost::Message;

        let priorities = vec![
            SamplePriority {
                created_unix_ns: 1000,
                writer_epoch: 5,
                writer_seq: 9,
                in_page_index: 0,
            },
            SamplePriority {
                created_unix_ns: 900,
                writer_epoch: 5,
                writer_seq: 3,
                in_page_index: 2,
            },
            SamplePriority {
                created_unix_ns: -50,
                writer_epoch: u64::MAX,
                writer_seq: 0,
                in_page_index: 7,
            },
        ];
        let soa = FetchedSeriesSoa {
            value_kind: ravel_segment::ValueKind::Scalar,
            series_id: SeriesId([1u8; 16]),
            labels: label_set(&[("__name__", "m")]),
            timestamps: vec![10, 20, 30],
            values: vec![1.0, 2.0, 3.0],
            created_unix_ns: 1000,
            writer_epoch: 5,
            writer_seq: 9,
            per_sample_priorities: Some(priorities.clone()),
        };

        let frame = encode_series_frame(&soa);
        let bytes = frame.encode_to_vec();
        let wire = pb::SeriesFrame::decode(bytes.as_slice()).expect("prost decode");
        let decoded = decode_series_frame(wire).expect("codec decode");
        assert_eq!(decoded.len(), 1);
        assert_eq!(
            decoded[0].per_sample_priorities,
            Some(priorities),
            "the per-sample provenance key round-trips byte-for-byte"
        );
        assert_eq!(&decoded[0].timestamps, &soa.timestamps);
    }

    /// The `HistogramRun` provenance columns share `Run`'s codec, so they
    /// round-trip identically through the real wire. `span_payload` (field 5)
    /// is now retired (`reserved`, ADR-0096 decision 2) and the typed
    /// `records` field carries the value payload; this test still isolates the
    /// provenance columns, driving them alongside one typed record to prove the
    /// two coexist on `HistogramRun` without interfering.
    #[test]
    fn histogram_run_carries_per_sample_provenance_round_trip() {
        use prost::Message;

        let priorities = vec![
            SamplePriority {
                created_unix_ns: 7,
                writer_epoch: 2,
                writer_seq: 100,
                in_page_index: 1,
            },
            SamplePriority {
                created_unix_ns: -3,
                writer_epoch: u64::MAX,
                writer_seq: 40,
                in_page_index: 0,
            },
        ];
        let (prov_created_delta, prov_epoch_delta, prov_seq_delta, prov_in_page_index) =
            encode_sample_priorities(&Some(priorities.clone()));
        let records = encode_histogram_records(&[sample_histogram_int(), sample_histogram_int()]);
        let run = pb::HistogramRun {
            created_unix_ns: 7,
            writer_epoch: 2,
            writer_seq: 100,
            ts_delta: encode_ts_deltas(&[1_000, 900]),
            prov_created_delta,
            prov_epoch_delta,
            prov_seq_delta,
            prov_in_page_index,
            records,
        };

        let bytes = run.encode_to_vec();
        let back = pb::HistogramRun::decode(bytes.as_slice()).expect("prost decode");
        assert_eq!(
            decode_histogram_records(&back.records).expect("decode records"),
            vec![sample_histogram_int(), sample_histogram_int()],
            "the typed histogram records are carried through alongside provenance"
        );
        let decoded = decode_sample_priorities(
            &back.prov_created_delta,
            &back.prov_epoch_delta,
            &back.prov_seq_delta,
            &back.prov_in_page_index,
            back.ts_delta.len(),
        )
        .expect("decode provenance");
        assert_eq!(
            decoded,
            Some(priorities),
            "the histogram run's per-sample provenance key round-trips"
        );
    }

    // ---- HistogramRecord round-trip -----------------------------------------

    /// A small consistent integer-count histogram, used where the surrounding
    /// test compares whole `HistogramValue`s with `==` (so it must carry no NaN
    /// or `-0.0`, which `==` would mis-handle).
    fn sample_histogram_int() -> HistogramValue {
        HistogramValue {
            scale: 2,
            zero_threshold: 0.5,
            sum: Some(3.0),
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: 1,
                length: 2,
            }],
            negative_spans: vec![],
            counts: HistogramCounts::Int {
                zero_count: 1,
                count: 6,
                positive: vec![2, 3],
                negative: vec![],
            },
            reset_hint: ResetHint::Yes,
        }
    }

    /// f64 generator weighted toward the bit patterns a naive `double`-based
    /// codec would corrupt: quiet/signalling/payload NaNs, both zeros, both
    /// infinities, and the finite extremes, plus uniform arbitrary bit patterns.
    fn arb_hist_float() -> impl Strategy<Value = f64> {
        prop_oneof![
            2 => any::<u64>().prop_map(f64::from_bits),
            1 => prop::sample::select(vec![
                0.0_f64,
                -0.0_f64,
                f64::NAN,
                -f64::NAN,
                f64::from_bits(0x7ff0_0000_0000_0001), // signalling NaN
                f64::from_bits(0x7ff8_0000_dead_beef), // NaN with payload
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::MAX,
                f64::MIN,
                f64::MIN_POSITIVE,
            ]),
        ]
    }

    /// A span with `length >= 1`: a zero-length span is structurally invalid
    /// (`HistogramSpanLengthZero`, `validate_histogram_value`), so the generator
    /// can no longer construct one and call it a passing round-trip case.
    fn arb_hist_span() -> impl Strategy<Value = HistogramSpan> {
        (any::<i32>(), 1u32..=4).prop_map(|(offset, length)| HistogramSpan { offset, length })
    }

    /// One histogram side: its spans and the exact bucket-count total those
    /// spans cover (`sum(length)`), so the coupled count generators below emit a
    /// bucket vector of the length `validate_histogram_value` requires.
    fn arb_hist_side() -> impl Strategy<Value = (Vec<HistogramSpan>, usize)> {
        prop::collection::vec(arb_hist_span(), 0..3).prop_map(|spans| {
            let total = spans.iter().map(|s| s.length as usize).sum();
            (spans, total)
        })
    }

    /// Integer counts whose `positive`/`negative` vectors match the span totals
    /// and whose `count` is `>= zero_count` and `>= sum(all buckets)` by
    /// construction, so the record satisfies the reader's count-consistency
    /// invariant. All values stay small so the total never overflows.
    fn arb_int_counts(pos_len: usize, neg_len: usize) -> impl Strategy<Value = HistogramCounts> {
        (
            0u64..100,
            prop::collection::vec(0u64..100, pos_len..=pos_len),
            prop::collection::vec(0u64..100, neg_len..=neg_len),
            0u64..100,
        )
            .prop_map(|(zero_count, positive, negative, extra)| {
                let total: u64 = positive.iter().chain(negative.iter()).sum();
                HistogramCounts::Int {
                    zero_count,
                    count: zero_count + total + extra,
                    positive,
                    negative,
                }
            })
    }

    /// Float counts whose bucket vectors match the span totals and carry
    /// arbitrary `f64` payloads (NaN, `-0.0`, infinities). `count` is
    /// `f64::INFINITY`, which is `>=` any finite `zero_count` and total and
    /// passes the reader's NaN-transparent `<` check for every bucket payload,
    /// so the record is always structurally valid while still exercising every
    /// bit pattern in the bucket and `zero_count` fields.
    fn arb_float_counts(pos_len: usize, neg_len: usize) -> impl Strategy<Value = HistogramCounts> {
        (
            arb_hist_float(),
            prop::collection::vec(arb_hist_float(), pos_len..=pos_len),
            prop::collection::vec(arb_hist_float(), neg_len..=neg_len),
        )
            .prop_map(|(zero_count, positive, negative)| HistogramCounts::Float {
                zero_count,
                count: f64::INFINITY,
                positive,
                negative,
            })
    }

    /// A scale and its `custom_values`, coupled so the pair always satisfies the
    /// custom-boundary invariant: scale `-53` with a non-empty strictly
    /// ascending finite boundary vector, or any other in-range scale with no
    /// boundaries.
    fn arb_scale_and_custom() -> impl Strategy<Value = (i32, Option<Vec<f64>>)> {
        prop_oneof![
            prop::collection::vec(1u32..1000, 1..5).prop_map(|deltas| {
                let mut acc = 0.0f64;
                let bounds = deltas
                    .into_iter()
                    .map(|d| {
                        acc += f64::from(d);
                        acc
                    })
                    .collect();
                (-53, Some(bounds))
            }),
            (-52i32..=20).prop_map(|scale| (scale, None)),
        ]
    }

    fn arb_reset_hint() -> impl Strategy<Value = ResetHint> {
        prop_oneof![
            Just(ResetHint::Unknown),
            Just(ResetHint::Yes),
            Just(ResetHint::No),
            Just(ResetHint::Gauge),
        ]
    }

    /// Generates a structurally valid [`HistogramValue`] spanning both
    /// `HistogramCounts` variants, `sum` present and absent, `custom_values`
    /// present (scale `-53`) and absent, every `ResetHint`, and float payloads
    /// including NaN/`-0.0`/finite extremes. Every generated value satisfies the
    /// invariants `validate_histogram_value` enforces: spans have `length >= 1`,
    /// each side's bucket vector matches its span total, `custom_values` is
    /// present iff scale is `-53` (non-empty, strictly ascending), and `count`
    /// is consistent with its buckets. So the round-trip test pins the PRESENCE
    /// of validation (a decode that rejected any of these would fail the test),
    /// not its absence.
    fn arb_histogram_value() -> impl Strategy<Value = HistogramValue> {
        (
            arb_hist_side(),
            arb_hist_side(),
            arb_scale_and_custom(),
            arb_hist_float(),
            prop::option::of(arb_hist_float()),
            arb_reset_hint(),
            any::<bool>(),
        )
            .prop_flat_map(
                |(
                    (positive_spans, pos_len),
                    (negative_spans, neg_len),
                    (scale, custom_values),
                    zero_threshold,
                    sum,
                    reset_hint,
                    int_kind,
                )| {
                    let counts = if int_kind {
                        arb_int_counts(pos_len, neg_len).boxed()
                    } else {
                        arb_float_counts(pos_len, neg_len).boxed()
                    };
                    counts.prop_map(move |counts| HistogramValue {
                        scale,
                        zero_threshold,
                        sum,
                        custom_values: custom_values.clone(),
                        positive_spans: positive_spans.clone(),
                        negative_spans: negative_spans.clone(),
                        counts,
                        reset_hint,
                    })
                },
            )
    }

    fn opt_f64_bits_eq(a: Option<f64>, b: Option<f64>) -> bool {
        match (a, b) {
            (Some(x), Some(y)) => x.to_bits() == y.to_bits(),
            (None, None) => true,
            _ => false,
        }
    }

    fn vec_f64_bits_eq(a: &[f64], b: &[f64]) -> bool {
        a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.to_bits() == y.to_bits())
    }

    fn opt_vec_f64_bits_eq(a: &Option<Vec<f64>>, b: &Option<Vec<f64>>) -> bool {
        match (a, b) {
            (Some(x), Some(y)) => vec_f64_bits_eq(x, y),
            (None, None) => true,
            _ => false,
        }
    }

    fn counts_bits_eq(a: &HistogramCounts, b: &HistogramCounts) -> bool {
        match (a, b) {
            (
                HistogramCounts::Int {
                    zero_count: za,
                    count: ca,
                    positive: pa,
                    negative: na,
                },
                HistogramCounts::Int {
                    zero_count: zb,
                    count: cb,
                    positive: p2,
                    negative: n2,
                },
            ) => za == zb && ca == cb && pa == p2 && na == n2,
            (
                HistogramCounts::Float {
                    zero_count: za,
                    count: ca,
                    positive: pa,
                    negative: na,
                },
                HistogramCounts::Float {
                    zero_count: zb,
                    count: cb,
                    positive: p2,
                    negative: n2,
                },
            ) => {
                za.to_bits() == zb.to_bits()
                    && ca.to_bits() == cb.to_bits()
                    && vec_f64_bits_eq(pa, p2)
                    && vec_f64_bits_eq(na, n2)
            }
            _ => false,
        }
    }

    /// Whole-`HistogramValue` equality by bit pattern for every `f64`, so
    /// `-0.0` and NaN (including payloads) compare by pattern, never `==`.
    fn histogram_bits_eq(a: &HistogramValue, b: &HistogramValue) -> bool {
        a.scale == b.scale
            && a.zero_threshold.to_bits() == b.zero_threshold.to_bits()
            && opt_f64_bits_eq(a.sum, b.sum)
            && opt_vec_f64_bits_eq(&a.custom_values, &b.custom_values)
            && a.positive_spans == b.positive_spans
            && a.negative_spans == b.negative_spans
            && counts_bits_eq(&a.counts, &b.counts)
            && a.reset_hint == b.reset_hint
    }

    proptest! {
        /// Structurally valid histogram records survive the real prost wire
        /// (encode -> prost bytes -> prost decode -> validated codec decode)
        /// field for field, every `f64` bit-exact. Routed through
        /// `encode_histogram_frame`/`decode_histogram_frame` so the decode runs
        /// the full structural validation: since `arb_histogram_value` only
        /// generates valid records, a decode that rejected any of them (or one
        /// that let a corrupted value through) fails the test. This pins the
        /// PRESENCE of validation, not its absence. Covers both count variants,
        /// `sum`/`custom_values` present and absent, every `ResetHint`, and
        /// NaN/`-0.0`/extreme float payloads (compared by `to_bits`, never `==`).
        #[test]
        fn histogram_records_round_trip_bit_for_bit(
            values in prop::collection::vec(arb_histogram_value(), 0..6)
        ) {
            use prost::Message;
            let series = FetchedHistogramSeries {
                value_kind: ravel_segment::ValueKind::Histogram,
                series_id: SeriesId([2u8; 16]),
                labels: label_set(&[("__name__", "h")]),
                timestamps: (0..values.len() as i64).map(|i| i * 1_000).collect(),
                values: values.clone(),
                created_unix_ns: 1,
                writer_epoch: 2,
                writer_seq: 3,
                per_sample_priorities: None,
            };
            let bytes = encode_histogram_frame(&series).encode_to_vec();
            let wire = pb::HistogramFrame::decode(bytes.as_slice()).expect("prost decode");
            let decoded = decode_histogram_frame(wire).expect("codec decode");
            prop_assert_eq!(decoded.len(), 1);
            let got = &decoded[0].values;
            prop_assert_eq!(got.len(), values.len());
            for (got, want) in got.iter().zip(values.iter()) {
                prop_assert!(
                    histogram_bits_eq(got, want),
                    "histogram record corrupted on the wire: {:?} vs {:?}",
                    got,
                    want
                );
            }
        }
    }

    /// The float payloads a naive `double`/`==` codec corrupts, driven through
    /// every `f64`-bearing field of both count variants and the scalar fields,
    /// plus the `sum: None`/`Some` and `custom_values: None`/`Some` distinctions
    /// and all four reset hints, across the real prost wire.
    #[test]
    fn histogram_record_special_values_and_optionals_round_trip() {
        use prost::Message;

        let payload_nan = f64::from_bits(0x7ff8_0000_dead_beef);
        let specials = [
            f64::NAN,
            payload_nan,
            -0.0_f64,
            0.0_f64,
            f64::INFINITY,
            f64::MAX,
        ];

        // A float-count histogram at the custom scale, carrying specials in
        // every f64 field and `sum: None`.
        let float_custom = HistogramValue {
            scale: -53,
            zero_threshold: payload_nan,
            sum: None,
            custom_values: Some(specials.to_vec()),
            positive_spans: vec![HistogramSpan {
                offset: -2,
                length: 3,
            }],
            negative_spans: vec![HistogramSpan {
                offset: 5,
                length: 1,
            }],
            counts: HistogramCounts::Float {
                zero_count: -0.0,
                count: f64::INFINITY,
                positive: vec![f64::NAN, -0.0, f64::MAX],
                negative: vec![payload_nan],
            },
            reset_hint: ResetHint::Gauge,
        };

        // An int-count histogram with `sum: Some`, `custom_values: None`, and a
        // distinct reset hint, so both optional distinctions and another enum
        // value are exercised in one pass.
        let int_plain = HistogramValue {
            scale: 4,
            zero_threshold: 0.0,
            sum: Some(-0.0),
            custom_values: None,
            positive_spans: vec![],
            negative_spans: vec![],
            counts: HistogramCounts::Int {
                zero_count: u64::MAX,
                count: 0,
                positive: vec![],
                negative: vec![7],
            },
            reset_hint: ResetHint::No,
        };

        let values = vec![float_custom, int_plain];
        let run = pb::HistogramRun {
            records: encode_histogram_records(&values),
            ..Default::default()
        };
        let back = pb::HistogramRun::decode(run.encode_to_vec().as_slice()).expect("prost decode");
        let decoded = decode_histogram_records(&back.records).expect("codec decode");
        assert_eq!(decoded.len(), values.len());
        for (got, want) in decoded.iter().zip(values.iter()) {
            assert!(
                histogram_bits_eq(got, want),
                "special histogram value corrupted: {got:?} vs {want:?}"
            );
        }
        // `sum: None` must stay distinct from a present zero.
        assert_eq!(decoded[0].sum, None);
        assert_eq!(decoded[1].sum.map(f64::to_bits), Some((-0.0_f64).to_bits()));
    }

    /// Every `ResetHint` variant round-trips to itself across the wire.
    #[test]
    fn histogram_record_every_reset_hint_round_trips() {
        use prost::Message;
        for hint in [
            ResetHint::Unknown,
            ResetHint::Yes,
            ResetHint::No,
            ResetHint::Gauge,
        ] {
            let mut value = sample_histogram_int();
            value.reset_hint = hint;
            let run = pb::HistogramRun {
                records: encode_histogram_records(&[value]),
                ..Default::default()
            };
            let back =
                pb::HistogramRun::decode(run.encode_to_vec().as_slice()).expect("prost decode");
            let decoded = decode_histogram_records(&back.records).expect("codec decode");
            assert_eq!(decoded[0].reset_hint, hint, "reset hint {hint:?} changed");
        }
    }

    /// A record with no `counts` oneof member is a typed error, never a panic
    /// or a silently defaulted count set.
    #[test]
    fn histogram_record_missing_counts_is_typed_error() {
        let record = pb::HistogramRecord {
            counts: None,
            ..Default::default()
        };
        assert_eq!(
            decode_histogram_records(std::slice::from_ref(&record)),
            Err(CodecError::MissingHistogramCounts)
        );
    }

    /// An unknown reset-hint discriminant is a typed error, never a silent
    /// default to `Unknown`.
    #[test]
    fn histogram_record_unknown_reset_hint_is_typed_error() {
        let record = pb::HistogramRecord {
            reset_hint: 99,
            counts: Some(pb::histogram_record::Counts::IntCounts(
                pb::HistogramCountsInt::default(),
            )),
            ..Default::default()
        };
        assert_eq!(
            decode_histogram_records(std::slice::from_ref(&record)),
            Err(CodecError::UnknownResetHint(99))
        );
    }

    // ---- HistogramFrame round-trip and structural validation ----------------

    /// A full histogram series round-trips through
    /// `encode_histogram_frame`/`decode_histogram_frame` field for field, every
    /// `f64` bit-exact. The fixture spans both `HistogramCounts` variants,
    /// `sum: None` and `Some`, both `custom_values` states, every `ResetHint`,
    /// and a `Some` per-sample provenance column, so one round trip exercises
    /// the whole matrix.
    #[test]
    fn histogram_frame_round_trips() {
        // int, sum Some, custom None, ResetHint::Yes.
        let int_sum = sample_histogram_int();
        // float, sum None, custom Some (scale -53), ResetHint::Gauge, with NaN
        // and -0.0 bucket payloads.
        let float_custom = HistogramValue {
            scale: -53,
            zero_threshold: 0.25,
            sum: None,
            custom_values: Some(vec![1.0, 2.5, 4.0]),
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 2,
            }],
            negative_spans: vec![HistogramSpan {
                offset: 1,
                length: 1,
            }],
            counts: HistogramCounts::Float {
                zero_count: -0.0,
                count: f64::INFINITY,
                positive: vec![f64::NAN, 3.0],
                negative: vec![-0.0],
            },
            reset_hint: ResetHint::Gauge,
        };
        // int, sum None, custom None, ResetHint::No, empty spans.
        let int_empty = HistogramValue {
            scale: 0,
            zero_threshold: 0.0,
            sum: None,
            custom_values: None,
            positive_spans: vec![],
            negative_spans: vec![],
            counts: HistogramCounts::Int {
                zero_count: 0,
                count: 0,
                positive: vec![],
                negative: vec![],
            },
            reset_hint: ResetHint::No,
        };
        // float, sum Some, custom None, ResetHint::Unknown.
        let float_plain = HistogramValue {
            scale: 3,
            zero_threshold: 1.0,
            sum: Some(5.0),
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: -1,
                length: 1,
            }],
            negative_spans: vec![],
            counts: HistogramCounts::Float {
                zero_count: 1.0,
                count: 5.0,
                positive: vec![4.0],
                negative: vec![],
            },
            reset_hint: ResetHint::Unknown,
        };

        let values = vec![int_sum, float_custom, int_empty, float_plain];
        let priorities = vec![
            SamplePriority {
                created_unix_ns: 10,
                writer_epoch: 1,
                writer_seq: 4,
                in_page_index: 0,
            },
            SamplePriority {
                created_unix_ns: 20,
                writer_epoch: 1,
                writer_seq: 3,
                in_page_index: 1,
            },
            SamplePriority {
                created_unix_ns: -5,
                writer_epoch: u64::MAX,
                writer_seq: 9,
                in_page_index: 2,
            },
            SamplePriority {
                created_unix_ns: 30,
                writer_epoch: 2,
                writer_seq: 0,
                in_page_index: 3,
            },
        ];
        let series = FetchedHistogramSeries {
            value_kind: ravel_segment::ValueKind::Histogram,
            series_id: SeriesId([8u8; 16]),
            labels: label_set(&[("__name__", "h"), ("k", "v")]),
            timestamps: vec![100, 200, 300, 400],
            values: values.clone(),
            created_unix_ns: 42,
            writer_epoch: 7,
            writer_seq: 11,
            per_sample_priorities: Some(priorities.clone()),
        };

        use prost::Message;
        let bytes = encode_histogram_frame(&series).encode_to_vec();
        let wire = pb::HistogramFrame::decode(bytes.as_slice()).expect("prost decode");
        let decoded = decode_histogram_frame(wire).expect("codec decode");
        assert_eq!(decoded.len(), 1);
        let got = &decoded[0];
        assert_eq!(got.series_id, series.series_id);
        assert_eq!(&got.labels, &series.labels);
        assert_eq!(got.created_unix_ns, series.created_unix_ns);
        assert_eq!(got.writer_epoch, series.writer_epoch);
        assert_eq!(got.writer_seq, series.writer_seq);
        assert_eq!(&got.timestamps, &series.timestamps);
        assert_eq!(got.per_sample_priorities, Some(priorities));
        assert_eq!(got.values.len(), values.len());
        for (a, b) in got.values.iter().zip(values.iter()) {
            assert!(
                histogram_bits_eq(a, b),
                "histogram value corrupted on the wire: {a:?} vs {b:?}"
            );
        }
    }

    /// A hand-built `HistogramFrame` (one series id, one label) wrapping the
    /// given run, for the structural-error tests. These frames are built by hand
    /// rather than through `encode_histogram_frame`, because the encoder never
    /// produces a structurally invalid record.
    fn hist_frame(run: pb::HistogramRun) -> pb::HistogramFrame {
        pb::HistogramFrame {
            temporality: pb::Temporality::Cumulative as i32,
            series_id: vec![0u8; 16],
            labels: vec![pb::Label {
                name: "__name__".to_string(),
                value: "h".to_string(),
            }],
            runs: vec![run],
        }
    }

    /// A valid single-record `HistogramRun` (one int record, one timestamp) the
    /// structural-error tests mutate into exactly one invalid shape each.
    fn valid_hist_run() -> pb::HistogramRun {
        pb::HistogramRun {
            ts_delta: encode_ts_deltas(&[1_000]),
            records: encode_histogram_records(&[sample_histogram_int()]),
            ..Default::default()
        }
    }

    /// `records.len() != ts_delta.len()` is a typed error (mirrors
    /// `RunLengthMismatch` for scalars), never a panic or a truncated series.
    #[test]
    fn histogram_run_length_mismatch_is_typed_error() {
        let run = pb::HistogramRun {
            ts_delta: encode_ts_deltas(&[1_000, 2_000]),
            records: encode_histogram_records(&[sample_histogram_int()]),
            ..Default::default()
        };
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramRunLengthMismatch {
                timestamps: 2,
                records: 1,
            })
        ));
    }

    /// A zero-length span is a typed error (the reader's
    /// `HistogramSpanLengthZero`), never a panic.
    #[test]
    fn histogram_zero_length_span_is_typed_error() {
        let mut run = valid_hist_run();
        run.records[0].positive_spans[0].length = 0;
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramSpanLengthZero)
        ));
    }

    /// A scale below `-53` is a typed error (the reader's
    /// `HistogramScaleTooSmall`), never a panic.
    #[test]
    fn histogram_scale_too_small_is_typed_error() {
        let mut run = valid_hist_run();
        run.records[0].scale = -54;
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramScaleTooSmall { scale: -54 })
        ));
    }

    /// `custom_values` present at a non-custom scale is a typed error (the
    /// reader's `HistogramCustomValuesMismatch`): the sample_histogram_int
    /// record has scale 2, so attaching custom boundaries violates the
    /// present-iff-scale-is-`-53` invariant.
    #[test]
    fn histogram_custom_values_at_wrong_scale_is_typed_error() {
        let mut run = valid_hist_run();
        run.records[0].custom_values_bits = vec![1.0f64.to_bits(), 2.0f64.to_bits()];
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramCustomValuesMismatch)
        ));
    }

    /// A bucket-count vector shorter than its spans cover is a typed error (the
    /// reader decodes exactly `sum(length)` counts per side).
    #[test]
    fn histogram_bucket_count_mismatch_is_typed_error() {
        let mut run = valid_hist_run();
        // sample_histogram_int has one positive span of length 2 and positive
        // counts [2, 3]; drop one so the vector no longer matches the span.
        if let Some(pb::histogram_record::Counts::IntCounts(c)) = run.records[0].counts.as_mut() {
            c.positive = vec![2];
        } else {
            panic!("sample record is int-counts");
        }
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramBucketCountMismatch {
                spans: 2,
                buckets: 1,
            })
        ));
    }

    /// A `count` below its bucket total is a typed error (the reader's
    /// `HistogramCountInconsistent`). This is the check mutation-proved in the
    /// task report: removing the `count` comparison in `validate_histogram_value`
    /// turns this test green when it must be red.
    #[test]
    fn histogram_count_inconsistent_is_typed_error() {
        let mut run = valid_hist_run();
        // Positive counts [2, 3] total 5; a count of 4 is below the total.
        if let Some(pb::histogram_record::Counts::IntCounts(c)) = run.records[0].counts.as_mut() {
            c.zero_count = 0;
            c.count = 4;
        } else {
            panic!("sample record is int-counts");
        }
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramCountInconsistent)
        ));
    }

    /// `count < zero_count`, with `count >= total`, is a typed error on its own
    /// (the two clauses of the reader's `HistogramCountInconsistent` are
    /// independently ORed, not just the total clause): int variant.
    #[test]
    fn histogram_count_below_zero_count_is_typed_error_int() {
        let mut run = valid_hist_run();
        // Positive counts [2, 3] total 5; count 5 clears the total clause but
        // not a zero_count of 10.
        if let Some(pb::histogram_record::Counts::IntCounts(c)) = run.records[0].counts.as_mut() {
            c.zero_count = 10;
            c.count = 5;
        } else {
            panic!("sample record is int-counts");
        }
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramCountInconsistent)
        ));
    }

    /// A float-count histogram, otherwise valid, for the float-arm
    /// `HistogramCountInconsistent` tests: the int arm and the float arm of
    /// `validate_histogram_value` are separate branches, so a check pinned only
    /// on the int side leaves the float side unguarded.
    fn valid_hist_run_float() -> pb::HistogramRun {
        let record = HistogramValue {
            scale: 1,
            zero_threshold: 0.25,
            sum: Some(6.0),
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 2,
            }],
            negative_spans: vec![],
            counts: HistogramCounts::Float {
                zero_count: 1.0,
                count: 6.0,
                positive: vec![2.0, 3.0],
                negative: vec![],
            },
            reset_hint: ResetHint::No,
        };
        pb::HistogramRun {
            ts_delta: encode_ts_deltas(&[1_000]),
            records: encode_histogram_records(&[record]),
            ..Default::default()
        }
    }

    /// A `count` below its bucket total is a typed error on the float arm too
    /// (the reader's `HistogramCountInconsistent` applies identically to both
    /// `HistogramCounts` variants).
    #[test]
    fn histogram_count_inconsistent_is_typed_error_float() {
        let mut run = valid_hist_run_float();
        // Positive counts [2.0, 3.0] total 5.0; a count of 4.0 is below it.
        if let Some(pb::histogram_record::Counts::FloatCounts(c)) = run.records[0].counts.as_mut() {
            c.zero_count_bits = 0.0f64.to_bits();
            c.count_bits = 4.0f64.to_bits();
        } else {
            panic!("sample record is float-counts");
        }
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramCountInconsistent)
        ));
    }

    /// `count < zero_count`, with `count >= total`, is a typed error on the
    /// float arm too.
    #[test]
    fn histogram_count_below_zero_count_is_typed_error_float() {
        let mut run = valid_hist_run_float();
        // Positive counts [2.0, 3.0] total 5.0; count 5.0 clears the total
        // clause but not a zero_count of 10.0.
        if let Some(pb::histogram_record::Counts::FloatCounts(c)) = run.records[0].counts.as_mut() {
            c.zero_count_bits = 10.0f64.to_bits();
            c.count_bits = 5.0f64.to_bits();
        } else {
            panic!("sample record is float-counts");
        }
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramCountInconsistent)
        ));
    }

    /// `scale == -53` with `custom_values` absent is a typed error (the
    /// reader's `HistogramCustomValuesMismatch`): the present-iff-scale-is-`-53`
    /// invariant fails in the "scale demands them but none are present"
    /// direction, the mirror image of `histogram_custom_values_at_wrong_scale_is_typed_error`.
    #[test]
    fn histogram_custom_values_missing_at_custom_scale_is_typed_error() {
        let mut run = valid_hist_run();
        run.records[0].scale = -53;
        // custom_values_bits stays empty (sample_histogram_int has custom_values: None).
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramCustomValuesMismatch)
        ));
    }

    /// `scale == -53` with non-strictly-ascending `custom_values` bounds is a
    /// typed error (the reader's `HistogramCustomValuesMismatch`): equal
    /// adjacent bounds, not just descending ones, must be rejected.
    #[test]
    fn histogram_custom_values_not_ascending_is_typed_error() {
        let record = HistogramValue {
            scale: -53,
            zero_threshold: 0.0,
            sum: Some(1.0),
            custom_values: Some(vec![1.0, 1.0]),
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 1,
            }],
            negative_spans: vec![],
            counts: HistogramCounts::Int {
                zero_count: 0,
                count: 1,
                positive: vec![1],
                negative: vec![],
            },
            reset_hint: ResetHint::Unknown,
        };
        let run = pb::HistogramRun {
            ts_delta: encode_ts_deltas(&[1_000]),
            records: encode_histogram_records(&[record]),
            ..Default::default()
        };
        assert!(matches!(
            decode_histogram_frame(hist_frame(run)),
            Err(CodecError::HistogramCustomValuesMismatch)
        ));
    }

    /// Provenance columns that disagree in length -- among themselves or with
    /// `ts_delta` -- are a typed error, never a truncated or fabricated key.
    /// Two shapes: one column short of the others, and all four consistent but
    /// short of `ts_delta`.
    #[test]
    fn provenance_length_mismatch_is_typed_error() {
        // prov_created_delta is len 2 while the run has 3 samples.
        let one_short = pb::Run {
            created_unix_ns: 0,
            writer_epoch: 0,
            writer_seq: 0,
            ts_delta: vec![1, 2, 3],
            value_bits: vec![1, 2, 3],
            prov_created_delta: vec![0, 0],
            prov_epoch_delta: vec![0, 0, 0],
            prov_seq_delta: vec![0, 0, 0],
            prov_in_page_index: vec![0, 0, 0],
        };
        let frame = pb::SeriesFrame {
            temporality: pb::Temporality::Cumulative as i32,
            series_id: vec![0u8; 16],
            labels: vec![pb::Label {
                name: "__name__".to_string(),
                value: "m".to_string(),
            }],
            runs: vec![one_short],
        };
        assert!(matches!(
            decode_series_frame(frame),
            Err(CodecError::ProvenanceLengthMismatch {
                created: 2,
                epoch: 3,
                seq: 3,
                in_page_index: 3,
                samples: 3,
            })
        ));

        // All four columns len 2, but the run carries 3 samples.
        let all_short = pb::Run {
            created_unix_ns: 0,
            writer_epoch: 0,
            writer_seq: 0,
            ts_delta: vec![1, 2, 3],
            value_bits: vec![1, 2, 3],
            prov_created_delta: vec![0, 0],
            prov_epoch_delta: vec![0, 0],
            prov_seq_delta: vec![0, 0],
            prov_in_page_index: vec![0, 0],
        };
        let frame = pb::SeriesFrame {
            temporality: pb::Temporality::Cumulative as i32,
            series_id: vec![0u8; 16],
            labels: vec![pb::Label {
                name: "__name__".to_string(),
                value: "m".to_string(),
            }],
            runs: vec![all_short],
        };
        assert!(matches!(
            decode_series_frame(frame),
            Err(CodecError::ProvenanceLengthMismatch { samples: 3, .. })
        ));
    }

    /// A run carrying run-wide provenance only (`per_sample_priorities: None`)
    /// encodes byte-identical to a run predating the provenance columns. proto3
    /// omits empty packed repeated fields, so the four new fields must
    /// contribute zero bytes. The `expected` value fixes the pre-provenance
    /// shape independently (fields 1-5 only, the four columns defaulted empty),
    /// so the assertion fails if the encoder ever emits the columns for a `None`
    /// run. A decode-back check confirms the columns are absent on the wire, not
    /// merely emitted as zero-length data.
    #[test]
    fn run_wide_only_encodes_byte_identical_to_pre_provenance() {
        use prost::Message;

        let soa = FetchedSeriesSoa {
            value_kind: ravel_segment::ValueKind::Scalar,
            series_id: SeriesId([4u8; 16]),
            labels: label_set(&[("__name__", "m"), ("k", "v")]),
            timestamps: vec![10, 20, 30],
            values: vec![1.0, 2.0, 3.0],
            created_unix_ns: -42,
            writer_epoch: 3,
            writer_seq: 9,
            per_sample_priorities: None,
        };

        let got = encode_series_frame(&soa).encode_to_vec();

        let expected = pb::SeriesFrame {
            temporality: pb::Temporality::Cumulative as i32,
            series_id: soa.series_id.0.to_vec(),
            labels: encode_labels(&soa.labels),
            runs: vec![pb::Run {
                created_unix_ns: soa.created_unix_ns,
                writer_epoch: soa.writer_epoch,
                writer_seq: soa.writer_seq,
                ts_delta: encode_ts_deltas(&soa.timestamps),
                value_bits: soa.values.iter().map(|v| v.to_bits()).collect(),
                // The four provenance columns absent -- the pre-provenance shape.
                ..Default::default()
            }],
        }
        .encode_to_vec();

        assert_eq!(
            got, expected,
            "a run-wide-only run must encode byte-identical to the pre-provenance shape"
        );

        let decoded = pb::SeriesFrame::decode(got.as_slice()).expect("decode");
        let run = &decoded.runs[0];
        assert!(
            run.prov_created_delta.is_empty(),
            "no prov_created_delta bytes"
        );
        assert!(run.prov_epoch_delta.is_empty(), "no prov_epoch_delta bytes");
        assert!(run.prov_seq_delta.is_empty(), "no prov_seq_delta bytes");
        assert!(
            run.prov_in_page_index.is_empty(),
            "no prov_in_page_index bytes"
        );
    }

    #[test]
    fn bad_series_id_length_is_typed_error() {
        let frame = pb::SeriesFrame {
            temporality: pb::Temporality::Cumulative as i32,
            series_id: vec![0u8; 15],
            labels: vec![pb::Label {
                name: "__name__".to_string(),
                value: "m".to_string(),
            }],
            runs: Vec::new(),
        };
        assert!(matches!(
            decode_series_frame(frame),
            Err(CodecError::BadSeriesId { got: 15 })
        ));
    }

    #[test]
    fn signal_round_trips_and_rejects_unknown() {
        for signal in [
            Signal::Metrics,
            Signal::Logs,
            Signal::Spans,
            Signal::Profiles,
            Signal::Alerts,
            Signal::Audit,
        ] {
            assert_eq!(signal_from_u32(signal_to_u32(signal)), Ok(signal));
        }
        assert_eq!(signal_from_u32(6), Err(CodecError::UnknownSignal(6)));
        assert_eq!(
            signal_from_u32(u32::MAX),
            Err(CodecError::UnknownSignal(u32::MAX))
        );
    }

    #[test]
    fn matchers_round_trip_including_regex() {
        let matchers = vec![
            LabelMatcher::equal("__name__".to_string(), "http_requests".to_string()),
            LabelMatcher::not_equal("code".to_string(), "500".to_string()),
            LabelMatcher::regex("path", "/api/.*").expect("valid regex"),
            LabelMatcher::not_regex("host", "db-[0-9]+").expect("valid regex"),
        ];
        let decoded = decode_matchers(encode_matchers(&matchers)).expect("decode matchers");
        assert_eq!(decoded.len(), matchers.len());
        for (a, b) in decoded.iter().zip(matchers.iter()) {
            assert_eq!(a.name, b.name);
            assert_eq!(a.value, b.value);
            // MatchOp carries a compiled Regex (no PartialEq); compare the
            // discriminant shape via a match instead.
            let same_op = matches!(
                (&a.op, &b.op),
                (MatchOp::Eq, MatchOp::Eq)
                    | (MatchOp::Ne, MatchOp::Ne)
                    | (MatchOp::Re(_), MatchOp::Re(_))
                    | (MatchOp::Nre(_), MatchOp::Nre(_))
            );
            assert!(same_op, "matcher op changed across the wire");
        }
    }

    #[test]
    fn unknown_matcher_op_is_typed_error() {
        let bad = vec![pb::LabelMatcher {
            name: "k".to_string(),
            op: 99,
            value: "v".to_string(),
        }];
        assert_eq!(decode_matchers(bad), Err(CodecError::UnknownMatcherOp(99)));
    }

    #[test]
    fn accounting_round_trips() {
        let snap = QueryAccountingSnapshot {
            s3_requests: [3, 5, 7],
            s3_bytes: [11, 13, 17],
            // Carried (field 17, ADR-5171 decision 3), and a value no other
            // field of this snapshot holds, so a decoder that reads it from
            // another field or into another counter fails the equality below.
            s3_get_extra_requests: 29,
            cache_hits: 2,
            cache_misses: 4,
            cache_bytes: 8,
            late_served_bytes: 23,
            commit_record_cache_hits: 19,
            decompressed_bytes: 16,
            segments_opened: 32,
            segments_pruned: 64,
            series_matched: 128,
            bytes_reused: 256,
            // Non-zero on purpose: page bytes (ADR-0107 decision 4) and
            // opens-by-shape (ADR-0904 decision 5) are process-local counters
            // deliberately NOT carried on the wire proto, so they must decode
            // back as zero. `data_objects_touched` IS carried (field 16,
            // ADR-0996 decision 3) and round-trips like every other field.
            page_bytes_fetched: 900,
            page_bytes_decoded: 300,
            logs_whole_object_opens: 6,
            logs_ranged_opens: 9,
            data_objects_touched: 11,
            peak_intermediate_bytes: 512,
            // Not on the wire either: a worker's report decodes as interactive.
            access_intent: ravel_types::accounting::AccessIntent::BulkScan,
        };
        let round = decode_accounting(encode_accounting(&snap));
        assert_eq!(
            round.access_intent,
            ravel_types::accounting::AccessIntent::Interactive,
            "the access intent is process-local and not on the wire proto"
        );
        assert_eq!(
            round.page_bytes_fetched, 0,
            "decode-time page bytes are not on the wire proto"
        );
        assert_eq!(round.page_bytes_decoded, 0);
        assert_eq!(
            round.logs_whole_object_opens, 0,
            "opens-by-shape counters are not on the wire proto"
        );
        assert_eq!(round.logs_ranged_opens, 0);
        assert_eq!(
            round.data_objects_touched, 11,
            "the object-touch denominator round-trips on the wire (field 16, \
             ADR-0996 decision 3): shard-disjoint slice sets sum exactly"
        );
        assert_eq!(
            round.commit_record_cache_hits, 0,
            "the exact commit-record cache count is process-local and not on the wire proto"
        );
        assert_eq!(
            round.late_served_bytes, 0,
            "late-served bytes are process-local and not on the wire proto"
        );
        assert_eq!(
            round.s3_get_extra_requests(),
            29,
            "extra GET requests round-trip on the wire (field 17, ADR-5171 decision 3)"
        );
        assert_eq!(
            round.s3_requests(AccountedOp::Get),
            3,
            "the count of GET calls does not take the extra requests"
        );
        assert_eq!(round.total_s3_requests(), 3 + 5 + 7, "nor does the total");
        assert_eq!(
            round,
            QueryAccountingSnapshot {
                late_served_bytes: 0,
                page_bytes_fetched: 0,
                page_bytes_decoded: 0,
                logs_whole_object_opens: 0,
                logs_ranged_opens: 0,
                commit_record_cache_hits: 0,
                access_intent: ravel_types::accounting::AccessIntent::Interactive,
                ..snap
            },
            "every other field round-trips unchanged"
        );
    }

    /// `QueryAccountingSnapshot` as a build before field 17 declares it:
    /// fields 1 to 16 and nothing else. It stands in for an older worker's
    /// encoder and an older coordinator's decoder.
    #[derive(Clone, Copy, PartialEq, prost::Message)]
    struct AccountingBeforeField17 {
        #[prost(uint64, tag = "1")]
        s3_get_requests: u64,
        #[prost(uint64, tag = "2")]
        s3_list_requests: u64,
        #[prost(uint64, tag = "3")]
        s3_head_requests: u64,
        #[prost(uint64, tag = "4")]
        s3_get_bytes: u64,
        #[prost(uint64, tag = "5")]
        s3_list_bytes: u64,
        #[prost(uint64, tag = "6")]
        s3_head_bytes: u64,
        #[prost(uint64, tag = "7")]
        cache_hits: u64,
        #[prost(uint64, tag = "8")]
        cache_misses: u64,
        #[prost(uint64, tag = "9")]
        cache_bytes: u64,
        #[prost(uint64, tag = "10")]
        decompressed_bytes: u64,
        #[prost(uint64, tag = "11")]
        segments_opened: u64,
        #[prost(uint64, tag = "12")]
        segments_pruned: u64,
        #[prost(uint64, tag = "13")]
        series_matched: u64,
        #[prost(uint64, tag = "14")]
        bytes_reused: u64,
        #[prost(uint64, tag = "15")]
        peak_intermediate_bytes: u64,
        #[prost(uint64, tag = "16")]
        data_objects_touched: u64,
    }

    /// The wire message whose field `n` holds `c[n - 1]`, for fields 1 to 17.
    fn wire_accounting(c: [u64; 17]) -> pb::QueryAccountingSnapshot {
        pb::QueryAccountingSnapshot {
            s3_get_requests: c[0],
            s3_list_requests: c[1],
            s3_head_requests: c[2],
            s3_get_bytes: c[3],
            s3_list_bytes: c[4],
            s3_head_bytes: c[5],
            cache_hits: c[6],
            cache_misses: c[7],
            cache_bytes: c[8],
            decompressed_bytes: c[9],
            segments_opened: c[10],
            segments_pruned: c[11],
            series_matched: c[12],
            bytes_reused: c[13],
            peak_intermediate_bytes: c[14],
            data_objects_touched: c[15],
            s3_get_extra_requests: c[16],
        }
    }

    /// Fields 1 to 16 of [`wire_accounting`], as the older build declares them.
    fn before_field_17(c: [u64; 17]) -> AccountingBeforeField17 {
        AccountingBeforeField17 {
            s3_get_requests: c[0],
            s3_list_requests: c[1],
            s3_head_requests: c[2],
            s3_get_bytes: c[3],
            s3_list_bytes: c[4],
            s3_head_bytes: c[5],
            cache_hits: c[6],
            cache_misses: c[7],
            cache_bytes: c[8],
            decompressed_bytes: c[9],
            segments_opened: c[10],
            segments_pruned: c[11],
            series_matched: c[12],
            bytes_reused: c[13],
            peak_intermediate_bytes: c[14],
            data_objects_touched: c[15],
        }
    }

    /// The in-memory snapshot [`wire_accounting`] of the same counters decodes
    /// to, written out field by field rather than through `decode_accounting`.
    fn snapshot_of_wire(c: [u64; 17]) -> QueryAccountingSnapshot {
        QueryAccountingSnapshot {
            s3_requests: [c[0], c[1], c[2]],
            s3_bytes: [c[3], c[4], c[5]],
            cache_hits: c[6],
            cache_misses: c[7],
            cache_bytes: c[8],
            decompressed_bytes: c[9],
            segments_opened: c[10],
            segments_pruned: c[11],
            series_matched: c[12],
            bytes_reused: c[13],
            peak_intermediate_bytes: c[14],
            data_objects_touched: c[15],
            s3_get_extra_requests: c[16],
            ..QueryAccountingSnapshot::default()
        }
    }

    /// Field `n` holds the value `n` for fields 1 to 16, and field 17 holds
    /// `extra`.
    fn numbered(extra: u64) -> [u64; 17] {
        [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, extra]
    }

    /// Fields 1 to 16 of `numbered` as protobuf bytes, written out by hand:
    /// one varint tag (`field << 3`, wire type 0) and one varint value per
    /// field. Field 16's tag is 128, which takes the two bytes `0x80 0x01`.
    const FIELDS_1_TO_16: [u8; 33] = [
        0x08, 1, 0x10, 2, 0x18, 3, 0x20, 4, 0x28, 5, 0x30, 6, 0x38, 7, 0x40, 8, 0x48, 9, 0x50, 10,
        0x58, 11, 0x60, 12, 0x68, 13, 0x70, 14, 0x78, 15, 0x80, 0x01, 16,
    ];

    /// `FIELDS_1_TO_16` followed by field 17 holding `u64::MAX`: tag 136
    /// (`17 << 3`) as `0x88 0x01`, then the ten-byte varint of `u64::MAX`.
    fn fields_1_to_17_at_u64_max() -> Vec<u8> {
        let mut bytes = FIELDS_1_TO_16.to_vec();
        bytes.extend_from_slice(&[0x88, 0x01]);
        bytes.extend_from_slice(&[0xff; 9]);
        bytes.push(0x01);
        bytes
    }

    /// The extra GET requests survive encode, the wire bytes and decode, at
    /// `u64::MAX` too, and sit on the wire as field 17 (ADR-5171 decision 3).
    ///
    /// FLIP: write 0 for `s3_get_extra_requests` in `encode_accounting` and
    /// the case of 1 decodes to 0; in `decode_accounting`, add field 17 to
    /// `s3_requests[Get]` or read it into `cache_hits` and the snapshot
    /// equality fails.
    #[test]
    fn extra_get_requests_round_trip_through_the_wire_bytes() {
        use prost::Message;
        for extra in [0, 1, 29, u64::from(u32::MAX) + 1, u64::MAX - 1, u64::MAX] {
            let snap = snapshot_of_wire(numbered(extra));
            let bytes = encode_accounting(&snap).encode_to_vec();
            let decoded = pb::QueryAccountingSnapshot::decode(bytes.as_slice()).expect("decodes");
            let round = decode_accounting(decoded);
            assert_eq!(round.s3_get_extra_requests(), extra);
            assert_eq!(round, snap, "extra = {extra}");
        }

        let mut with_29 = FIELDS_1_TO_16.to_vec();
        with_29.extend_from_slice(&[0x88, 0x01, 29]);
        assert_eq!(
            encode_accounting(&snapshot_of_wire(numbered(29))).encode_to_vec(),
            with_29,
            "field 17, one varint"
        );
        assert_eq!(
            encode_accounting(&snapshot_of_wire(numbered(u64::MAX))).encode_to_vec(),
            fields_1_to_17_at_u64_max()
        );
    }

    /// A message with no field 17 decodes to 0 extra requests and every other
    /// counter unchanged, whichever way the message was built: the generated
    /// type with the field at its default, raw bytes that hold fields 1 to 16
    /// only, and the bytes a build before the field encodes.
    #[test]
    fn a_snapshot_without_field_17_decodes_to_zero_extra_requests() {
        use prost::Message;
        let want = QueryAccountingSnapshot {
            s3_requests: [1, 2, 3],
            s3_bytes: [4, 5, 6],
            s3_get_extra_requests: 0,
            cache_hits: 7,
            cache_misses: 8,
            cache_bytes: 9,
            decompressed_bytes: 10,
            segments_opened: 11,
            segments_pruned: 12,
            series_matched: 13,
            bytes_reused: 14,
            peak_intermediate_bytes: 15,
            data_objects_touched: 16,
            ..QueryAccountingSnapshot::default()
        };

        let defaulted = pb::QueryAccountingSnapshot {
            s3_get_requests: 1,
            s3_list_requests: 2,
            s3_head_requests: 3,
            s3_get_bytes: 4,
            s3_list_bytes: 5,
            s3_head_bytes: 6,
            cache_hits: 7,
            cache_misses: 8,
            cache_bytes: 9,
            decompressed_bytes: 10,
            segments_opened: 11,
            segments_pruned: 12,
            series_matched: 13,
            bytes_reused: 14,
            peak_intermediate_bytes: 15,
            data_objects_touched: 16,
            ..pb::QueryAccountingSnapshot::default()
        };
        assert_eq!(decode_accounting(defaulted), want);

        let raw = pb::QueryAccountingSnapshot::decode(FIELDS_1_TO_16.as_slice())
            .expect("fields 1 to 16 decode");
        assert_eq!(raw, defaulted);
        assert_eq!(decode_accounting(raw), want);

        let older_bytes = before_field_17(numbered(0)).encode_to_vec();
        assert_eq!(
            older_bytes, FIELDS_1_TO_16,
            "an older encoder writes exactly the hand-written bytes"
        );
        let from_older =
            pb::QueryAccountingSnapshot::decode(older_bytes.as_slice()).expect("decodes");
        assert_eq!(decode_accounting(from_older), want);
    }

    /// A decoder that does not know field 17 reads this build's message
    /// without error and with fields 1 to 16 unchanged (ADR-5171 decision 3).
    #[test]
    fn a_decoder_without_field_17_reads_this_builds_message() {
        use prost::Message;
        for extra in [29, u64::MAX] {
            let bytes = encode_accounting(&snapshot_of_wire(numbered(extra))).encode_to_vec();
            assert!(
                bytes.len() > FIELDS_1_TO_16.len(),
                "field 17 is on the wire"
            );
            assert_eq!(bytes[..FIELDS_1_TO_16.len()], FIELDS_1_TO_16);
            let older = AccountingBeforeField17::decode(bytes.as_slice())
                .expect("an older decoder skips field 17");
            assert_eq!(older, before_field_17(numbered(0)), "extra = {extra}");
        }
    }

    /// A message cut inside field 17 is a decode error, not a smaller count:
    /// each cut that leaves part of the field's tag or value fails, and the cut
    /// that removes the field whole decodes to 0 extra requests.
    #[test]
    fn a_message_truncated_inside_field_17_is_a_decode_error() {
        use prost::Message;
        let bytes = fields_1_to_17_at_u64_max();
        assert_eq!(bytes.len(), FIELDS_1_TO_16.len() + 12);
        for kept in FIELDS_1_TO_16.len() + 1..bytes.len() {
            assert!(
                pb::QueryAccountingSnapshot::decode(&bytes[..kept]).is_err(),
                "{kept} bytes kept"
            );
        }
        let whole = pb::QueryAccountingSnapshot::decode(bytes.as_slice()).expect("decodes");
        assert_eq!(decode_accounting(whole).s3_get_extra_requests(), u64::MAX);
        let without = pb::QueryAccountingSnapshot::decode(&bytes[..FIELDS_1_TO_16.len()])
            .expect("fields 1 to 16 decode");
        assert_eq!(
            decode_accounting(without),
            snapshot_of_wire(numbered(0)),
            "the field removed whole reads as 0 extra requests"
        );
    }

    /// Counters biased to the values a varint codec gets wrong.
    fn arb_counter() -> impl Strategy<Value = u64> {
        prop_oneof![
            Just(0u64),
            Just(1u64),
            Just(u64::MAX),
            any::<u64>(),
            0u64..=300,
        ]
    }

    proptest! {
        /// For arbitrary counters in fields 1 to 17: each wire field decodes
        /// into its own counter, encode after decode gives back the same
        /// message through bytes, a decoder without field 17 reads fields 1 to
        /// 16 of those bytes, and what an encoder without field 17 writes
        /// decodes here to the same counters with 0 extra requests.
        #[test]
        fn accounting_round_trips_with_and_without_field_17(
            c in prop::array::uniform17(arb_counter()),
        ) {
            use prost::Message;
            let wire = wire_accounting(c);
            let snap = decode_accounting(wire);
            prop_assert_eq!(snap, snapshot_of_wire(c));
            prop_assert_eq!(snap.s3_get_extra_requests(), c[16]);
            prop_assert_eq!(snap.s3_requests(AccountedOp::Get), c[0]);

            let bytes = encode_accounting(&snap).encode_to_vec();
            let back = pb::QueryAccountingSnapshot::decode(bytes.as_slice());
            prop_assert_eq!(back, Ok(wire));

            let older = AccountingBeforeField17::decode(bytes.as_slice());
            prop_assert_eq!(older, Ok(before_field_17(c)));

            let older_bytes = before_field_17(c).encode_to_vec();
            let from_older = pb::QueryAccountingSnapshot::decode(older_bytes.as_slice());
            prop_assert_eq!(
                from_older.map(decode_accounting),
                Ok(QueryAccountingSnapshot {
                    s3_get_extra_requests: 0,
                    ..snap
                })
            );
        }

        /// Truncated and bit-flipped accounting bytes either fail to decode or
        /// decode to a message that `decode_accounting` and `encode_accounting`
        /// carry unchanged. Neither panics.
        #[test]
        fn truncated_or_corrupt_accounting_bytes_decode_or_fail_typed(
            c in prop::array::uniform17(arb_counter()),
            cut in any::<prop::sample::Index>(),
            flip in prop::option::of((any::<prop::sample::Index>(), 1u8..=255)),
        ) {
            use prost::Message;
            let mut bytes = wire_accounting(c).encode_to_vec();
            if let Some((at, mask)) = flip
                && !bytes.is_empty()
            {
                let at = at.index(bytes.len());
                bytes[at] ^= mask;
            }
            bytes.truncate(cut.index(bytes.len() + 1));
            if let Ok(decoded) = pb::QueryAccountingSnapshot::decode(bytes.as_slice()) {
                prop_assert_eq!(encode_accounting(&decode_accounting(decoded)), decoded);
            }
        }
    }

    #[test]
    fn segment_identity_content_hash_round_trips_and_rejects_bad_length() {
        use ravel_catalog::SegmentLevel;
        use uuid::Uuid;
        let seg = SegmentRef {
            data_object_key: "k".to_string(),
            object_size: 42,
            min_event_ts_ns: 0,
            max_event_ts_ns: 0,
            ingest_hour_bucket: 3,
            sample_count: 0,
            series_count: 0,
            shard: 7,
            content_hash: [5u8; 32],
            writer_id: Uuid::from_u128(1),
            writer_epoch: 2,
            writer_seq: 3,
            created_unix_ns: 0,
            level: SegmentLevel::L1 {
                input_set_hash: [6u8; 32],
                part_index: 4,
            },
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        let identity = encode_segment_identity(&seg);
        assert_eq!(identity.level, 1);
        assert_eq!(identity.shard, 7);
        assert_eq!(identity.part_index, 4);
        assert_eq!(
            identity.segment_format_version,
            u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            "the shipped identity names the real RSEG version, not a hardcoded 0"
        );
        assert_eq!(identity_content_hash(&identity).expect("hash"), [5u8; 32]);

        let mut bad = identity;
        bad.content_hash = vec![0u8; 31];
        assert_eq!(
            identity_content_hash(&bad),
            Err(CodecError::BadContentHash { got: 31 })
        );
    }

    /// The identity names each segment's own version, for every version in the
    /// reader's window, not one version for all of them.
    #[test]
    fn segment_identity_names_each_segments_own_version() {
        use ravel_catalog::SegmentLevel;
        use uuid::Uuid;
        for version in ravel_segment::SegmentVersion::WINDOW {
            let seg = SegmentRef {
                data_object_key: "k".to_string(),
                object_size: 1,
                min_event_ts_ns: 0,
                max_event_ts_ns: 0,
                ingest_hour_bucket: 1,
                sample_count: 0,
                series_count: 0,
                shard: 0,
                content_hash: [1u8; 32],
                writer_id: Uuid::from_u128(1),
                writer_epoch: 1,
                writer_seq: 1,
                created_unix_ns: 0,
                level: SegmentLevel::L0,
                segment_format_version: u32::from(version.number()),
                declared_column_stats: Default::default(),
            };
            assert_eq!(
                encode_segment_identity(&seg).segment_format_version,
                u32::from(version.number())
            );
        }
    }

    fn sample_claims() -> FragmentClaims {
        FragmentClaims {
            capability_version: CAPABILITY_VERSION,
            tenant_hash: [7u8; 16],
            signal: signal_to_u32(Signal::Metrics),
            query_id: [9u8; 16],
            expires_unix_ns: 1_700_000_000_000_000_000,
        }
    }

    /// A minted capability decodes back to the exact claims it was minted from,
    /// and its MAC recomputes to the presented MAC under the mint key. This is
    /// the accept path: same key, same claims, MAC matches.
    #[test]
    fn capability_mints_and_decodes_round_trip() {
        let key = [3u8; 32];
        let claims = sample_claims();
        let cap = mint_capability(&key, &claims);
        assert_eq!(cap.len(), CAPABILITY_LEN);
        let (decoded, mac) = decode_capability(&cap).expect("decode");
        assert_eq!(
            decoded, claims,
            "claims survive the round trip byte-for-byte"
        );
        assert_eq!(
            capability_mac(&key, &decoded),
            mac,
            "the MAC recomputes to the presented MAC under the mint key"
        );
    }

    /// A capability minted under one key does NOT verify under another: the
    /// recomputed MAC differs, so a holder of a wrong key cannot forge authority.
    #[test]
    fn capability_mac_differs_under_a_different_key() {
        let claims = sample_claims();
        let cap = mint_capability(&[1u8; 32], &claims);
        let (decoded, presented) = decode_capability(&cap).expect("decode");
        assert_ne!(
            capability_mac(&[2u8; 32], &decoded),
            presented,
            "a different key recomputes a different MAC"
        );
    }

    /// A single flipped bit anywhere in the capability (claims region or MAC
    /// region) breaks verification: either the claims decode to a different set
    /// whose MAC no longer matches, or the MAC bytes themselves no longer match
    /// the claims' recomputed MAC.
    #[test]
    fn capability_tamper_is_detected_at_every_byte() {
        let key = [5u8; 32];
        let claims = sample_claims();
        let cap = mint_capability(&key, &claims);
        for i in 0..cap.len() {
            let mut bad = cap.clone();
            bad[i] ^= 0x01;
            let (decoded, presented) = decode_capability(&bad).expect("still CAPABILITY_LEN bytes");
            assert_ne!(
                capability_mac(&key, &decoded),
                presented,
                "a flipped bit at offset {i} must break the MAC"
            );
        }
    }

    /// A capability of any length other than [`CAPABILITY_LEN`] is a typed
    /// error, never a truncated or zero-padded claim set.
    #[test]
    fn capability_wrong_length_is_typed_error() {
        assert_eq!(
            decode_capability(&[]),
            Err(CodecError::BadCapabilityLength { got: 0 })
        );
        assert_eq!(
            decode_capability(&[0u8; CAPABILITY_LEN - 1]),
            Err(CodecError::BadCapabilityLength {
                got: CAPABILITY_LEN - 1
            })
        );
        assert_eq!(
            decode_capability(&[0u8; CAPABILITY_LEN + 1]),
            Err(CodecError::BadCapabilityLength {
                got: CAPABILITY_LEN + 1
            })
        );
    }

    #[test]
    fn unknown_status_code_is_typed_error() {
        assert_eq!(
            decode_status_code(-1),
            Err(CodecError::UnknownStatusCode(-1))
        );
    }

    /// A full RLOG record with every attribute-value kind (including a nested
    /// list and map), a NaN-payload `f64` attribute, and present trace/span ids
    /// round-trips byte-for-byte. The `f64` crosses as its bit pattern, so the
    /// NaN payload survives -- the same discipline the scalar path applies.
    #[test]
    fn log_record_round_trips_including_nested_and_nan_attrs() {
        let nan = f64::from_bits(0x7ff8_0000_dead_beef);
        let record = LogRecord {
            stream_id: LogStreamId([3u8; 16]),
            stream_attrs: vec![1, 2, 3, 4, 5],
            ts_ns: -42,
            observed_ts_ns: i64::MAX,
            severity_num: 17,
            severity_text: "WARN".to_string(),
            body: "something happened".to_string(),
            trace_id: Some([9u8; 16]),
            span_id: Some([7u8; 8]),
            flags: 0xdead_beef,
            attrs: vec![
                ("s".to_string(), AttrValue::Str("v".to_string())),
                ("i".to_string(), AttrValue::I64(-7)),
                ("f".to_string(), AttrValue::F64(nan)),
                ("b".to_string(), AttrValue::Bool(true)),
                ("raw".to_string(), AttrValue::Bytes(vec![0, 255, 1])),
                (
                    "list".to_string(),
                    AttrValue::List(vec![AttrValue::I64(1), AttrValue::Str("x".to_string())]),
                ),
                (
                    "map".to_string(),
                    AttrValue::Map(vec![("k".to_string(), AttrValue::F64(-0.0))]),
                ),
            ],
        };
        let decoded = decode_log_record(encode_log_record(&record)).expect("decode");
        assert_eq!(decoded.stream_id, record.stream_id);
        assert_eq!(decoded.stream_attrs, record.stream_attrs);
        assert_eq!(decoded.ts_ns, record.ts_ns);
        assert_eq!(decoded.observed_ts_ns, record.observed_ts_ns);
        assert_eq!(decoded.severity_num, record.severity_num);
        assert_eq!(decoded.severity_text, record.severity_text);
        assert_eq!(decoded.body, record.body);
        assert_eq!(decoded.trace_id, record.trace_id);
        assert_eq!(decoded.span_id, record.span_id);
        assert_eq!(decoded.flags, record.flags);
        // Structural equality would treat NaN != NaN, so check the f64 attr by
        // bit pattern explicitly, then the rest structurally.
        let got_f = decoded
            .attrs
            .iter()
            .find(|(k, _)| k == "f")
            .expect("f attr");
        let want_f = record.attrs.iter().find(|(k, _)| k == "f").expect("f attr");
        match (&got_f.1, &want_f.1) {
            (AttrValue::F64(a), AttrValue::F64(b)) => assert_eq!(a.to_bits(), b.to_bits()),
            _ => panic!("f attr is not F64"),
        }
        // The map's -0.0 likewise survives by bit pattern.
        match &decoded
            .attrs
            .iter()
            .find(|(k, _)| k == "map")
            .expect("map")
            .1
        {
            AttrValue::Map(entries) => match &entries[0].1 {
                AttrValue::F64(v) => assert_eq!(v.to_bits(), (-0.0f64).to_bits()),
                _ => panic!("map value not F64"),
            },
            _ => panic!("map attr not a Map"),
        }
    }

    /// An absent trace/span id is the empty byte string; a present one is its
    /// fixed width. A record with neither round-trips to `None`, and a present
    /// all-zero id (16/8 bytes) round-trips to `Some`, distinct from absent.
    #[test]
    fn log_record_optional_ids_round_trip() {
        let none = LogRecord {
            stream_id: LogStreamId([0u8; 16]),
            stream_attrs: Vec::new(),
            ts_ns: 0,
            observed_ts_ns: 0,
            severity_num: 0,
            severity_text: String::new(),
            body: String::new(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        };
        let decoded = decode_log_record(encode_log_record(&none)).expect("decode");
        assert_eq!(decoded.trace_id, None);
        assert_eq!(decoded.span_id, None);

        let zero_ids = LogRecord {
            trace_id: Some([0u8; 16]),
            span_id: Some([0u8; 8]),
            ..none
        };
        let decoded = decode_log_record(encode_log_record(&zero_ids)).expect("decode");
        assert_eq!(decoded.trace_id, Some([0u8; 16]));
        assert_eq!(decoded.span_id, Some([0u8; 8]));
    }

    #[test]
    fn log_record_bad_lengths_and_missing_value_are_typed_errors() {
        let base = pb::LogRecordFrame {
            stream_id: vec![0u8; 16],
            stream_attrs: Vec::new(),
            ts_ns: 0,
            observed_ts_ns: 0,
            severity_num: 0,
            severity_text: String::new(),
            body: String::new(),
            trace_id: Vec::new(),
            span_id: Vec::new(),
            flags: 0,
            attrs: Vec::new(),
        };

        let bad_stream = pb::LogRecordFrame {
            stream_id: vec![0u8; 15],
            ..base.clone()
        };
        assert!(matches!(
            decode_log_record(bad_stream),
            Err(CodecError::BadStreamId { got: 15 })
        ));

        let bad_trace = pb::LogRecordFrame {
            trace_id: vec![0u8; 8],
            ..base.clone()
        };
        assert!(matches!(
            decode_log_record(bad_trace),
            Err(CodecError::BadTraceId { got: 8 })
        ));

        let bad_span = pb::LogRecordFrame {
            span_id: vec![0u8; 7],
            ..base.clone()
        };
        assert!(matches!(
            decode_log_record(bad_span),
            Err(CodecError::BadSpanId { got: 7 })
        ));

        let bad_sev = pb::LogRecordFrame {
            severity_num: 256,
            ..base.clone()
        };
        assert!(matches!(
            decode_log_record(bad_sev),
            Err(CodecError::SeverityOutOfRange { got: 256 })
        ));

        let missing_value = pb::LogRecordFrame {
            attrs: vec![pb::LogAttr {
                key: "k".to_string(),
                value: None,
            }],
            ..base
        };
        assert!(matches!(
            decode_log_record(missing_value),
            Err(CodecError::MissingAttrValue)
        ));
    }

    fn span_row(
        parent: Option<[u8; 8]>,
        status_code: StatusCode,
        status_message: Option<String>,
        service_name: Option<String>,
        attrs: Vec<(&str, &str)>,
    ) -> SpanRow {
        SpanRow {
            record: SpanRecord {
                trace_id: [3u8; 16],
                span_id: [7u8; 8],
                parent_span_id: parent,
                name: "GET /api".to_string(),
                start_ts_ns: -42,
                end_ts_ns: i64::MAX,
                status_code,
                status_message,
                attrs: attrs
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            },
            service_name,
        }
    }

    /// A full span with a present parent, an error status with a message, a
    /// lifted `service_name`, and a merged `attrs` map round-trips field for
    /// field. Span attribute values are plain strings, so there is no bit
    /// pattern to preserve, only exact byte equality.
    #[test]
    fn span_frame_round_trips_field_for_field() {
        let row = span_row(
            Some([9u8; 8]),
            StatusCode::Error,
            Some("boom".to_string()),
            Some("checkout".to_string()),
            vec![("service.name", "checkout"), ("http.method", "GET")],
        );
        let decoded = decode_span_frame(encode_span_frame(&row)).expect("decode");
        assert_eq!(decoded.record, row.record, "span record round-trips");
        assert_eq!(decoded.service_name, row.service_name);
    }

    /// The `status_message` and `service_name` proto3 `optional`s keep `None`
    /// distinct from `Some("")`, and an absent parent (`None`, a root span)
    /// distinct from a present all-zero id. A naive plain-`string` encoding would
    /// collapse `Some("")` to `None`; a naive non-optional parent would turn a
    /// root span into a zero-parent span.
    #[test]
    fn span_frame_distinguishes_none_from_empty_and_absent_parent() {
        // None everywhere, root span.
        let none = span_row(None, StatusCode::Unset, None, None, vec![]);
        let d = decode_span_frame(encode_span_frame(&none)).expect("decode");
        assert_eq!(d.record.parent_span_id, None);
        assert_eq!(d.record.status_message, None);
        assert_eq!(d.service_name, None);

        // Some("") everywhere, present all-zero parent -- all distinct from None.
        let empties = span_row(
            Some([0u8; 8]),
            StatusCode::Ok,
            Some(String::new()),
            Some(String::new()),
            vec![],
        );
        let d = decode_span_frame(encode_span_frame(&empties)).expect("decode");
        assert_eq!(d.record.parent_span_id, Some([0u8; 8]));
        assert_eq!(d.record.status_message, Some(String::new()));
        assert_eq!(d.service_name, Some(String::new()));
    }

    #[test]
    fn span_frame_bad_lengths_and_status_are_typed_errors() {
        let good = encode_span_frame(&span_row(None, StatusCode::Unset, None, None, vec![]));

        let bad_trace = pb::SpanFrame {
            trace_id: vec![0u8; 15],
            ..good.clone()
        };
        assert!(matches!(
            decode_span_frame(bad_trace),
            Err(CodecError::BadSpanTraceId { got: 15 })
        ));

        let bad_span = pb::SpanFrame {
            span_id: vec![0u8; 7],
            ..good.clone()
        };
        assert!(matches!(
            decode_span_frame(bad_span),
            Err(CodecError::BadSpanSpanId { got: 7 })
        ));

        let bad_parent = pb::SpanFrame {
            parent_span_id: vec![0u8; 4],
            ..good.clone()
        };
        assert!(matches!(
            decode_span_frame(bad_parent),
            Err(CodecError::BadSpanParentId { got: 4 })
        ));

        let bad_status = pb::SpanFrame {
            status_code: 3,
            ..good
        };
        assert!(matches!(
            decode_span_frame(bad_status),
            Err(CodecError::UnknownSpanStatusCode { got: 3 })
        ));
    }

    #[test]
    fn erasure_predicates_round_trip() {
        // The worker must apply the identical exclusion the local path would,
        // so every predicate's matchers and window bounds must survive the
        // wire. A windowed and a windowless predicate together.
        let predicates = vec![
            ErasurePredicate::new(
                vec![
                    ("__name__".to_string(), "http_requests".to_string()),
                    ("tenant".to_string(), "acme".to_string()),
                ],
                1_000,
                2_000,
            ),
            ErasurePredicate::windowless(vec![("__name__".to_string(), "secret".to_string())]),
        ];
        let decoded = decode_erasure(encode_erasure(&predicates));
        assert_eq!(decoded.len(), predicates.len());
        for (a, b) in decoded.iter().zip(predicates.iter()) {
            assert_eq!(a.matchers(), b.matchers(), "erasure matchers changed");
            assert_eq!(
                a.window_start_ns(),
                b.window_start_ns(),
                "erasure window start changed"
            );
            assert_eq!(
                a.window_end_ns(),
                b.window_end_ns(),
                "erasure window end changed"
            );
        }
    }
}

/// Issue #1687: what the per-slice wire-byte cap is for a given coordinator
/// configuration, which is the same fixed ceiling for all of them. The decoder
/// that enforces it, and its refusal path, are covered by
/// `super::slice_cap_tests` beside the decoder itself.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod slice_cap_tests {
    use super::*;
    use crate::config::ByteLimit;

    /// One series frame carrying `samples` samples whose `ts_delta` is
    /// `delta`, so a sample count and a delta together pick a wire size: a
    /// `delta` of 1 costs [`WIRE_BYTES_PER_SAMPLE_NARROWEST`] per sample and
    /// `i64::MIN` (zig-zag `u64::MAX`) costs
    /// [`WIRE_BYTES_PER_SAMPLE_WIDEST`].
    fn series_frame_with_delta(id: u8, samples: usize, delta: i64) -> pb::FetchResponse {
        pb::FetchResponse {
            frame: Some(pb::fetch_response::Frame::Series(pb::SeriesFrame {
                temporality: pb::Temporality::Cumulative as i32,
                series_id: vec![id; 16],
                labels: vec![pb::Label {
                    name: "__name__".to_string(),
                    value: "x".to_string(),
                }],
                runs: vec![pb::Run {
                    ts_delta: vec![delta; samples],
                    value_bits: vec![1u64; samples],
                    ..Default::default()
                }],
            })),
        }
    }

    /// One series frame at the narrowest per-sample shape.
    fn series_frame(id: u8, samples: usize) -> pb::FetchResponse {
        series_frame_with_delta(id, samples, 1)
    }

    /// The ceiling applies to a coordinator that configured no byte budget at
    /// all, which is every stock deployment: both `EngineConfig::default` and
    /// the server's shipped query defaults resolve `max_bytes_scanned` to an
    /// explicit `ByteLimit::Unlimited`
    /// (`services/ravel-server/src/config.rs::shipped_query_defaults`), so the
    /// `Unlimited` arm is the one a stock process takes. Written against an
    /// explicitly constructed `Unlimited` rather than `EngineConfig::default()`
    /// for exactly that reason: an implementation that only capped an absent
    /// setting would leave a stock coordinator uncapped.
    #[test]
    fn absolute_byte_cap_applies_when_max_bytes_scanned_is_unlimited() {
        let config = EngineConfig {
            max_bytes_scanned: ByteLimit::Unlimited,
            ..EngineConfig::default()
        };
        assert_eq!(slice_byte_cap(&config), MAX_SLICE_RESPONSE_BYTES);
        assert_eq!(MAX_SLICE_RESPONSE_BYTES, 230_331_648);

        // The shipped default is that same `Unlimited`, so the stock path and
        // the explicit one resolve identically.
        assert_eq!(
            EngineConfig::default().max_bytes_scanned,
            ByteLimit::Unlimited
        );
        assert_eq!(
            slice_byte_cap(&EngineConfig::default()),
            MAX_SLICE_RESPONSE_BYTES
        );
    }

    /// `max_bytes_scanned` is a STORE-byte budget and the per-slice cap is a
    /// WIRE-byte ceiling. They count different things, so the ceiling is fixed
    /// and a configured budget below it does not become the wire cap.
    ///
    /// Since #1725 a coordinator sends the query's whole `max_bytes_scanned` to
    /// every slice as that slice's own store-byte budget, so a slice may
    /// legitimately scan B compressed store bytes; its response frames are
    /// uncompressed and cost at least 9 wire bytes per scalar sample, so a
    /// wire cap of B refuses a slice that stayed inside the budget its operator
    /// configured, quoting a figure nobody set.
    ///
    /// Two wrong implementations are ruled out, each by a different assertion:
    ///
    /// * The coupling left in place (`Bounded(max) => max.min(CEILING)`): the
    ///   budget below is under the ceiling, so the cap assertions fail. An
    ///   `Unlimited` config could not tell the two spellings apart, which is
    ///   why this test configures a `Bounded` one.
    /// * The cap removed rather than fixed (`slice_byte_cap` returning
    ///   `u64::MAX`): the equality against the ceiling fails, and so does the
    ///   refusal at the end, which drives a real frame across the real
    ///   constant.
    #[test]
    fn a_configured_store_byte_budget_does_not_lower_the_wire_ceiling() {
        use prost::Message;

        /// A store-byte budget an operator might plausibly set, well under the
        /// wire ceiling: exactly the case the coupling broke.
        const STORE_BUDGET: u64 = 1024 * 1024;
        const { assert!(STORE_BUDGET < MAX_SLICE_RESPONSE_BYTES) };

        let config = EngineConfig {
            max_bytes_scanned: ByteLimit::Bounded(STORE_BUDGET),
            ..EngineConfig::default()
        };
        assert_eq!(slice_byte_cap(&config), MAX_SLICE_RESPONSE_BYTES);
        assert_eq!(MAX_SLICE_RESPONSE_BYTES, 230_331_648);
        assert_eq!(
            crate::distrib::SliceStreamDecoder::new(&config).byte_cap(),
            MAX_SLICE_RESPONSE_BYTES,
            "the decoder built from that config enforces the ceiling, not the budget"
        );

        // A slice whose frames carry more wire bytes than that store budget is
        // accepted, which is the behaviour the coupling removed.
        let mut decoder = crate::distrib::SliceStreamDecoder::new(&config);
        decoder
            .push(series_frame(0, 200_000))
            .expect("a slice past the store-byte budget in WIRE bytes is not a wire-cap breach");
        assert!(
            decoder.bytes_consumed() > STORE_BUDGET,
            "the frame was meant to outweigh the store budget on the wire, got {}",
            decoder.bytes_consumed()
        );

        // The ceiling itself still refuses, at its real value. One frame is
        // enough: `push` measures before it decodes, so nothing this large is
        // ever held decoded.
        //
        // One sample past what the ceiling's own widest-sample figure admits,
        // so the frame crosses by that sample plus its framing; the assertion
        // below pins that rather than trusting the arithmetic.
        let mut decoder = crate::distrib::SliceStreamDecoder::new(&config);
        let over_by_one_sample =
            (MAX_SLICE_RESPONSE_BYTES / WIRE_BYTES_PER_SAMPLE_WIDEST + 1) as usize;
        let huge = series_frame_with_delta(1, over_by_one_sample, i64::MIN);
        assert!(
            huge.encoded_len() as u64 > MAX_SLICE_RESPONSE_BYTES,
            "the frame must actually cross the ceiling, it encodes to {}",
            huge.encoded_len()
        );
        let err = decoder
            .push(huge)
            .expect_err("a frame past the ceiling is refused");
        match crate::distrib::cap_refusal_error(&err) {
            Some(crate::QueryError::TooManySliceBytes { bytes, max }) => {
                assert_eq!(max, MAX_SLICE_RESPONSE_BYTES);
                assert!(
                    bytes > MAX_SLICE_RESPONSE_BYTES,
                    "the refusal names the bytes it consumed ({bytes})"
                );
            }
            other => panic!("expected a TooManySliceBytes refusal, got {other:?}"),
        }
        assert_eq!(decoder.frames_consumed(), 1);
    }

    /// A configured budget above the ceiling does NOT raise it either. The
    /// ceiling is fixed in both directions: letting a generous
    /// `max_bytes_scanned` raise the per-slice wire cap would make it the way
    /// to reopen the hole this cap closes.
    #[test]
    fn a_configured_budget_above_the_ceiling_does_not_raise_it() {
        let config = EngineConfig {
            max_bytes_scanned: ByteLimit::Bounded(1u64 << 30),
            ..EngineConfig::default()
        };
        const { assert!(1u64 << 30 > MAX_SLICE_RESPONSE_BYTES) };
        assert_eq!(slice_byte_cap(&config), MAX_SLICE_RESPONSE_BYTES);
    }

    /// The fan-out figures docs/guides/distributed-query.md quotes, pinned
    /// against the constants they are computed from.
    ///
    /// A local fan-out's in-flight decoder count is a PRODUCT, not
    /// `max_parallel_slices` alone: the distributed fetch runs inside the
    /// engine's per-selector `buffer_unordered(promql_fetch_fanout)`
    /// (`engine.rs`, `fetch_samples_and_histograms_maybe_distributed` called
    /// from the plan fan-out), and each admitted selector then runs its own
    /// `buffer_unordered(max_parallel_slices)` over its slices
    /// (`distrib::DistribFetcher::fetch`). The federated path is bounded by
    /// neither: `Federation::fetch` spawns one task per configured cluster.
    #[test]
    fn the_documented_fan_out_worst_case_matches_the_constants() {
        use super::super::partition::DEFAULT_MAX_PARALLEL_SLICES;
        use crate::config::DEFAULT_FETCH_CONCURRENCY;

        assert_eq!(DEFAULT_MAX_PARALLEL_SLICES, 8);
        assert_eq!(
            EngineConfig::default().promql_fetch_fanout(),
            DEFAULT_FETCH_CONCURRENCY,
            "the per-selector fan-out defaults to the fetch concurrency"
        );
        assert_eq!(DEFAULT_FETCH_CONCURRENCY, 8);

        let decoders = DEFAULT_FETCH_CONCURRENCY as u64 * DEFAULT_MAX_PARALLEL_SLICES as u64;
        assert_eq!(decoders, 64);
        assert_eq!(
            decoders * MAX_SLICE_RESPONSE_BYTES,
            14_741_225_472,
            "the local fan-out worst case the guide quotes"
        );
    }

    /// The frame cap is not redundant with the byte cap: an empty frame is 2
    /// wire bytes, so the byte ceiling alone would admit far more frames than
    /// the frame cap does.
    #[test]
    fn the_byte_ceiling_alone_does_not_bound_a_frame_count() {
        use prost::Message;

        let empty = pb::FetchResponse {
            frame: Some(pb::fetch_response::Frame::Series(pb::SeriesFrame::default())),
        };
        assert_eq!(empty.encoded_len(), 2);
        assert_eq!(MAX_SLICE_RESPONSE_BYTES / 2, 115_165_824);
        assert!(MAX_SLICE_RESPONSE_BYTES / 2 > MAX_SLICE_RESPONSE_FRAMES as u64);
    }

    /// The ceiling admits a slice the deployment's own sample budget permits,
    /// and it admits it BECAUSE it is derived from that budget rather than
    /// chosen to sit above today's value of it.
    ///
    /// A worker may return [`DEFAULT_MAX_SAMPLES`] samples in one slice: the
    /// federation path enforces exactly that before returning
    /// (`distrib::service::QueryFragmentService::resolve_scope_count_refusal`),
    /// and the intra-cluster path bounds one slice's response by nothing
    /// smaller. A wire ceiling under that refuses queries the operator's own
    /// configuration allows.
    ///
    /// Two wrong implementations are ruled out:
    ///
    /// * The ceiling raised but still a literal. The equality against the
    ///   derivation fails for any literal that is not that product, and the
    ///   `>=` against the budget fails the next time `DEFAULT_MAX_SAMPLES`
    ///   rises without it. "A slice at today's budget is accepted" alone would
    ///   pass against both.
    /// * The ceiling derived but never enforced (`push` not comparing, or
    ///   comparing against `u64::MAX`). The refusal at the end drives a frame
    ///   past the real constant through a real decoder and reads the rendered
    ///   422, so a cap that stopped refusing fails here even though every
    ///   acceptance assertion above it still passes.
    #[test]
    fn the_wire_ceiling_admits_a_slice_at_the_sample_budget() {
        use crate::http::QueryErrorResponse;
        use prost::Message;

        // The per-sample and per-frame figures the derivation rests on, each
        // measured against a real encoding rather than restated.
        //
        // The per-sample figures are pinned as MARGINAL cost, doubling the
        // sample count and differencing: a packed column carries a
        // length-delimiter varint that widens with its own payload, so the
        // framing around the columns is not constant across sizes and only the
        // marginal rate is. `WIRE_BYTES_PER_FRAME` is that framing at one
        // pinned shape, which is why the ceiling spends it as headroom rather
        // than as an exact accounting.
        let narrow = series_frame_with_delta(0, 4096, 1);
        assert_eq!(
            narrow.encoded_len() as u64,
            4096 * WIRE_BYTES_PER_SAMPLE_NARROWEST + WIRE_BYTES_PER_FRAME,
            "the same shape `a_stock_config_decodes_under_the_absolute_byte_cap` pins"
        );
        assert_eq!(
            series_frame_with_delta(0, 8192, 1).encoded_len() - narrow.encoded_len(),
            4096 * WIRE_BYTES_PER_SAMPLE_NARROWEST as usize
        );
        let widest = series_frame_with_delta(0, 4096, i64::MIN);
        assert_eq!(
            series_frame_with_delta(0, 8192, i64::MIN).encoded_len() - widest.encoded_len(),
            4096 * WIRE_BYTES_PER_SAMPLE_WIDEST as usize,
            "i64::MIN zig-zags to u64::MAX, the widest a sint64 varint gets"
        );

        // The ceiling IS the derivation, not a literal that happens to clear
        // it today.
        assert_eq!(
            MAX_SLICE_RESPONSE_BYTES,
            DEFAULT_MAX_SAMPLES as u64 * WIRE_BYTES_PER_SAMPLE_WIDEST
                + MAX_SLICE_RESPONSE_FRAMES as u64 * WIRE_BYTES_PER_FRAME
        );
        assert!(
            MAX_SLICE_RESPONSE_BYTES >= DEFAULT_MAX_SAMPLES as u64 * WIRE_BYTES_PER_SAMPLE_WIDEST,
            "a slice at the sample budget must fit at any per-sample width"
        );

        // And a real decoder at the real cap accepts one. A tenth of the
        // budget per frame, ten frames: exactly the sample budget, every
        // sample at the widest shape, measured as encoded rather than
        // extrapolated.
        const FRAMES: usize = 10;
        let per_frame = DEFAULT_MAX_SAMPLES / FRAMES;
        assert_eq!(per_frame * FRAMES, DEFAULT_MAX_SAMPLES);
        let frame = series_frame_with_delta(0, per_frame, i64::MIN);
        let whole_slice = frame.encoded_len() as u64 * FRAMES as u64;
        assert!(
            whole_slice > DEFAULT_MAX_SAMPLES as u64 * WIRE_BYTES_PER_SAMPLE_WIDEST,
            "the frames carry the whole budget at the widest per-sample shape, plus framing"
        );
        assert!(
            whole_slice <= MAX_SLICE_RESPONSE_BYTES,
            "a slice at the sample budget is {whole_slice} wire bytes, cap {MAX_SLICE_RESPONSE_BYTES}"
        );
        let mut decoder = crate::distrib::SliceStreamDecoder::new(&EngineConfig::default());
        for _ in 0..FRAMES {
            decoder
                .push(frame.clone())
                .expect("a slice at the sample budget is inside the ceiling");
        }
        assert_eq!(decoder.bytes_consumed(), whole_slice);

        // The cap still refuses above itself, and the refusal reaches a caller
        // as a 422 naming the observed figure and the cap.
        let mut decoder = crate::distrib::SliceStreamDecoder::new(&EngineConfig::default());
        let over = series_frame_with_delta(
            1,
            (MAX_SLICE_RESPONSE_BYTES / WIRE_BYTES_PER_SAMPLE_WIDEST + 1) as usize,
            i64::MIN,
        );
        assert!(over.encoded_len() as u64 > MAX_SLICE_RESPONSE_BYTES);
        let err = decoder
            .push(over)
            .expect_err("a slice past the ceiling is refused");
        let Some(refusal @ crate::QueryError::TooManySliceBytes { bytes, max }) =
            crate::distrib::cap_refusal_error(&err)
        else {
            panic!("expected a TooManySliceBytes refusal, got {err:?}");
        };
        assert_eq!(max, MAX_SLICE_RESPONSE_BYTES);
        assert!(bytes > MAX_SLICE_RESPONSE_BYTES);
        let rendered = QueryErrorResponse::from_query_error(refusal);
        assert_eq!(
            rendered.status,
            axum::http::StatusCode::UNPROCESSABLE_ENTITY
        );
        assert!(
            rendered.message.contains(&bytes.to_string())
                && rendered
                    .message
                    .contains(&MAX_SLICE_RESPONSE_BYTES.to_string()),
            "the 422 names the observed figure and the cap: {}",
            rendered.message
        );
    }
}
