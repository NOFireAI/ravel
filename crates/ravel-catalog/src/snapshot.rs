//! Resolved snapshot types (docs/catalog-and-mvcc.md "Snapshot resolution",
//! "MVCC rules").

use std::sync::Arc;

use ravel_proto::catalog::v1::SnapshotKeyIndexLeafRef;
use ravel_proto::commit::v1::ErasureRequest;
use uuid::Uuid;

use crate::count_index_groups::{CountIndexCarriage, CountIndexGroup, count_index_groups};
use crate::declared_stats::DeclaredColumnStats;
use crate::head_identity::HeadIdentity;
use crate::rollup_coverage::{NoRollupDigest, RollupCoverage, RollupReference};

/// Which storage level a [`SegmentRef`] names
/// (docs/catalog-and-mvcc.md "Snapshot resolution").
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentLevel {
    /// A single flushed L0 segment referenced by its own commit record.
    /// The `SegmentRef`'s `writer_id`/`writer_epoch`/`writer_seq` are the
    /// flush's real writer identity and are verified against the segment
    /// footer (ADR-0010 §7).
    L0,
    /// One RSEG v4 part of a compacted (L1) bucket.
    /// Carries the parent
    /// compaction record's `input_set_hash` and this part's `part_index`:
    /// the two identity fields (beyond the shared shard/hour/tenant already
    /// on the `SegmentRef`) a reader needs to reconstruct the part key and
    /// verify the v4 footer against the record. A part has no writer
    /// identity of its own, so the `SegmentRef`'s `writer_*` fields are not
    /// meaningful for an L1 ref and are never used for identity or dedup.
    L1 {
        input_set_hash: [u8; 32],
        part_index: u32,
    },
}

/// One immutable segment reference in a resolved snapshot.
///
/// The derived equality includes `declared_column_stats`, so two views of one
/// segment with different coverage compare unequal -- in particular a
/// Flight-pin-rebuilt ref (always uncovered) versus a catalog-resolved one.
/// No production path compares `SegmentRef`s across routes; the derive stays
/// because weakening it would let a carriage bug hide behind test equality.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentRef {
    /// Data-object key, reconstructed from identity fields, never a stored
    /// key string (ADR-0010 §7). For L0 this is
    /// `ravel_commit::keys::verify_object_key` over the commit record; for
    /// L1 it is `ravel_commit::keys::reconstruct_l1_part_key` over the
    /// compaction record and this part.
    pub data_object_key: String,
    pub object_size: u64,
    pub min_event_ts_ns: i64,
    pub max_event_ts_ns: i64,
    /// Ingest-hour bucket pinned at flush open (unix hours). For an L1 part
    /// this is the compacted bucket's hour.
    pub ingest_hour_bucket: u32,
    pub sample_count: u64,
    pub series_count: u64,
    pub shard: u32,
    /// For L0, the commit record's segment content hash; for L1, the part
    /// object's own blake3.
    pub content_hash: [u8; 32],
    /// L0: the flush's writer id. L1: not meaningful (a part has no writer
    /// identity); set to [`Uuid::nil`] and never used for identity/dedup.
    pub writer_id: Uuid,
    pub writer_epoch: u64,
    pub writer_seq: u64,
    /// Wall-clock a record was created: the commit record for L0, the
    /// compaction record for L1. Used only for cross-segment
    /// duplicate-sample ordering (docs/catalog-and-mvcc.md "Cross-segment
    /// duplicate samples": `(created_unix_ns, writer_epoch, writer_seq,
    /// in-page index)`, greatest wins); never for pruning.
    pub created_unix_ns: i64,
    /// L0 vs L1 discriminator (docs/catalog-and-mvcc.md "Snapshot
    /// resolution"). Determines how a reader verifies the segment footer
    /// and how the ref sorts into the mixed-level snapshot order.
    pub level: SegmentLevel,
    /// On-object format version, carried from the commit/compaction record or
    /// folded snapshot entry (the proto `segment_format_version`). It is the
    /// RLOG trailer version for a logs segment and the RSEG version for a
    /// samples segment. The reader still verifies the fetched footer's own
    /// version against the object, so this is a routing hint, not the trusted
    /// version: it lets a scan decide a version-dependent read shape before it
    /// opens the object. The whole-segment fast path uses it to keep the ranged
    /// column-chunk read on RLOG v4 objects, where the `ColumnSelection` is a
    /// fetch selection (ADR-0699 decision 5), and off the N-1 v3 objects the
    /// reader window still accepts (ADR-0066 decision 1), where that selection
    /// is a decode choice only and the ranged route would pay a probe to fetch
    /// the same whole-object bytes (issue #862).
    pub segment_format_version: u32,
    /// Exact whole-object min/max and null count per stamp-eligible declared
    /// typed attribute column, from whichever record this ref was resolved
    /// through (ADR-0873 decision 4): a listed or token-resolved
    /// `CommitRecord`, a `CompactionPart`, or a folded `SnapshotEntry`. Every
    /// entry here passed the statistics validity predicate against that
    /// carrier's own row count; a defective one is absent, leaving its column
    /// uncovered for this segment.
    ///
    /// Empty is the normal permanent state for a segment whose record predates
    /// ADR-0873, for every metrics and spans segment, and for a column
    /// declared after the segment's flush opened. A reader that finds a column
    /// uncovered here falls back to scanning; absence is never an error.
    ///
    /// Shared, not owned: a `SegmentRef` is cloned per query and per plan
    /// partition, so cloning this field is a refcount bump and the empty case
    /// costs no allocation.
    pub declared_column_stats: DeclaredColumnStats,
}

/// A pinned, immutable set of segments for one `resolve` call (MVCC).
/// Later commits or deletions never affect an already-returned snapshot:
/// this type owns its data and holds no reference back to the store or the
/// catalog's cache.
///
/// Segments are sorted by the cross-segment dedup provenance order named in
/// docs/catalog-and-mvcc.md (`created_unix_ns`, `writer_epoch`,
/// `writer_seq`), with `shard` then `writer_id` as final tiebreaks. The
/// `writer_id` tiebreak makes the key a total order over distinct segments,
/// so iteration order is deterministic even when two same-shard segments from
/// different writers tie on every provenance component.
///
/// The order stays a deterministic total order across mixed L0/L1 levels
/// (docs/catalog-and-mvcc.md "Snapshot resolution"): an L1 part uses its
/// compaction record's `created_unix_ns` in the provenance position and,
/// since it has no writer identity, `input_set_hash` then `part_index` as
/// its final tiebreaks in place of `writer_id`/`writer_epoch`/`writer_seq`.
///
/// `Eq` is deliberately not derived: [`Snapshot::pending_erasure`] holds
/// `ErasureRequest` protobuf messages, which prost derives `PartialEq` but
/// not `Eq` for. `PartialEq` is all any caller needs (assertions, dedup
/// checks); nothing keys a `HashSet`/`BTreeMap` on a whole `Snapshot`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Snapshot {
    pub segments: Vec<SegmentRef>,
    /// Snapshot-sourced segments excluded by postings-based pruning.
    /// Always 0 when the caller used
    /// [`Catalog::resolve`](crate::Catalog::resolve) or when
    /// [`Catalog::resolve_pruned`](crate::Catalog::resolve_pruned) found no
    /// name filter, no usable postings, or a listing/token fallback for the
    /// whole window; never counts listing- or `min_token`-sourced segments,
    /// which are never pruned.
    pub segments_pruned: u64,
    /// Pending selective-erasure predicates for this (tenant, signal),
    /// discovered by one LIST of `t/<th>/<sig>/del/` per resolve (ADR-0064
    /// decision 2). Every durable `.dreq` observed at resolve time is
    /// decoded, its observed key verified against its own identity fields
    /// (ADR-0010 §7), and attached here. Empty for the common case of a
    /// (tenant, signal) with no pending erasure.
    ///
    /// This task only *discovers and attaches* the predicates. The scan /
    /// materialization layer is what filters matching series, rows,
    /// and spans out of query results against these predicates; nothing here
    /// filters. The visibility bound (ADR-0064 decision 2) is delivered by
    /// this attachment being unconditional: a `.dreq` durable before a
    /// resolve is always seen by that resolve, before any physical rewrite
    /// has run.
    pub pending_erasure: Vec<ErasureRequest>,
}

/// Where one resolved segment came from (ADR-0073 decision 1). Kept as a
/// sibling of [`Snapshot`]/[`SegmentRef`] rather than a new field on either:
/// both types are constructed by full field-literal at call sites outside
/// this crate (`ravel-sql`'s executor, providers, and flight ticket), which
/// have no `..` update syntax to absorb an added field, so a new field there
/// would be a breaking change this task's scope (`ravel-catalog`/
/// `ravel-query` only) cannot land. `Snapshot`'s and `SegmentRef`'s shapes
/// are unchanged; this enum is produced alongside a `Snapshot`, not inside
/// it, by [`crate::Catalog::resolve_pruned_with_admission`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentOrigin {
    /// Extracted from a folded snapshot part at or below the fold
    /// watermark; postings-pruned, and the only origin `max_segments`
    /// counts against (ADR-0073 decision 2).
    SealedBelowWatermark,
    /// Listed live above the fold watermark; never postings-pruned, exempt
    /// from `max_segments`.
    Recent,
    /// Resolved from an explicit `min_commit_token` (read-your-write);
    /// exempt from `max_segments`.
    TokenResolved,
}

/// The per-segment origin breakdown for one resolved [`Snapshot`]
/// (ADR-0073 decision 1), in the same order as `Snapshot::segments`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SegmentOrigins {
    /// Parallel to `Snapshot::segments`: `origins[i]` is `segments[i]`'s
    /// origin.
    pub origins: Vec<SegmentOrigin>,
    /// Count of `SegmentOrigin::SealedBelowWatermark` entries: the set
    /// `max_segments` is checked against.
    pub sealed_count: u64,
    /// Count of `Recent` plus `TokenResolved` entries: exempt from
    /// `max_segments` (ADR-0073 decision 2).
    pub exempt_count: u64,
}

/// One folded snapshot part a resolve loaded, as a key-index router needs it
/// (ADR-3692 decision 1): the part's identity, size and watermark hour from
/// HEAD, and the refs of its key-index leaves. A reader that needs the
/// part's first hour adds it when it does; nothing reads one yet.
#[derive(Debug, Clone, PartialEq)]
pub struct SnapshotPartHandle {
    /// The part's blake3 in HEAD (32 bytes), which every leaf of the part
    /// binds to.
    pub blake3: Vec<u8>,
    pub entry_count: u64,
    pub watermark_hour: u32,
    pub key_index: Vec<SnapshotKeyIndexLeafRef>,
}

/// Where a sealed segment sits in the parts of [`SnapshotParts`]: the part's
/// index there and the entry's position in that decoded part's entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SegmentPartOrigin {
    pub part: u32,
    pub ordinal: u32,
}

/// The parts one resolve read its sealed segments from, and each segment's
/// place in them (ADR-3692 decision 1). A sibling of [`Snapshot`] for the
/// reason [`SegmentOrigin`] is one. Produced by
/// [`crate::Catalog::resolve_pruned_with_parts`].
///
/// The handles' bytes are charged to the catalog's memory budget for as long
/// as this value (or a clone) lives, the same budget the decoded parts are
/// charged to. A value built with [`SnapshotParts::new`] carries no charge.
#[derive(Debug, Clone, Default)]
pub struct SnapshotParts {
    /// The loaded parts, in HEAD order. A range-scoped resolve loads only
    /// the parts intersecting its window, so this can be a subsequence of
    /// HEAD's parts.
    pub parts: Vec<SnapshotPartHandle>,
    /// Parallel to `Snapshot::segments`: `Some` for a segment extracted from
    /// a part (`SegmentOrigin::SealedBelowWatermark`), `None` for a listed
    /// (`Recent`) or token-resolved one.
    pub origin: Vec<Option<SegmentPartOrigin>>,
    /// The count-index references and unpruned level-1 groups of the loaded
    /// parts (ADR-5255 decisions 1 and 9 steps 1 and 2), read from the part
    /// headers a logs resolve already fetched. Collected for no hour in a
    /// value built with [`SnapshotParts::new`] or returned by a resolve of
    /// another signal. Shared by clones, as the charge is.
    count_indexes: Arc<CountIndexCarriage>,
    head: Option<HeadIdentity>,
    /// `None` when the resolve was not asked for it. Shared by clones.
    pub(crate) rollups: Option<Arc<RollupCoverage>>,
    charge: Option<Arc<ravel_memory::Reservation>>,
}

impl SnapshotParts {
    /// Handles and origins with no count-index carriage, no HEAD and no rollup
    /// coverage: every
    /// group [`Self::count_index_groups`] returns for this value is
    /// [`CountIndexClaim::NotCollected`](crate::CountIndexClaim::NotCollected),
    /// and [`Self::head`] is `None`. A caller that reads count-index claims or
    /// the HEAD's identity uses the value the resolve returned, not one
    /// rebuilt with this, even over the same handles.
    pub fn new(parts: Vec<SnapshotPartHandle>, origin: Vec<Option<SegmentPartOrigin>>) -> Self {
        SnapshotParts {
            parts,
            origin,
            count_indexes: Arc::default(),
            head: None,
            rollups: None,
            charge: None,
        }
    }

    /// This value with `carriage` as its count-index references and groups.
    pub(crate) fn with_count_indexes(mut self, carriage: CountIndexCarriage) -> Self {
        self.count_indexes = Arc::new(carriage);
        self
    }

    pub(crate) fn with_head(mut self, head: Option<HeadIdentity>) -> Self {
        self.head = head;
        self
    }

    /// The identity of the last catalog HEAD the resolve read and accepted,
    /// the cached one when the HEAD cache answered. A resolve reads HEAD a
    /// second time when a part of the first is gone; if that read gives no
    /// usable HEAD, the first is reported. `Some` says the HEAD was read, not
    /// that a segment came from it: a HEAD whose parts could not be loaded, or
    /// whose watermark is below the window, is reported too. `None` when the
    /// first read gave no usable HEAD (the signal has none, its GET failed, or
    /// it did not decode or names another signal), when the resolve had no
    /// hour to resolve, and for a value built with [`SnapshotParts::new`].
    pub fn head(&self) -> Option<&HeadIdentity> {
        self.head.as_ref()
    }

    pub(crate) fn with_rollups(mut self, rollups: Option<RollupCoverage>) -> Self {
        self.rollups = rollups.map(Arc::new);
        self
    }

    /// The rollup manifest named by the HEAD whose parts the resolve served.
    /// Unlike [`Self::head`], a HEAD that was read and served no part is not
    /// asked. Collected by [`crate::Catalog::resolve_pruned_with_rollups`].
    pub fn rollup_reference(&self) -> RollupReference<'_> {
        match &self.rollups {
            None => RollupReference::NotCollected,
            Some(rollups) => rollups
                .reference()
                .map_or(RollupReference::Absent, RollupReference::Named),
        }
    }

    /// The coverage digest of the entries this resolve serves for event hour
    /// `event_hour`, `(kH, (k+1)H]` in hours since the Unix epoch, or why there
    /// is none. A stored rollup of the hour is exact when the manifest lists
    /// the same digest for it.
    ///
    /// The entries are those of the ingest hours the resolve read from parts,
    /// before the name filter prunes and without those of a retired ingest
    /// hour, so a filter does not change a digest and a rollup built from an
    /// entry the resolve does not serve has another one.
    pub fn rollup_hour_digest(&self, event_hour: u32) -> Result<[u8; 32], NoRollupDigest> {
        self.rollups
            .as_ref()
            .ok_or(NoRollupDigest::NotCollected)?
            .hour_digest(event_hour)
    }

    /// The count-index references of the loaded parts for the hours the
    /// resolve collected: none of a retired hour, of an hour the resolve did
    /// not serve from the parts, or of a resolve of a signal other than logs.
    pub fn count_index_refs(&self) -> &[ravel_proto::catalog::v1::CountIndexCatalogRef] {
        self.count_indexes.refs()
    }

    /// The (shard, ingest hour) groups of the level-1 entries `snapshot`
    /// serves, each with its unpruned folded content hashes and the claim
    /// for it ([`CountIndexGroup`]). `snapshot` is the one the same resolve
    /// returned beside this value.
    pub fn count_index_groups<'a>(&'a self, snapshot: &Snapshot) -> Vec<CountIndexGroup<'a>> {
        count_index_groups(&self.count_indexes, snapshot)
    }

    pub(crate) fn with_charge(mut self, charge: ravel_memory::Reservation) -> Self {
        self.charge = Some(Arc::new(charge));
        self
    }

    /// The bytes these handles, origins, count-index carriage and rollup
    /// coverage hold, as charged: struct sizes plus every owned string and byte
    /// buffer.
    pub fn heap_bytes(&self) -> u64 {
        let leaf = |r: &SnapshotKeyIndexLeafRef| {
            std::mem::size_of::<SnapshotKeyIndexLeafRef>()
                + r.key.len()
                + r.blake3.len()
                + r.field.len()
                + r.part_blake3.len()
        };
        let parts: usize = self
            .parts
            .iter()
            .map(|p| {
                std::mem::size_of::<SnapshotPartHandle>()
                    + p.blake3.len()
                    + p.key_index.iter().map(leaf).sum::<usize>()
            })
            .sum();
        let origin = self.origin.len() * std::mem::size_of::<Option<SegmentPartOrigin>>();
        let rollups = self.rollups.as_ref().map_or(0, |r| r.heap_bytes());
        (parts + origin + self.count_indexes.heap_bytes() + rollups) as u64
    }

    /// The bytes this value's reservation holds, 0 when it carries none.
    pub fn charged_bytes(&self) -> u64 {
        self.charge.as_ref().map_or(0, |r| r.size())
    }
}

impl PartialEq for SnapshotParts {
    /// Compares the handles, origins, count-index carriage, HEAD identity and
    /// rollup coverage; the charge is bookkeeping.
    fn eq(&self, other: &Self) -> bool {
        self.parts == other.parts
            && self.origin == other.origin
            && self.count_indexes == other.count_indexes
            && self.head == other.head
            && self.rollups == other.rollups
    }
}

impl SegmentOrigins {
    /// Record one more segment's origin, keeping `sealed_count`/
    /// `exempt_count` in sync with `origins`.
    pub fn push(&mut self, origin: SegmentOrigin) {
        match origin {
            SegmentOrigin::SealedBelowWatermark => self.sealed_count += 1,
            SegmentOrigin::Recent | SegmentOrigin::TokenResolved => self.exempt_count += 1,
        }
        self.origins.push(origin);
    }
}
