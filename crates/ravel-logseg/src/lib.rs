//! RLOG v1: Ravel's columnar log segment format.
//!
//! A self-describing immutable object holding log records in columnar row
//! blocks, with a multi-level skip index and per-block token blooms for
//! proof-based pruning. RLOG is a sibling of RSEG (crate `ravel-segment`):
//! it shares the conventions (16-byte trailer, protobuf footer, crc32c
//! checksum discipline, suffix-GET reader protocol, untrusted-input parsing)
//! but none of the bytes.
//!
//! The on-object layout is the frozen contract in
//! `docs/log-segment-format.md` (ADR-0029). Every decode path treats stored
//! bytes as untrusted and returns [`LogSegError`] on any violation, never
//! panicking.

pub mod block;
pub mod body_columns;
pub mod body_match;
pub mod body_path;
pub mod columnar;
pub mod columnar_append;
pub mod columnar_batch;
pub mod columnar_rows;
pub mod columns;
pub mod decoded_cache;
pub mod dict_values;
pub mod error;
pub mod field_dir;
pub mod footer;
mod gather;
pub mod key_index;
pub mod page;
pub mod page_dir;
pub mod phrase;
pub mod postings;
pub mod ranged;
pub mod reader;
pub mod record;
pub mod rlog_bloom;
pub mod rlog_codec;
pub mod run_batch;
pub mod run_batch_builder;
pub mod skip_index;
pub mod source;
#[cfg(feature = "stage-timing")]
pub mod stage_cpu;
pub mod stream_dir;
pub mod varint;
pub mod writer;

// encoding, bloom, and tokenizer live in `ravel-codec` (ADR-0045 decision 1).
// Re-exported here so no other crate's imports or Cargo.toml need to change.
pub use ravel_codec::{bloom, encoding, tokenizer};

#[cfg(test)]
mod bloom_coverage_tests;

// The columnar block view (ADR-0099 decision 1). `block::DecodedBlock` is
// deliberately NOT re-exported: the view is the whole public surface over a
// decoded block, so decision 4 can change how columns are stored without
// touching a caller.
pub use block::{PAGE_JOB_FLOOR, PageChoice, PageEncodeDone, PageEncodeExecutor, PageEncodeJob};
pub use body_columns::BodyPathColumn;
pub use body_match::{BodyMatch, BodyMatchError, BodyPattern};
pub use body_path::{
    BodyJson, BodyPathScratch, BodyPathSet, BodyPathType, BodyPathValue, ExtractedBody,
    MAX_BODY_JSON_DEPTH, body_path_value, walk_body_paths,
};
pub use columnar::{
    AttrColumn, BodyPathSource, BoolCursor, BytesCursor, ColumnarBlockView, F64BitsCursor,
    I64Cursor, I64Values, StrDictColumn,
};
pub use columnar_append::{CellAppendError, CellValue, ColumnarCellAppender, RecordFields};
pub use columnar_batch::{
    Bitmap, BytesCells, ColumnarLogBatch, DynCells, DynColumn, StrColumnDict, VAR_BYTES_MAX,
    VarBytes,
};
pub use columnar_rows::LogRowRef;
pub use columns::ColumnSelection;
pub use dict_values::{DictValues, Validity};
pub use error::LogSegError;
pub use footer::{
    SortBucketWidth, SortDescriptor, SortKeyColumn, SortKeyType, SuffixOutcome, WriteVersion,
    open_from_suffix,
};
pub use ranged::{RlogRangeReader, StreamBlockLoc, StreamBlockRows, StreamBlockSpan};
#[cfg(feature = "test-support")]
pub use reader::records_rebuilt_on_this_thread;
pub use reader::{
    BlockScan, FilterSectionReads, RlogReader, RowBlock, ScanStats, SegmentDirectories,
    decode_section, decode_section_accounted, read_section, read_section_accounted,
    read_section_accounted_from, read_section_from, stream_attr_pairs,
};
pub use record::{
    FieldSel, FieldType, LogRecord, MAX_ATTR_DEPTH, MAX_ATTR_ENTRIES, Predicate, WordTree,
    attr_value_fits_storage, stream_attrs_bytes,
};
pub use run_batch::{RunBatchError, RunColumn, RunLogBatch};
pub use run_batch_builder::{RunAppendSource, RunBatchBuilder, SetCap};
pub use source::{ByteSource, SparseObject};
pub use writer::{BloomScope, BodyTokenSink, ObjectIdentity, RlogConfig, RlogWriter};

// Re-exported for callers building records; these are the ravel-types identity
// primitives that appear in the public [`LogRecord`] and [`Predicate`] surface.
pub use ravel_types::logstream::{AttrValue, LogStreamId};
