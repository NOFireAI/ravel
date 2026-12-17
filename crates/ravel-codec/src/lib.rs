//! Shared segment codecs, extracted out of `ravel-logseg`
//! (docs/adrs/0045-rspan-v2-trace-investigation.md decision 1): the encoding
//! tag registry, the blocked token bloom filter and its section framing, and
//! the normative word tokenizer. `ravel-logseg` re-exports all four so its
//! own callers see no change. It also holds the KEY_IDX exact-key section
//! grammar (`key_idx`, ADR-2707 decision 1), shared by RLOG and RSPAN, and
//! the reused-context zstd frame decompression the read paths share and
//! the reused-context frame compression RLOG pages go through
//! (`zstd_frame`). `count_index` is the count-index builder of
//! docs/adrs/5255-persistent-count-index.md decision 7, and `didx` the
//! derived-index container and count-index codec of its decisions 3 and 4.
//! `ravel-rspan` will depend on this crate directly rather than growing a
//! second copy of the tokenizer, which is
//! normative because it defines word semantics identically on the write and
//! read paths (docs/log-segment-format.md "Tokenizer"). That dependency
//! arrives with RSPAN v2; this crate does not have it yet.
//!
//! This crate deliberately has no `ravel-logseg` or `ravel-types`
//! dependency: it is a sibling to every segment format crate, not a
//! downstream of any one of them. It depends on `ravel-proto` for the
//! derived-index header only; `ravel-proto` depends on no Ravel crate.

mod varint;

pub mod bloom;
pub mod bloom_section;
pub mod count_index;
pub mod didx;
pub mod encoding;
pub mod error;
pub mod key_idx;
pub mod tokenizer;
pub mod zstd_frame;
