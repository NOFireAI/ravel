#![no_main]

//! Coverage-guided fuzz target for the `.cidx` derived-index decode path
//! (docs/adrs/5255-persistent-count-index.md decisions 3 and 4).
//!
//! Every reader entry point takes untrusted bytes: the tail parser, the DICT
//! block lookup and the payload decoder. Any input must give `Ok` or a typed
//! `DidxError`, never a panic, an out-of-bounds access or an allocation sized
//! by an unchecked field. The checked-in seed corpus holds a valid object
//! bound to `BINDING`, so mutations start from bytes that pass every crc.

use libfuzzer_sys::fuzz_target;
use ravel_codec::didx::{
    CountIndexBinding, DictEntry, ParsedTail, TAIL_READ_BYTES, TailRead, decode_dict_block,
    decode_payload, parse_tail,
};

/// The binding the seed corpus object was encoded under.
const BINDING: CountIndexBinding = CountIndexBinding {
    tenant_hash: [0x5a; 16],
    signal: 2,
    shard: 7,
    ingest_hour: 495_734,
    input_set_hash: [0x11; 32],
};

/// Bounds the work one input can ask for.
const MAX_BLOCKS: usize = 64;

/// Drives the ranged reader over a whole object, as a reader would.
fn read_object(object: &[u8]) {
    let size = object.len() as u64;
    let take = object.len().min(TAIL_READ_BYTES as usize);
    let mut start = object.len() - take;
    let mut tail: Option<ParsedTail> = None;
    for _ in 0..3 {
        match parse_tail(&object[start..], size, &BINDING) {
            Ok(TailRead::Parsed(t)) => {
                tail = Some(*t);
                break;
            }
            Ok(TailRead::NeedMore(r)) => match usize::try_from(r.start) {
                Ok(s) if s < start => start = s,
                _ => return,
            },
            Err(_) => return,
        }
    }
    let Some(tail) = tail else { return };
    let slice = |r: &std::ops::Range<u64>| {
        let s = usize::try_from(r.start).ok()?;
        let e = usize::try_from(r.end).ok()?;
        object.get(s..e)
    };
    for i in 0..tail.dict_block_count().min(MAX_BLOCKS) {
        let Some(block) = tail.dict_block(i) else {
            break;
        };
        let Some(bytes) = slice(&block.range) else {
            continue;
        };
        let _ = tail.lookup_term(&block, bytes, b"error");
        let Ok(entries) = tail.dict_entries(&block, bytes) else {
            continue;
        };
        for e in entries.iter().take(MAX_BLOCKS) {
            let _ = tail.lookup_term(&block, bytes, &e.term);
            if let Some(p) = slice(&tail.payload_range(e)) {
                let _ = tail.decode_payload(p, e);
            }
        }
    }
    let _ = tail.verify_whole(object);
}

fuzz_target!(|data: &[u8]| {
    // The whole input as an object.
    read_object(data);

    // A declared object size larger than the given tail, reaching the
    // NeedMore paths.
    if data.len() >= 8 {
        let mut size = [0u8; 8];
        size.copy_from_slice(&data[..8]);
        let _ = parse_tail(&data[8..], u64::from_le_bytes(size), &BINDING);
    }

    // The block and payload decoders on raw bytes, with an entry taken from
    // the input's first bytes.
    let _ = decode_dict_block(data);
    if data.len() >= 24 {
        let word = |at: usize| {
            let mut w = [0u8; 8];
            w.copy_from_slice(&data[at..at + 8]);
            u64::from_le_bytes(w)
        };
        let payload = &data[24..];
        let entry = DictEntry {
            term: b"t".to_vec(),
            df: word(0) % 4096,
            rows_total: word(8),
            form: data[16] & 1,
            payload_offset: 0,
            payload_len: payload.len() as u64,
            payload_crc32c: crc32c::crc32c(payload),
        };
        let total_blocks = 1 + word(16) % (payload.len() as u64 * 8 + 1);
        let _ = decode_payload(payload, &entry, total_blocks);
    }
});
