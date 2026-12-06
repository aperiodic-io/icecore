//! Any bytes a store hands back as a chunk of the off-site archive (`icecore_node::archive`)
//! are decoded or refused: no panic. Two ways in, since a checksum stands before the parser:
//! the bytes as they are, and behind a valid magic, version and checksum (the log, the
//! range, where the log begins and the batches are the fuzzer's). The archive's control-plane
//! parts are the Enterprise edition's, fuzzed with it.
#![no_main]
use libfuzzer_sys::fuzz_target;
use icecore_node::archive::{CHUNK, VERSION, decode_chunk};
use icecore_node::proto::LogId;

fn sealed(parts: &[&[u8]]) -> Vec<u8> {
    let mut v = parts.concat();
    let crc = crc32c::crc32c(&v);
    v.extend_from_slice(&crc.to_le_bytes());
    v
}

fuzz_target!(|data: &[u8]| {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 0,
    };
    let _ = decode_chunk(data, &log, 0, 1);
    // (the log and the range a chunk is named for, in front: the fuzzer's bytes are then
    // where the log begins, and its batches)
    let mut named = vec![1, 0, b's', 1, 0, b'w'];
    for x in [0u64, 0, 1] {
        named.extend_from_slice(&x.to_le_bytes());
    }
    if let Ok(chunk) = decode_chunk(&sealed(&[CHUNK, &[VERSION], &named, data]), &log, 0, 1) {
        // a chunk of the log's first sequence begins there, and holds it
        assert!(chunk.begin == 0 && !chunk.batches.is_empty());
    }
    let _ = decode_chunk(&sealed(&[CHUNK, &[VERSION], data]), &log, 0, 1);
});
