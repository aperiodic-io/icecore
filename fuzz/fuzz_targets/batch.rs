//! Any bytes in an append or a replicate body (`proto::decode_append`, `decode_replicate`)
//! are a batch `Batch::parse` validates or refuses, and what it validates every reader of a
//! batch takes without a panic. The bytes are a well-formed batch of any format, then damaged
//! (bytes flipped, cut short) and, at the fuzzer's choice, sealed again with a CRC that matches,
//! so the damage reaches the parser past the checksum; or the fuzzer's own bytes.
#![no_main]
use arbitrary::Arbitrary;
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use icecore_node::proto::{
    Batch, BatchCodec, LogId, decode_append, decode_replicate, encode_append, encode_replicate,
};

#[derive(Arbitrary, Debug)]
enum Format {
    V1,
    Keyed,
    Compressed,
    Zstd,
    /// The fuzzer's bytes as the batch.
    Raw(Vec<u8>),
}

#[derive(Arbitrary, Debug)]
struct Input {
    format: Format,
    stream: String,
    writer: String,
    epoch: u64,
    first_seq: u64,
    events: Vec<(u64, Vec<u8>, Vec<u8>)>,
    /// (at, xor): bytes flipped, `at` modulo the length.
    damage: Vec<(u16, u8)>,
    cut: Option<u16>,
    reseal: bool,
    /// 0: an append, 1: a replicate, else the batch alone.
    body: u8,
    drop: Vec<bool>,
}

fuzz_target!(|i: Input| {
    let log = LogId {
        stream: i.stream,
        writer: i.writer,
        epoch: i.epoch,
    };
    let ev: Vec<_> = i
        .events
        .iter()
        .map(|(t, k, p)| (*t, &k[..], &p[..]))
        .collect();
    let made = match &i.format {
        Format::V1 => Batch::encode(
            &log,
            i.first_seq,
            &ev.iter().map(|&(t, _, p)| (t, p)).collect::<Vec<_>>(),
        ),
        Format::Keyed => Batch::encode_keyed(&log, i.first_seq, &ev),
        Format::Compressed => Batch::encode_compressed(&log, i.first_seq, &ev),
        Format::Zstd => Batch::encode_with(BatchCodec::Zstd, &log, i.first_seq, &ev),
        Format::Raw(b) => Ok(Bytes::from(b.clone())),
    };
    let Ok(made) = made else { return };
    let mut b = made.to_vec();
    for &(at, x) in &i.damage {
        if !b.is_empty() {
            let n = b.len();
            b[at as usize % n] ^= x;
        }
    }
    if let Some(n) = i.cut {
        b.truncate(n as usize);
    }
    if i.reseal && b.len() >= 4 {
        let n = b.len() - 4;
        let crc = crc32c::crc32c(&b[..n]);
        b[n..].copy_from_slice(&crc.to_le_bytes());
    }
    let b = Bytes::from(b);
    let batch = match i.body {
        0 => decode_append(encode_append(3, &b)).map(|(_, b)| b),
        1 => decode_replicate(encode_replicate(7, &b)).map(|(_, b)| b),
        _ => Ok(b.clone()),
    };
    assert_eq!(batch.unwrap(), b);
    let _ = decode_append(b.clone());
    let _ = decode_replicate(b.clone());
    let Ok(p) = Batch::parse(b) else { return };
    // every reader of a parsed batch: no panic (a damaged lz4 block is an error, not a panic)
    let _ = p.try_events();
    let _ = p.visit_events(|_, _, _| {});
    let _ = p.keyed();
    assert_eq!(p.keys().count(), p.count as usize);
    assert!(p.kept() <= p.count as u64 && p.end_seq() > p.id.first_seq);
    let mut drop = i.drop;
    drop.resize(p.count as usize, false);
    let w = p
        .without(&drop)
        .expect("a parsed batch drops any of its events");
    let q = Batch::parse(w).expect("a batch with events dropped parses");
    assert!(q.id == p.id && q.count == p.count && q.ident() == p.ident());
});
