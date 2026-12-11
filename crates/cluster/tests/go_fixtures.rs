//! Golden bytes for the Go client (`clients/go`): batches, frames, control JSON and xxh3 values
//! as this crate produces them. The Go tests encode the same inputs and must match byte for byte.
//! Fails when the committed fixture drifts from the Rust encoders; regenerate it with
//! `ICECORE_WRITE_FIXTURES=1 cargo test -p icecore-cluster --test go_fixtures`.

use bytes::{Bytes, BytesMut};
use icecore_cluster::proto::{
    Ack, AckStatus, Batch, BatchCodec, Control, ControlResp, Frame, Hello, Kind, LogId,
    PEER_PROTOCOL, encode_acks, encode_append, encode_append_many, encode_timed_batches,
    hex_encode,
};
use serde_json::json;
use xxhash_rust::xxh3::xxh3_64;

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../clients/fixtures/wire.json"
);

fn hex(b: &[u8]) -> String {
    hex_encode(b)
}

/// `good` (a PCZ3 batch) with its block replaced by blocks of its payloads that libzstd
/// decompresses and a PCZ3 reader refuses (as `proto::props::odd_zstd_blocks`): both SDKs
/// must refuse every one.
fn odd_zstd(good: &Bytes, raw: &[u8]) -> serde_json::Value {
    let frame = |r: &[u8]| zstd::bulk::compress(r, 3).unwrap();
    let skip = [
        &0x184D_2A50u32.to_le_bytes()[..],
        &4u32.to_le_bytes(),
        b"skip",
    ]
    .concat();
    let mut legacy = frame(raw);
    legacy[..4].copy_from_slice(&0xFD2F_B527u32.to_le_bytes());
    let mut c = zstd::bulk::Compressor::new(3).unwrap();
    c.set_parameter(zstd::zstd_safe::CParameter::ContentSizeFlag(false))
        .unwrap();
    let h = raw.len() / 2;
    let blocks = [
        ("a skippable frame first", [&skip[..], &frame(raw)].concat()),
        (
            "a skippable frame after",
            [frame(raw), skip.clone()].concat(),
        ),
        ("two frames", [frame(&raw[..h]), frame(&raw[h..])].concat()),
        ("a byte after the frame", [frame(raw), vec![0]].concat()),
        ("no content size", c.compress(raw).unwrap()),
        ("a legacy frame's magic", legacy),
    ];
    let body = &good[..good.len() - 4];
    let off = body.len() - block_len(good);
    let mut out = serde_json::Map::new();
    for (what, block) in blocks {
        let mut bad = body[..off].to_vec();
        bad[off - 4..off].copy_from_slice(&(block.len() as u32).to_le_bytes());
        bad.extend_from_slice(&block);
        let crc = crc32c::crc32c(&bad);
        bad.extend_from_slice(&crc.to_le_bytes());
        let b = Batch::parse(Bytes::from(bad.clone())).unwrap();
        assert!(b.readable().is_err(), "{what}");
        out.insert(what.into(), hex(&bad).into());
    }
    out.into()
}

/// The length of a compressed batch's block (the u32 before it says it).
fn block_len(b: &Bytes) -> usize {
    let body = &b[..b.len() - 4];
    let len = |at: usize| u32::from_le_bytes(body[at - 4..at].try_into().unwrap()) as usize;
    body.len()
        - (8..body.len())
            .find(|&at| len(at) == body.len() - at)
            .unwrap()
}

fn golden() -> serde_json::Value {
    let log = LogId {
        stream: "raw.trades.x".into(),
        writer: "producer-a".into(),
        epoch: 1_700_000_000_123_456_789,
    };
    // (a dedup id travels as itself: `dedup_key`)
    let key = *b"trade-1";
    // 7 payload bytes: too short for an lz4 match, so every compressor writes the same block
    let small: [(u64, &[u8], &[u8]); 3] = [
        (1_700_000_000_000_001, &key, b"t1"),
        (2, b"", b""),
        (3, b"k", b"hello"),
    ];
    let pcb2 = Batch::encode_keyed(&log, 42, &small).unwrap();
    let pcz2 = Batch::encode_compressed(&log, 42, &small).unwrap();
    let rep = "abc".repeat(40);
    let matches: [(u64, &[u8], &[u8]); 3] = [
        (10, b"a", rep.as_bytes()),
        (11, b"b", rep.as_bytes()),
        (12, b"c", rep.as_bytes()),
    ];
    let pcz2_matches = Batch::encode_compressed(&log, 0, &matches).unwrap();
    let pcz3_matches = Batch::encode_with(BatchCodec::Zstd, &log, 0, &matches).unwrap();
    let drop = [false, true, false];
    let pcb2_dropped = Batch::parse(pcb2.clone()).unwrap().without(&drop).unwrap();
    let pcz2_dropped = Batch::parse(pcz2_matches.clone())
        .unwrap()
        .without(&drop)
        .unwrap();
    let pcz3_dropped = Batch::parse(pcz3_matches.clone())
        .unwrap()
        .without(&drop)
        .unwrap();
    let mut frame = BytesMut::new();
    Frame::new(Kind::Append, 7, encode_append(2, &pcb2)).encode_into(&mut frame);
    let mut many = BytesMut::new();
    let appends = [encode_append(2, &pcb2), encode_append(1, &pcz2)];
    Frame::new(Kind::AppendMany, 8, encode_append_many(&appends)).encode_into(&mut many);
    let ack = |status, copies, crc| Ack {
        status,
        copies,
        nodes: 0b101,
        crc,
    };
    let acks = encode_acks(&[ack(AckStatus::Ok, 2, 7), ack(AckStatus::Unknown, 1, 9)]);
    // a read's answer with its batches' node times: two batches, the second with no time known
    let mut batches = vec![];
    for b in [&pcb2, &pcz2] {
        batches.extend((b.len() as u32).to_le_bytes());
        batches.extend_from_slice(b);
    }
    let timed = encode_timed_batches(&[1_700_000_000_123, 0], &batches);

    let cursor = vec![("producer-a".to_string(), 7u64, 3u64), ("b".into(), 1, 0)];
    let controls = json!({
            "read_cursor": serde_json::to_string(&Control::ReadCursor {
                stream: "s".into(), cursor: cursor.clone(), max_bytes: 1024,
                times: false,
    }).unwrap(),
            "read_cursor_empty": serde_json::to_string(&Control::ReadCursor {
                stream: "s".into(), cursor: vec![], max_bytes: 1,
                times: false,
    }).unwrap(),
            "read_cursor_timed": serde_json::to_string(&Control::ReadCursor {
                stream: "s".into(), cursor: vec![], max_bytes: 1,
                times: true,
    }).unwrap(),
            "cursor_at": serde_json::to_string(&Control::CursorAt {
                stream: "s".into(), time_ms: u64::MAX }).unwrap(),
            "commit": serde_json::to_string(&Control::Commit {
                group: "g".into(), stream: "s".into(), cursor: cursor.clone(),
                generation: 0, }).unwrap(),
            "position": serde_json::to_string(&Control::Position {
                group: "g".into(), stream: "s".into() }).unwrap(),
            "latest": serde_json::to_string(&Control::Latest { stream: "s".into() }).unwrap(),
        });
    let resps = json!({
        "cursor": serde_json::to_string(&ControlResp::Cursor {
            cursor: Some(cursor), order: vec![(9, "w".into(), 1, 2)],
            generation: 0, }).unwrap(),
        "no_cursor": serde_json::to_string(&ControlResp::Cursor { order: vec![], cursor: None, generation: 0 }).unwrap(),
        "committed": serde_json::to_string(&ControlResp::Committed).unwrap(),
        "latest": serde_json::to_string(&ControlResp::Latest {
            entries: vec![(b"k1".to_vec(), b"v\xff".to_vec())],
            order: vec![(u64::MAX, "w\u{2028}".into(), 7, 3)], floor: 9 }).unwrap(),
    });
    let xxh3: Vec<_> = [0usize, 1, 3, 7, 16, 17, 128, 129, 240, 241, 1000]
        .iter()
        .map(|&n| (0..n).map(|i| (i * 7 % 251) as u8).collect::<Vec<u8>>())
        .chain([b"raw.trades.x".to_vec(), b"trade-1".to_vec()])
        .map(|v| json!({ "in": hex(&v), "hash": xxh3_64(&v).to_string() }))
        .collect();
    // a fork's event (`owned::fork_event`), byte for byte: a fork one SDK cut short another
    // goes on with only if both write it alike (U+2028/9 raw, \b and \f short, `<` raw)
    let forks: Vec<_> = ["acme/a", "a\u{2028}b\u{2029}c", "q\"\\\u{8}\u{c}\n\r\t\u{1}\u{1f}\u{7f}<>&é🌍"]
        .iter()
        .map(|from| json!({ "from": from, "at": 3, "event": hex(&icecore_client::owned::fork_event(from, 3)) }))
        .collect();
    json!({
        "fork_events": forks,
        "pcb2": hex(&pcb2),
        "pcz2": hex(&pcz2),
        "pcz2_matches": hex(&pcz2_matches),
        "pcb2_dropped": hex(&pcb2_dropped),
        "pcz2_dropped": hex(&pcz2_dropped),
        "pcz3_matches": hex(&pcz3_matches),
        "pcz3_dropped": hex(&pcz3_dropped),
        "pcz3_odd": odd_zstd(&pcz3_matches, &"abc".repeat(120).into_bytes()),
        "append_frame": hex(&frame),
        "append_many_frame": hex(&many),
        "append_many_acks": hex(&acks),
        "timed_batches": hex(&timed),
        "hello": serde_json::to_string(&Hello { token: "tok".into(), node_id: None, incarnation: None, protocol: Some(PEER_PROTOCOL) }).unwrap(),
        "controls": controls,
        "responses": resps,
        "xxh3": xxh3,
        // (a dedup id past 1024 bytes travels as its 16-byte xxh3, `dedup_key`; a shorter
        // one as itself)
        "dedup_long": hex(&xxhash_rust::xxh3::xxh3_128(&[7u8; 2000]).to_le_bytes()),
    })
}

#[test]
fn go_client_golden_fixture_matches_the_rust_encoders() {
    let want = serde_json::to_string_pretty(&golden()).unwrap() + "\n";
    if std::env::var_os("ICECORE_WRITE_FIXTURES").is_some() {
        std::fs::write(FIXTURE, &want).unwrap();
    }
    let have = std::fs::read_to_string(FIXTURE).unwrap_or_default();
    assert!(
        have == want,
        "{FIXTURE} is stale; regenerate it (see this file's header)"
    );
    // the dropped fixtures really carry dropped events
    for k in ["pcb2_dropped", "pcz2_dropped", "pcz3_dropped"] {
        let h = golden()[k].as_str().unwrap().to_string();
        let b: Vec<u8> = (0..h.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap())
            .collect();
        assert_eq!(Batch::parse(Bytes::from(b)).unwrap().events().count(), 2);
    }
}

/// The Go producer's PCZ5 batches (its zstd is klauspost's, not libzstd): the nodes' readers
/// take them, payloads and a frame of nothing alike (`clients/go`'s `TestGoZstdBatchesForRust`
/// writes them).
#[test]
fn the_go_producer_s_zstd_batches_read_here() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../clients/fixtures/go_zstd.json"
    );
    let go: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    for (k, payloads) in [
        ("matches", vec!["abc".repeat(40).into_bytes(); 3]),
        ("empty", vec![vec![]]),
    ] {
        let h = go[k].as_str().unwrap();
        let b: Vec<u8> = (0..h.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap())
            .collect();
        let b = Batch::parse(Bytes::from(b)).unwrap();
        assert_eq!(&b.bytes[..4], b"PCZ5", "{k}");
        b.readable().unwrap();
        let got: Vec<Vec<u8>> = b.events().map(|e| e.payload.to_vec()).collect();
        assert_eq!(got, payloads, "{k}");
    }
}
