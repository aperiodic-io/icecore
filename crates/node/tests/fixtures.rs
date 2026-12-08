//! The archive's objects in the golden corpus (clients/fixtures/archive.json): a chunk (`PCAR`)
//! and a pack (`PCAP`) read as they did, one of another version is refused naming it, and
//! today's encoders write the bytes pinned under their version's name.

include!("../../../clients/fixtures/corpus.rs");

use bytes::Bytes;
use icecore_node::archive::{
    CHUNK, Entry, Item, PACK, VERSION, decode_chunk, encode_chunk, encode_pack, pack_index,
    pack_split, walk_chunk,
};
use icecore_node::obj;
use icecore_node::proto::{Batch, LogId};

const FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../clients/fixtures/archive.json"
);

/// Each entry's pin (`digest`): an entry is never changed or removed.
const PINS: &[(&str, &str)] = &[
    ("PCAP v1 refused", "23fff27dc7bcbe1c"),
    ("PCAP v2", "c3c7a8d9e652b33b"),
    ("PCAP v3", "1772914021fff0c5"),
    ("PCAP v3 split", "03eaef334cd9e186"),
    ("PCAP v4 refused", "05801ea405473f4d"),
    ("PCAR v2 refused", "f5f09f2c7f995b65"),
    ("PCAR v3 raw", "d7d27e215708434f"),
    ("PCAR v3 zstd", "1955bf507432254c"),
];

fn chunk(b: &[u8]) -> anyhow::Result<Value> {
    let body = obj::unseal(CHUNK, VERSION, b)?;
    let h = walk_chunk(body).ok_or_else(|| anyhow::anyhow!("a chunk's head does not read"))?;
    let log = LogId {
        stream: String::from_utf8(h.stream.to_vec())?,
        writer: String::from_utf8(h.writer.to_vec())?,
        epoch: h.epoch,
    };
    let c = decode_chunk(b, &log, h.from, h.to)?;
    Ok(json!({
        "log": [log.stream, log.writer, log.epoch], "from": h.from, "to": h.to,
        "begin": c.begin, "encoding": h.encoding,
        "batches": c.batches.iter().map(|b| hex(b)).collect::<Vec<_>>(),
        "accept_ms": c.accept_ms,
    }))
}

fn pack(b: &[u8]) -> anyhow::Result<Value> {
    let mut out = vec![];
    for (log, e) in pack_index(b, b.len() as u64)? {
        let log = json!([log.stream, log.writer, log.epoch]);
        out.push(match e {
            Entry::Chunk {
                from,
                to,
                begin,
                era,
                off,
                len,
            } => json!({ "log": log, "from": from, "to": to, "begin": begin, "era": era,
                "chunk": chunk(&b[off as usize..(off + len) as usize])? }),
            Entry::Floor(f) => json!({ "log": log, "floor": f }),
            Entry::Tomb => json!({ "log": log, "tomb": true }),
        });
    }
    // (a pack of 2 reads as it did; from 3 a pack says whether it is split)
    Ok(match b[4] {
        2 => json!(out),
        _ => json!({ "split": pack_split(b), "entries": out }),
    })
}

fn read(b: &[u8]) -> Value {
    let read = match b.get(..4) {
        Some(m) if m == PACK => pack(b),
        _ => chunk(b),
    };
    read.unwrap_or_else(|e| json!({ "refused": format!("{e:#}") }))
}

/// An entry of a version a node reads no more may read as refused, naming that version: a node
/// reads one archive version (`obj::unseal`), so a bump leaves the last one's entries refused.
fn retired(name: &str, got: &Value) -> bool {
    let v = name.split(' ').nth(1).and_then(|v| v.strip_prefix('v'));
    match (v, got["refused"].as_str()) {
        (Some(v), Some(e)) => e.contains(&format!("version {v}:")),
        _ => false,
    }
}

/// Why (an earlier change's review): after an archive version bump, today's entries read as refused naming
/// their version, and pass unchanged; a refusal naming another version, or a reading that is
/// no refusal, is still a change.
#[test]
fn an_archive_entry_may_be_refused_after_a_bump_naming_its_version() {
    let said = |e: &str| json!({ "refused": e });
    assert!(retired(
        "PCAR v3 raw",
        &said("version 3: this node reads 4")
    ));
    assert!(retired(
        "PCAP v2",
        &said("pack version 2: this node reads 3")
    ));
    assert!(!retired(
        "PCAR v3 raw",
        &said("version 2: this node reads 4")
    ));
    assert!(!retired(
        "PCAR v3 raw",
        &said("a chunk's head does not read")
    ));
    assert!(!retired("PCAR v3 raw", &json!({ "log": [] })));
}

/// `b` sealed again as version `v` (its checksum mended): what a node of another version put.
fn as_version(b: &[u8], v: u8) -> Vec<u8> {
    let mut b = b[..b.len() - 4].to_vec();
    b[4] = v;
    let crc = crc32c::crc32c(&b);
    b.extend_from_slice(&crc.to_le_bytes());
    b
}

#[test]
fn every_archive_object_reads_as_it_did_and_today_s_writes_its_pinned_bytes() {
    let log = |w: &str| LogId {
        stream: "acme/raw.trades.x".into(),
        writer: w.into(),
        epoch: 1_700_000_000_123_456_789,
    };
    let small: [(u64, &[u8], &[u8]); 3] = [
        (1_700_000_000_000_001, b"trade-1", b"t1"),
        (2, b"", b""),
        (3, b"k", b"hello"),
    ];
    let a = Batch::encode_keyed(&log("a"), 42, &small).unwrap();
    let raw = encode_chunk(&log("a"), 42, 45, 40, &[a], &[1_700_000_000_123]);
    let big = vec![b'x'; 5000];
    let b = Batch::encode_keyed(&log("a"), 45, &[(4, b"", &big)]).unwrap();
    let zstd = encode_chunk(&log("a"), 45, 46, 40, &[b], &[0]);
    let chunk = |from, to, bytes: &[u8]| Item::Chunk {
        from,
        to,
        begin: 40,
        era: 1,
        bytes: Bytes::copy_from_slice(bytes),
    };
    let packed = encode_pack(
        &[
            (log("a"), chunk(42, 45, &raw)),
            (log("a"), chunk(45, 46, &zstd)),
            (log("b"), Item::Floor(7)),
            (log("c"), Item::Tomb),
        ],
        false,
    );
    let split = encode_pack(
        &[(log("a"), chunk(42, 45, &raw)), (log("b"), Item::Floor(7))],
        true,
    );
    let name = |b: &[u8], more: &str| {
        let magic = std::str::from_utf8(&b[..4]).unwrap();
        format!("{magic} v{}{more}", b[4])
    };
    let mut made = vec![
        (name(&raw, " raw"), raw.clone(), true),
        (name(&zstd, " zstd"), zstd.clone(), false),
        (name(&packed, ""), packed.clone(), false),
        (name(&split, " split"), split.clone(), false),
    ];
    let old = as_version(&raw, raw[4] - 1);
    made.push((name(&old, " refused"), old, true));
    // (a pack of 2 still reads: the version past this one's is refused)
    let new = as_version(&packed, packed[4] + 1);
    made.push((name(&new, " refused"), new, true));
    check(FILE, PINS, &made, read, retired);
}
