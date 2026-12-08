//! The batch formats in the golden corpus (clients/fixtures/batch.json, which the Go SDK's tests
//! read too): every format a node and an SDK may meet reads as it always did, and today's
//! encoders write the bytes pinned under their format's name.

include!("../../../clients/fixtures/corpus.rs");

use bytes::Bytes;
use icecore_wire::proto::{Batch, BatchCodec, LogId};

const FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../clients/fixtures/batch.json"
);

/// Each entry's pin (`digest`): an entry is never changed or removed.
const PINS: &[(&str, &str)] = &[
    ("PCB1", "907b88129b0597f5"),
    ("PCB2", "c686aac2b80c5963"),
    ("PCB2 hashed key", "3c9b22a1da640b6d"),
    ("PCB2 hashed key dropped", "b1a16a533e9f41ee"),
    ("PCB3", "213032194cc51282"),
    ("PCB3 dropped", "e4190deb5810a204"),
    ("PCZ2", "c9790e7a05bc0a52"),
    ("PCZ2 dropped", "26a333fe5648339d"),
    ("PCZ3", "0f1f914a9e27a680"),
    ("PCZ3 dropped", "110e04e76db695e7"),
    ("PCZ4", "ddfabf9175e700f8"),
    ("PCZ4 dropped", "80cf4f46e1a224dd"),
    ("PCZ5", "9bb72dcd10ea3f81"),
    ("PCZ5 dropped", "8bd66edfa51f7174"),
];

fn read(b: &[u8]) -> Value {
    let read = Batch::parse(Bytes::copy_from_slice(b)).and_then(|x| Ok((x.keyed()?, x)));
    match read {
        Err(e) => json!({ "refused": format!("{e:#}") }),
        Ok((events, x)) => json!({
            "stream": x.id.log.stream,
            "writer": x.id.log.writer,
            "epoch": x.id.log.epoch,
            "first_seq": x.id.first_seq,
            "count": x.count,
            "ident": x.ident(),
            "events": events.iter()
                .map(|(seq, t, k, p)| json!([seq, t, hex(k), hex(p)]))
                .collect::<Vec<_>>(),
        }),
    }
}

#[test]
fn every_batch_format_reads_as_it_did_and_today_s_writes_its_pinned_bytes() {
    let log = LogId {
        stream: "raw.trades.x".into(),
        writer: "producer-a".into(),
        epoch: 1_700_000_000_123_456_789,
    };
    let small: [(u64, &[u8], &[u8]); 3] = [
        (1_700_000_000_000_001, b"trade-1", b"t1"),
        (2, b"", b""),
        (3, b"k", b"hello"),
    ];
    let rep = "abc".repeat(40);
    let matches: [(u64, &[u8], &[u8]); 3] = [
        (10, b"a", rep.as_bytes()),
        (11, b"b", rep.as_bytes()),
        (12, b"c", rep.as_bytes()),
    ];
    let dropped = |b: &Bytes| {
        let b = Batch::parse(b.clone()).unwrap();
        b.without(&[false, true, false]).unwrap()
    };
    let pcb3 = Batch::encode_keyed(&log, 42, &small).unwrap();
    let pcz4 = Batch::encode_with(BatchCodec::Lz4, &log, 0, &matches).unwrap();
    let pcz5 = Batch::encode_with(BatchCodec::Zstd, &log, 0, &matches).unwrap();
    let made = [
        (
            "",
            Batch::encode_v1(&log, 42, &[(1, b"t1"), (3, b"hello")]).unwrap(),
        ),
        ("", Batch::encode_keyed_v2(&log, 42, &small).unwrap()),
        ("", pcb3.clone()),
        (" dropped", dropped(&pcb3)),
        ("", pcz4.clone()),
        (" dropped", dropped(&pcz4)),
        ("", pcz5.clone()),
        (" dropped", dropped(&pcz5)),
    ];
    let made: Vec<_> = (made.iter())
        .map(|(more, b)| {
            let magic = std::str::from_utf8(&b[..4]).unwrap();
            (format!("{magic}{more}"), b.to_vec(), magic != "PCZ5")
        })
        .collect();
    check(FILE, PINS, &made, read, |_, _| false);
}

/// Why (an earlier change's review): a corpus file that does not parse (a comma left over from pasting old
/// bytes in) is refused naming why, never read as empty: as empty, `ICECORE_WRITE_FIXTURES=1`
/// would write today's entries over it and the old formats' bytes would be gone.
#[test]
fn a_corpus_file_that_does_not_parse_is_refused_not_read_as_empty() {
    let file = std::env::temp_dir().join(format!("icecore-corpus-{}.json", std::process::id()));
    std::fs::write(&file, "{ \"PCB2\": { \"hex\": \"00\" }, }").unwrap();
    let path = file.to_str().unwrap().to_string();
    let e = std::panic::catch_unwind(|| check(&path, &[], &[], |_| json!(null), |_, _| false))
        .unwrap_err();
    let said = e.downcast_ref::<String>().cloned().unwrap_or_default();
    std::fs::remove_file(&file).unwrap();
    assert!(said.contains("does not parse"), "{said}");
}

/// A corpus file of `entries` (name → (hex, reads)) in the temp directory, checked with `pins`,
/// reading a byte as its value (and 0xff as refused, naming version 1); what it panicked with.
fn checked(
    entries: Value,
    pins: &[(&str, &str)],
    retired: impl Fn(&str, &Value) -> bool,
) -> Option<String> {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let file = std::env::temp_dir().join(format!(
        "icecore-corpus-{}-{}.json",
        std::process::id(),
        N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::write(&file, entries.to_string()).unwrap();
    let path = file.to_str().unwrap().to_string();
    let read = |b: &[u8]| match b[0] {
        0xff => json!({ "refused": "version 1: this node reads 2" }),
        x => json!(x),
    };
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        check(&path, pins, &[], read, retired)
    }));
    std::fs::remove_file(&file).unwrap();
    r.err()
        .map(|e| e.downcast_ref::<String>().cloned().unwrap_or_default())
}

/// Why (an earlier change's review): "an entry is never changed or removed" holds only if a test fails when
/// one is. Each entry is pinned in its test by a digest of its bytes and reading: an entry gone,
/// its bytes and reading edited together, or one added without its pin, fails the check.
#[test]
fn an_entry_removed_changed_or_unpinned_fails_the_check() {
    let a = json!({ "hex": "01", "reads": 1 });
    let pin = digest(&a);
    let pins = [("A", pin.as_str())];
    let never = |_: &str, _: &Value| false;
    assert_eq!(checked(json!({ "A": a }), &pins, never), None);
    let gone = checked(json!({ "B": { "hex": "02", "reads": 2 } }), &pins, never);
    assert!(gone.unwrap().contains("A was removed"));
    let edited = checked(json!({ "A": { "hex": "02", "reads": 2 } }), &pins, never);
    assert!(edited.unwrap().contains("A was changed"));
    let more = checked(
        json!({ "A": a, "B": { "hex": "02", "reads": 2 } }),
        &pins,
        never,
    );
    let more = more.unwrap();
    assert!(
        more.contains(&format!(
            "(\"B\", \"{}\")",
            digest(&json!({ "hex": "02", "reads": 2 }))
        )),
        "{more}"
    );
}

/// Why (an earlier change's review): a node reads one archive version, so an archive version bump makes the
/// last version's entries refused: that may not force an old entry to change. Where its test
/// says so (`retired`), an entry may read as refused, naming its version, instead of its pin;
/// nowhere else (a batch format a node still reads must not quietly become refused).
#[test]
fn an_old_entry_may_read_as_refused_only_where_its_test_allows() {
    let a = json!({ "hex": "ff", "reads": 255 });
    let pin = digest(&a);
    let pins = [("A v1", pin.as_str())];
    let refused = |_: &str, got: &Value| got["refused"].as_str().is_some();
    assert_eq!(checked(json!({ "A v1": a }), &pins, refused), None);
    let strict = checked(json!({ "A v1": a }), &pins, |_, _| false);
    assert!(strict.unwrap().contains("no longer reads as it did"));
}
