use super::model_release::write;
use super::*;
use proptest::prelude::*;

/// A store over a log with no tail cache: every read reads the disk.
fn open(dir: &tempfile::TempDir) -> (icecore_storage::Log, Store) {
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    (c.segment_size, c.spares, c.tail_cache_bytes) = (1 << 20, 0, 0);
    let log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    (log, s)
}

fn payload(seq: u64) -> Vec<u8> {
    format!("the payload of batch {seq:04} of the log, and no other").into_bytes()
}

fn batch(seq: u64) -> Batch {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::parse(Batch::encode(&log, seq, &[(seq, &payload(seq)[..])]).unwrap()).unwrap()
}

/// Flips a byte of batch `seq`'s payload in the log's segment: its record no longer reads.
fn damage(dir: &tempfile::TempDir, seq: u64) {
    let want = payload(seq);
    for e in std::fs::read_dir(dir.path().join("log")).unwrap() {
        let p = e.unwrap().path();
        let n = p.file_name().unwrap().to_string_lossy().to_string();
        if !(n.starts_with("seg-") && n.ends_with(".log")) {
            continue;
        }
        let mut b = std::fs::read(&p).unwrap();
        if let Some(at) = b.windows(want.len()).position(|w| w == &want[..]) {
            b[at + 4] ^= 0x20;
            std::fs::write(&p, b).unwrap();
            return;
        }
    }
    panic!("batch {seq} not found");
}

fn seq_of(b: &bytes::Bytes) -> u64 {
    Batch::parse(b.clone()).unwrap().id.first_seq
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Why: a batch whose payload does not read (a disk read error) was left out of a read
    /// and the cursor moved past it, so a consumer committed past an acknowledged batch
    /// (the codebase audit of 2026-11-27, finding 1; the CursorFeed model in crates/models/src/livefeed.rs,
    /// StopAtDamage). A read stops at it: what comes before it, with the cursor at it, or
    /// an error with nothing read; a read by LSN (a tail) and a log's batches (repair,
    /// the archive) the same.
    #[test]
    fn a_read_stops_at_a_batch_that_does_not_read(n in 1u64..8, bad in 0u64..8) {
        let bad = bad % n;
        let d = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&d);
        for seq in 0..n {
            let b = batch(seq);
            prop_assert!(matches!(s.reserve(&b), Reserve::New));
            let (lsn, _) = write(&mut log, &b);
            s.mark_durable(&b, lsn);
        }
        damage(&d, bad);
        let id = batch(0).id.log;
        // a cursor read from the start, then from where it got to
        let mut c = Cursor::new();
        let mut got = vec![];
        for _ in 0..3 {
            match s.read_cursor("s", &c, 1 << 20) {
                Ok((bs, next)) => {
                    prop_assert!(!bs.is_empty() || next == c, "nothing read, and it moved");
                    got.extend(bs.iter().map(seq_of));
                    c = next;
                }
                Err(e) => prop_assert!(e.contains("lsn"), "{}", e),
            }
        }
        prop_assert_eq!(&got, &(0..bad).collect::<Vec<_>>());
        prop_assert_eq!(c.get(&id).copied().unwrap_or(0), bad);
        // by LSN: up to it, and the next position at it
        let (mut at, mut got) = (0, vec![]);
        for _ in 0..3 {
            if let Ok((bs, next)) = s.tail(at, Some("s"), 1 << 20) {
                got.extend(bs.iter().map(|b| b.id.first_seq));
                at = next;
            }
        }
        prop_assert_eq!(&got, &(0..bad).collect::<Vec<_>>());
        prop_assert_eq!(at, bad);
        // raw tail by LSN and try_get_raw: exact same stop-at-damage contract
        let (mut at_raw, mut got_raw) = (0, vec![]);
        for _ in 0..3 {
            if let Ok((bs, next)) = s.tail_raw(at_raw, Some("s"), 1 << 20) {
                for (log_id, first, end, bytes) in bs {
                    prop_assert_eq!(&log_id, &id);
                    prop_assert_eq!(seq_of(&bytes), first);
                    prop_assert_eq!(end, first + 1);
                    got_raw.push(first);
                }
                at_raw = next;
            }
        }
        prop_assert_eq!(&got_raw, &(0..bad).collect::<Vec<_>>());
        prop_assert_eq!(at_raw, bad);
        prop_assert!(s.try_get_raw(&batch(bad).id).is_err());
        if bad > 0 {
            prop_assert_eq!(
                s.try_get_raw(&batch(0).id).unwrap(),
                Some(batch(0).bytes)
            );
        }
        prop_assert_eq!(s.try_get_raw(&batch(n + 5).id).unwrap(), None);
        // a log's batches: up to it
        let got: Vec<u64> = match s.log_batches(&id, 0, 1 << 20) {
            Ok(bs) => bs.iter().map(seq_of).collect(),
            Err(_) => vec![],
        };
        prop_assert_eq!(got, (0..bad).collect::<Vec<_>>());
        prop_assert!(s.log_batches(&id, bad, 1 << 20).is_err());
        // a read by event time claims the stream's whole frontier (`Store::read`): one
        // that left the batch out would have its reader take the page as complete
        let read = s.read("s", 0, 1000);
        prop_assert!(read.is_err(), "a read by time past a batch that does not read");
    }
}

#[test]
fn tail_raw_covers_cold_segments_budget_caps_and_errors() {
    let d = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(d.path().join("log"));
    (c.segment_size, c.spares, c.tail_cache_bytes) = (64 << 10, 0, 0);
    let mut log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&d.path().join("streams.redb"), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    let id = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let multi = |first: u64, count: u64| {
        let evs: Vec<(u64, Vec<u8>)> = (0..count)
            .map(|i| (first + i, payload(first + i)))
            .collect();
        let refs: Vec<(u64, &[u8])> = evs.iter().map(|(t, p)| (*t, p.as_slice())).collect();
        Batch::parse(Batch::encode(&id, first, &refs).unwrap()).unwrap()
    };
    // Write 2 multi-event batches into a sealed + absorbed (cold) segment.
    let b0 = multi(10, 3);
    let b1 = multi(13, 2);
    for b in [&b0, &b1] {
        assert!(matches!(s.reserve(b), Reserve::New));
        let (lsn, _) = write(&mut log, b);
        s.mark_durable(b, lsn);
    }
    assert!(log.seal_active().unwrap());
    log.wait_index().unwrap();
    s.absorb();
    // Write 2 more batches into RAM (active segment).
    let b2 = multi(15, 2);
    let b3 = multi(17, 2);
    for b in [&b2, &b3] {
        assert!(matches!(s.reserve(b), Reserve::New));
        let (lsn, _) = write(&mut log, b);
        s.mark_durable(b, lsn);
    }

    // Exact max_bytes = b0.bytes.len() hits cold `if size >= max_bytes { break; }`.
    let (cold1, next1) = s.tail_raw(0, Some("s"), b0.bytes.len()).unwrap();
    assert_eq!(cold1.len(), 1);
    assert_eq!((&cold1[0].0, cold1[0].1, cold1[0].2), (&id, 10, 13));
    assert_eq!(cold1[0].3, b0.bytes);
    assert_eq!(next1, 1);

    // Next cold batch (first_seq=13, count=2 -> end_seq=15).
    let (cold2, next2) = s.tail_raw(next1, Some("s"), b1.bytes.len()).unwrap();
    assert_eq!(cold2.len(), 1);
    assert_eq!((&cold2[0].0, cold2[0].1, cold2[0].2), (&id, 13, 15));
    assert_eq!(next2, 2);

    // Exact max_bytes = b2.bytes.len() hits RAM `if size >= max_bytes { break; }`.
    let (ram1, next3) = s.tail_raw(next2, Some("s"), b2.bytes.len()).unwrap();
    assert_eq!(ram1.len(), 1);
    assert_eq!((&ram1[0].0, ram1[0].1, ram1[0].2), (&id, 15, 17));
    assert_eq!(next3, 3);

    // Corrupt the sealed .idx file so `reader.entries` errors in `tail_picks`.
    let idx = std::fs::read_dir(d.path().join("log"))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| p.file_name().unwrap().to_string_lossy().ends_with(".idx"))
        .unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&idx)
        .unwrap()
        .set_len(0)
        .unwrap();
    assert!(s.tail_raw(0, Some("s"), 1 << 20).is_err());
}
