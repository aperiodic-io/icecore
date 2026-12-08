use super::*;

pub(crate) use crate::test_util::{field, logged};

/// Why: what a node says of its recovery is what an operator and a probe have of it
/// while it runs. A phase has a name, a unit and an end; its position moves; a line on
/// the way gives the rate since the line before (not an average that hides a stall);
/// a phase that ends says what it took; and outside a phase there is nothing to say.
#[test]
fn a_recovery_says_its_phase_how_far_it_is_how_fast_and_what_each_phase_took() {
    let rec = Recovery::default();
    let ((), said) = logged(|| {
        let mut last = None;
        assert_eq!(rec.status(), None);
        rec.log(&mut last);
        rec.done();
        rec.phase("index replay", "records", 500);
        assert_eq!(rec.status().unwrap(), "index replay: 0 of 500 records");
        rec.at(120);
        assert_eq!(rec.status().unwrap(), "index replay: 120 of 500 records");
        std::thread::sleep(std::time::Duration::from_millis(20));
        rec.log(&mut last);
        // (stalled: the rate since the line before is 0, whatever the average)
        rec.log(&mut last);
        rec.at(320);
        std::thread::sleep(std::time::Duration::from_millis(20));
        rec.log(&mut last);
        rec.phase("dedup window", "records", 7);
        assert_eq!(rec.status().unwrap(), "dedup window: 0 of 7 records");
        rec.at(7);
        std::thread::sleep(std::time::Duration::from_millis(20));
        rec.log(&mut last);
        rec.done();
        assert_eq!(rec.status(), None);
        rec.log(&mut last);
    });
    let lines: Vec<&str> = said.lines().collect();
    let n = |l: &str, f: &str| field(l, f).unwrap().parse::<u64>().unwrap();
    let line = |l: &str| {
        let what = l.split(": ").nth(1).unwrap().split(' ').next().unwrap();
        let far = if what == "recovering" {
            (n(l, "done"), n(l, "total"))
        } else {
            (n(l, "steps"), 0)
        };
        (
            what.to_string(),
            field(l, "phase").unwrap().to_string(),
            far,
        )
    };
    let got: Vec<_> = lines.iter().map(|l| line(l)).collect();
    let want = |what: &str, phase: &str, far| (what.to_string(), phase.to_string(), far);
    assert_eq!(
        got,
        [
            want("recovering", "index replay", (120, 500)),
            want("recovering", "index replay", (120, 500)),
            want("recovering", "index replay", (320, 500)),
            want("recovered", "index replay", (320, 0)),
            want("recovering", "dedup window", (7, 7)),
            want("recovered", "dedup window", (7, 0)),
        ],
        "{said}"
    );
    // 120 in at least 20 ms; none; 200 in at least 20 ms; 7 since its phase began
    let rates: Vec<u64> = [0, 1, 2, 4].map(|i| n(lines[i], "per_s")).to_vec();
    assert!((1..=6_000).contains(&rates[0]), "{rates:?}");
    assert_eq!(rates[1], 0, "{rates:?}");
    assert!((1..=10_000).contains(&rates[2]), "{rates:?}");
    assert!((1..=350).contains(&rates[3]), "{rates:?}");
    assert!(n(lines[3], "ms") >= 40 && n(lines[5], "ms") >= 20, "{said}");
    assert_eq!(field(lines[3], "unit"), Some("records"));
}

/// Why: the index replay is the phase that grows with the log. It says how many records
/// it reads: all of the log without a checkpoint, those past the absorbed segments with
/// one, however its chunks fall; then the deletes it applies again.
#[test]
fn a_replay_says_how_many_records_it_read_from_nothing_and_from_a_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path());
    c.segment_size = 4096 + 600;
    c.spares = 0;
    let mut log = icecore_storage::Log::open(c).unwrap();
    let db = Db::memory();
    let live = Store::open(log.reader(), db.share()).unwrap();
    let id = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // 25 batches of a stream, and two deletes of another (records of the floors' stream)
    let floors = LogId {
        stream: FLOORS.into(),
        writer: "node-0".into(),
        epoch: 1,
    };
    let deletes = [2, 3].map(|epoch| encode_floor("gone", epoch));
    let batches = (0..25u64)
        .map(|seq| Batch::encode(&id, seq, &[(seq, &[1u8; 40][..])]))
        .chain((0..2).map(|i| Batch::encode(&floors, i as u64, &[(0, &deletes[i][..])])));
    for b in batches {
        let b = Batch::parse(b.unwrap()).unwrap();
        assert!(matches!(live.reserve(&b), Reserve::New));
        let m = Meta {
            key: crate::proto::encode_log_key(&b.id.log),
            first_seq: b.id.first_seq,
            count: 1,
            tag: crate::proto::batch_ident(&b.bytes),
            time_ms: b.id.first_seq,
            accept_ms: b.id.first_seq,
        };
        let lsn = log.append(&[(m, &b.bytes[..])]).unwrap();
        live.mark_durable(&b, lsn);
    }
    live.absorb();
    live.checkpoint().unwrap();
    let absorbed = live.absorbed_end();
    assert!(absorbed > 0 && absorbed < 27);
    let steps = |db: Db, chunk| {
        let rec = Recovery::default();
        let (s, said) = logged(|| Store::replay(log.reader(), db, chunk, &rec));
        assert_eq!(s.unwrap().totals().0, 27);
        assert_eq!(rec.status(), None, "over");
        let lines: Vec<&str> = said.lines().collect();
        assert_eq!(lines.len(), 2, "{said}");
        assert_eq!(field(lines[0], "phase"), Some("index replay"));
        assert_eq!(field(lines[1], "phase"), Some("deletes"));
        assert_eq!(field(lines[1], "steps"), Some("2"), "both deletes");
        field(lines[0], "steps").unwrap().parse::<u64>().unwrap()
    };
    for chunk in [1, 4, 1 << 16] {
        assert_eq!(steps(Db::memory(), chunk), 27);
        assert_eq!(steps(db.share(), chunk), 27 - absorbed);
    }
    // the deletes a start applies again (`Node::open_with` removes their objects), each
    // with the epoch its stream is deleted below and the time its event carries
    let deletes = live.deletes().unwrap();
    let named: Vec<(&str, u64)> = deletes.iter().map(|d| (d.0.as_str(), d.1)).collect();
    assert_eq!(named, [("gone", 2), ("gone", 3)]);
    let gone = LogId {
        stream: "gone".into(),
        ..id.clone()
    };
    assert_eq!(live.begins(&gone), (0, 3), "deleted below 3");
}
