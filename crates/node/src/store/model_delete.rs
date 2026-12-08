use super::*;
use crate::proto::{batch_ident, encode_log_key};
use icecore_storage::record::Meta;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Op {
    /// a batch of the log with this epoch, at this sequence
    Reserve(u64, u64),
    Durable(prop::sample::Index),
    Delete(u64),
    /// absorbed, a checkpoint, then every stream that can leaves RAM
    Doze,
    /// a crash and a restart: the checkpoint, then the log past it. `true`: a reserved
    /// batch had reached the log, and was not marked durable yet
    Crash(bool),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            5 => (1u64..4, 0u64..4).prop_map(|(e, q)| Op::Reserve(e, q)),
            4 => any::<prop::sample::Index>().prop_map(Op::Durable),
            2 => (0u64..5).prop_map(Op::Delete),
            2 => Just(Op::Doze),
            1 => any::<bool>().prop_map(Op::Crash),
        ],
        1..40,
    )
}

fn batch(stream: &str, epoch: u64, seq: u64) -> Batch {
    let log = LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch,
    };
    Batch::parse(Batch::encode(&log, seq, &[(seq, &[7u8; 30][..])]).unwrap()).unwrap()
}

/// Writes the batch to the log, under its log's key or its replacing key.
fn write(log: &mut icecore_storage::Log, b: &Batch, replacing: bool) -> (Lsn, Meta) {
    let m = Meta {
        key: match replacing {
            true => crate::proto::encode_replacing_key(&b.id.log),
            false => encode_log_key(&b.id.log),
        },
        first_seq: b.id.first_seq,
        count: b.count,
        tag: batch_ident(&b.bytes),
        time_ms: log.next_lsn(),
        accept_ms: log.next_lsn(),
    };
    (log.append(&[(m.clone(), &b.bytes[..])]).unwrap(), m)
}

fn log_it(log: &mut icecore_storage::Log, s: &Store, b: &Batch) -> (Lsn, Meta) {
    let (lsn, m) = write(log, b, false);
    s.mark_durable(b, lsn);
    (lsn, m)
}

/// A batch of the floors' stream that deletes `stream` below `epoch`.
fn floor_batch(seq: u64, stream: &str, epoch: u64) -> Batch {
    let log = LogId {
        stream: FLOORS.into(),
        writer: "node-0".into(),
        epoch: 1,
    };
    let e = encode_floor(stream, epoch);
    Batch::parse(Batch::encode(&log, seq, &[(0, &e[..])]).unwrap()).unwrap()
}

#[test]
fn a_delete_counts_what_it_forgot_and_the_cleaner_copies_nothing_of_a_deleted_log() {
    // Why: the cleaner copies forward what a stream still retains, and asks again for each
    // record just before it copies (`Store::retains`). A record of a deleted log must not
    // be copied into a newer segment, where it would outlive the bytes the delete left to
    // be dropped; one at or above the floor still is.
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    c.spares = 0;
    let mut log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    let mut at = vec![];
    for (epoch, seq) in [(1, 0), (1, 1), (2, 0), (3, 0)] {
        let b = batch("s", epoch, seq);
        assert!(matches!(s.reserve(&b), Reserve::New));
        at.push(log_it(&mut log, &s, &b));
    }
    assert!(at.iter().all(|(lsn, m)| s.retains(*lsn, m)));
    assert_eq!(s.set_floor("s", 2), 2, "the two of epoch 1, in RAM");
    assert_eq!(s.set_floor("s", 2), 0, "once");
    let live: Vec<bool> = at.iter().map(|(lsn, m)| s.retains(*lsn, m)).collect();
    assert_eq!(live, [false, false, true, true]);
}

#[test]
fn a_delete_dooms_the_log_to_the_stream_s_last_record_or_all_of_it_if_it_holds_none() {
    // Why: the cleaner rewrites the log past what a delete dooms within the deletion
    // bound (the Followed model in crates/models/src/deletes.rs), and the further that is the more it copies. A
    // delete dooms the log to the deleted log's last record and no further, when its
    // records are in the order the node took them; a log that holds nothing here (its
    // batches trimmed or deleted before) may have records anywhere in the log,
    // and dooms all of it. Each with the delete's time, the oldest first.
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    (c.segment_size, c.spares) = (1 << 20, 0);
    let mut log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    let mut at = vec![];
    for (stream, seq) in [("s", 0), ("s", 1), ("t", 0), ("t", 1)] {
        let b = batch(stream, 1, seq);
        assert!(matches!(s.reserve(&b), Reserve::New));
        at.push(log_it(&mut log, &s, &b).0);
    }
    assert_eq!(s.doomed_to(u64::MAX), None);
    let before = now_ms();
    assert_eq!(s.set_floor("s", 2), 2);
    assert_eq!(
        s.doomed_to(u64::MAX),
        Some(at[1]),
        "s's last record, not t's"
    );
    assert_eq!(
        s.doomed_to(before - 1),
        None,
        "not by a time before the delete"
    );
    let made = s.oldest_doomed().unwrap();
    assert!((before..=now_ms()).contains(&made));
    // (its log holds nothing now: what it held since it came to RAM is its range still)
    assert_eq!(s.set_floor("s", 3), 0);
    assert_eq!(s.doomed_to(u64::MAX), Some(at[1]));
    assert_eq!(s.oldest_doomed(), Some(made));
    // a drop of the log's head takes the steps below it, and the spares are still to be
    // scrubbed: only a scrub, of what was there when it began, ends that
    s.trim(at[1] + 1);
    assert_eq!(s.doomed_to(u64::MAX), None);
    assert_eq!(
        s.oldest_doomed(),
        Some(made),
        "the spares are still to scrub"
    );
    s.scrubbed(Some(made + 1));
    assert_eq!(
        s.oldest_doomed(),
        Some(made),
        "a scrub begun before another delete"
    );
    s.scrubbed(s.residue());
    assert_eq!(s.oldest_doomed(), None);
}

#[test]
fn a_log_that_holds_nothing_and_was_not_seen_since_the_start_dooms_all_of_the_log() {
    // Why: a log trimmed whole (its own retention, its pack) before a restart may have
    // records anywhere in the log; nothing in RAM says where, so its delete dooms the
    // log so far, and no more than that.
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    (c.segment_size, c.spares) = (1 << 20, 0);
    let mut log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    for (stream, seq) in [("s", 0), ("t", 0), ("t", 1)] {
        let b = batch(stream, 1, seq);
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(&mut log, &s, &b);
    }
    let ix = s.inner.lock().ix[&LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    }];
    let end = log.reader().next_lsn() - 1;
    {
        let mut g = s.inner.lock();
        let l = &mut g.logs.0.get_mut(&ix).unwrap();
        l.top = 0; // (as a summary written before version 8 has it)
        l.ooo = true;
    }
    assert_eq!(s.set_floor("s", 2), 1);
    assert_eq!(s.doomed_to(u64::MAX), Some(end));
}

#[test]
fn a_batch_of_a_deleted_log_durable_after_the_delete_is_doomed_from_then() {
    // Why: a batch reserved before its log's delete is written after it, and is
    // forgotten as it is indexed (the Delete model in crates/models/src/mesh_a.rs, Recheck); its bytes are in the
    // log all the same, past what the delete doomed, and must go within the bound too.
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    (c.segment_size, c.spares) = (1 << 20, 0);
    let mut log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    // (another stream deleted earlier: the late batch is doomed at its own delete's time,
    // not the oldest)
    let other = batch("o", 1, 0);
    assert!(matches!(s.reserve(&other), Reserve::New));
    let o = log_it(&mut log, &s, &other).0;
    let set_floor = |stream: &str, at: u64| {
        let mut g = s.inner.lock();
        g.set_floor(&s.db, &s.reader, stream, 2, at)
    };
    assert_eq!(set_floor("o", 1_000), 1);
    let first = batch("s", 1, 0);
    assert!(matches!(s.reserve(&first), Reserve::New));
    let at = log_it(&mut log, &s, &first).0;
    let late = batch("s", 1, 1);
    assert!(matches!(s.reserve(&late), Reserve::New));
    assert_eq!(set_floor("s", 2_000), 1);
    assert_eq!(s.doomed_to(u64::MAX), Some(at));
    let (lsn, m) = log_it(&mut log, &s, &late);
    assert!(!s.retains(lsn, &m));
    assert_eq!(s.doomed_to(u64::MAX), Some(lsn));
    assert_eq!(s.doomed_to(1_999), Some(o), "doomed at its delete's time");
}

#[test]
fn a_delete_of_a_stream_out_of_ram_dooms_the_log_to_its_last_segment_s_end() {
    // Why: what a stream holds in absorbed segments is known by segment, not by record:
    // the log is doomed to the end of the last segment that holds the deleted log, and
    // no further (the cleaner copies what is past it for nothing).
    let dir = tempfile::tempdir().unwrap();
    let (log, s) = dormant(&dir, 6);
    let segs = log.segments().0;
    let holds = segs.iter().find(|g| (g.base..g.end).contains(&5)).unwrap();
    assert!(
        segs.last().unwrap().end > holds.end,
        "the filler's segments are later"
    );
    assert_eq!(s.set_floor("s", 2), 6);
    assert_eq!(s.doomed_to(u64::MAX), Some(holds.end - 1));
}

/// A store over tiny segments with `n` batches of s/w epoch 1, all absorbed and out of RAM.
fn dormant(dir: &tempfile::TempDir, n: u64) -> (icecore_storage::Log, Store) {
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    (c.segment_size, c.spares) = (4096 + 400, 0);
    let mut log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    // (then another stream's, so the segments holding all of s/w are sealed)
    for (stream, seq) in (0..n)
        .map(|q| ("s", q))
        .chain((0..8).map(|q| ("filler", q)))
    {
        let b = batch(stream, 1, seq);
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(&mut log, &s, &b);
    }
    s.absorb();
    s.checkpoint().unwrap();
    s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    (log, s)
}

#[test]
fn a_stream_whose_summary_does_not_read_is_left_as_it_is() {
    // Why: a delete of a stream out of RAM reads its summary first. If that read fails,
    // nothing is known of the stream: writing a floor for it would replace its summary
    // with an empty one, and its logs and totals would be lost. The delete is not applied
    // (and logged); the stream answers as before once its summary reads again.
    let dir = tempfile::tempdir().unwrap();
    let (_log, s) = dormant(&dir, 12);
    assert!(!s.streams_in_ram().contains(&"s".to_string()), "out of RAM");
    s.db.set_failpoint(Some("summary:read"));
    assert_eq!(s.set_floor("s", 2), 0);
    s.db.set_failpoint(None);
    s.checkpoint().unwrap();
    assert_eq!(
        (s.floor("s"), s.tail(0, Some("s"), 1 << 20).unwrap().0.len()),
        (0, 12)
    );
    assert_eq!(s.frontiers(Some("s"))[0].high, 12);
    // and then it deletes
    assert_eq!(s.set_floor("s", 2), 12);
    assert_eq!(
        (s.floor("s"), s.tail(0, Some("s"), 1 << 20).unwrap().0.len()),
        (2, 0)
    );
    // a feed of every stream, with both streams out of RAM again: their floors are read
    // from their summaries, the deleted one's and the other's
    s.checkpoint().unwrap();
    s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(!s.streams_in_ram().contains(&"s".to_string()), "out of RAM");
    let fed: Vec<String> = (s.tail(0, None, 1 << 20).unwrap().0.into_iter())
        .map(|b| b.id.log.stream)
        .collect();
    assert!(
        !fed.is_empty() && fed.iter().all(|x| x == "filler"),
        "{fed:?}"
    );
}

#[test]
fn a_segment_whose_index_does_not_read_serves_nothing_of_a_deleted_log_all_the_same() {
    // Why: forgetting a log's absorbed batches reads their segments' indexes, for the
    // totals. An index that does not read must not leave the batches served: nothing below
    // a floor is served, by rule. (Their bytes stay counted until the segment is dropped.)
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = dormant(&dir, 12);
    log.wait_index().unwrap();
    let before = s.stream_bytes("s");
    let mut indexes = vec![];
    for e in std::fs::read_dir(dir.path().join("log")).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "idx") {
            indexes.push((p.clone(), std::fs::read(&p).unwrap()));
            std::fs::File::options()
                .write(true)
                .open(p)
                .unwrap()
                .set_len(0)
                .unwrap();
        }
    }
    let forgot = s.set_floor("s", 2);
    assert!(forgot < 12, "{forgot}: the sealed segments' did not read");
    assert_eq!(s.floor("s"), 2);
    assert!(s.stream_bytes("s") > 0 && s.stream_bytes("s") <= before);
    // (nothing, or an error: the log's index does not read)
    assert!(!s.tail(0, Some("s"), 1 << 20).is_ok_and(|t| !t.0.is_empty()));
    for seq in 0..12 {
        assert!(s.get(&batch("s", 1, seq).id).is_none());
        assert!(matches!(s.reserve(&batch("s", 1, seq)), Reserve::Expired));
    }
    // the indexes read again (the fault was passing): the batches the delete could not
    // forget are still not served, by the reads that walk a segment's index off the lock
    for (p, bytes) in indexes {
        std::fs::write(p, bytes).unwrap();
    }
    assert_eq!(
        s.read("s", 0, 1000).unwrap().0.len(),
        0,
        "the event-time read"
    );
    assert_eq!(
        s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap().0.len(),
        0
    );
    assert_eq!(s.tail(0, Some("s"), 1 << 20).unwrap().0.len(), 0);
    assert_eq!(
        s.read("filler", 0, 1000).unwrap().0.len(),
        8,
        "the index reads"
    );
}

#[test]
fn a_replacement_logged_across_a_delete_is_deleted_with_its_log() {
    // Why: repair replaces bytes a majority does not hold: it checks the batch is there
    // (`replaceable`), awaits the replacement's write, then indexes it (`replace`). A
    // delete in between forgot the batch; the replacement must not bring it back.
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    c.spares = 0;
    let mut log = icecore_storage::Log::open(c).unwrap();
    let s = Store::load(log.reader()).unwrap();
    let (old, kept) = (batch("s", 1, 0), batch("s", 2, 0));
    for b in [&old, &kept] {
        assert!(matches!(s.reserve(b), Reserve::New));
        log_it(&mut log, &s, b);
    }
    let theirs = |epoch| {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch,
        };
        Batch::parse(Batch::encode(&log, 0, &[(0, &[9u8; 30][..])]).unwrap()).unwrap()
    };
    assert!(s.replaceable(&theirs(1)) && s.replaceable(&theirs(2)));
    assert_eq!(s.set_floor("s", 2), 1);
    for epoch in [1, 2] {
        let lsn = write(&mut log, &theirs(epoch), true).0;
        s.replace(&theirs(epoch), lsn);
    }
    // the deleted log's is gone and counted nowhere; the other log's took its batch's place
    assert!(s.get(&old.id).is_none());
    let fed: Vec<u64> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
        .map(|b| b.ident())
        .collect();
    assert_eq!(fed, [theirs(2).ident()]);
    assert_eq!(s.stream_bytes("s"), theirs(2).bytes.len() as u64);
    assert_eq!(s.totals().0, 1);
}

#[test]
fn repair_reads_a_dormant_stream_s_copied_batch_once() {
    // Why: the cleaner's copy of a batch takes its place, and the old record is
    // dead until its segment drops. Repair reads a dormant stream from its summary
    // (`Store::asleep`): that read must pass over the dead record as the woken stream does,
    // or a peer is sent the batch twice.
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = dormant(&dir, 12);
    let old = s.lsns("s")[0];
    let r = log.reader().read(old).unwrap().unwrap();
    let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
    s.moved([(old, lsn, &r.meta, r.payload.len() as u32)]);
    log.seal_active().unwrap();
    s.absorb();
    s.checkpoint().unwrap();
    s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(!s.in_ram("s"), "dormant");
    let id = batch("s", 1, 0).id.log;
    let seqs: Vec<u64> = (s.log_batches(&id, 0, 1 << 20).unwrap().into_iter())
        .map(|b| Batch::parse(b).unwrap().id.first_seq)
        .collect();
    assert_eq!(seqs, (0..12).collect::<Vec<_>>(), "the copy once");
    assert!(!s.in_ram("s"), "read out of RAM");
}

#[test]
fn a_delete_across_the_cleaners_copy_leaves_the_copy_dead() {
    // Why: the cleaner checks a record is retained, awaits its copy's write, then tells
    // the store the batch moved. A delete in between forgot the batch: its copy has no
    // place to take. It must not stop the node (`moved` used to index the old record
    // without looking), nor be served from its new place; another stream's moves as ever.
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = dormant(&dir, 12);
    let copies = ["s", "filler"].map(|stream| {
        let old = s.lsns(stream)[0];
        let r = log.reader().read(old).unwrap().unwrap();
        assert!(s.retains(old, &r.meta));
        (old, r)
    });
    assert_eq!(s.set_floor("s", 2), 12);
    for (old, r) in &copies {
        let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        s.moved([(*old, lsn, &r.meta, r.payload.len() as u32)]);
    }
    assert_eq!(s.tail(0, Some("s"), 1 << 20).unwrap().0.len(), 0);
    assert_eq!((s.stream_bytes("s"), s.totals().0), (0, 8));
    assert_eq!(s.tail(0, Some("filler"), 1 << 20).unwrap().0.len(), 8);
}

#[test]
fn a_floors_record_stored_and_not_applied_is_applied_when_the_node_next_starts() {
    // Why: a node applies a delete when its record becomes durable there. A node that
    // stored the record and did not apply it (its stream's summary did not read at that
    // moment; a node of a version before deletes stores the record as any batch) has a
    // checkpoint that covers the record, so the replay passes over it. Without another
    // look at the floors' records it holds, that node would serve the stream for good.
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = dormant(&dir, 12);
    // (the floors' stream is in RAM from here)
    let first = floor_batch(0, "elsewhere", 5);
    assert!(matches!(s.reserve(&first), Reserve::New));
    log_it(&mut log, &s, &first);
    s.db.set_failpoint(Some("summary:read"));
    let f = floor_batch(1, "s", 2);
    assert!(matches!(s.reserve(&f), Reserve::New));
    log_it(&mut log, &s, &f);
    s.db.set_failpoint(None);
    s.checkpoint().unwrap();
    assert_eq!(
        (s.floor("s"), s.tail(0, Some("s"), 1 << 20).unwrap().0.len()),
        (0, 12),
        "stored, not applied"
    );
    let db = s.db.share();
    drop(s);
    let s = Store::open(log.reader(), db).unwrap();
    // (a stream whose summary already holds its floor is not loaded to learn so)
    let in_ram = s.streams_in_ram();
    assert!(!in_ram.contains(&"elsewhere".to_string()), "{in_ram:?}");
    assert_eq!(
        (s.floor("s"), s.tail(0, Some("s"), 1 << 20).unwrap().0.len()),
        (2, 0)
    );
    assert_eq!((s.floor("elsewhere"), s.floor("filler")), (5, 0));
    assert!(matches!(s.reserve(&batch("s", 1, 12)), Reserve::Expired));
}

#[test]
fn a_feed_waits_at_a_stream_whose_summary_does_not_read() {
    // Why: the feed of every stream reads a dormant stream's floors from its summary. If
    // that read fails, the stream may be deleted for all the feed knows, or not: serving
    // its records could serve what a delete covered, and passing over them would skip
    // them for a subscriber for good. The feed stops at the record and serves it, or
    // not, once the summary reads.
    let dir = tempfile::tempdir().unwrap();
    let (_log, s) = dormant(&dir, 12);
    assert_eq!(s.set_floor("s", 2), 12);
    s.checkpoint().unwrap();
    s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    s.db.set_failpoint(Some("summary:read"));
    let (fed, next) = s.tail(0, None, 1 << 20).unwrap();
    assert_eq!((fed.len(), next), (0, 0));
    s.db.set_failpoint(None);
    let (fed, next) = s.tail(0, None, 1 << 20).unwrap();
    assert!(next > 12 && !fed.is_empty());
    assert!(fed.iter().all(|b| b.id.log.stream == "filler"));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Why: a delete must delete exactly the writer logs below its epoch, for good: what
    /// the node holds of them (in RAM, in absorbed segments, out of RAM), what was reserved
    /// before it and lands after, what a restart replays, and whatever is handed to the
    /// node later. And nothing else: the logs at or above it, and other streams.
    #[test]
    fn a_delete_forgets_the_logs_below_its_epoch_for_good_and_nothing_else(small: bool, ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        c.segment_size = if small { 4096 + 400 } else { 1 << 20 };
        c.spares = 0;
        let mut log_ = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
        let mut s = Store::open(log_.reader(), db).unwrap();
        // another stream, never deleted
        let other = batch("t", 1, 0);
        prop_assert!(matches!(s.reserve(&other), Reserve::New));
        log_it(&mut log_, &s, &other);
        // the reference: (epoch, seq) -> durable, and the floor
        let mut held: BTreeMap<(u64, u64), bool> = BTreeMap::new();
        let (mut floor, mut pending, mut deletes) = (0u64, Vec::<Batch>::new(), 0u64);
        let size = batch("s", 1, 0).bytes.len() as u64;
        for op in ops {
            match op {
                Op::Reserve(epoch, seq) => {
                    let b = batch("s", epoch, seq);
                    let want = match held.get(&(epoch, seq)) {
                        _ if epoch < floor => "expired",
                        Some(_) => "dup",
                        None => "new",
                    };
                    let got = match s.reserve(&b) {
                        Reserve::New => "new",
                        Reserve::Duplicate(_) => "dup",
                        Reserve::Expired => "expired",
                        _ => "other",
                    };
                    prop_assert_eq!(got, want, "epoch {} seq {} floor {}", epoch, seq, floor);
                    if want == "new" {
                        held.insert((epoch, seq), false);
                        pending.push(b);
                    }
                }
                Op::Durable(i) if !pending.is_empty() => {
                    let b = pending.remove(i.index(pending.len()));
                    log_it(&mut log_, &s, &b);
                    let k = (b.id.log.epoch, b.id.first_seq);
                    // reserved before the floor arrived: logged, and deleted with its log
                    if k.0 < floor {
                        held.remove(&k);
                    } else {
                        held.insert(k, true);
                    }
                }
                Op::Delete(epoch) => {
                    // as the node deletes: a record of the floors' stream, applied as it
                    // becomes durable (a second stream's too, and events that are none)
                    let log = LogId { stream: FLOORS.into(), writer: "node-0".into(), epoch: 1 };
                    let evs = [encode_floor("s", epoch), encode_floor("new", 9), b"short".to_vec(),
                        encode_floor("", 9), encode_floor("__own", 9)];
                    let evs: Vec<(u64, &[u8])> = evs.iter().map(|e| (0, &e[..])).collect();
                    let b = Batch::parse(Batch::encode(&log, 8 * deletes, &evs).unwrap()).unwrap();
                    let r = s.reserve(&b);
                    prop_assert!(matches!(r, Reserve::New), "{}", match r {
                        Reserve::Duplicate(_) => "dup".into(),
                        Reserve::Conflict(e) | Reserve::Error(e) => e,
                        _ => "expired".to_string(),
                    });
                    log_it(&mut log_, &s, &b);
                    deletes += 1;
                    floor = floor.max(epoch);
                    // (a pending one stays reserved until it is durable or the node restarts)
                    held.retain(|k, d| !*d || k.0 >= floor);
                }
                Op::Doze => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                }
                Op::Crash(logged) => {
                    // one reserved batch reached the log before the crash: the replay
                    // finds it, and settles it as if it had become durable
                    if let Some(b) = pending.first().filter(|_| logged) {
                        write(&mut log_, b, false);
                        let k = (b.id.log.epoch, b.id.first_seq);
                        held.insert(k, k.0 >= floor);
                    }
                    let db = s.db.share();
                    drop(s);
                    s = Store::open(log_.reader(), db).unwrap();
                    // (the floor is back: from its summary, or from its record replayed)
                    pending.clear();
                    held.retain(|_, d| *d);
                }
                _ => {}
            }
            prop_assert_eq!(s.floor("s"), floor);
            let durable: Vec<(u64, u64)> = held.iter().filter(|x| *x.1).map(|x| *x.0).collect();
            // served: by identity, by the feed in log order, by the event-time read
            for epoch in 1..4 {
                for seq in 0..4 {
                    let id = batch("s", epoch, seq).id;
                    prop_assert_eq!(s.get(&id).is_some(), durable.contains(&(epoch, seq)), "{:?}", id);
                }
            }
            let mut fed: Vec<(u64, u64)> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
                .map(|b| (b.id.log.epoch, b.id.first_seq))
                .collect();
            fed.sort_unstable();
            prop_assert_eq!(&fed, &durable, "the feed");
            prop_assert_eq!(s.read("s", 0, 1000).unwrap().0.len(), durable.len(), "the event-time read");
            // counted: the stream's bytes, the node's batches (the other stream's one too)
            prop_assert_eq!(s.stream_bytes("s"), size * durable.len() as u64);
            prop_assert_eq!(s.totals().0, durable.len() as u64 + 1 + deletes);
            if deletes > 0 {
                prop_assert_eq!((s.floor("new"), s.floor(""), s.floor("__own")), (9, 0, 0));
            }
            prop_assert!(s.get(&other.id).is_some(), "another stream's");
            // a deleted log's frontier lacks nothing: repair asks no peer for it
            for f in s.frontiers(Some("s")).iter().filter(|f| f.log.epoch < floor) {
                prop_assert_eq!(f.contiguous, f.high, "{:?}", f);
            }
        }
    }
}
