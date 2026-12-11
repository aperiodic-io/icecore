use super::*;
use crate::proto::{batch_ident, encode_log_key};
use bytes::Bytes;
use icecore_storage::record::Meta;

struct T {
    _dir: tempfile::TempDir,
    log: icecore_storage::Log,
    s: Store,
}

thread_local! {
    /// Run a test with tiny segments, absorbing after each batch: most of its batches are
    /// then read from disk (the `cold` module reruns every test so).
    static COLD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// And put every stream that can leave RAM out of it after each batch and before each
    /// query (the `dormant` module reruns every test so): its state is then the summary.
    static DOZE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Under `DOZE`: a checkpoint, then every stream with no batch in RAM leaves it.
fn doze(s: &Store) {
    if DOZE.get() {
        s.checkpoint().unwrap();
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            now_ms(),
        );
    }
}

fn store() -> T {
    store_with(if COLD.get() { TINY } else { 1 << 20 })
}

impl T {
    fn durable(&mut self, b: &Batch) {
        self.durable_at(b, now_ms());
    }

    /// `b` logged with append time `time_ms`.
    fn durable_at(&mut self, b: &Batch, time_ms: u64) -> Lsn {
        let m = Meta {
            key: encode_log_key(&b.id.log),
            first_seq: b.id.first_seq,
            count: b.count,
            tag: batch_ident(&b.bytes),
            time_ms,
            accept_ms: time_ms,
        };
        let lsn = self.log.append(&[(m, &b.bytes[..])]).unwrap();
        self.s.mark_durable(b, lsn);
        if COLD.get() {
            self.s.absorb();
        }
        doze(&self.s);
        lsn
    }
}

fn b(writer: &str, epoch: u64, seq: u64, evs: &[(u64, &[u8])]) -> Batch {
    let log = LogId {
        stream: "s".into(),
        writer: writer.into(),
        epoch,
    };
    Batch::parse(Batch::encode(&log, seq, evs).unwrap()).unwrap()
}

#[test]
fn a_batch_logged_at_its_streams_retention_floor_is_kept() {
    // Why: the floor is the oldest age the stream still serves (`kept`), so a batch that
    // becomes durable at it is not below it: another log's batch of the same sequence,
    // logged right after the forgotten one in the same millisecond. Forgotten, it would be
    // an acknowledged batch lost.
    let mut t = store();
    let (x, y) = (b("a", 1, 0, &[(1, b"x")]), b("b", 1, 0, &[(1, b"y")]));
    assert!(matches!(t.s.reserve(&x), Reserve::New));
    t.durable_at(&x, 5);
    assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 1);
    assert!(matches!(t.s.reserve(&y), Reserve::New));
    t.durable_at(&y, 5);
    assert!(t.s.get(&y.id).is_some());
}

/// Why (an earlier change's review): the archive's dedup window goes by when this node took each
/// batch (its record's stamp), by LSN as an archive pass reads it and by identity as a
/// takeover's rebuild does; a batch it holds no record of has none (and is held not).
#[test]
fn a_batch_s_time_is_when_its_record_was_logged() {
    let mut t = store();
    let x = b("a", 1, 0, &[(1, b"x")]);
    assert!(matches!(t.s.reserve(&x), Reserve::New));
    let lsn = t.durable_at(&x, 4_242);
    let read =
        t.s.log_batches_below(&x.id.log, 0, 1 << 20, Lsn::MAX)
            .unwrap();
    assert_eq!(read, [(x.bytes.clone(), lsn)]);
    assert_eq!(t.s.time_at(lsn), Some(4_242));
    assert_eq!(t.s.time_of_batch(&x.id), Some(4_242));
    let other = b("b", 1, 0, &[(1, b"y")]);
    assert_eq!(t.s.time_of_batch(&other.id), None);
}

mod model_times {
    use super::*;

    /// Why (an earlier change's review): a read's batches go with when this node logged each, the times
    /// a reader's dedup window goes by. A time looked up again after the read, by identity,
    /// found none for a stream out of RAM, and the reader's window would go by its own
    /// clock for those: each batch's time is its record's, by the LSN it was read at, of a
    /// stream out of RAM too. The batches are a plain read's.
    #[test]
    fn a_read_s_times_are_its_records_though_its_stream_left_ram() {
        let mut t = store_with(TINY);
        // (then more of another: every batch of `s` is in a sealed segment, and it may go)
        let writes = (0..40).flat_map(|seq| [("s", seq), ("p", seq)]);
        for (i, (s, seq)) in writes.chain((40..80).map(|seq| ("p", seq))).enumerate() {
            let x = on(s, "w", seq);
            t.s.reserve(&x);
            t.durable_at(&x, 1_000 + i as u64);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        let out = Dormancy {
            idle_ms: 0,
            budget: 0,
        };
        t.s.evict(out, 0);
        assert!(!t.s.in_ram("s"));
        let (read, _) =
            (t.s.read_logs_timed("s", &Cursor::new(), 1 << 20, None, &|_| u64::MAX)).unwrap();
        let want: Vec<u64> = (0..40).map(|seq| 1_000 + 2 * seq).collect();
        assert_eq!(read.iter().map(|x| x.1).collect::<Vec<_>>(), want);
        let (plain, _) =
            (t.s.read_logs("s", &Cursor::new(), 1 << 20, None, &|_| u64::MAX)).unwrap();
        assert_eq!(read.into_iter().map(|x| x.0).collect::<Vec<_>>(), plain);
    }
}

#[test]
fn duplicate_and_conflict() {
    let mut t = store();
    let a = b("w", 1, 0, &[(1, b"a"), (2, b"b")]);
    assert!(matches!(t.s.reserve(&a), Reserve::New));
    t.durable(&a);
    match t.s.reserve(&a) {
        Reserve::Duplicate(rx) => assert_eq!(*rx.borrow(), State::Durable),
        _ => panic!("expected duplicate"),
    }
    // same identity, different payload
    assert!(matches!(
        t.s.reserve(&b("w", 1, 0, &[(1, b"a"), (2, b"X")])),
        Reserve::Conflict(_)
    ));
    // same identity, different timestamp only: still a conflict
    assert!(matches!(
        t.s.reserve(&b("w", 1, 0, &[(9, b"a"), (2, b"b")])),
        Reserve::Conflict(_)
    ));
    // partial overlap from either side
    assert!(matches!(
        t.s.reserve(&b("w", 1, 1, &[(1, b"b")])),
        Reserve::Conflict(_)
    ));
    let c = b("w", 1, 5, &[(1, b"c")]);
    assert!(matches!(t.s.reserve(&c), Reserve::New));
    assert!(matches!(
        t.s.reserve(&b("w", 1, 3, &[(1, b"x"), (1, b"y"), (1, b"z")])),
        Reserve::Conflict(_)
    ));
    // different epoch is a different sequence space
    assert!(matches!(
        t.s.reserve(&b("w", 2, 0, &[(1, b"zz")])),
        Reserve::New
    ));
}

#[test]
fn a_duplicate_of_a_pending_batch_learns_how_it_ends() {
    // a retry arriving while the first copy is still being written waits for that write:
    // it must hear the outcome, durable or failed, not hang or assume
    let mut t = store();
    let a = b("w", 1, 0, &[(1, b"a")]);
    let c = b("w", 1, 1, &[(1, b"c")]);
    for x in [&a, &c] {
        assert!(matches!(t.s.reserve(x), Reserve::New));
    }
    let (Reserve::Duplicate(mut ra), Reserve::Duplicate(mut rc)) =
        (t.s.reserve(&a), t.s.reserve(&c))
    else {
        panic!("expected duplicates");
    };
    assert_eq!(*ra.borrow_and_update(), State::Pending);
    t.durable(&a);
    assert_eq!(*ra.borrow(), State::Durable);
    t.s.mark_failed(&c.id);
    assert_eq!(*rc.borrow_and_update(), State::Failed);
    assert!(
        matches!(t.s.reserve(&c), Reserve::New),
        "a failed write is retried"
    );
    t.s.mark_failed(&a.id);
    assert!(
        t.s.has(&a.id, batch_ident(&a.bytes)),
        "a durable batch never fails"
    );
}

#[test]
fn frontier_gaps() {
    let mut t = store();
    for seq in [0u64, 1, 3, 4] {
        let x = b("w", 1, seq, &[(seq, b"x")]);
        assert!(matches!(t.s.reserve(&x), Reserve::New));
        t.durable(&x);
    }
    let f = &t.s.frontiers(None)[0];
    assert_eq!((f.contiguous, f.high), (2, 5));
    let gap = b("w", 1, 2, &[(2, b"x")]);
    assert!(matches!(t.s.reserve(&gap), Reserve::New));
    assert_eq!(
        t.s.frontiers(None)[0].contiguous,
        2,
        "pending batch must not advance frontier"
    );
    t.durable(&gap);
    assert_eq!(t.s.frontiers(None)[0].contiguous, 5);
}

#[test]
fn read_orders_by_event_time_with_deterministic_ties() {
    let mut t = store();
    for x in [
        b("w2", 1, 0, &[(30, b"c"), (10, b"a")]),
        b("w1", 1, 0, &[(10, b"tie"), (20, b"b")]),
    ] {
        t.s.reserve(&x);
        t.durable(&x);
    }
    let pending = b("w3", 1, 0, &[(0, b"invisible")]);
    t.s.reserve(&pending);
    let (ev, cov) = t.s.read("s", 0, 100).unwrap();
    let got: Vec<_> = ev
        .iter()
        .map(|e| (e.event_time_us, e.writer.as_str()))
        .collect();
    assert_eq!(got, vec![(10, "w1"), (10, "w2"), (20, "w1"), (30, "w2")]);
    assert_eq!(cov.len(), 3);
    let (ev, _) = t.s.read("s", 15, 1).unwrap();
    assert_eq!(ev[0].payload, Bytes::from_static(b"b"));
}

#[test]
fn failed_reservation_is_released() {
    let t = store();
    let a = b("w", 1, 0, &[(1, b"a")]);
    t.s.reserve(&a);
    t.s.mark_failed(&a.id);
    assert!(matches!(t.s.reserve(&a), Reserve::New));
}

#[test]
fn trim_forgets_old_batches_but_keeps_frontiers_and_refuses_reingest() {
    let mut t = store();
    let xs: Vec<Batch> = (0..6).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    t.s.trim(3);
    assert_eq!(t.s.totals().0, 3);
    assert!(t.s.get(&xs[1].id).is_none());
    assert!(t.s.get(&xs[4].id).is_some());
    let f = &t.s.frontiers(None)[0];
    assert_eq!((f.contiguous, f.high), (6, 6));
    assert!(matches!(t.s.reserve(&xs[0]), Reserve::Expired));
    assert!(
        t.s.has(&xs[0].id, 0),
        "repair must not fetch expired batches back"
    );
    // repair is served from after the trimmed prefix
    let served = t.s.log_batches(&xs[0].id.log, 0, 1 << 20).unwrap();
    assert_eq!(Batch::parse(served[0].clone()).unwrap().id.first_seq, 3);
    // and a subscriber from the start gets the first kept batch, the one at the floor
    let (got, _) = t.s.tail(0, None, 1 << 20).unwrap();
    let seqs: Vec<u64> = got.iter().map(|b| b.id.first_seq).collect();
    assert_eq!(seqs, [3, 4, 5]);
}

#[test]
fn a_writer_log_that_holds_nothing_leaves_ram_and_keeps_its_frontier() {
    // Why: a producer that restarts begins a new writer log on every stream it writes; one
    // whose batches retention took holds nothing but its frontier, and kept in RAM for good
    // a node grows by every producer start. Out of RAM, its frontier must still
    // refuse a late retry or a repair of what retention forgot, after a restart too, and a
    // writer that goes on goes on from it.
    let mut t = store();
    let xs: Vec<Batch> = (0..3).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    t.s.trim(3);
    let (f, live) = (t.s.frontiers(None), t.s.live_start(Some("s")).1);
    t.s.checkpoint().unwrap();
    assert_eq!(
        t.s.index_stats().logs,
        0,
        "a log that holds nothing stays in RAM"
    );
    assert_eq!(t.s.frontiers(None), f);
    assert_eq!(t.s.live_start(Some("s")).1, live);
    assert!(matches!(t.s.reserve(&xs[0]), Reserve::Expired));
    assert_eq!(t.s.frontier(&xs[0].id.log), f[0]);
    let s = reopen(&t);
    assert_eq!(s.index_stats().logs, 0);
    assert_eq!(s.frontiers(None), f);
    assert!(matches!(s.reserve(&xs[2]), Reserve::Expired));
    assert!(matches!(
        s.reserve(&b("w", 1, 3, &[(3, b"x")])),
        Reserve::New
    ));
}

#[test]
fn a_log_that_took_a_batch_while_it_retired_stays_with_its_newer_floor() {
    // Why: a checkpoint collects a log that holds nothing and writes its record later;
    // meanwhile the log can take a batch that retention takes again, holding nothing once
    // more with a higher floor (the Retire model in crates/models/src/store.rs, `Unchanged`). Out of RAM, it would
    // come back from the older record, and take that batch again as new.
    let mut t = store();
    let xs: Vec<Batch> = (0..4).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
    for x in &xs[..3] {
        t.s.reserve(x);
        t.durable(x);
    }
    t.s.trim(t.s.durable_len());
    let p = t.s.begin_checkpoint();
    assert!(matches!(t.s.reserve(&xs[3]), Reserve::New));
    t.durable(&xs[3]);
    t.s.trim(t.s.durable_len());
    t.s.end_checkpoint(p, Ok(())).unwrap();
    assert_eq!(
        t.s.index_stats().logs,
        1,
        "it changed since it was collected"
    );
    assert!(matches!(t.s.reserve(&xs[3]), Reserve::Expired));
}

#[test]
fn a_log_of_a_stream_given_up_while_it_retired_stays() {
    // Why: the stream given up between the collect and the write voids the record (it holds
    // the stream's `since` then); a log written back to the same frontier since, and taken
    // by retention again, is as it was collected but for that (`BySince`). Out of RAM, it
    // would come back from nothing, and take its batches again as new.
    let mut t = store();
    let xs: Vec<Batch> = (0..3).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    t.s.trim(t.s.durable_len());
    let p = t.s.begin_checkpoint();
    let held = t.s.held("s").unwrap();
    assert!(t.s.release("s", held));
    for x in &xs {
        assert!(matches!(t.s.reserve(x), Reserve::New), "taken again whole");
        t.durable(x);
    }
    t.s.trim(t.s.durable_len());
    t.s.end_checkpoint(p, Ok(())).unwrap();
    assert_eq!(t.s.index_stats().logs, 1, "its stream was given up since");
    assert!(matches!(t.s.reserve(&xs[0]), Reserve::Expired));
}

#[test]
fn tail_never_skips_a_batch_marked_durable_out_of_lsn_order() {
    // LSNs come from the log in order, but tasks mark batches durable in any order
    let mut t = store();
    let xs: Vec<Batch> = (0..3).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
    let mut lsns = vec![];
    for x in &xs {
        t.s.reserve(x);
        let m = Meta {
            key: encode_log_key(&x.id.log),
            first_seq: x.id.first_seq,
            count: 1,
            tag: batch_ident(&x.bytes),
            time_ms: 0,
            accept_ms: 0,
        };
        lsns.push(t.log.append(&[(m, &x.bytes[..])]).unwrap());
    }
    t.s.mark_durable(&xs[0], lsns[0]);
    t.s.mark_durable(&xs[2], lsns[2]); // lsn 2 before lsn 1
    let (got, next) = t.s.tail(0, None, 1 << 20).unwrap();
    assert_eq!(
        got.len(),
        1,
        "only the contiguous prefix is visible to subscribers"
    );
    t.s.mark_durable(&xs[1], lsns[1]);
    let (got, next2) = t.s.tail(next, None, 1 << 20).unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(next2, 3);
    assert_eq!(t.s.durable_len(), 3);
}

/// Why: a batch of a log's run durable at or past the feed's start LSN (its LSN durable
/// before an earlier one) is the feed's to send from its tail: the log is joined at it,
/// not at its run's end, or the feed never sends it (`Store::live_start`).
#[test]
fn a_live_feed_joins_a_log_at_its_batch_durable_past_the_start() {
    let mut t = store();
    let xs: Vec<Batch> = (0..3).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
    let mut lsns = vec![];
    for i in [0, 2, 1] {
        let x = &xs[i];
        t.s.reserve(x);
        let m = Meta {
            key: encode_log_key(&x.id.log),
            first_seq: x.id.first_seq,
            count: 1,
            tag: batch_ident(&x.bytes),
            time_ms: 0,
            accept_ms: 0,
        };
        lsns.push((i, t.log.append(&[(m, &x.bytes[..])]).unwrap()));
    }
    // seq 0 (lsn 0) and seq 1 (lsn 2) durable; seq 2 (lsn 1) not yet: the start is lsn 1,
    // the log's run is 0..2, and seq 1 is past the start
    t.s.mark_durable(&xs[0], lsns[0].1);
    t.s.mark_durable(&xs[1], lsns[2].1);
    let (pos, next) = t.s.live_start(Some("s"));
    assert_eq!(pos, 1);
    assert_eq!(next, HashMap::from([(xs[0].id.log.clone(), 1)]));
}

#[test]
fn a_live_feed_joins_each_log_after_its_run_below_the_start() {
    // the feed's start LSN and each log's next sequence are one snapshot: the log's run
    // stops at its gap (seq 2), even though seq 3 is already durable below the start
    let mut t = store();
    let xs: Vec<Batch> = (0..4).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
    let mut lsns = vec![];
    for i in [0, 1, 3, 2] {
        let x = &xs[i];
        t.s.reserve(x);
        let m = Meta {
            key: encode_log_key(&x.id.log),
            first_seq: x.id.first_seq,
            count: 1,
            tag: batch_ident(&x.bytes),
            time_ms: 0,
            accept_ms: 0,
        };
        lsns.push((i, t.log.append(&[(m, &x.bytes[..])]).unwrap()));
    }
    for &(i, lsn) in &lsns[..3] {
        t.s.mark_durable(&xs[i], lsn); // seq 2 (lsn 3) is not durable yet
    }
    let (pos, next) = t.s.live_start(Some("s"));
    assert_eq!(pos, 3);
    assert_eq!(next, HashMap::from([(xs[0].id.log.clone(), 2)]));
    assert!(t.s.live_start(Some("other")).1.is_empty());
    let log = &xs[0].id.log;
    assert_eq!(
        t.s.durable_below(log, 3, pos),
        Some(4),
        "above the gap, below the start"
    );
    assert_eq!(
        t.s.durable_below(log, 3, 2),
        None,
        "the tail from 2 returns it"
    );
    assert_eq!(t.s.durable_below(log, 2, pos), None, "not durable");
}

#[test]
fn load_rebuilds_from_the_log() {
    let mut t = store();
    let xs: Vec<Batch> = (0..4)
        .map(|i| b(&format!("w{}", i % 2), 1, i / 2, &[(i, b"payload")]))
        .collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    let r = t.log.reader();
    let s2 = Store::load(r.clone()).unwrap();
    assert_eq!(s2.totals(), t.s.totals());
    assert_eq!(s2.frontiers(None), t.s.frontiers(None));
    assert_eq!(s2.get(&xs[3].id).unwrap().bytes, xs[3].bytes);
}

impl T {
    fn log_only(&mut self, x: &Batch, crc: u64) {
        let m = Meta {
            key: encode_log_key(&x.id.log),
            first_seq: x.id.first_seq,
            count: x.count,
            tag: crc,
            time_ms: 0,
            accept_ms: 0,
        };
        self.log.append(&[(m, &x.bytes[..])]).unwrap();
    }
    fn reload(&self) -> anyhow::Result<Store> {
        let r = self.log.reader();
        Store::load(r.clone())
    }
}

#[test]
fn load_keeps_a_batch_logged_twice_once_and_refuses_conflicting_ones() {
    let mut t = store();
    let a = b("w", 1, 0, &[(1, b"a"), (2, b"bb")]);
    let crc = batch_ident(&a.bytes);
    t.log_only(&a, crc);
    t.log_only(&a, crc); // a repair raced a replicate
    let s = t.reload().unwrap();
    assert_eq!(s.totals(), (1, 2, a.bytes.len() as u64));
    assert!(
        matches!(s.reserve(&a), Reserve::Duplicate(_)),
        "retry after restart"
    );
    assert!(s.has(&a.id, crc));
    // same first_seq, other content
    let mut t = store();
    t.log_only(&a, crc);
    t.log_only(&a, crc ^ 1);
    assert!(t.reload().is_err());
    // a later first_seq inside the stored batch
    let mut t = store();
    t.log_only(&a, crc);
    t.log_only(&b("w", 1, 1, &[(1, b"x")]), 7);
    assert!(t.reload().is_err());
    // adjacent batches are fine
    let mut t = store();
    t.log_only(&a, crc);
    let c = b("w", 1, 2, &[(1, b"x")]);
    t.log_only(&c, batch_ident(&c.bytes));
    assert_eq!(t.reload().unwrap().totals().0, 2);
}

#[test]
fn a_replacing_record_takes_a_conflicting_batchs_place_at_load() {
    // Why: a node that held bytes a majority does not logs the majority's batch with a
    // replacing key; a restart must keep the replacement, not refuse the log
    let replacing = |t: &mut T, x: &Batch| {
        let m = Meta {
            key: crate::proto::encode_replacing_key(&x.id.log),
            first_seq: x.id.first_seq,
            count: x.count,
            tag: x.ident(),
            time_ms: 0,
            accept_ms: 0,
        };
        t.log.append(&[(m, &x.bytes[..])]).unwrap();
    };
    let y = b("w", 1, 0, &[(1, b"y"), (2, b"yy")]);
    let x = b("w", 1, 0, &[(1, b"x"), (2, b"xx")]);
    let mut t = store();
    t.log_only(&y, y.ident());
    replacing(&mut t, &x);
    let s = t.reload().unwrap();
    assert_eq!(s.get(&x.id).unwrap().bytes, x.bytes);
    assert_eq!(s.totals(), (1, 2, x.bytes.len() as u64));
    assert!(matches!(s.reserve(&x), Reserve::Duplicate(_)));
    // a replacement over another range is still a conflict
    let mut t = store();
    t.log_only(&y, y.ident());
    replacing(&mut t, &b("w", 1, 0, &[(1, b"x")]));
    assert!(t.reload().is_err());
    // one whose original retention already dropped is an ordinary batch
    let mut t = store();
    replacing(&mut t, &x);
    assert_eq!(t.reload().unwrap().totals().0, 1);
}

#[test]
fn a_replacement_takes_the_batchs_place_and_the_feed_steps_over_it() {
    let mut t = store();
    // an earlier batch still on its way to disk holds the feed back
    let p = b("v", 1, 0, &[(1, b"p")]);
    assert!(matches!(t.s.reserve(&p), Reserve::New));
    let p_lsn = t.log.append(&[(Meta::default(), &p.bytes[..])]).unwrap();
    let y = b("w", 1, 0, &[(1, b"y")]);
    t.s.reserve(&y);
    t.durable(&y);
    assert_eq!(t.s.durable_len(), 0);
    let x = b("w", 1, 0, &[(1, b"x")]);
    assert!(t.s.replaceable(&x));
    assert!(!t.s.replaceable(&y), "the same bytes");
    assert!(
        !t.s.replaceable(&b("w", 1, 0, &[(1, b"x"), (2, b"z")])),
        "another range"
    );
    assert!(
        !t.s.replaceable(&b("v", 1, 0, &[(1, b"q")])),
        "still pending"
    );
    assert!(
        !t.s.replaceable(&b("u", 1, 0, &[(1, b"q")])),
        "nothing there"
    );
    let lsn = t.log.append(&[(Meta::default(), &x.bytes[..])]).unwrap();
    t.s.replace(&x, lsn);
    assert_eq!(t.s.get(&x.id).unwrap().bytes, x.bytes);
    assert_eq!(t.s.totals(), (1, 1, x.bytes.len() as u64));
    t.s.mark_durable(&p, p_lsn);
    assert_eq!(t.s.durable_len(), lsn + 1, "past the replaced batch's LSN");
    let budget = (p.bytes.len() + x.bytes.len()) as u64;
    assert_eq!(
        t.s.trim_stream("s", Some(budget), None, 0),
        0,
        "the stream counts the replacement's bytes, not the old batch's"
    );
    let (fed, _) = t.s.tail(0, None, 1 << 20).unwrap();
    let fed: Vec<_> = fed.iter().map(|b| b.bytes.clone()).collect();
    assert_eq!(fed, [p.bytes.clone(), x.bytes.clone()]);
}

#[test]
fn a_replacement_of_an_absorbed_batch_hides_it_on_disk_too() {
    // Why: an absorbed batch is read from its segment's index file, where its record stays.
    // Its replacement must hide it from every read and keep the totals exact, also after a
    // restart and once the replacement is absorbed too
    let mut t = store_with(TINY);
    let xs: Vec<Batch> = (0..6).map(|i| b("w", 1, i, &[(1, b"y")])).collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    t.s.absorb();
    assert!(!t.s.inner.lock().order.contains_key(&0), "absorbed");
    let before = t.s.totals();
    let x = b("w", 1, 0, &[(1, b"x")]);
    assert!(t.s.replaceable(&x));
    let m = Meta {
        key: crate::proto::encode_replacing_key(&x.id.log),
        first_seq: 0,
        count: 1,
        tag: x.ident(),
        time_ms: now_ms(),
        accept_ms: now_ms(),
    };
    let lsn = t.log.append(&[(m, &x.bytes[..])]).unwrap();
    // what the stream holds in its absorbed segments loses the batch replaced, the events
    // of its totals too
    let cold = |s: &Store| {
        let g = s.inner.lock();
        let cold = g.streams.get("s").unwrap().cold.values();
        cold.fold((0, 0), |a, c| (a.0 + c.batches, a.1 + c.events))
    };
    let (n, e) = cold(&t.s);
    t.s.replace(&x, lsn);
    assert_eq!(cold(&t.s), (n - 1, e - 1));
    let check = |s: &Store, when: &str| {
        assert_eq!(s.get(&x.id).unwrap().bytes, x.bytes, "{when}");
        assert_eq!(s.totals(), before, "{when}");
        assert_eq!(drain(s, "s", Cursor::new(), 1 << 20).0.len(), 6, "{when}");
        let (first, _) = s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap();
        assert_eq!(
            first,
            std::slice::from_ref(&x.bytes),
            "{when}: seq 0 first, its replacement"
        );
        let (fed, _) = s.tail(0, None, 1 << 20).unwrap();
        assert_eq!(fed.len(), 6, "{when}");
        assert!(fed.iter().all(|b| b.bytes != xs[0].bytes), "{when}");
        assert_eq!(s.read("s", 0, 100).unwrap().0.len(), 6, "{when}");
        assert!(matches!(s.reserve(&x), Reserve::Duplicate(_)), "{when}");
    };
    check(&t.s, "replaced");
    check(&t.reload().unwrap(), "after a restart");
    // the stream's bytes are exact: one byte under its total trims its oldest batch only
    let one = xs[1].bytes.len() as u64;
    assert_eq!(t.s.trim_stream("s", Some(before.2 - 1), None, 0), 1);
    assert_eq!(t.s.totals(), (5, 5, before.2 - one));
    for i in 6..12 {
        let z = b("w", 1, i, &[(1, b"z")]);
        t.s.reserve(&z);
        t.durable(&z);
    }
    t.s.absorb();
    assert_eq!(t.s.trim_stream("s", Some(t.s.totals().2), None, 0), 0);
    // (seq 1 forgotten: a cursor passes over it, and reads seq 0, held below it)
    assert_eq!(drain(&t.s, "s", Cursor::new(), 1 << 20).0.len(), 11);
    assert!(t.s.get(&x.id).is_some_and(|b| b.bytes == x.bytes));
    // dropping the replaced batch's segment subtracts its segment's exact totals
    let floor = t.log.retain(Some(1), None).unwrap();
    assert!(floor > 1, "the replaced batch's segment dropped");
    t.s.trim(floor);
    assert_eq!(t.s.totals(), t.reload().unwrap().totals());
}

#[test]
fn a_streams_totals_per_segment_give_their_room_back_as_the_segments_go() {
    // Why: a stream keeps its totals per sealed segment in a sorted vector, which keeps
    // its room when retention drops them: a warm stream once in many segments held it
    // while in RAM, which the hot budget does not count (`cost`), as a log's ranges did
    // before `Log::uncold` gave theirs back.
    let mut t = store_with(TINY);
    for i in 0..40 {
        let x = b("w", 1, i, &[(i, &[7u8; 300][..])]);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    let room = |s: &Store| {
        let mut g = s.inner.lock();
        let st = g.streams.get_mut("s").unwrap();
        let v = std::mem::take(&mut st.cold).into_tuple_vec();
        let r = (v.len(), v.capacity());
        st.cold = litemap::LiteMap::from_sorted_store_unchecked(v);
        r
    };
    let (n, cap) = room(&t.s);
    assert!(n >= 16, "the stream is in many segments");
    // (one segment's going leaves the room be: no new room each segment, and again at the
    // next one the stream is absorbed into, under the store's lock)
    t.s.trim(t.s.reader.sealed()[0].1);
    assert_eq!(room(&t.s), (n - 1, cap), "one segment went");
    let floor = t.log.retain(Some(2 * TINY), None).unwrap();
    t.s.trim(floor);
    let (n, cap) = room(&t.s);
    assert!(
        cap <= 4 * n,
        "the totals of {n} segments hold room for {cap}"
    );
}

#[test]
fn a_seek_finds_a_batch_logged_at_exactly_the_time_asked() {
    // Why: a seek skips an absorbed segment whose newest batch is older than the time asked;
    // a batch logged at exactly that time (its segment's newest) is where the cursor starts
    let mut t = store_with(TINY);
    let xs: Vec<Batch> = (0..8).map(|i| on("s", "w", i)).collect();
    for (i, x) in xs.iter().enumerate() {
        let m = Meta {
            key: encode_log_key(&x.id.log),
            first_seq: x.id.first_seq,
            count: 1,
            tag: batch_ident(&x.bytes),
            time_ms: 1000 * (i as u64 + 1),
            accept_ms: 1000 * (i as u64 + 1),
        };
        t.log.append(&[(m, &x.bytes[..])]).unwrap();
    }
    let s = t.reload().unwrap();
    assert!(s.inner.lock().order.len() < xs.len(), "mostly absorbed");
    for (i, x) in xs.iter().enumerate() {
        let c = s.cursor_at("s", 1000 * (i as u64 + 1));
        assert_eq!(c[&x.id.log], x.id.first_seq, "seek to batch {i}'s time");
    }
}

#[test]
fn trim_keeps_totals_and_the_boundary_batch_exact() {
    let mut t = store();
    let xs: Vec<Batch> = (0..6).map(|i| b("w", 1, i, &[(i, b"xyz")])).collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    t.s.trim(3);
    let len = xs[0].bytes.len() as u64;
    assert_eq!(t.s.totals(), (3, 3, 3 * len));
    // the first kept batch is a duplicate, not expired, and needs its own checksum
    assert!(matches!(t.s.reserve(&xs[3]), Reserve::Duplicate(_)));
    assert!(t.s.has(&xs[3].id, batch_ident(&xs[3].bytes)));
    assert!(!t.s.has(&xs[3].id, 0));
}

#[test]
fn has_needs_a_durable_copy_with_the_same_checksum() {
    let mut t = store();
    let a = b("w", 1, 0, &[(1, b"a")]);
    let crc = batch_ident(&a.bytes);
    t.s.reserve(&a);
    assert!(!t.s.has(&a.id, crc), "reserved is not durable");
    t.durable(&a);
    assert!(t.s.has(&a.id, crc));
    assert!(!t.s.has(&a.id, crc ^ 1));
    let other = b("v", 1, 0, &[(1, b"a")]);
    assert!(!t.s.has(&other.id, crc));
}

#[test]
fn tail_stops_near_max_bytes_and_frontiers_filter_by_stream() {
    let mut t = store();
    let xs: Vec<Batch> = (0..10).map(|i| b("w", 1, i, &[(i, &[7; 100])])).collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    let one = xs[0].bytes.len();
    let (got, next) = t.s.tail(0, None, 3 * one).unwrap();
    assert_eq!((got.len(), next), (3, 3));
    assert_eq!(t.s.frontiers(Some("s")).len(), 1);
    assert!(t.s.frontiers(Some("other")).is_empty());
}

fn on(stream: &str, writer: &str, seq: u64) -> Batch {
    let log = LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: 1,
    };
    Batch::parse(Batch::encode(&log, seq, &[(seq, &[9u8; 100][..])]).unwrap()).unwrap()
}

#[test]
fn a_stream_trims_to_its_own_byte_budget_and_leaves_others_alone() {
    let mut t = store();
    let a: Vec<Batch> = (0..10).map(|i| on("a", "w", i)).collect();
    let b: Vec<Batch> = (0..10).map(|i| on("b", "w", i)).collect();
    for i in 0..10 {
        for x in [&a[i], &b[i]] {
            t.s.reserve(x);
            t.durable(x);
        }
    }
    let one = a[0].bytes.len() as u64;
    assert_eq!(t.s.trim_stream("a", Some(3 * one), None, 0), 7);
    assert!(t.s.get(&a[6].id).is_none() && t.s.get(&a[7].id).is_some());
    assert!(t.s.get(&b[0].id).is_some(), "stream b keeps everything");
    assert_eq!(t.s.totals().0, 13);
    assert_eq!(t.s.totals().2, 13 * one);
    assert!(
        matches!(t.s.reserve(&a[2]), Reserve::Expired),
        "a trimmed batch is not re-ingested"
    );
    assert!(
        matches!(t.s.reserve(&a[6]), Reserve::Expired),
        "the last trimmed one neither"
    );
    let f = t.s.frontiers(Some("a"));
    assert_eq!((f[0].contiguous, f[0].high), (10, 10));
    // already within budget: nothing more goes
    assert_eq!(t.s.trim_stream("a", Some(3 * one), None, 0), 0);
}

#[test]
fn a_stream_trims_batches_older_than_its_age_limit() {
    let mut t = store();
    let a: Vec<Batch> = (0..4).map(|i| on("a", "w", i)).collect();
    for x in &a {
        t.s.reserve(x);
        t.durable(x);
    }
    let now = now_ms();
    assert_eq!(
        t.s.trim_stream("a", None, Some(60_000), now),
        0,
        "all are seconds old"
    );
    assert_eq!(t.s.trim_stream("a", None, Some(60_000), now + 61_000), 4);
    assert_eq!(t.s.totals().0, 0);
}

#[test]
fn an_empty_sealed_segment_hides_none_of_the_batches_after_it() {
    // Why: a restart with a larger `segment_size` finds the old, smaller, empty active file.
    // Rolled for a group it cannot hold (it grows now, `Log::grow_empty`), it was a sealed
    // segment with no record that starts where the next one does. The store reads an
    // absorbed segment by its base; read there, the empty one lost a writer's every batch
    // of the next, though all of it was on disk.
    let dir = tempfile::tempdir().unwrap();
    let open = |size| {
        let mut c = icecore_storage::Config::new(dir.path());
        (c.segment_size, c.spares) = (size, 0);
        icecore_storage::Log::open(c).unwrap()
    };
    drop(open(TINY));
    let log = open(1 << 20);
    let s = Store::load(log.reader()).unwrap();
    let mut t = T {
        _dir: tempfile::tempdir().unwrap(),
        log,
        s,
    };
    let big = |w: &str, seq| {
        let log = LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        };
        Batch::parse(Batch::encode(&log, seq, &[(seq, &[7u8; 1000][..])]).unwrap()).unwrap()
    };
    let now = now_ms();
    let w0: Vec<Batch> = (0..40).map(|i| big("w0", i)).collect();
    for x in &w0 {
        t.s.reserve(x);
        t.durable_at(x, now);
    }
    let w1 = big("w1", 0);
    t.s.reserve(&w1);
    t.durable_at(&w1, now);
    t.log.seal_active().unwrap();
    t.log.wait_index().unwrap();
    t.s.absorb();
    assert_eq!(t.s.trim_stream("s", None, Some(60_000), now + 1_000), 0);
    assert!(t.s.get(&w0[0].id).is_some(), "writer w0 keeps its batches");
    assert_eq!(
        t.s.log_batches(&w0[0].id.log, 0, usize::MAX).unwrap().len(),
        40
    );
}

pub(super) fn drain(s: &Store, stream: &str, mut c: Cursor, max: usize) -> (Vec<BatchId>, Cursor) {
    let mut got = vec![];
    loop {
        let (bs, next) = s.read_cursor(stream, &c, max).unwrap();
        if bs.is_empty() {
            return (got, c);
        }
        got.extend(bs.into_iter().map(|b| Batch::parse(b).unwrap().id));
        c = next;
    }
}

#[test]
fn a_cursor_reads_every_batch_once_in_writer_order_in_small_steps() {
    let mut t = store();
    for i in 0..6 {
        for w in ["w1", "w2"] {
            let x = on("s", w, i);
            t.s.reserve(&x);
            t.durable(&x);
        }
    }
    let one = on("s", "w1", 0).bytes.len();
    let (got, c) = drain(&t.s, "s", Cursor::new(), 3 * one);
    assert_eq!(got.len(), 12);
    for w in ["w1", "w2"] {
        let seqs: Vec<u64> = got
            .iter()
            .filter(|id| id.log.writer == w)
            .map(|id| id.first_seq)
            .collect();
        assert_eq!(seqs, (0..6).collect::<Vec<_>>(), "{w}");
    }
    assert_eq!(c.values().copied().collect::<Vec<_>>(), [6, 6]);
    assert!(
        t.s.read_cursor("s", &c, 1 << 20).unwrap().0.is_empty(),
        "nothing more"
    );
}

#[test]
fn a_cursor_from_one_node_resumes_exactly_on_another() {
    // two nodes hold the same batches in different LSN orders
    let (mut a, mut b) = (store(), store());
    let xs: Vec<Batch> = (0..8)
        .flat_map(|i| [on("s", "w1", i), on("s", "w2", i)])
        .collect();
    for x in &xs {
        a.s.reserve(x);
        a.durable(x);
    }
    for x in xs
        .iter()
        .rev()
        .filter(|x| x.id.log.writer == "w2")
        .chain(xs.iter().filter(|x| x.id.log.writer == "w1"))
    {
        b.s.reserve(x);
        b.durable(x);
    }
    let one = xs[0].bytes.len();
    let (first, c) = a.s.read_cursor("s", &Cursor::new(), 5 * one).unwrap();
    let (rest, _) = drain(&b.s, "s", c, 3 * one);
    let mut all: Vec<BatchId> = first
        .into_iter()
        .map(|b| Batch::parse(b).unwrap().id)
        .chain(rest)
        .collect();
    assert_eq!(all.len(), 16, "nothing lost or repeated");
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 16);
}

#[test]
fn a_writers_batch_waits_until_its_predecessor_is_here() {
    let mut t = store();
    let xs: Vec<Batch> = (0..3).map(|i| on("s", "w", i)).collect();
    for x in [&xs[0], &xs[2]] {
        t.s.reserve(x);
        t.durable(x);
    }
    let (got, c) = drain(&t.s, "s", Cursor::new(), 1 << 20);
    assert_eq!(
        got.iter().map(|i| i.first_seq).collect::<Vec<_>>(),
        [0],
        "seq 2 waits for 1"
    );
    t.s.reserve(&xs[1]);
    t.durable(&xs[1]);
    let (got, _) = drain(&t.s, "s", c, 1 << 20);
    assert_eq!(got.iter().map(|i| i.first_seq).collect::<Vec<_>>(), [1, 2]);
}

#[test]
fn the_end_is_past_the_last_durable_batch_of_every_log_not_a_reserved_one() {
    // Why: the end is polled often (an archiver asks for it every 200 ms per caught-up stream), so
    // it is read from each log's last batches instead of the whole stream; it must still be
    // past every durable batch, gaps included, and never past one only reserved.
    let mut t = store();
    let xs: Vec<_> = (0..4).map(|i| on("s", "w", i)).collect();
    for i in [0, 1, 3] {
        t.s.reserve(&xs[i]);
        t.durable(&xs[i]);
    }
    t.s.reserve(&xs[2]); // a gap: reserved, not durable
    let y = on("s", "v", 0);
    t.s.reserve(&y); // a log with nothing durable yet
    let reserved_last = on("s", "w", 4);
    t.s.reserve(&reserved_last);
    let end = t.s.cursor_at("s", u64::MAX);
    let w = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: xs[0].id.log.epoch,
    };
    assert_eq!(
        end.get(&w),
        Some(&4),
        "past seq 3, not past the reserved 4: {end:?}"
    );
    assert_eq!(end.len(), 2, "{end:?}");
    assert!(
        end.values().any(|&v| v == 0),
        "the log with nothing durable starts at 0"
    );
}

#[test]
fn a_cursor_can_start_at_the_end_or_at_a_time() {
    let mut t = store();
    for i in 0..3 {
        let x = on("s", "w", i);
        t.s.reserve(&x);
        t.durable(&x);
    }
    std::thread::sleep(std::time::Duration::from_millis(20));
    let since = now_ms();
    for i in 3..5 {
        let x = on("s", "w", i);
        t.s.reserve(&x);
        t.durable(&x);
    }
    let at = t.s.cursor_at("s", since);
    assert_eq!(
        drain(&t.s, "s", at, 1 << 20)
            .0
            .iter()
            .map(|i| i.first_seq)
            .collect::<Vec<_>>(),
        [3, 4]
    );
    let end = t.s.cursor_at("s", u64::MAX);
    assert!(drain(&t.s, "s", end.clone(), 1 << 20).0.is_empty());
    let x = on("s", "w", 5);
    t.s.reserve(&x);
    t.durable(&x);
    assert_eq!(
        drain(&t.s, "s", end, 1 << 20).0.len(),
        1,
        "the end cursor sees what comes next"
    );
}

/// A start at a time against batches made durable while it is worked out, at every
/// interleaving a busy pair of threads reaches.
mod props_start {
    use super::*;

    /// Why: a reader that starts at a time must read every batch logged at or after it, and a
    /// batch can become durable while the start is worked out (a copy arriving from a peer).
    /// The start scanned the stream for the time and then took the end of each log it found
    /// nothing in, as it was by then: a batch made durable in between was neither found nor
    /// before that end, and the reader skipped it for good (CI: a new group started at a time
    /// polled nothing, `crates/client/tests/sdk.rs`).
    #[test]
    fn a_batch_made_durable_while_a_start_at_a_time_is_found_is_read() {
        for round in 0..300 {
            let mut t = store();
            let (old, new) = (on("s", "w", 0), on("s", "w", 1));
            t.s.reserve(&old);
            t.durable_at(&old, 1);
            t.s.reserve(&new);
            let since = 1000;
            let T { log, s, .. } = &mut t;
            let ats = std::thread::scope(|scope| {
                scope.spawn(|| {
                    let m = Meta {
                        key: encode_log_key(&new.id.log),
                        first_seq: 1,
                        count: new.count,
                        tag: batch_ident(&new.bytes),
                        time_ms: since,
                        accept_ms: since,
                    };
                    let lsn = log.append(&[(m, &new.bytes[..])]).unwrap();
                    s.mark_durable(&new, lsn);
                });
                // (starts asked while the copy lands)
                (0..50).map(|_| s.cursor_at("s", since)).collect::<Vec<_>>()
            });
            for at in ats {
                let read: Vec<u64> = drain(s, "s", at.clone(), 1 << 20)
                    .0
                    .iter()
                    .map(|i| i.first_seq)
                    .collect();
                assert_eq!(read, [1], "round {round}: from {at:?}");
            }
        }
    }
}

mod props_seek {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        /// Why: a seek by time (`?from_time=`, an SDK's `Start::Time`) costs the node what it
        /// reads. A log that stopped before the time asked has nothing to find, and once the
        /// scan waited for it, one seek read the stream to its end. Per log, the cursor is the
        /// first batch logged at or after the time (else the log's end), as a scan of
        /// everything says, on the store as written and as a restart finds it (each log's
        /// newest time rebuilt from its summary); and as written, no segment past the last
        /// log's first such batch is read.
        #[test]
        fn a_seek_finds_what_a_full_scan_does_and_reads_no_segment_past_it(
            appends in prop::collection::vec((0usize..3, 0u64..3), 1..48),
            stop in prop::collection::vec(0usize..48, 3),
        ) {
            let mut t = store_with(TINY);
            // the reference: per writer, (sequence, append time, LSN) of each batch
            let mut held: Vec<Vec<(u64, u64, Lsn)>> = vec![vec![]; 3];
            let mut time = 1;
            for (i, &(w, dt)) in appends.iter().enumerate() {
                time += dt;
                // (a writer stops for good after its append `stop[w]`)
                if i > stop[w] && !held[w].is_empty() {
                    continue;
                }
                let x = on("s", ["a", "b", "c"][w], held[w].len() as u64);
                t.s.reserve(&x);
                let lsn = t.durable_at(&x, time);
                held[w].push((x.id.first_seq, time, lsn));
            }
            t.s.absorb();
            let id = |w: usize| LogId { stream: "s".into(), writer: ["a", "b", "c"][w].into(), epoch: 1 };
            let reads = |s: &Store| s.inner.lock().reads.get() + s.unlocked_reads.load(std::sync::atomic::Ordering::Relaxed);
            // (a restart reads each log's newest time from its segments in its summary,
            // `summary::rebuilt_newest`)
            let reopened = reopen(&t);
            for (i, s) in [&t.s, &reopened].into_iter().enumerate() {
                for at in 0..=time + 1 {
                    let firsts: Vec<(usize, u64, Lsn)> = (0..3)
                        .filter_map(|w| Some((w, held[w].iter().find(|b| b.1 >= at)?)))
                        .map(|(w, b)| (w, b.0, b.2))
                        .collect();
                    let mut want: Cursor = (0..3)
                        .filter(|&w| !held[w].is_empty())
                        .map(|w| (id(w), held[w].len() as u64))
                        .collect();
                    want.extend(firsts.iter().map(|&(w, seq, _)| (id(w), seq)));
                    // what the scan must read: each segment up to the last first batch with a
                    // batch at or after the time, once per log in it
                    let last = firsts.iter().map(|f| f.2).max();
                    let need: u64 = (t.log.reader().sealed().iter())
                        .filter(|&&(base, _)| last.is_some_and(|l| base <= l))
                        .map(|&(base, end)| {
                            let ins = |w: &usize| held[*w].iter().filter(|b| (base..end).contains(&b.2));
                            if (0..3).flat_map(|w| ins(&w)).any(|b| b.1 >= at) {
                                (0..3).filter(|w| ins(w).next().is_some()).count() as u64
                            } else {
                                0
                            }
                        })
                        .sum();
                    let r0 = reads(s);
                    let got = s.cursor_at("s", at);
                    let read = reads(s) - r0;
                    prop_assert_eq!(&got, &want, "at {}", at);
                    // (after a restart a log is bounded by its segments: one that stopped in
                    // a segment shared with a later batch is read on for)
                    prop_assert!(i == 1 || read <= need, "at {}: {} segment reads, {} needed", at, read, need);
                }
            }
        }
    }
}

mod props_log_from {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        /// Why: a feed far behind looks up each batch it sends (`find`), and each lookup read
        /// the log's run from there to the end of its absorbed segment, under the store's lock:
        /// one slow follower held every append and feed of the node. `log_from` reads a
        /// run a page at a time now. Against a reference of every batch by sequence: a visit
        /// from any sequence sees the batches past it in order, across pages, segments that
        /// overlap (late batches) and RAM, and one that stops after `k` saw the first `k`.
        #[test]
        fn a_visit_by_pages_sees_what_the_whole_runs_held(
            n in 0u64..700,
            late in prop::collection::vec(0u64..700, 0..6),
            from in prop::collection::vec(0u64..720, 1..6),
            k in 1usize..200,
        ) {
            let mut t = store_with(64 << 10);
            // in order but for a few held back and logged last: in a later segment than their
            // neighbours, so the segments' ranges of the log overlap
            let held: BTreeSet<u64> = late.into_iter().filter(|&x| x < n).collect();
            for seq in (0..n).filter(|x| !held.contains(x)).chain(held.iter().copied()) {
                let x = on("s", "w", seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
            t.s.absorb();
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let g = t.s.inner.lock();
            let Some((ix, _)) = g.log(&log) else {
                prop_assert_eq!(n, 0);
                return Ok(());
            };
            for from in from {
                let want: Vec<u64> = (from..n).collect();
                let mut got = vec![];
                g.log_from(&t.s.reader, ix, (from, u64::MAX), |s, _| { got.push(s); true }).unwrap();
                prop_assert_eq!(&got, &want, "from {}", from);
                let mut first = vec![];
                g.log_from(&t.s.reader, ix, (from, u64::MAX), |s, _| { first.push(s); first.len() < k }).unwrap();
                prop_assert_eq!(&first[..], &want[..k.min(want.len())], "from {}, {} of them", from, k);
                let found = g.find(&t.s.reader, ix, from).unwrap().map(|e| e.count);
                prop_assert_eq!(found, (from < n).then_some(1), "find {}", from);
            }
        }
    }
}

mod props_gone {
    use super::*;

    proptest::proptest! {
        /// Why: an owner tells a node behind where retention left the log at its source
        /// (F1-2, `Control::Own`'s `gone`; model `skip_trimmed`): each range below it the
        /// node lacks is gone here, so the log is contiguous to the first number at or past
        /// it the node does not hold, every batch the node held is still there, and a
        /// deleted log is left as it is.
        #[test]
        fn what_a_node_lacks_below_gone_goes_and_what_it_holds_stays(
            held in proptest::collection::btree_set(0u64..12, 0..10),
            gone in 0u64..14,
            deleted in proptest::bool::weighted(0.2),
        ) {
            let mut t = store();
            for &q in &held {
                let b = on("s", "w", q);
                t.s.reserve(&b);
                t.durable(&b);
            }
            let log = on("s", "w", 0).id.log;
            if deleted {
                t.s.set_floor("s", 2);
            }
            let before = t.s.frontier(&log).contiguous;
            t.s.gone_below(&log, gone);
            let want = match deleted {
                true => before,
                false => (gone..).find(|q| !held.contains(q)).unwrap().max(before),
            };
            proptest::prop_assert_eq!(t.s.frontier(&log).contiguous, want);
            if !deleted {
                for &q in &held {
                    let ids = t.s.ids(&log, q, 1).unwrap();
                    proptest::prop_assert_eq!(ids.first().map(|x| x.0), Some(q), "{} kept", q);
                }
            }
        }
    }
}

#[test]
fn a_logs_batches_from_a_sequence_serve_repair_and_frontiers_track_gaps() {
    let mut t = store();
    let xs: Vec<Batch> = (0..6).map(|i| on("s", "w", i)).collect();
    for x in xs.iter().filter(|x| x.id.first_seq != 2) {
        t.s.reserve(x);
        t.durable(x);
    }
    let f = &t.s.frontiers(None)[0];
    assert_eq!((f.contiguous, f.high), (2, 6), "a gap at 2");
    let got: Vec<u64> =
        t.s.log_batches(&xs[0].id.log, 1, 1 << 20)
            .unwrap()
            .into_iter()
            .map(|b| Batch::parse(b).unwrap().id.first_seq)
            .collect();
    assert_eq!(got, [1, 3, 4, 5]);
    let one = xs[0].bytes.len();
    assert_eq!(
        t.s.log_batches(&xs[0].id.log, 3, one).unwrap().len(),
        1,
        "bounded by max_bytes"
    );
    t.s.reserve(&xs[2]);
    t.durable(&xs[2]);
    let f = &t.s.frontiers(None)[0];
    assert_eq!((f.contiguous, f.high), (6, 6), "the gap filled");
    t.s.trim_stream("s", Some(0), None, 0);
    let f = &t.s.frontiers(None)[0];
    assert_eq!(
        (f.contiguous, f.high),
        (6, 6),
        "trimmed sequences count as present"
    );
}

#[test]
fn a_cursor_read_stops_at_about_max_bytes() {
    // a subscriber's response is bounded: a long backlog comes in steps, not one frame
    let mut t = store();
    for i in 0..6 {
        let x = on("s", "w", i);
        t.s.reserve(&x);
        t.durable(&x);
    }
    let one = on("s", "w", 0).bytes.len();
    let (bs, c) = t.s.read_cursor("s", &Cursor::new(), 3 * one).unwrap();
    assert_eq!(bs.len(), 3);
    assert_eq!(c.values().copied().collect::<Vec<_>>(), [3]);
}

#[test]
fn a_cursor_inside_a_batch_still_gets_that_batch() {
    // nothing after the cursor is skipped, even where it falls inside a batch
    let mut t = store();
    let xs = [
        b("w", 1, 0, &[(1, b"a"), (2, b"b"), (3, b"c")]),
        b("w", 1, 3, &[(4, b"d"), (5, b"e"), (6, b"f")]),
    ];
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    let c = Cursor::from([(xs[0].id.log.clone(), 1)]);
    let (got, c) = drain(&t.s, "s", c, 1 << 20);
    assert_eq!(got.iter().map(|i| i.first_seq).collect::<Vec<_>>(), [0, 3]);
    assert_eq!(c.values().copied().collect::<Vec<_>>(), [6]);
}

#[test]
fn a_writer_idle_at_its_cursor_does_not_stall_the_others() {
    // the scan starts at the earliest unread batch. Starting at w1's last read batch
    // instead would meet w2's early seq 2 first, block w2, and return nothing, forever
    let mut t = store();
    let (w1, w2) = (|i| on("s", "w1", i), |i| on("s", "w2", i));
    for x in [w1(0), w2(0), w2(2), w2(1)] {
        t.s.reserve(&x);
        t.durable(&x);
    }
    let c = Cursor::from([(w1(0).id.log, 1), (w2(0).id.log, 1)]);
    let (got, _) = drain(&t.s, "s", c, 1 << 20);
    let got: Vec<_> = got
        .iter()
        .map(|i| (i.log.writer.as_str(), i.first_seq))
        .collect();
    assert_eq!(got, [("w2", 1), ("w2", 2)]);
}

#[test]
fn a_batch_exactly_its_streams_age_limit_old_is_kept() {
    // retention.ms keeps data for at least that long (as in Kafka): only older goes
    let mut t = store();
    let a = on("a", "w", 0);
    let m = Meta {
        key: encode_log_key(&a.id.log),
        first_seq: 0,
        count: a.count,
        tag: batch_ident(&a.bytes),
        time_ms: 1_000,
        accept_ms: 1_000,
    };
    t.log.append(&[(m, &a.bytes[..])]).unwrap();
    let r = t.log.reader();
    let s = Store::load(r.clone()).unwrap();
    assert_eq!(
        s.trim_stream("a", None, Some(500), 1_500),
        0,
        "exactly 500 ms old"
    );
    // and an extents class's retention, which cuts a log only where an arena starts
    let all = BTreeMap::from([(a.id.log.clone(), u64::MAX)]);
    assert_eq!(
        s.trim_stream_below("a", 500, 1_500, &all),
        0,
        "exactly 500 ms old"
    );
    assert_eq!(s.trim_stream("a", None, Some(500), 1_501), 1, "older");
}

#[test]
fn a_logs_batches_start_at_the_batch_holding_the_sequence() {
    // repair asks from the first sequence it lacks: it gets the batch holding it (even from
    // inside a batch), and not the batch before, which it has
    let mut t = store();
    let xs = [
        b("w", 1, 0, &[(1, b"a"), (2, b"b")]),
        b("w", 1, 2, &[(3, b"c"), (4, b"d")]),
        b("w", 1, 4, &[(5, b"e"), (6, b"f")]),
    ];
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    let firsts = |from| -> Vec<u64> {
        t.s.log_batches(&xs[0].id.log, from, 1 << 20)
            .unwrap()
            .into_iter()
            .map(|b| Batch::parse(b).unwrap().id.first_seq)
            .collect()
    };
    assert_eq!(firsts(1), [0, 2, 4], "from inside the first batch");
    assert_eq!(firsts(2), [2, 4], "from a batch's start");
    assert_eq!(firsts(3), [2, 4], "from inside a batch");
    // a gap at 2: the batch ending at 2 is not resent
    let ys = [
        b("v", 1, 0, &[(1, b"a"), (2, b"b")]),
        b("v", 1, 4, &[(5, b"e")]),
    ];
    for y in &ys {
        t.s.reserve(y);
        t.durable(y);
    }
    let got: Vec<u64> =
        t.s.log_batches(&ys[0].id.log, 2, 1 << 20)
            .unwrap()
            .into_iter()
            .map(|b| Batch::parse(b).unwrap().id.first_seq)
            .collect();
    assert_eq!(got, [4]);
}

/// A segment of a few small batches: most of a test's batches end up absorbed.
const TINY: u64 = 4096 + 600;

fn store_with(segment_size: u64) -> T {
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path());
    c.segment_size = segment_size;
    c.spares = 0;
    let log = icecore_storage::Log::open(c).unwrap();
    let s = Store::load(log.reader()).unwrap();
    T { _dir: dir, log, s }
}

/// The store as a restart finds it: its checkpoint, and the log past it replayed.
fn reopen(t: &T) -> Store {
    t.s.checkpoint().unwrap();
    Store::open(t.s.reader.clone(), t.s.db.share()).unwrap()
}

pub(super) fn kind(r: Reserve) -> &'static str {
    match r {
        Reserve::New => "new",
        Reserve::Duplicate(rx) => match *rx.borrow() {
            State::Durable => "duplicate",
            _ => "pending duplicate",
        },
        Reserve::Conflict(_) => "conflict",
        Reserve::Closed(_) => "closed",
        Reserve::Expired => "expired",
        Reserve::Error(_) => "error",
    }
}

/// Every query a node serves, as one comparable value (each on a dozing store under `DOZE`).
fn answers(s: &Store, logs: &[LogId], probes: &[Batch]) -> Vec<String> {
    doze(s);
    let mut v = vec![format!("{:?}", s.totals())];
    doze(s);
    v.push(format!("{:?}", s.frontiers(None)));
    doze(s);
    let pos = s.durable_len();
    let mut live: Vec<_> = s.live_start(None).1.into_iter().collect();
    live.sort();
    v.push(format!("{pos} {live:?}"));
    for log in logs {
        for seq in 0..90 {
            let id = BatchId {
                log: log.clone(),
                first_seq: seq,
            };
            doze(s);
            v.push(format!(
                "{seq} {} {} {:?} {:?}",
                s.has(&id, 0),
                s.get(&id).map_or(0, |b| b.ident()),
                s.durable_below(log, seq, pos / 2),
                s.durable_below(log, seq, pos),
            ));
            for max in [1, 400, 1 << 20] {
                doze(s);
                let got: Vec<u64> = s
                    .log_batches(log, seq, max)
                    .unwrap()
                    .into_iter()
                    .map(|b| Batch::parse(b).unwrap().id.first_seq)
                    .collect();
                v.push(format!("{seq} {max} {got:?}"));
            }
        }
    }
    for stream in ["s", "t", "none"] {
        for max in [1, 700, 1 << 20] {
            doze(s);
            let (got, c) = drain(s, stream, Cursor::new(), max);
            v.push(format!("{stream} {max} {got:?} {c:?}"));
            for start in [3, 30, 60] {
                let c: Cursor = logs.iter().map(|l| (l.clone(), start)).collect();
                doze(s);
                let (got, c) = drain(s, stream, c, max);
                v.push(format!("{stream} {start} {got:?} {c:?}"));
            }
            doze(s);
            let (got, next) = s.tail(5, Some(stream), max).unwrap();
            let ids: Vec<_> = got.iter().map(|b| b.id.clone()).collect();
            v.push(format!("{stream} tail {ids:?} {next}"));
        }
        for at in [0, 1, 2, u64::MAX] {
            doze(s);
            v.push(format!("{stream} at {at} {:?}", s.cursor_at(stream, at)));
        }
        doze(s);
        let (ev, cov) = s.read(stream, 0, 1000).unwrap();
        let ev: Vec<_> = ev.iter().map(|e| (e.event_time_us, e.seq)).collect();
        v.push(format!("{stream} read {ev:?} {cov:?}"));
    }
    for p in probes {
        doze(s);
        let k = kind(s.reserve(p));
        s.mark_failed(&p.id);
        v.push(format!("{:?} {}", p.id, k));
    }
    v
}

#[test]
fn an_append_waits_for_a_slice_of_an_absorb_not_for_all_of_it() {
    // Why (an earlier change): every append takes the store's lock, and a pass moved a sealed
    // segment's batches out of RAM under one hold of it: 150 to 220 ms for the 400k batches
    // of a 512 MiB segment, with no append acknowledged meanwhile.
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path());
    // (write caching: the test's appends need no fsync each)
    (c.segment_size, c.flush_delay_ms, c.flush_bytes) = (8 << 20, 60_000, 1 << 30);
    let log = icecore_storage::Log::open(c).unwrap();
    let s = Store::load(log.reader()).unwrap();
    let mut t = T { _dir: dir, log, s };
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let mut seq = 0;
    while t.log.segments().0.is_empty() {
        let x = Batch::parse(Batch::encode(&log, seq, &[(seq, b"e")]).unwrap()).unwrap();
        t.s.reserve(&x);
        t.durable(&x);
        seq += 1;
    }
    assert!(seq > 50_000, "{seq} batches to absorb");
    let end = t.log.segments().0[0].end;
    let (started, done) = (AtomicU64::new(0), AtomicU64::new(0));
    let between = std::thread::scope(|sc| {
        // what an append asks of the store first: its lock. How often it had it with the
        // absorb under way (the segment partly moved).
        let probe = sc.spawn(|| {
            let mut between = 0;
            while done.load(Relaxed) == 0 {
                let at = t.s.absorbed_end();
                started.store(1, Relaxed);
                between += (at > 0 && at < end) as u32;
            }
            between
        });
        while started.load(Relaxed) == 0 {
            std::thread::yield_now();
        }
        t.s.absorb();
        done.store(1, Relaxed);
        probe.join().unwrap()
    });
    assert_eq!(t.s.absorbed_end(), end, "absorbed");
    assert!(
        between > 2,
        "the lock was held for the whole absorb but {between} times"
    );
}

#[test]
fn a_batch_is_in_ram_or_in_its_segment_s_index_while_an_absorb_is_under_way() {
    // Why: an absorb gives the store's lock up between slices (an earlier change), a segment partly
    // moved. Its index file lists all of the segment's batches: read past the part moved,
    // a batch would be there twice, once from RAM, for whatever reads the segment's runs.
    for n in 0..=12 {
        let mut t = store_with(4096 + 2000);
        let xs: Vec<Batch> = (0..30).map(|seq| on("s", "w", seq)).collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        let sealed = t.log.segments().0;
        assert!(sealed.len() > 1 && sealed[0].end > 4, "{sealed:?}");
        t.s.absorb_some(n);
        {
            let g = t.s.inner.lock();
            let st = &g.streams["s"];
            let index = sealed
                .iter()
                .flat_map(|x| g.seg_recs(&t.s.reader, st, x.base).unwrap());
            let both: Vec<Lsn> = index
                .map(|x| x.lsn)
                .chain(g.order.keys().copied())
                .collect();
            assert_eq!(both, (0..30).collect::<Vec<_>>(), "{n} moved: each once");
            assert_eq!(g.order.len(), 30 - n);
        }
        let (bs, _) = t.s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap();
        let seqs: Vec<u64> = (bs.into_iter())
            .map(|b| Batch::parse(b).unwrap().id.first_seq)
            .collect();
        assert_eq!(seqs, (0..30).collect::<Vec<_>>(), "{n} moved");
        assert_eq!(t.s.read("s", 0, 100).unwrap().0.len(), 30, "{n} moved");
        let one = xs[0].bytes.len() as u64;
        assert_eq!(
            t.s.trim_stream("s", Some(3 * one), None, 0),
            27,
            "{n} moved"
        );
        assert_eq!(t.s.totals().0, 3, "{n} moved");
        assert_eq!(t.s.stream_bytes("s"), 3 * one, "{n} moved");
        t.s.absorb();
        assert_eq!(
            t.s.read("s", 0, 100).unwrap().0.len(),
            3,
            "{n} moved, then the rest"
        );
    }
}

#[test]
fn absorbed_segments_answer_every_query_as_ram_does() {
    // Why: batches of sealed segments leave RAM and are read back from the segments' index
    // files. Every query must answer exactly as it did from RAM, or a seal or a restart
    // changes what clients and peers are told.
    let (mut hot, mut cold) = (store_with(1 << 20), store_with(TINY));
    let log = |stream: &str, writer: &str| LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: 1,
    };
    let logs = [log("s", "w1"), log("s", "w2"), log("t", "w1")];
    let batch = |l: &LogId, seq: u64, n: u64| {
        let evs: Vec<(u64, &[u8])> = (0..n).map(|i| (seq + i, &[7u8; 40][..])).collect();
        Batch::parse(Batch::encode(l, seq, &evs).unwrap()).unwrap()
    };
    // two-event batches, a gap at 14 in s/w2, and its 20 arriving last (out of order)
    let mut xs: Vec<Batch> = (0..40u64)
        .flat_map(|i| logs.iter().map(move |l| (l.clone(), i * 2)))
        .filter(|(l, s)| !(l.writer == "w2" && (*s == 14 || *s == 20)))
        .map(|(l, s)| batch(&l, s, 2))
        .collect();
    xs.push(batch(&logs[1], 20, 2));
    for x in &xs {
        for t in [&mut hot, &mut cold] {
            assert!(matches!(t.s.reserve(x), Reserve::New));
            t.durable(x);
        }
    }
    let probes = [
        xs[5].clone(),               // a duplicate of an absorbed batch
        batch(&logs[0], 4, 1),       // same start, other content
        batch(&logs[0], 5, 2),       // inside one absorbed batch, across the next
        batch(&logs[1], 14, 2),      // the gap
        batch(&logs[1], 13, 2),      // into the gap from the batch before it
        batch(&logs[2], 200, 1),     // past everything
        batch(&log("u", "x"), 0, 1), // a new log
    ];
    let same = |hot: &T, cold: &T, when: &str| {
        // the absorbed store as it is, and with its streams out of RAM before every query
        for doze in [false, true] {
            let a = answers(&hot.s, &logs, &probes);
            DOZE.set(doze);
            let b = answers(&cold.s, &logs, &probes);
            DOZE.set(false);
            for (x, y) in a.iter().zip(&b) {
                assert_eq!(x, y, "{when} (dozing {doze})");
            }
            assert_eq!(a.len(), b.len());
        }
        // and restarted from its checkpoint: nothing a restart could not know differs
        let a = answers(&hot.s, &logs, &probes);
        let b = answers(&reopen(cold), &logs, &probes);
        for (x, y) in a.iter().zip(&b) {
            assert_eq!(x, y, "{when} (restarted from its checkpoint)");
        }
    };
    // an absorb under way, a few batches at a time: each state it leaves between two holds
    // of the lock answers as RAM does too (a restart from it included)
    for n in [1, 2, 3, 5, 7, 4, 1, 9, 6] {
        cold.s.absorb_some(n);
        same(&hot, &cold, "partly absorbed");
    }
    cold.s.absorb();
    {
        let g = cold.s.inner.lock();
        assert!(
            g.order.len() < xs.len() / 10,
            "{} of {} batches still in RAM",
            g.order.len(),
            xs.len()
        );
    }
    same(&hot, &cold, "retained");
    // (the probes made the new log known to both: compare restarts with restarts)
    let reload = |t: &T| T {
        s: Store::load(t.log.reader()).unwrap(),
        ..store_with(TINY)
    };
    same(&reload(&hot), &reload(&cold), "after a restart");
    let one = xs[0].bytes.len() as u64;
    for t in [&hot, &cold] {
        assert_eq!(t.s.trim_stream("t", Some(15 * one), None, 0), 25);
    }
    same(&hot, &cold, "stream t trimmed to its budget");
    for t in [&hot, &cold] {
        t.s.trim(37);
    }
    same(&hot, &cold, "trimmed below lsn 37");
    for t in [&hot, &cold] {
        t.s.trim(70);
        t.s.absorb();
    }
    same(&hot, &cold, "trimmed below lsn 70");
    let n = hot.s.trim_stream("s", Some(10 * one), None, 0);
    assert!(n > 0);
    assert_eq!(cold.s.trim_stream("s", Some(10 * one), None, 0), n);
    same(
        &hot,
        &cold,
        "stream s trimmed to its budget after whole segments went",
    );
    // batches forgotten while still in RAM stay forgotten once their segment is absorbed
    for i in 0..8 {
        let x = batch(&logs[2], 200 + 2 * i, 2);
        for t in [&mut hot, &mut cold] {
            t.s.reserve(&x);
            t.durable(&x);
        }
    }
    let n = hot.s.trim_stream("t", Some(4 * one), None, 0);
    assert_eq!(cold.s.trim_stream("t", Some(4 * one), None, 0), n);
    for t in [&hot, &cold] {
        t.s.absorb();
    }
    same(&hot, &cold, "stream t trimmed in RAM, then absorbed");
    for t in [&hot, &cold] {
        assert!(t.s.trim_stream("s", None, Some(1), now_ms() + 60_000) > 0);
    }
    same(&hot, &cold, "stream s aged out");
}

#[test]
fn trimming_past_a_gap_moves_the_frontier_over_what_follows() {
    // retention may forget a batch above a gap (it trims by append time): what it forgot
    // counts as present, so the contiguous run continues over it once the gap is filled,
    // and not before: the gap below it is a sequence the node never had, which repair
    // brings (it went nowhere: the LogFloor model in crates/models/src/store.rs, NeverHeldNotGone)
    let mut t = store();
    for (i, seq) in [6, 0, 1, 2, 3, 4, 7, 8, 9].into_iter().enumerate() {
        let x = on("g", "w", seq);
        t.s.reserve(&x);
        t.durable_at(&x, 1_000 + i as u64);
    }
    let f = t.s.frontiers(Some("g"));
    assert_eq!((f[0].contiguous, f[0].high), (5, 10), "a gap at 5");
    let one = on("g", "w", 0).bytes.len() as u64;
    assert_eq!(
        t.s.trim_stream("g", Some(8 * one), None, 0),
        1,
        "seq 6 goes"
    );
    let f = t.s.frontiers(Some("g"));
    assert_eq!((f[0].contiguous, f[0].high), (5, 10), "still a gap at 5");
    let five = on("g", "w", 5);
    assert!(
        matches!(t.s.reserve(&five), Reserve::New),
        "repair brings 5"
    );
    t.durable_at(&five, 2_000);
    let f = t.s.frontiers(Some("g"));
    assert_eq!((f[0].contiguous, f[0].high), (10, 10));
}

/// Why: this node missed 4 and 5 (down while two peers acknowledged them), and the peers'
/// retention forgot them before repair reached it: nothing can bring them. Its retention
/// then forgets its own 0..3 and 6. With nothing held below them, the holes went with
/// what it forgot (the LogFloor model in crates/models/src/store.rs, CursorNotStuck): a cursor reads the
/// acknowledged 7.. . Kept apart as never held, they stopped every cursor of the log for
/// good.
#[test]
fn a_hole_with_nothing_held_below_it_goes_with_what_the_log_forgot() {
    let mut t = store();
    for (i, seq) in [0, 1, 2, 3, 6, 7, 8, 9].into_iter().enumerate() {
        let x = on("g", "w", seq);
        t.s.reserve(&x);
        t.durable_at(&x, 1_000 + i as u64);
    }
    let one = on("g", "w", 0).bytes.len() as u64;
    assert_eq!(t.s.trim_stream("g", Some(3 * one), None, 0), 5);
    let seqs = |t: &T| -> Vec<u64> {
        drain(&t.s, "g", Cursor::new(), 1 << 20)
            .0
            .iter()
            .map(|id| id.first_seq)
            .collect()
    };
    assert_eq!(
        seqs(&t),
        [7, 8, 9],
        "the held, acknowledged batches past the hole"
    );
    for (i, seq) in [10, 11].into_iter().enumerate() {
        let x = on("g", "w", seq);
        t.s.reserve(&x);
        t.durable_at(&x, 2_000 + i as u64);
    }
    assert_eq!(t.s.trim_stream("g", Some(3 * one), None, 0), 2);
    assert_eq!(seqs(&t), [9, 10, 11], "and on, as retention goes");
}

/// Why: a log keeps a range per gap only while something it holds lies below the gap. One
/// whose every other sequence never reached this node, once retention forgot what it held,
/// keeps its floor alone, not a range per hole.
#[test]
fn the_ranges_of_a_log_with_holes_stay_bounded() {
    let mut t = store();
    for i in 0..200u64 {
        let x = on("g", "w", 2 * i);
        t.s.reserve(&x);
        t.durable_at(&x, 1_000 + i);
    }
    assert_eq!(t.s.trim_stream("g", Some(0), None, 0), 200);
    let g = t.s.inner.lock();
    let n = g.logs.values().map(|l| l.gone.len()).max().unwrap();
    assert!(n <= 2, "{n} ranges kept for one log");
}

#[test]
fn old_batches_cost_index_reads_only_where_they_are() {
    // Why: with batches on disk, what bounds a lookup is how many segment indexes it reads.
    // A lookup reads the segments holding what it asks for: none for what lies past the
    // absorbed batches, in RAM, trimmed or older than asked for.
    let mut t = store_with(TINY);
    for (stream, w) in [("s", "w1"), ("s", "w2"), ("t", "w1")] {
        for seq in 0..30 {
            let x = on(stream, w, seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
    }
    t.s.absorb();
    let reads = |t: &T| {
        t.s.inner.lock().reads.get()
            + t.s
                .unlocked_reads
                .load(std::sync::atomic::Ordering::Relaxed)
    };
    let cost = |t: &T, f: &dyn Fn(&Store)| {
        let r0 = reads(t);
        f(&t.s);
        reads(t) - r0
    };
    assert_eq!(
        cost(&t, &|s| {
            let x = on("s", "w1", 30);
            assert!(matches!(s.reserve(&x), Reserve::New));
            s.mark_failed(&x.id);
        }),
        0,
        "the next batch after a log's absorbed ones"
    );
    let w = |w: &str| LogId {
        stream: "s".into(),
        writer: w.into(),
        epoch: 1,
    };
    let id = |seq| BatchId {
        log: w("w1"),
        first_seq: seq,
    };
    assert_eq!(
        cost(&t, &|s| assert!(s.get(&id(0)).is_some())),
        1,
        "its segment only"
    );
    let recent = Cursor::from([(w("w1"), 30), (w("w2"), 27)]);
    assert!(
        cost(&t, &|s| assert_eq!(
            s.read_cursor("s", &recent, 1 << 20).unwrap().0.len(),
            3
        )) <= 4,
        "a cursor near the end reads the last segments, not the stream's"
    );
    let later = now_ms() + 3_600_000;
    assert_eq!(cost(&t, &|s| drop(s.cursor_at("t", later))), 0, "all older");
    assert_eq!(
        cost(&t, &|s| drop(s.cursor_at("t", 0))),
        1,
        "found in the first"
    );
    let base = t.log.reader().sealed()[3].0;
    assert_eq!(cost(&t, &|s| s.trim(base)), 0, "whole segments go unread");
    assert!(t.s.trim_stream("s", Some(0), None, 0) > 0);
    assert_eq!(
        cost(&t, &|s| assert!(s.read("s", 0, 10).unwrap().0.is_empty())),
        0,
        "all trimmed"
    );
    // a trim up to (not past) a gap leaves the frontier where it is, unread
    let mut t = store_with(TINY);
    for (i, seq) in [4, 0, 1, 2, 3, 6, 7, 8].into_iter().enumerate() {
        let x = on("g", "w", seq);
        t.s.reserve(&x);
        t.durable_at(&x, 1_000 + i as u64);
    }
    t.s.absorb();
    let one = on("g", "w", 0).bytes.len() as u64;
    assert_eq!(
        cost(&t, &|s| assert_eq!(
            s.trim_stream("g", Some(7 * one), None, 0),
            1
        )),
        1,
        "the oldest segment, nothing past the gap"
    );
    assert_eq!(t.s.frontiers(Some("g"))[0].contiguous, 5);
}

#[test]
fn replaying_old_batches_reads_their_index_without_the_stores_lock() {
    // Why: appends take the store's lock (reserve, mark_durable). Consumers replaying
    // retention (archivers that start 2 h back) read many segment indexes; under
    // that lock they would stall every producer's append
    let mut t = store_with(TINY);
    for (stream, w) in [("s", "w1"), ("s", "w2")] {
        for seq in 0..20 {
            let x = on(stream, w, seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
    }
    t.s.absorb();
    let locked = |t: &T| t.s.inner.lock().reads.get();
    let r0 = locked(&t);
    let (got, _) = drain(&t.s, "s", Cursor::new(), 300);
    assert_eq!(got.len(), 40);
    assert_eq!(t.s.read("s", 0, 100).unwrap().0.len(), 40);
    let c = t.s.cursor_at("s", 0);
    assert_eq!(c.values().collect::<Vec<_>>(), [&0, &0]);
    assert_eq!(locked(&t), r0, "index reads under the lock");
}

#[test]
fn a_segment_retention_dropped_is_trimmed_before_the_store_hears_of_it() {
    // Why: the node drops segments from the log, then tells the store (`trim`). In between,
    // a retry of a batch in a dropped segment must not be taken as new (appended again),
    // and repair must not think the batch missing
    let mut t = store_with(TINY);
    let xs: Vec<Batch> = (0..8).map(|i| on("s", "w", i)).collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    t.s.absorb();
    let floor = t.log.retain(Some(3 * TINY), None).unwrap();
    let sealed = t.log.reader().sealed();
    assert!(
        floor > 1 && sealed[0].0 == floor,
        "segments dropped, a sealed one kept"
    );
    let kinds = |t: &T| -> Vec<&str> { xs.iter().map(|x| kind(t.s.reserve(x))).collect() };
    let want: Vec<&str> = (0..8)
        .map(|lsn| if lsn < floor { "expired" } else { "duplicate" })
        .collect();
    assert_eq!(kinds(&t), want);
    assert!(t.s.has(&xs[0].id, batch_ident(&xs[0].bytes)));
    t.s.trim(floor);
    assert_eq!(kinds(&t), want);
}

#[test]
fn an_unreadable_index_is_no_conflict() {
    // Why: a conflict is final (the producer drops the batch); an index that cannot be read
    // says nothing about the batch, so a retry checked against it must be retryable
    let mut t = store_with(TINY);
    let xs: Vec<Batch> = (0..6).map(|i| on("s", "w", i)).collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    t.s.absorb();
    t.log.wait_index().unwrap();
    for f in std::fs::read_dir(t._dir.path()).unwrap() {
        let p = f.unwrap().path();
        if p.extension().is_some_and(|e| e == "idx") {
            std::fs::File::options()
                .write(true)
                .open(&p)
                .unwrap()
                .set_len(0)
                .unwrap();
        }
    }
    assert!(matches!(t.s.reserve(&xs[0]), Reserve::Error(_)));
}

#[test]
fn a_batch_rewritten_before_its_write_counts_the_bytes_it_logged() {
    // Why: dedup drops events between reserve and write. The totals must be the logged
    // bytes, what a restart and an absorbed batch's retention read back; else a stream's
    // byte count drifts up and its retention by bytes forgets more than its budget
    let mut t = store();
    let full = b("w", 1, 0, &[(1, &[7; 300]), (2, &[8; 300])]);
    let kept = Batch::parse(full.without(&[false, true]).unwrap()).unwrap();
    assert!(matches!(t.s.reserve(&full), Reserve::New));
    t.durable(&kept);
    let one = kept.bytes.len() as u64;
    assert_eq!(t.s.totals(), (1, 2, one));
    assert_eq!(Store::load(t.log.reader()).unwrap().totals(), (1, 2, one));
    assert_eq!(t.s.trim_stream("s", Some(one), None, 0), 0, "within budget");
    assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 1);
    assert_eq!(t.s.totals(), (0, 0, 0));
}

#[test]
fn a_segment_leaves_ram_once_every_batch_in_it_is_durable() {
    // absorbing a segment with a batch still being written would hide that batch from every
    // reader once it is durable; a segment whose batches all are durable goes, even while the
    // next one's are not
    let mut t = store_with(TINY);
    let xs: Vec<Batch> = (0..12).map(|i| on("s", "w", i)).collect();
    let mut lsns = vec![];
    for x in &xs {
        t.s.reserve(x);
        let m = Meta {
            key: encode_log_key(&x.id.log),
            first_seq: x.id.first_seq,
            count: 1,
            tag: batch_ident(&x.bytes),
            time_ms: now_ms(),
            accept_ms: now_ms(),
        };
        lsns.push(t.log.append(&[(m, &x.bytes[..])]).unwrap());
    }
    let sealed = t.log.reader().sealed();
    assert!(sealed.len() >= 3);
    let edge = sealed[1].1; // the first LSN of the third segment
    for (x, &lsn) in xs.iter().zip(&lsns).filter(|p| *p.1 != 1 && *p.1 != edge) {
        t.s.mark_durable(x, lsn);
    }
    t.s.absorb();
    assert_eq!(
        t.s.inner.lock().order.range(..1).count(),
        1,
        "nothing absorbed: lsn 1 is pending"
    );
    t.s.mark_durable(&xs[1], 1);
    t.s.absorb();
    assert_eq!(
        t.s.inner.lock().order.range(..edge).count(),
        0,
        "the segments before the pending batch's"
    );
    t.s.mark_durable(&xs[edge as usize], edge);
    let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
    let seqs: Vec<u64> = got.iter().map(|i| i.first_seq).collect();
    assert_eq!(seqs, (0..12).collect::<Vec<_>>());
    let (got, _) = t.s.tail(0, None, 1 << 20).unwrap();
    assert_eq!(got.len(), 12);
}

/// Every test above again, its batches mostly absorbed (read from segment index files).
/// What a node tells clients and peers about batches by identity and sequence, not by LSN:
/// totals, frontiers, has/get, repair's reads, cursors read to the end (each log's batches
/// in order), seeks by time, the event-time read, and what a retry is.
fn by_identity(s: &Store, logs: &[LogId], probes: &[Batch]) -> Vec<String> {
    doze(s);
    let mut v = vec![format!("{:?}", s.totals())];
    doze(s);
    v.push(format!("{:?}", s.frontiers(None)));
    for log in logs {
        for seq in 0..90 {
            let id = BatchId {
                log: log.clone(),
                first_seq: seq,
            };
            doze(s);
            v.push(format!(
                "{seq} {} {}",
                s.has(&id, 0),
                s.get(&id).map_or(0, |b| b.ident())
            ));
            for max in [1, 400, 1 << 20] {
                doze(s);
                let got: Vec<u64> = s
                    .log_batches(log, seq, max)
                    .unwrap()
                    .into_iter()
                    .map(|b| Batch::parse(b).unwrap().id.first_seq)
                    .collect();
                v.push(format!("{seq} {max} {got:?}"));
            }
        }
    }
    for stream in ["s", "t"] {
        for max in [1, 700, 1 << 20] {
            for start in [None, Some(3), Some(30), Some(60)] {
                let c: Cursor = start.map_or(Cursor::new(), |at| {
                    logs.iter().map(|l| (l.clone(), at)).collect()
                });
                doze(s);
                let (got, c) = drain(s, stream, c, max);
                let mut per: BTreeMap<LogId, Vec<u64>> = BTreeMap::new();
                for id in got {
                    per.entry(id.log).or_default().push(id.first_seq);
                }
                v.push(format!("{stream} {max} {start:?} {per:?} {c:?}"));
            }
        }
        for at in [0, 1_100, 1_500, 1_799, 5_000, u64::MAX] {
            doze(s);
            v.push(format!("{stream} at {at} {:?}", s.cursor_at(stream, at)));
        }
        doze(s);
        let (ev, cov) = s.read(stream, 0, 1000).unwrap();
        let ev: Vec<_> = ev.iter().map(|e| (e.event_time_us, e.seq)).collect();
        v.push(format!("{stream} read {ev:?} {cov:?}"));
    }
    for p in probes {
        doze(s);
        let k = kind(s.reserve(p));
        s.mark_failed(&p.id);
        v.push(format!("{:?} {}", p.id, k));
    }
    v
}

/// The cleaner's steps (as `Node::apply_retention` takes them) on the oldest `n` sealed
/// segments: copy forward what streams `keeps` retain there, one record at a time (tiny
/// segments), and with `drop`, drop the segments. Returns how many batches it copied.
/// Every stream the tests write to.
const ALL: &[&str] = &["s", "t", "u", "none"];

fn clean(t: &mut T, n: usize, keeps: &[&str], drop: bool) -> usize {
    t.s.absorb();
    let segs = t.log.segments().0;
    let segs = &segs[..n];
    assert!(segs.last().unwrap().end <= t.s.absorbed_end());
    let bases: Vec<Lsn> = segs.iter().map(|s| s.base).collect();
    let mut all: Vec<Kept> =
        t.s.retained(&bases, keeps, 0)
            .into_values()
            .flatten()
            .collect();
    all.sort_unstable_by_key(|k| (k.time, k.lsn));
    for k in &all {
        let r = t.log.reader().read(k.lsn).unwrap().unwrap();
        assert!(
            k.cost >= icecore_storage::record::encoded_len(r.meta.key.len(), r.payload.len()) as u64
        );
        let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
    }
    if drop {
        t.s.vacate(&bases).unwrap();
        let floor = t.log.drop_until(segs.last().unwrap().end).unwrap();
        t.s.trim(floor);
    }
    all.len()
}

#[test]
fn a_batch_copied_forward_answers_every_query_as_before() {
    // Why: the cleaner moves batches that streams retain to the head of the log before it
    // drops their segment. Readers, cursors and peers key on identity and sequence, so a
    // copy must change nothing anyone is told: compared with a store that never copied,
    // after the copy, after the drop, after a restart, and through each stream's own
    // retention (oldest first by append time, which a copy keeps).
    let (mut plain, mut moved) = (store_with(TINY), store_with(TINY));
    let log = |stream: &str, writer: &str| LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: 1,
    };
    let logs = [log("s", "w1"), log("s", "w2"), log("t", "w1")];
    let batch = |l: &LogId, seq: u64| {
        let evs: Vec<(u64, &[u8])> = (0..2).map(|i| (seq + i, &[7u8; 40][..])).collect();
        Batch::parse(Batch::encode(l, seq, &evs).unwrap()).unwrap()
    };
    // two-event batches logged 10 ms apart, a gap at 14 in s/w2 that 20 lands after
    let mut xs: Vec<Batch> = (0..30u64)
        .flat_map(|i| logs.iter().map(move |l| (l.clone(), i * 2)))
        .filter(|(l, s)| !(l.writer == "w2" && (*s == 14 || *s == 20)))
        .map(|(l, s)| batch(&l, s))
        .collect();
    xs.push(batch(&logs[1], 20));
    for (i, x) in xs.iter().enumerate() {
        for t in [&mut plain, &mut moved] {
            assert!(matches!(t.s.reserve(x), Reserve::New));
            t.durable_at(x, 1_000 + 10 * i as u64);
        }
    }
    plain.s.absorb();
    let probes = [
        xs[5].clone(),        // a retry of a batch that will be copied
        batch(&logs[0], 4),   // same start, other content (an event time differs)
        batch(&logs[1], 14),  // the gap
        batch(&logs[2], 200), // past everything
    ];
    let same = |a: &T, b: &T, when: &str| {
        // as it is, with its streams out of RAM before every query, restarted from its
        // checkpoint
        for how in ["", " dozing", " restarted from its checkpoint"] {
            let x = by_identity(&a.s, &logs, &probes);
            DOZE.set(how == " dozing");
            let y = match how {
                " restarted from its checkpoint" => by_identity(&reopen(b), &logs, &probes),
                _ => by_identity(&b.s, &logs, &probes),
            };
            DOZE.set(false);
            for (x, y) in x.iter().zip(&y) {
                assert_eq!(x, y, "{when}{how}");
            }
            assert_eq!(x.len(), y.len(), "{when}{how}");
        }
    };
    let n = moved.log.segments().0.len() / 2;
    assert!(clean(&mut moved, n, ALL, false) > 0);
    same(&plain, &moved, "copied, its old segments still there");
    let reload = |t: &T| T {
        s: Store::load(t.log.reader()).unwrap(),
        ..store_with(TINY)
    };
    same(
        &plain,
        &reload(&moved),
        "a restart before the drop: both copies on disk",
    );
    moved.s.vacate(&[]).unwrap();
    clean(&mut moved, n, ALL, true);
    assert!(moved.log.first_lsn() > 0, "the old segments went");
    same(&plain, &moved, "copied again and the old segments dropped");
    same(&plain, &reload(&moved), "after a restart");
    // and again: copies of copies, interleaved with what came after them
    let m = moved.log.segments().0.len() / 2;
    clean(&mut moved, m, ALL, true);
    same(&plain, &moved, "copied twice");
    let one = xs[0].bytes.len() as u64;
    for t in [&plain, &moved] {
        assert_eq!(t.s.trim_stream("t", Some(15 * one), None, 0), 15);
        assert!(t.s.trim_stream("s", None, Some(100), 1_500) > 0);
    }
    same(&plain, &moved, "each stream trimmed by its own retention");
    // (a stream's own retention is applied again after a restart: compare restarts)
    same(&reload(&plain), &reload(&moved), "trimmed, after a restart");
}

/// Logs a copy of each kept batch, as `Node::copy_forward` does, and hands them to `moved`.
fn copy(t: &mut T, kept: &[Kept]) {
    for k in kept {
        let r = t.log.reader().read(k.lsn).unwrap().unwrap();
        if !t.s.retains(k.lsn, &r.meta) {
            continue; // as Node::copy_forward: forgotten or replaced since picked
        }
        let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
    }
}

#[test]
fn the_cleaner_reads_no_index_under_the_store_s_lock() {
    // Why (an earlier change): every append takes the store's lock. The cleaner's pick of what
    // streams retain in a segment and its `vacate` read an index run per log under it: a
    // segment's worth of them a pass, and no append was acknowledged meanwhile (at 512 MiB
    // segments 100 to 250 ms each, a pass). They read without the lock.
    let mut t = store_with(TINY);
    for (stream, w) in [("s", "w1"), ("s", "w2"), ("t", "w1")] {
        for seq in 0..30 {
            let x = on(stream, w, seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
    }
    t.s.absorb();
    let bases: Vec<Lsn> = t.log.segments().0.iter().map(|s| s.base).collect();
    assert!(bases.len() > 1);
    let locked = |t: &T| t.s.inner.lock().reads.get();
    let unlocked = |t: &T| {
        t.s.unlocked_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let (l0, u0) = (locked(&t), unlocked(&t));
    let kept = t.s.retained(&bases, &["s"], 0);
    assert!(
        kept["s"].len() > 30,
        "both logs' batches: {}",
        kept["s"].len()
    );
    let u1 = unlocked(&t);
    assert!(u1 > u0, "the pick's reads");
    assert_eq!(
        locked(&t),
        l0,
        "the pick's index reads under the store's lock"
    );
    // (copied forward, its logs hold batches outside the segments: `vacate` reads them)
    copy(&mut t, &kept["s"]);
    let (l1, u1) = (locked(&t), unlocked(&t));
    t.s.vacate(&bases).unwrap();
    assert!(unlocked(&t) > u1, "vacate's reads");
    assert_eq!(
        locked(&t),
        l1,
        "vacate's index reads under the store's lock"
    );
}

#[test]
fn a_batch_forgotten_after_the_cleaner_picked_it_is_not_copied() {
    // Why: the cleaner picks what streams retain, then copies it; the stream's retention can
    // forget a batch in between. A copy of it would be dead on arrival with its LSN in the
    // log, holding `contiguous` there for good: live feeds would stall and nothing would be
    // absorbed again (so the node cap would stop dropping segments). It is not copied.
    let mut t = store_with(TINY);
    for seq in 0..4 {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    let base = t.log.segments().0[0].base;
    let kept: Vec<Kept> =
        t.s.retained(&[base], ALL, 0)
            .into_values()
            .flatten()
            .collect();
    assert!(!kept.is_empty());
    assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 4, "all forgotten");
    copy(&mut t, &kept);
    let x = on("s", "w", 4);
    t.s.reserve(&x);
    t.durable(&x);
    assert_eq!(t.s.live_start(None).0, t.log.next_lsn(), "contiguous");
    let (got, _) = t.s.tail(0, Some("s"), 1 << 20).unwrap();
    assert_eq!(got.iter().map(|b| b.id.first_seq).collect::<Vec<_>>(), [4]);
}

#[test]
fn a_batch_forgotten_while_its_copy_was_being_written_is_never_served_and_holds_nothing_up() {
    // Why: the cleaner checks that a batch is still retained, writes its copy, and only
    // then tells the store. A read trims its stream before it is served, from another task,
    // while that write is awaited. The store was told of a copy of a batch it no longer
    // held and panicked: the node's retention task died (no more passes), and the copies
    // after it were never registered, so `contiguous` stopped there and readers saw
    // nothing new until a restart. Such a copy is in the log and is never served.
    let mut t = store_with(TINY);
    for seq in 0..4 {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    let base = t.log.segments().0[0].base;
    let kept: Vec<Kept> =
        t.s.retained(&[base], ALL, 0)
            .into_values()
            .flatten()
            .collect();
    assert!(kept.len() >= 2, "{kept:?}");
    // the cleaner: each still retained, its copy written
    let copies: Vec<(Lsn, Lsn, Meta, u32)> = (kept.iter())
        .map(|k| {
            let r = t.log.reader().read(k.lsn).unwrap().unwrap();
            assert!(t.s.retains(k.lsn, &r.meta));
            let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
            (k.lsn, lsn, r.meta, r.payload.len() as u32)
        })
        .collect();
    // meanwhile a read's trim forgot all but the newest batch
    let one = on("s", "w", 0).bytes.len() as u64;
    assert_eq!(t.s.trim_stream("s", Some(one), None, 0), 3);
    let before = t.s.totals();
    t.s.moved(copies.iter().map(|c| (c.0, c.1, &c.2, c.3)));
    assert_eq!(
        t.s.totals(),
        before,
        "a copy of a forgotten batch counts for nothing"
    );
    let x = on("s", "w", 4);
    t.s.reserve(&x);
    t.durable(&x);
    assert_eq!(t.s.live_start(None).0, t.log.next_lsn(), "contiguous");
    let (got, _) = t.s.tail(0, Some("s"), 1 << 20).unwrap();
    let mut seqs: Vec<u64> = got.iter().map(|b| b.id.first_seq).collect();
    seqs.sort_unstable();
    assert_eq!(
        seqs,
        [3, 4],
        "each once: the one still retained, and the new one"
    );
    for seq in 0..3 {
        assert!(t.s.get(&on("s", "w", seq).id).is_none(), "{seq}");
    }
}

#[test]
fn a_copy_wakes_live_feeds_waiting_on_what_was_logged_after_it() {
    // Why: a batch logged after a copy is marked durable while `contiguous` still waits at
    // the copy, so its wake-up finds nothing to serve. Taking the copy in moves `contiguous`
    // past it: feeds must be woken then, or a quiet stream's subscriber waits for the next
    // unrelated append.
    use futures::FutureExt;
    let mut t = store_with(TINY);
    for seq in 0..4 {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    let base = t.log.segments().0[0].base;
    let kept: Vec<Kept> =
        t.s.retained(&[base], ALL, 0)
            .into_values()
            .flatten()
            .collect();
    let r = t.log.reader().read(kept[0].lsn).unwrap().unwrap();
    let at = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
    let x = on("s", "other", 0);
    t.s.reserve(&x);
    t.durable(&x);
    assert_eq!(t.s.live_start(None).0, at, "held at the copy");
    let watch = t.s.watch("s");
    let woke = watch.notify.notified();
    t.s.moved([(kept[0].lsn, at, &r.meta, r.payload.len() as u32)]);
    assert_eq!(t.s.live_start(None).0, t.log.next_lsn());
    assert!(
        woke.now_or_never().is_some(),
        "the copied stream's feeds woken"
    );
}

#[test]
fn a_stream_trims_a_log_in_sequence_order_when_a_copy_ties_on_append_time() {
    // Why: append times are milliseconds, so batches tie, and a copy forward keeps its time
    // but takes a later LSN. Ordered by (time, LSN), a log's copied batch would sort after
    // its next one, and the stream would forget the next one first: a hole, hidden while
    // its trimmed floor lasts and visible after a restart. A log trims in sequence order.
    let mut t = store_with(TINY);
    for seq in 0..6 {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable_at(&x, 1_000);
    }
    t.s.absorb();
    let base = t.log.segments().0[0].base;
    let kept: Vec<Kept> =
        t.s.retained(&[base], ALL, 0)
            .into_values()
            .flatten()
            .collect();
    let n = kept.len() as u64;
    assert!(n > 0 && n < 6);
    copy(&mut t, &kept);
    let one = on("s", "w", 0).bytes.len() as u64;
    assert_eq!(
        t.s.trim_stream("s", Some((6 - n) * one), None, 0),
        n as usize
    );
    let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
    let seqs: Vec<u64> = got.iter().map(|b| b.first_seq).collect();
    assert_eq!(seqs, (n..6).collect::<Vec<_>>(), "the oldest went");
    let reloaded = Store::load(t.log.reader()).unwrap();
    for seq in n..6 {
        let id = BatchId {
            log: w("s", "w"),
            first_seq: seq,
        };
        assert!(reloaded.get(&id).is_some(), "{seq} is on disk");
    }
}

#[test]
fn a_stream_whose_totals_disagree_with_its_index_trims_what_it_can_and_stops() {
    // Why: retention runs under the store's lock; totals that claim batches the segment's
    // index does not hold (a bug, damage) must end the trim, not spin it forever.
    let mut t = store_with(TINY);
    for seq in 0..6 {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 6, "all forgotten");
    {
        let mut g = t.s.inner.lock();
        let cs = g
            .streams
            .get_mut("s")
            .unwrap()
            .cold
            .iter_mut()
            .next()
            .unwrap()
            .1;
        cs.batches = 1; // claims one its index no longer holds
        g.streams.get_mut("s").unwrap().bytes = 1 << 20;
    }
    assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 0);
}

#[test]
fn a_batch_retention_forgets_past_contiguous_does_not_hold_it_back() {
    // Why: a stream's own retention may forget a batch logged after one not marked durable
    // yet. Its LSN is in the log all the same: once the earlier one is marked, `contiguous`
    // must step over it, or live feeds stall and nothing is absorbed again.
    let mut t = store();
    let slow = on("t", "w", 0);
    t.s.reserve(&slow);
    let m = Meta {
        key: encode_log_key(&slow.id.log),
        first_seq: 0,
        count: 1,
        tag: batch_ident(&slow.bytes),
        time_ms: now_ms(),
        accept_ms: now_ms(),
    };
    let at = t.log.append(&[(m, &slow.bytes[..])]).unwrap();
    let x = on("s", "w", 0);
    t.s.reserve(&x);
    t.durable(&x);
    assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 1);
    t.s.mark_durable(&slow, at);
    assert_eq!(t.s.live_start(None).0, t.log.next_lsn(), "contiguous");
}

#[test]
fn a_live_feed_starting_now_does_not_join_a_log_at_a_copied_batch() {
    // Why: a copy is logged at a new LSN but is not new. A feed starting while the copy is
    // still past `contiguous` (an earlier LSN not marked durable yet) must not take it for
    // the log's next batch, or it would push the log's history again.
    let mut t = store_with(TINY);
    for seq in 0..6 {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    let late = on("s", "other", 0);
    t.s.reserve(&late);
    let m = Meta {
        key: encode_log_key(&late.id.log),
        first_seq: 0,
        count: 1,
        tag: batch_ident(&late.bytes),
        time_ms: now_ms(),
        accept_ms: now_ms(),
    };
    let at = t.log.append(&[(m, &late.bytes[..])]).unwrap(); // written, not marked yet
    assert!(clean(&mut t, 1, ALL, false) > 0);
    let w = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let (pos, next) = t.s.live_start(None);
    assert_eq!((pos, next[&w]), (at, 6), "joins w after its last batch");
    t.s.mark_durable(&late, at);
    let (pos, next) = t.s.live_start(None);
    assert_eq!((pos, next[&w]), (t.log.next_lsn(), 6));
    assert!(
        t.s.inner.lock().copied.is_empty(),
        "forgotten once contiguous"
    );
}

#[test]
fn a_batch_s_age_is_its_append_time_in_the_log() {
    // Why: retention by age, a seek by time and a stream's trim order go by the time the
    // log gave a batch, the same in RAM as once on disk, and a copy forward keeps it.
    let mut t = store();
    let x = on("s", "w", 0);
    t.s.reserve(&x);
    t.durable_at(&x, 1_000);
    assert_eq!(t.s.cursor_at("s", 1_000)[&x.id.log], 0);
    assert_eq!(t.s.trim_stream("s", None, Some(60_000), 61_000), 0);
    assert_eq!(t.s.trim_stream("s", None, Some(60_000), 61_001), 1);
}

fn w(stream: &str, writer: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: 1,
    }
}

#[test]
fn a_seek_by_time_takes_the_lowest_sequence_logged_after_it_even_one_that_landed_late() {
    // Why: per log, a cursor is the next sequence to read. A batch that landed out of
    // order after the time asked (a repair, a copy forward) must not be skipped by a seek.
    let mut t = store();
    for (seq, time) in [(0, 1_000), (2, 1_010), (1, 1_020)] {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable_at(&x, time);
    }
    assert_eq!(t.s.cursor_at("s", 1_005)[&w("s", "w")], 1);
}

#[test]
fn a_cursor_read_serves_logs_in_this_nodes_order() {
    // Why: a consumer interleaves a stream's writers as the node logged them; only a log
    // whose next batch is later in that order is taken by sequence.
    let mut t = store();
    for (wr, seq) in [("A", 0), ("B", 0), ("A", 1), ("B", 1)] {
        let x = on("s", wr, seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    let (bs, _) = t.s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap();
    let got: Vec<(String, u64)> = bs
        .into_iter()
        .map(|b| {
            let id = Batch::parse(b).unwrap().id;
            (id.log.writer, id.first_seq)
        })
        .collect();
    let want = [("A", 0), ("B", 0), ("A", 1), ("B", 1)];
    assert_eq!(got, want.map(|(w, s)| (w.to_string(), s)));
}

#[test]
fn a_seek_by_time_stops_at_the_first_batch_of_every_log_that_arrived_in_order() {
    // Why: a seek reads segment indexes until it has every log; only a log with batches
    // that landed out of order needs all of them. A gap alone is no such thing.
    let mut t = store_with(TINY);
    for seq in [0, 1, 3, 4, 5, 6, 7, 8] {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    let reads = || {
        t.s.unlocked_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let r0 = reads();
    assert_eq!(t.s.cursor_at("s", 0)[&w("s", "w")], 0);
    assert_eq!(reads() - r0, 1, "found in the first segment");
}

#[test]
fn a_floor_inside_a_segment_hides_what_lies_below_it_from_every_read() {
    // Why: retention may cut through a segment; a replay reads absorbed segments on a view
    // of the store, which must carry the store's floor too.
    let mut t = store_with(TINY);
    for seq in 0..12 {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    let (base, end) = t.log.reader().sealed()[1];
    assert!(end - base >= 2);
    t.s.trim(base + 1);
    let (ev, _) = t.s.read("s", 0, 1000).unwrap();
    assert_eq!(ev.len() as u64, t.s.totals().1);
    assert_eq!(ev[0].seq, base + 1);
    assert_eq!(t.s.cursor_at("s", 0)[&w("s", "w")], base + 1);
}

#[test]
fn a_copy_still_in_ram_is_trimmed_before_the_newer_batches_on_disk() {
    // Why: a copy keeps its batch's append time, so its stream's retention takes it first
    // even while it sits in RAM after batches logged later.
    let mut t = store_with(TINY);
    for seq in 0..9 {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable_at(&x, 1_000 + 10 * seq);
    }
    assert!(clean(&mut t, 1, ALL, true) > 0);
    assert!(!t.s.inner.lock().order.is_empty(), "the copies are in RAM");
    let one = on("s", "w", 0).bytes.len() as u64;
    let keep = t.s.stream_bytes("s") - 2 * one;
    assert_eq!(t.s.trim_stream("s", Some(keep), None, 0), 2);
    let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
    let seqs: Vec<u64> = got.iter().map(|id| id.first_seq).collect();
    assert_eq!(seqs, (2..9).collect::<Vec<_>>());
}

#[test]
fn a_stream_trims_oldest_first_by_append_time_across_segments() {
    // Why: append times need not rise with LSN (a copy, a clock step); the trim reads the
    // segment that may hold the oldest, and one whose oldest is gone yields to the next.
    let mut t = store_with(TINY);
    for (x, time) in [
        (on("s", "a", 0), 1_000),
        (on("s", "b", 0), 1_030),
        (on("s", "a", 1), 1_020),
        (on("s", "b", 1), 1_040),
    ] {
        t.s.reserve(&x);
        t.durable_at(&x, time);
    }
    t.s.absorb();
    assert_eq!(
        t.log.reader().sealed()[0],
        (0, 2),
        "a/0 and b/0 share a segment"
    );
    // a/0 goes with the store's floor: its segment's oldest is gone, not what it says
    t.s.trim(1);
    let one = on("s", "a", 0).bytes.len() as u64;
    assert_eq!(t.s.trim_stream("s", Some(2 * one), None, 0), 1);
    let id = |wr: &str, seq| BatchId {
        log: w("s", wr),
        first_seq: seq,
    };
    assert!(t.s.get(&id("a", 1)).is_none(), "a/1 (1020) went second");
    assert!(t.s.get(&id("b", 0)).is_some(), "b/0 (1030) stays");
}

#[test]
fn a_trim_with_nothing_to_forget_reads_no_index() {
    // Why: a read of a stream with a retention asks for a trim before it is served
    // (`Node::expire`), so a trim with nothing to forget must cost no index read. That the
    // stream is within its bytes and its oldest batch young enough is known from RAM: its
    // bytes, and the oldest each absorbed segment may still hold of it.
    let mut t = store_with(4096 + 1228);
    for i in 0..12u64 {
        let evs: Vec<(u64, &[u8])> = (0..3).map(|j| (3 * i + j, &[5u8; 40][..])).collect();
        let x = Batch::parse(Batch::encode(&w("s", "w"), 3 * i, &evs).unwrap()).unwrap();
        t.s.reserve(&x);
        t.durable_at(&x, 1_000 + 10 * i);
    }
    t.s.absorb();
    assert_eq!(t.log.reader().sealed(), [(0, 4), (4, 8)], "two absorbed");
    let reads = |t: &T| t.s.inner.lock().reads.get();
    let (bytes, r0) = (t.s.stream_bytes("s"), reads(&t));
    // exactly its bytes, and its oldest (logged at 1000) exactly its age limit old
    assert_eq!(t.s.trim_stream("s", Some(bytes), Some(500), 1_500), 0);
    assert_eq!(t.s.trim_stream("s", Some(bytes), None, 9_999), 0);
    assert_eq!(t.s.trim_stream("s", None, Some(500), 1_500), 0);
    assert_eq!(reads(&t), r0, "nothing to forget: no index read");
    // two of the first segment's four are too old, two are not: where the trim stopped is
    // known from then on, and asking again reads nothing
    assert_eq!(t.s.trim_stream("s", None, Some(500), 1_511), 2);
    let r = reads(&t);
    for _ in 0..3 {
        assert_eq!(t.s.trim_stream("s", None, Some(500), 1_511), 0);
        assert_eq!(
            t.s.trim_stream("s", None, Some(500), 1_520),
            0,
            "1020 is exactly at it"
        );
    }
    assert_eq!(reads(&t), r, "nothing more to forget: no index read");
    // then the segment's other two are too old: its part is then empty
    assert_eq!(t.s.trim_stream("s", None, Some(500), 1_531), 2);
    let r1 = reads(&t);
    assert!(r1 > r0, "forgetting absorbed batches reads their index");
    // the oldest left was logged at 1040: an emptied segment's bound no longer counts
    assert_eq!(t.s.trim_stream("s", None, Some(500), 1_540), 0);
    assert_eq!(reads(&t), r1);
    assert_eq!(t.s.trim_stream("s", None, Some(500), 1_541), 1);
    // a byte over: the oldest goes
    let bytes = t.s.stream_bytes("s");
    assert_eq!(t.s.trim_stream("s", Some(bytes - 1), None, 0), 1);
    // a stream the node does not have
    assert_eq!(t.s.trim_stream("none", Some(0), Some(0), 9_999), 0);
    let mut ram = t.s.streams_in_ram();
    ram.sort();
    assert_eq!(ram, ["s"]);
}

/// A store with one sealed segment of four three-event batches of s/w (seq 0, 3, 6, 9,
/// logged at 1000, 1010, 1020, 1030), absorbed, and more after it.
fn four_in_a_segment() -> (T, Vec<Batch>) {
    let mut t = store_with(4096 + 1228);
    let xs: Vec<Batch> = (0..8u64)
        .map(|i| {
            let evs: Vec<(u64, &[u8])> = (0..3).map(|j| (3 * i + j, &[5u8; 40][..])).collect();
            Batch::parse(Batch::encode(&w("s", "w"), 3 * i, &evs).unwrap()).unwrap()
        })
        .collect();
    for (i, x) in xs.iter().enumerate() {
        t.s.reserve(x);
        t.durable_at(x, 1_000 + 10 * i as u64);
    }
    t.s.absorb();
    assert_eq!(t.log.reader().sealed()[0], (0, 4));
    (t, xs)
}

#[test]
fn what_the_nodes_age_limit_drops_goes_with_its_segment_and_the_copies_keep_their_place() {
    // Why: the node's age limit is a ceiling: a batch logged before it is not copied and
    // goes with its segment (expired, never re-ingested), one logged at it is copied.
    let (mut t, xs) = four_in_a_segment();
    let keep = t.s.retained(&[0], ALL, 1_010);
    let lsns: Vec<Lsn> = keep["s"].iter().map(|k| k.lsn).collect();
    assert_eq!(lsns, [1, 2, 3]);
    for k in &keep["s"] {
        let r = t.log.reader().read(k.lsn).unwrap().unwrap();
        if !t.s.retains(k.lsn, &r.meta) {
            continue; // as Node::copy_forward: forgotten or replaced since picked
        }
        let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
    }
    t.s.vacate(&[0]).unwrap();
    let floor = t.log.drop_until(4).unwrap();
    t.s.trim(floor);
    assert!(matches!(t.s.reserve(&xs[0]), Reserve::Expired));
    assert!(t.s.has(&xs[0].id, 0));
    let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
    let seqs: Vec<u64> = got.iter().map(|id| id.first_seq).collect();
    assert_eq!(seqs, (1..8).map(|i| 3 * i).collect::<Vec<_>>());
}

#[test]
fn a_log_out_of_ram_begins_past_the_segments_the_log_dropped() {
    // Why: the archive counts what retention took before its first chunk from where a log
    // begins here (`Store::begins`). The passes do not walk a stream out of RAM, so its
    // summary still names segments the log has dropped: the log begins past their
    // batches, not at its trim, and not past the segment the log still begins with.
    let mut t = store_with(TINY);
    let id = |stream: &str| LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    // (then more of another: every batch of `s` is in a sealed segment)
    let writes = (0..40).flat_map(|seq| [("s", seq), ("p", seq)]);
    for (s, seq) in writes.chain((40..80).map(|seq| ("p", seq))) {
        let x = on(s, "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    t.s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(!t.s.in_ram("s"));
    assert_eq!(t.s.begins(&id("s")), (0, 0), "nothing dropped");
    t.s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    let sealed = t.log.reader().sealed();
    let floor = t.log.drop_until(sealed[sealed.len() / 2].1).unwrap();
    // (asked as the archive may ask: the log has dropped them, the store not trimmed yet)
    let early = t.s.begins(&id("s"));
    t.s.trim(floor);
    let held = drain(&t.s, "s", Cursor::new(), 1 << 20).0;
    let begins = held.first().map_or(0, |b| b.first_seq);
    assert!(begins > 1 && begins < 40, "{held:?}");
    assert_eq!(early, (begins, 0), "before the trim");
    assert_eq!(t.s.begins(&id("s")), (begins, 0));
}

#[test]
fn a_log_out_of_order_keeps_its_top_through_its_summary_for_a_delete() {
    // Why: a delete dooms a log up to its highest record; a log out of order (copied
    // forward, repaired) has no other bound on where its trimmed records lie. Kept in RAM
    // only, a top is lost when its stream leaves RAM or the node restarts, and the delete
    // dooms the whole log, a rewrite of everything at every due pass (re-review of an earlier change):
    // its summary keeps it.
    for restart in [false, true] {
        let mut t = store_with(4096 + 1228);
        for seq in 0..2 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        let top = t.log.reader().next_lsn() - 1;
        for seq in 0..40 {
            let x = on("p", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        {
            let mut g = t.s.inner.lock();
            let ix = g.ix[&LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            }];
            g.logs.0.get_mut(&ix).unwrap().ooo = true;
            g.streams.get_mut("s").unwrap().dirty = true;
        }
        t.s.checkpoint().unwrap();
        let s = match restart {
            true => reopen(&t),
            false => {
                t.s.evict(
                    Dormancy {
                        idle_ms: 0,
                        budget: 0,
                    },
                    0,
                );
                assert!(!t.s.in_ram("s"));
                Store::open(t.s.reader.clone(), t.s.db.share()).unwrap()
            }
        };
        let end = t.log.reader().next_lsn() - 1;
        assert!(end > top);
        s.set_floor("s", 2);
        assert_eq!(s.doomed_to(u64::MAX), Some(top), "restart {restart}");
    }
}

#[test]
fn copies_of_a_stream_out_of_ram_keep_their_place_when_their_old_segment_drops() {
    // Why: the cleaner's copies can outlive the pass that made them in a stream that left
    // RAM (`relieve` in the pass; an earlier pass that never got to `vacate`; the stream's
    // retention gone from the config since). Its dormant range in the old segment still
    // ends past them: dropped so, the log's floor would rise past a sequence it never held
    // (1 here, between the copies 0 and 2), refusing it for good (a repair would bring it)
    // and passing over it as gone. `vacate` finds the streams of the segment by its index
    // and wakes one only if its summary holds batches of a log elsewhere below its range's
    // end there; a summary that does not read fails the pass, which then drops nothing.
    let mut t = store_with(4096 + 1228);
    let xs: Vec<Batch> = [
        on("s", "w", 0),
        on("q", "w", 0),
        on("s", "w", 2),
        on("q", "w", 1),
    ]
    .into_iter()
    .collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    for seq in 2..6 {
        let x = on("q", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    let end = t.log.reader().sealed()[0].1;
    assert_eq!(end, 4, "two of each stream in the first segment");
    for k in &t.s.retained(&[0], &["s"], 0)["s"] {
        let r = t.log.reader().read(k.lsn).unwrap().unwrap();
        let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
    }
    // ("p" is the active segment's)
    for seq in 0..40 {
        let x = on("p", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    t.s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(!t.s.in_ram("s") && !t.s.in_ram("q"));
    let loads = || t.s.inner.lock().loads;
    let before = loads();
    t.s.db.set_failpoint(Some("summary:read"));
    assert!(
        t.s.vacate(&[0]).is_err(),
        "a summary that does not read fails it"
    );
    t.s.db.set_failpoint(None);
    assert_eq!(loads(), before, "nothing woken");
    let reads = t.s.inner.lock().reads.get();
    t.s.vacate(&[0]).unwrap();
    assert_eq!(
        t.s.inner.lock().reads.get(),
        reads,
        "index reads under the lock"
    );
    assert_eq!(loads(), before + 1, "one stream woken");
    assert!(t.s.in_ram("s"), "woken: its copies were out of the segment");
    assert!(!t.s.in_ram("q"), "nothing of it copied: left out of RAM");
    let floor = t.log.drop_until(end).unwrap();
    t.s.trim(floor);
    let seqs = |stream: &str| -> Vec<u64> {
        let (got, _) = drain(&t.s, stream, Cursor::new(), 1 << 20);
        got.iter().map(|id| id.first_seq).collect()
    };
    assert_eq!(seqs("s"), [0], "and 2 once 1 is here");
    assert_eq!(seqs("q"), [2, 3, 4, 5], "q's oldest went with the segment");
    let kinds: Vec<&str> = xs.iter().map(|x| kind(t.s.reserve(x))).collect();
    assert_eq!(kinds, ["duplicate", "expired", "duplicate", "expired"]);
    assert_eq!(
        kind(t.s.reserve(&on("s", "w", 1))),
        "new",
        "never held: not gone"
    );
}

/// Why: after `VACATE_TRIES` failed passes the cap drops a segment unvacated
/// (`Node::retain_segments`): a stream out of RAM then drops its log's whole range there,
/// copies and all. The copies are held, acknowledged batches in a later segment: a cursor
/// must still read them (the range is what went, not a floor past what is held).
#[test]
fn repair_s_inventory_leaves_dormant_streams_out_of_ram() {
    // Why: a peer that follows this node's log from its start (a replaced node's
    // repair) asks for the frontier of every log the log names, a page at a time, and each
    // page woke its streams: serving a full repair of 200,000 dormant streams brought them
    // all into RAM (790 to 950 MiB a peer, 400 steady). A dormant stream's frontier is in
    // its summary.
    let mut t = store_with(TINY);
    let names: Vec<String> = (0..20).map(|i| format!("s{i}")).collect();
    for seq in 0..3 {
        for n in &names {
            let x = on(n, "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
    }
    // (another stream's batches past theirs: theirs are all in sealed segments)
    for seq in 0..40 {
        let x = on("z", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    let awake = t.s.inventory(0, 1 << 10, 1 << 10, |_, _| false).unwrap();
    let listed = |n: &String| awake.2.iter().any(|f| f.log.stream == *n && f.high == 3);
    assert!(names.iter().all(listed), "{awake:?}");
    t.s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(names.iter().all(|n| !t.s.in_ram(n)), "all dormant");
    let dormant = t.s.inventory(0, 1 << 10, 1 << 10, |_, _| false).unwrap();
    assert_eq!(dormant, awake, "the same page from their summaries");
    let woke: Vec<_> = names.iter().filter(|n| t.s.in_ram(n)).collect();
    assert!(woke.is_empty(), "woken by the inventory: {woke:?}");
}

#[test]
fn an_inventory_page_costs_nothing_per_dead_copy() {
    // Why: a page reads each dormant log it names from its summary into an `Inner`
    // of its own (`asleep`), under the store's lock, and that took a copy of every dead
    // record's LSN (`Inner::dead`), which the cleaner's copies forward and replacements
    // add to: a copy a log. A replaced node's full repair asked page after page of a peer
    // whose cleaner had copied 200k streams forward, and the peer's runtime spent itself
    // copying under the lock: it answered no peer in time, not even a hello, for good.
    let page = |dead: u64| {
        let mut t = store_with(64 << 10);
        for seq in 0..dead {
            let x = on("r", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
            let y = Batch::encode(&x.id.log, seq, &[(seq, &[7u8; 100][..])]).unwrap();
            let y = Batch::parse(y).unwrap();
            let lsn = t.log.append(&[(Meta::default(), &y.bytes[..])]).unwrap();
            t.s.replace(&y, lsn);
        }
        let from = t.s.durable_len();
        for i in 0..64 {
            let x = on(&format!("s{i}"), "w", 0);
            t.s.reserve(&x);
            t.durable(&x);
        }
        // (another stream's batches past theirs: theirs are in a sealed segment)
        for seq in 0..400 {
            let x = on("z", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        t.s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        let mut named = 0;
        let n = crate::allocs::of(|| {
            named =
                t.s.inventory(from, 1 << 10, 1 << 10, |_, _| false)
                    .unwrap()
                    .2
                    .len();
        });
        assert_eq!(named, 65, "the 64 and the filler");
        n
    };
    let (none, many) = (page(0), page(5_000));
    assert!(
        many <= none + 64,
        "{many} allocations for the page with 5,000 dead copies, {none} with none"
    );
}

#[test]
fn repair_s_fetches_leave_dormant_streams_out_of_ram() {
    // Why: a peer's full repair fetches every log it lacks (`Control::FetchLog`),
    // and each fetch applied the stream's retention and read its log by waking it: a node
    // serving a replaced peer held every stream it fetched in RAM (+250 MiB a peer, kept).
    // A dormant stream with nothing due is read from its summary and the index.
    let mut t = store_with(TINY);
    let names: Vec<String> = (0..20).map(|i| format!("s{i}")).collect();
    for seq in 0..3 {
        for n in &names {
            let x = on(n, "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
    }
    for seq in 0..40 {
        let x = on("z", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    let fetch = |s: &Store, from| -> Vec<_> {
        let read = |n: &String| s.log_batches(&on(n, "w", 0).id.log, from, 1 << 20).unwrap();
        names.iter().map(read).collect()
    };
    let awake = (fetch(&t.s, 0), fetch(&t.s, 2));
    t.s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(names.iter().all(|n| !t.s.in_ram(n)), "all dormant");
    for n in &names {
        // (a fetch's `expire`: nothing is due, by its summary)
        assert_eq!(
            t.s.trim_stream(n, Some(1 << 30), Some(1 << 40), now_ms()),
            0
        );
        assert!(!t.s.due(n, 1 << 40, now_ms()));
    }
    assert_eq!((fetch(&t.s, 0), fetch(&t.s, 2)), awake, "the same batches");
    assert_eq!(awake.0[0].len(), 3);
    let woke: Vec<_> = names.iter().filter(|n| t.s.in_ram(n)).collect();
    assert!(woke.is_empty(), "woken by the fetches: {woke:?}");
    // (and one that is due still trims: woken for it)
    assert_eq!(t.s.trim_stream("s0", Some(0), None, now_ms()), 3);
    assert!(
        t.s.log_batches(&on("s0", "w", 0).id.log, 0, 1 << 20)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn repair_reads_a_dormant_stream_as_its_wake_would_after_segments_dropped() {
    // Why: a summary written before retention dropped segments is stale; repair's
    // reads of the stream out of RAM must answer as the woken stream does (`reconcile`),
    // not serve what went with the segments.
    let mut t = store_with(TINY);
    let names: Vec<String> = (0..6).map(|i| format!("s{i}")).collect();
    for seq in 0..6 {
        for n in &names {
            let x = on(n, "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
    }
    for seq in 0..20 {
        let x = on("z", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    t.s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    let sealed = t.log.reader().sealed();
    t.s.trim(sealed[2].0);
    let reads = |s: &Store| {
        let log = |n: &String| on(n, "w", 0).id.log;
        let fetch = |n: &String| -> Vec<_> {
            (0..6)
                .map(|f| s.log_batches(&log(n), f, 1 << 20).unwrap())
                .collect()
        };
        let fetched: Vec<_> = names.iter().map(fetch).collect();
        (
            s.inventory(0, 1 << 10, 1 << 10, |_, _| false).unwrap(),
            fetched,
        )
    };
    let asleep = reads(&t.s);
    assert!(names.iter().all(|n| !t.s.in_ram(n)), "read out of RAM");
    for n in &names {
        t.s.frontiers(Some(n)); // woken
    }
    assert_eq!(asleep, reads(&t.s), "as woken");
}

#[test]
fn copies_stay_readable_when_the_cap_drops_their_segment_unvacated() {
    let mut t = store_with(4096 + 1228);
    let xs: Vec<Batch> = (0..2)
        .flat_map(|q| [on("s", "w", q), on("q", "w", q)])
        .collect();
    for x in &xs {
        t.s.reserve(x);
        t.durable(x);
    }
    for seq in 2..6 {
        let x = on("q", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    let end = t.log.reader().sealed()[0].1;
    for k in &t.s.retained(&[0], &["s"], 0)["s"] {
        let r = t.log.reader().read(k.lsn).unwrap().unwrap();
        let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
    }
    for seq in 0..40 {
        let x = on("p", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    t.s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(!t.s.in_ram("s"));
    t.s.db.set_failpoint(Some("summary:read"));
    assert!(t.s.vacate(&[0]).is_err());
    t.s.db.set_failpoint(None);
    let floor = t.log.drop_until(end).unwrap();
    t.s.trim(floor);
    let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
    let got: Vec<u64> = got.iter().map(|id| id.first_seq).collect();
    assert_eq!(got, [0, 1], "the copies are read");
    let retry = kind(t.s.reserve(&on("s", "w", 0)));
    assert_eq!(retry, "duplicate");
}

#[test]
fn a_copy_of_a_batch_retention_forgot_meanwhile_is_never_served() {
    // Why: what to copy is read before the copy is written; a batch its stream's retention
    // forgot in between must stay forgotten, not come back through its copy.
    let (mut t, xs) = four_in_a_segment();
    let keep = t.s.retained(&[0], ALL, 0);
    let one = xs[0].bytes.len() as u64;
    assert_eq!(t.s.trim_stream("s", Some(6 * one), None, 0), 2);
    for k in &keep["s"] {
        let r = t.log.reader().read(k.lsn).unwrap().unwrap();
        if !t.s.retains(k.lsn, &r.meta) {
            continue; // as Node::copy_forward: forgotten or replaced since picked
        }
        let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
    }
    assert_eq!(t.s.totals().0, 6);
    assert_eq!(t.s.read("s", 0, 1000).unwrap().0.len(), 18);
    assert!(t.s.get(&xs[1].id).is_none());
    assert!(t.s.get(&xs[2].id).is_some());
}

#[test]
fn a_cursor_read_takes_a_log_whose_next_batch_was_copied_forward_by_sequence() {
    // Why: a copy forward puts a log's oldest batches after its later ones in this node's
    // order. Meeting a later one first, a read takes the log from its next batch by
    // sequence (as far as `max_bytes` goes), so neither the copy nor a stuck log elsewhere
    // in the stream (G, behind a gap) keeps it from being read.
    let (mut t, mut lens) = (store_with(TINY), vec![]);
    for x in [
        on("s", "L", 0),
        on("t", "x", 0),
        on("s", "G", 1),
        on("s", "M", 0),
    ]
    .into_iter()
    .chain((1..4).map(|i| on("s", "L", i)))
    {
        t.s.reserve(&x);
        t.durable(&x);
        lens.push(x.bytes.len());
    }
    assert!(lens.iter().all(|&l| l == lens[0]));
    assert_eq!(t.log.reader().sealed()[0], (0, 2), "L/0 and t/x/0");
    assert_eq!(clean(&mut t, 1, &["s"], false), 1);
    let ids = |max| {
        let (bs, _) = t.s.read_cursor("s", &Cursor::new(), max).unwrap();
        bs.into_iter()
            .map(|b| {
                let id = Batch::parse(b).unwrap().id;
                (id.log.writer, id.first_seq)
            })
            .collect::<Vec<_>>()
    };
    let all = [("M", 0), ("L", 0), ("L", 1), ("L", 2), ("L", 3)];
    let all: Vec<(String, u64)> = all.iter().map(|&(w, s)| (w.into(), s)).collect();
    assert_eq!(ids(1 << 20), all, "everything in order, in one read");
    // a batch reserved, not yet durable, is not taken
    assert!(matches!(t.s.reserve(&on("s", "L", 4)), Reserve::New));
    let (_, c) = t.s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap();
    assert_eq!(c[&w("s", "L")], 4);
    assert!(
        !c.contains_key(&w("s", "G")),
        "G, behind its gap, is where it was"
    );
    assert_eq!(ids(2 * lens[0]), all[..2], "only what fits");
    let (got, _) = drain(&t.s, "s", Cursor::new(), 2 * lens[0]);
    assert_eq!(got.len(), 5, "and the rest after");
}

#[test]
fn retention_at_a_segment_boundary_and_a_feed_of_every_stream_leave_dormant_streams_on_disk() {
    // Why: the node's retention drops whole segments, and a node holds millions of dormant
    // streams: neither that nor a feed of every stream may load each one from disk.
    let mut t = store_with(TINY);
    for seq in 0..4 {
        for name in ["s", "t", "u"] {
            let x = on(name, "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
    }
    // another stream's batches seal the segments theirs are in
    for seq in 0..6 {
        let x = on("f", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    let none = Dormancy {
        idle_ms: 0,
        budget: 0,
    };
    t.s.evict(none, 10);
    t.s.evict(none, 20);
    let h = t.s.hot_stats();
    assert_eq!(h.dormant, 3, "{h:?}");
    // the first segment starts at the floor: no summary is stale
    let f = t.s.frontiers(None);
    assert!(f.iter().any(|f| f.log.stream == "s"), "{f:?}");
    assert_eq!(
        t.s.hot_stats().loads,
        0,
        "a feed of every stream: none loaded"
    );
    let sealed = t.log.reader().sealed();
    t.s.trim(sealed[1].0);
    assert_eq!(
        t.s.hot_stats().loads,
        0,
        "a whole segment: no stream loaded"
    );
}

#[test]
fn a_checkpoint_with_nothing_changed_writes_nothing() {
    // Why: every node checkpoints at every retention pass (10 s); an idle node must not pay
    // a database commit and an fsync for each.
    let mut t = store_with(1 << 20);
    let x = on("s", "w", 0);
    t.s.reserve(&x);
    t.durable(&x);
    t.s.checkpoint().unwrap();
    t.s.set_failpoint(Some("summary:before_commit"));
    t.s.checkpoint().expect("nothing to write: no commit");
    // and after a reopen, the same
    let s = reopen(&t);
    s.checkpoint().expect("as the database holds it");
    let x = on("s", "w", 1);
    t.s.reserve(&x);
    t.durable(&x);
    assert!(
        t.s.checkpoint().is_err(),
        "a change is written (and fails here)"
    );
}

#[test]
fn a_checkpoint_keeps_the_batches_in_ram_as_runs_of_lsns() {
    // Why: the checkpoint is rewritten at every pass: one entry per run, not per batch.
    let mut t = store_with(1 << 20);
    for seq in 0..3 {
        let x = on("s", "w", seq);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.checkpoint().unwrap();
    let cp = t.s.db.checkpoint().unwrap().expect("written");
    assert_eq!(cp.ram.len(), 1, "{:?}", cp.ram);
    let a = cp.ram[0].0;
    assert_eq!(cp.ram[0].1 - a, 3);
    // a batch between them forgotten: two runs, not one over it
    for x in [on("u", "w", 0), on("s", "w", 3)] {
        t.s.reserve(&x);
        t.durable(&x);
    }
    assert!(t.s.trim_stream("u", Some(0), None, 0) > 0);
    t.s.checkpoint().unwrap();
    let cp = t.s.db.checkpoint().unwrap().expect("written");
    assert_eq!(cp.ram, [(a, a + 3), (a + 4, a + 5)]);
}

#[test]
fn the_budget_counts_each_stream_s_logs_and_a_stream_loaded_by_a_use_is_used_now() {
    // Why: the budget is what bounds RAM; a stream of two logs costs more than one of one,
    // and the streams used longest ago go first until the rest fit. A stream a use loads
    // back from disk counts as used then, or the next pass puts it straight out again.
    let mut t = store_with(TINY);
    for x in [
        on("a", "w", 0),
        on("b", "w", 0),
        on("b", "x", 0),
        on("c", "w", 0),
    ] {
        t.s.reserve(&x);
        t.durable(&x);
    }
    for seq in 0..6 {
        let x = on("f", "w", seq); // seals the segments of a, b and c
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    let keep = Dormancy {
        idle_ms: u64::MAX,
        budget: usize::MAX,
    };
    for (now, name) in [(10, "a"), (20, "b"), (30, "c")] {
        t.s.evict(keep, now);
        assert!(t.s.get(&on(name, "w", 0).id).is_some());
    }
    let hot = |t: &T| {
        let mut v: Vec<String> = t.s.inner.lock().streams.keys().cloned().collect();
        v.sort();
        v
    };
    // a, c and f cost 1536 each, b (two logs) 2048: 6656; 4400 holds c and f only
    let budget = Dormancy {
        idle_ms: u64::MAX,
        budget: 4400,
    };
    assert_eq!(t.s.evict(budget, 40), 2, "a, then b");
    assert_eq!(hot(&t), ["c", "f"]);
    // a, loaded back by a read at 50, stays; c, used at 30, goes
    t.s.evict(keep, 50);
    assert!(t.s.get(&on("a", "w", 0).id).is_some());
    let idle = Dormancy {
        idle_ms: 20,
        budget: usize::MAX,
    };
    t.s.evict(idle, 60);
    assert_eq!(hot(&t), ["a", "f"]);
}

#[test]
fn past_the_budget_only_as_many_streams_used_at_once_leave_as_it_needs() {
    // Why: every stream used between two passes carries the same use time. Past the budget,
    // putting all of them out would empty RAM of the streams in use and load them straight
    // back; only enough to fit go, and those left keep their logs in RAM.
    let mut t = store_with(TINY);
    let names = ["a", "b", "c", "d"];
    for name in names {
        let x = on(name, "w", 0);
        t.s.reserve(&x);
        t.durable(&x);
    }
    for seq in 0..6 {
        let x = on("f", "w", seq); // seals the segments of a to d
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    // a to d and f cost 1536 each: 7680; 5000 holds three
    let budget = Dormancy {
        idle_ms: u64::MAX,
        budget: 5000,
    };
    assert_eq!(t.s.evict(budget, 10), 2);
    let hot: Vec<String> = t.s.inner.lock().streams.keys().cloned().collect();
    assert_eq!(hot.len(), 3, "{hot:?}");
    assert!(hot.iter().any(|n| n == "f"));
    let loads = t.s.hot_stats().loads;
    for name in &hot {
        assert!(t.s.get(&on(name, "w", 0).id).is_some());
    }
    assert_eq!(
        t.s.hot_stats().loads,
        loads,
        "those left are in RAM, logs too"
    );
    for name in names {
        assert!(t.s.get(&on(name, "w", 0).id).is_some(), "{name} reads back");
    }
    assert_eq!(
        t.s.hot_stats().loads,
        loads + 2,
        "the two that left load back"
    );
}

#[test]
fn idle_streams_leave_ram_and_past_its_budget_the_least_recently_used_go_first() {
    // Why: the idle time keeps a stream in use in RAM, and the budget bounds RAM whatever
    // the idle time: past it the streams used longest ago leave first.
    let mut t = store_with(TINY);
    for name in ["s", "t", "u"] {
        let x = on(name, "w", 0);
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    let hot = |t: &T| {
        let mut v: Vec<String> = t.s.inner.lock().streams.keys().cloned().collect();
        v.sort();
        v
    };
    let keep = Dormancy {
        idle_ms: u64::MAX,
        budget: usize::MAX,
    };
    // used at 10, 20 and 30 (a use marks a stream with the last pass's clock)
    for (now, name) in [(10, "s"), (20, "t"), (30, "u")] {
        assert_eq!(t.s.evict(keep, now), 0);
        t.s.cursor_at(name, 0);
    }
    assert_eq!(
        t.s.evict(keep, 30),
        0,
        "within their idle time and the budget"
    );
    // idle for exactly 20 at 30: s goes, t (10) stays
    let idle = Dormancy {
        idle_ms: 20,
        budget: usize::MAX,
    };
    assert_eq!(t.s.evict(idle, 30), 1);
    assert_eq!(hot(&t), ["t", "u"]);
    assert_eq!(t.s.hot_stats().evictions, 1);
    // a budget for one stream: the older of t and u goes
    let one = {
        let g = t.s.inner.lock();
        cost(&g.streams["u"])
    };
    assert_eq!(one, 1536, "a stream of one log");
    let tight = Dormancy {
        idle_ms: u64::MAX,
        budget: one,
    };
    assert_eq!(t.s.evict(tight, 30), 1);
    assert_eq!(hot(&t), ["u"]);
    assert_eq!(t.s.evict(tight, 30), 0, "within the budget now");
    // a stream changed since its checkpoint stays until the next one has it
    for x in [on("u", "w", 1), on("f", "w", 0), on("f", "w", 1)] {
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb(); // u's segment is sealed now, f's batch the active one's
    let none = Dormancy {
        idle_ms: 0,
        budget: 0,
    };
    assert_eq!(
        t.s.evict(none, 40),
        0,
        "changed: not out before it is written"
    );
    t.s.checkpoint().unwrap();
    assert_eq!(t.s.evict(none, 40), 1);
    let h = t.s.hot_stats();
    assert_eq!((h.hot, h.evictions), (1, 3), "f has a batch in RAM");
    // and all of them answer from their summaries
    for name in ["s", "t", "u"] {
        assert!(t.s.get(&on(name, "w", 0).id).is_some(), "{name}");
    }
    assert_eq!(t.s.hot_stats().loads, 3);
    // a stream woken by a use, and a new one, are used now (the last pass's clock): within
    // their idle time
    let idle = Dormancy {
        idle_ms: 20,
        budget: usize::MAX,
    };
    t.s.evict(idle, 50);
    t.s.cursor_at("s", 0);
    for x in [on("v", "w", 0), on("f", "w", 2), on("f", "w", 3)] {
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    t.s.checkpoint().unwrap();
    let has = |t: &T, n: &str| hot(t).contains(&n.to_string());
    t.s.evict(idle, 69);
    t.s.evict(idle, 70);
    assert!(has(&t, "s") && has(&t, "v"), "used at 50, now 69");
    assert!(!has(&t, "t"), "used at 40");
    t.s.evict(idle, 71);
    assert!(!has(&t, "s") && !has(&t, "v"), "idle for 20 at 70");
}

#[test]
fn a_peer_is_followed_again_from_the_first_open_after_the_boot_it_followed() {
    // Why: a peer under write caching can lose its unsynced tail in a crash and log other
    // records at those LSNs; after two crashes the boot in between did too
    // (the Inventory model in crates/models/src/mesh_a.rs, `MC_inventory_lastboot`). Following on would skip them.
    let boots = [(3, 0), (5, 400), (7, 100), (9, 300)];
    assert_eq!(rejoin(500, 9, &boots), 500, "this boot: on from 500");
    assert_eq!(rejoin(500, 7, &boots), 300, "back to this boot's open");
    assert_eq!(rejoin(500, 5, &boots), 100, "back to the lowest open since");
    assert_eq!(rejoin(50, 5, &boots), 50, "below it nothing changed");
    assert_eq!(
        rejoin(500, 11, &boots),
        0,
        "a boot it does not know: from the start"
    );
    let t = store();
    for i in 0..70 {
        t.s.boot(i, 10 * i);
    }
    assert_eq!(t.s.rejoin(1000, 69), 1000);
    assert_eq!(t.s.rejoin(1000, 10), 110, "the boots after it");
    assert_eq!(
        t.s.rejoin(1000, 5),
        0,
        "older than the boots kept: from the start"
    );
    let back = reopen(&t);
    assert_eq!(back.rejoin(1000, 10), 110, "kept with the checkpoint");
}

#[test]
fn no_stream_leaves_ram_while_a_checkpoint_of_it_is_in_flight() {
    // Why: a checkpoint is taken under the lock and written without it; a stream it took
    // counts as written already. Out of RAM before the write, it would wake from its older
    // summary; and a write that fails must leave it changed (the Dormant model in crates/models/src/store.rs).
    let mut t = store_with(TINY);
    for x in [on("s", "w", 0), on("f", "w", 0), on("f", "w", 1)] {
        t.s.reserve(&x);
        t.durable(&x);
    }
    t.s.absorb();
    let all = Dormancy {
        idle_ms: 0,
        budget: 0,
    };
    let p = t.s.begin_checkpoint();
    assert_eq!(t.s.evict(all, 1), 0, "in flight");
    assert!(
        t.s.end_checkpoint(p, Err(anyhow::anyhow!("sync failed")))
            .is_err()
    );
    assert_eq!(t.s.evict(all, 1), 0, "not written: changed still");
    let p = t.s.begin_checkpoint();
    t.s.end_checkpoint(p, Ok(())).unwrap();
    assert_eq!(t.s.evict(all, 1), 1, "s is on disk now");
    assert!(t.s.get(&on("s", "w", 0).id).is_some());
}

mod dormant {
    macro_rules! dormant {
        ($($t:ident),* $(,)?) => {$(
            #[test]
            fn $t() {
                super::COLD.set(true);
                super::DOZE.set(true);
                super::$t();
            }
        )*};
    }
    dormant!(
        a_replacing_record_takes_a_conflicting_batchs_place_at_load,
        a_replacement_takes_the_batchs_place_and_the_feed_steps_over_it,
        a_batch_rewritten_before_its_write_counts_the_bytes_it_logged,
        trimming_past_a_gap_moves_the_frontier_over_what_follows,
        duplicate_and_conflict,
        a_duplicate_of_a_pending_batch_learns_how_it_ends,
        frontier_gaps,
        read_orders_by_event_time_with_deterministic_ties,
        failed_reservation_is_released,
        trim_forgets_old_batches_but_keeps_frontiers_and_refuses_reingest,
        tail_never_skips_a_batch_marked_durable_out_of_lsn_order,
        a_live_feed_joins_each_log_after_its_run_below_the_start,
        load_rebuilds_from_the_log,
        load_keeps_a_batch_logged_twice_once_and_refuses_conflicting_ones,
        trim_keeps_totals_and_the_boundary_batch_exact,
        has_needs_a_durable_copy_with_the_same_checksum,
        tail_stops_near_max_bytes_and_frontiers_filter_by_stream,
        a_stream_trims_to_its_own_byte_budget_and_leaves_others_alone,
        a_stream_trims_batches_older_than_its_age_limit,
        a_cursor_reads_every_batch_once_in_writer_order_in_small_steps,
        a_cursor_from_one_node_resumes_exactly_on_another,
        a_writers_batch_waits_until_its_predecessor_is_here,
        the_end_is_past_the_last_durable_batch_of_every_log_not_a_reserved_one,
        a_cursor_can_start_at_the_end_or_at_a_time,
        a_logs_batches_from_a_sequence_serve_repair_and_frontiers_track_gaps,
        a_cursor_read_stops_at_about_max_bytes,
        a_cursor_inside_a_batch_still_gets_that_batch,
        a_writer_idle_at_its_cursor_does_not_stall_the_others,
        a_batch_exactly_its_streams_age_limit_old_is_kept,
        a_logs_batches_start_at_the_batch_holding_the_sequence,
        a_writer_log_that_holds_nothing_leaves_ram_and_keeps_its_frontier,
    );
}

mod cold {
    macro_rules! cold {
        ($($t:ident),* $(,)?) => {$(
            #[test]
            fn $t() {
                super::COLD.set(true);
                super::$t();
            }
        )*};
    }
    cold!(
        a_replacing_record_takes_a_conflicting_batchs_place_at_load,
        a_replacement_takes_the_batchs_place_and_the_feed_steps_over_it,
        a_batch_rewritten_before_its_write_counts_the_bytes_it_logged,
        trimming_past_a_gap_moves_the_frontier_over_what_follows,
        duplicate_and_conflict,
        a_duplicate_of_a_pending_batch_learns_how_it_ends,
        frontier_gaps,
        read_orders_by_event_time_with_deterministic_ties,
        failed_reservation_is_released,
        trim_forgets_old_batches_but_keeps_frontiers_and_refuses_reingest,
        tail_never_skips_a_batch_marked_durable_out_of_lsn_order,
        a_live_feed_joins_each_log_after_its_run_below_the_start,
        load_rebuilds_from_the_log,
        load_keeps_a_batch_logged_twice_once_and_refuses_conflicting_ones,
        trim_keeps_totals_and_the_boundary_batch_exact,
        has_needs_a_durable_copy_with_the_same_checksum,
        tail_stops_near_max_bytes_and_frontiers_filter_by_stream,
        a_stream_trims_to_its_own_byte_budget_and_leaves_others_alone,
        a_stream_trims_batches_older_than_its_age_limit,
        a_cursor_reads_every_batch_once_in_writer_order_in_small_steps,
        a_cursor_from_one_node_resumes_exactly_on_another,
        a_writers_batch_waits_until_its_predecessor_is_here,
        the_end_is_past_the_last_durable_batch_of_every_log_not_a_reserved_one,
        a_cursor_can_start_at_the_end_or_at_a_time,
        a_logs_batches_from_a_sequence_serve_repair_and_frontiers_track_gaps,
        a_cursor_read_stops_at_about_max_bytes,
        a_cursor_inside_a_batch_still_gets_that_batch,
        a_writer_idle_at_its_cursor_does_not_stall_the_others,
        a_batch_exactly_its_streams_age_limit_old_is_kept,
        a_logs_batches_start_at_the_batch_holding_the_sequence,
        a_writer_log_that_holds_nothing_leaves_ram_and_keeps_its_frontier,
    );
}

/// The fence a reader's fold goes by (the CursorBound model in crates/models/src/cursor.rs, Fence).
mod model_fence {
    use super::*;
    use proptest::prelude::*;

    /// Why: the node's own writer (`node-{id}`, of `__positions` and `__floors`) takes its
    /// epoch from the clock at each start; a clock stepped back across a restart gives it
    /// an older one than the last, and fenced, its commits and floors were refused.
    #[test]
    fn the_node_s_own_streams_are_not_fenced() {
        let mut t = store();
        let own = |epoch| {
            let log = LogId {
                stream: "__positions".into(),
                writer: "node-0".into(),
                epoch,
            };
            Batch::parse(Batch::encode(&log, 0, &[(0, b"x")]).unwrap()).unwrap()
        };
        assert_eq!(kind(t.s.reserve_fenced(&own(5))), "new");
        t.durable(&own(5));
        assert_eq!(kind(t.s.reserve_fenced(&own(4))), "new");
    }

    /// Why: a fold (the CursorBound model in crates/models/src/cursor.rs, From) says a writer's epochs below it are
    /// read to their end: a read skips them, and only them. A later epoch at an ordinary
    /// position, another writer, or the same writer's fold in another stream says nothing
    /// of them, and they are read from their start.
    #[test]
    fn a_read_skips_only_the_epochs_a_fold_of_their_writer_covers() {
        let mut t = store();
        let logs = [("w", 1), ("w", 2), ("w", 3), ("x", 1)];
        for (w, e) in logs {
            let x = b(w, e, 0, &[(0, b"x")]);
            assert_eq!(kind(t.s.reserve(&x)), "new");
            t.durable(&x);
        }
        let l = |stream: &str, writer: &str, epoch| LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch,
        };
        let read = |c: &[(LogId, u64)]| -> Vec<(String, u64)> {
            let (got, _) =
                t.s.read_cursor("s", &c.iter().cloned().collect(), 1 << 20)
                    .unwrap();
            let mut ids: Vec<(String, u64)> = (got.into_iter())
                .map(|b| Batch::parse(b).unwrap().id.log)
                .map(|l| (l.writer, l.epoch))
                .collect();
            ids.sort();
            ids
        };
        let all: Vec<(String, u64)> = logs.iter().map(|&(w, e)| (w.into(), e)).collect();
        let without = |gone: &[(&str, u64)]| -> Vec<(String, u64)> {
            (all.iter())
                .filter(|x| !gone.iter().any(|g| (g.0, g.1) == (&x.0[..], x.1)))
                .cloned()
                .collect()
        };
        assert_eq!(
            read(&[(l("s", "w", 2), FOLDED)]),
            without(&[("w", 1), ("w", 2)])
        );
        assert_eq!(
            read(&[(l("s", "w", 3), 0)]),
            all,
            "no fold: read from their start"
        );
        assert_eq!(
            read(&[(l("t", "w", 9), FOLDED)]),
            all,
            "another stream's fold"
        );
        assert_eq!(read(&[(l("s", "x", 1), FOLDED)]), without(&[("x", 1)]));
    }

    /// Why: the fence of an epoch may be a newer one retired to its record on disk. A
    /// record that cannot be read says nothing: taking the batch would let a folded epoch
    /// grow, and refusing it as closed is final, so the outcome is unknown and retried.
    #[test]
    fn an_unreadable_record_of_a_newer_epoch_is_no_answer() {
        let mut t = store();
        let (newer, older) = (b("w", 2, 0, &[(0, b"x")]), b("w", 1, 0, &[(0, b"x")]));
        assert_eq!(kind(t.s.reserve(&newer)), "new");
        t.durable(&newer);
        t.s.trim(t.s.durable_len());
        t.s.checkpoint().unwrap(); // epoch 2 retired, its stream awake
        // (repair's copy: the older epoch in RAM, its writer's fence not looked up)
        assert_eq!(kind(t.s.reserve(&older)), "new");
        t.durable(&older);
        let retry = b("w", 1, 1, &[(1, b"y")]);
        t.s.db.set_failpoint(Some("summary:read"));
        let r = t.s.reserve_fenced(&retry);
        assert!(
            matches!(&r, Reserve::Error(e) if e.contains("epochs")),
            "{}",
            kind(r)
        );
        t.s.db.set_failpoint(None);
        assert_eq!(kind(t.s.reserve_fenced(&retry)), "closed");
    }

    /// Why: a deployment that names each producer after its pod, so every rollout adds writer
    /// logs to a stream, and each new writer's first batch looks up its epochs (the fence).
    /// A lookup that walked the stream's every log made an append cost linear in them
    /// (300,000 writers took hours). It looks at the writer's own logs only.
    #[test]
    fn a_writer_s_fence_looks_at_its_own_logs_only() {
        let mut t = store();
        let n = 2000;
        for i in 0..n {
            let x = b(&format!("w{i}"), 1, 0, &[(0, b"x")]);
            assert_eq!(kind(t.s.reserve_fenced(&x)), "new");
            t.durable(&x);
        }
        // (a new writer has no log yet: its lookup sees none)
        let visits = t.s.inner.lock().newest_visits.get();
        assert_eq!(visits, 0, "logs looked at for {n} writers' first batches");
        // a restart forgets the lookups: the next of a writer sees its one log
        t.s = reopen(&t);
        let x = b("w7", 2, 0, &[(0, b"x")]);
        assert_eq!(kind(t.s.reserve_fenced(&x)), "new");
        assert_eq!(t.s.inner.lock().newest_visits.get(), 1);
    }

    /// Why: the fence is a later epoch held durable. One only reserved may yet fail, and
    /// a reader cannot have folded it: the older epoch still takes batches.
    #[test]
    fn a_later_epoch_only_reserved_fences_nothing() {
        let t = store();
        let later = b("w", 2, 0, &[(0, b"x")]);
        assert_eq!(kind(t.s.reserve(&later)), "new");
        let older = b("w", 1, 0, &[(0, b"x")]);
        assert_eq!(kind(t.s.reserve_fenced(&older)), "new");
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// A new batch of this epoch of writer "w", made durable.
        Durable(u64),
        /// One of writer "x", or "w0" (beside "w" in order), copied by repair: no fence of "w".
        Other(bool, u64),
        /// Retention takes every batch, and a checkpoint retires the logs.
        Trim,
        Doze,
        Reopen,
        /// The stream deleted below the next epoch above the newest.
        Delete,
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]
        /// Why: a reader folds an epoch it has read to its end only because no node takes
        /// a new batch of it once the node holds a later epoch of its writer durable. The
        /// fence must hold with that epoch in RAM, retired, its stream dormant or the node
        /// restarted, never close the newest epoch, nor refuse what repair copies, and
        /// `ends` must say the epoch it fences below.
        #[test]
        fn an_epoch_below_the_newest_durable_one_of_its_writer_takes_no_batch(
            ops in prop::collection::vec(prop_oneof![
                4 => (1u64..5).prop_map(Op::Durable),
                2 => (any::<bool>(), 1u64..8).prop_map(|(x, e)| Op::Other(x, e)),
                1 => Just(Op::Trim),
                1 => Just(Op::Doze),
                1 => Just(Op::Reopen),
                1 => Just(Op::Delete),
            ], 1..16),
        ) {
            let mut t = store();
            let (mut newest, mut next) = (0u64, std::collections::BTreeMap::new());
            let mut floor = 0;
            // (per other writer: its next sequence, and the epochs it holds)
            let mut other = std::collections::BTreeMap::<&str, (u64, BTreeSet<u64>)>::new();
            for op in ops {
                match op {
                    Op::Other(x, e) => {
                        let w = if x { "x" } else { "w0" };
                        let (seq, epochs) = other.entry(w).or_default();
                        let y = b(w, e, *seq, &[(*seq, b"y")]);
                        if e < floor {
                            prop_assert_eq!(kind(t.s.reserve(&y)), "expired");
                        } else {
                            prop_assert_eq!(kind(t.s.reserve(&y)), "new");
                            t.durable(&y);
                            *seq += 1;
                            epochs.insert(e);
                        }
                    }
                    Op::Durable(e) if e < floor => {
                        let x = b("w", e, 0, &[(0, b"x")]);
                        prop_assert_eq!(kind(t.s.reserve_fenced(&x)), "expired");
                    }
                    Op::Durable(e) => {
                        let seq: u64 = *next.get(&e).unwrap_or(&0);
                        let x = b("w", e, seq, &[(seq, b"x")]);
                        if e < newest {
                            prop_assert_eq!(kind(t.s.reserve_fenced(&x)), "closed");
                        }
                        prop_assert_eq!(kind(t.s.reserve(&x)), "new", "repair is not fenced");
                        // (Pending: a reserved batch may be acknowledged after a fold)
                        let ends = t.s.ends("s").unwrap().0;
                        prop_assert_eq!(ends.get(&x.id.log).map(|e| e.1), Some(seq + 1));
                        t.durable(&x);
                        // (NoFencedCopy: once a newer epoch is here, a retry is no copy)
                        let held = if e < newest { "closed" } else { "duplicate" };
                        prop_assert_eq!(kind(t.s.reserve_fenced(&x)), held);
                        next.insert(e, seq + 1);
                        newest = newest.max(e);
                    }
                    Op::Trim => {
                        t.s.trim(t.s.durable_len());
                        t.s.checkpoint().unwrap();
                        // (TrimDone: nothing is left of any log, retired or not)
                        for (l, (trimmed, end)) in t.s.ends("s").unwrap().0 {
                            prop_assert_eq!(trimmed, end, "{:?}", l);
                        }
                    }
                    Op::Doze => {
                        t.s.checkpoint().unwrap();
                        t.s.evict(Dormancy { idle_ms: 0, budget: 0 }, now_ms());
                    }
                    Op::Reopen => t.s = reopen(&t),
                    // a new incarnation of the name: the deleted one's epochs fence nothing
                    Op::Delete => {
                        floor = floor.max(newest + 1);
                        t.s.set_floor("s", floor);
                        (newest, next) = (0, Default::default());
                        for (_, epochs) in other.values_mut() {
                            epochs.retain(|&e| e >= floor);
                        }
                    }
                }
                let (_, fences) = t.s.ends("s").unwrap();
                prop_assert_eq!(fences.get("w").copied().unwrap_or(0), newest);
                for (w, (_, epochs)) in &other {
                    let top = epochs.last().copied().unwrap_or(0);
                    prop_assert_eq!(fences.get(*w).copied().unwrap_or(0), top, "{}", w);
                }
            }
        }
    }
}

/// Why: a log flagged out of order makes every seek by time scan its stream to the end
/// (`Store::cursor_at`), and keeps `top` in its summary. Group commit marks a writer's batches
/// durable in the order their tasks wake, not their sequence: 30-55% of a pipelined writer's
/// batches were marked after a later one, every such log was flagged though its records were in
/// order in the log. Only a batch later in the log than one after it in sequence is out of order.
#[test]
fn a_log_in_order_in_the_log_is_not_flagged_for_the_order_it_was_marked_durable() {
    let ooo = |t: &T, writer: &str| {
        let g = t.s.inner.lock();
        let log = LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch: 1,
        };
        g.logs.0[&g.ix[&log]].ooo
    };
    let log_it = |t: &mut T, b: &Batch| {
        let m = Meta {
            key: encode_log_key(&b.id.log),
            first_seq: b.id.first_seq,
            count: b.count,
            tag: batch_ident(&b.bytes),
            time_ms: 1,
            accept_ms: 1,
        };
        t.log.append(&[(m, &b.bytes[..])]).unwrap()
    };
    let mut t = store();
    // logged in sequence, marked durable the other way round: in order
    let (a, c) = (b("w", 1, 0, &[(1, b"a")]), b("w", 1, 1, &[(1, b"c")]));
    for x in [&a, &c] {
        assert!(matches!(t.s.reserve(x), Reserve::New));
    }
    let (la, lc) = (log_it(&mut t, &a), log_it(&mut t, &c));
    t.s.mark_durable(&c, lc);
    t.s.mark_durable(&a, la);
    assert!(
        !ooo(&t, "w"),
        "a log in order in the log, marked durable out of order"
    );
    // logged the other way round: out of order, whichever is marked first
    for first_marked in [0, 1] {
        let w = format!("v{first_marked}");
        let (a, c) = (b(&w, 1, 0, &[(1, b"a")]), b(&w, 1, 1, &[(1, b"c")]));
        for x in [&a, &c] {
            assert!(matches!(t.s.reserve(x), Reserve::New));
        }
        let (lc, la) = (log_it(&mut t, &c), log_it(&mut t, &a));
        let marks = [(&a, la), (&c, lc)];
        for i in [first_marked, 1 - first_marked] {
            t.s.mark_durable(marks[i].0, marks[i].1);
        }
        assert!(ooo(&t, &w), "seq 0 later in the log than seq 1, {w}");
    }
    // a batch after an absorbed one in sequence, logged after it: in order; one before it in
    // sequence, logged after it (a late one): out of order
    let (x0, x2) = (b("x", 1, 0, &[(1, b"0")]), b("x", 1, 2, &[(1, b"2")]));
    let x1 = b("x", 1, 1, &[(1, b"1")]);
    for x in [&x0, &x2] {
        t.s.reserve(x);
        let l = log_it(&mut t, x);
        t.s.mark_durable(x, l);
    }
    t.s.absorb();
    assert!(!ooo(&t, "x"));
    t.s.reserve(&x1);
    let l = log_it(&mut t, &x1);
    t.s.mark_durable(&x1, l);
    assert!(ooo(&t, "x"), "a late batch behind an absorbed one");
}
