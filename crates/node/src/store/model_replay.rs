use super::*;
use crate::proto::{batch_ident, encode_log_key, encode_replacing_key};
use icecore_storage::record::Meta;
use proptest::prelude::*;

fn log_id(w: usize) -> LogId {
    LogId {
        stream: "s".into(),
        writer: format!("w{w}"),
        epoch: 1,
    }
}

fn batch(w: usize, seq: u64, v: u8) -> Batch {
    Batch::parse(Batch::encode(&log_id(w), seq, &[(seq, &[v; 40][..])]).unwrap()).unwrap()
}

/// A log of segments of a few batches each.
fn open(dir: &tempfile::TempDir) -> icecore_storage::Log {
    let mut c = icecore_storage::Config::new(dir.path());
    c.segment_size = 4096 + 600;
    c.spares = 0;
    icecore_storage::Log::open(c).unwrap()
}

fn write(log: &mut icecore_storage::Log, b: &Batch, replacing: bool) -> Lsn {
    let m = Meta {
        key: match replacing {
            true => encode_replacing_key(&b.id.log),
            false => encode_log_key(&b.id.log),
        },
        first_seq: b.id.first_seq,
        count: b.count,
        tag: batch_ident(&b.bytes),
        time_ms: log.next_lsn(),
        accept_ms: log.next_lsn(),
    };
    log.append(&[(m, &b.bytes[..])]).unwrap()
}

/// What a node answers from its index: totals, frontiers, and each log's batches.
fn answers(s: &Store) -> Vec<String> {
    let mut v = vec![
        format!("{:?}", s.totals()),
        format!("{:?}", s.frontiers(None)),
    ];
    v.extend((0..3).map(|w| format!("{:?}", s.ids(&log_id(w), 0, 1000))));
    v.push(format!("{:?}", s.lsns("s")));
    v
}

fn reads(s: &Store) -> u64 {
    s.inner.lock().reads.get()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Why: a start replays the log a chunk of its index at a time, and the segments a
    /// chunk ends past leave RAM before the next: a later record of a log is then checked
    /// against batches on disk. However the chunks fall, the store must come out as from
    /// one chunk (all in RAM while it is replayed: the reference), with every writer's
    /// batches in any order of arrival (late ones: a repair), logged twice (a repair that
    /// raced a replicate) or replaced (a majority's bytes), and a retention pass's copies of
    /// all of it logged past the checkpoint (a node that died before the pass's own).
    #[test]
    fn a_replay_answers_the_same_however_its_chunks_fall(
        ops in prop::collection::vec((0usize..3, 0u64..24, 0u8..2, 0u8..8), 1..80),
        chunk in 1usize..9,
        cut in 0usize..80,
        pass in any::<bool>(),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let db = Db::memory();
        let live = Store::open(log.reader(), db.share()).unwrap();
        // (a record logged twice before the checkpoint, and after it)
        let cut = cut % ops.len(); // (the replays from nothing are `whole` and `chunked`)
        let (mut twice, mut after) = (false, false);
        // each batch's bytes as the store holds them, by first sequence
        let mut held = BTreeMap::new();
        // the LSN of each batch a restore logged again in its own place (a scrub's)
        let mut restored = BTreeMap::new();
        for (i, (w, seq, v, kind)) in ops.into_iter().enumerate() {
            let b = batch(w, seq, v);
            match (live.reserve(&b), kind) {
                (Reserve::New, _) => {
                    let lsn = write(&mut log, &b, false);
                    live.mark_durable(&b, lsn);
                    held.insert((w, seq), b);
                }
                // the same bytes logged again, as a repair that raced a replicate did
                (Reserve::Duplicate(_), 0) => {
                    write(&mut log, &b, false);
                    match i <= cut {
                        true => twice = true,
                        false => after = true,
                    }
                }
                (Reserve::Conflict(_), 0) if live.replaceable(&b) => {
                    let lsn = write(&mut log, &b, true);
                    live.replace(&b, lsn);
                    held.insert((w, seq), b);
                    restored.remove(&(w, seq));
                }
                // the same bytes logged in the place of a copy that no longer reads, as a
                // scrub's restore does (the Scrub model, replay_keeps_replacement)
                (Reserve::Duplicate(_), 1) if live.restorable(&b) => {
                    let lsn = write(&mut log, &b, true);
                    live.replace(&b, lsn);
                    restored.insert((w, seq), lsn);
                }
                _ => {}
            }
            // (in slices: the checkpoint may find a segment absorbed in part)
            live.absorb_some(kind as usize % 3);
            if i == cut {
                live.checkpoint().unwrap();
            }
        }
        if pass {
            held.values().for_each(|b| _ = write(&mut log, b, false));
            after = true;
        }
        let whole = Store::replay(log.reader(), Db::memory(), 1 << 16, &Recovery::default()).unwrap();
        let chunked = Store::replay(log.reader(), Db::memory(), chunk, &Recovery::default()).unwrap();
        prop_assert_eq!(answers(&chunked), answers(&whole));
        prop_assert_eq!(answers(&live)[..2].to_vec(), answers(&whole)[..2].to_vec());
        // a restored batch is served from its restore after a replay, not from the copy
        // it took the place of
        for lsn in restored.values() {
            prop_assert!(whole.lsns("s").contains(lsn), "lsn {} {:?}", lsn, whole.lsns("s"));
        }
        // the replay's overlap, its runs kept, is `overlap`'s (the reference) wherever asked
        let g = chunked.inner.lock();
        let r = &chunked.reader;
        for w in 0..3 {
            let Some((ix, _)) = g.log(&log_id(w)) else { continue };
            for (first, n) in (0..26).flat_map(|f| (1..4).map(move |n| (f, n))) {
                let key = |h: Option<(u64, Entry)>| h.map(|(s, e)| (s, e.lsn, e.count, e.crc));
                let want = key(g.overlap(r, ix, first, first + n).unwrap());
                let got = key(g.replay_overlap(&mut Ran::new(), r, ix, first, first + n).unwrap());
                prop_assert_eq!(got, want, "w{} {}..{}", w, first, first + n);
            }
        }
        drop(g);
        // and from the checkpoint taken on the way (a segment absorbed in part, maybe),
        // the log past it replayed. (Not with a record this store was never told of logged
        // before it: only a replay meets a second copy, and the checkpoint of a store that
        // was not told waits below it for good. One logged after it, as a pass's copies
        // that died before their checkpoint: as the whole replay.)
        if !twice {
            let again = Store::replay(log.reader(), db, chunk, &Recovery::default()).unwrap();
            prop_assert_eq!(answers(&again), answers(if after { &whole } else { &live }));
        }
    }
}

proptest! {
    /// Why: a replay answers "no batch of this log reaches into these sequences" from
    /// the runs it has met, without a read. The runs are exactly the sequences added
    /// (a set of them is the reference), kept as few as they can be: in order, apart,
    /// those that touch merged (a log in sequence is one run however long it is).
    #[test]
    fn runs_of_sequences_hold_exactly_what_was_added_in_as_few_runs_as_can_be(
        adds in prop::collection::vec((0u64..40, 0u64..6), 0..30),
        asks in prop::collection::vec((0u64..44, 1u64..6), 1..20),
    ) {
        let mut runs = vec![];
        let mut set = std::collections::BTreeSet::new();
        for (lo, n) in adds {
            cover(&mut runs, lo, lo + n);
            set.extend(lo..lo + n);
            let held: Vec<u64> = runs.iter().flat_map(|r| r.0..r.1).collect();
            prop_assert_eq!(&held, &set.iter().copied().collect::<Vec<_>>(), "{:?}", runs);
            prop_assert!(runs.windows(2).all(|w| w[0].1 < w[1].0), "apart: {:?}", runs);
            prop_assert!(runs.iter().all(|r| r.0 < r.1), "{:?}", runs);
        }
        for (lo, n) in asks {
            let none = set.range(lo..lo + n).next().is_none();
            prop_assert_eq!(clear_of(&runs, lo, lo + n), none, "{}..{} of {:?}", lo, lo + n, runs);
        }
    }
}

/// Why: a node that was down gets what it missed from its peers while new batches of the
/// same writers keep arriving, so its log holds a writer's batches out of sequence over
/// many segments. A replay of that log checked every late batch against the index of
/// every segment logged since the writer went ahead, and walked them all again for the
/// writer's frontier: on a 78 GiB log that read 207 GB in 15 minutes without finishing
/// (an earlier change). A replay reads a segment's index for a log at most once.
#[test]
fn a_replay_of_batches_that_arrived_late_reads_each_segment_s_index_once() {
    // 0..10 in order; then 40..200 as they are written, 10..40 behind them (a repair)
    let late = (10..40).map(Some).chain(std::iter::repeat(None));
    let order = (0..10).chain(
        (40..200)
            .zip(late)
            .flat_map(|(a, b)| [Some(a), b])
            .flatten(),
    );
    let order: Vec<u64> = order.collect();
    // from nothing, and from a checkpoint taken while the late ones arrived (those the
    // checkpoint had in RAM are put back, the rest replayed)
    for checkpoint_at in [None, Some(30), Some(31), Some(60)] {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let db = Db::memory();
        let live = Store::open(log.reader(), db.share()).unwrap();
        for (i, &seq) in order.iter().enumerate() {
            let b = batch(0, seq, 0);
            assert!(matches!(live.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b, false);
            live.mark_durable(&b, lsn);
            if Some(i) == checkpoint_at {
                live.absorb();
                live.checkpoint().unwrap();
            }
        }
        let s = Store::replay(log.reader(), db, 4, &Recovery::default()).unwrap();
        let f = s.frontier(&log_id(0));
        assert_eq!((f.contiguous, f.high), (200, 200));
        let segments = log.reader().sealed().len() as u64;
        assert!(segments > 20, "{segments} segments");
        assert!(
            reads(&s) <= segments,
            "from {checkpoint_at:?}: {} index reads for {segments} segments",
            reads(&s)
        );
    }
}

/// Why: a copy is checked against the absorbed segments whose range reaches into its own,
/// and only those: not the one whose range ends where the copy starts, nor the one whose
/// range starts where it ends. Copies of the first and the last batch of a segment in the
/// middle of a log in sequence read that segment's run, once to learn it (`clear`) and
/// once to find the original, and no neighbour's.
#[test]
fn a_copy_reads_only_the_segment_whose_range_reaches_into_it_not_its_neighbours() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = open(&dir);
    let db = Db::memory();
    let live = Store::open(log.reader(), db.share()).unwrap();
    for seq in 0..30 {
        let b = batch(0, seq, 0);
        assert!(matches!(live.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b, false);
        live.mark_durable(&b, lsn);
    }
    let b = batch(1, 0, 0); // seals the last of them
    assert!(matches!(live.reserve(&b), Reserve::New));
    let lsn = write(&mut log, &b, false);
    live.mark_durable(&b, lsn);
    live.absorb();
    live.checkpoint().unwrap();
    // a segment with neighbours that touch it on both sides
    let (lo, hi) = {
        let g = live.inner.lock();
        let (_, l) = g.log(&log_id(0)).unwrap();
        let p = &l.cold[l.cold.len() / 2];
        let i = l.cold.len() / 2;
        assert!(
            i > 0 && i + 1 < l.cold.len() && p.hi - p.lo >= 2,
            "{:?}",
            l.cold
        );
        assert_eq!((l.cold[i - 1].hi, l.cold[i + 1].lo), (p.lo, p.hi));
        (p.lo, p.hi)
    };
    write(&mut log, &batch(0, lo, 0), false);
    write(&mut log, &batch(0, hi - 1, 0), false);
    let s = Store::replay(log.reader(), db, 4, &Recovery::default()).unwrap();
    assert_eq!(s.totals().0, 31, "each copy is its original's duplicate");
    assert_eq!(reads(&s), 2, "copies of {lo} and {}", hi - 1);
}

/// Why: a checkpoint can find a segment absorbed in part. A replay that keeps the run it
/// read of it, then absorbs the rest of the segment, must still find a copy of a batch in
/// that rest a duplicate: one replayed as new is served twice, and a conflicting one
/// would be taken (the review of an earlier change).
#[test]
fn a_copy_of_a_batch_absorbed_after_its_segment_s_run_was_read_is_a_duplicate() {
    for chunk in 1..=8 {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let db = Db::memory();
        let live = Store::open(log.reader(), db.share()).unwrap();
        let put = |log: &mut icecore_storage::Log, w: usize, seq: u64| {
            let b = batch(w, seq, 0);
            assert!(matches!(live.reserve(&b), Reserve::New));
            let lsn = write(log, &b, false);
            live.mark_durable(&b, lsn);
        };
        (0..6).for_each(|seq| put(&mut log, 0, seq));
        put(&mut log, 1, 0);
        live.absorb_some(4);
        live.checkpoint().unwrap();
        for seq in 0..6 {
            write(&mut log, &batch(0, seq, 0), false);
        }
        let s = Store::replay(log.reader(), db.share(), chunk, &Recovery::default()).unwrap();
        assert_eq!(s.totals().0, 7, "chunk {chunk}: a copy replayed as new");
    }
}

/// Why: a retention pass logs its copies, then checkpoints, then drops the segments they
/// came from. A node killed between the copies and the checkpoint replays every copy
/// against its original, still in the log: each one read its log's index run in the
/// original's segment again, so a pass of a million copies cost a million index reads at
/// the next start (an earlier change, part 2). A replay reads a segment's index for a log once.
#[test]
fn a_replay_of_a_pass_s_copies_before_its_drop_reads_each_segment_s_index_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = open(&dir);
    let db = Db::memory();
    let live = Store::open(log.reader(), db.share()).unwrap();
    let put = |log: &mut icecore_storage::Log, w: usize, seq: u64| {
        let b = batch(w, seq, 0);
        assert!(matches!(live.reserve(&b), Reserve::New));
        let lsn = write(log, &b, false);
        live.mark_durable(&b, lsn);
    };
    for seq in 0..60 {
        put(&mut log, 0, seq);
    }
    put(&mut log, 1, 0); // seals the last of them
    live.absorb();
    live.checkpoint().unwrap();
    // the pass's copies are logged; the node dies before its checkpoint and drop
    for seq in 0..60 {
        write(&mut log, &batch(0, seq, 0), false);
    }
    let s = Store::replay(log.reader(), db, 4, &Recovery::default()).unwrap();
    let f = s.frontier(&log_id(0));
    assert_eq!((f.contiguous, f.high), (60, 60));
    assert_eq!(s.totals().0, 61, "each copy is its original's duplicate");
    let segments = log.reader().sealed().len() as u64;
    assert!(
        reads(&s) <= segments,
        "{} index reads for {segments} segments",
        reads(&s)
    );
}

/// Why: the append path. A writer's next batch starts where its last absorbed segment's
/// range ends: storing it and moving the frontier past it reads no index.
#[test]
fn appends_in_sequence_read_no_index_however_many_segments_hold_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = open(&dir);
    let s = Store::load(log.reader()).unwrap();
    for seq in 0..30 {
        let b = batch(0, seq, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b, false);
        s.mark_durable(&b, lsn);
        s.absorb();
    }
    assert!(s.absorbed_end() > 20);
    assert_eq!(s.frontier(&log_id(0)).contiguous, 30);
    assert_eq!(reads(&s), 0);
}

/// Why: the batch that closes a gap moves the frontier through everything after it. That
/// walk reads each absorbed segment it goes through once, and none again where it ends.
#[test]
fn a_frontier_walks_each_absorbed_segment_after_a_gap_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = open(&dir);
    let s = Store::load(log.reader()).unwrap();
    let mut put = |w, seq| {
        let b = batch(w, seq, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b, false);
        s.mark_durable(&b, lsn);
    };
    (0..5).chain(6..20).for_each(|seq| put(0, seq));
    // (another writer's batches seal the segment of the last ones)
    (0..6).for_each(|seq| put(1, seq));
    s.absorb();
    let through = {
        let g = s.inner.lock();
        let (_, l) = g.log(&log_id(0)).unwrap();
        assert!(l.batches.is_empty() && l.cold.last().unwrap().hi == 20);
        l.cold.iter().filter(|p| p.hi > 6).count() as u64
    };
    assert!(through > 2, "{through} segments");
    let b = batch(0, 5, 0);
    assert!(matches!(s.reserve(&b), Reserve::New));
    let lsn = write(&mut log, &b, false);
    let before = reads(&s);
    s.mark_durable(&b, lsn);
    assert_eq!(s.frontier(&log_id(0)).contiguous, 20);
    assert_eq!(reads(&s) - before, through);
}

/// Why: no node writes a record of no events, but an index that said so (damage its
/// checksum did not catch, a bug of another version) must not keep a node from starting:
/// the frontier stops there; it does not walk in place for good.
#[test]
fn a_record_of_no_events_does_not_keep_a_replay_from_ending() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = open(&dir);
    for seq in 0..5 {
        write(&mut log, &batch(0, seq, 0), false);
    }
    let b = batch(0, 5, 0);
    let m = Meta {
        key: encode_log_key(&b.id.log),
        first_seq: 5,
        count: 0,
        tag: batch_ident(&b.bytes),
        time_ms: 5,
        accept_ms: 5,
    };
    log.append(&[(m, &b.bytes[..])]).unwrap();
    let s = Store::replay(log.reader(), Db::memory(), 4, &Recovery::default()).unwrap();
    assert_eq!(s.frontier(&log_id(0)).contiguous, 5);
}

/// Why: a late batch in a gap is in the range of at most the one segment that holds the
/// sequences on both sides of the gap, and so is the sequence still missing after it: a
/// replay reads that segment's index at most, not those of the segments around.
#[test]
fn a_replay_reads_only_the_index_of_a_segment_whose_range_holds_the_late_batch() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = open(&dir);
    let db = Db::memory();
    let live = Store::open(log.reader(), db.share()).unwrap();
    let mut put = |seq| {
        let b = batch(0, seq, 0);
        assert!(matches!(live.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b, false);
        live.mark_durable(&b, lsn);
    };
    (0..20).chain(22..60).for_each(&mut put);
    live.absorb();
    live.checkpoint().unwrap();
    put(20);
    // from nothing: the replay met every batch itself. From the checkpoint it knows the
    // absorbed segments by their ranges: it reads the one whose range spans the gap (19
    // and 22 are in it), and no other
    for (db, read) in [(Db::memory(), 0), (db, 1)] {
        let s = Store::replay(log.reader(), db, 4, &Recovery::default()).unwrap();
        let f = s.frontier(&log_id(0));
        assert_eq!((f.contiguous, f.high), (21, 60));
        assert_eq!(reads(&s), read);
    }
}

/// Why: a roll writes the sealed segment's index after it returns, and until then a
/// point lookup in the segment scans it. Its batches stay in RAM till the index is
/// written: an absorb waits for it, without the store's lock, so appends go on.
#[test]
fn absorb_waits_for_the_index_of_a_segment_and_appends_go_on() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(std::sync::Mutex::new(()));
    let mut c = icecore_storage::Config::new(dir.path());
    (c.segment_size, c.spares) = (4096 + 600, 0);
    c.failpoints.hold_index = Some(hold.clone());
    let mut log = icecore_storage::Log::open(c).unwrap();
    let s = Arc::new(Store::open(log.reader(), Db::memory()).unwrap());
    let held = hold.lock().unwrap();
    let mut seq = 0;
    while log.reader().sealed().is_empty() {
        let b = batch(0, seq, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b, false);
        s.mark_durable(&b, lsn);
        seq += 1;
    }
    let s2 = s.clone();
    let t = std::thread::spawn(move || s2.absorb());
    std::thread::sleep(std::time::Duration::from_millis(50));
    let b = batch(0, seq, 0);
    assert!(
        matches!(s.reserve(&b), Reserve::New),
        "the store is not held"
    );
    assert_eq!(s.absorbed_end(), 0, "its batches stay in RAM");
    assert!(!t.is_finished());
    drop(held);
    t.join().unwrap();
    assert_eq!(s.absorbed_end(), log.reader().sealed()[0].1, "and leave");
}

/// Why: every append takes the store's lock twice (`reserve`, `mark_durable`), on a
/// runtime worker that blocks for it. An absorb that let the lock go only to hand it to
/// one waiter a slice (`bump`) kept it nearly all its length, and the workers queued
/// behind it: appends stalled for the whole absorb of a sealed segment (0.1 s at 200k
/// batches), the in-pass p99 of a capped log. It leaves the lock free at least as long
/// as a slice held it.
#[test]
fn absorb_leaves_the_store_s_lock_free_between_slices() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path());
    c.segment_size = 64 << 10;
    let mut log = icecore_storage::Log::open(c).unwrap();
    let s = Arc::new(Store::open(log.reader(), Db::memory()).unwrap());
    for round in 0..20u64 {
        let bs: Vec<Batch> = (0..300).map(|i| batch(0, round * 300 + i, 0)).collect();
        let items: Vec<(Meta, &[u8])> = (bs.iter())
            .map(|b| {
                assert!(matches!(s.reserve(b), Reserve::New));
                let key = encode_log_key(&b.id.log);
                let m = Meta {
                    key,
                    first_seq: b.id.first_seq,
                    count: b.count,
                    tag: batch_ident(&b.bytes),
                    time_ms: 0,
                    accept_ms: 0,
                };
                (m, &b.bytes[..])
            })
            .collect();
        let first = log.append(&items).unwrap();
        for (i, b) in bs.iter().enumerate() {
            s.mark_durable(b, first + i as u64);
        }
    }
    log.wait_index().unwrap();
    assert!(log.reader().sealed().len() >= 3, "segments to absorb");
    let s2 = s.clone();
    let t = std::thread::spawn(move || s2.absorb());
    let (mut free, mut held) = (0u64, 0u64);
    while !t.is_finished() {
        match s.inner.try_lock() {
            Some(_) => free += 1,
            None => held += 1,
        }
    }
    t.join().unwrap();
    assert!(s.absorbed_end() > 0, "it absorbed");
    assert!(free * 2 >= held, "free {free} of {} samples", free + held);
}

/// Why: a replay that cannot read a segment's index cannot say whether a record repeats
/// or conflicts with a batch in it: the node refuses to start, as it does when the index
/// does not read for any other record, and does not index the record as new.
#[test]
fn a_replay_that_cannot_read_the_index_a_late_batch_falls_in_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = open(&dir);
    let db = Db::memory();
    let live = Store::open(log.reader(), db.share()).unwrap();
    let mut put = |seq| {
        let b = batch(0, seq, 0);
        assert!(matches!(live.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b, false);
        live.mark_durable(&b, lsn);
    };
    // 5 is missing when the checkpoint is taken, and arrives after it
    (0..5).chain(6..14).for_each(&mut put);
    live.absorb();
    live.checkpoint().unwrap();
    assert!(
        live.absorbed_end() >= 8,
        "5 lies in an absorbed segment's range"
    );
    put(5);
    log.wait_index().unwrap();
    let open = || Store::replay(log.reader(), db.share(), 4, &Recovery::default());
    assert_eq!(open().unwrap().frontier(&log_id(0)).contiguous, 14);
    for f in std::fs::read_dir(dir.path()).unwrap() {
        let p = f.unwrap().path();
        if p.extension().is_some_and(|e| e == "idx") {
            let f = std::fs::File::options().write(true).open(&p).unwrap();
            f.set_len(0).unwrap();
        }
    }
    assert!(open().is_err());
}

/// Why: a frontier says what a node holds, and repair asks its peers for the rest. Where
/// a segment's index does not read, the frontier stops at what is known (the peers are
/// asked again for what follows, which is a duplicate at worst), and the node goes on.
#[test]
fn a_frontier_stops_where_a_segment_s_index_does_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = open(&dir);
    let s = Store::load(log.reader()).unwrap();
    let first = batch(0, 0, 0);
    assert!(matches!(s.reserve(&first), Reserve::New));
    for seq in 1..12 {
        let b = batch(0, seq, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b, false);
        s.mark_durable(&b, lsn);
    }
    log.wait_index().unwrap();
    s.absorb();
    assert_eq!(s.frontier(&log_id(0)).contiguous, 0, "0 is not here yet");
    for f in std::fs::read_dir(dir.path()).unwrap() {
        let p = f.unwrap().path();
        if p.extension().is_some_and(|e| e == "idx") {
            let f = std::fs::File::options().write(true).open(&p).unwrap();
            f.set_len(0).unwrap();
        }
    }
    let lsn = write(&mut log, &first, false);
    s.mark_durable(&first, lsn);
    let f = s.frontier(&log_id(0));
    assert_eq!((f.contiguous, f.high), (1, 12));
}

/// Why: a restart puts back the batches in RAM at its checkpoint after it drops the
/// segments retention removed since (`Store::replay`). A drop that forgot a log up to one
/// of those batches left the log contiguous to it, and the batch carries it on: the
/// frontier after the restart is the one before, or repair asks for what is here.
#[test]
fn a_restart_carries_a_log_on_past_a_batch_a_dropped_segment_trimmed_it_up_to() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = open(&dir);
    let db = Db::memory();
    let live = Store::open(log.reader(), db.share()).unwrap();
    let put = |log: &mut icecore_storage::Log, w: usize, seq: u64| {
        let b = batch(w, seq, 0);
        assert!(matches!(live.reserve(&b), Reserve::New));
        let lsn = write(log, &b, false);
        live.mark_durable(&b, lsn);
    };
    // the first segment: 0 and 2 of the log (1 never came), then another log's batches
    // until it is sealed; the second, in RAM: 3
    put(&mut log, 0, 0);
    put(&mut log, 0, 2);
    let mut seq = 0;
    while log.segments().0.is_empty() {
        put(&mut log, 1, seq);
        seq += 1;
    }
    put(&mut log, 0, 3);
    live.absorb();
    assert_eq!(live.frontier(&log_id(0)).contiguous, 1);
    // retention as the node runs it: a checkpoint, then the segment dropped
    live.checkpoint().unwrap();
    let floor = log.drop_until(log.segments().0[0].end).unwrap();
    live.trim(floor);
    assert_eq!(live.frontier(&log_id(0)).contiguous, 4);
    let back = Store::open(log.reader(), db.share()).unwrap();
    assert_eq!(back.frontier(&log_id(0)).contiguous, 4);
}

/// Why: when retention drops a segment, a log forgets the gap below the lowest batch it
/// still holds (`Inner::below_held`), which it finds in the index of a segment it still
/// has. Where that index does not read, it cannot know the gap is below all it holds: it
/// forgets only what the dropped segment held, and the gap stays missing (asked of the
/// peers, refused by none), and the node goes on.
#[test]
fn a_trim_that_cannot_read_the_index_forgets_only_what_was_dropped() {
    for readable in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let s = Store::load(log.reader()).unwrap();
        let sealed = |log: &icecore_storage::Log| log.segments().0.len();
        let put = |log: &mut icecore_storage::Log, w: usize, seq: u64| {
            let b = batch(w, seq, 0);
            assert!(matches!(s.reserve(&b), Reserve::New));
            let lsn = write(log, &b, false);
            s.mark_durable(&b, lsn);
        };
        // the first segment: 20 on; the second: 3 on, late (0 to 3 never came); then one
        // batch of another log, so both are sealed (the batch that seals a segment is the
        // next one's first)
        let mut seq = 20;
        while sealed(&log) < 1 {
            put(&mut log, 0, seq);
            seq += 1;
        }
        let (high, mut seq) = (seq, 3);
        while sealed(&log) < 2 {
            put(&mut log, 0, seq);
            seq += 1;
        }
        let low = seq;
        put(&mut log, 1, 0);
        s.absorb();
        assert_eq!(s.frontier(&log_id(0)).contiguous, 0);
        if !readable {
            log.wait_index().unwrap();
            for f in std::fs::read_dir(dir.path()).unwrap() {
                let p = f.unwrap().path();
                if p.extension().is_some_and(|e| e == "idx") {
                    let f = std::fs::File::options().write(true).open(&p).unwrap();
                    f.set_len(0).unwrap();
                }
            }
        }
        let floor = log.drop_until(log.segments().0[0].end).unwrap();
        s.trim(floor);
        let l = log_id(0);
        // forgotten (what `reserve` refuses): crc 0 is no batch's, so `has` says only that
        let gone = |q| {
            let id = BatchId {
                log: l.clone(),
                first_seq: q,
            };
            s.has(&id, 0)
        };
        // what the dropped segment held is gone either way, and nothing it did not hold
        assert!((20..high - 1).all(gone), "{readable}");
        assert!(!gone(high - 1));
        assert!(!gone(low), "a gap above what the log holds stays");
        // the gap below the second segment's batches: gone only where its index read
        assert_eq!(gone(0), readable);
        let want = if readable { low } else { 0 };
        assert_eq!(s.frontier(&l).contiguous, want);
    }
}
