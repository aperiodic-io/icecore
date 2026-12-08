use super::model_release::{batch, log_it, open};
use super::*;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Op {
    /// a batch of the log at this sequence: new, a retry, or one below a trim
    Write(u64),
    Absorb,
    /// a checkpoint, then every stream that can leaves RAM
    Doze,
    /// the stream's own retention: forget the oldest while it holds more than this many
    Bytes(u64),
    /// the cleaner copies forward what the stream retains in the oldest sealed, absorbed
    /// segment (and the pass that copied may never get to its `vacate`)
    Copy,
    /// a pass of the node cap: `vacate`, then the oldest sealed, absorbed segment drops;
    /// `true`: a summary does not read meanwhile (the pass then drops nothing). Then
    /// `true`: RAM relieved between its streams in RAM and those out of it, as the node
    /// relieves between a few hundred of these (`Node::vacate`)
    Cap(bool, bool),
    /// a batch of another stream (it rolls segments, so this one can leave RAM)
    Other,
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            8 => (0u64..10).prop_map(Op::Write),
            2 => Just(Op::Absorb),
            2 => Just(Op::Doze),
            2 => (0u64..4).prop_map(Op::Bytes),
            3 => any::<(bool, bool)>().prop_map(|(f, r)| Op::Cap(f, r)),
            2 => Just(Op::Copy),
            3 => Just(Op::Other),
        ],
        1..50,
    )
}

/// Why: before the cap drops a segment, `vacate` reads a log's run there to take out what
/// the cleaner copied, which only a log holding batches outside it below its range's end
/// has (`unsure`, the LogFloor model in crates/models/src/store.rs Vacate). At 50,000 streams a segment holds a range
/// of ~24,000 logs written in order, and reading every one's run, an index search each,
/// held the node's runtime thread for seconds at each drop.
#[test]
fn vacate_reads_a_log_in_ram_only_where_it_holds_batches_outside_the_segment() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let put = |log: &mut icecore_storage::Log, b: &Batch| {
        assert!(matches!(s.reserve(b), Reserve::New));
        log_it(log, &s, b);
    };
    for seq in 0..2 {
        for i in 0..100 {
            put(&mut log, &batch(&format!("s{i}"), 1, seq));
        }
    }
    log.seal_active().unwrap();
    s.absorb();
    let base = log.reader().sealed()[0].0;
    for i in 0..100 {
        put(&mut log, &batch(&format!("s{i}"), 1, 2)); // in RAM, above its range there
    }
    let reads = || s.unlocked_reads.load(std::sync::atomic::Ordering::Relaxed);
    let before = reads();
    s.vacate(&[base]).unwrap();
    assert_eq!(
        reads() - before,
        0,
        "no log holds a batch outside below its range"
    );
    // one whose batches the cleaner copied forward is read, and its range goes
    for k in &s.retained(&[base], &["s7"], 0)["s7"] {
        let r = log.reader().read(k.lsn).unwrap().unwrap();
        let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
    }
    let before = reads();
    s.vacate(&[base]).unwrap();
    assert_eq!(reads() - before, 1, "the log with copies out of it");
    let g = s.inner.lock();
    let ix = g.ix[&batch("s7", 1, 0).id.log];
    assert!(
        g.logs[ix as usize].cold.is_empty(),
        "all of it there was copied"
    );
}

/// Why: every writer (a client's retry, a peer's copy, repair) goes through `reserve`, and
/// it answers by the ranges the log dropped (the LogFloor model in crates/models/src/store.rs). A batch the node
/// forgot must never be taken again (it would be stored and served below what the stream
/// forgot), a batch it still holds is a duplicate however the floor rose past it (a
/// byte-identical retry of an acknowledged batch is never refused), and one it never held
/// is taken, wherever it lies (a repair brings it). A cursor reads every held batch, passes
/// over what went and stops at what never came, whatever pass copied what and wherever the
/// stream was. An extents arena goes by the floor: below the end of the highest batch
/// forgotten, an arena may have lost one (`Node::orphan`).
fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, true);
    // the reference: sequence -> (append time, LSN) of what is held; what was forgotten;
    // what is refused: what was forgotten, between the lowest and highest batch a drop
    // forgot together (the log's range in that segment: NeverHeldNotGone), and all below
    // the floor and below the lowest batch held (CursorNotStuck); and the floor, the end
    // of the highest batch forgotten
    let mut held: BTreeMap<u64, (u64, Lsn)> = BTreeMap::new();
    let mut gone: BTreeSet<u64> = BTreeSet::new();
    let mut refused: BTreeSet<u64> = BTreeSet::new();
    let floor = |gone: &BTreeSet<u64>| gone.last().map_or(0, |q| q + 1);
    let id = batch("s", 1, 0).id.log;
    let retire =
        |held: &BTreeMap<u64, (u64, Lsn)>, gone: &BTreeSet<u64>, refused: &mut BTreeSet<u64>| {
            let low = held.keys().next().map_or(u64::MAX, |&q| q);
            refused.extend(0..low.min(floor(gone)));
        };
    let size = batch("s", 1, 0).bytes.len() as u64;
    let mut other = 0;
    for op in ops {
        // (a read wakes the stream: none after it leaves RAM, so the next step meets it there)
        let read = !matches!(op, Op::Doze);
        match op {
            Op::Write(seq) => {
                let b = batch("s", 1, seq);
                let got = super::tests::kind(s.reserve(&b));
                if held.contains_key(&seq) {
                    prop_assert_eq!(got, "duplicate", "{} is held", seq);
                } else if refused.contains(&seq) {
                    prop_assert_eq!(got, "expired", "{} went", seq);
                } else {
                    prop_assert_eq!(got, "new", "{}", seq);
                }
                if got == "new" {
                    let (lsn, m) = log_it(&mut log, &s, &b);
                    held.insert(seq, (m.time_ms, lsn));
                }
            }
            Op::Other => {
                let b = batch("o", 1, other);
                prop_assert!(matches!(s.reserve(&b), Reserve::New));
                log_it(&mut log, &s, &b);
                other += 1;
            }
            Op::Absorb => s.absorb(),
            Op::Doze => {
                s.absorb();
                s.checkpoint().unwrap();
                s.evict(
                    Dormancy {
                        idle_ms: 0,
                        budget: 0,
                    },
                    0,
                );
            }
            Op::Bytes(n) => {
                // oldest first by append time (a copy keeps its batch's)
                let mut by_time: Vec<(u64, u64)> =
                    held.iter().map(|(&q, &(time, _))| (time, q)).collect();
                by_time.sort_unstable();
                let over = by_time.len().saturating_sub(n as usize);
                for &(_, q) in &by_time[..over] {
                    held.remove(&q);
                    gone.insert(q);
                    refused.insert(q);
                }
                prop_assert_eq!(s.trim_stream("s", Some(n * size), None, 0), over);
                retire(&held, &gone, &mut refused);
            }
            Op::Copy => {
                s.absorb();
                let Some(&(base, end)) = log.reader().sealed().first() else {
                    continue;
                };
                if end > s.absorbed_end() {
                    continue;
                }
                for k in s
                    .retained(&[base], &["s"], 0)
                    .remove("s")
                    .unwrap_or_default()
                {
                    let r = log.reader().read(k.lsn).unwrap().unwrap();
                    let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
                    s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
                    held.get_mut(&r.meta.first_seq).expect("retained").1 = lsn;
                }
            }
            Op::Cap(fails, relieve) => {
                s.absorb();
                let Some(&(base, end)) = log.reader().sealed().first() else {
                    continue;
                };
                if end > s.absorbed_end() {
                    continue;
                }
                let asleep = s.vacate_ram(&[base]);
                if relieve {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(
                        Dormancy {
                            idle_ms: 0,
                            budget: 0,
                        },
                        0,
                    );
                }
                s.db.set_failpoint(fails.then_some("summary:read"));
                let vacated = s.vacate_asleep(&[base], &asleep);
                s.db.set_failpoint(None);
                if vacated.is_err() {
                    prop_assert!(fails, "{:?}", vacated);
                    continue;
                }
                let floor = log.drop_until(end).unwrap();
                s.trim(floor);
                let went: Vec<u64> = held
                    .extract_if(.., |_, x| x.1 < floor)
                    .map(|x| x.0)
                    .collect();
                if let (Some(&lo), Some(&hi)) = (went.first(), went.last()) {
                    refused.extend(lo..=hi);
                }
                gone.extend(went);
                retire(&held, &gone, &mut refused);
            }
        }
        if !read {
            continue;
        }
        let mut served: Vec<u64> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
            .map(|b| b.id.first_seq)
            .collect();
        served.sort_unstable();
        prop_assert_eq!(served, held.keys().copied().collect::<Vec<_>>());
        // a cursor from the start reads what is held, past what went, up to what never came
        let mut want = vec![];
        let mut at = 0;
        while held.contains_key(&at) || refused.contains(&at) {
            if held.contains_key(&at) {
                want.push(at);
            }
            at += 1;
        }
        let (got, _) = super::tests::drain(&s, "s", Cursor::new(), 1 << 20);
        let got: Vec<u64> = got.iter().map(|id| id.first_seq).collect();
        prop_assert_eq!(got, want, "a cursor read");
        for q in 0..11 {
            prop_assert_eq!(s.trimmed(&id, q), q < floor(&gone), "trimmed {}", q);
        }
    }
    Ok(())
}

/// Why: between the log dropping a segment and the store's trim, what `reserve` refuses
/// of a log is its range in that segment: from its lowest batch there to the end of its
/// highest, and nothing past it (`Inner::went`).
#[test]
fn a_segment_dropped_before_the_store_trims_refuses_its_range_and_no_more() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, true);
    let put = |log: &mut icecore_storage::Log, b: Batch| {
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(log, &s, &b);
    };
    for seq in 0..3 {
        put(&mut log, batch("s", 1, seq));
    }
    let mut other = 0;
    while log.reader().sealed().is_empty() {
        put(&mut log, batch("o", 1, other));
        other += 1;
    }
    s.absorb();
    let (_, end) = log.reader().sealed()[0];
    log.drop_until(end).unwrap();
    // (the store not trimmed yet)
    let went = |seq| s.has(&batch("s", 1, seq).id, 0);
    // (its range there: from the first of it the segment holds to the end of the last)
    let (lo, hi) = {
        let g = s.inner.lock();
        let ix = g.ix[&batch("s", 1, 0).id.log];
        let c = g.logs[ix as usize].cold[0];
        (c.lo, c.hi)
    };
    assert!(hi > lo);
    assert!((lo..hi).all(went));
    assert!(!went(hi), "the end of its range");
    assert!(!went(hi + 3), "past it");
}

/// Why: the same range refuses nothing below it either: a batch that ends where the
/// dropped segment's range of its log begins was never there (`Inner::went`).
#[test]
fn a_segment_dropped_before_the_store_trims_refuses_nothing_below_its_range() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, true);
    let put = |log: &mut icecore_storage::Log, b: Batch| {
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(log, &s, &b);
    };
    // (the log's batches in the first segment begin at 2: 0 and 1 come later)
    put(&mut log, batch("s", 1, 2));
    let mut other = 0;
    while log.reader().sealed().is_empty() {
        put(&mut log, batch("o", 1, other));
        other += 1;
    }
    s.absorb();
    let (_, end) = log.reader().sealed()[0];
    log.drop_until(end).unwrap();
    let went = |seq| s.has(&batch("s", 1, seq).id, 0);
    let lo = {
        let g = s.inner.lock();
        let ix = g.ix[&batch("s", 1, 2).id.log];
        g.logs[ix as usize].cold[0].lo
    };
    assert_eq!(lo, 2);
    assert!(went(2), "its range");
    assert!(!went(1), "the batch that ends where its range begins");
}

/// Why: a gap a failed write held goes when it fails (`Store::mark_failed`), and the
/// stream's summary with it: the next checkpoint writes it.
#[test]
fn a_gap_a_failed_write_let_go_is_in_the_next_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    for seq in [0, 4] {
        let b = batch("s", 1, seq);
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(&mut log, &s, &b);
    }
    let held = batch("s", 1, 1);
    assert!(matches!(s.reserve(&held), Reserve::New));
    assert_eq!(s.trim_stream("s", Some(0), None, 0), 2);
    s.checkpoint().unwrap();
    let p = s.begin_checkpoint();
    assert!(s.unchanged(&p));
    s.end_checkpoint(p, Ok(())).unwrap();
    s.mark_failed(&held.id);
    assert!(s.has(&batch("s", 1, 2).id, 0), "the gap went");
    let p = s.begin_checkpoint();
    assert!(!s.unchanged(&p), "and the summary changed");
    s.end_checkpoint(p, Ok(())).unwrap();
}

/// Why: a read is given the batches held in RAM inside what a log forgot, past its
/// cursor (`Log::held_in_gone`): each range from the cursor on, one that ends at or below
/// it giving none, and a batch at a range's first or last sequence given, none past it.
#[test]
fn the_batches_held_inside_what_went_are_those_of_each_range_from_the_cursor() {
    let mut l = log_of(
        "s",
        crate::summary::LogSum {
            writer: "w".into(),
            epoch: 1,
            trimmed: 9,
            gone: vec![(2, 5), (7, 9)],
            ..Default::default()
        },
    );
    for seq in [2, 4, 5, 6, 7, 8, 9] {
        let e = Entry {
            lsn: seq,
            count: 1,
            crc: 0,
            len: 1,
        };
        l.batches.insert(seq, e);
    }
    let held = |l: &Log, from| l.held_in_gone(from).map(|x| x.0).collect::<Vec<_>>();
    assert_eq!(held(&l, 0), [2, 4, 7, 8]);
    assert_eq!(held(&l, 2), [2, 4, 7, 8]);
    assert_eq!(held(&l, 4), [4, 7, 8]);
    // (a range that ends at the cursor gives none)
    assert_eq!(held(&l, 5), [7, 8]);
    assert_eq!(held(&l, 8), [8]);
    assert_eq!(held(&l, 9), Vec::<u64>::new());
    // all from 0 went (no range kept): the floor's
    l.gone = vec![];
    assert_eq!(held(&l, 0), [2, 4, 5, 6, 7, 8]);
    assert_eq!(held(&l, 9), Vec::<u64>::new());
}

/// Why (CI's mutants baseline at 7608e3a): a read passes over what the log forgot. A
/// copy held in RAM inside a range it forgot, not the read's next batch in RAM, was
/// passed over with it: the read's view of RAM had only the batch at its cursor and the
/// next, and took the rest for gone.
#[test]
fn a_read_past_what_went_reads_a_copy_held_in_ram_inside_it() {
    use Op::*;
    let ops = vec![
        Write(8),
        Write(7),
        Write(9),
        Write(0),
        Write(2),
        Write(3),
        Write(4),
        Other,
        Cap(false, false),
        Write(1),
        Write(5),
        Cap(false, false),
        Copy,
        Cap(false, false),
    ];
    run(ops).unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn a_batch_below_a_trim_is_refused_and_a_held_one_is_a_duplicate(ops in ops()) {
        run(ops)?;
    }
}

/// What the model found (each failed first), every run.
#[test]
fn the_cases_the_model_found() {
    use Op::*;
    // a late batch outlives a later one of its log in the stream's retention: the floor
    // rose past it, and its retry was refused as expired while it is stored
    run(vec![Write(9), Write(0), Write(8), Bytes(1), Write(8)]).unwrap();
    // a batch dropped with its segment while its stream was out of RAM, the log's floor
    // held down by a batch that landed late: its retry was taken again
    let late = [Write(0), Write(9), Write(1), Write(2), Write(3), Write(4)];
    let asleep = [Other, Other, Absorb, Doze, Cap(false, false), Write(9)];
    run(late.iter().chain(&asleep).cloned().collect()).unwrap();
    // copies of a log cut twice by the cap, read from the floor on
    run(vec![
        Other,
        Write(3),
        Write(4),
        Copy,
        Write(2),
        Write(1),
        Write(0),
        Write(5),
        Cap(false, false),
        Cap(false, false),
        Other,
        Copy,
    ])
    .unwrap();
    // a stream out of RAM with copies out of the dropped segment: its floor rose to the
    // range's end, past the sequence 1 it never held, which a cursor then passed over as gone
    run(vec![
        Write(0),
        Write(2),
        Write(3),
        Copy,
        Write(4),
        Other,
        Doze,
        Cap(false, false),
    ])
    .unwrap();
    // and in RAM
    run(late
        .iter()
        .chain(&[Absorb, Cap(false, false), Write(9), Write(1)])
        .cloned()
        .collect())
    .unwrap();
    // a cursor took 5 as next past the range [0, 9) the cap dropped with 0 and 8, and passed
    // over 2, held in that range (logged after 5)
    run(vec![
        Write(1),
        Other,
        Write(8),
        Write(0),
        Copy,
        Write(5),
        Write(2),
        Cap(false, false),
        Cap(false, false),
    ])
    .unwrap();
}
