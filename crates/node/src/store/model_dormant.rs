use super::*;
use crate::proto::{batch_ident, encode_log_key};
use icecore_storage::record::Meta;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Op {
    /// stream, writer, first_seq, count, content variant
    Reserve(usize, usize, u64, u32, u8),
    Durable(usize),
    /// a reservation written to both logs, not yet marked durable
    Write(usize),
    /// a written one marked durable (in any order: past `contiguous` until the earlier are)
    Mark(usize),
    Fail(usize),
    Absorb,
    /// retention as the node runs it: the second store's checkpoint, then the oldest sealed
    /// segments dropped from both logs, then the stores trimmed to the new first LSN
    Retain(usize),
    /// a floor inside a segment (no drop), and the second store's checkpoint after it; with
    /// `true` its streams leave RAM first (they catch up when they wake: `reconcile`)
    TrimMid(usize, bool),
    /// a stream's own retention to this many batches' bytes, and the second store's
    /// checkpoint after it (as a retention pass)
    TrimStream(usize, u64),
    /// the second store: a checkpoint, then every stream that can leaves RAM
    Doze,
    /// the second store between passes: absorbed, written, then relieved to a budget of
    /// this many streams of two logs, keeping one of the two streams, or none
    Relieve(usize, Option<usize>),
    /// the second store: a checkpoint that fails before or after it is durable
    FailCheckpoint(bool),
    /// the second store: an eviction while a checkpoint is in flight (none leaves), then
    /// the checkpoint written, or failed in its sync
    InFlight(bool),
    /// the second store: reads of its summaries fail meanwhile
    FailRead(usize, usize),
    /// the second store: a crash, back to its checkpoint and the log past it
    Crash,
    /// a stream deleted below an epoch (writer `a` is epoch 1, `b` epoch 2)
    Delete(usize, u64),
    /// the second store collects a checkpoint (its logs that hold nothing retire), then a
    /// batch of this stream, writer and sequence is taken and durable, then the checkpoint
    /// is written (the Retire model in crates/models/src/store.rs, Collect, Write, Commit). With `true` a checkpoint
    /// before: the batch's log may be retired, and comes back from its record (the queries
    /// after each step bring every log back; a crash next replays the batch: Crash with
    /// `RestoreOnReplay`)
    Retiring(usize, usize, u64, bool),
    /// the second store's checkpoint (its logs that hold nothing retire), the stream given
    /// up if no write of it is in flight, and the checkpoint again (the retired logs'
    /// records are void from then on: `BySince`)
    Release(usize),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            6 => (0usize..2, 0usize..2, 0u64..8, 1u32..3, 0u8..2)
                .prop_map(|(s, w, q, n, v)| Op::Reserve(s, w, q, n, v)),
            1 => (0usize..2, 1u64..4).prop_map(|(s, e)| Op::Delete(s, e)),
            5 => any::<usize>().prop_map(Op::Durable),
            1 => any::<usize>().prop_map(Op::Fail),
            2 => Just(Op::Absorb),
            1 => any::<usize>().prop_map(Op::Retain),
            1 => (any::<usize>(), any::<bool>()).prop_map(|(i, d)| Op::TrimMid(i, d)),
            2 => any::<usize>().prop_map(Op::Write),
            2 => any::<usize>().prop_map(Op::Mark),
            1 => (0usize..2, 0u64..6).prop_map(|(s, n)| Op::TrimStream(s, n)),
            3 => Just(Op::Doze),
            3 => (0usize..3, proptest::option::of(0usize..2)).prop_map(|(n, k)| Op::Relieve(n, k)),
            1 => any::<bool>().prop_map(Op::FailCheckpoint),
            1 => any::<bool>().prop_map(Op::InFlight),
            1 => (0usize..2, 0usize..2).prop_map(|(s, w)| Op::FailRead(s, w)),
            2 => Just(Op::Crash),
            2 => (0usize..2, 0usize..2, 0u64..8, any::<bool>())
                .prop_map(|(s, w, q, c)| Op::Retiring(s, w, q, c)),
            1 => (0usize..2).prop_map(Op::Release),
        ],
        1..40,
    )
}

fn log(s: usize, w: usize) -> LogId {
    LogId {
        stream: ["s", "t"][s].into(),
        writer: ["a", "b"][w].into(),
        epoch: 1 + w as u64,
    }
}

fn batch(l: &LogId, seq: u64, n: u32, v: u8) -> Batch {
    let p = [v; 40];
    let evs: Vec<(u64, &[u8])> = (0..n).map(|i| (seq + i as u64, &p[..])).collect();
    Batch::parse(Batch::encode(l, seq, &evs).unwrap()).unwrap()
}

fn kind(r: Reserve) -> &'static str {
    match r {
        Reserve::New => "new",
        Reserve::Duplicate(_) => "dup",
        Reserve::Conflict(_) => "conflict",
        Reserve::Closed(_) => "closed",
        Reserve::Expired => "expired",
        Reserve::Error(_) => "error",
    }
}

/// What every query answers.
fn answers(s: &Store) -> Vec<String> {
    // first, while dormant streams are dormant: the floors of their absorbed batches
    let all: Vec<BatchId> = s
        .tail(0, None, 1 << 20)
        .unwrap()
        .0
        .into_iter()
        .map(|b| b.id)
        .collect();
    let f = s.frontiers(None);
    let known: BTreeSet<LogId> = f.iter().map(|f| f.log.clone()).collect();
    // (a log only a failed reservation made is in RAM until a crash forgets it)
    let mut live: Vec<_> = s.live_start(None).1.into_iter().collect();
    live.retain(|x| known.contains(&x.0));
    live.sort();
    let mut v = vec![
        format!("{:?} {f:?}", s.totals()),
        format!("{} {live:?}", s.durable_len()),
        // (a peer's repair: before anything below wakes a dormant stream)
        format!(
            "{:?}",
            s.inventory(0, 1 << 10, 1 << 10, |_, _| false).unwrap()
        ),
    ];
    let only = |mut c: Cursor| {
        c.retain(|l, _| known.contains(l));
        c
    };
    // the listings first, while retired logs are out of RAM (a lookup brings one back)
    for stream in ["s", "t"] {
        v.push(format!(
            "{stream} {:?} {:?}",
            only(s.cursor_at(stream, 0)),
            only(s.cursor_at(stream, u64::MAX)),
        ));
    }
    // a peer's repair fetching, while dormant streams are dormant (read from their
    // summaries): each log from every sequence, and its stream expired first (by
    // limits never due, and an age every batch is past)
    for stream in ["s", "t"] {
        let quiet = s.trim_stream(stream, Some(u64::MAX), Some(u64::MAX), now_ms());
        v.push(format!("{stream} {quiet} {}", s.due(stream, 0, u64::MAX)));
    }
    for l in (0..2).flat_map(|s| (0..2).map(move |w| log(s, w))) {
        for seq in 0..10 {
            let got: Vec<u64> = (s.log_batches(&l, seq, 1 << 20).unwrap().into_iter())
                .map(|b| Batch::parse(b).unwrap().id.first_seq)
                .collect();
            v.push(format!("{l:?} {seq} {got:?}"));
        }
    }
    for l in (0..2).flat_map(|s| (0..2).map(move |w| log(s, w))) {
        for seq in 0..10 {
            let id = BatchId {
                log: l.clone(),
                first_seq: seq,
            };
            let got: Vec<u64> = (s.log_batches(&l, seq, 1 << 20).unwrap().into_iter())
                .map(|b| Batch::parse(b).unwrap().id.first_seq)
                .collect();
            v.push(format!(
                "{seq} {} {:?} {:?} {got:?}",
                s.has(&id, 0),
                s.get(&id).map(|b| b.ident()),
                s.durable_below(&l, seq, s.durable_len()),
            ));
        }
        v.push(format!("{:?}", s.frontier(&l)));
    }
    for stream in ["s", "t"] {
        let (bs, c) = s.read_cursor(stream, &Cursor::new(), 1 << 20).unwrap();
        let c = only(c);
        let ids: Vec<BatchId> = bs
            .into_iter()
            .map(|b| Batch::parse(b).unwrap().id)
            .collect();
        let tail: Vec<BatchId> = (s.tail(0, Some(stream), 1 << 20).unwrap().0.into_iter())
            .map(|b| b.id)
            .collect();
        v.push(format!("{stream} {ids:?} {c:?} {tail:?}"));
        v.push(format!(
            "{stream} {:?} {:?} {}",
            only(s.cursor_at(stream, 0)),
            only(s.cursor_at(stream, u64::MAX)),
            s.stream_bytes(stream)
        ));
        let mut live: Vec<_> = s.live_start(Some(stream)).1.into_iter().collect();
        live.retain(|x| known.contains(&x.0));
        live.sort();
        v.push(format!("{stream} {live:?} {:?}", s.frontiers(Some(stream))));
        let (ev, mut cov) = s.read(stream, 0, 1000).unwrap();
        cov.retain(|f| known.contains(&f.log));
        v.push(format!(
            "{stream} {} {cov:?} {:?}",
            ev.len(),
            s.lsns(stream)
        ));
    }
    v.push(format!("{all:?}"));
    v
}

fn open(dir: &tempfile::TempDir, name: &str) -> (icecore_storage::Log, Store) {
    let mut c = icecore_storage::Config::new(dir.path().join(name));
    c.segment_size = 4096 + 700; // sealed every few batches
    c.spares = 0;
    let log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&dir.path().join(format!("{name}.redb")), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    (log, s)
}

/// Why: a stream out of RAM must come back exactly as it was, whatever happened while it
/// was out, and a crash at any point must come back to what the log and the last checkpoint
/// say: an answer that differs is a duplicate accepted, a batch lost, a reader skipping or
/// stalling.
fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let dir = tempfile::tempdir().unwrap();
    let ((mut la, a), (mut lb, mut b)) = (open(&dir, "a"), open(&dir, "b"));
    let mut pending: Vec<Batch> = vec![];
    let mut written: Vec<(Batch, Lsn)> = vec![];
    let mut floors: BTreeMap<&str, u64> = BTreeMap::new();
    for op in ops {
        match op {
            Op::Delete(s, epoch) => {
                let stream = ["s", "t"][s];
                prop_assert_eq!(a.set_floor(stream, epoch), b.set_floor(stream, epoch));
                let f = floors.entry(stream).or_insert(0);
                *f = (*f).max(epoch);
            }
            Op::Reserve(s, w, seq, n, v) => {
                let x = batch(&log(s, w), seq, n, v);
                let (ka, kb) = (kind(a.reserve(&x)), kind(b.reserve(&x)));
                prop_assert_eq!(ka, kb, "{:?}", x.id);
                if ka == "new" {
                    pending.push(x);
                }
            }
            Op::Release(s) => {
                let stream = ["s", "t"][s];
                b.checkpoint().unwrap();
                // (a stream only a failed reservation made is known until a crash: one
                // store may know it and the other not, holding nothing either way)
                if let (Some(h), Some(g)) = (a.held(stream), b.held(stream)) {
                    prop_assert_eq!(h, g);
                    prop_assert_eq!(a.release(stream, h), b.release(stream, h));
                }
                // (as the node's hand-off: a checkpoint before it says it is done; a crash
                // before that takes the stream back, and the hand-off gives it up again)
                b.checkpoint().unwrap();
            }
            Op::Retiring(s, w, seq, before) => {
                if before {
                    b.checkpoint().unwrap();
                }
                let p = b.begin_checkpoint();
                let x = batch(&log(s, w), seq, 1, 0);
                let (ka, kb) = (kind(a.reserve(&x)), kind(b.reserve(&x)));
                prop_assert_eq!(ka, kb, "{:?}", x.id);
                if ka == "new" {
                    let m = Meta {
                        key: encode_log_key(&x.id.log),
                        first_seq: x.id.first_seq,
                        count: x.count,
                        tag: batch_ident(&x.bytes),
                        time_ms: la.next_lsn(),
                        accept_ms: la.next_lsn(),
                    };
                    let lsn = la.append(&[(m.clone(), &x.bytes[..])]).unwrap();
                    prop_assert_eq!(lb.append(&[(m, &x.bytes[..])]).unwrap(), lsn);
                    a.mark_durable(&x, lsn);
                    b.mark_durable(&x, lsn);
                }
                b.end_checkpoint(p, Ok(())).unwrap();
            }
            Op::Durable(i) | Op::Write(i) if !pending.is_empty() => {
                let x = pending.remove(i % pending.len());
                // append times as the WAL gives them, but never equal (a floor of a
                // stream's own retention is not compared across logs at one time)
                let m = Meta {
                    key: encode_log_key(&x.id.log),
                    first_seq: x.id.first_seq,
                    count: x.count,
                    tag: batch_ident(&x.bytes),
                    time_ms: la.next_lsn(),
                    accept_ms: la.next_lsn(),
                };
                let lsn = la.append(&[(m.clone(), &x.bytes[..])]).unwrap();
                prop_assert_eq!(lb.append(&[(m, &x.bytes[..])]).unwrap(), lsn);
                if matches!(op, Op::Write(_)) {
                    written.push((x, lsn));
                } else {
                    a.mark_durable(&x, lsn);
                    b.mark_durable(&x, lsn);
                }
            }
            Op::Mark(i) if !written.is_empty() => {
                let (x, lsn) = written.remove(i % written.len());
                a.mark_durable(&x, lsn);
                b.mark_durable(&x, lsn);
            }
            Op::Fail(i) if !pending.is_empty() => {
                let x = pending.remove(i % pending.len());
                a.mark_failed(&x.id);
                b.mark_failed(&x.id);
            }
            Op::Absorb => {
                a.absorb();
                b.absorb();
            }
            Op::Retain(i) => {
                // only absorbed segments, as the node: their batches are all durable
                let sealed: Vec<Lsn> = (la.segments().0.into_iter())
                    .map(|x| x.end)
                    .filter(|&e| e <= a.absorbed_end().min(b.absorbed_end()))
                    .collect();
                if !sealed.is_empty() {
                    let end = sealed[i % sealed.len()];
                    b.checkpoint().unwrap();
                    let floor = la.drop_until(end).unwrap();
                    prop_assert_eq!(lb.drop_until(end).unwrap(), floor);
                    a.trim(floor);
                    b.trim(floor);
                }
            }
            Op::TrimMid(i, doze) => {
                if doze {
                    b.checkpoint().unwrap();
                    b.evict(
                        Dormancy {
                            idle_ms: 0,
                            budget: 0,
                        },
                        0,
                    );
                }
                // (the node's floor never passes what is durable: it drops absorbed segments)
                let floor = (i % (a.durable_len() as usize + 1)) as Lsn;
                a.trim(floor);
                b.trim(floor);
                b.checkpoint().unwrap();
            }
            Op::TrimStream(s, n) => {
                let max = Some(n * 300);
                let stream = ["s", "t"][s];
                prop_assert_eq!(
                    a.trim_stream(stream, max, None, 0),
                    b.trim_stream(stream, max, None, 0)
                );
                // the pass ends with a checkpoint (before it, a crash brings them back
                // and the next pass forgets them again)
                b.checkpoint().unwrap();
            }
            Op::Doze => {
                b.checkpoint().unwrap();
                b.evict(
                    Dormancy {
                        idle_ms: 0,
                        budget: 0,
                    },
                    0,
                );
            }
            Op::Relieve(n, keep) => {
                let keep = keep.map(|k| ["s", "t"][k]);
                let budget = n * (STREAM_COST + 2 * LOG_COST);
                // (both absorbed, as `Absorb`: the model compares a store whose streams
                // leave RAM with one that keeps them, not a log's ranges in absorbed
                // segments with its batches in RAM, which a never-held sequence inside a
                // dropped range tells apart: spec/README.md, Not verified)
                a.absorb();
                b.absorb();
                b.checkpoint().unwrap();
                let kept = keep.filter(|k| b.inner.lock().streams.contains_key(*k));
                b.relieve(budget, 0, keep);
                // the budget holds, or every stream still in RAM is one that cannot leave:
                // it has a batch in RAM (reserved, written, or in a segment not absorbed)
                let g = b.inner.lock();
                let held: usize = g.streams.values().map(cost).sum();
                prop_assert_eq!(held, g.hot_bytes(), "what the streams in RAM cost");
                // (and the stream kept, in RAM before, still is)
                prop_assert!(
                    kept.is_none_or(|k| g.streams.contains_key(k)),
                    "{:?} left",
                    kept
                );
                let stay = |(n, s): (&String, &StreamLog)| {
                    Some(n.as_str()) == keep
                        || !s.order.is_empty()
                        || s.logs
                            .iter()
                            .any(|&ix| !g.logs[ix as usize].batches.is_empty())
                };
                prop_assert!(
                    held <= budget || g.streams.iter().all(stay),
                    "{} bytes of streams in RAM over a budget of {}, and one could leave",
                    held,
                    budget
                );
                drop(g);
                prop_assert_eq!(b.over(budget), held > budget);
            }
            Op::InFlight(ok) => {
                let p = b.begin_checkpoint();
                prop_assert_eq!(
                    b.evict(
                        Dormancy {
                            idle_ms: 0,
                            budget: 0
                        },
                        0
                    ),
                    0
                );
                let synced = if ok {
                    Ok(())
                } else {
                    Err(anyhow::anyhow!("sync"))
                };
                // nothing changed: nothing to write, whatever the log's sync did
                let same = b.unchanged(&p);
                prop_assert_eq!(b.end_checkpoint(p, synced).is_ok(), ok || same);
            }
            Op::FailCheckpoint(after) => {
                let at = if after {
                    "summary:after_commit"
                } else {
                    "summary:before_commit"
                };
                b.db.set_failpoint(Some(at));
                let p = b.begin_checkpoint();
                let same = b.unchanged(&p);
                prop_assert_eq!(b.end_checkpoint(p, Ok(())).is_err(), !same);
                b.db.set_failpoint(None);
            }
            Op::FailRead(s, w) => {
                // a reservation past everything: refused (a dormant stream does not
                // read) or new, and failed again on both
                let x = batch(&log(s, w), 100, 1, 0);
                b.db.set_failpoint(Some("summary:read"));
                let _ = (
                    b.tail(0, None, 1 << 20).unwrap(),
                    b.get(&x.id),
                    b.cursor_at("s", 1),
                );
                let kb = kind(b.reserve(&x));
                let _ = (b.frontiers(None), b.live_start(None));
                b.db.set_failpoint(None);
                prop_assert!(kb == "error" || kb == kind(a.reserve(&x)), "{}", kb);
                a.mark_failed(&x.id);
                b.mark_failed(&x.id);
            }
            Op::Crash => {
                let db = b.db.share();
                drop(b);
                b = Store::open(lb.reader(), db).unwrap();
                // what was only reserved is gone; what was written, recovered
                for x in pending.drain(..) {
                    a.mark_failed(&x.id);
                }
                for (x, lsn) in written.drain(..) {
                    a.mark_durable(&x, lsn);
                }
                // (a floor set here is in no record: one set after the last checkpoint is
                // set again, as the replay of its record would)
                for (stream, &epoch) in &floors {
                    b.set_floor(stream, epoch);
                }
                a.absorb(); // as the restart does
                b.absorb();
            }
            _ => {}
        }
        let (x, y) = (answers(&a), answers(&b));
        for (x, y) in x.iter().zip(&y) {
            prop_assert_eq!(x, y);
        }
    }
    Ok(())
}

/// Why (a case the model found, and CI's mutants at 7608e3a another like it): a write in
/// flight held the lowest batch of a log below its floor at a trim, so the gap above it
/// stayed, and was logged after the checkpoint. A restart that trimmed the log before its
/// replay reached that batch forgot the gap; the trim waits for the whole replay.
#[test]
fn a_restart_keeps_a_gap_above_a_batch_logged_after_its_checkpoint() {
    use Op::*;
    let ops = vec![
        Retiring(0, 1, 2, false),
        Reserve(0, 1, 0, 1, 0),
        TrimMid(7142153610276973627, false),
        Durable(0),
        Crash,
    ];
    run(ops).unwrap();
    let ops = vec![
        Reserve(0, 0, 6, 1, 0),
        Reserve(0, 0, 0, 1, 0),
        Durable(10473125830073563388),
        Retiring(0, 0, 1, false),
        Reserve(0, 1, 0, 1, 0),
        TrimMid(980646779120162447, false),
        Durable(5990682476942971069),
        Crash,
        InFlight(true),
    ];
    run(ops).unwrap();
}

/// Why (a case the model found): a write held the lowest batch of a log below its floor
/// when the stream's retention forgot the rest, so the gap below it stayed; then the write
/// failed. The log held nothing below its floor, but kept the gap until its next trim, as
/// a restarted node did not: it now goes when the write fails, and when a stream whose
/// summary keeps such a gap wakes.
#[test]
fn a_gap_a_failed_write_held_goes_as_after_a_restart() {
    use Op::*;
    run(vec![
        Reserve(0, 0, 0, 1, 0),
        Reserve(1, 0, 0, 1, 0),
        Durable(0),
        Write(0),
        Retiring(0, 0, 1, false),
        Delete(0, 1),
        Reserve(1, 0, 4, 2, 0),
        Mark(0),
        Durable(0),
        Relieve(0, None),
        Reserve(1, 0, 1, 1, 0),
        TrimStream(1, 0),
        Crash,
        Retain(1499877005),
    ])
    .unwrap();
}

/// Why (a case the model found in CI, run 46084565951): the reference relieved with its
/// batches in RAM, the other absorbed, then a whole segment dropped whose log's range held
/// a sequence never logged: the documented ceiling of one range per segment
/// (spec/README.md, Not verified), not dormancy. Both absorb now, as `Absorb` has them.
#[test]
fn a_relieve_absorbs_the_reference_too_so_a_dropped_range_reads_alike() {
    use Op::*;
    run(vec![
        Reserve(0, 0, 0, 1, 0),
        Reserve(0, 0, 5, 2, 0),
        Durable(0),
        Reserve(0, 0, 1, 1, 0),
        Durable(0),
        Durable(0),
        Retiring(0, 0, 2, false),
        Relieve(0, None),
        Reserve(0, 0, 0, 1, 0),
        TrimMid(498644670987413913, false),
    ])
    .unwrap();
}

/// Why (a case the model found): a write in flight held the lowest sequence of a log
/// below its floor at a checkpoint, and a crash lost it. The restarted store's summary
/// kept the gap, which the stream's wake takes, but a listing of frontiers read the
/// summary of a stream out of RAM without waking it, and said the log ended short.
#[test]
fn a_frontier_listed_from_a_summary_takes_a_gap_a_crash_lost_as_a_wake_does() {
    use Op::*;
    run(vec![
        Retiring(0, 0, 0, false),
        Reserve(0, 0, 1, 2, 0),
        Reserve(0, 0, 0, 1, 0),
        Durable(0),
        Reserve(1, 0, 0, 1, 0),
        Reserve(1, 0, 1, 1, 0),
        Durable(11571658879525145771),
        TrimStream(1, 0),
        Reserve(0, 0, 3, 1, 0),
        Durable(1809955405400869243),
        Relieve(0, None),
        Crash,
    ])
    .unwrap();
}

/// Why (a case the model found on main at b3d3a0b): a floor inside a segment forgot both
/// batches of a log with a gap between them, but `trim` raised the store's floor only at
/// its end, so the log's gap (`below_held`) still read the batch it had just forgotten and
/// stayed. A restart reads at the new floor and closed it: the contiguous end moved across
/// a crash. The floor is now raised before anything is forgotten.
#[test]
fn a_trim_inside_a_segment_closes_a_gap_as_a_restart_does() {
    use Op::*;
    run(vec![
        Retiring(1, 0, 0, false),
        Reserve(1, 0, 2, 1, 0),
        Durable(0),
        Reserve(0, 0, 0, 1, 0),
        Retiring(0, 1, 0, false),
        Retiring(0, 0, 4, false),
        Durable(0),
        Reserve(0, 0, 1, 1, 0),
        Relieve(0, None),
        Durable(0),
        TrimMid(16395364231206409857, false),
        Crash,
    ])
    .unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn a_store_whose_streams_leave_ram_answers_as_one_that_keeps_them(ops in ops()) {
        run(ops)?;
    }
}

/// What the model found, and the paths it reaches only now and then.
/// Why (a case the model found in CI on an earlier change, on main's code before an earlier change): a relieve after a
/// trim in the middle of the log, then a crash. The restarted store listed log t/b's
/// frontier from its summary as contiguous to 0, where one that keeps every stream in RAM
/// says 6: the gap below the log's floor that `dormant_logs` now wakes the stream for (the
/// path of `a_frontier_listed_from_a_summary_takes_a_gap_a_crash_lost_as_a_wake_does`,
/// reached by a mid-log trim rather than a stream's own retention).
#[test]
fn a_relieve_after_a_mid_log_trim_keeps_a_log_s_frontier_across_a_crash() {
    use Op::*;
    run(vec![
        Retiring(0, 0, 0, false),
        Reserve(0, 0, 1, 1, 0),
        Reserve(1, 1, 4, 2, 0),
        Durable(0),
        Durable(0),
        Reserve(0, 0, 2, 1, 0),
        Reserve(1, 1, 0, 1, 0),
        TrimMid(13510969500558607779, false),
        Durable(5156376910551371886),
        Relieve(0, None),
        Crash,
    ])
    .unwrap();
}

#[test]
fn the_cases_the_model_found_and_its_rare_paths() {
    use Op::*;
    let cases = [
        // a batch logged after a later one of its log: out of order only behind a durable one
        vec![
            Reserve(0, 0, 4, 1, 0),
            Write(0),
            Reserve(0, 0, 0, 1, 0),
            Durable(0),
            Mark(0),
            Crash,
        ],
        // a dormant log's frontier after the segment of its batches went (5 to a segment)
        vec![
            Reserve(0, 0, 1, 1, 0),
            Durable(0),
            Reserve(1, 0, 0, 1, 0),
            Durable(0),
            Reserve(1, 1, 0, 1, 0),
            Durable(0),
            Reserve(1, 1, 1, 1, 0),
            Durable(0),
            Reserve(1, 1, 2, 1, 0),
            Durable(0),
            Reserve(1, 1, 3, 1, 0),
            Durable(0),
            Absorb,
            Retain(0),
            Crash,
        ],
        // a restart: the segment that went trims a log up to a batch put back in RAM
        vec![
            Reserve(1, 0, 5, 1, 0),
            Durable(0),
            Reserve(0, 0, 0, 1, 0),
            Durable(0),
            Reserve(0, 1, 0, 1, 0),
            Durable(0),
            Reserve(0, 1, 1, 1, 0),
            Durable(0),
            Reserve(0, 1, 2, 1, 0),
            Durable(0),
            Reserve(1, 0, 6, 1, 0),
            Absorb,
            Durable(0),
            Retain(0),
            Crash,
        ],
        // a floor inside a segment while its streams are out of RAM
        vec![
            Reserve(0, 0, 0, 1, 0),
            Durable(0),
            Reserve(0, 0, 1, 1, 0),
            Durable(0),
            Reserve(0, 0, 2, 1, 0),
            Durable(0),
            Reserve(1, 0, 0, 1, 0),
            Durable(0),
            Reserve(1, 0, 1, 1, 0),
            Durable(0),
            Reserve(1, 0, 2, 1, 0),
            Durable(0),
            Absorb,
            TrimMid(2, true),
        ],
        // marked past `contiguous`, forgotten, then a crash: the replay leaves it forgotten,
        // and a feed starting meanwhile joins the log before it
        vec![
            Reserve(0, 0, 0, 1, 0),
            Reserve(0, 0, 1, 1, 0),
            Write(0),
            Write(0),
            Mark(1),
            TrimStream(0, 0),
            Crash,
        ],
        vec![
            Reserve(0, 0, 0, 1, 0),
            Reserve(0, 0, 1, 1, 0),
            Reserve(0, 0, 2, 1, 0),
            Durable(0),
            Write(0),
            Durable(0),
            Mark(0),
            Reserve(1, 0, 0, 2, 0),
            Write(340),
            TrimMid(3918277648458073569, true),
            Absorb,
            Doze,
        ],
        // reads that fail while streams are out of RAM
        vec![
            Reserve(0, 0, 0, 1, 0),
            Durable(0),
            Reserve(1, 0, 0, 1, 0),
            Durable(0),
            Reserve(1, 1, 0, 1, 0),
            Durable(0),
            Reserve(1, 1, 1, 1, 0),
            Durable(0),
            Reserve(1, 1, 2, 1, 0),
            Durable(0),
            Reserve(1, 1, 3, 1, 0),
            Durable(0),
            Absorb,
            Doze,
            FailRead(0, 0),
        ],
        // a batch written before its stream's retention forgot a later one, durable after:
        // forgotten with it, not served until its segment is absorbed and hidden from then
        // (the other stream's batches seal the segment)
        vec![
            Reserve(1, 0, 0, 1, 0),
            Write(0),
            Reserve(1, 0, 1, 2, 0),
            Durable(0),
            TrimStream(1, 0),
            Reserve(0, 0, 0, 1, 0),
            Durable(0),
            Reserve(0, 0, 1, 1, 0),
            Mark(0),
            Durable(0),
            Relieve(0, None),
        ],
        // the same of another log of the stream
        vec![
            Reserve(1, 1, 0, 1, 0),
            Write(0),
            Reserve(1, 0, 1, 2, 0),
            Durable(0),
            TrimStream(1, 0),
            Reserve(0, 0, 0, 1, 0),
            Durable(0),
            Reserve(0, 0, 1, 1, 0),
            Mark(0),
            Durable(0),
            Relieve(0, None),
        ],
        // a log that holds nothing retires, takes a batch while it retires, and its frontier
        // outlives a crash; given up, it begins again
        vec![
            Reserve(0, 0, 0, 1, 0),
            Durable(0),
            Reserve(0, 1, 0, 1, 0),
            Durable(0),
            TrimStream(0, 0),
            Reserve(0, 0, 0, 1, 0),
            Retiring(0, 0, 1, false),
            Retiring(0, 1, 1, true),
            TrimStream(0, 0),
            Retiring(0, 0, 2, true),
            Crash,
            Reserve(0, 1, 0, 1, 0),
            Doze,
            Retiring(0, 0, 3, false),
            TrimStream(0, 0),
            Release(0),
            Reserve(0, 0, 0, 1, 0),
            Durable(0),
        ],
        // a log deleted, retired, then its stream given up: void, as a log never seen, and
        // a given-up log's frontier of nothing is no frontier (`inventory`)
        vec![Retiring(1, 0, 0, false), Delete(1, 2), Release(1)],
        // nightly run 45406390037
        vec![
            Reserve(0, 1, 0, 1, 0),
            Crash,
            Reserve(0, 0, 3, 1, 0),
            Absorb,
            Reserve(0, 0, 4, 1, 0),
            Write(3060960167848957661),
            Reserve(0, 0, 0, 1, 0),
            Durable(4645830899237576879),
            Mark(0),
        ],
    ];
    for ops in cases {
        run(ops.clone()).unwrap_or_else(|e| panic!("{ops:?}: {e}"));
    }
}
