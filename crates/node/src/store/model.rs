use super::*;
use crate::proto::{batch_ident, encode_log_key};
use icecore_storage::record::Meta;
use proptest::prelude::*;
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
enum Op {
    /// first_seq, count, content variant
    Reserve(u64, u32, u8),
    Durable(prop::sample::Index),
    Fail(prop::sample::Index),
    /// A checkpoint, then every stream that can leave RAM leaves it.
    Doze,
    /// A checkpoint only.
    Checkpoint,
    /// A crash and a restart: back to the last checkpoint, the log past it replayed; what
    /// was only reserved is gone.
    Crash,
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            3 => (0u64..8, 1u32..4, 0u8..2).prop_map(|(s, n, v)| Op::Reserve(s, n, v)),
            2 => any::<prop::sample::Index>().prop_map(Op::Durable),
            1 => any::<prop::sample::Index>().prop_map(Op::Fail),
            1 => Just(Op::Doze),
            1 => Just(Op::Checkpoint),
            1 => Just(Op::Crash),
        ],
        1..30,
    )
}

/// The reference: first_seq -> (end, variant, count, durable).
type Ref = BTreeMap<u64, (u64, u8, u32, bool)>;

/// What a retry that found its batch pending or durable (`Reserve::Duplicate`) must be
/// told (`LocalNode::store_unexpired` acks it as stored only on `Durable`, and tries
/// again on `Failed` or a closed channel).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Told {
    Pending,
    Durable,
    Failed,
    /// The store went (a crash) with the write pending: no outcome, the channel closed.
    Closed,
}

fn batch(seq: u64, n: u32, v: u8) -> Batch {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let p = [v];
    let evs: Vec<(u64, &[u8])> = (0..n).map(|_| (0, &p[..])).collect();
    Batch::parse(Batch::encode(&log, seq, &evs).unwrap()).unwrap()
}

proptest! {
    // each case opens a log: 64 cases of up to 30 operations
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn the_store_follows_the_identity_rules_and_frontier_arithmetic(small: bool, ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path());
        // tiny segments seal every few batches: absorbed, then out of RAM when dozing
        c.segment_size = if small { 4096 + 200 } else { 1 << 20 };
        let mut log = icecore_storage::Log::open(c).unwrap();
        let mut s = Store::load(log.reader()).unwrap();
        let mut r = Ref::new();
        let mut pending: Vec<Batch> = vec![];
        // each duplicate's receiver, the first_seq it waits on, and what it must be told
        let mut waiters: Vec<(watch::Receiver<State>, u64, Told)> = vec![];
        for op in ops {
            match op {
                Op::Reserve(seq, n, v) => {
                    let b = batch(seq, n, v);
                    let end = seq + n as u64;
                    let overlap = r.iter().find(|&(&f, &(e, ..))| f < end && seq < e);
                    let want = match overlap {
                        None => "new",
                        Some((&f, &(_, rv, rn, _))) if f == seq && rv == v && rn == n => "dup",
                        Some(_) => "conflict",
                    };
                    let got = match s.reserve(&b) {
                        Reserve::New => "new",
                        Reserve::Duplicate(rx) => {
                            let durable = r.get(&seq).is_some_and(|x| x.3);
                            waiters.push((rx, seq, if durable { Told::Durable } else { Told::Pending }));
                            "dup"
                        }
                        Reserve::Conflict(_) => "conflict",
                        Reserve::Closed(_) => "closed",
                        Reserve::Expired => "expired",
                        Reserve::Error(_) => "error",
                    };
                    prop_assert_eq!(got, want, "reserve {}..{} variant {}", seq, end, v);
                    if want == "new" {
                        r.insert(seq, (end, v, n, false));
                        pending.push(b);
                    }
                }
                Op::Durable(i) if !pending.is_empty() => {
                    let b = pending.remove(i.index(pending.len()));
                    let m = Meta {
                        key: encode_log_key(&b.id.log),
                        first_seq: b.id.first_seq,
                        count: b.count,
                        tag: batch_ident(&b.bytes),
                        time_ms: 0,
                        accept_ms: 0,
                    };
                    let lsn = log.append(&[(m, &b.bytes[..])]).unwrap();
                    s.mark_durable(&b, lsn);
                    r.get_mut(&b.id.first_seq).unwrap().3 = true;
                    settle(&mut waiters, b.id.first_seq, Told::Durable);
                }
                Op::Fail(i) if !pending.is_empty() => {
                    let b = pending.remove(i.index(pending.len()));
                    s.mark_failed(&b.id);
                    r.remove(&b.id.first_seq);
                    settle(&mut waiters, b.id.first_seq, Told::Failed);
                }
                Op::Doze => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                }
                Op::Checkpoint => s.checkpoint().unwrap(),
                Op::Crash => {
                    let db = s.db.share();
                    drop(s);
                    s = Store::open(log.reader(), db).unwrap();
                    for b in pending.drain(..) {
                        r.remove(&b.id.first_seq);
                        settle(&mut waiters, b.id.first_seq, Told::Closed);
                    }
                }
                _ => {}
            }
            // frontiers: the durable prefix from 0, and one past the highest durable sequence
            let mut contiguous = 0;
            while let Some(&(e, .., true)) = r.get(&contiguous) {
                contiguous = e;
            }
            let high = r.values().filter(|x| x.3).map(|x| x.0).max().unwrap_or(0).max(contiguous);
            let f = s.frontiers(None);
            if high == 0 {
                prop_assert!(f.is_empty());
            } else {
                prop_assert_eq!((f[0].contiguous, f[0].high), (contiguous, high));
            }
            // durable-only visibility: exactly the durable batches are served
            let durable = r.values().filter(|x| x.3).count();
            prop_assert_eq!(s.totals().0 as usize, durable);
            // every retry waiting on a batch hears how its write ended, and only that
            for (rx, seq, want) in &waiters {
                let got = match (*rx.borrow(), rx.has_changed()) {
                    (State::Pending, Err(_)) => Told::Closed,
                    (State::Pending, Ok(_)) => Told::Pending,
                    (State::Durable, _) => Told::Durable,
                    (State::Failed, _) => Told::Failed,
                };
                prop_assert_eq!(got, *want, "a retry of the batch at {}", seq);
            }
        }
    }
}

/// The pending write at `seq` ended as `told`: its waiters hear it (a later reservation of
/// the same range has waiters of its own).
fn settle(waiters: &mut [(watch::Receiver<State>, u64, Told)], seq: u64, told: Told) {
    for w in waiters
        .iter_mut()
        .filter(|w| w.1 == seq && w.2 == Told::Pending)
    {
        w.2 = told;
    }
}
