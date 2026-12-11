//! A checker of what clients saw against the session log's contract (the design notes §1,
//! the design notes's guarantees): a history of operations, each with when it was invoked and when it
//! completed (any clock that only goes forward), checked after the run. The acceptance suite
//! and `crates/harness` record their clients' operations and read-backs into one.
//!
//! What it checks, each a `Violation`:
//! - a read of a stream holds only that stream's batches (`Stray`), only batches some append
//!   sent, with the bytes it sent (`Phantom`), and none whose every append was refused
//!   (`Refused`), each once (`Duplicate`), a writer log's in its order (`Order`);
//! - a settled read (made once repair has run: every node holds what any holds) of a stream
//!   holds every batch acknowledged before the read was invoked, with its bytes: other bytes
//!   under its identity do not stand for it (`Lost`); an append whose outcome is unknown is
//!   either in every settled read made after it or in none of them (`Inconsistent`); settled
//!   reads agree on a batch's bytes (`Divergent`);
//! - nothing appended before a delete of its stream was invoked is read after the delete
//!   completed (`Resurrected`), and a settled list made after it does not name the stream
//!   unless something was acknowledged in it since (`Listed`); a settled list names every
//!   stream with an acknowledged batch not deleted since (`Unlisted`).
//!
//! A batch is its identity (stream, writer log, first sequence) and a checksum of its bytes.
//! Byte-identical retries are one batch: it may be stored if any of its appends was acknowledged
//! or has an unknown outcome, whatever the others were told. Not checked: which node a read
//! was made on (`Read::node` is for whoever reads a failing history), event-level dedup (the harness counts
//! events), retention (a stream's class may trim acknowledged batches: leave such streams out
//! of a history), partial overlaps of sequence ranges (the store's unit tests).

use std::collections::{BTreeMap, BTreeSet};

/// A batch as a client names it: stream, writer log (writer and epoch, as one string),
/// first sequence; and a checksum of its bytes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Item {
    pub stream: String,
    pub log: String,
    pub seq: u64,
    pub crc: u64,
}

impl Item {
    fn id(&self) -> (&str, &str, u64) {
        (&self.stream, &self.log, self.seq)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Acknowledged (`Ok` or `Duplicate`).
    Acked,
    /// Refused before any node took a step, so nothing of it is stored: `Rejected` from the
    /// first node asked.
    Refused,
    /// Not known: an error, a timeout, `Unknown`; `Conflict` (the node that answers it has
    /// sent the batch to its peers, `Node::append_timed`, and one that lacks the identity
    /// stores it); a refusal after another node was asked (that node may hold it).
    Unknown,
}

#[derive(Clone, Debug)]
pub enum Op {
    Append(Item, Outcome),
    /// What one node served of a stream, from its start, in the order served.
    Read {
        stream: String,
        node: usize,
        items: Vec<Item>,
        settled: bool,
    },
    Delete {
        stream: String,
        ok: bool,
    },
    /// The streams a node listed under a prefix.
    List {
        prefix: String,
        streams: Vec<String>,
        settled: bool,
    },
}

/// An operation and when it was invoked and completed.
#[derive(Clone, Debug)]
pub struct Event {
    pub op: Op,
    pub invoked: u64,
    pub completed: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Violation {
    Phantom(Item),
    Duplicate(Item),
    Order(Item, Item),
    Lost(Item),
    Inconsistent(Item),
    Divergent(Item, Item),
    Resurrected(Item),
    Refused(Item),
    Stray(Item),
    Listed(String),
    Unlisted(String),
}

/// The first violation of the history, if any.
pub fn check(history: &[Event]) -> Option<Violation> {
    let appends: Vec<(&Event, &Item, Outcome)> = history
        .iter()
        .filter_map(|e| match &e.op {
            Op::Append(i, o) => Some((e, i, *o)),
            _ => None,
        })
        .collect();
    // each batch sent: when it was first invoked, whether an attempt was acknowledged, and
    // whether one was not refused (the batch may be stored)
    let mut sent: BTreeMap<&Item, (u64, bool, bool)> = BTreeMap::new();
    for (a, i, o) in &appends {
        let e = sent.entry(i).or_insert((a.invoked, false, false));
        let (acked, kept) = (*o == Outcome::Acked, *o != Outcome::Refused);
        *e = (e.0.min(a.invoked), e.1 || acked, e.2 || kept);
    }
    // settled reads: (the read, the batches it holds)
    let mut settled_reads = vec![];
    let deletes: Vec<(&Event, &str)> = history
        .iter()
        .filter_map(|e| match &e.op {
            Op::Delete { stream, ok: true } => Some((e, stream.as_str())),
            _ => None,
        })
        .collect();
    // a batch appended before a delete of its stream that completed before `at` began: gone
    let deleted = |i: &Item, appended: u64, at: u64| {
        (deletes.iter()).any(|(d, s)| *s == i.stream && d.completed < at && appended < d.invoked)
    };
    // the bytes settled reads saw for each identity, and which settled reads saw an unknown
    let mut bytes: BTreeMap<(&str, &str, u64), &Item> = BTreeMap::new();
    for e in history {
        match &e.op {
            Op::Read {
                stream,
                items,
                settled,
                ..
            } => {
                let mut seen = BTreeSet::new();
                let mut last: BTreeMap<&str, &Item> = BTreeMap::new();
                for i in items {
                    if i.stream != *stream {
                        return Some(Violation::Stray(i.clone()));
                    }
                    let Some(&(first, _, kept)) = sent.get(i) else {
                        return Some(Violation::Phantom(i.clone()));
                    };
                    if !kept {
                        return Some(Violation::Refused(i.clone()));
                    }
                    if !seen.insert(i.id()) {
                        return Some(Violation::Duplicate(i.clone()));
                    }
                    if let Some(p) = last.insert(&i.log, i)
                        && p.seq >= i.seq
                    {
                        return Some(Violation::Order(p.clone(), i.clone()));
                    }
                    if deleted(i, first, e.invoked) {
                        return Some(Violation::Resurrected(i.clone()));
                    }
                    if *settled
                        && let Some(b) = bytes.insert(i.id(), i)
                        && b.crc != i.crc
                    {
                        return Some(Violation::Divergent(b.clone(), i.clone()));
                    }
                }
                if !settled {
                    continue;
                }
                // held with its bytes: other bytes under a batch's identity are not the batch
                let held: BTreeSet<&Item> = items.iter().collect();
                for (a, i, o) in &appends {
                    if i.stream != *stream || a.completed >= e.invoked {
                        continue;
                    }
                    if *o == Outcome::Acked
                        && !deleted(i, a.invoked, e.invoked)
                        && !held.contains(i)
                    {
                        return Some(Violation::Lost((*i).clone()));
                    }
                }
                settled_reads.push((e, stream, held));
            }
            Op::List {
                prefix,
                streams,
                settled: true,
            } => {
                let listed: BTreeSet<&str> = streams.iter().map(String::as_str).collect();
                // streams with a batch acknowledged before the list and not deleted since
                let live: BTreeSet<&str> = (appends.iter())
                    .filter(|(a, i, o)| {
                        *o == Outcome::Acked
                            && a.completed < e.invoked
                            && !deleted(i, a.invoked, e.invoked)
                    })
                    .map(|(_, i, _)| i.stream.as_str())
                    .collect();
                for (d, s) in &deletes {
                    if d.completed < e.invoked && listed.contains(s) && !live.contains(s) {
                        let since = appends
                            .iter()
                            .any(|(a, i, _)| i.stream == *s && a.invoked > d.invoked);
                        if !since {
                            return Some(Violation::Listed(s.to_string()));
                        }
                    }
                }
                let unlisted = |s: &&&str| s.starts_with(prefix.as_str()) && !listed.contains(**s);
                if let Some(s) = live.iter().find(unlisted) {
                    return Some(Violation::Unlisted(s.to_string()));
                }
            }
            _ => {}
        }
    }
    // an unknown append: in every settled read of its stream made after it, or in none
    for (a, i, o) in &appends {
        if *o != Outcome::Unknown || sent[i].1 {
            continue;
        }
        let mut held = (settled_reads.iter())
            .filter(|(e, stream, _)| {
                **stream == i.stream && e.invoked > a.completed && !deleted(i, a.invoked, e.invoked)
            })
            .map(|(_, _, held)| held.contains(i));
        if let Some(first) = held.next()
            && held.any(|h| h != first)
        {
            return Some(Violation::Inconsistent((*i).clone()));
        }
    }
    None
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// A run of a correct cluster, as a reference: writers append batches to a few streams
    /// (acknowledged, refused, or unknown and then stored or not), streams are deleted, nodes
    /// are read and listed, settled or not. Returns the history and what the settled reads hold.
    fn run(steps: Vec<(u8, u8, u8)>) -> Vec<Event> {
        let streams = ["a/1", "a/2", "b/1"];
        let mut t = 0u64;
        let mut tick = || {
            t += 2;
            t
        };
        let mut h = vec![];
        // per stream: the batches every node stores once repaired
        let mut stored: BTreeMap<&str, Vec<Item>> = BTreeMap::new();
        let mut seqs: BTreeMap<(&str, u8), u64> = BTreeMap::new();
        let mut epoch = 1u64;
        for (kind, a, b) in steps {
            let stream = streams[a as usize % streams.len()];
            let at = tick();
            match kind % 6 {
                0..=2 => {
                    let w = b % 2;
                    let seq = seqs.entry((stream, w)).or_default();
                    let item = Item {
                        stream: stream.into(),
                        log: format!("w{w}/{epoch}"),
                        seq: *seq,
                        crc: (b as u64) << 8 | *seq,
                    };
                    *seq += 1;
                    let outcome = match b % 5 {
                        0 => Outcome::Refused,
                        1 => Outcome::Unknown,
                        _ => Outcome::Acked,
                    };
                    // an unknown append is stored or not, the same on every node once settled
                    if outcome == Outcome::Acked || (outcome == Outcome::Unknown && b % 2 == 1) {
                        stored.entry(stream).or_default().push(item.clone());
                    }
                    h.push(Event {
                        op: Op::Append(item, outcome),
                        invoked: at,
                        completed: tick(),
                    });
                }
                3 => {
                    stored.remove(stream);
                    epoch += 1; // a writer after the delete is at or above its floor
                    h.push(Event {
                        op: Op::Delete {
                            stream: stream.into(),
                            ok: true,
                        },
                        invoked: at,
                        completed: tick(),
                    });
                }
                4 => {
                    let settled = b % 2 == 0;
                    let mut items = stored.get(stream).cloned().unwrap_or_default();
                    if !settled {
                        // a node that has not been repaired: a prefix of each writer log
                        let keep = b as usize % (items.len() + 1);
                        items.truncate(keep);
                    }
                    items.sort_by(|x, y| (&x.log, x.seq).cmp(&(&y.log, y.seq)));
                    h.push(Event {
                        op: Op::Read {
                            stream: stream.into(),
                            node: b as usize % 3,
                            items,
                            settled,
                        },
                        invoked: at,
                        completed: tick(),
                    });
                }
                _ => {
                    let prefix = ["a/", "", "b/"][b as usize % 3];
                    let streams = (stored.iter())
                        .filter(|(s, v)| s.starts_with(prefix) && !v.is_empty())
                        .map(|(s, _)| s.to_string())
                        .collect();
                    h.push(Event {
                        op: Op::List {
                            prefix: prefix.into(),
                            streams,
                            settled: true,
                        },
                        invoked: at,
                        completed: tick(),
                    });
                }
            }
        }
        h
    }

    /// Ends with two acknowledged batches of one writer log on "b/1", read settled and not:
    /// every damage below has a read to damage, whatever came before.
    fn steps() -> impl Strategy<Value = Vec<(u8, u8, u8)>> {
        prop::collection::vec((any::<u8>(), any::<u8>(), any::<u8>()), 1..60).prop_map(|mut s| {
            s.extend([(0, 2, 2), (0, 2, 2), (4, 2, 0), (4, 2, 1)]);
            s
        })
    }

    /// The settled reads of a history, by index.
    fn reads(h: &[Event], settled: bool) -> Vec<usize> {
        (0..h.len())
            .filter(|&k| matches!(&h[k].op, Op::Read { items, settled: s, .. } if *s == settled && !items.is_empty()))
            .collect()
    }

    fn items(e: &mut Event) -> &mut Vec<Item> {
        match &mut e.op {
            Op::Read { items, .. } => items,
            _ => unreachable!(),
        }
    }

    fn acked(h: &[Event], i: &Item) -> bool {
        h.iter()
            .any(|e| matches!(&e.op, Op::Append(x, Outcome::Acked) if x == i))
    }

    fn ev(op: Op, invoked: u64, completed: u64) -> Event {
        Event {
            op,
            invoked,
            completed,
        }
    }

    fn read(stream: &str, node: usize, items: &[&Item]) -> Op {
        Op::Read {
            stream: stream.into(),
            node,
            items: items.iter().map(|i| (*i).clone()).collect(),
            settled: true,
        }
    }

    /// Why: the order is real time. Two operations whose times touch are not one before the
    /// other, so neither binds the other: a checker that took "at the same instant" for
    /// "before" would report losses and resurrections of a cluster that kept its contract.
    #[test]
    fn operations_whose_times_touch_bind_nothing() {
        let i = Item {
            stream: "s".into(),
            log: "w/1".into(),
            seq: 0,
            crc: 1,
        };
        let del = |ok| Op::Delete {
            stream: "s".into(),
            ok,
        };
        let list = |streams: &[&str]| Op::List {
            prefix: "".into(),
            streams: streams.iter().map(|s| s.to_string()).collect(),
            settled: true,
        };
        let acked = Op::Append(i.clone(), Outcome::Acked);
        let unknown = Op::Append(i.clone(), Outcome::Unknown);
        // an append invoked as the delete was is not before it: it may be read after
        let h = [
            ev(del(true), 5, 6),
            ev(acked.clone(), 5, 7),
            ev(read("s", 0, &[&i]), 8, 9),
        ];
        assert_eq!(check(&h), None);
        // a read invoked as the delete completed is not after it
        let h = [
            ev(acked.clone(), 1, 2),
            ev(del(true), 3, 4),
            ev(read("s", 0, &[&i]), 4, 5),
        ];
        assert_eq!(check(&h), None);
        // a list invoked as an append completed need not name its stream
        let h = [ev(acked.clone(), 1, 2), ev(list(&[]), 2, 3)];
        assert_eq!(check(&h), None);
        // nor leave out a stream whose delete completed as it was invoked
        let h = [
            ev(acked.clone(), 1, 2),
            ev(del(true), 3, 4),
            ev(list(&["s"]), 4, 5),
        ];
        assert_eq!(check(&h), None);
        let h = [
            ev(unknown.clone(), 1, 2),
            ev(del(true), 3, 4),
            ev(list(&["s"]), 4, 5),
        ];
        assert_eq!(check(&h), None);
        // an append invoked as the delete was is not "since" it: the stream stays unlisted
        let h = [
            ev(del(true), 3, 4),
            ev(unknown.clone(), 3, 4),
            ev(list(&["s"]), 5, 6),
        ];
        assert_eq!(check(&h), Some(Violation::Listed("s".into())));
        // nor is an append to another stream
        let other = Item {
            stream: "t".into(),
            ..i.clone()
        };
        let h = [
            ev(del(true), 3, 4),
            ev(Op::Append(other, Outcome::Unknown), 5, 6),
            ev(list(&["s"]), 7, 8),
        ];
        assert_eq!(check(&h), Some(Violation::Listed("s".into())));
        // an unknown append acknowledged on a retry is an acknowledged one: a read between
        // the two need not hold it
        let h = [
            ev(unknown.clone(), 1, 2),
            ev(read("s", 0, &[]), 3, 4),
            ev(acked.clone(), 5, 6),
            ev(read("s", 1, &[&i]), 7, 8),
        ];
        assert_eq!(check(&h), None);
        // a read invoked as the unknown append completed is not after it
        let h = [
            ev(unknown, 1, 2),
            ev(read("s", 0, &[]), 2, 3),
            ev(read("s", 1, &[&i]), 4, 5),
        ];
        assert_eq!(check(&h), None);
    }

    fn item(stream: &str, crc: u64) -> Item {
        Item {
            stream: stream.into(),
            log: "w/1".into(),
            seq: 0,
            crc,
        }
    }

    /// Why: a batch is its identity and its bytes. A cluster that acknowledged one batch and
    /// then serves other bytes under its identity has lost the acknowledged one, whatever the
    /// other append was told: holding the identity is not holding the batch.
    #[test]
    fn an_acknowledged_batch_replaced_by_other_bytes_is_lost() {
        let (x, other) = (item("s", 1), item("s", 2));
        let h = [
            ev(Op::Append(x.clone(), Outcome::Acked), 1, 2),
            ev(Op::Append(other.clone(), Outcome::Unknown), 3, 4),
            ev(read("s", 0, &[&other]), 5, 6),
        ];
        assert_eq!(check(&h), Some(Violation::Lost(x.clone())));
        // and an unknown append is held by a settled read only with its bytes
        let h = [
            ev(Op::Append(x.clone(), Outcome::Unknown), 1, 2),
            ev(Op::Append(other.clone(), Outcome::Unknown), 1, 2),
            ev(read("s", 0, &[&x]), 5, 6),
            ev(read("s", 1, &[&x]), 5, 6),
        ];
        assert_eq!(check(&h), None);
    }

    /// Why: `Rejected` says the node took no step, so a client drops the batch or sends it
    /// elsewhere. A node that serves it stored what it refused. Unless the same bytes were
    /// also sent by an append that was acknowledged or whose outcome is unknown (a retry):
    /// then that append's rule holds, and the batch may be read.
    #[test]
    fn a_refused_batch_that_is_read_was_stored() {
        let x = item("s", 1);
        let refused = ev(Op::Append(x.clone(), Outcome::Refused), 1, 2);
        for settled in [true, false] {
            let r = Op::Read {
                stream: "s".into(),
                node: 0,
                items: vec![x.clone()],
                settled,
            };
            let h = [refused.clone(), ev(r.clone(), 5, 6)];
            assert_eq!(check(&h), Some(Violation::Refused(x.clone())));
            for o in [Outcome::Acked, Outcome::Unknown] {
                // the retry before or after the refusal
                let retry = ev(Op::Append(x.clone(), o), 3, 4);
                let h = [refused.clone(), retry.clone(), ev(r.clone(), 5, 6)];
                assert_eq!(check(&h), None);
                let h = [retry, refused.clone(), ev(r.clone(), 5, 6)];
                assert_eq!(check(&h), None);
            }
        }
        // other bytes under an acknowledged batch's identity, refused: read, they were stored
        let other = item("s", 2);
        let h = [
            ev(Op::Append(x.clone(), Outcome::Acked), 1, 2),
            ev(Op::Append(other.clone(), Outcome::Refused), 3, 4),
            ev(read("s", 0, &[&other]), 5, 6),
        ];
        assert_eq!(check(&h), Some(Violation::Refused(other)));
        // refused and not read: nothing to say
        assert_eq!(check(&[refused, ev(read("s", 0, &[]), 5, 6)]), None);
    }

    /// Why: a node that serves stream `t`'s batches to a reader of `s` leaks one stream into
    /// another (another tenant's, with scoped tokens); every other rule is per stream and
    /// would pass it.
    #[test]
    fn a_read_holding_another_stream_s_batch_is_refused() {
        let (mine, mut theirs) = (item("s", 1), item("t", 2));
        theirs.log = "v/1".into();
        for settled in [true, false] {
            let h = [
                ev(Op::Append(mine.clone(), Outcome::Acked), 1, 2),
                ev(Op::Append(theirs.clone(), Outcome::Acked), 1, 2),
                ev(
                    Op::Read {
                        stream: "s".into(),
                        node: 0,
                        items: vec![mine.clone(), theirs.clone()],
                        settled,
                    },
                    5,
                    6,
                ),
            ];
            assert_eq!(check(&h), Some(Violation::Stray(theirs.clone())));
        }
    }

    /// Why: the harness checks the history of a load, hundreds of thousands of events on one
    /// stream and a read of each node. The first checker looked every read batch up among all
    /// the appends, and the harness's first run with it did not finish in 20 minutes (it takes
    /// 123 s for the 40,000 events here, where this one takes 0.6 s). Measured as growth, not
    /// against a clock (a coverage or mutants run is many times slower): ten times the events
    /// take about 12 times as long, and took 100 times as long then.
    #[test]
    fn checking_a_load_s_history_is_not_quadratic() {
        let item = |k: u64| Item {
            stream: "load".into(),
            log: format!("uid-{k}"),
            seq: 0,
            crc: 0,
        };
        let load = |n: u64| {
            let mut h: Vec<Event> = (0..n)
                .map(|k| {
                    let o = if k % 7 == 0 {
                        Outcome::Unknown
                    } else {
                        Outcome::Acked
                    };
                    ev(Op::Append(item(k), o), 0, 0)
                })
                .collect();
            let all: Vec<Item> = (0..n).map(item).collect();
            let refs: Vec<&Item> = all.iter().collect();
            for node in 0..3 {
                h.push(ev(read("load", node, &refs), 1, 1));
            }
            h.push(ev(
                Op::List {
                    prefix: "".into(),
                    streams: vec!["load".into()],
                    settled: true,
                },
                1,
                1,
            ));
            h
        };
        // the fastest of three: a pause of the machine is not the checker's
        let fastest = |h: &[Event]| {
            let once = || {
                let t = crate::clock::now();
                assert_eq!(check(h), None);
                crate::clock::elapsed(t)
            };
            once().min(once()).min(once())
        };
        let (small, large) = (fastest(&load(4_000)), fastest(&load(40_000)));
        assert!(
            large < 40 * small,
            "{small:?} for 4,000, {large:?} for 40,000"
        );
    }

    proptest! {
        /// Why: a history with no read to damage was rejected, and a third of short ones had
        /// none: 2,000 cases passed proptest's 1,024 rejects (nightly run 45618402144).
        #[test]
        fn every_run_has_reads_to_damage(s in steps()) {
            let h = run(s);
            prop_assert!(!reads(&h, true).is_empty() && !reads(&h, false).is_empty());
        }

        /// Why: a checker that refuses what a correct cluster does is noise in every scenario.
        #[test]
        fn a_correct_run_is_accepted(s in steps()) {
            prop_assert_eq!(check(&run(s)), None);
        }

        /// Why: an outcome the client never learned (a timeout, an ambiguous error) promises
        /// nothing, so the batch may or may not be stored. A definite refusal promises it is not
        /// stored. A checker that read an unknown outcome as a failure would fail correct runs
        /// under every fault. One that read a refusal as unknown would pass a node that stored
        /// what it refused.
        #[test]
        fn an_unknown_outcome_binds_nothing_and_a_refusal_binds_absence(s in steps(), pick in any::<prop::sample::Index>(), settled in any::<bool>()) {
            let h = run(s);
            // every client told "unknown", whatever the cluster did: still a correct run
            let mut unknown = h.clone();
            for e in &mut unknown {
                if let Op::Append(_, o) = &mut e.op {
                    *o = Outcome::Unknown;
                }
            }
            prop_assert_eq!(check(&unknown), None);
            // a batch that is read, every append of it told "refused": the node stored it
            let r = reads(&h, settled);
            let mut refused = h.clone();
            let v = items(&mut refused[r[pick.index(r.len())]]).clone();
            let i = v[pick.index(v.len())].clone();
            for e in &mut refused {
                if let Op::Append(x, o) = &mut e.op && *x == i {
                    *o = Outcome::Refused;
                }
            }
            prop_assert_eq!(check(&refused), Some(Violation::Refused(i)));
        }

        #[test]
        fn a_settled_read_without_an_acknowledged_batch_is_a_loss(s in steps(), pick in any::<prop::sample::Index>()) {
            let mut h = run(s);
            let r = reads(&h, true);
            prop_assume!(!r.is_empty());
            let k = r[pick.index(r.len())];
            let v = items(&mut h[k]).clone();
            let j = v.iter().position(|i| acked(&h, i));
            prop_assume!(j.is_some());
            let gone = items(&mut h[k]).remove(j.unwrap());
            prop_assert_eq!(check(&h), Some(Violation::Lost(gone)));
        }

        #[test]
        fn a_batch_read_twice_is_a_duplicate(s in steps(), pick in any::<prop::sample::Index>(), settled in any::<bool>()) {
            let mut h = run(s);
            let r = reads(&h, settled);
            prop_assume!(!r.is_empty());
            let v = items(&mut h[r[pick.index(r.len())]]);
            let i = v[0].clone();
            v.insert(1, i.clone());
            prop_assert_eq!(check(&h), Some(Violation::Duplicate(i)));
        }

        #[test]
        fn a_writer_log_read_out_of_order_is_refused(s in steps(), pick in any::<prop::sample::Index>()) {
            let mut h = run(s);
            let mut r = reads(&h, true);
            r.extend(reads(&h, false));
            r.retain(|&k| items(&mut h[k]).windows(2).any(|w| w[0].log == w[1].log));
            prop_assume!(!r.is_empty());
            let v = items(&mut h[r[pick.index(r.len())]]);
            let j = (0..v.len() - 1).find(|&j| v[j].log == v[j + 1].log).unwrap();
            v.swap(j, j + 1);
            let want = Violation::Order(v[j].clone(), v[j + 1].clone());
            prop_assert_eq!(check(&h), Some(want));
        }

        #[test]
        fn a_batch_nobody_sent_or_other_bytes_are_a_phantom(s in steps(), pick in any::<prop::sample::Index>(), other_bytes in any::<bool>()) {
            let mut h = run(s);
            let r: Vec<usize> = reads(&h, true).into_iter().chain(reads(&h, false)).collect();
            prop_assume!(!r.is_empty());
            let v = items(&mut h[r[pick.index(r.len())]]);
            let mut i = v[v.len() - 1].clone();
            match other_bytes {
                true => i.crc ^= 1 << 31,
                false => i.seq += 1_000,
            }
            v.push(i.clone());
            prop_assert_eq!(check(&h), Some(Violation::Phantom(i)));
        }

        /// Two nodes that hold different bytes under one identity once repaired (the suspicion
        /// of SESSION-LOG §8).
        #[test]
        fn settled_reads_with_different_bytes_under_one_identity_diverge(s in steps()) {
            let mut h = run(s);
            let r = reads(&h, true);
            prop_assume!(!r.is_empty());
            let i = items(&mut h[r[0]])[0].clone();
            let mut j = i.clone();
            j.crc ^= 1 << 30;
            let t = h.last().unwrap().completed;
            h.push(Event { op: Op::Append(j.clone(), Outcome::Unknown), invoked: t + 1, completed: t + 2 });
            h.push(Event { op: Op::Read { stream: i.stream.clone(), node: 0, items: vec![j.clone()], settled: true }, invoked: t + 3, completed: t + 4 });
            prop_assert_eq!(check(&h), Some(Violation::Divergent(i, j)));
        }

        #[test]
        fn an_unknown_append_held_by_one_settled_read_and_not_another_is_inconsistent(s in steps()) {
            let mut h = run(s);
            let t = h.last().unwrap().completed;
            let i = Item { stream: "u".into(), log: "w9/1".into(), seq: 0, crc: 9 };
            h.push(Event { op: Op::Append(i.clone(), Outcome::Unknown), invoked: t + 1, completed: t + 2 });
            for (n, held) in [(0, true), (1, false)] {
                let items = if held { vec![i.clone()] } else { vec![] };
                h.push(Event { op: Op::Read { stream: "u".into(), node: n, items, settled: true }, invoked: t + 3, completed: t + 4 });
            }
            prop_assert_eq!(check(&h), Some(Violation::Inconsistent(i)));
        }

        #[test]
        fn a_batch_read_after_its_stream_was_deleted_is_resurrected(s in steps(), settled in any::<bool>()) {
            let mut h = run(s);
            let r = reads(&h, true);
            prop_assume!(!r.is_empty());
            let i = items(&mut h[r[0]])[0].clone();
            let t = h.last().unwrap().completed;
            h.push(Event { op: Op::Delete { stream: i.stream.clone(), ok: true }, invoked: t + 1, completed: t + 2 });
            h.push(Event { op: Op::Read { stream: i.stream.clone(), node: 2, items: vec![i.clone()], settled }, invoked: t + 3, completed: t + 4 });
            prop_assert_eq!(check(&h), Some(Violation::Resurrected(i)));
        }

        #[test]
        fn a_list_naming_a_deleted_stream_or_missing_a_live_one_is_refused(s in steps(), missing in any::<bool>()) {
            let mut h = run(s);
            let t = h.last().unwrap().completed;
            let i = Item { stream: "l/1".into(), log: "w0/1".into(), seq: 0, crc: 1 };
            h.push(Event { op: Op::Append(i.clone(), Outcome::Acked), invoked: t + 1, completed: t + 2 });
            if !missing {
                h.push(Event { op: Op::Delete { stream: "l/1".into(), ok: true }, invoked: t + 3, completed: t + 4 });
            }
            let streams = if missing { vec![] } else { vec!["l/1".to_string()] };
            h.push(Event { op: Op::List { prefix: "l/".into(), streams, settled: true }, invoked: t + 5, completed: t + 6 });
            let want = if missing { Violation::Unlisted("l/1".into()) } else { Violation::Listed("l/1".into()) };
            prop_assert_eq!(check(&h), Some(want));
        }
    }
}
