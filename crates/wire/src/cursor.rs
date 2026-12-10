//! Reader cursor and time helpers shared by `icecore-cluster` and `icecore-client`.

use crate::proto::{LogId, WireCursor};
use std::collections::BTreeMap;

/// Per-writer-log sequence frontier: the next sequence number expected for each `(stream, writer, epoch)`.
pub type Cursor = BTreeMap<LogId, u64>;

/// What a node tells a fold (`Store::ends`): per writer log, (where retention took it to, its
/// end); per writer, the epoch it fences below.
pub type Ends = (BTreeMap<LogId, (u64, u64)>, BTreeMap<String, u64>);

/// A cursor's fold (CursorBound, mark): the sequence of an entry that says its epoch, and
/// every lower one of the writer the cursor does not name, is read to its end.
pub const FOLDED: u64 = u64::MAX;

/// Where `cursor` reads `log` from (CursorBound, From): its entry; for a log it does not
/// name, nowhere (`FOLDED`) if a later epoch of its writer is a fold, else its start (None).
pub fn position(cursor: &Cursor, log: &LogId) -> Option<u64> {
    if let Some(&c) = cursor.get(log) {
        return Some(c);
    }
    let mut later = (cursor.range(log..)).take_while(|(l, _)| l.writer == log.writer);
    later
        .any(|(l, &c)| c == FOLDED && l.stream == log.stream)
        .then_some(FOLDED)
}

/// A group's position as a `__positions` record holds it (icecore-node's `decode_position`):
/// its generation and its cursor's (writer, epoch, seq).
pub type Position = (u64, WireCursor);

/// Two commits of a group's position as one (rule A, `ResumeLogs`' `LogFloor`): the higher
/// generation's whole; of one generation, per writer log the further of where each reads it
/// from (`position`: its entry; for one it does not name, read for good if a later epoch of its
/// writer is a fold's mark, else its start), in its normal form (`normal`). A log one read for
/// good, by a fold that dropped it, so stays: a record from before that names it does not bring
/// it back. A pointwise max: commutative, associative and idempotent, so every node keeps the
/// same, whatever order the records come in.
pub fn join_positions(a: Position, b: Position) -> Position {
    if a.0 != b.0 {
        let (g, c) = if a.0 > b.0 { a } else { b };
        return (g, normal(c));
    }
    let reads = |c: &WireCursor, w: &str, e: u64| {
        let named = c.iter().find(|x| x.0 == w && x.1 == e).map(|x| x.2);
        let folded = || c.iter().any(|x| x.0 == w && x.1 > e && x.2 == FOLDED);
        named.unwrap_or(if folded() { FOLDED } else { 0 })
    };
    let logs: std::collections::BTreeSet<(String, u64)> =
        a.1.iter().chain(&b.1).map(|x| (x.0.clone(), x.1)).collect();
    let joined = (logs.into_iter())
        .map(|(w, e)| {
            let s = reads(&a.1, &w, e).max(reads(&b.1, &w, e));
            (w, e, s)
        })
        .collect();
    (a.0, normal(joined))
}

/// A cursor in the fewest entries that read as it does: per writer with a fold's mark (its
/// highest `FOLDED` epoch), none below its floor (the lowest epoch below the mark it names
/// short of its end, NameUnread, or else the mark: every one below is read for good), no
/// other `FOLDED` below the mark (as one not named), and none at its start above the mark.
fn normal(c: WireCursor) -> WireCursor {
    let mut marks: BTreeMap<String, u64> = BTreeMap::new();
    for (w, e, _) in c.iter().filter(|x| x.2 == FOLDED) {
        let m = marks.entry(w.clone()).or_default();
        *m = (*m).max(*e);
    }
    let mut floors = marks.clone();
    for (w, e, s) in &c {
        if let (Some(f), Some(m)) = (floors.get_mut(w), marks.get(w))
            && *s != FOLDED
            && e < m
        {
            *f = (*f).min(*e);
        }
    }
    c.into_iter()
        .filter(|(w, e, s)| {
            let below = floors.get(w).is_some_and(|f| e < f);
            let unread = *s == 0 && marks.get(w).is_none_or(|m| e > m);
            let marked = *s == FOLDED && marks.get(w).is_some_and(|m| e < m);
            !below && !unread && !marked
        })
        .collect()
}

pub fn cursor_to_wire(c: &Cursor, stream: &str) -> WireCursor {
    c.iter()
        .filter(|(l, _)| l.stream == stream)
        .map(|(l, s)| (l.writer.clone(), l.epoch, *s))
        .collect()
}

pub fn cursor_from_wire(w: WireCursor, stream: &str) -> Cursor {
    w.into_iter()
        .map(|(writer, epoch, s)| {
            (
                LogId {
                    stream: stream.into(),
                    writer,
                    epoch,
                },
                s,
            )
        })
        .collect()
}

pub fn now_ms() -> u64 {
    crate::clock::system_now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// `join_positions` against the Resume model's `ResumeLogs` (crates/models/src/consumers.rs,
/// `LogFloor`): a lattice, and one reader's commits join to its newest.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn entry() -> impl Strategy<Value = (String, u64, u64)> {
        (0u8..2, 0u64..4, prop_oneof![0u64..12, Just(FOLDED)])
            .prop_map(|(w, e, s)| (format!("w{w}"), e, s))
    }

    fn position() -> impl Strategy<Value = Position> {
        let c = prop::collection::btree_map(
            (0u8..2, 0u64..4),
            prop_oneof![0u64..12, Just(FOLDED)],
            0..5,
        );
        (0u64..2, c).prop_map(|(g, c)| {
            (
                g,
                c.into_iter()
                    .map(|((w, e), s)| (format!("w{w}"), e, s))
                    .collect(),
            )
        })
    }

    /// One writer's cursor as a map of epoch to seq (10: an epoch's end).
    type One = BTreeMap<u64, u64>;

    fn wire(c: &One) -> WireCursor {
        c.iter().map(|(e, s)| ("w".to_string(), *e, *s)).collect()
    }

    proptest! {
        /// Why: every node joins a group's records in its own order, and a reopen joins the
        /// nodes' answers: the same position whatever the order, a record twice included.
        #[test]
        fn the_join_is_commutative_associative_and_idempotent(
            a in position(), b in position(), c in position(), _e in entry(),
        ) {
            let j = join_positions;
            prop_assert_eq!(j(a.clone(), b.clone()), j(b.clone(), a.clone()));
            prop_assert_eq!(j(j(a.clone(), b.clone()), c.clone()), j(a.clone(), j(b.clone(), c)));
            let ab = j(a.clone(), b);
            prop_assert_eq!(j(ab.clone(), a), ab);
        }

        /// Why (NoRewind and NoSkip per log, by what a record reads, not by its form): of one
        /// generation, the join reads every writer log as the further of the two (a log read
        /// short below a fold's mark, NameUnread, stays read short: dropped, it would read as
        /// folded and its rest be skipped).
        #[test]
        fn the_join_reads_each_log_as_the_further_of_the_two(
            a in position(), b in position(),
        ) {
            let reads = |c: &WireCursor, w: &str, e: u64| {
                c.iter().find(|x| x.0 == w && x.1 == e).map(|x| x.2).unwrap_or(
                    if c.iter().any(|x| x.0 == w && x.1 > e && x.2 == FOLDED) { FOLDED } else { 0 },
                )
            };
            let j = join_positions((0, a.1.clone()), (0, b.1.clone())).1;
            for w in ["w0", "w1"] {
                for e in 0..4 {
                    prop_assert_eq!(reads(&j, w, e), reads(&a.1, w, e).max(reads(&b.1, w, e)), "{} {}", w, e);
                }
            }
        }

        /// Why: a node stores, and a reopen compares, a position's normal form: two records that
        /// read every log alike are one form, the fewest entries (no log at its start above a
        /// fold's mark, none read for good below it named), whatever entries each spelt it with.
        #[test]
        fn a_join_is_what_it_reads_in_one_form(a in position()) {
            let reads = |c: &WireCursor, w: &str, e: u64| {
                c.iter().find(|x| x.0 == w && x.1 == e).map(|x| x.2).unwrap_or(
                    if c.iter().any(|x| x.0 == w && x.1 > e && x.2 == FOLDED) { FOLDED } else { 0 },
                )
            };
            // every log named, as it reads
            let all: WireCursor = ["w0", "w1"]
                .into_iter()
                .flat_map(|w| (0..4).map(move |e| (w.to_string(), e)))
                .map(|(w, e)| { let s = reads(&a.1, &w, e); (w, e, s) })
                .collect();
            let j = join_positions(a.clone(), a.clone());
            prop_assert_eq!(&j, &join_positions((a.0, all.clone()), (a.0, all)));
            for (w, e, s) in &j.1 {
                let mark = j.1.iter().filter(|x| x.0 == *w && x.2 == FOLDED).map(|x| x.1).max();
                prop_assert!(!(*s == 0 && mark.is_none_or(|m| *e > m)), "{:?}", j);
                prop_assert!(!(*s == FOLDED && mark.is_some_and(|m| *e < m)), "{:?}", j);
            }
        }

        /// Why (NoRewind, NoSkip and NoResurrect per writer log, `ResumeLogs`): one reader's
        /// commits, each its cursor after reading on or folding (every epoch at or below the
        /// fold's mark at its end dropped, an unread one named: NameUnread), joined in any
        /// order, any of them missing but the newest, read as its newest: no log goes back,
        /// none read for good comes back, none unread is taken as read.
        #[test]
        fn one_reader_s_commits_join_to_its_newest_in_any_order(
            steps in prop::collection::vec((any::<bool>(), 0u64..4, 1u64..6), 1..12),
            keep in prop::collection::vec(any::<bool>(), 12),
            order in any::<u64>(),
        ) {
            let (mut c, mut commits): (One, Vec<WireCursor>) = (One::new(), vec![]);
            for (fold, e, n) in steps {
                if !fold {
                    // read on in epoch e, to its end at most, if it is not read for good
                    let mark = c.iter().filter(|x| *x.1 == FOLDED).map(|x| *x.0).max();
                    if c.get(&e) != Some(&FOLDED) && mark.is_none_or(|m| e > m || c.contains_key(&e)) {
                        let s = c.entry(e).or_default();
                        *s = (*s + n).min(10);
                    }
                } else if c.get(&e).is_some_and(|s| *s == 10 || *s == FOLDED) {
                    // a fold at mark e
                    // (as the SDK's `fold`: every epoch at or below the mark at its end dropped,
                    // the mark `FOLDED`, an unread one named)
                    let done: Vec<u64> = c.iter().filter(|x| *x.0 <= e && (*x.1 == 10 || *x.1 == FOLDED)).map(|x| *x.0).collect();
                    for d in done {
                        c.remove(&d);
                    }
                    c.insert(e, FOLDED);
                }
                commits.push(wire(&c));
            }
            let newest = commits.last().cloned().unwrap();
            let mut some: Vec<WireCursor> = commits.iter().zip(&keep).filter(|x| *x.1).map(|x| x.0.clone()).collect();
            some.push(newest.clone());
            let mut o = order;
            for i in (1..some.len()).rev() {
                some.swap(i, (o % (i as u64 + 1)) as usize);
                o /= i as u64 + 1;
            }
            let joined = some.into_iter().map(|c| (0, c)).reduce(join_positions).unwrap();
            prop_assert_eq!(joined.1, normal(newest));
        }
    }
}

#[cfg(test)]
mod tests {
    /// Why: a reader's position and an event's age are counted from it; a clock that read the
    /// epoch would make every event look decades old.
    #[test]
    fn now_is_the_wall_clock_in_milliseconds() {
        let now = super::now_ms();
        assert!(now > 1_577_836_800_000, "after 2020: {now}");
    }
}
