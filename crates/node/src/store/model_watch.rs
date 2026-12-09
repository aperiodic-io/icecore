use super::model_release::{batch, open, write};
use super::*;
use proptest::prelude::*;
use std::future::Future;
use std::task::{Context, Waker};

const NAMES: [&str; 2] = ["a", "b"];

#[derive(Clone, Debug)]
enum Op {
    /// the stream's next batch takes its place in the node's log, not durable yet
    Write(usize),
    /// one of the batches written becomes durable
    Sync(prop::sample::Index),
    /// the stream's own retention takes all it holds
    Trim(usize),
    /// an extents class's retention takes all it holds (`trim_stream_below`)
    TrimBelow(usize),
}

/// Why: a feed of a stream the node gives up has nothing more to read there, and the
/// stream's batches land elsewhere from then on: the feed must be woken to look, and
/// end (`Node::cursor_feed`), not wait for a batch that never comes.
#[test]
fn a_stream_given_up_wakes_its_feeds_and_one_kept_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    for name in ["a", "b"] {
        let b = batch(name, 1, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let (lsn, _) = write(&mut log, &b);
        s.mark_durable(&b, lsn);
    }
    let (a, b) = (s.watch("a"), s.watch("b"));
    let (wait_a, wait_b) = (a.notify.notified(), b.notify.notified());
    tokio::pin!(wait_a, wait_b);
    wait_a.as_mut().enable();
    wait_b.as_mut().enable();
    let woken = |f: std::pin::Pin<&mut tokio::sync::futures::Notified<'_>>| {
        f.poll(&mut Context::from_waker(Waker::noop())).is_ready()
    };
    // (not what it holds: nothing is given up, and no feed is woken)
    assert!(!s.release("a", (0, 0)));
    assert!(!woken(wait_a.as_mut()));
    assert!(s.release("a", s.held("a").unwrap()));
    assert!(woken(wait_a.as_mut()), "the feed of the stream given up");
    assert!(!woken(wait_b.as_mut()), "another stream's feed");
}

/// Why: a stream's entry in the map of watched streams must go with its last feed, or
/// every stream ever tailed costs the node an entry for good. Two feeds of one stream
/// that end together each saw the other's handle still held (a handle was let go of
/// after the lock) and neither removed the entry.
#[test]
fn feeds_of_a_stream_that_end_together_leave_no_entry() {
    let dir = tempfile::tempdir().unwrap();
    let (_log, s) = open(&dir, true);
    for _ in 0..20_000 {
        let go = std::sync::Barrier::new(2);
        let (a, b) = (s.watch("a/1"), s.watch("a/1"));
        std::thread::scope(|t| {
            for w in [a, b] {
                let go = &go;
                t.spawn(move || {
                    go.wait();
                    drop(w);
                });
            }
        });
        assert_eq!(s.watched(), 0, "an entry with no feed");
    }
    // and one of two that ends leaves the other's
    let (a, b) = (s.watch("a/1"), s.watch("a/1"));
    drop(a);
    assert_eq!(s.watched(), 1);
    drop(b);
    assert_eq!(s.watched(), 0);
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            4 => (0..NAMES.len()).prop_map(Op::Write),
            5 => any::<prop::sample::Index>().prop_map(Op::Sync),
            1 => (0..NAMES.len()).prop_map(Op::Trim),
            1 => (0..NAMES.len()).prop_map(Op::TrimBelow),
        ],
        1..40,
    )
}

fn readable(s: &Store, stream: &str) -> (usize, Cursor) {
    let (batches, end) = s.read_cursor(stream, &Cursor::new(), 1 << 30).unwrap();
    (batches.len(), end)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Why: a feed parked on a stream sleeps until it is woken, for as long as that
    /// takes. Batches become durable in any order, and one is readable only once every
    /// record before it in the node's log is durable, which may be another stream's: a
    /// wake-up tied to the stream's own batch becoming durable would leave the feed
    /// asleep with a batch to read (the CursorFeed model in crates/models/src/livefeed.rs, WakeOnReadable). Also
    /// when retention moves the stream's start, since a reader behind it reads on from
    /// there.
    #[test]
    fn a_feed_registered_before_a_read_is_woken_whenever_the_read_would_give_more(ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, s) = open(&dir, false);
        let mut next = [0u64; 2];
        let mut written: Vec<(Batch, Lsn)> = vec![];
        let mut watches = [s.watch(NAMES[0]), s.watch(NAMES[1])];
        for op in ops {
            let before = [readable(&s, NAMES[0]), readable(&s, NAMES[1])];
            // Drain any direct-multicast items from earlier steps before arming.
            for w in &mut watches {
                while !matches!(
                    w.live.try_recv(),
                    Err(tokio::sync::broadcast::error::TryRecvError::Empty)
                ) {}
            }
            let mut armed = [
                std::pin::pin!(watches[0].notify.notified()),
                std::pin::pin!(watches[1].notify.notified()),
            ];
            armed.iter_mut().for_each(|n| { n.as_mut().enable(); });
            match op {
                Op::Write(i) => {
                    let b = batch(NAMES[i], 1, next[i]);
                    prop_assert!(matches!(s.reserve(&b), Reserve::New));
                    next[i] += 1;
                    let lsn = write(&mut log_, &b).0;
                    written.push((b, lsn));
                }
                Op::Sync(i) if !written.is_empty() => {
                    let (b, lsn) = written.remove(i.index(written.len()));
                    s.mark_durable(&b, lsn);
                }
                Op::Trim(i) => {
                    s.trim_stream(NAMES[i], Some(0), None, 0);
                }
                Op::TrimBelow(i) => {
                    let all = BTreeMap::from([(batch(NAMES[i], 1, 0).id.log.clone(), u64::MAX)]);
                    s.trim_stream_below(NAMES[i], 0, u64::MAX, &all);
                }
                Op::Sync(_) => {}
            }
            for i in 0..2 {
                let mut woken = armed[i].as_mut().poll(&mut Context::from_waker(Waker::noop())).is_ready();
                while !matches!(
                    watches[i].live.try_recv(),
                    Err(tokio::sync::broadcast::error::TryRecvError::Empty)
                ) {
                    woken = true;
                }
                let after = readable(&s, NAMES[i]);
                prop_assert!(woken || after == before[i], "stream {}: {:?} then {:?}, and no wake-up", NAMES[i], before[i], after);
            }
        }
    }
}

/// A step of the interleaving test: of the feed (`Watch`, `Arm`, `Read`), of what makes its
/// stream readable (`DurableA`, `DurableB`) and of another feed of the stream (`Other`,
/// `OtherEnds`).
#[derive(Clone, Copy, Debug)]
enum Step {
    Watch,
    Arm,
    Read,
    DurableA,
    DurableB,
    Other,
    OtherEnds,
}

/// Every interleaving of `seqs`, each kept in its own order.
fn interleavings(seqs: &[&[Step]]) -> Vec<Vec<Step>> {
    if seqs.iter().all(|s| s.is_empty()) {
        return vec![vec![]];
    }
    let mut out = vec![];
    for i in (0..seqs.len()).filter(|&i| !seqs[i].is_empty()) {
        let mut rest = seqs.to_vec();
        rest[i] = &seqs[i][1..];
        for mut tail in interleavings(&rest) {
            tail.insert(0, seqs[i][0]);
            out.push(tail);
        }
    }
    out
}

/// Why: the feeds' map has a lock of its own, apart from the store's: a feed registers and
/// ends under it alone, and what makes a stream readable wakes its feeds under the store's
/// lock. In every order of a feed's steps (register, arm, read), of the two batches that
/// make its stream's batch readable (its own, then the other stream's before it in the log:
/// WakeOnReadable) and of another feed of the stream that comes and ends, a feed armed
/// before its read is woken if the read missed what is readable at the end (ArmFirst), and
/// the map holds the stream while the feed lasts and nothing once it ends.
#[test]
fn a_feed_armed_before_its_read_is_woken_in_every_order_of_the_steps_around_it() {
    use Step::*;
    let all = interleavings(&[
        &[Watch, Arm, Read],
        &[DurableA, DurableB],
        &[Other, OtherEnds],
    ]);
    assert_eq!(all.len(), 210);
    for steps in all {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        // the other stream's batch first in the log: the feed's is readable only once both are
        let (b, a) = (batch("b", 1, 0), batch("a", 1, 0));
        assert!(matches!(s.reserve(&b), Reserve::New));
        assert!(matches!(s.reserve(&a), Reserve::New));
        let (lb, la) = (write(&mut log, &b).0, write(&mut log, &a).0);
        let (mut feed, mut other, mut armed, mut read) = (None, None, None, None);
        for &step in &steps {
            match step {
                Watch => feed = Some(s.watch("a")),
                Arm => {
                    let n = feed.as_ref().unwrap().notify.clone().notified_owned();
                    let mut n = Box::pin(n);
                    n.as_mut().enable();
                    armed = Some(n);
                }
                Read => read = Some(readable(&s, "a")),
                DurableA => s.mark_durable(&a, la),
                DurableB => s.mark_durable(&b, lb),
                Other => other = Some(s.watch("a")),
                OtherEnds => drop(other.take()),
            }
        }
        let woken = (armed.as_mut().unwrap().as_mut())
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
            || !matches!(
                feed.as_mut().unwrap().live.try_recv(),
                Err(tokio::sync::broadcast::error::TryRecvError::Empty)
            );
        let now = readable(&s, "a");
        assert_eq!(now.0, 1, "{steps:?}");
        assert!(
            woken || read.as_ref() == Some(&now),
            "{steps:?}: read {read:?}, then {now:?}, and no wake-up"
        );
        assert_eq!(s.watched(), 1, "{steps:?}: the feed's stream");
        // and a new list of nodes wakes it whatever its stream holds
        let mut n = Box::pin(feed.as_ref().unwrap().notify.clone().notified_owned());
        n.as_mut().enable();
        s.wake_watchers();
        assert!(
            n.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
        drop(feed);
        assert_eq!(s.watched(), 0, "{steps:?}: an entry with no feed");
    }
}

/// Why: a feed parked on an idle stream must cost the node an entry, and a feed that
/// ended nothing: sessions are opened and closed by the million.
#[test]
fn a_stream_s_entry_goes_with_its_last_feed() {
    let dir = tempfile::tempdir().unwrap();
    let (_log, s) = open(&dir, false);
    assert_eq!(s.watched(), 0);
    let (a1, a2, b) = (s.watch("a"), s.watch("a"), s.watch("b"));
    assert_eq!(s.watched(), 2);
    drop(a1);
    assert_eq!(s.watched(), 2, "another feed of the stream waits");
    drop(a2);
    assert_eq!(s.watched(), 1);
    drop(b);
    assert_eq!(s.watched(), 0);
}

/// Why: a caught-up subscriber receives newly contiguous batches directly from `mark_durable`
/// via `Watch::live` without re-reading `Store`, while an out-of-order LSN completion falls
/// back to `Watch::notify`, and a slow subscriber that overflows the broadcast ring gets
/// `RecvError::Lagged` so it can catch up from `Store` without blocking ingest.
#[test]
fn a_watched_stream_receives_contiguous_batches_directly_via_live_multicast() {
    use tokio::sync::broadcast::error::TryRecvError;

    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let mut a1 = s.watch("a");
    let mut a2 = s.watch("a");
    let mut b_watch = s.watch("b");

    // 1. Contiguous write on "a": both subscribers on "a" receive it directly; "b" does not.
    let b0 = batch("a", 1, 0);
    assert!(matches!(s.reserve(&b0), Reserve::New));
    let (l0, _) = write(&mut log, &b0);
    s.mark_durable(&b0, l0);

    for w in [&mut a1, &mut a2] {
        let live = w.live.try_recv().expect("direct multicast batch");
        assert_eq!(live.log, b0.id.log);
        assert_eq!(live.first_seq, b0.id.first_seq);
        assert_eq!(live.end_seq, b0.end_seq());
        assert_eq!(live.bytes, b0.bytes);
    }
    assert!(matches!(b_watch.live.try_recv(), Err(TryRecvError::Empty)));

    // 2. Out-of-order LSN completion: "b" writes l1, "a" writes l2; "a" finishes first (behind
    // contiguous), then "b" finishes -> "b" gets direct multicast, "a" gets fallback notify.
    let bb = batch("b", 1, 0);
    let ba = batch("a", 1, 1);
    assert!(matches!(s.reserve(&bb), Reserve::New));
    assert!(matches!(s.reserve(&ba), Reserve::New));
    let (lb, _) = write(&mut log, &bb);
    let (la, _) = write(&mut log, &ba);

    let notified_a = a1.notify.notified();
    tokio::pin!(notified_a);
    notified_a.as_mut().enable();

    s.mark_durable(&ba, la);
    assert!(matches!(a1.live.try_recv(), Err(TryRecvError::Empty)));
    s.mark_durable(&bb, lb);

    let live_b = b_watch.live.try_recv().expect("b direct multicast");
    assert_eq!(live_b.bytes, bb.bytes);
    assert!(matches!(a1.live.try_recv(), Err(TryRecvError::Empty)));
    assert!(
        notified_a
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready(),
        "out-of-order contiguous advance must wake fallback notify"
    );

    // 3. Slow subscriber overflow: exceeding LIVE_BROADCAST_CAP yields Lagged on the slow
    // subscriber while the fast subscriber receives every batch directly.
    for seq in 2..(LIVE_BROADCAST_CAP as u64 + 7) {
        let bx = batch("a", 1, seq);
        assert!(matches!(s.reserve(&bx), Reserve::New));
        let (lx, _) = write(&mut log, &bx);
        s.mark_durable(&bx, lx);
        let got = a1
            .live
            .try_recv()
            .expect("fast subscriber receives every batch");
        assert_eq!(got.bytes, bx.bytes);
    }
    assert!(matches!(a2.live.try_recv(), Err(TryRecvError::Lagged(_))));
}

/// Why: a ring costs `LIVE_BROADCAST_CAP` slots, and only a feed of the stream alone takes from
/// it: a member of feeds of several streams holds none, and the last feed of it lets it go.
#[test]
fn a_ring_is_held_while_a_feed_of_the_stream_alone_is() {
    let dir = tempfile::tempdir().unwrap();
    let (_log, s) = open(&dir, false);
    let ring = |s: &Store| s.watchers.lock().get("a").map(|w| w.live.is_some());
    let mut many = s.watch_many();
    many.add("a");
    assert_eq!(ring(&s), Some(false));
    let a = s.watch("a");
    assert_eq!(ring(&s), Some(true));
    drop(a);
    assert_eq!(ring(&s), Some(false));
}
