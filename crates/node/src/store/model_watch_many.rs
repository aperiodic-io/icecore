use super::model_release::{batch, open, write};
use super::*;
use proptest::prelude::*;

const NAMES: [&str; 3] = ["a", "b", "c"];

#[derive(Clone, Debug)]
enum Op {
    /// the stream's next batch takes its place in the node's log, not durable yet
    Write(usize),
    /// one of the batches written becomes durable
    Sync(prop::sample::Index),
    /// the stream's own retention takes all it holds
    Trim(usize),
    /// the feed takes the stream in
    Add(usize),
    /// and lets it go
    Remove(usize),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            4 => (0..NAMES.len()).prop_map(Op::Write),
            5 => any::<prop::sample::Index>().prop_map(Op::Sync),
            1 => (0..NAMES.len()).prop_map(Op::Trim),
            2 => (0..NAMES.len()).prop_map(Op::Add),
            1 => (0..NAMES.len()).prop_map(Op::Remove),
        ],
        1..50,
    )
}

fn readable(s: &Store, stream: &str) -> (usize, Cursor) {
    let (batches, end) = s.read_cursor(stream, &Cursor::new(), 1 << 30).unwrap();
    (batches.len(), end)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Why: a feed of several streams sleeps on one wake-up for all of them, and
    /// reads only the members marked since it last looked: a member whose read would give
    /// more must be marked, as a feed of it alone would be woken (`model_watch`, and
    /// `MultiFeed`'s `NothingMissed` in `crates/models`); one just taken in is marked, so the
    /// feed reads it once (`wake_on_add`); and one let go is never marked, nor wakes it.
    #[test]
    fn a_feed_of_several_streams_is_marked_for_each_member_a_read_would_give_more_of(ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, s) = open(&dir, false);
        let mut next = [0u64; 3];
        let mut written: Vec<(Batch, Lsn)> = vec![];
        let mut feed = s.watch_many();
        let mut member = [false; 3];
        for op in ops {
            let before: Vec<_> = NAMES.iter().map(|n| readable(&s, n)).collect();
            // (what was marked before this step, taken: the feed has read it)
            feed.take_ready();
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
                Op::Sync(_) => {}
                Op::Trim(i) => {
                    s.trim_stream(NAMES[i], Some(0), None, 0);
                }
                Op::Add(i) => {
                    feed.add(NAMES[i]);
                    member[i] = true;
                }
                Op::Remove(i) => {
                    feed.remove(NAMES[i]);
                    member[i] = false;
                }
            }
            let ready = feed.take_ready();
            for (i, name) in NAMES.iter().enumerate() {
                let marked = ready.iter().any(|r| r == name);
                let more = readable(&s, name) != before[i];
                if !member[i] {
                    prop_assert!(!marked, "{name} is no member, and was marked");
                } else if more || matches!(op, Op::Add(j) if j == i) {
                    prop_assert!(marked, "{name}: {:?} then {:?}, not marked", before[i], readable(&s, name));
                }
            }
            // and the wake-up is a permit while anything is marked
            if !ready.is_empty() {
                let woken = std::pin::pin!(feed.notify().notified());
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                prop_assert!(std::future::Future::poll(woken, &mut cx).is_ready());
            }
        }
        drop(feed);
        prop_assert_eq!(s.watched(), 0, "the feed's entries go with it");
    }
}
