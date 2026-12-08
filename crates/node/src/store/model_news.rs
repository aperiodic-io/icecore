use super::model_release::{batch, log_it, open, write};
use super::*;
use proptest::prelude::*;
use std::sync::atomic::Ordering::Relaxed;

const S: &str = "s";

/// A live feed's wake (`Node::cursor_feed`): the logs with news, their batches, and the
/// cursor past them.
fn wake(s: &Store, cursor: &mut Cursor, news: &mut News, max: usize) -> Vec<bytes::Bytes> {
    let logs = s.news(S, cursor, news);
    let (bytes, moved) = s
        .read_logs(S, cursor, max, Some(&logs), &|_| u64::MAX)
        .unwrap();
    cursor.extend(moved);
    bytes
}

/// Why: a live feed reads its stream again whenever it is woken, and every producer start
/// is a new writer log, so a stream reaches thousands. A wake that looked at every log
/// cost a feed woken per batch O(starts) a batch, and the nodes' reads starved their
/// appends (`tests/sdk_model.rs`: 68 ms a batch after 4,000 starts). A wake looks at the
/// logs with news since the feed's last one and those it was behind in then.
#[test]
fn a_wake_looks_at_the_logs_with_news_however_many_the_stream_has() {
    for n in [8u64, 256] {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        let mut add = |epoch, seq| {
            let b = batch(S, epoch, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(&mut log, &s, &b);
        };
        for epoch in 1..=n {
            add(epoch, 0);
        }
        let (mut cursor, mut news) = (Cursor::new(), News::default());
        let viewed = || s.viewed.load(Relaxed);
        assert_eq!(wake(&s, &mut cursor, &mut news, 1 << 20).len(), n as usize);
        let v = viewed();
        assert!(wake(&s, &mut cursor, &mut news, 1 << 20).is_empty());
        assert_eq!(viewed() - v, 0, "an idle wake, of {n} logs");
        add(n / 2, 1);
        let v = viewed();
        assert_eq!(wake(&s, &mut cursor, &mut news, 1 << 20).len(), 1);
        assert_eq!(viewed() - v, 1, "a wake after one batch, of {n} logs");
        // (a read by event time still reads every log: one event a batch)
        let (events, _) = s.read(S, 0, 1 << 20).unwrap();
        assert_eq!(events.len() as u64, n + 1, "the event read of {n} logs");
    }
}

#[derive(Clone, Debug)]
enum Op {
    /// a batch of a log (3: another stream's) takes its place in the node's log, at any
    /// sequence it has not had (late ones: a repair)
    Write(usize, prop::sample::Index),
    /// one of the batches written becomes durable
    Sync(prop::sample::Index),
    /// the stream's retention keeps this many bytes
    Trim(u64),
    Absorb,
    /// the stream leaves RAM
    Doze,
    /// the feed wakes, and a reader of every log reads from the same place
    Read,
    /// a restore says the log begins at this sequence (`start_at`)
    StartAt(usize, u64),
    /// the feed ends, and its reader opens another from its place
    Open,
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            5 => (0..4usize, any::<prop::sample::Index>()).prop_map(|(l, i)| Op::Write(l, i)),
            6 => any::<prop::sample::Index>().prop_map(Op::Sync),
            1 => (0..300u64).prop_map(Op::Trim),
            1 => Just(Op::Absorb),
            1 => Just(Op::Doze),
            4 => Just(Op::Read),
            1 => (0..3usize, 1..7u64).prop_map(|(l, k)| Op::StartAt(l, k)),
            1 => Just(Op::Open),
        ],
        1..80,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Why: a feed's wake reads only the logs with news since its last (`Store::news`),
    /// and must read what a read of every log does, or a reader misses a batch or waits
    /// with one to read (crates/models/src/livefeed.rs, CursorNews). After every step a feed's wake, of
    /// two batches at most (a log left behind), and a cursor read of every log from the
    /// same place agree. Between wakes anything goes: batches late and out of order,
    /// retention, the stream out of RAM and back, a restore that says where a log begins.
    #[test]
    fn a_wake_reads_what_a_read_of_every_log_does(ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, s) = open(&dir, true);
        let max = 2 * batch(S, 1, 0).bytes.len();
        let (mut feed, mut reference) = (Cursor::new(), Cursor::new());
        let mut news = News::default();
        let mut written: Vec<(Batch, Lsn)> = vec![];
        let mut had: BTreeSet<(usize, u64)> = BTreeSet::new();
        for op in ops {
            match op.clone() {
                Op::Write(l, i) => {
                    let free: Vec<u64> = (0..5).filter(|q| !had.contains(&(l, *q))).collect();
                    if !free.is_empty() {
                        let seq = free[i.index(free.len())];
                        let b = match l {
                            3 => batch("x", 1, seq),
                            _ => batch(S, l as u64 + 1, seq),
                        };
                        if matches!(s.reserve(&b), Reserve::New) {
                            had.insert((l, seq));
                            let lsn = write(&mut log_, &b).0;
                            written.push((b, lsn));
                        }
                    }
                }
                Op::Sync(i) if !written.is_empty() => {
                    let (b, lsn) = written.remove(i.index(written.len()));
                    s.mark_durable(&b, lsn);
                }
                Op::Sync(_) => {}
                Op::Trim(bytes) => _ = s.trim_stream(S, Some(bytes), None, 0),
                Op::Absorb => s.absorb(),
                Op::Doze => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                }
                Op::Read => {}
                Op::StartAt(l, k) => _ = s.start_at(&batch(S, l as u64 + 1, 0).id.log, k),
                Op::Open => news = News::default(),
            }
            if !matches!(op, Op::Read) {
                continue;
            }
            let logs = s.news(S, &feed, &mut news);
            let (got, moved) = s.read_logs(S, &feed, max, Some(&logs), &|_| u64::MAX).unwrap();
            feed.extend(moved);
            let (want, next) = s.read_cursor(S, &reference, max).unwrap();
            reference = next;
            prop_assert_eq!(got, want);
            prop_assert_eq!(&feed, &reference);
        }
    }
}
