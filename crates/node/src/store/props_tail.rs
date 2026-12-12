use super::model_release::{open, write};
use super::*;
use proptest::prelude::*;

const NAMES: [&str; 3] = ["a", "b", "c"];

#[derive(Clone, Debug)]
enum Op {
    /// the next batch of the stream's writer takes its place in the node's log, not durable yet
    Write(usize, usize),
    /// one of the batches written becomes durable
    Sync(prop::sample::Index),
    /// the stream's own retention takes all it holds
    Trim(usize),
    /// sealed segments' batches leave RAM: all, or a slice (a feed reads mid-absorb)
    Absorb,
    AbsorbSlice,
    /// absorbed, a checkpoint, then every stream that can leaves RAM
    Doze,
    /// the stream is deleted below its writers' next epoch
    Delete(usize),
    /// once all is durable: the oldest segments go (the node's floor), or a restart
    Drop,
    Reopen,
    /// each feed reads what it can, with this budget
    Read(usize),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            5 => (0..NAMES.len(), 0..2usize).prop_map(|(i, w)| Op::Write(i, w)),
            5 => any::<prop::sample::Index>().prop_map(Op::Sync),
            1 => (0..NAMES.len()).prop_map(Op::Trim),
            1 => Just(Op::Absorb),
            2 => Just(Op::AbsorbSlice),
            1 => Just(Op::Doze),
            1 => (0..NAMES.len()).prop_map(Op::Delete),
            1 => Just(Op::Drop),
            1 => Just(Op::Reopen),
            // (a budget of about a batch, or of a few, or of all)
            3 => prop_oneof![1..200usize, 200..3000usize].prop_map(Op::Read),
        ],
        1..60,
    )
}

/// Reads on from `pos` until a read gives nothing more, `max` at a time.
fn read_all(s: &Store, pos: &mut u64, stream: Option<&str>, max: usize) -> Vec<RawTailItem> {
    let mut out = vec![];
    loop {
        let (got, next) = s.tail_raw(*pos, stream, max).unwrap();
        let moved = next != *pos;
        *pos = next;
        if got.is_empty() && !moved {
            return out;
        }
        out.extend(got);
    }
}

/// Why: a feed of one stream behind the absorbed segments reads its own records' runs
/// there (`Store::tail_picks`), not every stream's index: at 50k streams with a feed each,
/// reading theirs was 100 events/s. Not those of a segment it has passed, nor of one an
/// absorb is in, past `cold_end` (its batches there are in RAM); and in one read it passes
/// over more than a read's 1,024 entries of other streams to its own.
#[test]
fn a_feed_of_one_stream_behind_the_absorbed_segments_reads_only_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, true);
    let mut seq = HashMap::new();
    let mut put = |log: &mut icecore_storage::Log, stream: &str| {
        let id = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let q = seq.entry(stream.to_string()).or_insert(0u64);
        let b = Batch::encode(&id, *q, &[(*q, &[7u8; 30][..])]).unwrap();
        let b = Batch::parse(b).unwrap();
        *q += 1;
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(log, &b).0;
        s.mark_durable(&b, lsn);
        lsn
    };
    let reads = |s: &Store| s.inner.lock().reads.get();
    let own = |got: Vec<RawTailItem>| got.into_iter().map(|x| x.1).collect::<Vec<_>>();
    put(&mut log, "a");
    let passed = log.reader().sealed().len();
    for _ in 0..1200 {
        put(&mut log, "z");
    }
    let a1 = put(&mut log, "a");
    while log.reader().sealed().last().unwrap().1 <= a1 {
        put(&mut log, "z");
    }
    s.absorb();
    // from past the segment of its first: one run read, its second's, in one read
    let from = log.reader().sealed()[passed].1;
    assert!(
        a1 - from > 1024,
        "more than a read's entries of others before it"
    );
    let n = reads(&s);
    let (got, _) = s.tail_raw(from, Some("a"), 1 << 20).unwrap();
    assert_eq!(own(got), vec![1]);
    assert_eq!(
        reads(&s) - n,
        1,
        "the runs of its own segments past where it is"
    );
    // an absorb under way: its segment's batches from `cold_end` on are in RAM
    // (two records a segment, sealed by the append that does not fit: it begins the next)
    let sealed = log.reader().sealed().len();
    while log.reader().sealed().len() == sealed {
        put(&mut log, "z");
    }
    put(&mut log, "z");
    let a2 = put(&mut log, "a");
    let seg = |log: &icecore_storage::Log| {
        let v = log.reader().sealed();
        v.into_iter().find(|&(b, e)| b <= a2 && a2 < e)
    };
    while seg(&log).is_none() {
        put(&mut log, "z");
    }
    let (base, end) = seg(&log).unwrap();
    assert_eq!(base, a2, "its third begins a segment");
    let before = s.inner.lock().order.range(..a2).count();
    s.absorb_some(before + 1);
    let at = s.absorbed_end();
    assert!(a2 < at && at < end, "mid-absorb");
    let n = reads(&s);
    let (got, _) = s.tail_raw(at, Some("a"), 1 << 20).unwrap();
    assert!(own(got).is_empty());
    assert_eq!(reads(&s) - n, 0, "no run of the segment an absorb is in");
}

/// Why: a feed far behind reads a segment its stream fills a read at a time. It read its
/// stream's whole run there for each read, under the store's lock: at 256 MiB segments of one
/// stream, each read of one slow follower held every append and every live feed of the node for
/// 50–170 ms. It reads the segment's own index from where it is, every batch in order.
#[test]
fn a_feed_far_behind_in_a_segment_its_stream_fills_reads_no_run_of_it() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let id = LogId {
        stream: "a".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let mut q = 0u64;
    while log.reader().sealed().is_empty() {
        let b = Batch::parse(Batch::encode(&id, q, &[(q, &[7u8; 30][..])]).unwrap()).unwrap();
        q += 1;
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b).0;
        s.mark_durable(&b, lsn);
    }
    s.absorb();
    assert!(q > 4 * 1024, "{q} batches: more than a few reads' worth");
    let n = s.inner.lock().reads.get();
    let mut pos = 0;
    let got = read_all(&s, &mut pos, Some("a"), 1000);
    assert_eq!(s.inner.lock().reads.get() - n, 0, "a run read");
    assert_eq!(
        got.into_iter().map(|x| x.1).collect::<Vec<_>>(),
        (0..q).collect::<Vec<_>>()
    );
}

/// Why: a feed whose next segment its stream fills reads its own batches before it, as from
/// any segment it holds few of: read as every stream's index from where it is, a read passed
/// over others' entries and none of its own.
#[test]
fn a_feed_reads_its_own_batches_before_a_segment_its_stream_fills() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let mut seq = HashMap::new();
    let mut put = |log: &mut icecore_storage::Log, stream: &str| {
        let id = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let q = seq.entry(stream.to_string()).or_insert(0u64);
        let b = Batch::encode(&id, *q, &[(*q, &[7u8; 30][..])]).unwrap();
        let b = Batch::parse(b).unwrap();
        *q += 1;
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(log, &b).0;
        s.mark_durable(&b, lsn);
        lsn
    };
    // more than a read's entries of others, its first, then a segment of its own
    for _ in 0..1100 {
        put(&mut log, "z");
    }
    let a0 = put(&mut log, "a");
    let sealed = log.reader().sealed().len();
    while log.reader().sealed().len() == sealed {
        put(&mut log, "z");
    }
    for _ in 0..40 {
        put(&mut log, "a");
    }
    put(&mut log, "z");
    let last = log.next_lsn();
    while log.reader().sealed().last().unwrap().1 < last {
        put(&mut log, "z");
    }
    s.absorb();
    let (got, next) = s.tail_raw(0, Some("a"), 1 << 20).unwrap();
    assert_eq!(got.into_iter().map(|x| x.1).collect::<Vec<_>>(), vec![0]);
    assert!(next > a0);
    let mut pos = next;
    let rest = read_all(&s, &mut pos, Some("a"), 1 << 20);
    assert_eq!(
        rest.into_iter().map(|x| x.1).collect::<Vec<_>>(),
        (1..41).collect::<Vec<_>>()
    );
}

/// Why: a live follower reads its stream's batches as they come, and is past them when
/// their segment is absorbed. Woken next, it read its stream's runs in every absorbed
/// segment ending past where it is, the one of the batch it already had included: an
/// index read from disk per stream and absorb, all of it below its position. At 50k
/// streams with two followers that was most of a node's follower CPU (`pread` under
/// `tail_picks`). A feed past all its stream's absorbed batches reads no run.
#[test]
fn a_feed_past_its_stream_s_absorbed_batches_reads_no_run_of_them() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, true);
    let mut seq = HashMap::new();
    let mut put = |log: &mut icecore_storage::Log, stream: &str| {
        let id = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let q = seq.entry(stream.to_string()).or_insert(0u64);
        let b = Batch::encode(&id, *q, &[(*q, &[7u8; 30][..])]).unwrap();
        let b = Batch::parse(b).unwrap();
        *q += 1;
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(log, &b).0;
        s.mark_durable(&b, lsn);
        lsn
    };
    let reads = |s: &Store| s.inner.lock().reads.get();
    // the follower has `a`'s batch, read while its segment was the active one
    let a0 = put(&mut log, "a");
    let mut pos = 0;
    let got = read_all(&s, &mut pos, Some("a"), 1 << 20);
    assert_eq!(got.len(), 1);
    assert!(pos > a0);
    // then that segment is sealed and absorbed, others' batches past it
    while log.reader().sealed().last().is_none_or(|x| x.1 <= pos) {
        put(&mut log, "z");
    }
    s.absorb();
    assert!(s.absorbed_end() > pos, "behind the absorbed segments");
    let n = reads(&s);
    let (got, next) = s.tail_raw(pos, Some("a"), 1 << 20).unwrap();
    assert!(got.is_empty());
    assert_eq!(reads(&s) - n, 0, "a run read below its position");
    assert!(next >= s.absorbed_end(), "and it passes over them");
    // its stream's next batch, absorbed too: that one it reads
    let a1 = put(&mut log, "a");
    while log.reader().sealed().last().unwrap().1 <= a1 {
        put(&mut log, "z");
    }
    s.absorb();
    let got = read_all(&s, &mut pos, Some("a"), 1 << 20);
    assert_eq!(got.into_iter().map(|x| x.1).collect::<Vec<_>>(), vec![1]);
    // and a feed at exactly that batch, its newest absorbed, reads it
    let (got, _) = s.tail_raw(a1, Some("a"), 1 << 20).unwrap();
    assert_eq!(got.len(), 1, "its newest absorbed batch, at its position");
}

/// Why: repair follows a peer's log a page at a time (`Store::inventory`) until it is at
/// the page's end. A page whose index does not read answered an empty page at `from`, as
/// if there were nothing: the peer asked again at once, and again, for as long as it did
/// not read. It is an error, which ends the peer's repair pass till the next.
#[test]
fn an_inventory_page_whose_index_does_not_read_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let b = super::model_release::batch("s", 1, 0);
    assert!(matches!(s.reserve(&b), Reserve::New));
    let lsn = write(&mut log, &b).0;
    s.mark_durable(&b, lsn);
    assert!(log.seal_active().unwrap());
    log.wait_index().unwrap();
    let idx = std::fs::read_dir(dir.path().join("log"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.to_string_lossy().ends_with(".idx"))
        .unwrap();
    std::fs::File::options()
        .write(true)
        .open(&idx)
        .unwrap()
        .set_len(0)
        .unwrap();
    assert!(
        s.inventory(0, 256, 256, |_, _| false).is_err(),
        "an empty page at its start"
    );
}

/// Why: a read by event time (`Store::read`) says what it covers, and a reader takes what
/// it does not hold to be in none of it. An index that does not read logged an error and
/// gave a partial list with the whole coverage: it is an error.
#[test]
fn a_read_whose_index_does_not_read_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let b = super::model_release::batch("s", 1, 0);
    assert!(matches!(s.reserve(&b), Reserve::New));
    let lsn = write(&mut log, &b).0;
    s.mark_durable(&b, lsn);
    assert!(log.seal_active().unwrap());
    log.wait_index().unwrap();
    s.absorb(); // (its entries out of RAM: a read walks the segment's index)
    assert_eq!(s.read("s", 0, 100).unwrap().0.len(), 1);
    let idx = std::fs::read_dir(dir.path().join("log"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.to_string_lossy().ends_with(".idx"))
        .unwrap();
    std::fs::File::options()
        .write(true)
        .open(&idx)
        .unwrap()
        .set_len(0)
        .unwrap();
    let read = s.read("s", 0, 100);
    assert!(read.is_err(), "{read:?}");
}

/// Why: an index read that gives nothing where the log is durable moves a page nowhere:
/// read again, it gives nothing again, and the page never ends. It is the same error.
#[test]
fn an_inventory_page_whose_index_reads_nothing_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (_log, s) = open(&dir, false);
    let b = super::model_release::batch("s", 1, 0);
    assert!(matches!(s.reserve(&b), Reserve::New));
    s.mark_durable(&b, 0); // (durable at lsn 0, which the log does not hold)
    assert_eq!(s.durable_len(), 1);
    assert!(s.inventory(0, 256, 256, |_, _| false).is_err());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Why: a live feed of one stream walks that stream's batches, not the node's log
    /// (`Store::tail_picks`), and steps over every LSN in between. It must deliver what a
    /// feed of every stream would of it, in the same order, though batches become durable
    /// in any order, retention forgets them, they leave RAM for absorbed segments (a slice
    /// at a time too), streams leave RAM and wake, are deleted, segments drop and the store
    /// restarts, with two writers a stream and whatever budget each read has.
    #[test]
    fn a_feed_of_one_stream_delivers_what_a_feed_of_all_does_of_it(ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, mut s) = open(&dir, true);
        let mut next = [[0u64; 2]; 3];
        let mut epoch = [1u64; 3];
        let mut written: Vec<(Batch, Lsn)> = vec![];
        let (mut pos, mut all_pos) = ([0u64; 3], 0u64);
        let (mut got, mut want) = (vec![vec![]; 3], vec![vec![]; 3]);
        for op in ops.into_iter().chain([Op::Read(1 << 20)]) {
            match op {
                Op::Write(i, w) => {
                    let id = LogId {
                        stream: NAMES[i].into(),
                        writer: ["w", "v"][w].into(),
                        epoch: epoch[i],
                    };
                    let seq = next[i][w];
                    let b = Batch::encode(&id, seq, &[(seq, &[7u8; 30][..])]).unwrap();
                    let b = Batch::parse(b).unwrap();
                    prop_assert!(matches!(s.reserve(&b), Reserve::New));
                    next[i][w] += 1;
                    let lsn = write(&mut log, &b).0;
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
                Op::Absorb => s.absorb(),
                Op::AbsorbSlice => s.absorb_some(1),
                Op::Doze => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                }
                Op::Drop if written.is_empty() => {
                    s.absorb();
                    let floor = log.retain(Some(0), None).unwrap();
                    s.trim(floor);
                }
                Op::Reopen if written.is_empty() => {
                    s.checkpoint().unwrap();
                    let db = s.db.share();
                    drop(s);
                    s = Store::open(log.reader(), db).unwrap();
                }
                Op::Drop | Op::Reopen => {}
                Op::Delete(i) => {
                    epoch[i] += 1;
                    s.set_floor(NAMES[i], epoch[i]);
                    next[i] = [0; 2];
                }
                Op::Read(max) => {
                    for (i, name) in NAMES.iter().enumerate() {
                        got[i].extend(read_all(&s, &mut pos[i], Some(name), max));
                    }
                    for item in read_all(&s, &mut all_pos, None, max) {
                        let i = NAMES.iter().position(|n| *n == item.0.stream).unwrap();
                        want[i].push(item);
                    }
                    // (a trim between two reads may leave the feed of all behind one of
                    // a stream: what it delivers of the stream is the same, from where each was)
                    for i in 0..3 {
                        let key = |x: &RawTailItem| (x.0.clone(), x.1, x.2);
                        let g: Vec<_> = got[i].iter().map(key).collect();
                        let w: Vec<_> = want[i].iter().map(key).collect();
                        prop_assert_eq!(g, w, "stream {}", NAMES[i]);
                    }
                }
            }
        }
    }
}
