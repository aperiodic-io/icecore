use super::*;
use crate::proto::{batch_ident, encode_log_key};
use icecore_storage::record::Meta;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Op {
    /// a batch of the log with this epoch, at this sequence
    Reserve(u64, u64),
    Durable(prop::sample::Index),
    Release,
    /// absorbed, a checkpoint, then every stream that can leaves RAM
    Doze,
    /// a crash and a restart: the checkpoint, then the log past it. `true`: a reserved
    /// batch had reached the log, and was not marked durable yet
    Crash(bool),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            5 => (1u64..3, 0u64..4).prop_map(|(e, q)| Op::Reserve(e, q)),
            5 => any::<prop::sample::Index>().prop_map(Op::Durable),
            3 => Just(Op::Release),
            2 => Just(Op::Doze),
            1 => any::<bool>().prop_map(Op::Crash),
        ],
        1..40,
    )
}

pub(super) fn batch(stream: &str, epoch: u64, seq: u64) -> Batch {
    let log = LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch,
    };
    Batch::parse(Batch::encode(&log, seq, &[(seq, &[7u8; 30][..])]).unwrap()).unwrap()
}

pub(super) fn write(log: &mut icecore_storage::Log, b: &Batch) -> (Lsn, Meta) {
    let m = Meta {
        key: encode_log_key(&b.id.log),
        first_seq: b.id.first_seq,
        count: b.count,
        tag: batch_ident(&b.bytes),
        time_ms: log.next_lsn(),
        accept_ms: log.next_lsn(),
    };
    (log.append(&[(m.clone(), &b.bytes[..])]).unwrap(), m)
}

pub(super) fn log_it(log: &mut icecore_storage::Log, s: &Store, b: &Batch) -> (Lsn, Meta) {
    let (lsn, m) = write(log, b);
    s.mark_durable(b, lsn);
    (lsn, m)
}

pub(super) fn open(dir: &tempfile::TempDir, small: bool) -> (icecore_storage::Log, Store) {
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    c.segment_size = if small { 4096 + 400 } else { 1 << 20 };
    c.spares = 0;
    let log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    (log, s)
}

/// Why: a node gives a stream up on the word of the nodes that vouched for what it held
/// when it asked. A batch it took since was vouched for by no one, and a write in flight
/// would complete into a stream that is gone: in both cases nothing may be given up
/// (the Placement model in crates/models/src/mesh_b.rs, Recompare and Quiesce).
#[test]
fn a_stream_is_given_up_only_as_it_was_found_and_with_no_write_of_it_in_flight() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    assert_eq!(s.held("s"), None, "nothing is known of it");
    assert!(!s.release("s", (0, 0)));
    for seq in 0..2 {
        assert!(matches!(s.reserve(&batch("s", 1, seq)), Reserve::New));
        log_it(&mut log, &s, &batch("s", 1, seq));
    }
    let size = batch("s", 1, 0).bytes.len() as u64;
    let found = s.held("s").unwrap();
    assert_eq!(found, (2, 2 * size));
    // a batch taken since
    assert!(matches!(s.reserve(&batch("s", 1, 2)), Reserve::New));
    assert_eq!(s.held("s"), None, "a write in flight");
    assert!(!s.release("s", found), "with a write in flight");
    log_it(&mut log, &s, &batch("s", 1, 2));
    assert!(!s.release("s", found), "not what was found");
    assert_eq!(s.held("s"), Some((3, 3 * size)));
    // fewer bytes for as many batches is not what was found either
    assert!(!s.release("s", (3, 3 * size - 1)));
    assert!(s.release("s", (3, 3 * size)));
    assert_eq!(s.held("s"), Some((0, 0)));
    assert!(
        s.release("s", (0, 0)),
        "nothing left of it is given up again"
    );
}

/// Why: a stream out of RAM is given up by reading its summary first. If that read
/// fails nothing is known of the stream, and nothing of it may be given up: its nodes
/// vouched for what the caller found, which the store cannot compare with.
#[test]
fn a_stream_whose_summary_does_not_read_is_not_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, true);
    for (stream, seq) in (0..12)
        .map(|q| ("s", q))
        .chain((0..8).map(|q| ("filler", q)))
    {
        let b = batch(stream, 1, seq);
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(&mut log, &s, &b);
    }
    s.absorb();
    s.checkpoint().unwrap();
    s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(!s.streams_in_ram().contains(&"s".to_string()), "out of RAM");
    let found = s.held("s").unwrap();
    assert_eq!(found.0, 12);
    s.evict(
        Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    s.db.set_failpoint(Some("summary:read"));
    assert!(!s.release("s", found));
    s.db.set_failpoint(None);
    assert_eq!(s.held("s"), Some(found));
    assert!(s.release("s", found));
    assert_eq!(s.tail(0, Some("s"), 1 << 20).unwrap().0.len(), 0);
}

/// Why: what a node gave up must stay given up in every place its records are still read
/// from: the cleaner must not copy them forward, a node handing off again must not list
/// them, and a delete of the stream must still hold, since the stream may come back.
#[test]
fn what_was_given_up_is_not_copied_or_listed_and_a_delete_of_it_still_holds() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let mut at = vec![];
    for (epoch, seq) in [(1, 0), (2, 0), (2, 1)] {
        let b = batch("s", epoch, seq);
        assert!(matches!(s.reserve(&b), Reserve::New));
        at.push(log_it(&mut log, &s, &b));
    }
    assert_eq!(s.set_floor("s", 2), 1);
    let l2 = batch("s", 2, 0).id.log;
    let ident = |seq| batch("s", 2, seq).ident();
    assert_eq!(
        s.ids(&l2, 0, 10),
        Ok(vec![(0, 1, ident(0)), (1, 1, ident(1))])
    );
    assert_eq!(
        s.ids(&l2, 1, 10),
        Ok(vec![(1, 1, ident(1))]),
        "from a sequence"
    );
    assert_eq!(
        s.ids(&l2, 0, 1),
        Ok(vec![(0, 1, ident(0))]),
        "at most so many"
    );
    assert_eq!(
        s.ids(&batch("s", 9, 0).id.log, 0, 10),
        Ok(vec![]),
        "an unknown log"
    );
    assert!(s.release("s", s.held("s").unwrap()));
    assert!(at.iter().all(|(lsn, m)| !s.retains(*lsn, m)));
    assert_eq!(s.ids(&l2, 0, 10), Ok(vec![]));
    assert_eq!(s.floor("s"), 2, "the delete still holds");
    assert!(matches!(s.reserve(&batch("s", 1, 0)), Reserve::Expired));
    // and the batches are taken again, whole: frontiers from nothing
    for f in s.frontiers(Some("s")) {
        assert_eq!((f.contiguous, f.high), (0, 0), "{f:?}");
    }
    let b = batch("s", 2, 0);
    assert!(matches!(s.reserve(&b), Reserve::New));
    let again = log_it(&mut log, &s, &b);
    assert!(s.retains(again.0, &again.1), "the copy taken since");
    assert!(!s.retains(at[1].0, &at[1].1), "not the one given up");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Why: a stream given up must be gone as if the node had never held it: nothing of
    /// it served by identity, by the feed, by a read or to the cleaner, in RAM, in
    /// absorbed segments and out of RAM; its batches taken again afterwards, whole. A
    /// crash before the next checkpoint may bring back what the checkpoint held (the node
    /// then hands it off again), and never half of it.
    #[test]
    fn a_stream_given_up_is_gone_and_is_taken_again_whole(small: bool, ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, mut s) = open(&dir, small);
        // another stream, never given up
        let other = batch("t", 1, 0);
        prop_assert!(matches!(s.reserve(&other), Reserve::New));
        log_it(&mut log_, &s, &other);
        // the reference: (epoch, seq) -> durable; what a restart finds: the durable ones
        // at the last checkpoint, and those logged since
        let mut held: BTreeMap<(u64, u64), bool> = BTreeMap::new();
        let mut pending = Vec::<Batch>::new();
        let mut at_checkpoint: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut since: BTreeSet<(u64, u64)> = BTreeSet::new();
        // the node knows of the stream once it was handed a batch of it (now, at the
        // last checkpoint)
        let mut known = (false, false);
        let size = batch("s", 1, 0).bytes.len() as u64;
        for op in ops {
            match op {
                Op::Reserve(epoch, seq) => {
                    let b = batch("s", epoch, seq);
                    let want = if held.contains_key(&(epoch, seq)) { "dup" } else { "new" };
                    let got = match s.reserve(&b) {
                        Reserve::New => "new",
                        Reserve::Duplicate(_) => "dup",
                        _ => "other",
                    };
                    prop_assert_eq!(got, want, "epoch {} seq {}", epoch, seq);
                    known.0 = true;
                    if want == "new" {
                        held.insert((epoch, seq), false);
                        pending.push(b);
                    }
                }
                Op::Durable(i) if !pending.is_empty() => {
                    let b = pending.remove(i.index(pending.len()));
                    log_it(&mut log_, &s, &b);
                    let k = (b.id.log.epoch, b.id.first_seq);
                    held.insert(k, true);
                    since.insert(k);
                }
                Op::Release => {
                    let n = held.len() as u64;
                    // (a write in flight, or a stream it was never handed: nothing is
                    // found, and nothing is given up)
                    let whole = known.0 && pending.is_empty();
                    let found = s.held("s");
                    prop_assert_eq!(found, whole.then_some((n, n * size)));
                    let gave = s.release("s", found.unwrap_or((n, n * size)));
                    prop_assert_eq!(gave, whole);
                    if gave {
                        held.clear();
                        for f in s.frontiers(Some("s")) {
                            prop_assert_eq!((f.contiguous, f.high), (0, 0), "{:?}", f);
                        }
                    }
                }
                Op::Doze => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                    at_checkpoint = held.iter().filter(|x| *x.1).map(|x| *x.0).collect();
                    since.clear();
                    known.1 = known.0;
                }
                Op::Crash(logged) => {
                    if let Some(b) = pending.first().filter(|_| logged) {
                        write(&mut log_, b);
                        since.insert((b.id.log.epoch, b.id.first_seq));
                    }
                    let db = s.db.share();
                    drop(s);
                    s = Store::open(log_.reader(), db).unwrap();
                    pending.clear();
                    // what the checkpoint held, and the records logged since: a release
                    // after the checkpoint is undone, whole
                    held = at_checkpoint.union(&since).map(|k| (*k, true)).collect();
                    known.0 = known.1 || !since.is_empty();
                }
                _ => {}
            }
            let durable: Vec<(u64, u64)> = held.iter().filter(|x| *x.1).map(|x| *x.0).collect();
            for epoch in 1..3 {
                for seq in 0..4 {
                    let id = batch("s", epoch, seq).id;
                    prop_assert_eq!(s.get(&id).is_some(), durable.contains(&(epoch, seq)), "{:?}", id);
                }
                let log = batch("s", epoch, 0).id.log;
                let listed: Vec<(u64, u64)> = (s.ids(&log, 0, 100).unwrap().iter())
                    .map(|x| (epoch, x.0))
                    .collect();
                let want: Vec<(u64, u64)> = (durable.iter().filter(|k| k.0 == epoch).copied()).collect();
                prop_assert_eq!(listed, want, "the log's batches");
            }
            let mut fed: Vec<(u64, u64)> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
                .map(|b| (b.id.log.epoch, b.id.first_seq))
                .collect();
            fed.sort_unstable();
            prop_assert_eq!(&fed, &durable, "the feed");
            prop_assert_eq!(s.read("s", 0, 1000).unwrap().0.len(), durable.len(), "the event-time read");
            prop_assert_eq!(s.stream_bytes("s"), size * durable.len() as u64);
            prop_assert_eq!(s.totals().0, durable.len() as u64 + 1);
            prop_assert!(s.get(&other.id).is_some(), "another stream's");
        }
    }
}
