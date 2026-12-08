use super::model_release::{batch, log_it, open};
use super::*;
use proptest::prelude::*;

const NAMES: [&str; 5] = ["a/1", "a/2", "a/3", "ab", "b/1"];

#[derive(Clone, Debug)]
enum Op {
    /// the stream's next dozen batches
    Write(usize),
    /// the stream's own retention takes all it holds
    Trim(usize),
    /// absorbed, a checkpoint, then every stream that can leaves RAM
    Doze,
    /// the same, then a crash and a restart
    Crash,
    /// the node's retention drops every sealed segment
    Drop,
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            8 => (0..NAMES.len()).prop_map(Op::Write),
            1 => (0..NAMES.len()).prop_map(Op::Trim),
            2 => Just(Op::Doze),
            1 => Just(Op::Crash),
            1 => Just(Op::Drop),
        ],
        1..60,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Why: a tenant is billed for what it stores, sampled on every node. The sample must
    /// be what the prefix's streams hold, wherever each is (in RAM, in absorbed segments,
    /// only a summary on disk), less what retention dropped while a stream was out of
    /// RAM, and it must not load a stream to learn it: a tenant's idle sessions are most
    /// of what it stores. And a stream of which retention dropped everything holds
    /// nothing: it is not listed either.
    #[test]
    fn a_prefix_stores_what_its_streams_hold_wherever_they_are(small: bool, ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, mut s) = open(&dir, small);
        let mut next = [0u64; NAMES.len()];
        for op in ops {
            match op {
                // (a dozen batches: with small segments, most writes seal one)
                Op::Write(i) => {
                    for _ in 0..12 {
                        let b = batch(NAMES[i], 1, next[i]);
                        prop_assert!(matches!(s.reserve(&b), Reserve::New));
                        log_it(&mut log_, &s, &b);
                        next[i] += 1;
                    }
                }
                Op::Trim(i) => {
                    s.trim_stream(NAMES[i], Some(0), None, 0);
                }
                Op::Doze | Op::Crash => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                    if matches!(op, Op::Crash) {
                        let db = s.db.share();
                        drop(s);
                        s = Store::open(log_.reader(), db).unwrap();
                    }
                }
                Op::Drop => {
                    if let Some(last) = log_.segments().0.last() {
                        let floor = log_.drop_until(last.end).unwrap();
                        s.trim(floor);
                    }
                }
            }
            // (a prefix may itself be a stream's name)
            const PREFIXES: [&str; 7] = ["a/", "a", "a/1", "ab", "b/", "c/", ""];
            let in_ram = s.streams_in_ram();
            let got = PREFIXES.map(|p| (s.stored(p, |_| None, 0).unwrap(), s.streams(p, "", 100, |_| None, 0).unwrap().0, s.stored(p, |_| Some(0), u64::MAX).unwrap()));
            prop_assert_eq!(&s.streams_in_ram(), &in_ram, "a stream was loaded");
            // (the reference loads each stream: asked last)
            for (prefix, (stored, listed, aged)) in PREFIXES.iter().zip(got) {
                let held: Vec<(String, u64)> = (NAMES.iter())
                    .filter(|n| n.starts_with(prefix))
                    .map(|n| (n.to_string(), s.stream_bytes(n)))
                    .filter(|(_, bytes)| *bytes > 0)
                    .collect();
                let want = (held.len() as u64, held.iter().map(|h| h.1).sum::<u64>());
                prop_assert_eq!(stored, want, "prefix {:?}", prefix);
                // past an age limit, a stream out of RAM counts nothing (one in RAM is
                // the passes' to trim)
                let young = held.iter().filter(|h| in_ram.contains(&h.0));
                let want = (young.clone().count() as u64, young.map(|h| h.1).sum::<u64>());
                prop_assert_eq!(aged, want, "prefix {:?}, past the age limit", prefix);
                let names: Vec<String> = held.into_iter().map(|h| h.0).collect();
                prop_assert_eq!(listed, names, "prefix {:?}", prefix);
            }
        }
    }
}

/// Why: the node's retention drops whole segments without loading the streams that have
/// batches in them, so the summary of a stream out of RAM still counts what was dropped,
/// until something loads it. A sample that believed the summary would bill a tenant for
/// bytes the node no longer holds, and the list would name a session that is gone.
#[test]
fn what_retention_dropped_under_a_stream_out_of_ram_is_not_counted_or_listed() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log_, s) = open(&dir, true);
    for (name, n) in [("a/1", 60), ("a/2", 60), ("b/1", 60)] {
        for seq in 0..n {
            let b = batch(name, 1, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(&mut log_, &s, &b);
        }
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
    assert!(!s.streams_in_ram().contains(&"a/1".to_string()));
    let before = s.stored("a/", |_| None, 0).unwrap();
    assert_eq!(before.0, 2);
    // every sealed segment goes: all of a/1, and some of a/2
    let sealed = log_.segments().0;
    let floor = log_.drop_until(sealed.last().unwrap().end).unwrap();
    s.trim(floor);
    assert!(!s.streams_in_ram().contains(&"a/1".to_string()));
    let (after, listed) = (
        s.stored("a/", |_| None, 0).unwrap(),
        s.streams("a/", "", 10, |_| None, 0).unwrap().0,
    );
    assert!(after.1 < before.1, "{before:?} then {after:?}");
    let held: Vec<(String, u64)> = ["a/1", "a/2"]
        .iter()
        .map(|n| (n.to_string(), s.stream_bytes(n)))
        .filter(|h| h.1 > 0)
        .collect();
    assert_eq!(after, (held.len() as u64, held.iter().map(|h| h.1).sum()));
    assert_eq!(listed, held.into_iter().map(|h| h.0).collect::<Vec<_>>());
}

/// Why: a sample that cannot read a summary must fail: a total without that stream would
/// be a bill for less than is stored, and would look like any other.
#[test]
fn a_sample_that_cannot_read_the_summaries_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log_, s) = open(&dir, true);
    let b = batch("a/1", 1, 0);
    assert!(matches!(s.reserve(&b), Reserve::New));
    log_it(&mut log_, &s, &b);
    s.db.set_failpoint(Some("summary:read"));
    assert!(s.stored("a/", |_| None, 0).is_err());
    s.db.set_failpoint(None);
    assert_eq!(
        s.stored("a/", |_| None, 0).unwrap(),
        (1, s.stream_bytes("a/1"))
    );
}
