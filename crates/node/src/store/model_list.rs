use super::model_release::{batch, log_it, open};
use super::*;
use proptest::prelude::*;

const NAMES: [&str; 6] = ["a", "a/1", "a/2", "ab", "b/1", "__own"];

#[derive(Clone, Debug)]
enum Op {
    /// the next batch of the stream's writer log with this epoch
    Write(usize, u64),
    /// the stream is deleted below an epoch above every one it holds
    Delete(usize),
    /// absorbed, a checkpoint, then every stream that can leaves RAM
    Doze,
    /// the same, then a crash and a restart
    Crash,
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            6 => (0..NAMES.len(), 1u64..4).prop_map(|(i, e)| Op::Write(i, e)),
            2 => (0..NAMES.len()).prop_map(Op::Delete),
            2 => Just(Op::Doze),
            1 => Just(Op::Crash),
        ],
        1..40,
    )
}

/// Every page of the list from its start, each of at most `limit` names.
fn pages(s: &Store, prefix: &str, limit: usize) -> Result<Vec<String>, TestCaseError> {
    let (mut all, mut after) = (Vec::<String>::new(), String::new());
    loop {
        let (names, more) = s.streams(prefix, &after, limit, |_| None, 0).unwrap();
        prop_assert!(
            names.len() <= limit,
            "{} names for a limit of {}",
            names.len(),
            limit
        );
        prop_assert!(
            !more || names.len() == limit,
            "more after a page that is not full"
        );
        prop_assert!(
            all.is_empty() || !names.is_empty(),
            "more, and then nothing"
        );
        after = names.last().cloned().unwrap_or(after);
        all.extend(names);
        if !more {
            return Ok(all);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Why: a tenant's list of its sessions is what it deletes, exports and bills by. It
    /// must name every stream that holds something and no other (not a deleted one, not
    /// another prefix's, not the node's own), once and in order, however the names are
    /// paged and wherever each stream is: in RAM, in absorbed segments, or only a summary
    /// on disk, across a restart.
    #[test]
    fn a_list_names_exactly_the_streams_that_hold_something(small: bool, ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, mut s) = open(&dir, small);
        // the reference: per stream, the batches of each epoch not deleted
        let mut held: BTreeMap<&str, BTreeMap<u64, u64>> = BTreeMap::new();
        for op in ops {
            match op {
                Op::Write(i, epoch) => {
                    let logs = held.entry(NAMES[i]).or_default();
                    let b = batch(NAMES[i], epoch, logs.get(&epoch).copied().unwrap_or(0));
                    if matches!(s.reserve(&b), Reserve::New) {
                        log_it(&mut log_, &s, &b);
                        *logs.entry(epoch).or_default() += 1;
                    }
                }
                Op::Delete(i) => {
                    let logs = held.entry(NAMES[i]).or_default();
                    if let Some(top) = logs.keys().next_back().copied() {
                        s.set_floor(NAMES[i], top + 1);
                        logs.clear();
                    }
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
            }
            for prefix in ["", "a", "a/", "a/1", "b", "__", "c"] {
                let want: Vec<String> = (held.iter())
                    .filter(|(n, logs)| n.starts_with(prefix) && !logs.is_empty())
                    .filter(|(n, _)| prefix.starts_with("__") || !n.starts_with("__"))
                    .map(|(n, _)| n.to_string())
                    .collect();
                for limit in 1..4 {
                    prop_assert_eq!(pages(&s, prefix, limit)?, want.clone(), "prefix {:?}, {} a page", prefix, limit);
                }
            }
            // with an age limit: a stream out of RAM whose every batch is past it is
            // passed over by its summary (one in RAM is the caller's to trim first), and
            // none is while the limit is not reached; nothing is loaded for either
            let (ram, loads) = (s.streams_in_ram(), s.hot_stats().loads);
            let want = |keep: &dyn Fn(&str) -> bool| -> Vec<String> {
                (held.iter())
                    .filter(|(n, logs)| !logs.is_empty() && !n.starts_with("__") && keep(n))
                    .map(|(n, _)| n.to_string())
                    .collect()
            };
            let past = s.streams("", "", 100, |_| Some(0), u64::MAX).unwrap().0;
            prop_assert_eq!(past, want(&|n| ram.iter().any(|r| r == n)));
            let within = s.streams("", "", 100, |_| Some(u64::MAX), u64::MAX).unwrap().0;
            prop_assert_eq!(within, want(&|_| true));
            prop_assert_eq!(s.hot_stats().loads, loads);
        }
    }
}

/// Why: a tenant pages through its sessions, most of them only summaries on disk. A page
/// must read the summaries up to the one after its last name, and stop at the end of the
/// prefix: reading on would make every page cost every stream's summary, and listing a
/// tenant's sessions cost the square of their number.
#[test]
fn a_page_of_the_list_reads_the_summaries_it_names_and_no_more() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log_, s) = open(&dir, true);
    // (the last few seal the segments of those before: what stays in RAM is theirs)
    let last = (0..4).map(|i| format!("z/{i}"));
    for n in (0..10)
        .flat_map(|i| [format!("a/{i}"), format!("b/{i}")])
        .chain(last)
    {
        let b = batch(&n, 1, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(&mut log_, &s, &b);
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
    let ram = s.streams_in_ram();
    assert!(ram.iter().all(|n| n.starts_with("z/")), "{ram:?}");
    let page = |limit| {
        let before = s.db.reads();
        let (names, _) = s.streams("a/", "", limit, |_| None, 0).unwrap();
        (names.len(), s.db.reads() - before)
    };
    // the prefix's own name, then a/0 to a/2: the third says there are more
    assert_eq!(page(2), (2, 4));
    // the prefix's own name, its ten, and b/0, which ends the prefix
    assert_eq!(page(100), (10, 12));
}

/// Why: a list that cannot read a summary must say so. Leaving the stream out would
/// tell a tenant that a session it stored is not there.
#[test]
fn a_list_that_cannot_read_the_summaries_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log_, s) = open(&dir, true);
    let b = batch("a/1", 1, 0);
    assert!(matches!(s.reserve(&b), Reserve::New));
    log_it(&mut log_, &s, &b);
    s.db.set_failpoint(Some("summary:read"));
    assert!(s.streams("a/", "", 10, |_| None, 0).is_err());
    s.db.set_failpoint(None);
    assert_eq!(
        s.streams("a/", "", 10, |_| None, 0).unwrap(),
        (vec!["a/1".to_string()], false)
    );
}
