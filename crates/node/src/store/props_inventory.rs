use super::model_release::{batch, open, write};
use super::*;
use proptest::prelude::*;

/// Why: a page leaves out a log the asker holds only up to what the page's records reach
/// (RepairSkip's `skip_by_page`): `skip` is asked with each record's end, one past its last
/// sequence, and a record it says the asker lacks names the log.
#[test]
fn a_page_asks_skip_with_each_record_s_end_and_names_a_log_one_record_of_it_lacks() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    for (x, seq) in [("a", 0), ("a", 1), ("b", 0)] {
        let b = batch(x, 1, seq);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b).0;
        s.mark_durable(&b, lsn);
    }
    let asked = std::sync::Mutex::new(vec![]);
    let all = s.inventory(0, 16, 16, |l, end| {
        asked.lock().unwrap().push((l.stream.clone(), end));
        true
    });
    assert!(all.unwrap().2.is_empty(), "every record held");
    let want = [
        ("a".to_string(), 1),
        ("a".to_string(), 2),
        ("b".to_string(), 1),
    ];
    assert_eq!(asked.into_inner().unwrap(), want);
    let (_, _, named) = s.inventory(0, 16, 16, |_, end| end <= 1).unwrap();
    let named: Vec<&str> = named.iter().map(|f| f.log.stream.as_str()).collect();
    assert_eq!(named, ["a"], "a's second record lacks");
}

proptest! {
    /// Why: a stream's frontiers are asked once a log by the archive's pass (and by packs,
    /// a delete, repair's lacks), and answering one stream by walking every log under the
    /// store's lock made a pass over 50k quiet streams quadratic, and held appends behind
    /// it (results/archive-packing.md). One stream's frontiers are its own logs', the same
    /// as every stream's filtered to it.
    #[test]
    fn one_stream_s_frontiers_are_every_stream_s_filtered_to_it(
        ops in prop::collection::vec((0usize..6, 0usize..4, 1u64..3, 0u64..3), 1..32),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        let streams = ["a", "b", "c", "ab"];
        let all_out = Dormancy { idle_ms: 0, budget: 0 };
        for (op, st, epoch, seq) in ops {
            match op {
                // (streams checkpointed and put out of RAM: dormant, from their summaries)
                0 => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(all_out, 0);
                }
                // (one woken again by asking it)
                1 => drop(s.frontiers(Some(streams[st]))),
                _ => {
                    let b = batch(streams[st], epoch, seq);
                    if matches!(s.reserve(&b), Reserve::New) {
                        let lsn = write(&mut log, &b).0;
                        s.mark_durable(&b, lsn);
                    }
                }
            }
            // asked of one stream first, then of all (one asked wakes it; all reads the
            // dormant ones' summaries), and of all first, then of one
            let one = s.frontiers(Some(streams[st]));
            let all = s.frontiers(None);
            for st in streams {
                let want: Vec<Frontier> =
                    all.iter().filter(|f| f.log.stream == st).cloned().collect();
                prop_assert_eq!(s.frontiers(Some(st)), want, "{}", st);
            }
            let again: Vec<Frontier> =
                all.iter().filter(|f| f.log.stream == streams[st]).cloned().collect();
            prop_assert_eq!(one, again);
        }
    }
}

/// Why: at 50k streams a page names its 256 logs in its first chunk of 256 records; one
/// read more for records of logs it holds cost the tail 61 → 70 ms of p99 ACK latency.
/// A page whose logs reach `max_logs` at a chunk's end ends there.
#[test]
fn a_page_whose_logs_reach_the_cap_at_a_chunk_s_end_reads_no_further() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    for (i, x) in ["a", "b", "a"].into_iter().enumerate() {
        let b = batch(x, 1, (i / 2) as u64);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b).0;
        s.mark_durable(&b, lsn);
    }
    assert_eq!(
        s.inventory(0, 16, 2, |_, _| false).unwrap().0,
        2,
        "ends after a, b"
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Why: repair follows a peer's log page by page (`Store::inventory`), and a page's
    /// work is per log it names. Whatever the bounds, each page names exactly the logs of
    /// its records, at most `max` records and `max_logs` logs, moves on, and the pages
    /// name every log written; a page ends short of `max` only once it names `max_logs`.
    #[test]
    fn pages_name_every_log_within_their_bounds(
        streams in prop::collection::vec(0..6usize, 1..80),
        max in 1..40usize,
        max_logs in 0..5usize,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        let mut next = [0u64; 6];
        let mut at = vec![]; // (lsn, stream) of each record, the model of the log
        for &i in &streams {
            let b = batch(&format!("s{i}"), 1, next[i]);
            next[i] += 1;
            prop_assert!(matches!(s.reserve(&b), Reserve::New));
            let (lsn, _) = write(&mut log, &b);
            s.mark_durable(&b, lsn);
            at.push((lsn, format!("s{i}")));
        }
        let (mut from, mut named) = (0, BTreeSet::new());
        loop {
            let (n, end, logs) = s.inventory(from, max, max_logs, |_, _| false).unwrap();
            let got: BTreeSet<String> = logs.iter().map(|f| f.log.stream.clone()).collect();
            let want: BTreeSet<String> = (at.iter())
                .filter(|(l, _)| (from..n).contains(l))
                .map(|(_, x)| x.clone())
                .collect();
            prop_assert_eq!(&got, &want);
            prop_assert!(n > from || n >= end, "no progress at {}", from);
            prop_assert!(n - from <= max as u64 && got.len() <= max_logs.max(1));
            // (cut short of `max` only once it names `max_logs`)
            prop_assert!(n >= end || n - from == max as u64 || got.len() == max_logs.max(1));
            named.extend(got);
            from = n;
            if from >= end {
                break;
            }
        }
        prop_assert_eq!(named.len(), BTreeSet::from_iter(streams).len());
    }
}
