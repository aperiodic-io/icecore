use super::model_release::{batch, log_it, open};
use super::*;

/// Why: a list passes over an idle stream by this rule alone, without loading it. It
/// must go by the segments the stream still retains something in: one below the
/// stream's floor, or emptied by a trim, says nothing of what is left, however new.
#[test]
fn a_stream_is_expired_by_the_segments_it_still_retains_something_in() {
    let seg = |end, batches, max_time| ColdStream {
        end,
        batches,
        max_time,
        ..Default::default()
    };
    let sum = |cold: Vec<(Lsn, ColdStream)>| StreamSum {
        cold,
        ..Default::default()
    };
    let (floor, age, now) = (5, Some(100), 1_000);
    let old = (6, seg(10, 1, 100));
    assert!(expired(&sum(vec![old]), floor, age, now));
    assert!(!expired(&sum(vec![old]), floor, None, now), "no age limit");
    assert!(
        !expired(&sum(vec![]), floor, age, now),
        "it retains nothing"
    );
    let new = (10, seg(20, 1, 950));
    assert!(!expired(&sum(vec![old, new]), floor, age, now));
    // a new segment that ends at the floor, or holds no batch of it any more
    let below = (0, seg(5, 1, 950));
    assert!(expired(&sum(vec![below, old]), floor, age, now));
    let emptied = (10, seg(20, 0, 950));
    assert!(expired(&sum(vec![old, emptied]), floor, age, now));
    // exactly its age is not past it
    assert!(!expired(&sum(vec![(6, seg(10, 1, 900))]), floor, age, now));
}

/// Why: an extents class keeps an arena while its log was written within the idle time,
/// and asks when the log's newest batch was appended. The answer is the newest batch's
/// time while RAM holds it, and none for a log the node knows nothing of.
#[test]
fn a_log_s_newest_batch_in_ram_says_when_it_was_appended() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let mut times = vec![];
    for seq in 0..3 {
        assert!(matches!(s.reserve(&batch("s", 1, seq)), Reserve::New));
        times.push(log_it(&mut log, &s, &batch("s", 1, seq)).1.time_ms);
        assert!(
            s.log_newest_ms(&batch("s", 1, 0).id.log).is_some(),
            "at {seq}"
        );
    }
    assert_eq!(s.log_newest_ms(&batch("s", 2, 0).id.log), None);
}
