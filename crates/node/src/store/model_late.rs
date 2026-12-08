use super::model_release::{batch, log_it, open};
use super::*;
use proptest::prelude::*;

fn reads(s: &Store) -> u64 {
    s.inner.lock().reads.get() + s.unlocked_reads.load(std::sync::atomic::Ordering::Relaxed)
}

/// Why: a node catching up by repair stores batches below what its log already holds in
/// absorbed segments. If each one's overlap check read every later segment's index, the
/// catch-up would cost the gap times the segments (46 s for 300k batches, measured for
/// an earlier change): it reads the segments whose range reaches into the batch's, and no other.
#[test]
fn a_late_batch_reads_the_index_of_the_segments_its_range_reaches_into_only() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, true);
    for seq in 10..40 {
        assert!(matches!(s.reserve(&batch("s", 1, seq)), Reserve::New));
        log_it(&mut log, &s, &batch("s", 1, seq));
    }
    s.absorb();
    assert!(log.reader().sealed().len() > 3, "the log is in segments");
    let cost = |b: &Batch| {
        let r0 = reads(&s);
        let new = matches!(s.reserve(b), Reserve::New);
        (new, reads(&s) - r0)
    };
    assert_eq!(cost(&batch("s", 1, 0)), (true, 0), "below every segment");
    // (the first is in RAM now, below every segment)
    assert_eq!(cost(&batch("s", 1, 1)), (true, 0), "with a batch in RAM");
    assert_eq!(cost(&batch("s", 1, 25)), (false, 1), "the one holding it");
}

proptest! {
    /// Why: the bound must not change the answer: whatever arrived, in whatever order
    /// and absorbed whenever, a batch is new exactly when no stored one overlaps it.
    #[test]
    fn a_batch_is_new_exactly_when_none_stored_overlaps_it(
        ops in prop::collection::vec(prop::option::weighted(0.8, 0u64..12), 1..40),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        let mut held = BTreeSet::new();
        for op in ops {
            let Some(seq) = op else {
                s.absorb();
                continue;
            };
            let b = batch("s", 1, seq);
            let new = matches!(s.reserve(&b), Reserve::New);
            prop_assert_eq!(new, held.insert(seq), "sequence {}", seq);
            if new {
                log_it(&mut log, &s, &b);
            }
        }
    }
}
