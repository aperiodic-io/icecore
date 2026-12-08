use super::model_release::{batch, log_it, open};
use super::*;

fn cursor_seqs(s: &Store, stream: &str) -> Vec<u64> {
    let (got, _) = super::tests::drain(s, stream, Cursor::new(), 1 << 20);
    got.iter().map(|id| id.first_seq).collect()
}

/// Batch 9 of a log in the oldest segment, its batches `late` landing after it, the cap
/// dropping the segment that holds 9 (with the stream out of RAM if `doze`), then batches
/// 10 and 11: the store, and the log's id.
fn late_then_drop(late: &[u64], doze: bool) -> (tempfile::TempDir, Store, LogId) {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, true);
    let mut other = 0;
    let put = |log: &mut icecore_storage::Log, b: Batch| {
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(log, &s, &b);
    };
    put(&mut log, batch("s", 1, 9));
    while log.reader().sealed().is_empty() {
        put(&mut log, batch("o", 1, other));
        other += 1;
    }
    for &q in late {
        put(&mut log, batch("s", 1, q));
    }
    for _ in 0..4 {
        put(&mut log, batch("o", 1, other));
        other += 1;
    }
    s.absorb();
    if doze {
        s.checkpoint().unwrap();
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!s.in_ram("s"));
    }
    let (base, end) = log.reader().sealed()[0];
    s.vacate(&[base]).unwrap();
    let floor = log.drop_until(end).unwrap();
    s.trim(floor);
    for q in 10..12 {
        put(&mut log, batch("s", 1, q));
    }
    (dir, s, batch("s", 1, 0).id.log)
}

/// Why: the cap forgot only 9, which went with its segment, and 9 must stay refused.
/// Batches 0..8 were acknowledged and are held: their retry is a duplicate, and a cursor
/// reads every one of them, passing over the 9 that went (one floor at 10 started it past
/// them: read by a tail, never by a cursor).
#[test]
fn the_batch_the_cap_dropped_stays_refused_and_a_cursor_reads_the_late_ones() {
    for doze in [false, true] {
        let (_dir, s, _) = late_then_drop(&(0..9).collect::<Vec<_>>(), doze);
        let mut tail: Vec<u64> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
            .map(|b| b.id.first_seq)
            .collect();
        tail.sort_unstable();
        assert_eq!(
            tail,
            (0..9).chain(10..12).collect::<Vec<_>>(),
            "held ({doze})"
        );
        assert_eq!(
            cursor_seqs(&s, "s"),
            (0..9).chain(10..12).collect::<Vec<_>>(),
            "a cursor reads what is held, past what went ({doze})"
        );
        let retry = |q| super::tests::kind(s.reserve(&batch("s", 1, q)));
        assert_eq!((retry(0), retry(9)), ("duplicate", "expired"), "{doze}");
    }
}

/// Why: batch 4 never reached this node (a peer holds it), below the 9 the cap forgot. It
/// was never forgotten here: a cursor stops at it (as at a hole past the floor, so no reader
/// passes over an acknowledged batch), and a repair of it is taken. One floor refused it
/// for good and started a cursor past it.
#[test]
fn a_batch_never_held_below_the_floor_stops_a_cursor_and_a_repair_brings_it() {
    for doze in [false, true] {
        let late: Vec<u64> = (0..9).filter(|&q| q != 4).collect();
        let (_dir, s, _) = late_then_drop(&late, doze);
        let four = super::tests::kind(s.reserve(&batch("s", 1, 4)));
        assert_eq!(
            (cursor_seqs(&s, "s"), four),
            (vec![0, 1, 2, 3], "new"),
            "{doze}"
        );
    }
}

/// Why (extents, `Node::orphan` and the ExtentsTrim model in crates/models/src/extents.rs, HoldArena): batch 9 of an
/// arena that starts at 0 is gone here, so the node can never rebuild an event of that arena
/// past 9. It must count the arena's start as trimmed.
#[test]
fn an_arena_with_a_forgotten_batch_inside_counts_as_trimmed() {
    let (_dir, s, id) = late_then_drop(&(0..9).collect::<Vec<_>>(), false);
    assert!(s.trimmed(&id, 9), "9 went with its segment");
    assert!(
        s.trimmed(&id, 0),
        "an arena from 0 cannot be rebuilt here past 9"
    );
}
