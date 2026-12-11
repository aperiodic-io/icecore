//! The clock the crate reads: the one place it calls `Instant::now` and the like (clippy.toml
//! refuses them everywhere else), and so the seam a deterministic simulator replaces.
#![allow(clippy::disallowed_methods)]

use std::time::{Instant, SystemTime};

pub fn now() -> Instant {
    Instant::now()
}

pub fn system_now() -> SystemTime {
    SystemTime::now()
}

/// The wall clock in nanoseconds since the Unix epoch (0 before it): a producer's and an
/// owner's epoch. Above every one this process took before, whatever the clock read: two
/// taken at once, or on a clock that read the same twice or went back, are never the same
/// (two producers never share a writer and an epoch).
pub fn epoch_nanos() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = system_now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let take = |last: u64| Some(now.max(last + 1));
    let last = LAST.fetch_update(Ordering::AcqRel, Ordering::Acquire, take);
    now.max(last.unwrap_or_default() + 1)
}

#[cfg(test)]
mod props {
    /// Why: a producer's or an owner's epoch is the wall clock in nanoseconds, so one made
    /// later fences off one made before it (the CursorBound model in crates/models/src/cursor.rs, Fence). An epoch of 0
    /// or one that went back would let an older producer's batches in again.
    #[test]
    fn an_epoch_is_the_wall_clock_and_a_later_one_is_not_below_it() {
        let a = super::epoch_nanos();
        let b = super::epoch_nanos();
        assert!(a > 1_577_836_800_000_000_000, "{a}"); // after 2020-01-01
        assert!(b >= a, "{b} < {a}");
    }

    /// Why: two producers never share a writer and an epoch (`Client::producer_at`): a batch of
    /// one under the other's identity is a Conflict. Producers started at once on several
    /// threads, or one after another on a clock that reads the same twice, took the same
    /// nanosecond (an earlier change's `sdk_model` failure: a fresh producer's first batch refused as a
    /// Conflict by every node). Every epoch a process takes is above the one before.
    #[test]
    fn every_epoch_a_process_takes_is_above_the_one_before() {
        let threads: Vec<_> = (0..8)
            .map(|_| std::thread::spawn(|| (0..50_000).map(|_| super::epoch_nanos()).collect()))
            .collect();
        let mut all: Vec<u64> = Vec::new();
        for t in threads {
            let mine: Vec<u64> = t.join().unwrap();
            assert!(
                mine.windows(2).all(|w| w[1] > w[0]),
                "a thread's own went back"
            );
            all.extend(mine);
        }
        let n = all.len();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), n, "{} epochs taken twice", n - all.len());
    }
}
