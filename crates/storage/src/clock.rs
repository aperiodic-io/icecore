//! The workspace's clock: the one place it calls `Instant::now` and the like (clippy.toml
//! refuses them everywhere else), and so the seam a deterministic simulator replaces. The
//! node's crates re-export it (`icecore_node::clock`, `icecore_cluster::clock`, ...), so one
//! clock is read under `sim` (an earlier change P0-4). `icecore-wire` and `icecore-client` keep their own:
//! the SDK builds anywhere, and this crate on Linux alone.
#![allow(clippy::disallowed_methods)]

use std::time::{Duration, Instant, SystemTime};

pub fn now() -> Instant {
    // (the simulation's build: tokio's clock, the host's virtual time in a simulated host)
    #[cfg(feature = "sim")]
    return tokio::time::Instant::now().into_std();
    #[cfg(not(feature = "sim"))]
    Instant::now()
}

/// How long since `t`, by this clock.
pub fn elapsed(t: Instant) -> Duration {
    now() - t
}

/// tokio's clock, for what tokio's timers pace (`sleep_until`; a paused runtime moves it).
pub fn tokio_now() -> tokio::time::Instant {
    tokio::time::Instant::now()
}

pub fn system_now() -> SystemTime {
    SystemTime::now()
}

/// The wall clock since the Unix epoch (zero before it): writer logs' epochs, key times.
pub fn since_epoch() -> Duration {
    system_now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
}

#[cfg(test)]
mod props {
    /// Why: a writer log's epoch and a key's issue time are the wall clock since the Unix
    /// epoch, not zero or a monotonic count (the wall clock can step back, so no order is kept).
    #[test]
    fn the_time_since_the_epoch_is_the_wall_clock() {
        let t = super::since_epoch();
        assert!(t.as_secs() > 1_577_836_800, "{t:?}"); // after 2020-01-01
    }

    /// Why: a deadline (a drain's, a repair's) is what `elapsed` says has passed; an instant a
    /// second back is at least a second old, never zero.
    #[test]
    fn an_instant_a_second_back_is_a_second_old() {
        let back = std::time::Duration::from_secs(1);
        let t = super::now().checked_sub(back).unwrap();
        assert!(super::elapsed(t) >= back);
    }
}
