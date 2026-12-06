//! The clock the crate reads: the one place it calls `Instant::now` and the like (clippy.toml
//! refuses them everywhere else), and so the seam a deterministic simulator replaces.
#![allow(clippy::disallowed_methods)]

use std::time::{Duration, Instant};

pub fn now() -> Instant {
    Instant::now()
}

/// How long since `t`, by this clock.
pub fn elapsed(t: Instant) -> Duration {
    now() - t
}

/// tokio's clock, for a writer's idle timer (`Http::park_idle`): it follows the runtime's clock,
/// so a test that pauses the runtime moves it.
pub fn tokio_now() -> tokio::time::Instant {
    tokio::time::Instant::now()
}
