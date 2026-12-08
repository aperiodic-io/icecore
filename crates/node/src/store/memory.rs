//! Memory: eviction of idle streams, relief and the index's stats.

use super::*;

impl Store {
    /// Puts streams out of RAM (see `Inner::evict`), at time `now_ms`. Returns how many.
    pub fn evict(&self, d: Dormancy, now_ms: u64) -> usize {
        self.evict_but(d, now_ms, None)
    }

    fn evict_but(&self, d: Dormancy, now_ms: u64, keep: Option<&str>) -> usize {
        let mut g = self.inner.lock();
        let gone = match self.in_flight.load(Relaxed) {
            0 => g.evict(d.idle_ms, d.budget, keep),
            _ => Evicted::default(), // a checkpoint in flight counts its streams as written already
        };
        g.now = now_ms;
        drop(g);
        gone.0.len()
    }

    /// Whether the streams in RAM cost more than `budget`: an eviction is due before the next
    /// pass.
    pub fn over(&self, budget: usize) -> bool {
        self.hot_bytes() > budget
    }

    /// What the streams in RAM cost, about (`cost`).
    pub fn hot_bytes(&self) -> usize {
        self.inner.lock().hot_bytes()
    }

    /// Between passes: if the streams in RAM cost more than `budget` (`over`), puts the least
    /// recently used ones that can leave out of RAM until they do not, whatever their idle
    /// time. After it they cost at most `budget`, or only streams that cannot leave are in RAM
    /// (a batch in RAM, a summary not written, a checkpoint in flight). Returns how many left.
    /// `keep`: a stream that stays, whatever it costs (the dedup rebuild's current one).
    pub fn relieve(&self, budget: usize, now_ms: u64, keep: Option<&str>) -> usize {
        if !self.over(budget) {
            return 0;
        }
        let idle_ms = u64::MAX; // by the budget alone
        self.evict_but(Dormancy { idle_ms, budget }, now_ms, keep)
    }

    /// What the index holds in RAM (`IndexStats`), counted now.
    /// Limitation: walks the logs and streams in RAM under the store's lock, at each scrape
    /// (O(logs in RAM); no summary is read). Counts kept where they change if a node holds
    /// writer logs by the million.
    pub fn index_stats(&self) -> IndexStats {
        let g = self.inner.lock();
        IndexStats {
            logs: g.logs.len() as u64,
            log_segments: g.logs.values().map(|l| l.cold.len() as u64).sum(),
            stream_segments: g.streams.values().map(|s| s.cold.len() as u64).sum(),
            batches: g.order.len() as u64,
            pending: g.pending.len() as u64,
            dead: (g.dead.len() + g.superseded.len() + g.copied.len()) as u64,
        }
    }

    pub fn hot_stats(&self) -> HotStats {
        let g = self.inner.lock();
        HotStats {
            hot: g.streams.len() as u64,
            dormant: self
                .known
                .load(Relaxed)
                .saturating_sub(g.streams.len() as u64),
            loads: g.loads,
            load_ns: g.load_ns,
            evictions: g.evictions,
        }
    }
}
