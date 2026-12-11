//! Broker-side dedup: drops an event whose dedup key was seen within the window on this node.
//!
//! One map per stream from a key's 64-bit digest (`xxh3(key)` seeded by the stream) to the second
//! it was last seen: one lookup per event (a new id, the common case, misses once instead of once
//! per generation). It is std's SwissTable with the digest as its own hash. Expired entries count
//! as absent and are dropped in one pass every quarter window. Chosen by measurement
//! (`results/dedup.md` and the broker profile in bench/compare: open addressing at 7/8 load, then
//! three generations of sets, cost 22% and 11% of a node's CPU). A node that only replicates a
//! stream appends the origin's kept ids and indexes them at the stream's next check. At
//! `max_entries` the oldest quarter goes: the window shortens instead of memory growing
//! (`effective_window_s` reports it).
//!
//! An id is its 64-bit digest and nothing else: two ids whose digests are equal within the
//! window are one (a new id collides with probability about n / 2^64 against n kept). The seed
//! is the stream's name hashed by the node's secret (`secret`), so no producer can craft
//! two ids of one digest. Two nodes' digests of one id differ: a chance collision may drop an
//! event on one node and not on another (n / 2^64), and a digest means nothing off its node.

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};

/// The digest is already xxh3: hash it no further.
#[derive(Default)]
struct Pass(u64);

impl Hasher for Pass {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("only u64 keys")
    }
    fn write_u64(&mut self, x: u64) {
        self.0 = x;
    }
}

pub struct Dedup {
    window_s: u64,
    max_entries: usize,
    /// digest -> the second it was last seen (`rel`), plus one; an entry past the window counts
    /// as absent
    seen: HashMap<u64, u32, BuildHasherDefault<Pass>>,
    /// recorded (replicated) digests not yet indexed, with their second (`rel`) (a deque:
    /// dropping its oldest quarter at the cap moves nothing)
    pending: VecDeque<(u64, u32)>,
    swept_s: u64,
    /// the oldest second any kept entry may carry (the window, or less after the cap bit)
    oldest_s: u64,
    /// when this index first saw an id
    started_s: Option<u64>,
    /// the newest second it saw an id
    last_s: u64,
    /// Ids its own cap dropped within the window (`Streams::counted` adds them up)
    capped: u64,
}

/// One index per stream (a node accepts some streams and replicates others; a replica only
/// records, so the cost of indexing lands where the stream is accepted). `max_entries` is per
/// stream, as the fork's cap is per partition.
pub struct Streams {
    window_s: u64,
    k: usize,
    max_entries: usize,
    by_stream: std::collections::HashMap<String, Dedup>,
    /// `dedup_max_total_entries`: the ids every stream keeps, at most (`capped`).
    max_total: usize,
    /// What they keep (`len`), kept as they change: a sum over the streams per check would
    /// be a walk of every stream per batch.
    total: usize,
    /// The passes the cap made.
    squeezes: u64,
    /// Ids the cap dropped: (shortening the windows, of the current second): `/metrics`'
    /// `icecore_dedup_capped_ids_total`. The second's are the loud ones: past them a resend of
    /// a dropped stream's event within the second is no duplicate.
    pub capped: (u64, u64),
    /// When the cap last warned that it dropped a second's ids (once a minute at most).
    warned_s: Option<u64>,
    /// When a stream's own cap last warned that it shortened the stream's window.
    warned_window_s: Option<u64>,
}

impl Streams {
    pub fn new(window_s: u64, k: usize, max_entries: usize) -> Streams {
        Streams {
            window_s,
            k,
            max_entries,
            by_stream: Default::default(),
            max_total: usize::MAX,
            total: 0,
            squeezes: 0,
            capped: (0, 0),
            warned_s: None,
            warned_window_s: None,
        }
    }

    /// At most `max_total` ids across the streams: past it every stream's oldest quarter goes.
    pub fn capped(mut self, max_total: usize) -> Streams {
        self.max_total = max_total;
        self
    }

    fn of(&mut self, stream: &str) -> &mut Dedup {
        if !self.by_stream.contains_key(stream) {
            self.by_stream.insert(
                stream.to_string(),
                Dedup::new(self.window_s, self.k, self.max_entries),
            );
        }
        self.by_stream.get_mut(stream).unwrap()
    }

    pub fn check(&mut self, stream: &str, digests: &[u64], now_s: u64, dup: &mut Vec<bool>) {
        self.counted(stream, now_s, |d| d.check(digests, now_s, dup))
    }

    pub fn record(&mut self, stream: &str, digests: &[u64], now_s: u64) {
        self.counted(stream, now_s, |d| d.record(digests, now_s))
    }

    /// `f` on the stream's index, its change counted in `total`, then the cross-stream cap: past
    /// it every stream's oldest quarter goes, again until the ids are within it. What is left
    /// past it is the current second's: the largest streams' indexes go whole, down to three
    /// quarters of the cap (a release node takes millions of ids a second, so a second's were
    /// no bound). A stream whose index went holds no id of that second: a resend of one of its
    /// events then is not a duplicate (dedup ids are best effort past the cap; a batch's
    /// identity still makes its byte-identical retry one, `Store::reserve`).
    fn counted(&mut self, stream: &str, now_s: u64, f: impl FnOnce(&mut Dedup)) {
        let max_entries = self.max_entries;
        let d = self.of(stream);
        let (before, cut) = (d.len(), d.capped);
        f(d);
        let (after, cut) = (d.len(), d.capped - cut);
        let window = d.effective_window_s(now_s);
        self.total = self.total + after - before;
        // the stream's own cap: counted as the cross-stream cap's are, and said once a minute
        self.capped.0 += cut;
        if cut > 0 && self.warned_window_s.is_none_or(|t| t + 60 <= now_s) {
            self.warned_window_s = Some(now_s);
            tracing::warn!(
                "dedup: {stream} past dedup_max_entries ({max_entries}): its window is {window} s \
                 of {} s, a resend from before then is stored again \
                 (icecore_dedup_capped_ids_total{{dropped=\"window\"}})",
                self.window_s
            );
        }
        while self.total > self.max_total {
            self.squeezes += 1;
            let mut old = false;
            for d in self.by_stream.values_mut() {
                old |= d.squeeze(now_s);
            }
            let left = self.len();
            self.capped.0 += (self.total - left) as u64;
            self.total = left;
            if !old && self.total > self.max_total {
                let mut by_size: Vec<(usize, String)> = (self.by_stream.iter())
                    .map(|(k, d)| (d.len(), k.clone()))
                    .collect();
                by_size.sort_unstable_by(|a, b| b.cmp(a));
                let to = self.max_total - self.max_total / 4;
                for (n, k) in by_size {
                    if self.total <= to {
                        break;
                    }
                    self.by_stream.remove(&k);
                    self.total -= n;
                    self.capped.1 += n as u64;
                }
                if self.warned_s.is_none_or(|t| t + 60 <= now_s) {
                    self.warned_s = Some(now_s);
                    tracing::warn!(
                        "dedup: past dedup_max_total_entries ({}) within one second; streams' ids \
                         dropped, {} so far: dedup ids are best effort within the second \
                         (icecore_dedup_capped_ids_total)",
                        self.max_total,
                        self.capped.1
                    );
                }
            }
        }
    }

    /// Forgets these ids of the stream: the batch that claimed them lies past a gap of an
    /// older epoch of its writer and is never read (the DedupGap model's `release`).
    pub fn release(&mut self, stream: &str, digests: &[u64]) {
        if let Some(d) = self.by_stream.get_mut(stream) {
            let before = d.len();
            d.release(digests);
            self.total -= before - d.len();
        }
    }

    /// Forgets the stream's ids (it was deleted: an event of the new stream of its name is no
    /// duplicate of one of the old).
    pub fn forget(&mut self, stream: &str) {
        if let Some(d) = self.by_stream.remove(stream) {
            self.total -= d.len();
        }
    }

    pub fn len(&self) -> usize {
        self.by_stream.values().map(Dedup::len).sum()
    }

    /// Streams with an index.
    pub fn streams(&self) -> usize {
        self.by_stream.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Ids indexed (by a check), and recorded and not indexed yet (a replica's).
    pub fn entries(&self) -> (u64, u64) {
        (self.by_stream.values()).fold((0, 0), |(i, p), d| {
            (i + d.seen.len() as u64, p + d.pending.len() as u64)
        })
    }

    /// What the indexes have allocated, about: their maps' and deques' capacity (what they hold
    /// on to), not their length.
    pub fn memory_bytes(&self) -> u64 {
        let entry = std::mem::size_of::<(u64, u32)>();
        (self.by_stream.iter())
            .map(|(name, d)| {
                // a map slot is an entry and a control byte
                name.capacity()
                    + std::mem::size_of::<Dedup>()
                    + d.seen.capacity() * (entry + 1)
                    + d.pending.capacity() * entry
            })
            .sum::<usize>() as u64
    }

    /// Drops the index of every stream that saw no id within the window: none of its ids can
    /// be a duplicate any more, so an idle (dormant) stream holds no RAM for them.
    pub fn sweep(&mut self, now_s: u64) {
        let w = self.window_s;
        self.by_stream.retain(|_, d| d.last_s + w >= now_s);
        self.by_stream.shrink_to_fit(); // the map keeps its capacity otherwise
        self.total = self.len();
    }

    /// The shortest window any stream remembers now.
    pub fn effective_window_s(&self, now_s: u64) -> u64 {
        self.by_stream
            .values()
            .map(|d| d.effective_window_s(now_s))
            .min()
            .unwrap_or(0)
    }
}

/// A key's digest within its stream.
pub fn digest(stream_seed: u64, key: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(key, stream_seed)
}

/// A stream's seed on this node: its name hashed by the node's secret.
pub fn stream_seed(stream: &str) -> u64 {
    stream_seed_by(secret(), stream)
}

/// A stream's seed under `secret`.
pub fn stream_seed_by(secret: u64, stream: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(stream.as_bytes(), secret)
}

static SECRET: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

/// This node's dedup secret: drawn at random at its start, held in memory and nowhere else (the
/// Seed model's `secret`). Every digest of a dedup id stays in this node's memory (a replica
/// and a repair record a batch's ids by their own digests of its keys, the window is rebuilt from
/// the log at each start), so no other node needs it, and no producer can compute it. A feature
/// that sends or stores a digest needs a seed shared instead (spec/README.md, Not verified).
pub fn secret() -> u64 {
    use std::hash::BuildHasher;
    *SECRET.get_or_init(|| std::hash::RandomState::new().hash_one(0u8))
}

/// Tests: `secret` is `s` from here, if none was drawn yet (one process holds one, whatever
/// nodes it opens). Whether it was set.
#[cfg(any(test, feature = "test-util"))]
pub fn fix_secret(s: u64) -> bool {
    SECRET.set(s).is_ok()
}

impl Dedup {
    /// Remembers ids for `window_s`, at most `max_entries` of them. (`_k` is kept for callers
    /// that tuned the old generations; one map with a timestamp per id needs no generations.)
    pub fn new(window_s: u64, _k: usize, max_entries: usize) -> Dedup {
        assert!(window_s > 0);
        Dedup {
            window_s,
            max_entries,
            seen: HashMap::default(),
            pending: VecDeque::new(),
            swept_s: 0,
            oldest_s: 0,
            started_s: None,
            last_s: 0,
            capped: 0,
        }
    }

    /// Every quarter window, drops expired entries in one pass; at the cap, the oldest quarter
    /// of what is kept too (the window shortens instead of memory growing).
    fn sweep(&mut self, now_s: u64) {
        // the cap raises the floor at most to the current second: past it nothing would be a
        // duplicate. Limitation: within one second the cap is soft (that second's ids are all
        // kept); evict within a second (per-entry order) if a single second can outgrow memory
        let full = self.seen.len() > self.max_entries && self.oldest_s < now_s;
        if !full && now_s < self.swept_s + (self.window_s / 4).max(1) {
            return;
        }
        let window_start = now_s.saturating_sub(self.window_s);
        self.oldest_s = self.oldest_s.max(window_start);
        if full {
            // from the oldest second it holds, as `squeeze`: a burst holds seconds of a window
            // of minutes, and a step through seconds that hold no id takes nothing
            if let Some(r) = self.seen.values().map(|&t| t - 1).min() {
                self.oldest_s = self.oldest_s.max(self.abs(r));
            }
            if self.oldest_s < now_s {
                self.oldest_s += ((now_s - self.oldest_s) / 4).max(1);
            }
        }
        let (oldest, floor) = (self.rel(self.oldest_s), self.rel(window_start));
        let mut capped = 0;
        self.seen.retain(|_, t| {
            // (kept as second + 1; one past the window's start goes by the cap)
            capped += (*t <= oldest && *t > floor) as u64;
            *t > oldest
        });
        self.capped += capped;
        self.swept_s = now_s;
    }

    /// The cross-stream cap (`Streams::capped`): the oldest quarter of what it keeps goes, as
    /// at its own cap (the current second's never). Whether it kept anything older than now.
    fn squeeze(&mut self, now_s: u64) -> bool {
        self.oldest_s = self.oldest_s.max(now_s.saturating_sub(self.window_s));
        // from the oldest second it holds: a step through seconds that hold no id takes
        // nothing, and the cap's loop took one a pass (a new index starts at 0: ~23 empty
        // passes for each, every time the cap bit)
        let held = (self.seen.values().map(|&t| t - 1))
            .chain(self.pending.iter().map(|e| e.1))
            .min();
        if let Some(r) = held {
            self.oldest_s = self.oldest_s.max(self.abs(r));
        }
        if self.oldest_s < now_s {
            self.oldest_s += ((now_s - self.oldest_s) / 4).max(1);
        }
        let oldest = self.rel(self.oldest_s);
        self.seen.retain(|_, t| *t > oldest); // (kept as second + 1)
        self.pending.retain(|e| e.1 >= oldest);
        // what the cap takes is given back: a map keeps its capacity otherwise, and the
        // streams' emptied maps held what the cap was to bound (4,000 streams of 2,000 ids:
        // 240 MB of slots for no id)
        if self.seen.len() < self.seen.capacity() / 4 {
            self.seen.shrink_to_fit();
        }
        if self.pending.len() < self.pending.capacity() / 4 {
            self.pending.shrink_to_fit();
        }
        self.oldest_s < now_s
    }

    /// For each digest in order: was it seen within the window (a duplicate)? New ones are
    /// recorded, so a batch's later events see its earlier ones.
    pub fn check(&mut self, digests: &[u64], now_s: u64, dup: &mut Vec<bool>) {
        self.started_s.get_or_insert(now_s);
        self.last_s = self.last_s.max(now_s);
        for (h, t) in self.pending.drain(..) {
            self.seen.insert(h, t + 1); // what this node recorded as a replica
        }
        self.sweep(now_s);
        dup.clear();
        let oldest = self.rel(self.oldest_s.max(now_s.saturating_sub(self.window_s)));
        let now = self.rel(now_s) + 1;
        for &h in digests {
            // one probe: a new id (the common case) is inserted where the lookup ended
            let t = self.seen.entry(h).or_insert(0); // stored as second + 1: 0 is never seen
            let fresh = *t > oldest; // (second + 1: 0, never seen, is past any window)
            if !fresh {
                *t = now;
            }
            dup.push(fresh);
        }
    }

    /// Records digests without asking (replicated copies, a restart's rebuild): appended, and
    /// indexed by the next `check` (a node that only replicates the stream never pays for it).
    pub fn record(&mut self, digests: &[u64], now_s: u64) {
        self.started_s.get_or_insert(now_s);
        self.last_s = self.last_s.max(now_s);
        // a node that only replicates the stream never checks it: what the window no longer
        // holds goes here, oldest first (pending is in recording order)
        let (floor, now) = (
            self.rel(now_s.saturating_sub(self.window_s)),
            self.rel(now_s),
        );
        while self.pending.front().is_some_and(|e| e.1 < floor) {
            self.pending.pop_front();
        }
        if self.pending.len() >= self.max_entries {
            // the oldest quarter goes and the window shortens past it (as `sweep` does at the
            // cap), but never this second's ids: within a second the cap is soft there too
            let n = (self.pending.len() / 4).min(self.pending.partition_point(|e| e.1 < now));
            if n > 0 {
                let t = self.abs(self.pending[n - 1].1);
                self.pending.drain(..n);
                self.oldest_s = self.oldest_s.max(t + 1);
                self.capped += n as u64;
            }
        }
        self.pending.extend(digests.iter().map(|&h| (h, now)));
    }

    fn release(&mut self, digests: &[u64]) {
        for h in digests {
            self.seen.remove(h);
        }
        // Limitation: a scan of what a replica recorded per release, rare (a writer's new epoch
        // over a stranded batch); index `pending` if releases turn up in a profile
        self.pending.retain(|(h, _)| !digests.contains(h));
    }

    /// A second as `seen` and `pending` keep it: past the index's first (`started_s`), so a
    /// u32 holds 136 years of them whatever the clock reads (its own second passes u32::MAX in
    /// 2106). One before the first (a clock set back) counts as the first.
    fn rel(&self, s: u64) -> u32 {
        let since = s.saturating_sub(self.started_s.unwrap_or(s));
        since.min(u32::MAX as u64 - 1) as u32
    }

    /// The second `rel` names.
    fn abs(&self, r: u32) -> u64 {
        self.started_s.unwrap_or(0) + r as u64
    }

    pub fn len(&self) -> usize {
        self.seen.len() + self.pending.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How far back ids are remembered now: the window, or less once the cap bites.
    pub fn effective_window_s(&self, now_s: u64) -> u64 {
        let since = self.oldest_s.max(self.started_s.unwrap_or(now_s));
        now_s.saturating_sub(since).min(self.window_s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dups(d: &mut Dedup, keys: &[u64], now: u64) -> Vec<bool> {
        let mut out = vec![];
        d.check(keys, now, &mut out);
        out
    }

    /// Why: at the cap a replica's recorded ids lose their oldest quarter, and the window
    /// shortens to just past the newest second dropped, not further: an id of the next second
    /// is still a duplicate.
    #[test]
    fn a_replica_at_the_cap_forgets_only_the_seconds_it_dropped() {
        let mut d = Dedup::new(100, 3, 4);
        for (id, at) in [(1, 10), (2, 11), (3, 12), (4, 13)] {
            d.record(&[id], at);
        }
        d.record(&[5], 14); // (at the cap: id 1 of second 10 goes)
        assert_eq!(d.oldest_s, 11);
        assert_eq!(dups(&mut d, &[1, 2, 5], 14), [false, true, true]);
    }

    /// Why: the index keeps seconds past its first in a u32. 136 years on (or a clock that
    /// jumps that far), a second stays at the last a u32 holds: no overflow, and an id seen in
    /// it is still a duplicate within it.
    #[test]
    fn seconds_past_what_a_u32_holds_stay_at_its_last() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        assert_eq!(dups(&mut d, &[1], 0), [false]);
        assert_eq!(d.rel(1 << 40), u32::MAX - 1);
        assert_eq!(dups(&mut d, &[2, 2], 1 << 40), [false, true]);
    }

    #[test]
    fn a_resend_within_the_window_is_dropped_and_one_far_past_it_is_not() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        assert_eq!(
            dups(&mut d, &[1, 2, 1], 10),
            [false, false, true],
            "a batch sees itself"
        );
        assert_eq!(
            dups(&mut d, &[2, 3], 300),
            [true, false],
            "still inside the window"
        );
        // remembered at least the window, at most window * k / (k - 1): long after, forgotten
        assert_eq!(dups(&mut d, &[1, 2], 10 + 451), [false, false]);
    }

    #[test]
    fn it_is_exact_through_growth_and_expiry() {
        let mut d = Dedup::new(10, 3, 1 << 30);
        for i in 0..300_000u64 {
            let h = digest(7, &i.to_le_bytes());
            let now = i / 5_000;
            assert_eq!(dups(&mut d, &[h, h], now), [false, true], "{i}");
        }
        // 5k ids a second for at least 10 s are held, at most 15 s
        assert!((50_000..=80_000).contains(&d.len()), "{}", d.len());
    }

    #[test]
    fn the_entry_cap_shortens_the_window_instead_of_growing() {
        let mut d = Dedup::new(300, 3, 10_000);
        for i in 0..100_000u64 {
            d.record(&[digest(1, &i.to_le_bytes())], i / 1_000);
        }
        assert!(d.len() <= 11_000, "{}", d.len());
        let now = 100;
        assert!(
            d.effective_window_s(now) < 300,
            "{}",
            d.effective_window_s(now)
        );
        // the newest ids are still caught
        assert_eq!(
            dups(&mut d, &[digest(1, &99_999u64.to_le_bytes())], now),
            [true]
        );
    }

    #[test]
    fn at_the_cap_the_newest_ids_are_caught_even_when_they_arrived_within_one_second() {
        // Why: a burst past the cap within one second raised the floor past the clock, one second
        // per batch, and from then on nothing was a duplicate, not even within a batch
        let mut d = Dedup::new(300, 3, 10_000);
        let ids =
            |r: std::ops::Range<u64>| r.map(|i| digest(1, &i.to_le_bytes())).collect::<Vec<_>>();
        let now = 1_000;
        for b in 0..60u64 {
            dups(&mut d, &ids(b * 500..(b + 1) * 500), now);
        }
        assert!(
            d.oldest_s <= now,
            "the floor ran ahead of the clock: {}",
            d.oldest_s
        );
        assert_eq!(
            dups(&mut d, &ids(29_500..30_000), now),
            vec![true; 500],
            "the newest batch"
        );
        assert_eq!(
            dups(&mut d, &[7, 7], now),
            [false, true],
            "a batch still sees itself"
        );
    }

    #[test]
    fn recorded_ids_are_duplicates_and_streams_do_not_share_ids() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        d.record(&[digest(stream_seed("a"), b"id-1")], 5);
        assert_eq!(
            dups(&mut d, &[digest(stream_seed("a"), b"id-1")], 6),
            [true]
        );
        assert_eq!(
            dups(&mut d, &[digest(stream_seed("b"), b"id-1")], 6),
            [false]
        );
    }

    #[test]
    fn recording_only_appends_and_the_first_check_indexes_what_was_recorded() {
        // replicas record every event the origin kept: that must cost a push, not a hash insert
        let mut d = Dedup::new(300, 3, 1 << 30);
        let ids: Vec<u64> = (0..1000u64).map(|i| digest(3, &i.to_le_bytes())).collect();
        d.record(&ids, 5);
        assert!(d.seen.is_empty() && d.pending.len() == 1000);
        assert_eq!(d.len(), 1000);
        assert!(
            dups(&mut d, &ids, 6).iter().all(|&x| x),
            "a node taking over still drops them"
        );
        assert!(d.pending.is_empty());
    }

    #[test]
    fn each_stream_has_its_own_index_and_cap() {
        let mut s = Streams::new(300, 3, 100);
        let ids: Vec<u64> = (0..50u64).map(|i| digest(1, &i.to_le_bytes())).collect();
        s.record("a", &ids, 1);
        let mut out = vec![];
        s.check("a", &ids, 2, &mut out);
        assert!(out.iter().all(|&x| x));
        s.check("b", &ids, 2, &mut out);
        assert!(
            out.iter().all(|&x| !x),
            "another stream's ids are not duplicates"
        );
        assert_eq!(s.len(), 100);
        assert_eq!(s.effective_window_s(2), 0, "the shortest: b started at 2");
        assert_eq!(s.effective_window_s(10), 8, "b's 8 s, not a's 9 s");
    }

    #[test]
    fn an_id_is_remembered_for_exactly_the_window() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        assert_eq!(dups(&mut d, &[7], 10), [false]);
        assert_eq!(dups(&mut d, &[7], 310), [true], "300 s later: still in");
        assert_eq!(dups(&mut d, &[7], 311), [false], "301 s later: out");
        // a recorded (replicated) id counts from the second it was recorded, the same way
        let mut d = Dedup::new(300, 3, 1 << 30);
        d.record(&[8, 9], 0);
        assert_eq!(dups(&mut d, &[8], 300), [true]);
        assert_eq!(dups(&mut d, &[9], 301), [false]);
    }

    #[test]
    fn expired_ids_are_swept_from_memory_every_quarter_window() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        dups(&mut d, &[1], 9);
        dups(&mut d, &[2], 10);
        dups(&mut d, &[3], 310); // a sweep: 9 is past the window, 10 is not yet
        assert_eq!(d.len(), 2);
        dups(&mut d, &[4], 384); // 2 has expired, but the next sweep is due at 385
        assert_eq!(d.len(), 3);
        dups(&mut d, &[5], 385);
        assert_eq!(d.len(), 3, "2 swept");
    }

    #[test]
    fn past_the_cap_the_oldest_quarter_of_the_window_goes() {
        let mut d = Dedup::new(300, 3, 4);
        for (id, t) in [(1, 0), (2, 40), (3, 80), (4, 120), (5, 160)] {
            dups(&mut d, &[id], t);
        }
        assert_eq!(d.len(), 5, "at the cap nothing goes");
        dups(&mut d, &[6], 170); // over it: the oldest quarter of 170 s (ids before 42) goes
        assert_eq!(d.len(), 4);
        assert_eq!(dups(&mut d, &[1, 3], 170), [false, true]);
        assert_eq!(d.effective_window_s(170), 128);
    }

    /// Why: at its cap a stream's window lost a quarter of the time from its start, not from
    /// its oldest id. A burst (a market's open) holds seconds of ids in a window of minutes:
    /// on a real clock the cap stepped through the empty seconds before them, a walk of every
    /// id under the node's dedup lock at each batch, and dropped nothing for about 20 batches
    /// while the stream grew past its cap (features/dedup.feature: 4,000 ids at a cap of
    /// 1,000, a batch a second, kept them all). The first batch past it drops the oldest
    /// quarter of what the stream holds, as the cross-stream cap's `squeeze` does.
    #[test]
    fn past_its_cap_a_stream_drops_its_oldest_ids_at_the_next_batch_whatever_its_window() {
        let mut d = Dedup::new(300, 3, 10);
        let now = 1_765_000_000; // (a clock's seconds: the window starts far after 0)
        for t in 0..3 {
            dups(
                &mut d,
                &(t * 10..t * 10 + 10).collect::<Vec<u64>>(),
                now + t,
            );
        }
        assert_eq!(
            d.len(),
            20,
            "the oldest second's ids went at the third batch"
        );
        assert_eq!(d.capped, 10);
        assert_eq!(d.effective_window_s(now + 2), 1);
        // (still past it: this batch takes the next second's, and catches the newest)
        assert_eq!(dups(&mut d, &[0, 10, 20], now + 2), [false, false, true]);
    }

    #[test]
    fn recorded_ids_past_the_cap_lose_their_oldest_quarter() {
        let mut d = Dedup::new(300, 3, 100);
        assert!(d.is_empty());
        for i in 0..3 {
            d.record(&(i * 10..i * 10 + 10).collect::<Vec<u64>>(), 1 + i);
        }
        assert_eq!(d.len(), 30, "under the cap all are kept");
        assert!(!d.is_empty());
        d.record(&(30..100).collect::<Vec<u64>>(), 4);
        d.record(&[100], 5); // 100 pending: a quarter goes first
        assert_eq!(d.len(), 76);
        // and the window says so: part of second 3 went, so ids from second 4 on are kept
        assert_eq!(d.effective_window_s(5), 1);
        assert_eq!(
            dups(&mut d, &[24, 25, 30, 100], 5),
            [false, false, true, true]
        );
        // this second's ids are never dropped: within a second the cap is soft
        let mut d = Dedup::new(300, 3, 4);
        d.record(&[1, 2, 3, 4], 7);
        d.record(&[5], 7);
        assert_eq!(dups(&mut d, &[1, 5], 7), [true, true]);
    }

    #[test]
    fn a_node_that_only_replicates_a_stream_remembers_its_ids_for_the_window_only() {
        // A client sends a stream to its preferred node, so the other nodes only ever record
        // it and never check it. Their pending ids must expire with the window as checked ones
        // do: staging (2026-11-21) held up to the cap (8M ids, ~128 MiB) per replicated stream,
        // ids hours past any window, a replica's RAM growing until the pod's limit.
        let mut d = Dedup::new(300, 3, 1 << 30);
        for t in 0..1000u64 {
            d.record(&[t * 2, t * 2 + 1], t);
        }
        assert_eq!(
            d.len(),
            2 * 301,
            "the window's ids (seconds 699..=999), not all 2000"
        );
        assert_eq!(
            dups(&mut d, &[2 * 699, 2 * 698], 999),
            [true, false],
            "a takeover still catches what the window holds"
        );
    }

    #[test]
    fn streams_are_empty_until_an_id_is_recorded() {
        let mut s = Streams::new(300, 3, 100);
        assert!(s.is_empty());
        s.record("a", &[1], 1);
        assert!(!s.is_empty());
    }

    #[test]
    #[should_panic(expected = "only u64 keys")]
    fn the_pass_through_hasher_takes_only_u64_digests() {
        // another key type would be hashed by `write`, which would put every key in one bucket
        Pass::default().write(b"x");
    }
}

/// Model-based test: random checks and records over a nondecreasing clock against a map of
/// each id's last-kept second. A duplicate is never claimed for an id not kept within the
/// window, and every id kept within `effective_window_s` is caught.
#[cfg(test)]
mod model {
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashMap;

    #[derive(Clone, Debug)]
    enum Op {
        Check(Vec<u64>),
        Record(Vec<u64>),
        Tick(u64),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let ids = prop::collection::vec(0u64..24, 1..4);
        prop::collection::vec(
            prop_oneof![
                4 => ids.clone().prop_map(Op::Check),
                2 => ids.prop_map(Op::Record),
                2 => (0u64..6).prop_map(Op::Tick),
            ],
            1..80,
        )
    }

    proptest! {
        /// Why: the index's map takes an id's digest (xxh3, spread already) as its hash. A
        /// hasher that gave every digest the same hash would put every id in one bucket: each
        /// lookup a walk of all of them, at a million ids a stream.
        #[test]
        fn the_index_hashes_a_digest_to_itself(d in any::<u64>()) {
            use std::hash::BuildHasher;
            prop_assert_eq!(BuildHasherDefault::<Pass>::default().hash_one(d), d);
        }

        /// Why: memory grew from 240 MiB to 1.6 GiB a node and `icecore_dedup_entries` could not
        /// say why: it summed the checked streams' index with the ids replicas only recorded
        /// (which never expired). The split says which, and the memory is what the
        /// indexes hold on to, at least an entry's bytes each, and nothing once a sweep drops
        /// every idle stream.
        #[test]
        fn the_entries_split_into_indexed_and_recorded_and_memory_covers_them(
            ops in prop::collection::vec((0usize..2, ops()), 1..4),
        ) {
            let mut s = Streams::new(30, 3, 1000);
            let (mut now, mut dup) = (100, vec![]);
            let streams = ["a", "b"];
            for (st, ops) in ops {
                for op in ops {
                    let (indexed, _) = s.entries();
                    match op {
                        Op::Check(ids) => {
                            s.check(streams[st], &ids, now, &mut dup);
                            let d = &s.by_stream[streams[st]];
                            prop_assert_eq!(d.pending.len(), 0, "a check indexes what was recorded");
                            prop_assert!(s.entries().0 > 0);
                        }
                        Op::Record(ids) => {
                            s.record(streams[st], &ids, now);
                            let d = &s.by_stream[streams[st]];
                            prop_assert!(d.pending.len() >= ids.len(), "recorded ids wait for a check");
                            prop_assert_eq!(s.entries().0, indexed);
                        }
                        Op::Tick(t) => now += t,
                    }
                    let (i, p) = s.entries();
                    prop_assert_eq!((i + p) as usize, s.len());
                    let held = 16 * s.len() + s.by_stream.len() * std::mem::size_of::<Dedup>();
                    prop_assert!(s.memory_bytes() >= held as u64);
                    // what it counts: each stream's name, its index, a slot and a control byte
                    // for each entry the map has room for, and the deque's room
                    let room: usize = (s.by_stream.iter())
                        .map(|(n, d)| n.capacity() + std::mem::size_of::<Dedup>()
                            + 17 * d.seen.capacity() + 16 * d.pending.capacity())
                        .sum();
                    prop_assert_eq!(s.memory_bytes(), room as u64);
                }
            }
            s.sweep(now + 31);
            prop_assert_eq!(s.entries(), (0, 0));
            prop_assert_eq!(s.memory_bytes(), 0);
        }
    }

    proptest! {
        /// Why: `dedup_max_entries` bounds one stream, and a node with dedup on held ids for
        /// every stream it took within the window: unbounded across streams (docs/MEMORY.md).
        /// Past `dedup_max_total_entries` every stream's oldest quarter goes, as one stream's
        /// at its own cap (the windows shorten, memory does not grow): the count it keeps is
        /// exact, the ids it keeps stay within the cap after every check and record, the
        /// current second's too (a release node takes millions of ids a second: a soft edge
        /// there was no bound, 4.9 million ids against a cap of 1.2 million), and no id is
        /// ever claimed a duplicate it was not.
        #[test]
        fn past_the_cross_stream_cap_every_stream_s_window_shortens_and_none_lies(
            total in 1usize..24,
            ops in prop::collection::vec((0usize..4, ops()), 1..6),
        ) {
            let mut s = Streams::new(30, 3, 1 << 20).capped(total);
            let mut last: HashMap<(usize, u64), u64> = HashMap::new();
            let (mut now, mut dup) = (100, vec![]);
            let names = ["a", "b", "c", "d"];
            for (st, ops) in ops {
                for op in ops {
                    match op.clone() {
                        Op::Check(ids) => {
                            s.check(names[st], &ids, now, &mut dup);
                            for (&h, &got) in ids.iter().zip(&dup) {
                                let within = last.get(&(st, h)).is_some_and(|&t| t + 30 >= now);
                                prop_assert!(!got || within, "id {} of {} claimed at {}", h, st, now);
                                if !got {
                                    last.insert((st, h), now);
                                }
                            }
                        }
                        Op::Record(ids) => {
                            s.record(names[st], &ids, now);
                            for h in ids {
                                last.insert((st, h), now);
                            }
                        }
                        Op::Tick(t) => now += t,
                    }
                    prop_assert_eq!(s.total, s.len(), "the count it keeps");
                    // (as of the last check or record: the cap is kept as ids come)
                    prop_assert!(s.len() <= total, "{} ids kept past a cap of {}", s.len(), total);
                }
            }
            s.forget("a");
            prop_assert_eq!(s.total, s.len());
            s.sweep(now + 31);
            prop_assert_eq!(s.total, 0);
        }

        /// Why: a burst (a market's open) past `dedup_max_entries` on one stream drops the
        /// oldest quarter of its ids, and a resend of one of them is new to the write path.
        /// The cross-stream cap's drops were counted (`icecore_dedup_capped_ids_total`) and a
        /// stream's own were not: its window shortened with nothing to say so but the
        /// shortest window of any stream (features/dedup.feature). Every id a stream's cap
        /// drops within the window is counted, once: what it keeps and what the caps dropped
        /// are every id it took (a window nothing expires in), checked or recorded, the
        /// current second's soft edge included.
        #[test]
        fn past_a_stream_s_own_cap_every_id_it_drops_is_counted(
            cap in 1usize..16,
            ops in prop::collection::vec((0usize..2, any::<bool>(), 1usize..6, 0u64..3), 1..60),
        ) {
            let mut s = Streams::new(1 << 30, 3, cap);
            let (mut now, mut next, mut dup) = (100, 0u64, vec![]);
            for (st, check, n, tick) in ops {
                let ids: Vec<u64> = (next..next + n as u64).collect();
                next += n as u64;
                match check {
                    true => s.check(["a", "b"][st], &ids, now, &mut dup),
                    false => s.record(["a", "b"][st], &ids, now),
                }
                let (window, second) = s.capped;
                prop_assert_eq!(second, 0, "no cross-stream cap");
                prop_assert_eq!(s.len() as u64 + window, next, "kept and dropped");
                now += tick;
            }
        }

        /// Why (DedupGap's `release`): the ids of a batch stranded past a gap leave the
        /// window, no duplicates from then; the stream's others stay duplicates and expire with
        /// the window as before, and the count the cap keeps stays exact.
        #[test]
        fn released_ids_leave_the_window_and_the_rest_expire_as_before(
            ids in prop::collection::hash_set(0u64..64, 1..12),
            cut in 0usize..12,
        ) {
            let ids: Vec<u64> = ids.into_iter().collect();
            let (gone, kept) = ids.split_at(cut.min(ids.len()));
            let mut s = Streams::new(30, 3, 1 << 20);
            s.record("a", &ids, 100);
            s.release("a", gone);
            prop_assert_eq!(s.total, s.len(), "the count it keeps");
            let mut dup = vec![];
            s.check("a", &ids, 101, &mut dup);
            for (h, &got) in ids.iter().zip(&dup) {
                prop_assert_eq!(got, kept.contains(h), "id {}", h);
            }
            s.sweep(101 + 31);
            prop_assert_eq!((s.total, s.len()), (0, 0));
        }
    }

    /// Why: a stream past its own cap says so in the log at most once a minute (`counted`),
    /// and only when its cap took ids: a batch that takes none says nothing, and a warning a
    /// batch would flood the log through a market's open (mutants of `counted`'s condition).
    #[test]
    fn a_stream_s_own_cap_is_said_once_a_minute_and_only_when_it_took_ids() {
        let mut s = Streams::new(300, 3, 2);
        let mut dup = vec![];
        let now = 1_765_000_000;
        s.check("a", &[1, 2], now, &mut dup);
        s.check("a", &[3], now + 1, &mut dup);
        assert_eq!(
            (s.capped.0, s.warned_window_s),
            (0, None),
            "nothing taken, nothing said"
        );
        s.check("a", &[4], now + 2, &mut dup); // past the cap: ids go
        let first = s.capped.0;
        assert!(first > 0);
        assert_eq!(s.warned_window_s, Some(now + 2));
        s.check("a", &[5], now + 30, &mut dup);
        s.check("a", &[6], now + 31, &mut dup); // taken again within the minute: not said
        assert!(s.capped.0 > first);
        assert_eq!(s.warned_window_s, Some(now + 2));
        let second = s.capped.0;
        s.check("a", &[7], now + 62, &mut dup);
        s.check("a", &[8], now + 62, &mut dup); // a minute on: said again
        assert!(s.capped.0 > second);
        assert_eq!(s.warned_window_s, Some(now + 62));
        let mut b = Streams::new(300, 3, 100);
        b.check("b", &[1], now, &mut dup);
        b.check("b", &[2], now + 400, &mut dup); // (expired by the window, not the cap)
        assert_eq!((b.capped.0, b.warned_window_s), (0, None));
    }

    /// Why: an id the window expired is not one the cap dropped (`sweep`'s `floor`): an id of
    /// the second just before the window's start, swept as the cap bites, is not counted.
    #[test]
    fn an_id_the_window_expired_is_not_counted_as_the_cap_s() {
        let (mut d, mut dup) = (Dedup::new(10, 0, 1), vec![]);
        d.check(&[1], 100, &mut dup);
        d.check(&[2], 105, &mut dup);
        d.check(&[3], 111, &mut dup); // past the cap: 1 (of 100, the window from 101) expired
        assert_eq!((d.capped, d.len()), (0, 2));
    }

    /// Why: the cap bounds memory, not only a count. A stream's map keeps its capacity when
    /// entries go, so a cap that emptied 4,000 streams' maps of 2,000 ids each left 240 MB of
    /// slots for no id (the `@memory` scenario of dedup ids on many streams): a map the cap
    /// squeezes gives its room back.
    #[test]
    fn what_the_cross_stream_cap_takes_it_gives_back() {
        let mut s = Streams::new(600, 3, 1 << 20).capped(1000);
        let mut dup = vec![];
        for j in 0..100u64 {
            let ids: Vec<u64> = (0..200).map(|i| j << 32 | i).collect();
            match j % 2 {
                // (a replica's recorded ids wait in a deque: its room is given back too)
                0 => s.check(&format!("s{j}"), &ids, 100 + j, &mut dup),
                _ => s.record(&format!("s{j}"), &ids, 100 + j),
            }
        }
        assert!(s.len() <= 1000 + 200, "{}", s.len());
        // (a map's `capacity` drops as its removed slots stay allocated, as tombstones: a map
        // the cap emptied holds none only once it is shrunk)
        let emptied = (s.by_stream.values()).filter(|d| d.is_empty()).count();
        assert!(emptied >= 90, "{emptied} of 100 streams emptied");
        for d in s.by_stream.values().filter(|d| d.is_empty()) {
            assert_eq!(d.seen.capacity(), 0, "room held for no id");
            assert_eq!(d.pending.capacity(), 0, "room held for no recorded id");
        }
    }

    /// Why: a squeeze walks every id. Once the current second's alone passed the cap, each
    /// later batch of that second walked them all again (a restart's rebuild, all in one
    /// second: quadratic, minutes at a 1.2M cap); and a squeeze from an index's oldest
    /// possible second, not its oldest id's, took a pass per empty step. Now a pass that
    /// finds nothing older takes whole indexes down to three quarters of the cap: the next
    /// pass is a quarter of the cap's ids away, linear in the ids.
    #[test]
    fn past_the_cap_within_one_second_a_squeeze_is_not_walked_again() {
        let mut s = Streams::new(600, 3, 1 << 20).capped(100);
        for j in 0..1000u64 {
            s.record(&format!("s{}", j % 10), &[j], 500);
        }
        // (one pass per quarter of the cap's ids, ~27 here; before: 621 with the cap made hard
        // alone, one a call)
        assert!(s.squeezes < 64, "{} squeezes in one second", s.squeezes);
        // every id the cap took is counted, once (`icecore_dedup_capped_ids_total`): all of
        // one second, so the indexes' (`capped.1`)
        let (window, second) = s.capped;
        assert_eq!(
            s.len() as u64 + window + second,
            1000,
            "{:?} of 1000",
            s.capped
        );
        assert!(second > 0, "{:?}", s.capped);
        s.record("s0", &[5000], 501);
        assert!(
            s.len() <= 101,
            "the next second takes the last one's: {}",
            s.len()
        );
    }

    fn run(window: u64, cap: usize, ops: Vec<Op>) -> Result<(), TestCaseError> {
        run_from(100, window, cap, ops)
    }

    fn run_from(start: u64, window: u64, cap: usize, ops: Vec<Op>) -> Result<(), TestCaseError> {
        let mut d = Dedup::new(window, 0, cap);
        let mut last: HashMap<u64, u64> = HashMap::new();
        let mut now = start;
        let mut dup = vec![];
        for op in ops {
            match op {
                Op::Tick(dt) => now += dt,
                Op::Record(ids) => {
                    d.record(&ids, now);
                    for h in ids {
                        last.insert(h, now);
                    }
                }
                Op::Check(ids) => {
                    d.check(&ids, now, &mut dup);
                    let eff = d.effective_window_s(now);
                    for (&h, &got) in ids.iter().zip(&dup) {
                        let seen = last.get(&h).copied();
                        let within = seen.is_some_and(|t| t + window >= now);
                        prop_assert!(!got || within, "id {} claimed a duplicate at {}", h, now);
                        if cap >= 1 << 20 {
                            prop_assert_eq!(got, within, "id {} at {}", h, now);
                        } else if seen.is_some_and(|t| t + eff >= now) {
                            prop_assert!(
                                got,
                                "id {} kept at {:?} within {}s missed at {}",
                                h,
                                seen,
                                eff,
                                now
                            );
                        }
                        if !got {
                            last.insert(h, now);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Why: a stream idle past the window leaves its index to keep RAM per stream bounded; no
    /// answer may change for it: per stream, exact against the reference, sweeps or not.
    fn streams(window: u64, ops: Vec<(usize, Op, bool)>) -> Result<(), TestCaseError> {
        let mut d = Streams::new(window, 3, 1 << 20);
        let mut last: HashMap<(usize, u64), u64> = HashMap::new();
        // the last second each stream was asked or told of an id
        let mut used: HashMap<usize, u64> = HashMap::new();
        let (mut now, mut dup) = (100, vec![]);
        let name = |s: usize| ["a", "b", "c"][s];
        for (s, op, sweep) in ops {
            match op {
                Op::Tick(dt) => now += 3 * dt,
                Op::Record(ids) => {
                    used.insert(s, now);
                    d.record(name(s), &ids, now);
                    last.extend(ids.into_iter().map(|h| ((s, h), now)));
                }
                Op::Check(ids) => {
                    used.insert(s, now);
                    d.check(name(s), &ids, now, &mut dup);
                    for (&h, &got) in ids.iter().zip(&dup) {
                        let within = last.get(&(s, h)).is_some_and(|&t| t + window >= now);
                        prop_assert_eq!(got, within, "{} id {} at {}", name(s), h, now);
                        if !got {
                            last.insert((s, h), now);
                        }
                    }
                }
            }
            if sweep {
                d.sweep(now);
                // swept: only streams used within the window are left
                let live = used.values().filter(|&&t| t + window >= now).count();
                prop_assert_eq!(d.by_stream.len(), live);
            }
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn streams_idle_past_the_window_leave_ram_and_answer_as_before(
            window in 1u64..12,
            ops in prop::collection::vec((0usize..3, ops().prop_map(|v| v[0].clone()), any::<bool>()), 1..80),
        ) {
            streams(window, ops)?;
        }

        #[test]
        fn without_the_cap_dedup_is_exact(window in 1u64..12, ops in ops()) {
            run(window, 1 << 20, ops)?;
        }

        /// Why: the index keeps a second in a u32. The clock's own second passes u32::MAX in
        /// 2106 (or now, on a clock set far ahead): kept as is, `+ 1` overflowed there (a panic)
        /// and past it every id read as old, so a resend was stored twice. Whatever second the
        /// node starts at, dedup is exact.
        #[test]
        fn dedup_is_exact_whatever_second_the_clock_reads(
            start in prop_oneof![
                Just(u32::MAX as u64 - 40), Just(u32::MAX as u64), Just(1u64 << 33),
                0u64..1 << 40,
            ],
            window in 1u64..12, ops in ops(),
        ) {
            run_from(start, window, 1 << 20, ops)?;
        }

        #[test]
        fn at_the_cap_dedup_is_sound_and_keeps_its_effective_window(
            window in 1u64..12, cap in 1usize..8, ops in ops(),
        ) {
            run(window, cap, ops)?;
        }
    }
}

/// The node's dedup secret (the Seed model in crates/models/src/seed.rs).
#[cfg(test)]
mod props_seed {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: an id's digest under a public seed (the stream's name) is anyone's to compute,
        /// so a producer can craft two ids of one digest and drop another's event. A node
        /// seeds every stream by a secret of its own, drawn at its start and never sent or
        /// stored: two nodes (or two starts of one) hash the same id in the same stream
        /// differently, one node hashes it the same every time (a retry is met), and none
        /// hashes it as the stream's name alone would.
        #[test]
        fn two_nodes_hash_the_same_id_differently(
            a in any::<u64>(),
            b in any::<u64>(),
            key in prop::collection::vec(any::<u8>(), 1..64),
        ) {
            prop_assume!(a != b);
            let of = |secret| digest(stream_seed_by(secret, "acme/s"), &key);
            prop_assert_eq!(of(a), of(a));
            prop_assert_ne!(of(a), of(b));
            prop_assert_eq!(stream_seed("acme/s"), stream_seed_by(secret(), "acme/s"));
            prop_assert_ne!(stream_seed("acme/s"), xxhash_rust::xxh3::xxh3_64(b"acme/s"));
            prop_assert_ne!(stream_seed("acme/s"), stream_seed("bolt/s"));
        }
    }

    /// The test hook: a secret fixed before the node first draws one, and only then.
    #[test]
    fn a_secret_is_fixed_only_before_it_is_drawn() {
        let fixed = fix_secret(7);
        assert_eq!(secret() == 7, fixed);
        assert!(!fix_secret(8));
        assert_ne!(secret(), 8);
    }
}
