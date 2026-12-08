//! Retention: trims, kept checkpoints, floors and deletes, and the streams list.

use super::*;

impl Store {
    /// Forgets every batch below the log's new first LSN (retention).
    pub fn trim(&self, floor: Lsn) {
        let mut g = self.inner.lock();
        // (the node cap cuts any stream: every waiting feed looks again)
        self.watchers.lock().iter().for_each(|(s, w)| w.fire(s));
        let inner = &mut *g;
        let r = &self.reader;
        inner.contiguous = inner.contiguous.max(floor);
        // (what a delete doomed below the floor is off the disk)
        inner.doomed.retain(|&l, _| l >= floor);
        let mut bases: Vec<(Lsn, Lsn)> = inner
            .streams
            .values()
            .flat_map(|s| s.cold.iter().map(|(&b, cs)| (b, cs.end)))
            .filter(|&(b, _)| b < floor)
            .collect();
        // whole segments of dormant streams too: their totals go now
        bases.extend(inner.segs.range(..floor).map(|(&b, &(end, _))| (b, end)));
        bases.sort_unstable();
        bases.dedup();
        // a floor inside a segment (the node drops whole ones; tests) cuts dormant streams too
        if bases.iter().any(|&(_, end)| end > floor) {
            let mut names = vec![];
            let read = self.db.each(|n, _| names.push(n.to_string()));
            read.unwrap_or_else(|e| tracing::error!("{e}"));
            for name in names {
                self.wake(inner, &name, false);
            }
        }
        // a segment the floor cuts through: its batches below the floor, read at the old floor
        let mut cut = vec![];
        for &(base, _) in bases.iter().filter(|&&(_, end)| end > floor) {
            for s in inner
                .streams
                .values()
                .filter(|s| s.cold.contains_key(&base))
            {
                match inner.seg_recs(r, s, base) {
                    Ok(v) => cut.extend(v.into_iter().filter(|x| x.lsn < floor)),
                    Err(e) => tracing::error!("reading the index of segment at {base}: {e}"),
                }
            }
        }
        // then the floor, before anything is forgotten: a log's gap below what it holds goes
        // with what it forgot (`below_held`), which it reads at the floor, as a restart does
        // (`model_dormant`: one read below the new floor kept the gap the restart closed)
        inner.floor = inner.floor.max(floor);
        let gone: Vec<Lsn> = inner.order.range(..floor).map(|(&l, _)| l).collect();
        for lsn in gone {
            inner.forget(r, lsn);
        }
        for (base, end) in bases {
            if end <= floor {
                inner.drop_segment(r, base);
            }
        }
        for x in cut {
            inner.forget_cold(r, x);
        }
        let kept = Arc::make_mut(&mut inner.dead).split_off(&floor);
        inner.dead = Arc::new(kept);
    }

    /// One stream's own retention: drops its oldest batches while it holds more than
    /// `max_bytes`, or while they are older than `max_age_ms` at `now_ms`. Returns how many.
    pub fn trim_stream(
        &self,
        stream: &str,
        max_bytes: Option<u64>,
        max_age_ms: Option<u64>,
        now_ms: u64,
    ) -> usize {
        let mut g = self.inner.lock();
        // (a dormant stream with nothing due stays out of RAM: every fetch of a peer's
        // repair expires its stream first)
        let quiet = |v: &Inner| !v.due(stream, max_bytes, max_age_ms, now_ms);
        if self.asleep(&g, &any_log(stream)).is_some_and(|v| quiet(&v)) {
            return 0;
        }
        self.wake(&mut g, stream, false);
        if quiet(&g) {
            return 0;
        }
        // (an owned stream's checkpoint and what follows it stay: a batch that ends past it;
        // read under the lock the trim holds, so a pin made before it is seen)
        let keep = g.kept_from(stream);
        let n = g.trim_while(&self.reader, stream, |bytes, x| {
            let due = max_bytes.is_some_and(|m| bytes > m)
                || max_age_ms.is_some_and(|a| now_ms.saturating_sub(x.time) > a);
            due && x.first + x.e.count as u64 <= keep
        });
        // a feed that waited for a batch retention just took reads on from the trim
        if let Some(w) = self.watchers.lock().get(stream).filter(|_| n > 0) {
            w.fire(stream);
        }
        n
    }

    /// Owned stream `stream`'s checkpoint is at sequence number `ckpt` (None: it has none):
    /// its retention (`trim_stream`) keeps the log from the batch that holds it. Limitation: one
    /// number a stream, any of its logs (a writer log beside the owner's is kept the same);
    /// packs', extents' and compaction's retention do not look (`LocalNode::owned_control`
    /// refuses an owner on those classes).
    pub fn keep(&self, stream: &str, ckpt: Option<u64>) {
        let mut g = self.inner.lock();
        match ckpt {
            Some(c) => g.keep.insert(stream.into(), c),
            None => g.keep.remove(stream),
        };
    }

    /// Whether this node holds `log`'s sequence number `k` as retention left it (its first
    /// batch here starts at or before it), and if so retention keeps the stream from `k` on as
    /// well as from what it kept already: one step under the lock retention trims under (model
    /// rule `ckpt_held`), so a trim never takes `k` between the look and the pin. A node that
    /// never held `k` says no. `Store::keep` then sets what the copy took.
    pub fn pin(&self, log: &LogId, k: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        let mut first = None;
        let read = g.log(log).map(|(ix, _)| ix).map(|ix| {
            g.log_from(&self.reader, ix, (0, u64::MAX), |seq, e| {
                first = e.durable().then_some(seq);
                first.is_none()
            })
        });
        let held = matches!(read, Some(Ok(()))) && first.is_some_and(|f| f <= k);
        if held {
            let at = g.keep.entry(log.stream.clone()).or_insert(k);
            *at = (*at).min(k);
        }
        held
    }

    /// Where retention keeps owned stream `stream` from (`keep`, `pin`), if anywhere.
    pub fn kept(&self, stream: &str) -> Option<u64> {
        self.inner.lock().keep.get(stream).copied()
    }

    /// Deletes the stream below `epoch`: every writer log of it with a lower epoch, for good
    /// (see `Inner::set_floor`). Returns how many batches it forgot. A delete is a record of
    /// the floors' stream (`FLOORS`), which every node applies when it becomes durable there;
    /// the node that accepted it also calls this once the record is acknowledged, as its own
    /// copy may still be on its way to the log.
    pub fn set_floor(&self, stream: &str, epoch: u64) -> usize {
        (self.inner.lock()).set_floor(&self.db, &self.reader, stream, epoch, now_ms())
    }

    /// The highest LSN the log must be rewritten past by now: what deletes made at or before
    /// `before` (ms) doom (`Node::retain_segments`). None: nothing.
    pub fn doomed_to(&self, before: u64) -> Option<Lsn> {
        let g = self.inner.lock();
        if before == u64::MAX {
            return g.doomed.last_key_value().map(|x| *x.0);
        }
        (g.doomed.iter())
            .take_while(|x| *x.1 <= before)
            .last()
            .map(|x| *x.0)
    }

    /// When the oldest delete was made whose bytes this node's disk may still hold (ms): in
    /// its log, or in a spare or the active segment's tail not scrubbed since.
    pub fn oldest_doomed(&self) -> Option<u64> {
        let g = self.inner.lock();
        let step = g.doomed.values().next().copied();
        [step, g.residue].into_iter().flatten().min()
    }

    /// Since when the spares and the active segment's tail are to be scrubbed (ms).
    pub fn residue(&self) -> Option<u64> {
        self.inner.lock().residue
    }

    /// The spares and the active segment's tail were scrubbed (`Wal::scrub`) after the
    /// residue was `seen`: a delete made since is still to scrub for.
    pub fn scrubbed(&self, seen: Option<u64>) {
        let mut g = self.inner.lock();
        if g.residue == seen {
            g.residue = None;
        }
    }

    /// The deletes the log still holds a record of: each stream, the epoch it is deleted
    /// below and when (ms: `floors_in`), what `reapply_floors` applies again at a start.
    pub fn deletes(&self) -> anyhow::Result<Vec<(String, u64, u64)>> {
        let mut out = vec![];
        for lsn in self.lsns(FLOORS) {
            out.extend(floors_in(&self.floors_at(lsn)?));
        }
        Ok(out)
    }

    /// A restore says the log begins at `seq` (`archive::restore`: the archive holds nothing
    /// of it below, since the node that archived it had trimmed it to there): its trimmed
    /// floor is raised to `seq`, so a reader from the start begins there and no repair waits
    /// for what no node holds. Only where this node holds the log and nothing of it below
    /// `seq`: a batch another node's chunks brought stays, and its own trim says where the
    /// log begins. Not a deleted log. False: nothing changed.
    pub fn start_at(&self, log: &LogId, seq: u64) -> bool {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        // (a stream whose summary does not read is told nothing)
        let woke = inner.wake(&self.db, &self.reader, &log.stream, false);
        let Some((ix, l)) = inner.log(log).filter(|_| woke.is_ok()) else {
            return false;
        };
        let below = l.trimmed;
        if below >= seq
            || log.epoch < inner.epoch_floor(&log.stream)
            || !matches!(inner.overlap(&self.reader, ix, below, seq), Ok(None))
        {
            return false;
        }
        inner.trim_log(&self.reader, ix, 0, seq);
        true
    }

    /// An owner says retention took the log below `seq` at the node it fetches from (F1-2,
    /// `Control::Own`'s `gone`; model `skip_trimmed`): each range below `seq` this node lacks
    /// is gone here too, as if it had held those batches and dropped them, so the log is
    /// contiguous to `seq` and repair asks no peer for them. What it holds below stays; a
    /// deleted log is left as it is. It lasts as a trim does: in the stream's summary
    /// (`log_sum`) from its next checkpoint or eviction; a crash before that forgets it, and
    /// the node then says less than it holds (which no owner takes for more) until an owner
    /// tells it again.
    pub fn gone_below(&self, log: &LogId, seq: u64) {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        if inner.wake_log(&self.db, &self.reader, log, false).is_err()
            || log.epoch < inner.epoch_floor(&log.stream)
        {
            return;
        }
        let ix = inner.intern(log);
        inner.join(ix);
        loop {
            let lo = inner.logs[ix as usize].contiguous();
            // up to the next batch it holds (`trim_log` moves the log's end on past it); an
            // index that does not read: nothing more goes, and the node says what it holds
            let next = inner.overlap(&self.reader, ix, lo, seq);
            let hi = next.map_or(lo, |n| n.map_or(seq, |(first, _)| first));
            if hi <= lo {
                return;
            }
            inner.trim_log(&self.reader, ix, lo, hi);
        }
    }

    /// The epoch the stream is deleted below (0: never deleted, or its summary does not read).
    /// From its summary if it is out of RAM, where it stays.
    pub fn floor(&self, stream: &str) -> u64 {
        let g = self.inner.lock();
        (self.floor_of(&g, stream, &mut HashMap::new())).map_or(0, |f| f.1)
    }

    /// The names of the streams that hold something here and start with `prefix`, in order,
    /// after `after`: at most `limit`, and whether there are more. A deleted stream, one given
    /// up and one whose every batch retention took hold nothing and are not named. The node's
    /// own streams (`__...`) are named only under a prefix that says so.
    ///
    /// A stream out of RAM is named by its summary and is not loaded: one whose every batch
    /// is past its age limit (`age`: the limit of a stream's class, at `now_ms`) is not
    /// named; its own retention takes it when it is next loaded. (One over a size limit is
    /// named: what a trim would leave of it is not in its summary.)
    ///
    /// Not a snapshot: a stream created or deleted while a caller pages may or may not show.
    /// A stream is never missed for moving in or out of RAM meanwhile: the streams in RAM are
    /// looked at first, a stream leaves RAM only once its summary is written, and one that
    /// wakes keeps its summary. Limitation: looks at every stream in RAM a call (they are
    /// bounded by `hot_streams_bytes`), and decodes the summaries of streams that hold
    /// nothing or have expired on its way (one read each, no index and nothing kept); an
    /// ordered index of the names that hold something if a listing ever shows in a profile.
    pub fn streams(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
        age: impl Fn(&str) -> Option<u64>,
        now_ms: u64,
    ) -> anyhow::Result<(Vec<String>, bool)> {
        let wanted = |n: &str| {
            n > after && n.starts_with(prefix) && (prefix.starts_with("__") || !n.starts_with("__"))
        };
        let ram: BTreeMap<String, bool> = {
            let g = self.inner.lock();
            (g.streams.iter())
                .filter(|(n, _)| wanted(n))
                .map(|(n, s)| (n.clone(), s.bytes > 0))
                .collect()
        };
        let floor = self.inner.lock().floor;
        let mut names: BTreeSet<String> = (ram.iter())
            .filter(|(_, holds)| **holds)
            .map(|(n, _)| n.clone())
            .take(limit + 1)
            .collect();
        // the summaries, from the first name the prefix admits (no name before it has it)
        let mut found = 0;
        let mut visit = |n: &str, s: StreamSum| {
            let holds = retained(&s, floor) > 0 && !expired(&s, floor, age(n), now_ms);
            if wanted(n) && !ram.contains_key(n) && holds {
                names.insert(n.to_string());
                found += 1;
            }
            n.starts_with(prefix) && found <= limit
        };
        let from = if prefix > after {
            // the scan starts after `from`, and the prefix may itself be a stream's name
            if let Some(s) = self.db.stream(prefix).map_err(anyhow::Error::msg)? {
                visit(prefix, s);
            }
            prefix
        } else {
            after
        };
        self.db
            .after(from, &mut visit)
            .map_err(anyhow::Error::msg)?;
        let more = names.len() > limit;
        Ok((names.into_iter().take(limit).collect(), more))
    }

    /// The streams with `prefix` that hold something here, and the bytes of their batches.
    /// A sample for the usage meter: no stream is loaded for it. A stream out of RAM is read
    /// from its summary, less the segments the node dropped since (`retained`), and counts
    /// nothing once its every batch is past its age limit (`age`: its class's, at `now_ms`;
    /// `expired`): the passes trim only streams in RAM, and what an idle session holds past
    /// its limit is gone to every reader and is not a tenant's to pay for.
    /// Limitation: one read of each of the prefix's summaries a sample; keep a total per prefix
    /// and segment when a tenant's streams on a node make an hourly scan matter.
    pub fn stored(
        &self,
        prefix: &str,
        age: impl Fn(&str) -> Option<u64>,
        now_ms: u64,
    ) -> anyhow::Result<(u64, u64)> {
        let (ram, floor): (BTreeMap<String, u64>, Lsn) = {
            let g = self.inner.lock();
            let ram = g.streams.iter().filter(|(n, _)| n.starts_with(prefix));
            (ram.map(|(n, s)| (n.clone(), s.bytes)).collect(), g.floor)
        };
        let mut all: Vec<u64> = ram.values().copied().collect();
        let mut visit = |n: &str, s: StreamSum| {
            if n.starts_with(prefix) && !ram.contains_key(n) && !expired(&s, floor, age(n), now_ms)
            {
                all.push(retained(&s, floor));
            }
            n.starts_with(prefix)
        };
        // (the scan starts after the prefix, which may itself be a stream's name)
        if let Some(s) = self.db.stream(prefix).map_err(anyhow::Error::msg)? {
            visit(prefix, s);
        }
        self.db
            .after(prefix, &mut visit)
            .map_err(anyhow::Error::msg)?;
        let held = all.iter().filter(|b| **b > 0);
        Ok((held.count() as u64, all.iter().sum()))
    }

    /// Whether the stream may hold a batch past `max_age_ms` (`trim_stream`'s own first look).
    pub fn due(&self, stream: &str, max_age_ms: u64, now_ms: u64) -> bool {
        let mut g = self.inner.lock();
        // (a dormant stream's by its summary, where it stays: `trim_stream`)
        if let Some(v) = self.asleep(&g, &any_log(stream)) {
            return v.due(stream, None, Some(max_age_ms), now_ms);
        }
        self.wake(&mut g, stream, false);
        g.due(stream, None, Some(max_age_ms), now_ms)
    }

    /// `trim_stream` by age, but of each writer log only the batches that end at or before
    /// `below[log]` (a log `below` does not name keeps everything): retention on an extents
    /// stream, which cuts a log only where an arena starts (`node::extents::trim_arenas`). The
    /// batches go oldest first, and the first that stays ends the trim.
    pub fn trim_stream_below(
        &self,
        stream: &str,
        max_age_ms: u64,
        now_ms: u64,
        below: &BTreeMap<LogId, u64>,
    ) -> usize {
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, false);
        let below: HashMap<u32, u64> = (below.iter())
            .filter_map(|(log, seq)| Some((*g.ix.get(log)?, *seq)))
            .collect();
        let n = g.trim_while(&self.reader, stream, |_, x| {
            let end = x.first + x.e.count as u64;
            now_ms.saturating_sub(x.time) > max_age_ms
                && end <= below.get(&x.ix).copied().unwrap_or(0)
        });
        if let Some(w) = self.watchers.lock().get(stream).filter(|_| n > 0) {
            w.fire(stream);
        }
        n
    }

    /// When the newest batch of a writer log was appended here, if the node holds it in RAM
    /// (None: it holds none of the log in RAM, nothing of it, or the batches it holds in RAM
    /// are not the log's last: an old one the cleaner copied forward is back in RAM with its
    /// first append's time (`moved`) while the newest is in an absorbed segment).
    pub fn log_newest_ms(&self, log: &LogId) -> Option<u64> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        let l = &g.logs[*g.ix.get(log)? as usize];
        let (first, newest) = l.batches.iter().next_back()?;
        if first + newest.count as u64 != l.high {
            return None;
        }
        g.streams.get(&log.stream)?.order.get(&newest.lsn).copied()
    }
}
