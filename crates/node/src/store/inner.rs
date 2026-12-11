//! `Inner`, the store's state under its lock: the logs' indexes, waking and retiring them, trims and floors.

use super::*;

impl Inner {
    /// The newest epoch of `writer` in `stream` (awake) that this node holds a durable batch of,
    /// in RAM or retired (0: none): an older one takes no new batch here (the
    /// CursorBound model, Fence). Its logs' frontiers and records are on disk, so a restart
    /// gives the same; looked up once a wake, then raised by `index`.
    pub(super) fn newest(&mut self, db: &Db, stream: &str, writer: &str) -> Res<u64> {
        let Some(s) = self.streams.get(stream) else {
            return Ok(0);
        };
        if let Some(&e) = s.newest.get(writer) {
            return Ok(e);
        }
        // (a deleted incarnation's epochs, below the floor, fence nothing: a restart forgets them)
        let floor = s.epoch_floor;
        let id = |epoch| LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch,
        };
        // (the writer's logs in RAM: a log in `ix` that is not its stream's holds nothing)
        let logs = self.ix.range(id(0)..=id(u64::MAX));
        let logs = logs.map(|(_, &ix)| &self.logs[ix as usize]);
        #[cfg(test)]
        let logs = logs.inspect(|_| self.newest_visits.set(self.newest_visits.get() + 1));
        let held = logs.filter(|l| l.high > 0 && l.id.epoch >= floor);
        let mut e = held.map(|l| l.id.epoch).max().unwrap_or(0);
        if s.retired {
            let mut prefix = retired_prefix(stream);
            prefix.extend_from_slice(&(writer.len() as u16).to_le_bytes());
            prefix.extend_from_slice(writer.as_bytes());
            for (_, l, at) in db.retired_from(&prefix).map_err(corrupt)? {
                if at == s.since && l.writer == writer && l.epoch >= floor {
                    e = e.max(l.epoch);
                }
            }
        }
        let s = self.streams.get_mut(stream).expect("awake");
        s.newest.insert(writer.into(), e);
        Ok(e)
    }

    /// The log's index, a new one if it is new to RAM. Its stream must be awake (`wake`).
    pub(super) fn intern(&mut self, log: &LogId) -> u32 {
        if let Some(i) = self.ix_of(log) {
            return i;
        }
        let i = self.put(Log {
            id: log.clone(),
            batches: SmallMap::new(),
            cold: vec![],
            trimmed: 0,
            gone: vec![],
            contig: 0,
            high: 0,
            ooo: false,
            top: 0,
            newest: 0,
            stamp: 0,
        });
        self.ix_insert(log.clone(), i);
        i
    }

    /// A free index for `l`.
    fn put(&mut self, l: Log) -> u32 {
        let i = self.free.pop().unwrap_or(self.next_ix);
        self.next_ix = self.next_ix.max(i + 1);
        self.logs.insert(i, l);
        i
    }

    pub(super) fn log(&self, log: &LogId) -> Option<(u32, &Log)> {
        self.ix_of(log).map(|i| (i, &self.logs[i as usize]))
    }

    /// The log's index, if it is in RAM: by its hash, then by `ix` only while hashes clash.
    pub(super) fn ix_of(&self, log: &LogId) -> Option<u32> {
        match self.fast.get(&log_hash(log)) {
            Some(&i) if self.logs[i as usize].id == *log => Some(i),
            _ if self.ix.len() == self.fast.len() => None,
            _ => self.ix.get(log).copied(),
        }
    }

    /// `ix` and `fast` take a log in RAM (put in `logs` first).
    fn ix_insert(&mut self, log: LogId, i: u32) {
        let h = log_hash(&log);
        self.ix.insert(log, i);
        // (a log new to RAM: its hash another's, it is found in `ix`)
        self.fast.entry(h).or_insert(i);
    }

    /// `ix` and `fast` let the log go.
    pub(super) fn ix_remove(&mut self, log: &LogId) {
        let i = self.ix.remove(log);
        let h = log_hash(log);
        if self.fast.get(&h) == i.as_ref() {
            self.fast.remove(&h);
        }
    }

    /// Puts a dormant stream back in RAM from its summary (one read of it; nothing if it is
    /// awake or unknown). `touch`: a use (an append, a read, a subscription), which keeps it
    /// in RAM for the idle time; retention and repair wake it without one.
    pub(super) fn wake(&mut self, db: &Db, r: &Reader, stream: &str, touch: bool) -> Res<()> {
        if let Some(s) = self.streams.get_mut(stream) {
            if touch {
                s.used = self.now;
            }
            return Ok(());
        }
        let t = crate::clock::now();
        let Some(sum) = db.stream(stream).map_err(corrupt)? else {
            return Ok(());
        };
        let cold_last = sum
            .cold
            .iter()
            .map(|(_, c)| c.end.saturating_sub(1))
            .max()
            .unwrap_or(0);
        let mut s = StreamLog {
            cold: sum.cold.into_iter().collect(),
            cold_last,
            floor: sum.floor,
            epoch_floor: sum.epoch_floor,
            since: sum.since,
            bytes: sum.bytes,
            retired: sum.retired,
            used: if touch { self.now } else { 0 },
            ..Default::default()
        };
        for l in sum.logs {
            let l = log_of(stream, l);
            let id = l.id.clone();
            let ix = self.put(l);
            self.ix_insert(id, ix);
            s.logs.insert(ix);
        }
        // (news a feed had not read yet when the stream left RAM is news again: all of it)
        self.stamp += 1;
        s.woke = self.stamp;
        self.streams.insert(stream.into(), s);
        self.reconcile(r, stream);
        self.loads += 1;
        self.load_ns += crate::clock::elapsed(t).as_nanos() as u64;
        Ok(())
    }

    /// `wake`, and the log back in RAM if it is retired (`restore`): what anything that names
    /// a log does first.
    pub(super) fn wake_log(&mut self, db: &Db, r: &Reader, log: &LogId, touch: bool) -> Res<()> {
        self.wake(db, r, &log.stream, touch)?;
        self.restore(db, log)
    }

    /// A retired log of a stream in RAM back in RAM, from its record (the Retire model in crates/models/src/store.rs,
    /// Answer): one read of it, none for a log in RAM or of a stream that retired none. A
    /// record from before the stream was given up is void (`BySince`): the stream's logs
    /// begin again then. The record stays: the summary omits the log until it changes.
    /// Limitation: a read for each lookup of a log the stream never had, once it retired one (a
    /// new writer's first batch, repair asking of a log it brings); a filter of the stream's
    /// retired keys if those reads show in a profile.
    pub(super) fn restore(&mut self, db: &Db, log: &LogId) -> Res<()> {
        let Some(s) = self.streams.get(&log.stream) else {
            return Ok(());
        };
        if !s.retired || self.ix_of(log).is_some() {
            return Ok(());
        }
        let since = s.since;
        let Some((l, at)) = db.retired(&encode_log_key(log)).map_err(corrupt)? else {
            return Ok(());
        };
        if at == since {
            // (not a change: what it is in RAM is what its record says)
            let ix = self.put(log_of(&log.stream, l));
            self.ix_insert(log.clone(), ix);
            self.streams
                .get_mut(&log.stream)
                .expect("awake")
                .logs
                .insert(ix);
            // (a feed dropped it when it retired)
            self.stamp(ix);
        }
        Ok(())
    }

    /// The logs a checkpoint retired leave RAM, each that is still as it was then
    /// (the Retire model in crates/models/src/store.rs, Commit with `Unchanged`): one that took a batch since is in
    /// neither the summary written nor its record, and stays.
    pub(super) fn retire(&mut self, out: &[(LogId, LogSum, Lsn)]) {
        // (a log is out of RAM only by `evict`, which waits for the checkpoint, or by this)
        let as_was = |(id, sum, since): &(LogId, LogSum, Lsn)| {
            let ix = self.ix_of(id)?;
            let l = &self.logs[ix as usize];
            let s = self.streams.get(&id.stream)?;
            (l.holds_nothing() && log_sum(l) == *sum && s.since == *since).then_some(ix)
        };
        let gone: Vec<(u32, &LogId)> = (out.iter())
            .filter_map(|x| Some((as_was(x)?, &x.0)))
            .collect();
        for (ix, id) in gone {
            self.ix_remove(id);
            let l = self.logs.remove(&ix).expect("a log in RAM");
            if let Some(s) = self.streams.get_mut(&id.stream) {
                s.logs.remove(&ix);
                s.news.remove(&l.stamp);
            }
            self.free.push(ix);
        }
    }

    /// A batch in RAM at the checkpoint, back in RAM (it is counted in the summaries already).
    pub(super) fn put_back(&mut self, db: &Db, r: &Reader, e: &icecore_storage::Entry) -> Res<()> {
        let (log, _) = decode_record_key(&e.meta.key).map_err(|x| corrupt(x.to_string()))?;
        self.wake_log(db, r, &log, false)?;
        let ix = self.intern(&log);
        self.join(ix);
        let first = e.meta.first_seq;
        cover(&mut self.meet(ix).runs, first, first + e.meta.count as u64);
        let l = &mut self.logs[ix as usize];
        let new = Entry {
            lsn: e.lsn,
            count: e.meta.count,
            crc: e.meta.tag,
            len: e.payload_len,
        };
        l.batches.insert(first, new);
        l.top = l.top.max(e.lsn);
        l.newest = l.newest.max(e.meta.time_ms);
        // a segment dropped since may have trimmed the log up to it
        let at_contig = first == l.contiguous();
        self.order.insert(e.lsn, (ix, new.len, first));
        self.stream_mut(ix).hold(e.lsn, e.meta.time_ms);
        if at_contig {
            self.advance(r, ix);
        }
        Ok(())
    }

    /// What `trim` did to the streams in RAM while this one was dormant: the absorbed segments
    /// below the floor went (a floor inside one wakes every stream first: `Store::trim`).
    fn reconcile(&mut self, r: &Reader, stream: &str) {
        let floor = self.floor;
        let s = self.streams.get_mut(stream).expect("woken");
        let logs: Vec<u32> = s.logs.iter().copied().collect();
        // (one the floor cuts through was cut while the stream was in RAM: `Store::trim`)
        let gone = (s.cold.iter().take_while(|x| *x.0 < floor)).filter(|(_, c)| c.end <= floor);
        let dropped: Vec<Lsn> = gone.map(|x| *x.0).collect();
        for base in &dropped {
            let cs = drop_cold(s, *base).expect("listed");
            s.bytes -= cs.bytes;
            s.dirty = true;
        }
        for ix in logs {
            while let Some(c) = self.logs[ix as usize].cold.first().copied() {
                if !dropped.contains(&c.base) {
                    break;
                }
                // to the range's end, as `drop_segment` trims a log in RAM: what the cleaner
                // copied out of it, `vacate` took out of the range (waking the stream if need be).
                // Trimmed only to the oldest batch the log still holds elsewhere, a batch that
                // went with the segment above it would be taken again (a retry, a repair's):
                // stored and served below what the log forgot (`model_floor`).
                self.logs[ix as usize].uncold(0);
                self.trim_log(r, ix, c.lo, c.hi);
            }
            // (and its summary may keep a gap a batch held then, which failed since: a crash
            // before the next checkpoint, `Store::mark_failed`)
            self.trim_below_held(r, ix);
        }
    }

    /// The stream's summary: everything RAM holds of it but its batches in RAM.
    /// Whether `seq` of the log is below its trimmed floor: raised by `trim`, or by a segment
    /// the log already dropped (retention runs before `trim` hears of it).
    pub(super) fn trimmed(&self, r: &Reader, log: &LogId, seq: u64) -> bool {
        let Some((_, l)) = self.log(log) else {
            return false;
        };
        let first = r.first_lsn();
        let gone = l.cold.iter().take_while(|c| c.base < first);
        seq < gone.fold(l.trimmed, |t, c| t.max(c.hi))
    }

    /// Whether the log forgot any of `lo..hi`: in a range it dropped (`Log::gone`), or in one
    /// of a segment it already dropped. What `reserve` refuses.
    pub(super) fn went(&self, r: &Reader, log: &LogId, lo: u64, hi: u64) -> bool {
        let Some((_, l)) = self.log(log) else {
            return false;
        };
        let first = r.first_lsn();
        let mut gone = l.cold.iter().take_while(|c| c.base < first);
        l.went(lo, hi) || gone.any(|c| c.lo < hi && lo < c.hi)
    }

    /// From `at`, past the range of the log it forgot that holds `at` (`Log::gone`).
    // Limitation: a segment retention dropped before `trim` heard of it counts as held, not gone,
    // so an owner's fetch across it is refused till the trim (liveness, for a moment); add
    // `Log::cold`'s dropped ranges if that shows up.
    pub(super) fn past_gone(&self, log: &LogId, at: u64) -> u64 {
        self.log(log).map_or(at, |(_, l)| l.past_gone(at))
    }

    /// The epoch floor of a stream in RAM (0: never deleted, or not in RAM).
    pub(super) fn epoch_floor(&self, stream: &str) -> u64 {
        self.streams.get(stream).map_or(0, |s| s.epoch_floor)
    }

    fn stream_of(&self, ix: u32) -> &StreamLog {
        &self.streams[&self.logs[ix as usize].id.stream]
    }

    pub(super) fn stream_mut(&mut self, ix: u32) -> &mut StreamLog {
        let name = &self.logs[ix as usize].id.stream;
        self.streams
            .get_mut(name)
            .expect("a log in RAM has its stream in RAM")
    }

    /// The log has news: its end or what it forgot moved, or it is back in RAM, and a live
    /// feed that read it to its end looks at it again (`Store::news`).
    /// Kept only for a stream a feed has asked of since it came to RAM (`StreamLog::fed`).
    fn stamp(&mut self, ix: u32) {
        self.stamp += 1;
        let l = &mut self.logs[ix as usize];
        let old = std::mem::replace(&mut l.stamp, self.stamp);
        let s = (self.streams.get_mut(&l.id.stream)).expect("a log in RAM has its stream in RAM");
        if s.fed {
            s.news.remove(&old);
            s.news.insert(self.stamp, ix);
        }
    }

    /// Adds the log to its stream's.
    pub(super) fn join(&mut self, ix: u32) {
        let stream = &self.logs[ix as usize].id.stream;
        match self.streams.get_mut(stream) {
            Some(s) => {
                if s.logs.insert(ix) {
                    s.dirty = true;
                }
            }
            None => {
                self.stamp += 1;
                let s = StreamLog {
                    logs: BTreeSet::from([ix]),
                    used: self.now,
                    dirty: true,
                    woke: self.stamp,
                    ..Default::default()
                };
                self.streams.insert(stream.clone(), s);
            }
        }
    }

    /// A deleted log: nothing of it is served, by this rule and not by a list of what it held.
    fn deleted(&self, ix: u32) -> bool {
        let l = &self.logs[ix as usize];
        l.id.epoch < self.epoch_floor(&l.id.stream)
    }

    /// Of the logs `ixs`, each with every absorbed segment of `bases` it has a range in: the
    /// index runs the cleaner reads.
    pub(super) fn runs(&self, ixs: impl Iterator<Item = u32>, bases: &[Lsn]) -> Vec<(LogId, Lsn)> {
        ixs.map(|ix| &self.logs[ix as usize])
            .flat_map(|l| {
                let has = |b: &&Lsn| l.cold.binary_search_by_key(*b, |c| c.base).is_ok();
                bases.iter().filter(has).map(|&b| (l.id.clone(), b))
            })
            .collect()
    }

    /// The log's batches retained in the absorbed segment at `base`, by sequence.
    fn run(&self, r: &Reader, ix: u32, base: Lsn) -> Res<Vec<Rec>> {
        let l = &self.logs[ix as usize];
        self.reads.set(self.reads.get() + 1);
        Ok(self.kept(ix, read_run(r, &l.id, base)?))
    }

    /// The next batch of `p`'s run (`log_from`) as (first sequence, entry), its next page read
    /// once the one before is taken.
    fn peek(&self, r: &Reader, ix: u32, from: u64, p: &mut Page) -> Res<Option<(u64, Entry)>> {
        while p.got.is_empty() && p.size > 0 {
            let raw = r.by_key_page(p.base, &p.key, from, p.skip, p.size)?;
            p.skip += raw.len();
            p.size = if raw.len() < p.size {
                0
            } else {
                (p.size * 2).min(1 << 16)
            };
            p.got
                .extend(self.kept(ix, raw).into_iter().map(|x| (x.first, x.e)));
        }
        Ok(p.got.front().copied())
    }

    /// Of `run` (log `ix`'s records in an absorbed segment, `read_run`), what the log retains.
    pub(super) fn kept(&self, ix: u32, run: Vec<icecore_storage::Entry>) -> Vec<Rec> {
        let (epoch, floors) = (self.logs[ix as usize].id.epoch, self.stream_of(ix).floors());
        run.into_iter()
            // (an absorb under way: the rest of its segment is in RAM yet)
            .filter(|e| e.lsn < self.cold_end && self.visible(e.lsn, &e.meta, epoch, floors))
            .map(|e| Rec {
                lsn: e.lsn,
                ix,
                first: e.meta.first_seq,
                e: Entry {
                    lsn: e.lsn,
                    count: e.meta.count,
                    crc: e.meta.tag,
                    len: e.payload_len,
                },
                time: e.meta.time_ms,
            })
            .collect()
    }

    /// Visits the log's batches (pending ones included) that end past `from`, by sequence,
    /// until `f` returns false. Reads only the absorbed segments whose range reaches past
    /// `from` and starts below `upto` (so a batch at or past `upto` may go unvisited).
    pub(super) fn log_from(
        &self,
        r: &Reader,
        ix: u32,
        (from, upto): (u64, u64),
        mut f: impl FnMut(u64, Entry) -> bool,
    ) -> Res<()> {
        let l = &self.logs[ix as usize];
        // the RAM part from the batch before `from` (it may hold it), walked lazily
        let start = l
            .batches
            .range(..=from)
            .next_back()
            .map_or(from, |(&s, _)| s);
        let mut hot = l.batches.range(start..).map(|(&s, &e)| (s, e)).peekable();
        // by first sequence: the absorbed segments whose range reaches past `from`, and RAM
        // (which may hold a late batch below any of them: it overlaps all after it)
        let mut parts: Vec<(u64, u64, Option<Lsn>)> = l
            .cold
            .iter()
            .filter(|c| c.hi > from && c.lo < upto)
            .map(|c| (c.lo, c.hi, Some(c.base)))
            .collect();
        if let Some(&(lo, _)) = hot.peek() {
            parts.push((lo, u64::MAX, None));
        }
        parts.sort_by_key(|p| p.0);
        let mut i = 0;
        while i < parts.len() {
            // parts whose ranges overlap are visited together, merged by first sequence; the
            // next one is read only if the visit gets that far. Each part's run a page at a
            // time: a visit that stops at its first batch (`find`, each batch a feed far behind
            // sends) reads a page, not the rest of the segment, under the store's lock
            let (mut j, mut hi, mut pages, mut with_hot) = (i, 0, vec![], false);
            while j < parts.len() && (j == i || parts[j].0 < hi) {
                hi = hi.max(parts[j].1);
                match parts[j].2 {
                    Some(base) => {
                        self.reads.set(self.reads.get() + 1);
                        // a replacement is logged under the log's replacing key (its own run)
                        for key in [encode_log_key(&l.id), encode_replacing_key(&l.id)] {
                            pages.push(Page::new(base, key));
                        }
                    }
                    None => with_hot = true,
                }
                j += 1;
            }
            loop {
                // the lowest first sequence of the runs (the first run's on a tie, as a stable
                // sort of them all put it)
                let mut cold: Option<(usize, u64)> = None;
                for (k, p) in pages.iter_mut().enumerate() {
                    if let Some((s, _)) = self.peek(r, ix, from, p)?
                        && cold.is_none_or(|c| s < c.1)
                    {
                        cold = Some((k, s));
                    }
                }
                let mut take = |k: usize| pages[k].got.pop_front();
                // the lower first sequence of the two (RAM's only in its own group: the last)
                let next = match (cold, hot.peek().filter(|_| with_hot)) {
                    (Some((k, c)), Some(h)) => match c.cmp(&h.0) {
                        std::cmp::Ordering::Less => take(k),
                        _ => hot.next(),
                    },
                    (Some((k, _)), None) => take(k),
                    (None, Some(_)) => hot.next(),
                    (None, None) => None,
                };
                let Some((s, e)) = next else { break };
                if s + e.count as u64 > from && !f(s, e) {
                    return Ok(());
                }
            }
            i = j;
        }
        Ok(())
    }

    /// The log's batch starting at `seq`.
    pub(super) fn find(&self, r: &Reader, ix: u32, seq: u64) -> Res<Option<Entry>> {
        let mut hit = None;
        self.log_from(r, ix, (seq, u64::MAX), |s, e| {
            hit = (s == seq).then_some(e);
            false
        })?;
        Ok(hit)
    }

    /// The first batch overlapping `first..end`: the one holding `first`, else the first one
    /// starting inside.
    pub(super) fn overlap(
        &self,
        r: &Reader,
        ix: u32,
        first: u64,
        end: u64,
    ) -> Res<Option<(u64, Entry)>> {
        let mut hit = None;
        self.log_from(r, ix, (first, end), |s, e| {
            hit = (s < end).then_some((s, e));
            false
        })?;
        Ok(hit)
    }

    /// `overlap`, in a replay: the runs it reads stay in `ran` while it lasts. A pass
    /// logs its copies together, each a duplicate of its original until the pass drops it, so
    /// a replay of them reads the original's run once, not once a copy (an earlier change, part 2).
    pub(super) fn replay_overlap(
        &self,
        ran: &mut Ran,
        r: &Reader,
        ix: u32,
        first: u64,
        end: u64,
    ) -> Res<Option<(u64, Entry)>> {
        // of batches by first sequence: the one that holds `first`, else the first inside
        let hit = |m: &mut dyn DoubleEndedIterator<Item = (&u64, &Entry)>| {
            (m.rev())
                .take_while(|(s, e)| **s + e.count as u64 > first)
                .last()
                .map(|(s, e)| (*s, *e))
        };
        let l = &self.logs[ix as usize];
        let mut hits = vec![hit(&mut l.batches.range(..end))];
        let bases: Vec<Lsn> = (l.cold.iter())
            .filter(|c| c.hi > first && c.lo < end)
            .map(|c| c.base)
            .collect();
        for base in bases {
            if let std::collections::hash_map::Entry::Vacant(e) = ran.entry((ix, base)) {
                let v = self.run(r, ix, base)?.into_iter().map(|x| (x.first, x.e));
                e.insert(v.collect());
            }
            hits.push(hit(&mut ran[&(ix, base)].range(..end)));
        }
        // the lowest first sequence (RAM's on a tie, as `log_from`'s: the first minimum)
        Ok(hits.into_iter().flatten().min_by_key(|h| h.0))
    }

    /// The stream's retained batches in the absorbed segment at `base`, by LSN.
    pub(super) fn seg_recs(&self, r: &Reader, stream: &StreamLog, base: Lsn) -> Res<Vec<Rec>> {
        let mut v = vec![];
        for &ix in &stream.logs {
            let l = &self.logs[ix as usize];
            if l.cold.binary_search_by_key(&base, |c| c.base).is_ok() {
                v.extend(self.run(r, ix, base)?);
            }
        }
        v.sort_by_key(|x| x.lsn);
        Ok(v)
    }

    /// Visits the stream's durable batches at LSNs `from..upto`, in LSN order, until `f`
    /// returns false. Skips absorbed segments with nothing logged at or after `min_time`.
    pub(super) fn stream_from(
        &self,
        r: &Reader,
        stream: &str,
        (from, upto): (Lsn, Lsn),
        min_time: u64,
        mut f: impl FnMut(Rec) -> bool,
    ) -> Res<()> {
        let Some(s) = self.streams.get(stream) else {
            return Ok(());
        };
        for (&base, cs) in &s.cold {
            if cs.end <= from || cs.batches == 0 || cs.max_time < min_time {
                continue;
            }
            for x in self.seg_recs(r, s, base)? {
                if x.lsn >= from && (x.lsn >= upto || !f(x)) {
                    return Ok(());
                }
            }
        }
        let lo = from.max(self.cold_end);
        for (&lsn, &time) in s.order.range(lo..upto.max(lo)) {
            let (ix, _, first) = self.order[&lsn];
            let e = self.logs[ix as usize].batches[&first];
            if !f(Rec {
                lsn,
                ix,
                first,
                e,
                time,
            }) {
                return Ok(());
            }
        }
        Ok(())
    }

    pub(super) fn index(
        &mut self,
        r: &Reader,
        lsn: Lsn,
        ix: u32,
        first: u64,
        e: Entry,
        time_ms: u64,
    ) {
        self.order.insert(lsn, (ix, e.len, first));
        self.batches += 1;
        self.events += e.count as u64;
        self.bytes += e.len as u64;
        let l = &mut self.logs[ix as usize];
        l.top = l.top.max(lsn);
        l.newest = l.newest.max(time_ms);
        // Out of order: a batch later in the log than one after it in sequence. Not one marked
        // durable after a later one (`first < l.high`): group commit marks a writer's batches in
        // the order their tasks wake, and that flagged 30-55% of a pipelined writer's logs in
        // order in the log, each seek by time of their stream then scanning it to the end
        // (`a_log_in_order_in_the_log_is_not_flagged_for_the_order_it_was_marked_durable`). Its
        // nearest durable neighbours in RAM, each way, decide (any batch further on that breaks
        // the order breaks it with them, or the flag is up already); not its neighbours: one only
        // reserved hides a durable one past it. A batch past it already absorbed is earlier in
        // the log than any indexed now: out of order
        let pred = l.batches.range(..first).rev().find(|(_, p)| p.durable());
        let next = (l
            .batches
            .range((std::ops::Bound::Excluded(first), std::ops::Bound::Unbounded)))
        .find(|(_, n)| n.durable());
        // (a neighbour is another batch, never at `lsn`)
        l.ooo |= pred.is_some_and(|(_, p)| p.lsn.cmp(&lsn).is_gt())
            || next.is_some_and(|(_, n)| n.lsn.cmp(&lsn).is_lt())
            || l.cold.iter().any(|c| c.hi > first);
        l.high = l.high.max(first + e.count as u64);
        let at_contig = first == l.contiguous();
        self.stamp(ix);
        let l = &self.logs[ix as usize];
        let s = self
            .streams
            .get_mut(&l.id.stream)
            .expect("a log joins its stream when reserved");
        s.hold(lsn, time_ms);
        s.bytes += e.len as u64;
        if let Some(n) = s.newest.get_mut(&l.id.writer) {
            *n = (*n).max(l.id.epoch);
        }
        s.dirty = true;
        // only a batch at the log's contiguous end can move it
        if at_contig {
            self.advance(r, ix);
        }
    }

    /// Meets the log in a replay: from here on `clear` knows what it holds. (A replay meets
    /// a log before it has a batch of it in RAM: its absorbed segments are all it holds.)
    pub(super) fn meet(&mut self, ix: u32) -> &mut Met {
        let l = &self.logs[ix as usize];
        self.seen.entry(ix).or_insert_with(|| {
            // (TigerStyle R1: once a replay each log, O(1): kept in release builds)
            assert!(l.batches.is_empty(), "{:?} met late", l.id);
            Met {
                runs: vec![],
                parts: l.cold.clone(),
            }
        })
    }

    /// Whether a replay knows that no batch of the log reaches into `lo..hi` (false: one may,
    /// or the replay has not met the log). The absorbed segments whose range reaches into it
    /// are read for it, once a replay each.
    pub(super) fn clear(&mut self, r: &Reader, ix: u32, lo: u64, hi: u64) -> Res<bool> {
        let Some(mut m) = self.seen.remove(&ix) else {
            return Ok(false);
        };
        let mut read = Ok(());
        m.parts.retain(|p| {
            if read.is_err() || p.hi <= lo || p.lo >= hi {
                return true;
            }
            match self.run(r, ix, p.base) {
                Ok(v) => {
                    (v.iter()).for_each(|x| cover(&mut m.runs, x.first, x.first + x.e.count as u64))
                }
                Err(e) => read = Err(e),
            }
            read.is_err()
        });
        let clear = clear_of(&m.runs, lo, hi);
        self.seen.insert(ix, m);
        read.map(|()| clear)
    }

    /// Moves the log's contiguous end past every durable batch that now follows it: the batch
    /// that starts there, in RAM or in an absorbed segment whose range holds the sequence (each
    /// read once, and none for a sequence a replay knows is in no batch).
    fn advance(&mut self, r: &Reader, ix: u32) {
        let mut c = self.logs[ix as usize].contig;
        // the absorbed segments read so far: (base, range end, batches by first sequence)
        let mut runs: Vec<(Lsn, u64, BTreeMap<u64, Entry>)> = vec![];
        let walked: Res<()> = (|| {
            loop {
                // (past what went)
                c = self.logs[ix as usize].past_gone(c);
                let mut next = self.logs[ix as usize].batches.get(&c).copied();
                if next.is_none() && !self.clear(r, ix, c, c + 1)? {
                    runs.retain(|x| x.1 > c);
                    let l = &self.logs[ix as usize];
                    for p in l.cold.iter().filter(|p| p.lo <= c && c < p.hi) {
                        if !runs.iter().any(|x| x.0 == p.base) {
                            let v = self.run(r, ix, p.base)?;
                            let v = v.into_iter().map(|x| (x.first, x.e)).collect();
                            runs.push((p.base, p.hi, v));
                        }
                    }
                    next = runs.iter().find_map(|x| x.2.get(&c).copied());
                }
                // (a batch of no events moves nothing)
                match next.filter(|e| e.durable() && e.count > 0) {
                    Some(e) => c += e.count as u64,
                    None => return Ok(()),
                }
            }
        })();
        if let Err(e) = walked {
            tracing::error!("reading the index of {:?}: {e}", self.logs[ix as usize].id);
        }
        self.logs[ix as usize].contig = c;
    }

    /// The log forgot `lo..end` (retention forgot a batch there, the cap its range in a
    /// segment): what `reserve` refuses from now on (`Log::forget`). Below the lowest batch the
    /// log holds (none: its floor), it forgot all below its floor: a gap there that it never
    /// held, no peer is bound to hold any longer than this node held what lies around it, and
    /// a cursor stopped at it would stop for good (the LogFloor model in crates/models/src/store.rs, Retire). A deleted
    /// log forgets all below: nothing of it is missing, so repair asks for none.
    /// Limitation: a lookup of the log's lowest batch per trim of a log with ranges apart.
    pub(super) fn trim_log(&mut self, r: &Reader, ix: u32, lo: u64, end: u64) {
        self.stream_mut(ix).dirty = true;
        let lo = if self.deleted(ix) { 0 } else { lo };
        self.logs[ix as usize].forget(lo, end);
        self.stamp(ix);
        self.advance_past_gone(r, ix);
        self.trim_below_held(r, ix);
    }

    /// `below_held`, or once a restart's replay is done (`Inner::held_back`).
    pub(super) fn trim_below_held(&mut self, r: &Reader, ix: u32) {
        match &mut self.held_back {
            Some(logs) => _ = logs.insert(ix),
            None => self.below_held(r, ix),
        }
    }

    /// `trim_log`'s gap below every batch the log holds: it goes with what the log forgot.
    pub(super) fn below_held(&mut self, r: &Reader, ix: u32) {
        let l = &self.logs[ix as usize];
        let floor = l.trimmed;
        // (only a sequence below the floor that is neither held nor gone can go: none past the
        // contiguous end; and once the store dropped every segment the log did)
        if l.contiguous() < floor && l.cold.first().is_none_or(|c| c.base >= r.first_lsn()) {
            let mut low = floor;
            let read = self.log_from(r, ix, (0, floor), |s, _| {
                low = low.min(s);
                false
            });
            match read {
                Ok(()) => {
                    let l = &mut self.logs[ix as usize];
                    let was = (l.trimmed, l.gone.clone());
                    l.forget(0, low);
                    // (outside a trim, a wake's or a failed write's: the summary changes too)
                    if (l.trimmed, &l.gone) != (was.0, &was.1) {
                        self.stream_mut(ix).dirty = true;
                    }
                }
                Err(e) => {
                    tracing::error!("reading the index of {:?}: {e}", self.logs[ix as usize].id)
                }
            }
            self.advance_past_gone(r, ix);
        }
    }

    /// `advance`, if the log's contiguous end lies in a range it forgot.
    fn advance_past_gone(&mut self, r: &Reader, ix: u32) {
        let l = &self.logs[ix as usize];
        if l.contiguous() > l.contig {
            self.advance(r, ix);
        }
    }

    /// Drops the log's durable batch at `first` (a replacement takes its place): its LSN is
    /// never served again (its record stays in its segment's index file), and it leaves RAM.
    pub(super) fn unindex(&mut self, r: &Reader, ix: u32, first: u64) -> Res<()> {
        let Some(e) = self.find(r, ix, first)?.filter(|e| e.durable()) else {
            return Ok(());
        };
        Arc::make_mut(&mut self.dead).insert(e.lsn);
        let l = &mut self.logs[ix as usize];
        let s = self.streams.get_mut(&l.id.stream).unwrap();
        s.dirty = true;
        if self.order.remove(&e.lsn).is_some() {
            l.batches.remove(&first);
            if s.order.remove(&e.lsn).is_some() {
                s.bytes -= e.len as u64;
            }
            // Limitation: one stays behind per replacement below `contiguous` (rare: a reused
            // identity)
            self.superseded.insert(e.lsn);
        } else {
            s.bytes -= e.len as u64;
            uncold(s, &mut self.segs, e.lsn, e.count as u64, e.len as u64);
        }
        self.batches -= 1;
        self.events -= e.count as u64;
        self.bytes -= e.len as u64;
        Ok(())
    }

    pub(super) fn advance_contiguous(
        &mut self,
        watchers: &Mutex<Watchers>,
        just: Option<(Lsn, &Batch)>,
    ) {
        let w = watchers.lock();
        loop {
            // a cursor read serves what is below `contiguous`: a batch is readable when the
            // point passes it, which may be when another stream's batch before it becomes
            // durable. So its stream's feeds are woken here, not where it became durable
            // (the CursorFeed model in crates/models/src/livefeed.rs, WakeOnReadable).
            match self.order.get(&self.contiguous) {
                Some(&(ix, ..)) if !w.is_empty() => {
                    let l = &self.logs[ix as usize];
                    let stream = &l.id.stream;
                    if let Some(n) = w.get(stream) {
                        match just {
                            Some((lsn, b))
                                if lsn == self.contiguous
                                    && n.live.is_some()
                                    && b.end_seq() == l.contiguous()
                                    && l.contiguous() == l.high =>
                            {
                                n.push(
                                    stream,
                                    LiveBatch {
                                        log: b.id.log.clone(),
                                        first_seq: b.id.first_seq,
                                        end_seq: b.end_seq(),
                                        bytes: b.bytes.clone(),
                                    },
                                );
                            }
                            _ => n.fire(stream),
                        }
                    }
                }
                Some(_) => {}
                None if self.superseded.remove(&self.contiguous) => {}
                None => break,
            }
            self.contiguous += 1;
        }
        self.copied = self.copied.split_off(&self.contiguous);
    }

    /// Whether the stream's own retention may have something to forget: it is over its bytes,
    /// or the oldest it may hold is past the age limit. Known without reading an index, so a
    /// read can ask before it is served.
    pub(super) fn due(
        &self,
        stream: &str,
        max_bytes: Option<u64>,
        max_age_ms: Option<u64>,
        now_ms: u64,
    ) -> bool {
        self.streams.get(stream).is_some_and(|s| {
            // the oldest it may hold: per absorbed segment, and of its batches in RAM
            let oldest = || {
                (s.cold.values().filter(|c| c.batches > 0).map(|c| c.min.0))
                    .chain((!s.order.is_empty()).then_some(s.ram_oldest))
                    .min()
            };
            max_bytes.is_some_and(|m| s.bytes > m)
                || max_age_ms
                    .is_some_and(|a| oldest().is_some_and(|t| now_ms.saturating_sub(t) > a))
        })
    }

    /// Deletes the stream below `epoch`: forgets what this node holds of its writer logs with
    /// a lower epoch, and from now on refuses what it is handed of them (`Store::reserve`) and
    /// drops what was reserved before (`settle`); a floor never goes down. Returns how many
    /// batches it forgot. The floor is the stream's state, in its summary with its totals: a
    /// restart finds both or neither, and then finds the floor's record in the log again.
    pub(super) fn set_floor(
        &mut self,
        db: &Db,
        r: &Reader,
        stream: &str,
        epoch: u64,
        at: u64,
    ) -> usize {
        // a summary that does not read: nothing is known of the stream, so nothing is done (a
        // floor written over what the summary holds would lose its logs)
        if let Err(e) = self.wake(db, r, stream, false) {
            tracing::error!("stream {stream:?} is not deleted below {epoch} here: {e}");
            return 0;
        }
        if epoch <= self.epoch_floor(stream) {
            return 0;
        }
        // (a stream this node never held is known from now on, by its floor)
        let s = self.streams.entry(stream.into()).or_default();
        s.deleted_at = at;
        let (logs, retired) = (s.logs.clone(), s.retired);
        // what the log holds here is doomed (the cleaner rewrites the log past it), and so
        // are the records of it it trimmed (its own retention, its pack) that are still in
        // segments: up to its highest record (`top`: in RAM, or in its summary if it is out of
        // order); else below what it holds, if its records are in the order it took them; else
        // (a copy forward or a repair before summaries kept its top), and if it holds nothing
        // (trimmed whole, retired), anywhere in the log so far
        let end = r.next_lsn().saturating_sub(1);
        if retired {
            self.doom(end, at);
        }
        let mut n = 0;
        for ix in logs {
            if self.logs[ix as usize].id.epoch < epoch {
                let l = &self.logs[ix as usize];
                let hi = match (l.top, l.ooo) {
                    (0, false) => self.held_to(ix),
                    (0, true) => None,
                    (top, _) => Some(top),
                };
                self.doom(hi.unwrap_or(end), at);
                n += self.forget_log(r, ix);
            }
        }
        let s = self.streams.get_mut(stream).unwrap();
        (s.epoch_floor, s.dirty) = (epoch, true);
        s.newest.clear();
        n
    }

    /// The highest LSN the log may hold a record at: its last durable batch in RAM, or the
    /// end of the last absorbed segment it has a range in. None: it holds nothing here.
    fn held_to(&self, ix: u32) -> Option<Lsn> {
        let l = &self.logs[ix as usize];
        let ram = (l.batches.values().filter(|e| e.durable())).map(|e| e.lsn);
        let cold = (l.cold.iter()).filter_map(|c| self.segs.get(&c.base).map(|s| s.0 - 1));
        ram.chain(cold).max()
    }

    /// The log up to `hi` holds bytes of a stream deleted at `at`: one more step of the
    /// staircase, unless one already asks as much (as far, as soon), and those it asks more
    /// than go.
    pub(super) fn doom(&mut self, hi: Lsn, at: u64) {
        self.residue = Some(self.residue.map_or(at, |r| r.min(at)));
        // (below the floor the log is off the disk: a stream deleted again after a pass
        // removed it dooms nothing there, as no segment is left to clear the step; Held)
        if hi < self.floor {
            return;
        }
        // (the times rise with the LSNs: the first step at or past `hi` is the earliest
        // there, and the steps below it that go are the last ones, so this is O(log n) and
        // what goes, under the store's lock)
        if self
            .doomed
            .range(hi..)
            .next()
            .is_some_and(|(_, &t)| t <= at)
        {
            return;
        }
        // (the step at `hi` itself, if any, is put over)
        while let Some((&l, &t)) = self.doomed.range(..hi).next_back()
            && t >= at
        {
            self.doomed.remove(&l);
        }
        self.doomed.insert(hi, at);
    }

    /// Forgets every durable batch of the log, while they are still visible: what it holds in
    /// RAM, then per absorbed segment (an index that does not read leaves its totals; nothing
    /// of it is served). Returns how many.
    fn forget_log(&mut self, r: &Reader, ix: u32) -> usize {
        let l = &self.logs[ix as usize];
        let ram: Vec<Lsn> = (l.batches.values().filter(|e| e.durable()).map(|e| e.lsn)).collect();
        let (bases, high): (Vec<Lsn>, u64) = (l.cold.iter().map(|c| c.base).collect(), l.high);
        let mut n = ram.len();
        for lsn in ram {
            self.forget(r, lsn);
        }
        for base in bases {
            match self.run(r, ix, base) {
                Ok(recs) => {
                    n += recs.len();
                    for x in recs {
                        self.forget_cold(r, x);
                    }
                }
                Err(e) => tracing::error!("reading the index of segment at {base}: {e}"),
            }
        }
        // its frontier: nothing is missing below what it held
        self.trim_log(r, ix, 0, high);
        n
    }

    /// The durable batches and bytes the stream holds here. None: a write of it is in flight,
    /// or nothing is known of it.
    pub(super) fn held(&self, stream: &str) -> Option<(u64, u64)> {
        let s = self.streams.get(stream)?;
        let writing = |ix: &u32| {
            self.logs[*ix as usize]
                .batches
                .values()
                .any(|e| !e.durable())
        };
        let cold: u64 = s.cold.values().map(|c| c.batches).sum();
        (!s.logs.iter().any(writing)).then_some((s.order.len() as u64 + cold, s.bytes))
    }

    /// Gives the stream up (the Placement model in crates/models/src/mesh_b.rs, Release): forgets every batch this node
    /// holds of it and its writer logs' frontiers with them, as if it had never been handed
    /// any, so it takes them again whole if the stream comes back to it. Its records logged
    /// below `at` (the log's end now) are never served again; its epoch floor stays (a deleted
    /// stream stays deleted). `expect`: what the caller found it to hold when it began to hand
    /// it off (`held`). Anything else by now and nothing is given up: a batch taken since
    /// (Recompare), a write of it in flight (Quiesce).
    pub(super) fn release(
        &mut self,
        db: &Db,
        r: &Reader,
        stream: &str,
        expect: (u64, u64),
        at: Lsn,
    ) -> bool {
        if let Err(e) = self.wake(db, r, stream, false) {
            tracing::error!("stream {stream:?} is not given up: {e}");
            return false;
        }
        if self.held(stream) != Some(expect) {
            return false;
        }
        let logs: Vec<u32> = self.streams[stream].logs.iter().copied().collect();
        for ix in logs {
            self.forget_log(r, ix);
            let l = &mut self.logs[ix as usize];
            (l.trimmed, l.contig, l.high, l.ooo) = (0, 0, 0, false);
            (l.cold, l.gone) = (Vec::new(), Vec::new());
        }
        let s = self.streams.get_mut(stream).unwrap();
        (s.since, s.dirty) = (at, true);
        true
    }

    /// A batch of `log` just indexed at `lsn` (it became durable, or a restart replayed it).
    /// One of a deleted log (reserved before its stream's floor arrived) is deleted with it,
    /// as if it had been durable when the floor came (the Delete model in crates/models/src/mesh_a.rs, Recheck); its
    /// record is never served (`run`, `live`, `tail`). So is one older than its stream's own
    /// retention floor (`trim_while`). One of the floors' stream raises the
    /// floors it names, under the lock it was indexed under, so no checkpoint has one without
    /// the other.
    pub(super) fn settle(
        &mut self,
        db: &Db,
        r: &Reader,
        log: &LogId,
        lsn: Lsn,
        batch: impl FnOnce() -> Option<Batch>,
    ) {
        // or older than what its stream's own retention already forgot (written before that
        // trim and durable after it, or after it with an older age): gone with them now, as
        // `kept` would hide it once absorbed (the Dormant model in crates/models/src/store.rs, Mark with
        // ForgetBelowFloor)
        let old = self.order.get(&lsn).is_some_and(|&(ix, _, first)| {
            let s = self.stream_of(ix);
            (s.order.get(&lsn)).is_some_and(|&time| (time, first, lsn) < s.floor)
        });
        let deleted = log.epoch < self.epoch_floor(&log.stream);
        if deleted {
            // (a batch of a deleted log durable after its delete: doomed from the delete's
            // time, or, the stream out of RAM since, from the oldest delete still doomed;
            // the Followed model, LateDeleteTime)
            let at = (self.streams.get(&log.stream).map(|s| s.deleted_at))
                .filter(|&t| t > 0)
                .or(self.doomed.values().next().copied())
                .unwrap_or_else(now_ms);
            self.doom(lsn, at);
        }
        if old || deleted {
            self.forget(r, lsn);
        } else if log.stream == FLOORS
            && let Some(b) = batch()
        {
            for (stream, epoch, at) in floors_in(&b) {
                self.set_floor(db, r, &stream, epoch, at);
            }
        }
    }

    /// Forgets the durable batch at `lsn` in RAM (retention): later copies of it are `Expired`.
    pub(super) fn forget(&mut self, r: &Reader, lsn: Lsn) {
        let Some((ix, len, first)) = self.order.remove(&lsn) else {
            return;
        };
        if lsn >= self.contiguous {
            self.superseded.insert(lsn); // in the log all the same: `contiguous` steps over it
        }
        let l = &mut self.logs[ix as usize];
        let count = l.batches.remove(&first).map_or(0, |e| e.count);
        self.batches -= 1;
        self.events -= count as u64;
        self.bytes -= len as u64;
        if let Some(s) = self.streams.get_mut(&l.id.stream)
            && s.order.remove(&lsn).is_some()
        {
            s.bytes -= len as u64;
        }
        self.trim_log(r, ix, first, first + count as u64);
    }

    /// Forgets an absorbed batch.
    pub(super) fn forget_cold(&mut self, r: &Reader, x: Rec) {
        let s = self
            .streams
            .get_mut(&self.logs[x.ix as usize].id.stream)
            .unwrap();
        s.bytes -= x.e.len as u64;
        uncold(s, &mut self.segs, x.lsn, x.e.count as u64, x.e.len as u64);
        self.batches -= 1;
        self.events -= x.e.count as u64;
        self.bytes -= x.e.len as u64;
        self.trim_log(r, x.ix, x.first, x.first + x.e.count as u64);
    }

    /// Forgets the absorbed segment at `base` whole (the log dropped it): its totals, and what
    /// the streams in RAM hold of it (a dormant stream catches up when it wakes: `reconcile`).
    pub(super) fn drop_segment(&mut self, r: &Reader, base: Lsn) {
        if let Some((_, t)) = self.segs.remove(&base) {
            self.batches -= t.0;
            self.events -= t.1;
            self.bytes -= t.2;
        }
        for s in self.streams.values_mut() {
            if let Some(cs) = drop_cold(s, base) {
                s.bytes -= cs.bytes;
                s.dirty = true;
            }
        }
        let ixs: Vec<u32> = self.logs.keys().copied().collect();
        for ix in ixs {
            let l = &mut self.logs[ix as usize];
            if let Ok(i) = l.cold.binary_search_by_key(&base, |c| c.base) {
                let c = l.uncold(i);
                self.trim_log(r, ix, c.lo, c.hi);
            }
        }
    }

    /// A copy of what reading the stream's absorbed segments takes (O(its logs and segments)):
    /// its logs, with only `hot(log)` of their RAM batches, their absorbed runs, the floors and
    /// the dead copies. Its index reads then need no lock.
    pub(super) fn view(
        &self,
        stream: &str,
        hot: impl Fn(&Log) -> Vec<(u64, Entry)>,
        only: Option<&[LogId]>,
    ) -> Inner {
        let mut v = Inner {
            cold_end: self.cold_end,
            dead: self.dead.clone(),
            floor: self.floor,
            ..Default::default()
        };
        let Some(s) = self.streams.get(stream) else {
            return v;
        };
        let mut sl = StreamLog {
            cold: s.cold.clone(),
            // what `run` filters by, with the store's floor
            floor: s.floor,
            epoch_floor: s.epoch_floor,
            since: s.since,
            ..Default::default()
        };
        let ixs: Vec<u32> = match only {
            None => s.logs.iter().copied().collect(),
            Some(ids) => (ids.iter())
                .filter_map(|id| self.ix_of(id))
                .filter(|ix| s.logs.contains(ix))
                .collect(),
        };
        for ix in ixs {
            let l = &self.logs[ix as usize];
            sl.logs.insert(v.logs.len() as u32);
            v.logs.push(Log {
                id: l.id.clone(),
                batches: hot(l).into_iter().collect(),
                cold: l.cold.clone(),
                gone: l.gone.clone(),
                ..*l
            });
        }
        v.streams.insert(stream.into(), sl);
        v
    }

    /// Moves the batches of every sealed segment that ends at or below `upto` out of RAM, in
    /// LSN order, at most `max` of them: false if more are left. `cold_end` is then inside a
    /// segment, at its first batch still in RAM (`kept` serves the segment's index up to it).
    pub(super) fn absorb(&mut self, r: &Reader, upto: Lsn, mut max: usize, ran: &mut Ran) -> bool {
        // (a segment whose index is still being written stays in RAM, `Store::absorb`)
        for (base, end) in r.indexed() {
            if end > upto {
                break;
            }
            if end <= self.cold_end {
                continue;
            }
            let mut left = self.order.range(base..end).map(|(&l, &v)| (l, v));
            let moved: Vec<(Lsn, (u32, u32, u64))> = left.by_ref().take(max).collect();
            let next = left.next().map(|x| x.0);
            max -= moved.len();
            for (lsn, (ix, len, first)) in moved {
                self.order.remove(&lsn);
                let l = &mut self.logs[ix as usize];
                let e = l
                    .batches
                    .remove(&first)
                    .expect("an indexed batch is in its log");
                // (an emptied BTreeMap keeps its nodes: ~400 B a log, until its next batch)
                if l.batches.is_empty() {
                    l.batches = SmallMap::new();
                }
                let hi = first + e.count as u64;
                // (a run a replay kept of this segment no longer holds all it has of the log)
                ran.remove(&(ix, base));
                match l.cold.last_mut().filter(|c| c.base == base) {
                    Some(c) => (c.lo, c.hi) = (c.lo.min(first), c.hi.max(hi)),
                    None => l.cold.push(Cold {
                        base,
                        lo: first,
                        hi,
                    }),
                }
                let (_, t) = self.segs.entry(base).or_insert((end, (0, 0, 0)));
                (t.0, t.1, t.2) = (t.0 + 1, t.1 + e.count as u64, t.2 + len as u64);
                let s = self.streams.get_mut(&l.id.stream).unwrap();
                s.dirty = true;
                let time = s.order.remove(&lsn).unwrap_or(0);
                if s.order.is_empty() {
                    s.order = SmallMap::new();
                }
                let cs = s.cold.entry(base).or_insert(ColdStream {
                    end,
                    min: (u64::MAX, u64::MAX, Lsn::MAX),
                    ..Default::default()
                });
                cs.batches += 1;
                cs.events += e.count as u64;
                cs.bytes += len as u64;
                cs.max_time = cs.max_time.max(time);
                cs.min = cs.min.min((time, first, lsn));
                s.cold_last = s.cold_last.max(lsn);
            }
            self.cold_end = next.unwrap_or(end);
            if next.is_some() {
                return false;
            }
        }
        true
    }

    /// The batch logged at `lsn` (`m`), if it is still retained here: its log. Its stream must
    /// be awake.
    pub(super) fn live(&self, lsn: Lsn, m: &Meta) -> Option<u32> {
        let (l, _) = decode_record_key(&m.key).ok()?;
        let ix = self.ix_of(&l)?;
        (self.visible(lsn, m, l.epoch, self.stream_of(ix).floors())).then_some(ix)
    }

    /// Whether the record logged at `lsn` (`m`, of a writer log of `epoch`) is served here, by
    /// its stream's `floors` (`StreamLog::floors`): not below the node's floor or a floor of
    /// its stream, nor dead.
    pub(super) fn visible(
        &self,
        lsn: Lsn,
        m: &Meta,
        epoch: u64,
        (own, epoch_floor, since): Floors,
    ) -> bool {
        lsn >= self.floor.max(since)
            && (m.time_ms, m.first_seq, lsn) >= own
            && epoch >= epoch_floor
            && !self.dead.contains(&lsn)
    }

    /// Forgets the stream's oldest batches while `over` (its bytes, the batch) says so, oldest
    /// first by `Age`: a batch copied forward keeps its append time, so it still
    /// goes first. Returns how many. Reads one absorbed segment's runs at a time: the one whose
    /// oldest may be the oldest (`ColdStream::min`), as long as it is.
    /// Limitation: scans the stream's RAM batches per segment visited; keep them by time if a
    /// stream with a large active segment trims often enough to matter.
    /// The sequence number retention keeps `stream` from (u64::MAX: anywhere).
    pub(super) fn kept_from(&self, stream: &str) -> u64 {
        self.keep.get(stream).copied().unwrap_or(u64::MAX)
    }

    pub(super) fn trim_while(
        &mut self,
        r: &Reader,
        stream: &str,
        mut over: impl FnMut(u64, &Rec) -> bool,
    ) -> usize {
        // a part that yields nothing (its totals disagree with its index) ends it: no spinning
        let (mut n, mut went) = (0, true);
        'parts: while went {
            let Some(s) = self.streams.get(stream) else {
                break 'parts;
            };
            // by the oldest each may hold: RAM (exact; None) and the absorbed segments
            let ram = s
                .order
                .iter()
                .map(|(&lsn, &time)| (time, self.order[&lsn].2, lsn))
                .min();
            // (exact from here: the bound `hold` keeps goes stale when the oldest are absorbed)
            if let Some(oldest) = ram {
                self.streams.get_mut(stream).unwrap().ram_oldest = oldest.0;
            }
            let s = &self.streams[stream];
            let mut parts: Vec<(Age, Option<Lsn>)> = s
                .cold
                .iter()
                .filter(|(_, cs)| cs.batches > 0)
                .map(|(&base, cs)| (cs.min, Some(base)))
                .chain(ram.map(|x| (x, None)))
                .collect();
            parts.sort_unstable();
            // the part to read, and the oldest any other part may hold
            let Some(&(_, base)) = parts.first() else {
                break 'parts;
            };
            let bound = parts.get(1).map(|p| p.0);
            let mut recs = match base {
                Some(base) => match self.seg_recs(r, s, base) {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::error!("reading the index of segment at {base}: {e}");
                        break 'parts;
                    }
                },
                None => s
                    .order
                    .iter()
                    .map(|(&lsn, &time)| {
                        let (ix, _, first) = self.order[&lsn];
                        let e = self.logs[ix as usize].batches[&first];
                        Rec {
                            lsn,
                            ix,
                            first,
                            e,
                            time,
                        }
                    })
                    .collect(),
            };
            recs.sort_unstable_by_key(|x| (x.time, x.first, x.lsn));
            let before = n;
            let mut raised = false;
            for x in recs {
                // where it stops, at another part's turn or at a batch within the limits, is
                // the oldest this part still holds: known from now on, so a trim with nothing
                // to forget does not read this part's index to find that out again
                let s = self.streams.get_mut(stream).unwrap();
                let (turn, age) = (
                    bound.is_some_and(|b| (x.time, x.first, x.lsn) >= b),
                    (x.time, x.first, x.lsn),
                );
                if turn || !over(s.bytes, &x) {
                    match base {
                        Some(base) => {
                            let min = &mut s.cold.get_mut(&base).unwrap().min;
                            raised = std::mem::replace(min, age) != age;
                            s.dirty = true;
                        }
                        None => s.ram_oldest = x.time,
                    }
                    if turn {
                        break;
                    }
                    break 'parts;
                }
                // forgotten oldest first: everything older is gone too
                let s = self.streams.get_mut(stream).unwrap();
                s.floor = s.floor.max((x.time, x.first, x.lsn + 1));
                s.dirty = true;
                match base {
                    Some(_) => self.forget_cold(r, x),
                    None => self.forget(r, x.lsn),
                }
                n += 1;
            }
            went = n > before || raised;
        }
        n
    }

    /// What the streams in RAM cost (`cost`, summed): every log in RAM is one of theirs.
    pub(super) fn hot_bytes(&self) -> usize {
        STREAM_COST * self.streams.len() + LOG_COST * self.logs.len()
    }

    /// Puts dormant streams that are not used for `idle_ms` out of RAM, and the least recently
    /// used ones while the streams in RAM cost more than `budget` bytes. Only a stream whose
    /// summary is written (not `dirty`) and with no batch in RAM leaves. Returns what left, for
    /// the caller to free off the store's lock (freeing takes longer than the sweeps).
    /// `keep`: a stream that stays whatever it costs (`Store::relieve`).
    pub(super) fn evict(&mut self, idle_ms: u64, budget: usize, keep: Option<&str>) -> Evicted {
        let logs = &self.logs;
        let idle = |n: &str, s: &StreamLog| {
            keep != Some(n)
                && !s.dirty
                && s.order.is_empty()
                && s.logs
                    .iter()
                    .all(|&ix| logs[ix as usize].batches.is_empty())
        };
        let mut held: usize = self.streams.values().map(cost).sum();
        let mut out: Vec<(u64, usize)> = self
            .streams
            .iter()
            .filter(|(n, s)| idle(n, s))
            .map(|(_, s)| (s.used, cost(s)))
            .collect();
        out.sort_unstable();
        // the newest use that leaves, and how many streams of that use do
        let (mut upto, mut ties, mut n) = (0, 0, 0);
        for (used, c) in out {
            if self.now.saturating_sub(used) < idle_ms && held <= budget {
                break;
            }
            held -= c;
            ties = if used == upto { ties + 1 } else { 1 };
            (upto, n) = (used, n + 1);
        }
        // one sweep of each map, not a lookup per stream: they are bigger than the caches
        let mut gone = vec![false; self.next_ix as usize];
        let streams: Vec<_> = self
            .streams
            .extract_if(|n, s| {
                let out = s.used < upto || s.used == upto && ties > 0;
                if !(out && idle(n, s)) {
                    return false;
                }
                ties -= (s.used == upto) as usize;
                for &ix in &s.logs {
                    gone[ix as usize] = true;
                }
                true
            })
            .collect();
        // (TigerStyle R1, negative space: a log leaves with no batch in RAM, so with no ack
        // pending under its index, which the free list gives the next log interned)
        assert!(
            !self.pending.keys().any(|&(ix, _)| gone[ix as usize]),
            "a log left RAM with a batch pending"
        );
        let logs: Vec<_> = self.logs.extract_if(|&ix, _| gone[ix as usize]).collect();
        self.ix.retain(|_, ix| !gone[*ix as usize]);
        self.fast.retain(|_, ix| !gone[*ix as usize]);
        self.free
            .extend((0..self.next_ix).filter(|&ix| gone[ix as usize]));
        // the maps keep their capacity: give it back once most of it is free
        self.streams.shrink_to_fit();
        self.logs.shrink_to_fit();
        self.free.shrink_to_fit();
        self.evictions += n as u64;
        (streams, logs)
    }
}

/// A log's run under one key in an absorbed segment, read a page at a time (`Inner::peek`):
/// what is read and not yet visited, how many of the run are read, and the next page's size
/// (0: the run is read).
pub(super) struct Page {
    base: Lsn,
    key: Vec<u8>,
    got: std::collections::VecDeque<(u64, Entry)>,
    skip: usize,
    size: usize,
}

impl Page {
    fn new(base: Lsn, key: Vec<u8>) -> Self {
        let got = Default::default();
        Page {
            base,
            key,
            got,
            skip: 0,
            size: 64,
        }
    }
}
