//! Reads: batches by id, tails, cursors, news and stream ends.

use super::*;

/// A stream's batches in an absorbed segment up to which a feed far behind reads its runs there
/// (`tail_picks`); past it, the segment's index from where the feed is: a read's entries, not
/// the whole run, under the store's lock.
const RUN_READ: u64 = if cfg!(test) { 8 } else { 1024 };

impl Store {
    /// The log's durable batch starting at `seq`; an index read error counts as absent.
    pub(super) fn durable_at(&self, g: &Inner, log: &LogId, seq: u64) -> Option<Entry> {
        let (ix, _) = g.log(log)?;
        match g.find(&self.reader, ix, seq) {
            Ok(e) => e.filter(|e| e.durable()),
            Err(e) => {
                tracing::error!("reading the index of {log:?}: {e}");
                None
            }
        }
    }

    /// When the batch of the record at `lsn` was accepted (ms, `Meta::accept_ms`: carried with
    /// it to every node, an earlier change; a record of format 1, its stamp); None if that does not read.
    pub fn time_at(&self, lsn: Lsn) -> Option<u64> {
        self.reader.accept_ms(lsn).ok().flatten()
    }

    /// When this node took the batch `id` (`time_at`); None if it holds no record of it.
    pub fn time_of_batch(&self, id: &BatchId) -> Option<u64> {
        let lsn = self
            .durable_at(&self.inner.lock(), &id.log, id.first_seq)?
            .lsn;
        self.time_at(lsn)
    }

    /// Durable copy with this exact checksum present (or aged out by retention)?
    pub fn has(&self, id: &BatchId, crc: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, false);
        g.went(&self.reader, &id.log, id.first_seq, id.first_seq + 1)
            || self
                .durable_at(&g, &id.log, id.first_seq)
                .is_some_and(|e| e.crc == crc)
    }

    /// From `seq`, past the range of the log that went here and holds it (retention, or an
    /// owner's word of its source's, `gone_below`): `seq` itself if it did not go. What `has`
    /// vouches for without a batch.
    pub fn past_gone(&self, log: &LogId, seq: u64) -> u64 {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        g.past_gone(log, seq)
    }

    /// The batch at `lsn`. None: the log has dropped it since its index was read (retention,
    /// a trim confirmed meanwhile), and a read passes over it; `Err`: its record does not read
    /// (a disk read error, damage), and a read stops at it (the CursorFeed model in crates/models/src/livefeed.rs,
    /// StopAtDamage): passing over it would hand a reader the log with a hole.
    fn read_batch(&self, lsn: Lsn) -> Result<Option<Batch>, String> {
        let damaged = |e: String| {
            let e = format!("reading lsn {lsn}: {e}");
            tracing::error!("{e}");
            e
        };
        // (none: gone since; a record that does not read, or no batch: damage)
        let r = self.reader.read(lsn).map_err(|e| damaged(e.to_string()))?;
        // (with when it was accepted, its record's: a batch sent on from here carries it)
        let batch = |r: icecore_storage::Record| {
            let mut b = Batch::parse(r.payload)?;
            b.accept_ms = Some(r.meta.accept_ms);
            Ok::<_, anyhow::Error>(b)
        };
        r.map(batch).transpose().map_err(|e| damaged(e.to_string()))
    }

    /// Raw batch bytes for `lsns`, in order, without server-side `Batch::parse` (every disk read
    /// is still validated by `icecore_storage`'s per-record CRC-32C). Same `Ok(None)` vs `Err`
    /// contract as `read_batch`.
    pub(super) fn read_raw_many(&self, lsns: &[Lsn]) -> Vec<Result<Option<bytes::Bytes>, String>> {
        self.reader
            .read_payload_many(lsns)
            .into_iter()
            .zip(lsns.iter().copied())
            .map(|(r, lsn)| {
                r.map_err(|e| {
                    let msg = format!("reading lsn {lsn}: {e}");
                    tracing::error!("{msg}");
                    msg
                })
            })
            .collect()
    }

    pub fn get(&self, id: &BatchId) -> Option<Batch> {
        self.try_get(id).ok().flatten()
    }

    /// `get`, with a batch that does not read told apart from one that is not here.
    pub fn try_get(&self, id: &BatchId) -> Result<Option<Batch>, String> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, true);
        let Some(e) = self.durable_at(&g, &id.log, id.first_seq) else {
            return Ok(None);
        };
        drop(g);
        self.read_batch(e.lsn)
    }

    /// Raw batch bytes for `id` without `Batch::parse`, keeping `try_get`'s `Ok(None)` vs `Err`
    /// contract (per-record CRC-32C still validated by `icecore_storage`).
    pub fn try_get_raw(&self, id: &BatchId) -> Result<Option<bytes::Bytes>, String> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, true);
        let Some(e) = self.durable_at(&g, &id.log, id.first_seq) else {
            return Ok(None);
        };
        drop(g);
        self.read_raw_many(&[e.lsn]).pop().unwrap()
    }

    /// A stream's own floors (its retention's, the epoch it is deleted below, and the LSN it
    /// was given up below), in RAM or
    /// from its summary, remembered in `seen` for the call. A summary that does not read is an
    /// error (logged), not a stream without floors: it may be deleted.
    pub(super) fn floor_of(
        &self,
        g: &Inner,
        stream: &str,
        seen: &mut HashMap<String, Floors>,
    ) -> crate::summary::Result<Floors> {
        if let Some(s) = g.streams.get(stream) {
            return Ok(s.floors());
        }
        if let Some(&f) = seen.get(stream) {
            return Ok(f);
        }
        let sum = self.db.stream(stream);
        let sum = sum.inspect_err(|e| tracing::error!("the floors of {stream:?}: {e}"))?;
        let f = sum.map_or(((0, 0, 0), 0, 0), |s| (s.floor, s.epoch_floor, s.since));
        seen.insert(stream.to_string(), f);
        Ok(f)
    }

    /// Durable batches at LSNs `from..`, optionally only one stream, up to about `max_bytes`.
    /// Returns the batches and the next LSN to ask for: up to a batch that does not read, and
    /// `Err` if that is the one at `from`.
    pub fn tail(
        &self,
        from: u64,
        stream: Option<&str>,
        max_bytes: usize,
    ) -> Result<(Vec<Batch>, u64), String> {
        let (wanted, mut next) = self.tail_picks(from, stream, max_bytes)?;
        let mut out = vec![];
        for (lsn, _, _, _) in wanted {
            match self.read_batch(lsn) {
                Ok(b) => out.extend(b),
                // up to it, and the next position at it (`read_batch`); none: the error
                Err(e) if lsn == from => return Err(e),
                Err(_) => {
                    next = lsn;
                    break;
                }
            }
        }
        Ok((out, next))
    }

    /// Like `tail`, returning `(LogId, first_seq, end_seq, raw_bytes)` without server-side
    /// `Batch::parse` (every disk read is still validated by `icecore_storage`'s per-record
    /// CRC-32C) and stopping at any batch that does not read (`TailWatch`, `StopAtDamage`).
    pub fn tail_raw(
        &self,
        from: u64,
        stream: Option<&str>,
        max_bytes: usize,
    ) -> Result<(Vec<RawTailItem>, u64), String> {
        let (wanted, mut next) = self.tail_picks(from, stream, max_bytes)?;
        let lsns: Vec<Lsn> = wanted.iter().map(|x| x.0).collect();
        let mut out = Vec::with_capacity(wanted.len());
        for ((lsn, log, first_seq, end_seq), res) in
            wanted.into_iter().zip(self.read_raw_many(&lsns))
        {
            match res {
                Ok(b) => out.extend(b.map(|b| (log, first_seq, end_seq, b))),
                Err(e) if lsn == from => return Err(e),
                Err(_) => {
                    next = lsn;
                    break;
                }
            }
        }
        Ok((out, next))
    }

    fn tail_picks(
        &self,
        from: u64,
        stream: Option<&str>,
        max_bytes: usize,
    ) -> Result<(Vec<TailPick>, u64), String> {
        let mut g = self.inner.lock();
        if let Some(s) = stream {
            self.wake(&mut g, s, true);
        }
        let mut size = 0usize;
        let mut wanted = vec![];
        let mut last_seen = None;
        // absorbed segments first (a subscriber far behind), from their LSN index: what the
        // store does not serve is passed over. A dormant stream's floor comes from its summary.
        let mut at = from.max(self.reader.first_lsn());
        let mut n = g.cold_end.saturating_sub(at).min(1024) as usize;
        // A feed of one stream reads the entries of its stream's own records there (each log's
        // run in the segment, by key: `seg_recs`), not every stream's: a feed woken by its
        // stream's next batch is behind every segment absorbed since, and read them all, an
        // index read a key, to find its own (50k streams with a subscriber each: 100 events/s).
        // Each is then checked as any is, below.
        let own = match stream.and_then(|s| g.streams.get(s)) {
            // (past its newest absorbed batch: none of them to read, whatever segments end
            // past it, `a_feed_past_its_stream_s_absorbed_batches_reads_no_run_of_them`)
            Some(st) if at < g.cold_end && st.cold_last < at => Some((vec![], true)),
            Some(st) if at < g.cold_end => {
                let (mut lsns, mut all) = (vec![], true);
                for (&base, cs) in st.cold.iter() {
                    if cs.end <= at || cs.batches == 0 || lsns.len() > n {
                        continue;
                    }
                    // a segment it fills is read from its own index where the feed is: its
                    // runs there were read whole each read, under this lock (one feed far
                    // behind held the node 50-170 ms a read)
                    if cs.batches > RUN_READ {
                        all = false;
                        if lsns.is_empty() {
                            at = at.max(base);
                            n = g.cold_end.saturating_sub(at).min(1024) as usize;
                        }
                        break;
                    }
                    let recs = g
                        .seg_recs(&self.reader, st, base)
                        .map_err(|e| e.to_string());
                    lsns.extend(recs?.into_iter().map(|x| x.lsn).filter(|&l| l >= at));
                }
                lsns.retain(|&l| l < g.cold_end);
                // all of them, or the first `n` (and the feed reads on from the next)
                all &= lsns.len() <= n;
                lsns.truncate(n);
                (!lsns.is_empty() || all).then_some((lsns, all))
            }
            _ => None,
        };
        let read = match &own {
            Some((lsns, _)) => (lsns.iter())
                .map(|&lsn| self.reader.entries(lsn, 1))
                .collect::<icecore_storage::Result<Vec<_>>>()
                .map(|v| v.concat()),
            None => self.reader.entries(at, n),
        };
        let es = match read {
            Ok(es) => es,
            Err(e) => {
                let e = format!("reading the log's index at lsn {at}: {e}");
                tracing::error!("{e}");
                return Err(e);
            }
        };
        let all_own = own.is_some_and(|(_, all)| all);
        let listed = es.len();
        let mut floors = HashMap::new();
        let mut checked = 0;
        for e in es {
            if size >= max_bytes {
                break;
            }
            // a record of a stream the feed is for, that the node still holds
            let l = decode_log_key(&e.meta.key).ok().filter(|l| {
                stream.is_none_or(|s| l.stream == s) && e.lsn >= g.floor && !g.dead.contains(&e.lsn)
            });
            // then its stream's own floors: one whose summary does not read may be
            // deleted, or not, so the feed waits at its record (neither served nor skipped)
            let want = match l
                .as_ref()
                .map(|l| (self.floor_of(&g, &l.stream, &mut floors), l.epoch))
            {
                Some((Err(_), _)) => break,
                Some((Ok(floors), epoch)) => g.visible(e.lsn, &e.meta, epoch, floors),
                None => false,
            };
            at = e.lsn + 1;
            last_seen = Some(e.lsn);
            checked += 1;
            if want && let Some(log) = l {
                size += e.payload_len as usize;
                wanted.push((
                    e.lsn,
                    log,
                    e.meta.first_seq,
                    e.meta.first_seq + e.meta.count as u64,
                ));
            }
        }
        // (a feed of one stream that took all its own entries there passes over the others')
        if all_own && checked == listed && at < g.cold_end && size < max_bytes {
            at = g.cold_end;
            last_seen = Some(at - 1);
        }
        // then RAM's, once past them. A feed of one stream walks the stream's own batches
        // (`StreamLog::order`, which holds every one of them `order` does), not every stream's:
        // with a feed per stream that walk was each append times the number of streams, under
        // the store's lock. The LSNs between them are other streams': it passes over them all.
        let upto = if at >= g.cold_end { g.contiguous } else { at };
        let end = upto.max(at);
        match stream.map(|s| g.streams.get(s)) {
            Some(own) => {
                let mut all = true;
                for (&lsn, _) in own.into_iter().flat_map(|x| x.order.range(at..end)) {
                    if size >= max_bytes {
                        all = false;
                        break;
                    }
                    last_seen = Some(lsn);
                    if let Some(&(ix, len, first)) = g.order.get(&lsn)
                        && let l = &g.logs[ix as usize]
                        && let Some(e) = l.batches.get(&first)
                    {
                        size += len as usize;
                        wanted.push((lsn, l.id.clone(), first, first + e.count as u64));
                    }
                }
                if all && end > at {
                    last_seen = Some(end - 1);
                }
            }
            None => {
                for (&lsn, &(ix, len, first)) in g.order.range(at..end) {
                    if size >= max_bytes {
                        break;
                    }
                    last_seen = Some(lsn);
                    let l = &g.logs[ix as usize];
                    if let Some(e) = l.batches.get(&first) {
                        size += len as usize;
                        wanted.push((lsn, l.id.clone(), first, first + e.count as u64));
                    }
                }
            }
        }
        Ok((wanted, last_seen.map_or(from, |lsn| lsn + 1)))
    }

    /// Visits the stream's durable batches in LSN order from the LSN `start` picks (on the
    /// view; None: nothing to visit), until `f` returns false: those in absorbed segments on a
    /// view of them, their index reads without the store's lock, then the rest under it (up to
    /// `contiguous` for a reader that must never skip one). Skips absorbed segments with nothing
    /// logged at or after `min_time`, and on the view the logs not in `only` (None: all).
    pub(super) fn visit_stream(
        &self,
        stream: &str,
        hot: impl Fn(&Log) -> Vec<(u64, Entry)>,
        start: impl FnOnce(&Inner) -> Res<Option<Lsn>>,
        (contiguous, min_time): (bool, u64),
        only: Option<&[LogId]>,
        mut f: impl FnMut(&Inner, Rec) -> bool,
    ) -> Res<()> {
        let r = &self.reader;
        let v = {
            let mut g = self.inner.lock();
            g.wake(&self.db, r, stream, true)?;
            g.view(stream, hot, only)
        };
        (self.viewed).fetch_add(v.logs.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let mut done = false;
        let read = start(&v).and_then(|from| {
            let Some(from) = from else {
                done = true;
                return Ok(from);
            };
            v.stream_from(r, stream, (from, v.cold_end), min_time, |x| {
                done = !f(&v, x);
                !done
            })?;
            Ok(Some(from))
        });
        self.unlocked_reads
            .fetch_add(v.reads.get(), std::sync::atomic::Ordering::Relaxed);
        let from = read?;
        let Some(from) = from.filter(|_| !done) else {
            return Ok(());
        };
        let mut g = self.inner.lock();
        // it may have left RAM since: back for the rest
        g.wake(&self.db, r, stream, true)?;
        let upto = if contiguous { g.contiguous } else { Lsn::MAX };
        g.stream_from(r, stream, (from.max(v.cold_end), upto), min_time, |x| {
            f(&g, x)
        })
    }

    /// The stream's durable batches the cursor has not covered, in this node's order, up to about
    /// `max_bytes`, and the cursor past them. A writer's batch waits until its predecessor is
    /// here or gone (per-writer order): a read passes over what the log forgot (`Log::gone`)
    /// and stops at what never came; nothing else is skipped (only LSNs below `contiguous` are
    /// read). A batch that does not read ends them, the cursor at it, and is `Err` if it is the
    /// first (`read_batch`).
    pub fn read_cursor(
        &self,
        stream: &str,
        cursor: &Cursor,
        max_bytes: usize,
    ) -> Result<(Vec<bytes::Bytes>, Cursor), String> {
        let (bytes, moved) = self.read_logs(stream, cursor, max_bytes, None, &|_| u64::MAX)?;
        let mut next = cursor.clone();
        next.extend(moved);
        Ok((bytes, next))
    }

    /// The logs of the stream a live feed at `cursor` may read anything of: those with news
    /// since it last asked (`Inner::stamp`), and those it was behind in then. It read every
    /// other to its end, which only news moves, so a read of these reads what a read of every
    /// log does (`model_news`), at the cost of what changed and not of every log the stream
    /// had (crates/models/src/livefeed.rs, CursorNews: Behind and MarkAtPick).
    pub fn news(&self, stream: &str, cursor: &Cursor, news: &mut News) -> Vec<LogId> {
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, true);
        let g = &mut *g;
        let mut ixs: BTreeSet<u32> = (news.behind.iter())
            .filter_map(|id| g.ix.get(id).copied())
            .collect();
        match g.streams.get_mut(stream) {
            // (a feed that asked before the stream came to RAM, the first to ask since among
            // them: every log, and its news is kept from now on)
            Some(s) if news.mark < s.woke => {
                s.fed = true;
                ixs = s.logs.clone();
            }
            Some(s) => {
                use std::ops::Bound::{Excluded, Unbounded};
                let since = s.news.range((Excluded(news.mark), Unbounded));
                ixs.extend(since.map(|(_, &ix)| ix));
                ixs.retain(|ix| s.logs.contains(ix));
            }
            None => ixs.clear(),
        }
        let g = &*g;
        // (one read to its end and past what it forgot, below which the object store is read
        // (`read_cursor_cold`): only `Inner::index` and `forget` move either, and stamp it)
        let behind = |l: &&Log| position(cursor, &l.id).unwrap_or(0) < l.high.max(l.trimmed);
        news.mark = g.stamp;
        news.behind = (ixs.into_iter().map(|ix| &g.logs[ix as usize]))
            .filter(behind)
            .map(|l| l.id.clone())
            .collect();
        news.behind.clone()
    }

    /// `read_cursor` of the logs `only` names (None: all the stream's; another's batch may be
    /// read too), and where it moved the cursor: each log it read and its place past it, in
    /// the order to apply them. Of each log, only the batches that end at or before `cap` of
    /// it: one past it waits as one not yet here does, and takes none of the read's room (an
    /// owned stream's owner logs, read as far as their owner said: `LocalNode::owner_end`).
    pub fn read_logs(
        &self,
        stream: &str,
        cursor: &Cursor,
        max_bytes: usize,
        only: Option<&[LogId]>,
        cap: &dyn Fn(&LogId) -> u64,
    ) -> Result<(Vec<bytes::Bytes>, Moved), String> {
        let (read, moved) = self.read_logs_at(stream, cursor, max_bytes, only, cap)?;
        Ok((read.into_iter().map(|(b, _)| b).collect(), moved))
    }

    /// `read_logs`, each batch with when this node logged it (ms, its record's stamp, read by
    /// the LSN the batch was read at; 0 if that does not read): a reader's dedup window goes by
    /// these.
    pub fn read_logs_timed(
        &self,
        stream: &str,
        cursor: &Cursor,
        max_bytes: usize,
        only: Option<&[LogId]>,
        cap: &dyn Fn(&LogId) -> u64,
    ) -> Result<(Vec<(bytes::Bytes, u64)>, Moved), String> {
        let (read, moved) = self.read_logs_at(stream, cursor, max_bytes, only, cap)?;
        let timed = read
            .into_iter()
            .map(|(b, lsn)| (b, self.time_at(lsn).unwrap_or(0)));
        Ok((timed.collect(), moved))
    }

    fn read_logs_at(
        &self,
        stream: &str,
        cursor: &Cursor,
        max_bytes: usize,
        only: Option<&[LogId]>,
        cap: &dyn Fn(&LogId) -> u64,
    ) -> Result<(Vec<(bytes::Bytes, Lsn)>, Moved), String> {
        let r = &self.reader;
        // the cursor's entries it moved (`next`: the cursor with them)
        let mut moved: HashMap<LogId, u64> = HashMap::new();
        let pos = |moved: &HashMap<LogId, u64>, id: &LogId| {
            (moved.get(id).copied())
                .or_else(|| position(cursor, id))
                .unwrap_or(0)
        };
        // (a cursor in a range the log forgot reads on past it, to what it holds or never had;
        // a folded epoch is read to its end: `position`)
        let from = |l: &Log| position(cursor, &l.id).unwrap_or(0);
        // each log's first RAM batch past its cursor (the one holding it, else the next): an
        // unread batch in RAM may precede the log's absorbed ones. And those in a range the
        // log forgot past it: a read passes over what went, and would take them for gone
        let hot = |l: &Log| {
            use std::ops::Bound::{Excluded, Unbounded};
            let c = from(l);
            let at = l.batches.range(..=c).next_back();
            (at.into_iter())
                .chain(l.batches.range((Excluded(c), Unbounded)).next())
                .map(|(&s, &e)| (s, e))
                .chain(l.held_in_gone(c))
                .collect()
        };
        // start at the earliest LSN of an unread batch of any of the stream's logs
        let start = |v: &Inner| {
            let mut start: Option<Lsn> = None;
            for ix in 0..v.logs.len() as u32 {
                let (mut lsn, at) = (None, from(&v.logs[ix as usize]));
                if at == FOLDED {
                    continue;
                }
                v.log_from(r, ix, (at, u64::MAX), |_, e| {
                    lsn = e.durable().then_some(e.lsn);
                    false
                })?;
                if let Some(l) = lsn {
                    start = Some(start.map_or(l, |s| s.min(l)));
                }
            }
            Ok(start)
        };
        let (mut size, mut out, mut blocked) = (0usize, vec![], BTreeSet::new());
        let mut walk = Ok(());
        let read = self.visit_stream(stream, hot, start, (true, 0), only, |g, x| {
            if size >= max_bytes {
                return false;
            }
            let l = &g.logs[x.ix as usize];
            let c = pos(&moved, &l.id);
            if blocked.contains(&l.id) || x.first + x.e.count as u64 <= c {
                return true;
            }
            let cap = cap(&l.id);
            if x.first + x.e.count as u64 > cap {
                blocked.insert(l.id.clone());
                return true;
            }
            // the batch is next if only what the log forgot lies between, and none it holds: a
            // range it dropped with a segment may hold batches of it in others (copies, late ones)
            let held_before = || g.overlap(r, x.ix, c, x.first).map_or(true, |o| o.is_some());
            if x.first > l.past_gone(c) || x.first > c && held_before() {
                // its next batches may be later in this node's order (copied forward): take
                // them by sequence now, as far as the log goes on without a gap (what it forgot
                // is none). That is all of it this read takes: what follows lies past a gap (or
                // the read is full).
                let mut at = c;
                let walked = g.log_from(r, x.ix, (c, u64::MAX), |s, e| {
                    let due = size < max_bytes
                        && (at..=l.past_gone(at)).contains(&s)
                        && s + e.count as u64 <= cap
                        && e.durable();
                    if due {
                        at = s + e.count as u64;
                        size += e.len as usize;
                        out.push((e.lsn, l.id.clone(), at));
                    }
                    due
                });
                walk = std::mem::replace(&mut walk, Ok(())).and(walked); // logged with the read's
                if at > c {
                    moved.insert(l.id.clone(), at);
                }
                blocked.insert(l.id.clone());
                return true;
            }
            moved.insert(l.id.clone(), x.first + x.e.count as u64);
            size += x.e.len as usize;
            out.push((x.lsn, l.id.clone(), x.first + x.e.count as u64));
            true
        });
        let read = read.and(walk);
        if let Err(e) = read {
            tracing::error!("reading the index of stream {stream}: {e}");
        }
        // each batch read, with its log's place past it; a batch that does not read ends them
        let lsns: Vec<Lsn> = out.iter().map(|x| x.0).collect();
        let mut bytes = vec![];
        let mut past = vec![];
        for ((lsn, id, end), res) in out.into_iter().zip(self.read_raw_many(&lsns)) {
            match res {
                Ok(b) => {
                    bytes.extend(b.map(|b| (b, lsn)));
                    past.push((id, end));
                }
                Err(e) if past.is_empty() => return Err(e),
                // the cursor past what was read, and at the batch that does not (a log's
                // batches are read in sequence: its last is its furthest)
                Err(_) => return Ok((bytes, past)),
            }
        }
        Ok((bytes, moved.into_iter().collect()))
    }

    /// A cursor at the first batch this node logged at or after `time_ms`; `u64::MAX`: the end.
    pub fn cursor_at(&self, stream: &str, time_ms: u64) -> Cursor {
        let mut c = Cursor::new();
        // each log's end as the scan starts: a log the scan finds nothing in starts there,
        // not at its end once the scan is over, which a batch made durable meanwhile (a
        // peer's copy) is below, neither found nor read
        let ends = std::cell::RefCell::new(HashMap::new());
        // the end (u64::MAX) is polled often: no batch is at or after it, so skip the scan
        if time_ms != u64::MAX {
            // per log the lowest sequence logged at or after it: the first found, unless a log
            // has batches later in this node's order than ones after them (copied forward)
            let (logs, mut ooo) = (std::cell::Cell::new(0), false);
            let start = |v: &Inner| {
                // (a log whose batches are all older has nothing to find: the scan does not
                // wait for it, which read the stream to its end for a log that stopped)
                logs.set(v.logs.values().filter(|l| l.newest >= time_ms).count());
                let end = |l: &Log| (l.id.clone(), l.high.max(l.trimmed));
                *ends.borrow_mut() = v.logs.values().map(end).collect();
                Ok(Some(0))
            };
            let read = self.visit_stream(
                stream,
                |_| vec![],
                start,
                (false, time_ms),
                None,
                |g, x| {
                    let l = &g.logs[x.ix as usize];
                    if x.time >= time_ms {
                        let at = c.entry(l.id.clone()).or_insert(x.first);
                        *at = (*at).min(x.first);
                        ooo |= l.ooo;
                    }
                    ooo || c.len() < logs.get()
                },
            );
            if let Err(e) = read {
                tracing::error!("reading the index of stream {stream}: {e}");
            }
        }
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, true);
        for &ix in g.streams.get(stream).into_iter().flat_map(|s| &s.logs) {
            let l = &g.logs[ix as usize];
            if !c.contains_key(&l.id) {
                // (a log that came after the scan started: all of it came after it, so from
                // its start; the end is the end)
                let end = match time_ms {
                    u64::MAX => l.high.max(l.trimmed),
                    _ => ends.borrow().get(&l.id).copied().unwrap_or(l.trimmed),
                };
                c.insert(l.id.clone(), end);
            }
        }
        for l in self.retired_logs(&g, Some(stream), &HashMap::new()) {
            c.entry(l.id).or_insert(l.high.max(l.trimmed));
        }
        c
    }

    /// What a reader's fold asks each node (the CursorBound model in crates/models/src/cursor.rs, Ask): per writer log of
    /// the stream here, where retention took it to and one past the highest sequence it holds
    /// or has reserved (Pending: a reserved batch may be acknowledged after the fold), and per
    /// writer the newest epoch
    /// below which it takes no batch (`Inner::newest`). Under the lock `reserve_fenced` takes.
    pub fn ends(&self, stream: &str) -> Res<Ends> {
        let mut g = self.inner.lock();
        g.wake(&self.db, &self.reader, stream, true)?;
        // (trimmed, end): a reader past either is past the end here (TrimDone: what retention
        // took is read by no one, and a fold names no log it took all of)
        let mut ends = BTreeMap::new();
        for &ix in g.streams.get(stream).into_iter().flat_map(|s| &s.logs) {
            let l = &g.logs[ix as usize];
            let reserved = l
                .batches
                .iter()
                .next_back()
                .map_or(0, |(s, e)| s + e.count as u64);
            let end = l.high.max(l.trimmed).max(reserved);
            ends.insert(l.id.clone(), (l.trimmed, end));
        }
        for l in self.retired_logs(&g, Some(stream), &HashMap::new()) {
            let end = l.high.max(l.trimmed);
            ends.entry(l.id).or_insert((end, end));
        }
        let writers: BTreeSet<String> = ends.keys().map(|l| l.writer.clone()).collect();
        let mut newest = BTreeMap::new();
        for w in writers {
            let n = g.newest(&self.db, stream, &w)?;
            newest.insert(w, n);
        }
        Ok((ends, newest))
    }

    /// Where a live feed starting now joins: the LSN its tail starts at and, per log of the
    /// stream, the sequence it is next due (the end of the log's contiguous run below that
    /// LSN). Read under one lock, so no batch falls between the two. A feed of every stream
    /// (`None`) reads every dormant stream's summary for it.
    pub fn live_start(&self, stream: Option<&str>) -> (Lsn, HashMap<LogId, u64>) {
        let mut g = self.inner.lock();
        if let Some(s) = stream {
            self.wake(&mut g, s, true);
        }
        let (dormant, since) = self.dormant_logs(&mut g, stream);
        let retired = self.retired_logs(&g, stream, &since);
        let pos = g.contiguous;
        // batches durable at or past `pos` (out of LSN order; all in RAM) cut a log's run
        let mut cut: HashMap<u32, u64> = HashMap::new();
        // (one below what went is held there, a late one: it cuts the run too; one at or past
        // the run's end cuts nothing, `min(end)` below)
        for (_, &(ix, _, first)) in g.order.range(pos..).filter(|x| !g.copied.contains(x.0)) {
            let c = cut.entry(ix).or_insert(first);
            *c = (*c).min(first);
        }
        let mut next: HashMap<LogId, u64> = g
            .logs
            .iter()
            .filter(|(_, l)| stream.is_none_or(|s| l.id.stream == s))
            .map(|(ix, l)| {
                let end = l.contiguous();
                (l.id.clone(), cut.get(ix).map_or(end, |&c| c.min(end)))
            })
            .collect();
        // a dormant log has no batch in RAM: its run ends at its contiguous end; so does a
        // retired one (a dormant stream's summary may still list it)
        for l in dormant {
            let end = l.contiguous();
            next.insert(l.id, end);
        }
        for l in retired {
            next.entry(l.id).or_insert(l.contig.max(l.trimmed));
        }
        (pos, next)
    }
}

impl Store {
    /// Event-time ordered read of locally durable events of one stream with
    /// `event_time_us >= from`. Ties break on (writer, epoch, seq), so every node with the same
    /// content returns the same order.
    ///
    /// At most `limit` events and about `READ_BYTES` of them (`First`): the first in that order.
    ///
    /// Limitation: scans the whole stream (and lists its batches' LSNs, 8 bytes each); an
    /// event-time index per sealed segment replaces this when streams outgrow a scan.
    pub fn read(
        &self,
        stream: &str,
        from: u64,
        limit: usize,
    ) -> Result<(Vec<Event>, Vec<Frontier>), String> {
        self.read_kept(stream, from, limit, &|_| true)
    }

    /// `read` of the events `keep` keeps: one it does not takes none of the `limit` (an owned
    /// stream's events readers do not read yet: `LocalNode::owner_end`).
    pub fn read_kept(
        &self,
        stream: &str,
        from: u64,
        limit: usize,
        keep: &dyn Fn(&Event) -> bool,
    ) -> Result<(Vec<Event>, Vec<Frontier>), String> {
        // what the read covers, taken before it: batches durable meanwhile may be read too, but
        // are never claimed without being read
        let mut cov: Vec<Frontier> = {
            let mut g = self.inner.lock();
            self.wake(&mut g, stream, true);
            let logs = g.streams.get(stream).into_iter().flat_map(|s| &s.logs);
            logs.map(|&ix| Self::frontier_of(&g.logs[ix as usize]))
                .collect()
        };
        cov.sort_by(|a, b| a.log.cmp(&b.log));
        let mut lsns = vec![];
        let read = self.visit_stream(
            stream,
            |_| vec![],
            |_| Ok(Some(0)),
            (false, 0),
            None,
            |_, x| {
                lsns.push(x.lsn);
                true
            },
        );
        // (an index or a batch that does not read fails the read: its coverage claims every
        // batch of the stream, so one left out would be taken for none there: an earlier change)
        read.map_err(|e| format!("reading the index of stream {stream}: {e}"))?;
        // a batch at a time: the read holds one batch and the events it keeps, not the stream
        let mut first = First::new(limit, READ_BYTES);
        for l in lsns {
            if let Some(b) = self.read_batch(l)? {
                let events = b.try_events().map_err(|e| format!("{:?}: {e:#}", b.id))?;
                for ev in (events.into_iter()).filter(|ev| ev.event_time_us >= from && keep(ev)) {
                    first.offer(ev);
                }
            }
        }
        let out = first.into_events();
        Ok((out, cov))
    }
}
