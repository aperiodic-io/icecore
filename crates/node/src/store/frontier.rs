//! Frontiers, inventories, gaps and the peers' positions.

use super::*;

impl Store {
    /// The logs of every dormant stream (from their summaries): `stream` None. A stream whose
    /// summary predates segments retention dropped since is woken instead (`reconcile`): its
    /// logs are then in RAM. Any other `stream`: nothing. With the `since` of each of them
    /// that has retired logs (`retired_logs`).
    pub(super) fn dormant_logs(
        &self,
        g: &mut Inner,
        stream: Option<&str>,
    ) -> (Vec<Log>, HashMap<String, Lsn>) {
        let (mut out, mut stale, mut since) = (vec![], vec![], HashMap::new());
        // (one stream is woken, in RAM: no summary is read for it, and none of the others')
        if stream.is_some() {
            return (out, since);
        }
        let floor = g.floor;
        let read = self.db.each(|name, s| {
            if g.streams.contains_key(name) {
                return;
            }
            // (and one with a gap below a log's floor: a write in flight at its checkpoint may
            // have held it, failed or lost in a crash since, and the wake takes it: as a
            // stream in RAM answers, `below_held`)
            let gap = s.logs.iter().any(|l| l.contig < l.trimmed);
            match gap || s.cold.first().is_some_and(|c| c.0 < floor) {
                true => stale.push(name.to_string()),
                false => {
                    if s.retired {
                        since.insert(name.to_string(), s.since);
                    }
                    out.extend(s.logs.into_iter().map(|l| log_of(name, l)))
                }
            }
        });
        if let Err(e) = read {
            tracing::error!("{e}");
        }
        for name in stale {
            self.wake(g, &name, false);
        }
        (out, since)
    }

    /// The retired logs of `stream` (None: of every stream), from their records: those their
    /// stream still goes by (`Inner::restore`). A stream must be in RAM, or dormant with its
    /// `since` in `dormant` (`dormant_logs`). A log in RAM is not one; a dormant stream's
    /// summary may list one too, and its entry is the one to go by.
    /// Limitation: a scan of the stream's records (of all of them for None) a listing; a count
    /// per stream, or records only of logs that cannot be woken, if listings show in a profile.
    pub(super) fn retired_logs(
        &self,
        g: &Inner,
        stream: Option<&str>,
        dormant: &HashMap<String, Lsn>,
    ) -> Vec<Log> {
        let since = |name: &str| match g.streams.get(name) {
            Some(s) => s.retired.then_some(s.since),
            None => dormant.get(name).copied(),
        };
        if stream.is_some_and(|s| since(s).is_none()) {
            return vec![];
        }
        match self.db.retired_from(&stream.map_or(vec![], retired_prefix)) {
            Ok(v) => (v.into_iter())
                .filter(|(name, _, at)| since(name) == Some(*at))
                .map(|(name, l, _)| log_of(&name, l))
                .filter(|l| !g.ix.contains_key(&l.id))
                .collect(),
            Err(e) => {
                tracing::error!("{e}");
                vec![]
            }
        }
    }

    /// The end of the log's durable batch starting at `seq`, if its LSN is below `pos` (a tail
    /// from `pos` does not return it).
    pub fn durable_below(&self, log: &LogId, seq: u64, pos: Lsn) -> Option<u64> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, true);
        let e = self.durable_at(&g, log, seq)?;
        (e.lsn < pos).then_some(seq + e.count as u64)
    }

    /// The LSN a subscription "from now" starts at.
    pub fn durable_len(&self) -> u64 {
        self.inner.lock().contiguous
    }

    pub fn totals(&self) -> (u64, u64, u64) {
        let g = self.inner.lock();
        (g.batches, g.events, g.bytes)
    }

    /// (Contiguous past what went, not past the floor: a sequence never held below it is
    /// missing, and repair brings it.)
    pub(super) fn frontier_of(l: &Log) -> Frontier {
        let contiguous = l.contiguous();
        Frontier {
            log: l.id.clone(),
            contiguous,
            high: l.high.max(contiguous),
        }
    }

    /// The first sequence of the log that retention has not forgotten here, and the epoch
    /// its stream is deleted below: what the archive goes by (`Archive::pass`).
    pub fn begins(&self, log: &LogId) -> (u64, u64) {
        let mut g = self.inner.lock();
        self.wake(&mut g, &log.stream, false);
        let first = self.reader.first_lsn();
        let floor = g.log(log).map_or(0, |(_, l)| {
            let gone = l.cold.iter().take_while(|c| c.base < first);
            gone.fold(l.trimmed, |t, c| t.max(c.hi))
        });
        (floor, g.epoch_floor(&log.stream))
    }

    /// Whether retention has forgotten sequence `seq` of the log here.
    pub fn trimmed(&self, log: &LogId, seq: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        g.trimmed(&self.reader, log, seq)
    }

    /// A log's durable batches from sequence `from` (one that starts before it included), up to
    /// about `max_bytes` (repair).
    /// `Err`: the first of them does not read (`read_batch`); one after the first that does
    /// not ends them.
    pub fn log_batches(
        &self,
        log: &LogId,
        from: u64,
        max_bytes: usize,
    ) -> Result<Vec<bytes::Bytes>, String> {
        let got = self.log_batches_below(log, from, max_bytes, Lsn::MAX)?;
        Ok(got.into_iter().map(|b| b.0).collect())
    }

    /// `log_batches`, up to the first batch logged at or past LSN `below` (an archive pass's
    /// sync: under write caching what was written after it may not be fsynced yet), each with
    /// its LSN (`time_at` says when this node took it).
    pub fn log_batches_below(
        &self,
        log: &LogId,
        from: u64,
        max_bytes: usize,
        below: Lsn,
    ) -> Result<Vec<(bytes::Bytes, Lsn)>, String> {
        let lsns: Vec<Lsn> = {
            let mut g = self.inner.lock();
            // (a dormant stream's from its summary: a peer's repair fetches every log)
            let v = self.asleep(&g, log);
            if v.is_none() {
                self.wake_log(&mut g, log, false);
            }
            let g = v.as_ref().unwrap_or(&g);
            let Some((ix, _)) = g.log(log) else {
                return Ok(vec![]);
            };
            let mut size = 0usize;
            let mut out = vec![];
            let read = g.log_from(&self.reader, ix, (from, u64::MAX), |_, e| {
                if size >= max_bytes || e.durable() && e.lsn >= below {
                    return false;
                }
                if e.durable() {
                    size += e.len as usize;
                    out.push(e.lsn);
                }
                true
            });
            if let Err(e) = read {
                tracing::error!("reading the index of {log:?}: {e}");
            }
            out
        };
        // up to a batch that does not read: what follows it is not the log's next
        let mut out = vec![];
        for (res, &lsn) in self.read_raw_many(&lsns).into_iter().zip(&lsns) {
            match res {
                Ok(b) => out.extend(b.map(|b| (b, lsn))),
                Err(e) if out.is_empty() => return Err(e),
                Err(_) => break,
            }
        }
        Ok(out)
    }

    /// The frontiers of the stream's logs, or of every log (`None`: dormant streams' from their
    /// summaries, a read of every one of them).
    /// The logs in memory this node holds past a gap (one not contiguous to its highest batch):
    /// a cursor reads each only as far as its gap. A dormant log's gap is not looked at:
    /// nothing is appended to it, and the walk stays a pass over what is in memory.
    pub fn gapped(&self) -> Vec<LogId> {
        let g = self.inner.lock();
        (g.logs.values())
            .filter(|l| l.contiguous() < l.high)
            .map(|l| l.id.clone())
            .collect()
    }

    /// When `log` is an epoch newer than any its writer has a durable batch of here: the
    /// writer's older logs in RAM holding batches past a gap, each with its gap. Those batches
    /// are never read (a client's or a peer's batch of their epochs is refused from now on,
    /// `reserve_fenced`), so their dedup ids go (the DedupGap model's `release`).
    /// Limitation: a retired log's stranded batches keep their ids till the window ends; wake
    /// them here if a writer refused mid-window outlasts its stream's stay in RAM.
    pub fn stranded_by(&self, log: &LogId) -> Vec<(LogId, u64)> {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        let n = match inner.newest(&self.db, &log.stream, &log.writer) {
            Ok(n) if n < log.epoch => n,
            _ => return vec![],
        };
        // once an epoch (a readable resend's own id is claimed by then)
        let Some(s) = inner.streams.get_mut(&log.stream) else {
            return vec![];
        };
        let released = s.released.entry(log.writer.clone()).or_default();
        if *released >= log.epoch {
            return vec![];
        }
        *released = log.epoch;
        let id = |epoch| LogId {
            stream: log.stream.clone(),
            writer: log.writer.clone(),
            epoch,
        };
        // the newest epoch held only: an older one's were released when it came (or left out
        // by a restart's rebuild), and its successors' ids may be claimed by readable copies
        // since. Not a log whose gap batch is still on its way: it may yet fill the gap
        (inner.ix.range(id(n)..id(log.epoch)))
            .map(|(_, &ix)| &inner.logs[ix as usize])
            .filter(|l| l.contiguous() < l.high)
            .filter(|l| !l.batches.get(&l.contiguous()).is_some_and(|e| !e.durable()))
            .map(|l| (l.id.clone(), l.contiguous()))
            .collect()
    }

    /// Whether the batch lies past a gap of its log and its writer has a newer epoch here:
    /// never read, so its ids claim nothing (`stranded_by`).
    pub fn stranded(&self, id: &BatchId) -> bool {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        let log = &id.log;
        (inner.newest(&self.db, &log.stream, &log.writer)).is_ok_and(|n| n > log.epoch)
            && inner
                .log(log)
                .is_some_and(|(_, l)| id.first_seq >= l.contiguous())
    }

    pub fn frontiers(&self, stream: Option<&str>) -> Vec<Frontier> {
        let mut g = self.inner.lock();
        if let Some(s) = stream {
            self.wake(&mut g, s, false);
        }
        let (dormant, since) = self.dormant_logs(&mut g, stream);
        // (one stream's logs by its own index, not every log's: the archive asks this once a
        // log, and a walk of every log under the lock made its pass quadratic in streams)
        let mut v: Vec<_> = match stream {
            Some(s) => (g.streams.get(s).into_iter())
                .flat_map(|st| st.logs.iter().filter_map(|ix| g.logs.get(ix)))
                .map(Self::frontier_of)
                .collect(),
            None => g.logs.values().map(Self::frontier_of).collect(),
        };
        v.extend(dormant.iter().map(Self::frontier_of));
        let listed: std::collections::HashSet<&LogId> = dormant.iter().map(|l| &l.id).collect();
        let retired = self.retired_logs(&g, stream, &since);
        let retired = retired.iter().filter(|l| !listed.contains(&l.id));
        v.extend(retired.map(Self::frontier_of));
        v.retain(|f| f.high > 0);
        v.sort_by(|a, b| a.log.cmp(&b.log));
        v
    }

    /// Repair's view of this node's log from LSN `from`: the next LSN to ask for, the end of what
    /// is durable here now, and the frontier of every log with a batch logged in between (at most
    /// `max` records of it, naming at most `max_logs` logs). A peer that follows it compares
    /// only those logs, not every one. A page's work is a frontier per log it names, so it is
    /// cut by logs: cut by records, 256-record pages named ~256 logs each at 1k streams where
    /// 16k-record pages named ~1k (11% of 1k streams' throughput).
    /// An index that does not read is an error: an empty page at `from` would have the peer
    /// ask again at once, for as long as it does not read.
    pub fn inventory(
        &self,
        from: Lsn,
        max: usize,
        max_logs: usize,
        skip: impl Fn(&LogId, u64) -> bool,
    ) -> Result<(Lsn, Lsn, Vec<Frontier>), String> {
        let end = self.durable_len();
        let from = from.max(self.reader.first_lsn());
        let stop = end.min(from.saturating_add(max as u64));
        let (mut next, mut logs) = (from.max(end.min(from)), BTreeSet::new());
        // read a chunk at a time: a page of many streams ends after a few of its records, and
        // one whose logs reach `max_logs` at a chunk's end reads no further for a log it holds
        'page: while next < stop && logs.len() < max_logs.max(1) {
            let n = (stop - next).min(max_logs.max(1) as u64) as usize;
            // (none, below where the log is durable: an index that does not read either)
            let es = match self.reader.entries(next, n) {
                Ok(es) if !es.is_empty() => es,
                r => {
                    let why = r.err().map_or("no entries".into(), |e| e.to_string());
                    let e = format!("reading the log's index at lsn {next}: {why}");
                    tracing::error!("{e}");
                    return Err(e);
                }
            };
            for e in &es {
                // (a log `skip` says the asker holds up to this record's end: judged by the
                // page's own records, before its frontier is looked up, RepairSkip's
                // `skip_by_page`; a later record of it that the asker lacks names it)
                let end = e.meta.first_seq + e.meta.count as u64;
                if let Ok((log, _)) = decode_record_key(&e.meta.key)
                    && !logs.contains(&log)
                    && !skip(&log, end)
                {
                    // (it ends before the record of a log one too many: at least one log a page)
                    if logs.len() >= max_logs.max(1) {
                        next = e.lsn;
                        break 'page;
                    }
                    logs.insert(log);
                }
                next = e.lsn + 1;
            }
        }
        let mut g = self.inner.lock();
        let mut out = vec![];
        for log in logs {
            // a dormant stream's from its summary (`asleep`): woken, every stream a peer's
            // full repair named was in RAM at once
            let f = match self.asleep(&g, &log) {
                Some(v) => v.log(&log).map(|(_, l)| Self::frontier_of(l)),
                None => {
                    self.wake_log(&mut g, &log, false);
                    g.log(&log).map(|(_, l)| Self::frontier_of(l))
                }
            };
            // (one of a stream given up holds nothing: as one never seen, as `frontiers` lists)
            out.extend(f.filter(|f| f.high > 0));
        }
        Ok((next, end, out))
    }

    /// The log's stream as waking it would put it in RAM (`wake_log`, `reconcile` included),
    /// in an `Inner` of its own as `view` copies one: what a peer's repair reads of a dormant
    /// stream (inventory, fetches), which then stays out of RAM. None: the stream is in
    /// RAM, or its summary does not read (the caller's wake logs it).
    pub(super) fn asleep(&self, g: &Inner, log: &LogId) -> Option<Inner> {
        if g.streams.contains_key(&log.stream) {
            return None;
        }
        let mut v = Inner {
            cold_end: g.cold_end,
            dead: g.dead.clone(),
            floor: g.floor,
            ..Default::default()
        };
        v.wake_log(&self.db, &self.reader, log, false).ok()?;
        Some(v)
    }

    /// The log's frontier here (contiguous 0 for a log this node has never seen).
    pub fn frontier(&self, log: &LogId) -> Frontier {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        g.log(log).map_or(
            Frontier {
                log: log.clone(),
                contiguous: 0,
                high: 0,
            },
            |(_, l)| Self::frontier_of(l),
        )
    }

    /// Repair's position in a peer's log (kept with the checkpoint): its incarnation and the next
    /// LSN to ask for.
    pub fn peer(&self, id: u32) -> Option<(u64, Lsn)> {
        self.peers.lock().peers.get(&id).copied()
    }

    pub fn set_peer(&self, id: u32, incarnation: u64, next: Lsn) {
        self.peers.lock().peers.insert(id, (incarnation, next));
    }

    /// Repair follows every peer's log from its start again, those of no list the node goes
    /// by now too: a position is good only for the lists it was reached under.
    pub fn forget_peers(&self) {
        self.peers.lock().peers.clear();
    }

    /// Sets the fault the summaries' database injects (tests: `summary::Db`).
    pub fn set_failpoint(&self, at: Option<&'static str>) {
        self.db.set_failpoint(at);
    }

    /// A boot of this node, `incarnation`, whose log ended at `recovered` when it opened. Kept
    /// with the checkpoint, at most `BOOTS` of them.
    pub fn boot(&self, incarnation: u64, recovered: Lsn) {
        let mut g = self.peers.lock();
        g.boots.push((incarnation, recovered));
        let n = g.boots.len().saturating_sub(BOOTS);
        g.boots.drain(..n);
    }

    /// Where a peer that followed this node's log up to `from` in its boot `theirs` goes on from
    /// (`rejoin`).
    pub fn rejoin(&self, from: Lsn, theirs: u64) -> Lsn {
        rejoin(from, theirs, &self.peers.lock().boots)
    }

    /// Every durable batch of the stream, by LSN (a compacted stream's replay at start).
    pub fn lsns(&self, stream: &str) -> Vec<Lsn> {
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
        if let Err(e) = read {
            tracing::error!("reading the index of stream {stream}: {e}");
        }
        lsns
    }
}
