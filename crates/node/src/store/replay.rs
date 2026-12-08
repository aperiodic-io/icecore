//! Opening a store: the replay of the log and the floors.

use super::*;

impl Store {
    /// Rebuilds the index from the segment log, one chunk of its index at a time: the batches
    /// of sealed segments end up on disk, not in RAM. Its summaries are in RAM (no data
    /// directory: tests and tools).
    pub fn load(reader: Reader) -> anyhow::Result<Store> {
        Self::open(reader, Db::memory())
    }

    /// Opens the store over the segment log with the summaries in `db`: back to the last
    /// checkpoint, then the log past it replayed. Without a checkpoint (a new database) the whole
    /// log is replayed. Streams the replay does not touch stay dormant.
    pub fn open(reader: Reader, db: Db) -> anyhow::Result<Store> {
        Self::open_with(reader, db, &Recovery::default())
    }

    /// `open`, saying in `rec` how far it is.
    pub fn open_with(reader: Reader, db: Db, rec: &Recovery) -> anyhow::Result<Store> {
        // LSNs are dense: each chunk is the next 64k of them
        Self::replay(reader, db, 1 << 16, rec)
    }

    /// `open`, with the log's index read `chunk` records at a time; the sealed segments a
    /// chunk ends past leave RAM before the next is read.
    pub(super) fn replay(
        reader: Reader,
        db: Db,
        chunk: usize,
        rec: &Recovery,
    ) -> anyhow::Result<Store> {
        reader.wait_indexed(); // (as `absorb` does; an open's segments are all indexed)
        let cp = db.checkpoint().map_err(anyhow::Error::msg)?;
        let known = AtomicU64::new(0);
        let s = Store {
            inner: Mutex::default(),
            peers: Mutex::default(),
            watchers: Mutex::default(),
            reader,
            db,
            writing: Mutex::new(cp.as_ref().map(encode_checkpoint).unwrap_or_default()),
            in_flight: AtomicU64::new(0),
            known,
            unlocked_reads: Default::default(),
            viewed: Default::default(),
        };
        {
            let r = &s.reader;
            let mut g = s.inner.lock();
            let inner = &mut *g;
            inner.now = now_ms();
            let (first, end) = (r.first_lsn(), r.next_lsn());
            let cp = cp.unwrap_or_default();
            anyhow::ensure!(
                cp.contiguous <= end,
                "the streams database covers the log up to lsn {}, but the log ends at {end}: \
                 replace the node empty (the design notes); removing streams.redb \
                 rebuilds its summaries from the log, and forgets the owned streams' fences and \
                 a cluster's adopted list it holds (format 11 on)",
                cp.contiguous
            );
            inner.floor = cp.floor.max(first);
            (inner.batches, inner.events, inner.bytes) = cp.totals;
            inner.segs = cp.segs.into_iter().map(|(b, e, t)| (b, (e, t))).collect();
            inner.dead = Arc::new(cp.dead.into_iter().filter(|&l| l >= first).collect());
            *s.peers.lock() = PeerState {
                peers: cp.peers.into_iter().map(|(p, i, n)| (p, (i, n))).collect(),
                boots: cp.boots,
            };
            inner.doomed = cp.doomed.into_iter().filter(|&(l, _)| l >= first).collect();
            inner.residue = Some(cp.residue).filter(|&t| t > 0);
            // (a log trimmed before the batches it held are back, those in RAM at the
            // checkpoint and those logged after it, would forget the gaps between them: its
            // trim waits for the replay)
            inner.held_back = Some(BTreeSet::new());
            let mut ran = Ran::new();
            // segments retention dropped after the checkpoint
            let gone: Vec<Lsn> = (inner.segs.iter())
                .filter(|(_, (end, _))| *end <= first)
                .map(|x| *x.0)
                .collect();
            for base in gone {
                inner.drop_segment(r, base);
            }
            let in_ram = |lsn: Lsn| {
                let i = cp.ram.partition_point(|&(a, _)| a <= lsn);
                i > 0 && lsn < cp.ram[i - 1].1
            };
            inner.contiguous = end; // everything recovered is durable
            let from = cp.cold_end.max(first);
            inner.cold_end = from;
            rec.phase("index replay", "records", end.saturating_sub(from));
            // the batches in RAM at the checkpoint first (counted already): a batch replayed as
            // new after them sees those later in the log than it
            for &(a, b) in &cp.ram {
                let b = b.min(end);
                for at in (a.max(from)..b).step_by(chunk) {
                    let es = r.entries(at, (b - at).min(chunk as u64) as usize)?;
                    anyhow::ensure!(!es.is_empty(), "the log's index ends at lsn {at}");
                    for e in es {
                        inner.put_back(&s.db, r, &e)?;
                    }
                }
            }
            for at in (from..end).step_by(chunk) {
                inner.absorb(r, at, usize::MAX, &mut ran); // what the chunks before replayed
                let es = r.entries(at, chunk)?;
                anyhow::ensure!(!es.is_empty(), "the log's index ends at lsn {at} of {end}");
                let next = at - from + es.len() as u64;
                for e in es {
                    let (log, replaces) = decode_record_key(&e.meta.key)?;
                    inner.wake(&s.db, r, &log.stream, false)?;
                    let first = e.meta.first_seq;
                    let new = Entry {
                        lsn: e.lsn,
                        count: e.meta.count,
                        crc: e.meta.tag,
                        len: e.payload_len,
                    };
                    if e.lsn < cp.contiguous || in_ram(e.lsn) {
                        continue; // indexed at the checkpoint (and back in RAM if it was there)
                    }
                    // forgotten in RAM past `contiguous` (retention), or superseded (`dead`),
                    // or of a stream given up after it was logged (`release`)
                    let since = inner.streams.get(&log.stream).map_or(0, |s| s.since);
                    if inner.dead.contains(&e.lsn) || e.lsn < since {
                        continue;
                    }
                    // (a retired log's batch: from its frontier, `RestoreOnReplay`)
                    inner.restore(&s.db, &log)?;
                    let ix = inner.intern(&log);
                    // (a batch clear of what the replay met of its log overlaps nothing)
                    let end = first + new.count as u64;
                    inner.meet(ix);
                    let hit = match inner.clear(r, ix, first, end)? {
                        true => None,
                        false => inner.replay_overlap(&mut ran, r, ix, first, end)?,
                    };
                    // the reference at every step of every replay a test runs: `overlap`,
                    // which keeps nothing (its reads not counted)
                    #[cfg(any(test, feature = "test-util"))]
                    {
                        let n = inner.reads.get();
                        let want = inner.overlap(r, ix, first, end)?;
                        inner.reads.set(n);
                        let key = |h: Option<(u64, Entry)>| h.map(|(s, e)| (s, e.lsn, e.crc));
                        assert_eq!(key(hit), key(want), "{log:?} {first}..{end}");
                    }
                    cover(&mut inner.meet(ix).runs, first, end);
                    if let Some((s0, x)) = hit {
                        let replacement = replaces && s0 == first && x.count == new.count;
                        // (a replacement of the same bytes is a scrub's restore: it takes the
                        // place of a copy that no longer reads, the Scrub model replay_keeps_replacement)
                        if !replacement && s0 == first && x.crc == new.crc && x.count == new.count {
                            Arc::make_mut(&mut inner.dead).insert(e.lsn); // logged twice (a repair raced a replicate): keep the first
                            continue;
                        }
                        if !replacement {
                            anyhow::bail!(
                                "conflicting batches in the log at lsn {}: {:?} seq {}",
                                e.lsn,
                                log,
                                first
                            );
                        }
                        // a node's bytes a majority did not hold, replaced with theirs
                        inner.unindex(r, ix, first)?;
                        ran.clear(); // (it took the batch out of its run)
                    }
                    inner.logs[ix as usize].batches.insert(first, new);
                    inner.join(ix);
                    inner.index(r, e.lsn, ix, first, new, e.meta.time_ms);
                    // as when it became durable: deleted with its log. (A floors' record is
                    // applied once the replay is done, with those below the checkpoint:
                    // `reapply_floors`; what it deletes of the batches replayed after it goes
                    // then.)
                    inner.settle(&s.db, r, &log, e.lsn, || None);
                }
                rec.at(next);
            }
            inner.absorb(r, end, usize::MAX, &mut ran);
            // (each log's batches are all back, those logged after the checkpoint too)
            for ix in inner.held_back.take().into_iter().flatten() {
                if inner.logs.contains_key(&ix) {
                    inner.below_held(r, ix);
                }
            }
            inner.seen = HashMap::new();
        }
        s.reapply_floors(rec)?;
        rec.done();
        s.count_known()?;
        Ok(s)
    }

    /// The batch of the floors' stream at `lsn`.
    pub(super) fn floors_at(&self, lsn: Lsn) -> anyhow::Result<Batch> {
        let rec = self.reader.read(lsn)?;
        let rec = rec.with_context(|| format!("the floors' record at lsn {lsn} is gone"))?;
        Batch::parse(rec.payload)
    }

    /// Applies the floors' records the log still holds, again: one this node stored and did
    /// not apply (the stream's summary did not read then; a node of a version before deletes
    /// stores the record as any batch) lies below the checkpoint, where no replay finds it.
    /// Limitation: a summary read per delete the log retains, at every start; the checkpoint
    /// could hold the LSN they are applied up to if starts get slow.
    fn reapply_floors(&self, rec: &Recovery) -> anyhow::Result<()> {
        let mut seen = HashMap::new();
        let lsns = self.lsns(FLOORS);
        rec.phase("deletes", "records", lsns.len() as u64);
        for (i, lsn) in lsns.into_iter().enumerate() {
            rec.at(i as u64 + 1);
            for (stream, epoch, at) in floors_in(&self.floors_at(lsn)?) {
                let mut g = self.inner.lock();
                // (a stream out of RAM whose summary holds the floor stays there)
                let known = self.floor_of(&g, &stream, &mut seen);
                if known.is_ok_and(|f| f.1 < epoch) {
                    g.set_floor(&self.db, &self.reader, &stream, epoch, at);
                    seen.remove(&stream);
                }
            }
        }
        Ok(())
    }

    pub(super) fn count_known(&self) -> anyhow::Result<()> {
        let n = self.db.streams().map_err(anyhow::Error::msg)?;
        self.known.store(n, Relaxed);
        Ok(())
    }
}
