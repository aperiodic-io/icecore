//! Cold reads (the tier's packs), what a durable batch updates, and the retention pass.

use super::*;

impl LocalNode {
    /// A restore says `log` begins at `seq` (`Store::start_at`).
    pub async fn begin_at(&self, log: &LogId, seq: u64) -> Result<bool> {
        if seq == 0 {
            return Ok(false);
        }
        Ok(self.store.start_at(log, seq))
    }

    /// A cursor read's next batches where they are in the object store and no longer here
    /// (a tier stream's, `read_tier_cold`). None: the node's own batches are next.
    pub(super) async fn read_cursor_cold(
        &self,
        stream: &str,
        cursor: &Cursor,
        max: usize,
    ) -> Result<Option<(LogId, u64, Vec<Bytes>)>> {
        match self.uploader.as_ref().filter(|_| self.tier_class(stream)) {
            Some(u) => self.read_tier_cold(u, stream, cursor, max).await,
            None => Ok(None),
        }
    }

    /// What the object store holds of tier log `log`, as one pack for an event's read (its
    /// arena from its start): every chunk `REMOTE` names, from where the store's log begins.
    /// None: it holds none, or the log is deleted.
    // Limitation: every chunk of the log for one event; chunks cut where arenas start, and the
    // arena's alone read, if sessions grow past a few chunks (the design notes, 8)
    #[cfg(feature = "agents")]
    pub(super) async fn tier_pack(&self, log: &LogId) -> Result<Option<extents::Pack>> {
        let u = self.uploader.as_ref().context("no object store")?;
        // (a log deleted is not asked of the store, whose packs of it may be gone already)
        if self.store.floor(&log.stream) > log.epoch {
            return Ok(None);
        }
        let unknown = || {
            format!(
                "unknown: {}/{} did not read from the object store; try again",
                log.stream, log.writer
            )
        };
        u.adopted(self).await.with_context(unknown)?;
        let mut pack: Option<extents::Pack> = None;
        let mut at = 0;
        while let Some(chunk) = u
            .read_cold(self, log, at, &crate::obj::FOREGROUND)
            .await
            .with_context(unknown)?
        {
            let p = pack.get_or_insert_with(|| extents::Pack {
                from: chunk.batches.first().map_or(at, |b| {
                    Batch::parse(b.clone()).map_or(at, |b| b.id.first_seq)
                }),
                batches: vec![],
            });
            for b in chunk.batches {
                let x = Batch::parse(b.clone())?;
                at = x.end_seq();
                p.batches.push((x.id.first_seq..at, b));
            }
        }
        Ok(pack.filter(|_| self.store.floor(&log.stream) <= log.epoch))
    }

    /// `read_cursor_cold` of a tier stream (the Tiered model's Read): the first of its logs in
    /// `REMOTE` not deleted whose cursor stands where the node does not
    /// hold the log (trimmed, or never held), its batches from the cursor on from the chunk the
    /// store holds there (`Uploader::read_cold`), byte for byte as the node took them; or past
    /// the cursor, from where the store's log begins (remote retention took what lay below).
    /// Every log `REMOTE` names, a feed's too, not only those with news: a log only the store
    /// holds (a node replaced empty) has none.
    async fn read_tier_cold(
        &self,
        u: &crate::tier::Uploader,
        stream: &str,
        cursor: &Cursor,
        max: usize,
    ) -> Result<Option<(LogId, u64, Vec<Bytes>)>> {
        // Limitation: a look at `REMOTE`'s logs of the stream, and at each one's frontier, a
        // cursor read of a tier stream; the stream's cold logs kept in RAM if a feed's reads show
        // it in a profile
        // (`REMOTE` names all the store holds once the node looked at it, on its disk ever)
        u.adopted(self).await.with_context(|| {
            format!("unknown: stream {stream:?}'s object store did not answer; try again")
        })?;
        let mut key = (stream.len() as u16).to_le_bytes().to_vec();
        key.extend_from_slice(stream.as_bytes());
        let remote = self
            .store
            .db()
            .remote_logs(&key)
            .map_err(anyhow::Error::msg)?;
        for log in remote {
            let deleted = || self.store.floor(stream) > log.epoch;
            let at = crate::store::position(cursor, &log).unwrap_or(0);
            // (from the cursor on the node holds the log itself; and a log deleted is not asked
            // of the store, whose packs of it its peers may have compacted away already)
            if self.store.frontier(&log).high > 0 && !self.store.trimmed(&log, at) || deleted() {
                continue;
            }
            let read = u.read_cold(self, &log, at, &crate::obj::FOREGROUND).await;
            let read = read
                .inspect_err(|e| tracing::warn!("object store: a cold read of {log:?}: {e:#}"))
                .with_context(|| {
                    format!(
                        "unknown: {}/{} did not read from the object store; try again",
                        log.stream, log.writer
                    )
                })?;
            // (nothing of a deleted log, one deleted while it is fetched too; until the next
            // pass's tomb `REMOTE` still names it)
            let Some(chunk) = read.filter(|_| !deleted()) else {
                continue;
            };
            let (mut next, mut size, mut out) = (at, 0, vec![]);
            for b in chunk.batches {
                let end = Batch::parse(b.clone())?.end_seq();
                if end <= at || size >= max {
                    continue;
                }
                (next, size) = (end, size + b.len());
                out.push(b);
            }
            if !out.is_empty() {
                return Ok(Some((log, next, out)));
            }
        }
        Ok(None)
    }

    /// `batch` is on stable storage at `lsn`: the store indexes it, and the node applies what
    /// it holds of it itself (a compacted stream's values; a delete, to those and to the
    /// stream's dedup ids).
    pub(super) fn durable(&self, batch: &Batch, lsn: u64) {
        self.compacted_durable(batch, lsn);
        self.store.mark_durable(batch, lsn);
        if batch.id.log.stream == FLOORS {
            for (stream, epoch, at) in floors_in(batch) {
                self.forget_deleted(&stream, epoch, at);
            }
        }
        if let Some(x) = self.ext() {
            x.durable(batch);
        }
        // (the node's own streams are not put: what they hold is the node's, as the archive's)
        if let Some(u) = self.uploads()
            && !batch.id.log.stream.starts_with("__")
        {
            u.dirty.note(&batch.id.log);
        }
        #[cfg(feature = "export")]
        if let Some(x) = &self.exporter
            && !batch.id.log.stream.starts_with("__")
        {
            x.dirty.note(&batch.id.log);
        }
    }

    /// A reader group's committed position in a stream, if it has one.
    pub fn position(&self, group: &str, stream: &str) -> Option<Cursor> {
        self.position_ordered(group, stream).map(|p| p.2)
    }

    /// `position`, with the order the node keeps its record by (`apply_compacted`'s) and its
    /// generation: a client keeps the join of several nodes' of the highest generation, and a
    /// client of peer protocol 8 the newest by the order (`ControlResp::Cursor`'s).
    pub fn position_ordered(&self, group: &str, stream: &str) -> Option<(Order, u64, Cursor)> {
        let g = self.compact.lock();
        let (order, _, p) = g.get(POSITIONS)?.get(&position_key(group, stream))?;
        let (generation, entries) = decode_position(p).ok()?;
        Some((
            order.clone(),
            generation,
            entries
                .into_iter()
                .map(|(writer, epoch, s)| {
                    (
                        LogId {
                            stream: stream.into(),
                            writer,
                            epoch,
                        },
                        s,
                    )
                })
                .collect(),
        ))
    }

    /// A compacted stream's newest value of every key, by key.
    pub fn latest(&self, stream: &str) -> Vec<(Vec<u8>, Bytes)> {
        self.compact.lock().get(stream).map_or(vec![], |m| {
            m.iter()
                .map(|(k, (_, _, p))| (k.clone(), p.clone()))
                .collect()
        })
    }

    pub(super) fn compacted_durable(&self, batch: &Batch, lsn: u64) {
        let log = &batch.id.log;
        // (not one of a deleted log, reserved before its stream's floor arrived)
        if let Some(m) = self.compact.lock().get_mut(&log.stream)
            && log.epoch >= self.store.floor(&log.stream)
        {
            apply_compacted(m, batch, lsn);
        }
    }

    /// Writes every compacted stream's snapshot into the streams database, in one commit
    /// (before retention frees segments), on a blocking thread: a slow disk holds that, not a
    /// worker that answers requests. A failed commit fences the node (`Db::fence_with`).
    async fn write_snapshots(&self) -> Result<()> {
        let snaps: Vec<(String, Vec<u8>)> = self
            .compact
            .lock()
            .iter()
            .map(|(s, m)| (s.clone(), encode_snapshot(m)))
            .collect();
        if snaps.is_empty() {
            return Ok(());
        }
        let (db, hold) = (self.store.db().share(), self.cfg.hold_checkpoint.clone());
        blocking(move || {
            let _held = hold.as_ref().map(|h| h.lock());
            db.set_snapshots(&snaps)
        })
        .await?
    }

    /// Applies each stream's own retention, then the node's bounds. Before the node drops its
    /// oldest segments, the cleaner copies forward the batches in them that streams still retain
    /// under their own retention (docs/ARCHITECTURE.md, "The segment cleaner").
    pub async fn apply_retention(&self) -> Result<()> {
        self.apply_retention_at(crate::store::now_ms()).await
    }

    /// A step of the retention loop (`until_fault`): a retention pass, its error said in the
    /// log.
    pub async fn retention_step(&self) -> Result<()> {
        let r = self.apply_retention().await;
        if let Err(e) = &r {
            tracing::error!("retention: {e}");
        }
        r
    }

    /// Serves until the node's storage faults: its retention, a step at a time, and the watch
    /// for the fault. A storage fault fences the log (fsyncgate): the caller exits (70), so that
    /// the node restarts and recovers rather than run on.
    pub async fn until_fault(self: &Arc<Self>) {
        // the object store's passes, which nothing waits for
        if let Some(every) = self.uploads().map(|u| u.interval) {
            let node = Arc::downgrade(self);
            tokio::spawn(async move {
                while let Some(node) = node.upgrade() {
                    if let Err(e) = node.upload_pass().await {
                        tracing::warn!("object store: {e:#}; the next pass goes on from there");
                    }
                    drop(node);
                    tokio::time::sleep(every).await;
                }
            });
        }
        // the export's passes, which nothing waits for either
        #[cfg(feature = "export")]
        if let Some(every) = self.exporter.as_ref().map(|x| x.interval) {
            let node = Arc::downgrade(self);
            tokio::spawn(async move {
                while let Some(node) = node.upgrade() {
                    if let Err(e) = node.export_pass_at(crate::store::now_ms()).await {
                        tracing::warn!("export: {e:#}; the next pass reads from the table");
                    }
                    drop(node);
                    tokio::time::sleep(every).await;
                }
            });
        }
        let n = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(n.cfg.retention_interval_ms.max(10)))
                    .await;
                let _ = n.retention_step().await;
            }
        });
        while !self.is_fatal() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tracing::error!("storage fault: exiting so the node restarts and recovers");
    }

    /// One pass of the object store's uploader (`tier::Uploader::pass`); a fenced node puts
    /// nothing until it restarts.
    pub async fn upload_pass(&self) -> Result<()> {
        self.upload_pass_at(crate::store::now_ms()).await
    }

    /// `upload_pass` as of `now_ms` (remote retention's clock): a test's, as
    /// `apply_retention_at`.
    pub async fn upload_pass_at(&self, now_ms: u64) -> Result<()> {
        match self.uploads().filter(|_| !self.is_fatal()) {
            Some(u) => u.pass(self, now_ms).await,
            None => Ok(()),
        }
    }

    /// One pass of the export (`export::Exporter::pass`) as of `now_ms`; a fenced node exports
    /// nothing until it restarts.
    #[cfg(feature = "export")]
    pub async fn export_pass_at(&self, now_ms: u64) -> Result<()> {
        match self.exporter.as_ref().filter(|_| !self.is_fatal()) {
            Some(x) => x.pass(self, now_ms).await,
            None => Ok(()),
        }
    }

    /// `apply_retention` as of `now_ms`: a retention pass at a time of the caller's choosing
    /// (a test that must not wait for an age limit to pass).
    pub async fn apply_retention_at(&self, now_ms: u64) -> Result<()> {
        let t = crate::clock::now();
        let r = self.retention_pass(now_ms).await;
        self.retention_seconds.observe_since(t);
        r
    }

    pub(super) async fn retention_pass(&self, now: u64) -> Result<()> {
        let _pass = self.pass.lock().await;
        // (a fenced node changes nothing on disk until it restarts: `is_fatal`)
        if self.is_fatal() {
            return Ok(());
        }
        // sealed segments' batches leave RAM (their index is on disk)
        self.absorb().await?;
        self.expire_positions(now);
        self.write_snapshots().await?;
        for (name, s) in &self.cfg.streams {
            trim(&self.store, name, s, now);
        }
        // a class's streams: those in RAM (a stream grows only by appends, which put it there);
        // an idle one is trimmed when a read loads it (`expire`) and when the cleaner meets it.
        // (The streams the config names were trimmed above; with no class there is no other.)
        if self.classes {
            for name in self.store.streams_in_ram() {
                if !self.cfg.streams.contains_key(&name) {
                    self.expire(&name, now);
                }
            }
        }
        let checkpointed = self.retain_segments(now).await?;
        if let Some(x) = self.ext() {
            x.retained();
        }
        // what changed goes to disk; then unused streams leave RAM. A pass that dropped
        // segments checkpointed before the drop: what the drop and the moments since changed
        // is the next pass's to write, as what appends change after a checkpoint is (a crash
        // meanwhile restarts from that one, as one between the drop and a second did); its
        // streams that changed stay in RAM till then
        if !checkpointed {
            self.checkpoint().await?;
        }
        let d = crate::store::Dormancy {
            idle_ms: self.cfg.dormant_after_ms,
            budget: self.cfg.hot_streams_bytes as usize,
        };
        self.store.evict(d, now);
        if let Some(d) = self.dedup.lock().as_mut() {
            d.sweep(now / 1000);
        }
        Ok(())
    }

    /// Between retention passes (`RELIEF_MS`): if the streams in RAM cost more than
    /// `hot_streams_bytes`, the part of a pass that puts them on disk. Sealed segments' batches
    /// leave RAM, what changed is written, and the least recently used streams leave until the
    /// budget holds or none can (docs/MEMORY.md: those of the active segment cannot).
    /// Returns how many streams left; None: they were under the budget, the node is fenced, or a
    /// pass is under way (it ends with an eviction of its own).
    pub async fn relieve(&self) -> Result<Option<usize>> {
        let budget = self.cfg.hot_streams_bytes as usize;
        // (a fenced node writes no checkpoint: its streams stay till it restarts)
        if self.is_fatal() || !self.store.over(budget) {
            self.crowded.store(false, Ordering::Relaxed);
            return Ok(None);
        }
        let Ok(_pass) = self.pass.try_lock() else {
            return Ok(None);
        };
        self.absorb().await?;
        self.checkpoint().await?;
        let mut left = self.store.relieve(budget, crate::store::now_ms(), None);
        // what is left cannot leave while its batches are in the active segment: seal it
        // early (docs/MEMORY.md, finding 5), unless it holds too little to be worth a
        // segment, or the log holds as many segments as its manifest should
        let mut crowded = false;
        if self.store.over(budget) {
            let segment = self.cfg.segment_size / EARLY_SEAL_PART;
            let full = self.wal.stats.segments.load(Ordering::Relaxed)
                >= self.early_seals.load(Ordering::Relaxed) as u64;
            crowded = full;
            if !full && self.wal.active_bytes() >= segment.min(EARLY_SEAL_BYTES) {
                self.wal.seal().await?;
                self.absorb().await?;
                self.checkpoint().await?;
                left += self.store.relieve(budget, crate::store::now_ms(), None);
            }
        }
        self.crowded.store(crowded, Ordering::Relaxed);
        Ok(Some(left))
    }

    /// Within a pass, which wakes every stream it trims or copies for: once they cost an eighth
    /// more than the budget, what a pass between passes does (`relieve`): sealed segments'
    /// batches leave RAM (the copies' too), what changed is written, and streams leave. `floor`:
    /// what was left the last time (streams of the active segment cannot leave); it looks
    /// again once there is an eighth of the budget more than that.
    pub(super) async fn relieve_in_pass(&self, floor: &mut usize) -> Result<()> {
        let budget = self.cfg.hot_streams_bytes as usize;
        if self.store.over(relief_due(budget, *floor)) {
            self.absorb().await?;
            self.checkpoint().await?;
            self.store.relieve(budget, crate::store::now_ms(), None);
            *floor = self.store.hot_bytes();
        }
        Ok(())
    }

    /// Applies the stream's retention (its own or its class's) now, as a read of it is about to
    /// be served: a stream idle on disk is not trimmed by the passes, and nothing older than
    /// its age limit may be served.
    pub fn expire(&self, stream: &str, now: u64) {
        if let Some((key, c)) = self.class(stream) {
            let n = trim(&self.store, stream, &c, now);
            if n > 0 {
                *self.trimmed.lock().entry(key).or_default() += n as u64;
            }
        }
    }
}
