//! The local write path: a client batch's dedup and queueing, and `append`.

use super::*;

impl LocalNode {
    /// A client batch: if it is new, drops its duplicate events and queues it to the log, both
    /// under the dedup lock (ids are claimed in log order). Returns the batch to store and
    /// replicate, and its queued write; `None` leaves it to `store_local` (a retry, a conflict).
    pub fn begin_local(&self, batch: Batch) -> Result<(Batch, Option<Queued>)> {
        let mut g = self.dedup.lock();
        if !matches!(self.store.reserve_fenced(&batch), Reserve::New) {
            return Ok((batch, None)); // reserve only peeked: store_local reserves again
        }
        let mut batch = batch;
        let mut claimed = false;
        let compacted = self.compact.lock().contains_key(&batch.id.log.stream);
        if let Some(d) = g.as_mut().filter(|_| !compacted) {
            self.release_stranded(
                d,
                &batch.id.log.stream,
                self.store.stranded_by(&batch.id.log),
            );
            let ds = digests(&batch);
            if !ds.is_empty() {
                let hs: Vec<u64> = ds.iter().map(|&(_, h)| h).collect();
                let mut dup = vec![];
                d.check(&batch.id.log.stream, &hs, now_s(), &mut dup);
                claimed = dup.contains(&false);
                if dup.contains(&true) {
                    let n = dup.iter().filter(|&&x| x).count();
                    let mut drop = vec![false; batch.count as usize];
                    for (&(i, _), &x) in ds.iter().zip(&dup) {
                        drop[i] = x;
                    }
                    let (ident, accept) = (batch.id.clone(), batch.accept_ms);
                    batch = Batch::parse(batch.without(&drop)?)?;
                    batch.accept_ms = accept;
                    debug_assert_eq!(batch.id, ident);
                    self.dedup_dropped.fetch_add(n as u64, Ordering::Relaxed);
                    self.count(&batch.id.log.stream, |c| c.dedup_dropped += n as u64);
                }
            }
        }
        match self.wal.submit(batch.clone()) {
            Ok(rx) => Ok((batch, Some(Queued { rx, claimed }))),
            Err(e) => {
                self.store.mark_failed(&batch.id);
                if claimed {
                    self.wal.fatal.store(true, Ordering::Release);
                }
                Err(e)
            }
        }
    }

    /// The ids of the batches past these gaps (`Store::stranded_by`) leave the window: a resend
    /// of their events under the same ids is no duplicate of a copy no reader reads (the
    /// DedupGap model's `release`).
    pub fn release_stranded(&self, d: &mut Streams, stream: &str, gaps: Vec<(LogId, u64)>) {
        for (old, gap) in gaps {
            // (one that does not read is skipped: its ids stay till the window ends)
            for b in self
                .store
                .log_batches(&old, gap, usize::MAX)
                .unwrap_or_default()
            {
                let Ok(b) = Batch::parse(b) else { continue };
                if b.id.first_seq >= gap {
                    let ds: Vec<u64> = digests(&b).into_iter().map(|(_, h)| h).collect();
                    d.release(stream, &ds);
                }
            }
        }
    }

    /// Waits for `begin_local`'s write, or stores the batch the ordinary way.
    pub async fn finish_local(&self, batch: &Batch, submitted: Option<Queued>) -> Result<Local> {
        let Some(Queued { rx, claimed }) = submitted else {
            return self.store_local(batch, true).await;
        };
        match Wal::durable(rx).await {
            Ok(lsn) => {
                self.durable(batch, lsn);
                Ok(Local::Stored)
            }
            Err(e) => {
                self.store.mark_failed(&batch.id);
                if claimed {
                    // its ids stay claimed in the index: fence, and recover the index from the log
                    self.wal.fatal.store(true, Ordering::Release);
                }
                Err(e)
            }
        }
    }

    /// Whether a client's `batch` would open one writer log too many in its stream
    /// (`max_writer_logs_per_stream`): refused before any side effect, and logged. Only the
    /// accepting node's client append asks (`append_here`, the cluster's `append_timed`), not a
    /// peer's copy or repair, which carry what a node accepted. Limitation: asked before
    /// `begin_local`, not under its lock, so appends that open logs at once may pass it
    /// together, a few over the cap (as many as are in flight); take the dedup lock if exact.
    pub fn logs_full(&self, batch: &Batch) -> bool {
        let max = self.cfg.max_writer_logs_per_stream;
        let Some(n) = self.store.opens_past(&batch.id.log, max) else {
            return false;
        };
        let log = &batch.id.log;
        tracing::warn!(
            "append refused: {log:?} would open a writer log past max_writer_logs_per_stream \
             ({max}); stream {:?} holds {n}",
            log.stream
        );
        true
    }

    /// Whether a client's `batch` would grow its compacted stream's map past
    /// `compacted_stream_bytes_max`: refused before any side effect, and logged. Only the
    /// accepting node's client append asks, as `logs_full`; a put that does not grow the map
    /// passes, so a map past the cap still takes those. Limitation: asked before the batch is
    /// applied, so appends in flight together may pass it together, a few puts over the cap.
    pub fn compacted_full(&self, batch: &Batch) -> bool {
        let max = self.cfg.compacted_stream_bytes_max;
        let stream = &batch.id.log.stream;
        let g = self.compact.lock();
        let Some(m) = g.get(stream).filter(|_| stream != POSITIONS) else {
            return false;
        };
        let grows = batch.keyed().map_or(0, |kvs| m.growth(&kvs));
        let (now, full) = (m.bytes(), grows > 0 && m.bytes() + grows > max);
        drop(g);
        // (a retry of a put the node holds is a duplicate, whatever its key holds since)
        let full = full && !self.store.restorable(batch);
        if full {
            tracing::warn!(
                "append refused: a put to compacted stream {stream:?} of {now} bytes would grow \
                 it by {grows}, past compacted_stream_bytes_max ({max})"
            );
        }
        full
    }

    /// Whether no segment of this node's log holds `batch` (`Wal::fits`) and the node does not
    /// hold it already, from when its segments were larger: a byte-identical retry is a
    /// duplicate whatever `segment_size` is now.
    pub fn too_large(&self, batch: &Batch) -> bool {
        !self.wal.fits(batch) && !self.store.has(&batch.id, batch.ident())
    }

    /// `fenced`: a client's batch or a peer's replication of one, not repair's (`Store::
    /// reserve_fenced`).
    pub async fn store_local(&self, batch: &Batch, fenced: bool) -> Result<Local> {
        let stored = self.store_unexpired(batch, fenced).await?;
        Ok(stored.unwrap_or_else(Local::Expired))
    }

    /// `store_local`, with what it refuses told apart: `Err` is a batch below what the
    /// node has trimmed or deleted of its log (to an append and a repair `Local::Expired`;
    /// to a restore what the cluster had dropped).
    pub async fn store_unexpired(
        &self,
        batch: &Batch,
        fenced: bool,
    ) -> Result<Result<Local, String>> {
        loop {
            let reserved = match fenced {
                true => self.store.reserve_fenced(batch),
                false => self.store.reserve(batch),
            };
            match reserved {
                Reserve::New => {
                    return match self.wal.append(batch.clone()).await {
                        Ok(lsn) => {
                            self.durable(batch, lsn);
                            Ok(Ok(Local::Stored))
                        }
                        Err(e) => {
                            self.store.mark_failed(&batch.id);
                            Err(e)
                        }
                    };
                }
                Reserve::Duplicate(mut rx) => loop {
                    let s = *rx.borrow_and_update();
                    match s {
                        State::Durable => return Ok(Ok(Local::Duplicate)),
                        State::Failed => break, // the earlier attempt failed: try again
                        State::Pending => {
                            if rx.changed().await.is_err() {
                                break;
                            }
                        }
                    }
                },
                Reserve::Conflict(e) => return Ok(Ok(Local::Conflict(e))),
                Reserve::Closed(e) => return Ok(Ok(Local::Closed(e))),
                Reserve::Error(e) => bail!(e),
                Reserve::Expired => {
                    return Ok(Err(format!(
                        "{:?} seq {} is below the retention floor",
                        batch.id.log, batch.id.first_seq
                    )));
                }
            }
        }
    }
}

impl LocalNode {
    /// Accepts a batch, acknowledged at `copies` (`icecore_append_seconds` times it): the
    /// cluster's append, else this node's copy, which is all there is (`copies` 1).
    pub async fn append(self: &Arc<Self>, copies: u8, bytes: Bytes) -> Ack {
        // an owner log takes a batch only through its owner's fence (`Control::Own`), in
        // either edition
        if Batch::writer_of(&bytes) == Some(OWNER.as_bytes()) {
            return Ack {
                status: AckStatus::Rejected,
                copies: 0,
                nodes: 0,
                crc: ack_crc(batch_ident(&bytes)),
            };
        }
        if let Some(x) = self.ext() {
            return x.append(copies, bytes).await;
        }
        let t = crate::clock::now();
        let (ack, dup) = self.append_here(copies, bytes).await;
        self.appended(&ack, dup, t);
        ack
    }

    /// An append's answer, timed from `t` (`icecore_append_seconds`).
    pub fn appended(&self, ack: &Ack, dup: bool, t: Instant) {
        let outcome = match ack.status {
            AckStatus::Ok if !dup => 0,
            AckStatus::Ok | AckStatus::Duplicate => 1,
            AckStatus::Rejected | AckStatus::Conflict => 2,
            AckStatus::Unknown => 3,
        };
        self.append_seconds[outcome].observe_since(t);
    }

    /// One node's append: the batch logged here (`begin_local`, then `finish_local`), and
    /// whether the node held it already. A cluster's append runs the same pair beside the
    /// peers' copies (`Node::append_timed`).
    async fn append_here(&self, copies: u8, bytes: Bytes) -> (Ack, bool) {
        let crc = batch_ident(&bytes);
        let reject = Ack {
            status: AckStatus::Rejected,
            copies: 0,
            nodes: 0,
            crc: ack_crc(crc),
        };
        let _permit = self.inflight.acquire().await; // (never closed)
        let Ok(batch) = Batch::parse(bytes) else {
            return (reject, false);
        };
        if copies != 1
            || self.too_large(&batch)
            || self.logs_full(&batch)
            || self.compacted_full(&batch)
        {
            return (reject, false); // cannot possibly satisfy: no side effects yet
        }
        let unknown = Ack {
            status: AckStatus::Unknown,
            ..reject
        };
        let (batch, submitted) = match self.begin_local(batch) {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                return (unknown, false);
            }
        };
        match self.finish_local(&batch, submitted).await {
            Ok(l @ (Local::Stored | Local::Duplicate)) => {
                if let Local::Stored = l {
                    self.count(&batch.id.log.stream, |c| {
                        c.appended_events += batch.kept();
                        c.appended_bytes += batch.bytes.len() as u64;
                    });
                }
                let ack = Ack {
                    status: AckStatus::Ok,
                    copies: 1,
                    nodes: 1 << self.cfg.id,
                    crc: ack_crc(crc),
                };
                (ack, matches!(l, Local::Duplicate))
            }
            Ok(Local::Closed(e)) => {
                tracing::debug!("append refused: {e}");
                (reject, false)
            }
            Ok(Local::Conflict(e) | Local::Expired(e)) => {
                tracing::debug!("append refused: {e}");
                let conflict = Ack {
                    status: AckStatus::Conflict,
                    ..reject
                };
                (conflict, false)
            }
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                (unknown, false)
            }
        }
    }
}
