//! Writes: reserving a batch, and marking it durable, replaced or failed.

use super::*;

impl Store {
    /// Moves the batches of sealed segments out of RAM once each of them is durable.
    /// A slice at a time, the lock let go after each for as long as the slice held it: an
    /// append takes the lock twice, and whoever waits for it (the runtime's workers) has it
    /// half the time, not once a slice (an earlier change). It runs on a blocking thread.
    /// Limitation: half the lock's time; less if an absorb's length starts to matter.
    pub fn absorb(&self) {
        // (the index of the segment a roll sealed last is written after it: its batches stay
        // here till then, or each point lookup in it would scan it, an earlier change; waited for without
        // the lock, so appends go on)
        self.reader.wait_indexed();
        let mut g = self.inner.lock();
        let upto = g.contiguous;
        let mut t = crate::clock::now();
        while !g.absorb(&self.reader, upto, ABSORB_SLICE, &mut Ran::new()) {
            let held = crate::clock::elapsed(t);
            #[cfg(not(all(test, shuttle)))]
            parking_lot::MutexGuard::unlocked(&mut g, || std::thread::sleep(held));
            #[cfg(all(test, shuttle))]
            {
                drop(g);
                std::thread::sleep(held);
                g = self.inner.lock();
            }
            t = crate::clock::now();
        }
    }

    /// One slice of `absorb`, of at most `max` batches.
    #[cfg(test)]
    pub(super) fn absorb_some(&self, max: usize) {
        self.reader.wait_indexed();
        let mut g = self.inner.lock();
        let upto = g.contiguous;
        g.absorb(&self.reader, upto, max, &mut Ran::new());
    }

    /// Wakes the stream (see `Inner::wake`), logging what fails.
    pub(super) fn wake(&self, g: &mut Inner, stream: &str, touch: bool) -> bool {
        match g.wake(&self.db, &self.reader, stream, touch) {
            Ok(()) => true,
            Err(e) => {
                tracing::error!("waking stream {stream:?}: {e}");
                false
            }
        }
    }

    /// `Inner::wake_log`: the log's stream awake, and the log in RAM if it is retired.
    pub(super) fn wake_log(&self, g: &mut Inner, log: &LogId, touch: bool) -> bool {
        match g.wake_log(&self.db, &self.reader, log, touch) {
            Ok(()) => true,
            Err(e) => {
                tracing::error!("waking {log:?}: {e}");
                false
            }
        }
    }

    /// How many writer logs `log`'s stream holds, if a batch of `log` would make it more than
    /// `max`: `log` is not one of them (`max_writer_logs_per_stream`, docs/MEMORY.md finding 8).
    /// A log retired, holding nothing, is not one of them either. None also when the stream
    /// does not wake: the append goes on, and its reserve says why.
    pub fn opens_past(&self, log: &LogId, max: u64) -> Option<usize> {
        let mut g = self.inner.lock();
        self.wake(&mut g, &log.stream, false).then_some(())?;
        let s = g.streams.get(&log.stream)?;
        let held = g.ix_of(log).is_some_and(|i| s.logs.contains(&i));
        (!held && s.logs.len() as u64 >= max).then_some(s.logs.len())
    }

    pub fn reserve(&self, b: &Batch) -> Reserve {
        self.reserve_as(b, false)
    }

    /// `reserve` for a batch of a client or a peer's replication, not repair's: a batch new
    /// here of an epoch below the newest its writer has here is refused (the
    /// CursorBound model, Fence): a reader may have read that epoch to its end and folded it.
    pub fn reserve_fenced(&self, b: &Batch) -> Reserve {
        self.reserve_as(b, true)
    }

    fn reserve_as(&self, b: &Batch, fenced: bool) -> Reserve {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        if let Err(e) = inner.wake_log(&self.db, &self.reader, &b.id.log, true) {
            return Reserve::Error(format!("{:?}: waking its stream: {e}", b.id.log));
        }
        let first = b.id.first_seq;
        let end = b.end_seq();
        // of a deleted log (the Delete model in crates/models/src/mesh_a.rs, Refuse)
        if b.id.log.epoch < inner.epoch_floor(&b.id.log.stream) {
            return Reserve::Expired;
        }
        // of an epoch below its writer's newest here, new or held (the CursorBound model in crates/models/src/cursor.rs,
        // Fence and NoFencedCopy: a retry of one held is no copy either). Not the node's own
        // streams (`__`): no reader folds them, and a clock stepped back gives a restarted
        // node's own writer an older epoch than the last
        let log = &b.id.log;
        if fenced && !log.stream.starts_with("__") {
            match inner.newest(&self.db, &log.stream, &log.writer) {
                Ok(n) if log.epoch < n => {
                    return Reserve::Closed(format!(
                        "{log:?} is closed: epoch {n} of its writer is stored here"
                    ));
                }
                Err(e) => return Reserve::Error(format!("{log:?}: its writer's epochs: {e}")),
                Ok(_) => {}
            }
        }
        // in a range its log forgot: refused, unless it is the very batch the log still holds
        // there. A stream trims oldest first by append time, so a batch that arrived after a
        // later sequence of its log (a late one, a repair's) can outlive it, below the floor
        // its trim raised: its retry is a duplicate of what is stored, not expired. One the
        // log never held between what it forgot is taken (the LogFloor model in crates/models/src/store.rs, Refused).
        let below = inner.went(&self.reader, &b.id.log, first, end);
        let ix = inner.intern(&b.id.log);
        match inner.overlap(&self.reader, ix, first, end) {
            Ok(Some((s, e))) if s == first && e.crc == b.ident() && e.count == b.count => {
                return Reserve::Duplicate(match inner.pending.get_mut(&(ix, first)) {
                    Some(tx) => tx
                        .get_or_insert_with(|| watch::channel(State::Pending).0)
                        .subscribe(),
                    None => watch::channel(State::Durable).1,
                });
            }
            _ if below => return Reserve::Expired,
            Err(e) => return Reserve::Error(format!("{:?}: reading the index: {e}", b.id.log)),
            Ok(Some((s, e))) => {
                return Reserve::Conflict(format!(
                    "{:?} seq {first}..{end} overlaps stored {s}..{}",
                    b.id.log,
                    s + e.count as u64
                ));
            }
            Ok(None) => {}
        }
        // (TigerStyle R1: batch identity. Nothing overlaps the range, so nothing is held at its
        // first sequence: a new reserve never takes the place of a batch, pending or durable)
        assert!(
            inner.logs[ix as usize].batches.get(&first).is_none(),
            "{:?} seq {first} reserved over a batch it holds",
            b.id.log
        );
        inner.logs[ix as usize].batches.insert(
            first,
            Entry {
                lsn: PENDING,
                count: b.count,
                crc: b.ident(),
                len: b.bytes.len() as u32,
            },
        );
        inner.pending.insert((ix, first), None);
        inner.join(ix);
        Reserve::New
    }

    /// `b` as written to the log at `lsn` (its bytes may be fewer than reserved: dedup).
    pub fn mark_durable(&self, b: &Batch, lsn: Lsn) {
        let id = &b.id;
        let time = self.time_of(lsn);
        let mut g = self.inner.lock();
        let inner = &mut *g;
        let Some(ix) = inner.ix_of(&id.log) else {
            return;
        };
        let first = id.first_seq;
        let Some(e) = inner.logs[ix as usize].batches.get_mut(&first) else {
            return;
        };
        if e.durable() {
            return;
        }
        e.lsn = lsn;
        e.len = b.bytes.len() as u32;
        let e = *e;
        if let Some(Some(tx)) = inner.pending.remove(&(ix, first)) {
            tx.send_replace(State::Durable);
        }
        inner.index(&self.reader, lsn, ix, first, e, time);
        inner.settle(&self.db, &self.reader, &id.log, lsn, || Some(b.clone()));
        inner.advance_contiguous(&self.watchers, Some((lsn, b)));
    }

    /// The append time the log gave the record at `lsn`: what retention by age, a seek by time
    /// and the stream's trim order go by, the same in RAM as once absorbed.
    fn time_of(&self, lsn: Lsn) -> u64 {
        // Limitation: `lsn` was just written (the active segment's index, in RAM); were it not
        // readable, now stands in, unlogged
        self.reader
            .time_ms(lsn)
            .ok()
            .flatten()
            .unwrap_or_else(now_ms)
    }

    /// Whether `b` can replace what this node holds under its identity: a durable batch with
    /// other bytes over exactly the same sequence range. Limitation: an overlap of another shape
    /// stays a logged conflict; replace those too if writers ever reuse identities that way.
    pub fn replaceable(&self, b: &Batch) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &b.id.log, false);
        self.durable_at(&g, &b.id.log, b.id.first_seq)
            .is_some_and(|e| e.count == b.count && e.crc != b.ident())
    }

    /// Whether `b` is the batch this node holds under its identity, as it acknowledged it: a
    /// durable batch of the same range and the same bytes. What a scrub's restore takes in the
    /// place of a copy that no longer reads (`Node::restore`; the Scrub model, same_ident).
    pub fn restorable(&self, b: &Batch) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &b.id.log, false);
        self.durable_at(&g, &b.id.log, b.id.first_seq)
            .is_some_and(|e| e.count == b.count && e.crc == b.ident())
    }

    /// `b`, logged at `lsn` with a replacing key, takes the place of the `replaceable` (or
    /// `restorable`) batch.
    pub fn replace(&self, b: &Batch, lsn: Lsn) {
        let time = self.time_of(lsn);
        let mut g = self.inner.lock();
        let inner = &mut *g;
        self.wake_log(inner, &b.id.log, false);
        let ix = inner.intern(&b.id.log);
        let first = b.id.first_seq;
        if let Err(e) = inner.unindex(&self.reader, ix, first) {
            tracing::error!("reading the index of {:?}: {e}", b.id.log);
        }
        let e = Entry {
            lsn,
            count: b.count,
            crc: b.ident(),
            len: b.bytes.len() as u32,
        };
        inner.logs[ix as usize].batches.insert(first, e);
        inner.join(ix);
        inner.index(&self.reader, lsn, ix, first, e, time);
        // as any batch that becomes durable: its log may have been deleted since `replaceable`
        inner.settle(&self.db, &self.reader, &b.id.log, lsn, || Some(b.clone()));
        inner.advance_contiguous(&self.watchers, None);
    }

    pub fn mark_failed(&self, id: &BatchId) {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        if let Some(ix) = inner.ix_of(&id.log)
            && let Some(tx) = inner.pending.remove(&(ix, id.first_seq))
        {
            inner.logs[ix as usize].batches.remove(&id.first_seq);
            if let Some(tx) = tx {
                tx.send_replace(State::Failed);
            }
            // (it may have been the lowest batch the log held below its floor: the gap below
            // what is left goes, as at a trim)
            inner.trim_below_held(&self.reader, ix);
        }
    }
}
