//! Owned streams' control requests (claims, checkpoints, handoffs).

use super::*;

impl LocalNode {
    /// An owner's requests (`Control::Promise`, `Own`, `Owned`), on this node's copy of the
    /// stream alone: an owner asks each of the stream's nodes itself (a cluster's node checks
    /// it is one of them first: `Node::owned_control`).
    pub async fn owned_control(&self, c: Control) -> Result<ControlResp> {
        let (Control::Promise { stream, .. }
        | Control::Own { stream, .. }
        | Control::Owned { stream }) = &c
        else {
            bail!("not an owner's request")
        };
        let stream = stream.clone();
        let own = matches!(c, Control::Own { .. });
        // a class whose retention cuts by its own path keeps neither an owner's numbering nor
        // its checkpoint (`Store::keep` is `trim_stream`'s and `cut`'s alone): no owner there
        let other = |c: &StreamConfig| c.tier || c.extents || c.compacted;
        if !matches!(c, Control::Owned { .. }) && self.class(&stream).is_some_and(|c| other(&c.1)) {
            bail!("forbidden: an owned stream cannot be of a pack, extents or compacted class");
        }
        // (the delete's floor: owned::Copy, rule delete_refuses)
        let floor = self.store.floor(&stream);
        let answer = match c {
            Control::Promise { epoch, .. } => {
                let (owned, s) = (self.owned.clone(), stream.clone());
                blocking(move || owned.promise(&s, epoch, floor)).await??
            }
            Control::Own {
                epoch,
                log,
                batch,
                acked,
                gone,
                ckpt,
                ..
            } => {
                let write_mark = batch.is_none();
                // (a gone point only with no batch: a catch-up's word, `Owner::sync`; taken
                // with the log in one write, `Copy::go`, before anything says it)
                let told_gone = if write_mark { gone } else { 0 };
                let (owned, store, s) = (self.owned.clone(), self.store.clone(), stream.clone());
                let accept = move |wait| {
                    // (a checkpoint only where this node's retention left it, as this request
                    // leaves it, and pinned in the same look: model rule `ckpt_held`)
                    let still = |k| k >= gone;
                    let keeps = |k| still(k) && pin(&store, &s, &log, k);
                    // retention keeps what the copy took, in the order the copies were stored
                    // (a pin above it let go)
                    let kept = |k| store.keep(&s, k);
                    let told = (&log[..], acked, ckpt, told_gone);
                    owned.accept(
                        &s,
                        epoch,
                        told,
                        floor,
                        write_mark,
                        (still, keeps),
                        kept,
                        wait,
                    )
                };
                // (here if it stores nothing, as most requests; else its write, and fsync, on a
                // blocking thread: a slow disk holds no worker, an earlier change's current-thread runtime
                // least of all)
                let accepted = match accept(false)? {
                    Some(r) => r,
                    None => blocking(move || accept(true)).await??.expect("waited"),
                };
                let gone = told_gone;
                match accepted {
                    Ok(copy) => {
                        self.acked(&stream, &copy.log, copy.acked);
                        match batch {
                            None if gone > 0 => {
                                // (the store's view of it, after the copy holds it on disk:
                                // `held_copy` counts from `Copy::gone` either way)
                                self.gone_below(&stream, &copy, gone);
                                Ok(copy)
                            }
                            Some(b) => self
                                .own_batch(&stream, &copy, b.into())
                                .await?
                                .map(|()| copy),
                            None => Ok(copy),
                        }
                    }
                    r => r,
                }
            }
            _ => Ok(self.owned.get(&stream)?),
        };
        let copy = match &answer {
            Ok(c) => c.clone(),
            Err(_) => self.owned.get(&stream)?,
        };
        let held = self.held_copy(&stream, &copy);
        let acked = self.acked_of(&stream, &copy);
        // (the runs it holds to, model rule `rank_held`: an owner of any release that ranks a
        // copy by its last run, at a takeover or a fork's look, ranks it as `best` does; an
        // owner's request, whose catch-up goes by `held`, the runs whole)
        let log = match own {
            true => copy.log,
            false => copy.runs_held(held),
        };
        Ok(ControlResp::Copy {
            held,
            acked,
            fence: copy.fence,
            log,
            refused: answer.err(),
            ckpt: copy.ckpt,
        })
    }

    /// The stream given up (`Store::release`): the node holds none of it, and says so to an
    /// owner. Its copy keeps its fence alone (a superseded owner stays fenced), and the held
    /// cache, the mark and the checkpoint's pin go (crates/models/src/owned.rs, OwnedLists
    /// rule `release_forgets`: else, back on a list, it says it holds the log, and an owner
    /// takes it as the best copy and as a source).
    pub async fn released(&self, stream: &str) -> Result<()> {
        let (owned, s) = (self.owned.clone(), stream.to_string());
        if owned.forget(&s, false)?.is_none() {
            blocking(move || owned.forget(&s, true)).await??;
        }
        self.held.lock().remove(stream);
        self.committed.lock().remove(stream);
        self.store.keep(stream, None);
        Ok(())
    }

    /// The copy a hand-off hands over after the stream's batches (`Node::hand_off_stream`;
    /// crates/models/src/owned.rs, OwnedLists rules `handoff_copy`, `handoff_gone`): the log
    /// this node took, at its owner's epoch, with how far it holds it as `gone`, a catch-up's
    /// word (what the node handed to lacks below it went here with retention), and its mark.
    /// None: it took no log. Else a node that got the stream by hand-off alone says it holds
    /// none of it, and a takeover from such nodes starts at 0.
    pub fn handed_copy(&self, stream: &str) -> Result<Option<Control>> {
        let copy = self.owned.get(stream)?;
        let Some(&(epoch, start)) = copy.log.last() else {
            return Ok(None);
        };
        let held = self.held_copy(stream, &copy);
        let acked = self.acked_of(stream, &copy);
        // (no further than an owner's word may go, `Copy::go`: what it inherited, or acked)
        let gone = held.min(start.max(acked));
        Ok(Some(Control::Own {
            stream: stream.into(),
            epoch,
            log: copy.log,
            batch: None,
            gone,
            acked,
            ckpt: None,
        }))
    }

    /// How much of the copy's log its owner told this node was acknowledged: the newer mark in
    /// RAM if it is of the same log (one of another log says nothing of this one), else the
    /// copy's (what a hand-off and a peer's look hand over).
    fn acked_of(&self, stream: &str, copy: &crate::owned::Copy) -> u64 {
        let mark = self.mark_of(stream).filter(|m| m.0 == copy.log);
        mark.map_or(0, |m| m.1).max(copy.acked)
    }

    /// The owner of `log` says `acked` of it is acknowledged: kept, the mark carried over from
    /// the log before where `log` holds what it covered (`owned::carry`; for the same log the
    /// larger: a tell may come after the next request), and the stream's feeds woken if it
    /// grew.
    fn acked(&self, stream: &str, log: &[(u64, u64)], acked: u64) {
        // (under one lock: two requests at once never move the mark back)
        let grew = {
            let mut c = self.committed.lock();
            let old = c.entry(stream.into()).or_default();
            let mark = crate::owned::carry(&old.0, old.1, log, acked);
            let grew = mark > old.1;
            *old = (log.to_vec(), mark);
            grew
        };
        // (a new log alone frees nothing: a new owner's run starts at or past the mark)
        if grew {
            self.store.fire_feeds(stream);
        }
    }

    /// The runs an owned stream's owner last wrote with and its mark (`committed`: every
    /// record's from the node's start, and each request's since). None: not an owned stream
    /// here.
    fn mark_of(&self, stream: &str) -> Option<Committed> {
        self.committed.lock().get(stream).cloned()
    }

    /// Where readers stop in each log of `stream`, as of now (`owner_end`): one look, so that a
    /// read takes all it reads of the stream by one mark, never two (a takeover or a mark
    /// moved between two looks skipped or doubled events: an earlier change's review, finding 4).
    /// A log's contested batches are read by no one, nor what follows them (`contest`).
    pub fn owner_ends(&self, stream: &str) -> impl Fn(&LogId) -> u64 + use<> {
        let (log, acked) = self.mark_of(stream).unwrap_or_default();
        let copy = crate::owned::Copy {
            log,
            ..Default::default()
        };
        // (none hidden, the normal state: no lock, no map)
        let contested: HashMap<LogId, u64> = match self.any_hidden() {
            false => HashMap::new(),
            true => (self.contested.lock().iter())
                .filter(|(l, _)| l.stream == stream)
                .filter_map(|(l, m)| Some((l.clone(), Self::first_hidden(m)?)))
                .collect(),
        };
        // (a log below the stream's delete floor is not read anyway: the store forgot it)
        move |l: &LogId| {
            let end = match l.writer == OWNER {
                false => u64::MAX,
                true => copy.visible_end(l.epoch, acked),
            };
            end.min(contested.get(l).copied().unwrap_or(u64::MAX))
        }
    }

    /// Serves `b` to no reader: a peer holds other bytes under its identity, and no majority
    /// has settled which (the Replication model's `contested_hidden`: a reader of this node
    /// read them in place of the bytes the others acknowledged, the Jepsen suite's `dedup`).
    pub fn contest(&self, b: &Batch) {
        // (never an owner log's: `begin_local` refuses an OWNER writer. A hidden owner batch
        // would make an owner's fetch find nothing there and take the range for gone, an earlier change's
        // `past_gone` check reading `log_batches_shared`)
        debug_assert_ne!(b.id.log.writer, OWNER, "an owner log's batch contested");
        let mut g = self.contested.lock();
        let was =
            (g.entry(b.id.log.clone()).or_default()).insert(b.id.first_seq, (b.ident(), true));
        if !was.is_some_and(|x| x.1) {
            self.hidden.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Whether any batch is hidden. Relaxed: a read that raced a `contest` and saw none
    /// serves the batch once more, within the window a read before it was in already had
    /// (the one round trip before a peer's Conflict reaches this node, docs/ARCHITECTURE.md).
    fn any_hidden(&self) -> bool {
        self.hidden.load(Ordering::Relaxed) != 0
    }

    /// `b` is to be settled with its peers, and stays readable (the Replication model's
    /// `replica_learns`: this node answered a peer's batch Conflict; as a replica it does not
    /// know whether its own copy was acknowledged, and hiding it would hide an acknowledged
    /// copy whenever a peer offers other bytes). One already hidden stays so.
    pub fn settle_due(&self, b: &Batch) {
        let mut g = self.contested.lock();
        g.entry(b.id.log.clone())
            .or_default()
            .entry(b.id.first_seq)
            .or_insert((b.ident(), false));
    }

    pub(super) fn first_hidden(m: &Contested) -> Option<u64> {
        m.iter().find(|x| x.1.1).map(|x| *x.0)
    }

    /// The first sequence of `log` hidden from readers (`contest`), or `u64::MAX`.
    pub fn hidden_end(&self, log: &LogId) -> u64 {
        if !self.any_hidden() {
            return u64::MAX;
        }
        let g = self.contested.lock();
        (g.get(log).and_then(Self::first_hidden)).unwrap_or(u64::MAX)
    }

    /// How many batches wait to be settled with their peers (`icecore_contested_batches`).
    pub fn contested_count(&self) -> usize {
        self.contested.lock().values().map(BTreeMap::len).sum()
    }

    /// `Store::log_batches_below`, stopped at the log's first hidden batch: what goes to an
    /// export, the archive or a reader by log (the review of an earlier change, M2). A peer's repair takes
    /// it (`Control::FetchLog`).
    pub fn log_batches_shared(
        &self,
        log: &LogId,
        from: u64,
        max_bytes: usize,
        below: icecore_storage::Lsn,
    ) -> Result<Vec<(Bytes, icecore_storage::Lsn)>, String> {
        let mut read = self.store.log_batches_below(log, from, max_bytes, below)?;
        let end = self.hidden_end(log);
        if end != u64::MAX {
            let at = |b: &Bytes| Batch::parse(b.clone()).map_or(0, |b| b.end_seq());
            read.truncate(read.iter().take_while(|(b, _)| at(b) <= end).count());
        }
        Ok(read)
    }

    /// Serves `id` to readers again (settled), and wakes the feeds waiting at it.
    pub fn settle(&self, id: &BatchId) {
        let mut g = self.contested.lock();
        if let Some(m) = g.get_mut(&id.log) {
            if m.remove(&id.first_seq).is_some_and(|x| x.1) {
                self.hidden.fetch_sub(1, Ordering::Relaxed);
            }
            if m.is_empty() {
                g.remove(&id.log);
            }
        }
        drop(g);
        self.store.fire_feeds(&id.log.stream);
        // (the archive and the export read the log on from where it stopped)
        if let (Some(x), Some(b)) = (self.ext(), self.store.get(id)) {
            x.durable(&b);
        }
        #[cfg(feature = "export")]
        if let Some(x) = &self.exporter {
            x.dirty.note(&id.log);
        }
    }

    /// The batches `contest` hides, each with its identity.
    pub fn contested(&self) -> Vec<(BatchId, u64)> {
        let g = self.contested.lock();
        let ids = g.iter().flat_map(|(log, m)| {
            m.iter().map(|(&first_seq, &(ident, _))| {
                let log = log.clone();
                (BatchId { log, first_seq }, ident)
            })
        });
        ids.collect()
    }

    /// Where readers stop in `log` (F1-1, model rule `reads_committed`): a writer's log is
    /// read to its end; an owner log of an owned stream only to the end of its run on the
    /// runs its owner last wrote with, and no further than that owner said is acknowledged
    /// (`owned::Copy::visible_end`). A superseded owner's batches past where a newer owner's
    /// run starts are never read, nor any batch a majority may not hold.
    pub fn owner_end(&self, log: &LogId) -> u64 {
        // (a writer's: to its first hidden batch, no mark to look up; with none hidden, no
        // lock either)
        if log.writer != OWNER {
            return self.hidden_end(log);
        }
        self.owner_ends(&log.stream)(log)
    }

    /// `cursor` at least at the start of each owner log on its stream's runs: an owner log
    /// starts where its owner took over, and a cursor read waits at a gap it would see from 0
    /// to there (a writer's log starts at 0).
    pub(super) fn owner_starts(&self, stream: &str, cursor: &mut crate::store::Cursor) {
        for (epoch, start) in self.mark_of(stream).unwrap_or_default().0 {
            let log = LogId {
                stream: stream.into(),
                writer: OWNER.into(),
                epoch,
            };
            let at = cursor.entry(log).or_insert(0);
            *at = (*at).max(start);
        }
    }

    /// `batches` without those of owner logs readers do not read yet by `end` (`owner_ends`):
    /// of each owner log, the batches past its end.
    pub(super) fn readable(batches: Vec<Bytes>, end: &dyn Fn(&LogId) -> u64) -> Vec<Bytes> {
        (batches.into_iter())
            .filter(|b| Self::is_readable(b, end))
            .collect()
    }

    pub(super) fn is_readable(b: &Bytes, end: &dyn Fn(&LogId) -> u64) -> bool {
        Batch::writer_of(b) != Some(OWNER.as_bytes())
            || Batch::parse(b.clone()).is_ok_and(|x| x.end_seq() <= end(&x.id.log))
    }

    /// Stores an owner's batch on this node alone, unfenced (an owner hands over the batches
    /// of older owners' logs it took, below what their writer has here). Malformed: not a
    /// batch of the owner log `copy`'s log names at its sequence numbers.
    async fn own_batch(
        &self,
        stream: &str,
        copy: &crate::owned::Copy,
        b: Bytes,
    ) -> Result<Result<(), Refused>> {
        let Ok(batch) = Batch::parse(b) else {
            return Ok(Err(Refused::Malformed));
        };
        let (log, first) = (&batch.id.log, batch.id.first_seq);
        let run_end = (copy.log.iter())
            .find(|r| r.1 > first)
            .map_or(u64::MAX, |r| r.1);
        let ours = log.stream == stream
            && log.writer == OWNER
            && copy.epoch_at(first) == Some(log.epoch)
            && batch.end_seq() <= run_end;
        if !ours || self.too_large(&batch) {
            return Ok(Err(Refused::Malformed));
        }
        match self.store_local(&batch, false).await? {
            Local::Stored | Local::Duplicate => Ok(Ok(())),
            // (another batch there: not one of the log's owner, or below a trim; `Closed` is
            // only a fenced store's)
            Local::Conflict(_) | Local::Expired(_) | Local::Closed(_) => {
                Ok(Err(Refused::Malformed))
            }
        }
    }

    /// The owner's source took the copy's log below `gone` by retention (model
    /// `skip_trimmed`): what this node lacks of each run's owner log below it is gone here
    /// too (`Store::gone_below`), and how far it holds the log is counted afresh.
    pub(super) fn gone_below(&self, stream: &str, copy: &crate::owned::Copy, gone: u64) {
        for (i, &(epoch, start)) in copy.log.iter().enumerate() {
            let end = copy.log.get(i + 1).map_or(u64::MAX, |r| r.1);
            if start < gone {
                let log = LogId {
                    stream: stream.into(),
                    writer: OWNER.into(),
                    epoch,
                };
                self.store.gone_below(&log, end.min(gone));
            }
        }
        self.held.lock().remove(stream);
    }

    /// How far this node holds the copy's log without a gap (`owned::Copy::held`), from where
    /// it last found the same log held. Limitation: an index read a batch from there.
    fn held_copy(&self, stream: &str, copy: &crate::owned::Copy) -> u64 {
        let mut known = self.held.lock();
        // a log that names a deleted owner log holds nothing (its batches are forgotten)
        let floor = self.store.floor(stream);
        if copy.log.iter().any(|r| r.0 < floor) {
            known.remove(stream);
            return 0;
        }
        // (what retention took of the log is held: an owner numbers on past it, F1-2; up to
        // each owner log's contiguous end, not its trim, below which a batch the node never
        // held may lie; asked once a log, as retention takes no more than what is held)
        // (and what the copy holds as gone, on disk with it: model rule `gone_durable`)
        let from = match known.get(stream) {
            Some((known, at)) if known.log == copy.log => (*at).max(copy.gone),
            _ => copy.gone.max(copy.trimmed_to(|epoch| {
                let log = LogId {
                    stream: stream.into(),
                    writer: OWNER.into(),
                    epoch,
                };
                self.store.frontier(&log).contiguous
            })),
        };
        let held = copy.held(from, |epoch, seq| {
            let log = LogId {
                stream: stream.into(),
                writer: OWNER.into(),
                epoch,
            };
            let ids = self.store.ids(&log, seq, 1).ok()?;
            ids.first().filter(|x| x.0 == seq).map(|x| seq + x.1 as u64)
        });
        known.insert(stream.into(), (copy.clone(), held));
        held
    }
}
