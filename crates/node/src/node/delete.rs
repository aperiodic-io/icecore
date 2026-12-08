//! Deleting streams, and the deletes a node follows.

use super::*;

impl LocalNode {
    /// Deletes the stream: every writer log of it with an epoch below the one returned, on
    /// every node, for good (the Delete model in crates/models/src/mesh_a.rs). The delete is a record of the floors'
    /// stream, durable on a majority, and on every node this one reaches, before this returns;
    /// each node applies it when it becomes durable there (`Store`: it forgets what it holds of those logs and takes nothing of
    /// them again), repair included, so a node that was down is brought along and cannot hand
    /// the stream back.
    ///
    /// The epoch is just above every writer log that enough of the stream's nodes hold for one
    /// of them to hold any batch acknowledged on two (as `Client::end` covers the
    /// acknowledged): those writers are deleted, and a writer with an epoch at or above it
    /// writes a new stream of the name (`delete_floor`). 0: no node asked holds anything of
    /// the stream, and nothing is deleted. Not covered: a batch acknowledged on one node
    /// alone (`copies` 1) that is down during the delete, of a writer no other node has seen.
    pub async fn delete_stream(self: &Arc<Self>, stream: &str) -> Result<u64> {
        self.delete_as(stream, None).await
    }

    /// `delete_stream` by the stream's owner of `epoch` (`Control::DeleteOwned`): refused,
    /// deleting nothing, if this node promised a newer owner.
    pub async fn delete_owned(self: &Arc<Self>, stream: &str, epoch: u64) -> Result<u64> {
        self.delete_as(stream, Some(epoch)).await
    }

    /// `delete_stream`, fenced at `owner` if one is named: the fence is read before the
    /// writers are. A promise between the two is above `owner` and is read with the writers,
    /// so the floor deletes that owner too (owned::Copy, rule `delete_refuses`), as any delete
    /// during a takeover does.
    async fn delete_as(self: &Arc<Self>, stream: &str, owner: Option<u64>) -> Result<u64> {
        fenced(owner, &[self.owned_fence(stream)?])?;
        let epochs = self.delete_writers(stream).await?;
        let Some((epoch, at, b)) = self.delete_record(stream, &epochs)? else {
            return Ok(0);
        };
        let ack = self.append(1, b).await;
        anyhow::ensure!(ack.is_success(), "delete not acknowledged: {ack:?}");
        self.deleted(stream, epoch, at);
        Ok(epoch)
    }

    /// The epochs of the stream's writer logs this node knows of: those it holds, and those
    /// the object store holds of a tier stream (`delete_stream`).
    pub async fn delete_writers(&self, stream: &str) -> Result<Vec<u64>> {
        anyhow::ensure!(
            !stream.is_empty() && stream.len() <= MAX_NAME && !stream.starts_with("__"),
            "cannot delete stream {stream:?}"
        );
        let mut epochs: Vec<u64> = (self.store.cursor_at(stream, u64::MAX).keys())
            .map(|l| l.epoch)
            .collect();
        // a tier stream's logs in the object store are its writers too, where no node knows
        // of them any more (every node replaced, or the stream moved since it was put): a
        // store that does not answer, no delete; a floor picked without its writers would
        // leave one at or above it, to be adopted and served later (the Tiered model's
        // `ask_on_delete`)
        if let Some(u) = self.uploader.as_ref().filter(|_| self.tier_class(stream)) {
            let listed = u.epochs(self, stream).await.with_context(|| {
                format!("unknown: stream {stream:?}'s object store did not answer; try again")
            });
            epochs.extend(listed?);
        }
        // and the owner epoch it promised: an owner taking over is deleted too, with no
        // batch written yet (owned::Copy, rule delete_refuses; 0: none promised)
        epochs.extend(Some(self.owned.get(stream)?.fence).filter(|&f| f > 0));
        Ok(epochs)
    }

    /// The owner epoch this node promised for `stream` (0: none).
    pub fn owned_fence(&self, stream: &str) -> Result<u64> {
        Ok(self.owned.get(stream)?.fence)
    }

    /// The delete's record of the floors' stream, for the writers' `epochs`: the floor, its
    /// time, and the batch (`delete_floor`). None: nothing to delete.
    pub fn delete_record(&self, stream: &str, epochs: &[u64]) -> Result<Option<(u64, u64, Bytes)>> {
        let epoch = delete_floor(self.store.floor(stream), epochs)?;
        if epoch == 0 {
            return Ok(None);
        }
        let seq = self.floor_seq.fetch_add(1, Ordering::Relaxed);
        let event = encode_floor(stream, epoch);
        // (the delete's time is its event's: the bound counts from it on every node, one
        // that learns of it late by repair too: the Followed model in crates/models/src/deletes.rs, ByDeleteTime)
        let at = crate::store::now_ms();
        // (format 1, as the release before 3 wrote it: the node's own record, which its peers
        // of that release take)
        let b = Batch::encode_v1(&self.floor_log, seq, &[(at * 1000, &event)])?;
        Ok(Some((epoch, at, b)))
    }

    /// The delete's record is acknowledged: it applies here at once (the copies may be the
    /// peers' while this node's is still being written).
    pub fn deleted(&self, stream: &str, epoch: u64, at: u64) {
        self.store.set_floor(stream, epoch);
        self.forget_deleted(stream, epoch, at);
        self.deletes.fetch_add(1, Ordering::Relaxed);
    }

    /// The streams with `prefix` that this node holds something of, in order, after `after`:
    /// at most `limit` (at least one), and whether there are more. A stream whose every
    /// batch is past its age limit is not named: one in RAM is trimmed now, as a read of it
    /// would (`expire`), and one idle on disk is passed over by its summary and not loaded
    /// (`Store::streams`), so a list costs the node no index read and no stream in RAM
    /// however many of a tenant's sessions have expired. A summary that does not read is an
    /// error of the list, never a shorter one.
    pub fn streams_here(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<(Vec<String>, bool)> {
        let now = crate::store::now_ms();
        for n in self.store.streams_in_ram() {
            if n.starts_with(prefix) && *n > *after {
                self.expire(&n, now);
            }
        }
        let age = |n: &str| self.class(n)?.1.retention_ms;
        let (names, more) = self.store.streams(prefix, after, limit, age, now)?;
        // and a tier stream wholly off the disk, which a cursor reads from the store
        // (Limitation: every log `REMOTE` names, a list; an index of its streams if it shows)
        let mut names: std::collections::BTreeSet<String> = names.into_iter().collect();
        for log in self
            .store
            .db()
            .remote_logs(b"")
            .map_err(anyhow::Error::msg)?
        {
            let s = &log.stream;
            if s.as_str() > after
                && s.starts_with(prefix)
                && log.epoch >= self.store.floor(s)
                && self.tier_class(s)
            {
                names.insert(log.stream);
            }
        }
        let more = more || names.len() > limit;
        Ok((names.into_iter().take(limit).collect(), more))
    }

    /// The names of the streams with `prefix` that hold something, in order, after `after`:
    /// at most `limit`, and whether there are more (`Control::Streams`). A stream is on some
    /// of the nodes, so every node is asked for what it holds (`local`: this node alone) and
    /// the pages are merged (`merge_pages`). With as many nodes silent as an acknowledged
    /// batch is sure to be on (two, or one where a stream has one place) a stream could be
    /// on those alone: the list is refused, not given short. So a list names every stream
    /// whose batches were acknowledged on two nodes or more; a stream written only with
    /// `copies` 1 (acknowledged on one node) may be missing while that node is silent.
    ///
    /// Not a snapshot: a stream created or deleted while a caller pages may or may not be
    /// named. While nodes go by different lists (`adopt`) a stream is on the nodes of either,
    /// and the count of silent nodes is this node's list's. Limitation: the peers are asked one
    /// after another, as a delete asks them; at once if a list is ever slow.
    pub async fn streams(
        &self,
        prefix: &str,
        after: &str,
        limit: u32,
        local: bool,
    ) -> Result<(Vec<String>, bool)> {
        let limit = limit.clamp(1, LIST_MAX);
        let here = self.streams_here(prefix, after, limit as usize)?;
        match self.ext().filter(|_| !local) {
            Some(x) => x.streams((prefix.into(), after.into(), limit), here).await,
            None => Ok(here),
        }
    }

    /// What the node keeps of a stream outside its log, deleted below `epoch`: a compacted
    /// stream's values from the deleted writer logs, and the stream's dedup ids. Limitation: the
    /// ids of the new stream of its name go too if the delete's record arrives late (repair),
    /// so an event sent twice across that moment is stored twice; ids per epoch if it matters.
    pub(super) fn forget_deleted(&self, stream: &str, epoch: u64, at: u64) {
        if let Some(m) = self.compact.lock().get_mut(stream) {
            m.retain(|_, ((_, _, e, _), ..)| *e >= epoch);
        }
        if let Some(d) = self.dedup.lock().as_mut() {
            d.forget(stream);
        }
        // its chunks in the store: marked, and the packs rid of them (of any class: the
        // stream's class may have changed)
        if let Some(u) = self.uploads() {
            u.note_deleted(stream, at);
        }
    }

    /// The uploader whose passes put this node's logs: a node alone's. In a cluster the
    /// archive's pass of each stream's first fresh node puts them (`icecore_cluster::archive`),
    /// and the uploader serves cold reads and deletes alone: two would put every batch twice.
    pub fn uploads(&self) -> Option<&crate::tier::Uploader> {
        self.uploader.as_ref().filter(|_| self.alone())
    }

    /// Whether this node runs alone: no cluster around it (`Ext`).
    pub fn alone(&self) -> bool {
        self.ext().is_none()
    }

    /// Whether the stream is of a tier class (`StreamConfig::tier`).
    pub fn tier_class(&self, stream: &str) -> bool {
        self.class(stream).is_some_and(|(_, c)| c.tier)
    }
}
