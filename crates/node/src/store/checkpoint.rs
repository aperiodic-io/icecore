//! Checkpoints of the summaries.

use super::*;

impl Store {
    /// Takes a checkpoint under the lock: every changed stream's summary and the store's other
    /// state. It blocks for as long as that takes (tens of ms at 50k changed streams): an async
    /// caller runs it on a blocking thread (`LocalNode::checkpoint`). The records it covers must
    /// be on stable storage before `end_checkpoint` writes it (write caching: sync the log in
    /// between), or a power loss could leave summaries counting batches the log lost.
    pub fn begin_checkpoint(&self) -> Pending {
        let mut g = self.inner.lock();
        self.in_flight.fetch_add(1, Relaxed);
        let inner = &mut *g;
        let (mut streams, mut retired, mut out) = (vec![], vec![], vec![]);
        for (n, s) in inner.streams.iter_mut().filter(|(_, s)| s.dirty) {
            s.dirty = false;
            // its logs that hold nothing: each a record in the summary's transaction
            // (the Retire model in crates/models/src/store.rs, Collect and `Atomic`); the others its summary's. One
            // pass over them: at 50k changed streams each log visited is a cache miss
            let mut kept = Vec::with_capacity(s.logs.len());
            for &ix in &s.logs {
                let l = &inner.logs[ix as usize];
                let sum = log_sum(l);
                if !l.holds_nothing() {
                    kept.push(sum);
                    continue;
                }
                let v = crate::summary::encode_retired(&sum, s.since);
                retired.push((encode_log_key(&l.id), v));
                out.push((l.id.clone(), sum, s.since));
            }
            s.retired |= kept.len() < s.logs.len();
            // (encoded as taken: holding every stream's summary until the lock is let go held
            // them all at once, ~80 MiB more steady at 50k streams,
            // `a_checkpoint_holds_one_stream_s_summary_at_a_time`)
            streams.push((n.clone(), crate::summary::encode_stream(&summary(s, kept))));
        }
        // the LSNs of the batches in RAM, as runs
        let mut ram: Vec<(Lsn, Lsn)> = vec![];
        for &lsn in inner.order.keys() {
            match ram.last_mut() {
                Some(r) if r.1 == lsn => r.1 += 1,
                _ => ram.push((lsn, lsn + 1)),
            }
        }
        let peers = self.peers.lock();
        let cp = Checkpoint {
            cold_end: inner.cold_end,
            contiguous: inner.contiguous,
            ram,
            floor: inner.floor,
            totals: (inner.batches, inner.events, inner.bytes),
            segs: inner.segs.iter().map(|(&b, &(e, t))| (b, e, t)).collect(),
            // what was forgotten in RAM past `contiguous` is never served again either
            dead: inner.dead.union(&inner.superseded).copied().collect(),
            peers: peers.peers.iter().map(|(&p, &(i, n))| (p, i, n)).collect(),
            boots: peers.boots.clone(),
            doomed: inner.doomed.iter().map(|(&l, &t)| (l, t)).collect(),
            residue: inner.residue.unwrap_or(0),
        };
        drop((peers, g));
        let enc = encode_checkpoint(&cp);
        Pending {
            cp,
            streams,
            retired,
            out,
            enc,
        }
    }

    /// Runs `f` holding the store's lock (a test's stand-in for a long section under it).
    #[cfg(test)]
    pub(crate) fn locked<R>(&self, f: impl FnOnce() -> R) -> R {
        let _g = self.inner.lock();
        f()
    }

    /// Nothing to write: no stream changed and the checkpoint is the one on disk (the log need
    /// not sync for it either).
    pub fn unchanged(&self, p: &Pending) -> bool {
        p.streams.is_empty() && *self.writing.lock() == p.enc
    }

    /// Writes a checkpoint durably once the log `synced` what it covers. On a failure (of either)
    /// its streams count as changed again.
    pub fn end_checkpoint(&self, p: Pending, synced: anyhow::Result<()>) -> anyhow::Result<()> {
        let mut w = self.writing.lock();
        if p.streams.is_empty() && *w == p.enc {
            self.in_flight.fetch_sub(1, Relaxed);
            return Ok(());
        }
        // in key order: the B-tree's inserts then share their pages (sorted off the store's lock)
        let mut streams = p.streams;
        streams.sort_unstable();
        let r = synced.and_then(|()| {
            (self.db.commit(&p.cp, &streams, &p.retired)).map_err(anyhow::Error::msg)
        });
        // (under the lock: an eviction after this sees the streams changed again, or written)
        let mut g = self.inner.lock();
        self.in_flight.fetch_sub(1, Relaxed);
        if let Err(e) = r {
            for (n, _) in &streams {
                if let Some(s) = g.streams.get_mut(n) {
                    s.dirty = true;
                }
            }
            anyhow::bail!(e);
        }
        g.retire(&p.out);
        drop(g);
        *w = p.enc;
        self.count_known()
    }

    /// `begin_checkpoint` and `end_checkpoint` at once, for a log that syncs every write.
    pub fn checkpoint(&self) -> anyhow::Result<()> {
        self.end_checkpoint(self.begin_checkpoint(), Ok(()))
    }
}
