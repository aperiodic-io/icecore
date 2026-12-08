//! `LocalNode::status` and `counters`.

use super::*;

impl LocalNode {
    /// The node's status, with every log's frontier (a read of every dormant stream's summary).
    pub fn status(&self) -> Status {
        Status {
            logs: self.store.frontiers(None),
            ..self.counters()
        }
    }

    /// `status` without the frontiers.
    pub fn counters(&self) -> Status {
        let (dedup_entries, dedup_window_s) = self
            .dedup
            .lock()
            .as_ref()
            .map_or((0, 0), |d| (d.len() as u64, d.effective_window_s(now_s())));
        use std::sync::atomic::Ordering::Relaxed;
        let (batches, events, bytes) = self.store.totals();
        let w = &self.wal.stats;
        let h = self.store.hot_stats();
        Status {
            node_id: self.cfg.id,
            domain: self.domain(),
            batches,
            events,
            bytes,
            wal_bytes: w.bytes.load(Relaxed),
            fsyncs: w.syncs.load(Relaxed),
            segments: w.segments.load(Relaxed),
            recovery_scanned_bytes: w.recovery_scanned_bytes.load(Relaxed),
            dedup_dropped: self.dedup_dropped.load(Relaxed),
            dedup_entries,
            dedup_window_s,
            logs: vec![],
            streams_hot: h.hot,
            streams_dormant: h.dormant,
        }
    }

    /// The bytes of requests held in memory now: (clients', peers'), each at most
    /// `inflight_bytes` or one request.
    pub fn admitted_bytes(&self) -> (usize, usize) {
        (self.admitted[0].held(), self.admitted[1].held())
    }

    /// The fence `is_fatal` reads: set, the node takes no write or replicate and runs no
    /// retention pass until it restarts. A node without `agents` sets it as its control plane
    /// stops at a class it cannot keep (icecore-cluster's `Plane::stop`).
    pub fn fence(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        self.wal.fatal.clone()
    }

    /// The storage layer hit a fatal error; nothing more is acknowledged until restart.
    pub fn is_fatal(&self) -> bool {
        self.wal.fatal.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Applies the configured retention to the log and forgets trimmed batches.
    /// Commits a reader group's position in a stream, durably on as many nodes as possible
    /// (up to 2); the newest commit wins.
    pub async fn commit_position(
        self: &Arc<Self>,
        group: &str,
        stream: &str,
        cursor: &Cursor,
    ) -> Result<()> {
        let entries: Vec<(&str, u64, u64)> = cursor
            .iter()
            .filter(|(l, _)| l.stream == stream)
            .map(|(l, s)| (l.writer.as_str(), l.epoch, *s))
            .collect();
        let payload = serde_json::to_vec(&entries)?;
        // before the commit takes its number: one refused after it would leave a sequence of
        // this node's log that nobody wrote, which feeds and repair then wait for
        let name = |n: &str| !n.is_empty() && n.len() <= MAX_NAME && !n.contains('\0');
        anyhow::ensure!(
            name(group),
            "a reader group's name is 1 to {MAX_NAME} bytes, none of them NUL"
        );
        anyhow::ensure!(
            name(stream),
            "a stream's name is 1 to {MAX_NAME} bytes, none of them NUL"
        );
        anyhow::ensure!(
            payload.len() <= MAX_POSITION_BYTES,
            "a position of {} bytes (at most {MAX_POSITION_BYTES})",
            payload.len()
        );
        let seq = self.pos_seq.fetch_add(1, Ordering::Relaxed);
        // the commit time orders commits across nodes (the newest wins everywhere); on this node
        // it never goes back (equal times fall to the sequence). Limitation: commits through two
        // nodes closer together than their clock skew may keep the earlier one; an order from
        // the reader if that matters.
        let now = crate::store::now_ms() * 1000;
        let time = self.pos_time.fetch_max(now, Ordering::Relaxed).max(now);
        // (format 2: the node's own record, which its peers of a release before 3 take)
        let b = Batch::encode_keyed_v2(
            &self.pos_log,
            seq,
            &[(time, &position_key(group, stream), &payload)],
        )?;
        let ack = self.append(self.majority(), b).await;
        anyhow::ensure!(
            ack.is_success(),
            "position commit not acknowledged: {ack:?}"
        );
        Ok(())
    }
}
