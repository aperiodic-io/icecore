//! `LocalNode::status` and `counters`.

use super::*;

impl LocalNode {
    /// The node's status, with the first `STATUS_LOGS` logs' frontiers (a read of every
    /// dormant stream's summary) and how many logs there are.
    pub fn status(&self) -> Status {
        self.status_capped(STATUS_LOGS)
    }

    fn status_capped(&self, cap: usize) -> Status {
        let mut logs = self.store.frontiers(None);
        let logs_total = logs.len() as u64;
        logs.truncate(cap);
        Status {
            logs,
            logs_total,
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
            logs_total: 0,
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

    /// Commits a reader group's position in a stream, durably on as many nodes as possible
    /// (up to 2), at generation 0 (`commit_ranked`).
    pub async fn commit_position(
        self: &Arc<Self>,
        group: &str,
        stream: &str,
        cursor: &Cursor,
    ) -> Result<()> {
        self.commit_ranked(group, stream, cursor, 0).await
    }

    /// Whether a commit under `group` leaves the tenant of `prefix` within `max` reader
    /// groups (`Class::position_groups_max`, docs/MEMORY.md finding 11): the groups that hold a
    /// position in a stream of the prefix, counted in this node's `__positions`, `group` among
    /// them or fewer than `max`. Limitation: counted at every such commit, every position looked
    /// at; and of what the node holds when it asks, so commits of new groups in flight together
    /// (here or on another node) pass it together, as many over as are in flight.
    pub fn groups_room(&self, prefix: &str, group: &str, max: u64) -> Result<()> {
        let g = self.compact.lock();
        let held: HashSet<&str> = (g.get(POSITIONS).into_iter())
            .flat_map(|m| m.keys())
            .filter_map(|k| std::str::from_utf8(k).ok()?.split_once('\0'))
            .filter(|(_, s)| s.starts_with(prefix))
            .map(|(g, _)| g)
            .collect();
        anyhow::ensure!(
            held.contains(group) || (held.len() as u64) < max,
            "the tenant holds {} of {max} reader groups: commit under one of them",
            held.len()
        );
        Ok(())
    }

    /// `commit_position` at the reader's `generation`: every node keeps the join of a group's
    /// commits of its highest generation (`join_positions`, the Resume model's rule A), so a
    /// commit behind the group's, a late or retried one, moves nothing, and a rewind (the next
    /// generation) moves it anywhere.
    pub async fn commit_ranked(
        self: &Arc<Self>,
        group: &str,
        stream: &str,
        cursor: &Cursor,
        generation: u64,
    ) -> Result<()> {
        let entries: Vec<(String, u64, u64)> = cursor
            .iter()
            .filter(|(l, _)| l.stream == stream)
            .map(|(l, s)| (l.writer.clone(), l.epoch, *s))
            .collect();
        let payload = encode_position(generation, &entries);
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
        // the commit time ages the position (`expire_positions`) and orders it for a client of
        // protocol 8; on this node it never goes back (equal times fall to the sequence)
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

#[cfg(test)]
mod props {
    use super::*;

    /// Why: a status walked every log on the node into one frame, and past ~150k logs the
    /// frame was over `MAX_FRAME_BYTES` and the connection dropped (docs/MEMORY.md finding 7).
    /// It names at most a cap of logs, the first in order, and says how many there are, so a
    /// reader knows the list is cut.
    #[tokio::test]
    async fn a_status_names_at_most_its_cap_of_logs_and_says_how_many_there_are() {
        let d = tempfile::tempdir().unwrap();
        let c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        let node = Node::open(c).await.unwrap();
        for s in ["a", "b", "c"] {
            let log = LogId {
                stream: s.into(),
                writer: "w".into(),
                epoch: 1,
            };
            let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let all = node.store.frontiers(None);
        let cut = node.status_capped(2);
        assert_eq!((cut.logs.as_slice(), cut.logs_total), (&all[..2], 3));
        let whole = node.status();
        assert_eq!((whole.logs, whole.logs_total), (all, 3));
    }
}
