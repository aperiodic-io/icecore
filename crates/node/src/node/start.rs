//! Starting a node: recovery (`Recovering`, the metrics port meanwhile) and `LocalNode::start`/`open`.

use super::*;

/// The metrics port while the node recovers (`Node::start`): a thread of its own, as the
/// recovery keeps the node's.
pub struct Recovering {
    stop: Arc<std::sync::atomic::AtomicBool>,
    thread: std::thread::JoinHandle<std::net::TcpListener>,
}

impl Recovering {
    pub fn listen(addr: SocketAddr, rec: Arc<Recovery>) -> Result<Recovering> {
        let l =
            std::net::TcpListener::bind(addr).with_context(|| format!("bind metrics {addr}"))?;
        l.set_nonblocking(true)?;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stopped.load(std::sync::atomic::Ordering::Acquire) {
                match l.accept() {
                    Ok((s, _)) => {
                        if let Err(e) = Recovering::answer(s, &rec) {
                            tracing::debug!("metrics request: {e}");
                        }
                    }
                    // (nobody asks: look again shortly, and whether the node is open)
                    Err(_) => std::thread::sleep(Duration::from_millis(2)),
                }
            }
            l
        });
        Ok(Recovering { stop, thread })
    }

    /// `/live`: alive. Anything else (`/health`, `/metrics`): not serving yet. Both say how
    /// far the recovery is.
    fn answer(mut s: std::net::TcpStream, rec: &Recovery) -> Result<()> {
        use std::io::{Read, Write};
        s.set_nonblocking(false)?;
        // (a client that sends nothing, or a byte at a time, does not keep the port from the
        // others: the probes are answered one at a time)
        let end = crate::clock::now() + Duration::from_millis(500);
        let mut buf = [0u8; 2048];
        let mut n = 0;
        while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
            anyhow::ensure!(n < buf.len(), "request too large");
            let left = end.saturating_duration_since(crate::clock::now());
            anyhow::ensure!(!left.is_zero(), "request too slow");
            s.set_read_timeout(Some(left))?;
            let k = s.read(&mut buf[n..])?;
            anyhow::ensure!(k > 0, "closed");
            n += k;
        }
        let path = std::str::from_utf8(&buf[..n])?.split(' ').nth(1);
        let code = match path {
            Some("/live") => "200 OK",
            _ => UNAVAILABLE,
        };
        let at = rec.status().unwrap_or_else(|| "starting".into());
        s.write_all(http_answer(code, &format!("recovering: {at}\n")).as_bytes())?;
        Ok(())
    }

    /// Ends the thread: the listener, for the node to answer on.
    pub fn stop(self) -> std::net::TcpListener {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        self.thread.join().expect("the recovering thread")
    }
}

impl LocalNode {
    /// One node on its own (the Community binary) and its listeners: the metrics port
    /// answers from before the recovery, as `icecore-cluster`'s `Node::start` (docs/ARCHITECTURE.md,
    /// "Recovery"). It takes the Community edition's config whatever this build's features: a
    /// workspace build unifies icecore-cluster's `enterprise` into this crate, and a node with
    /// no cluster must still refuse what only a cluster keeps (`edition`).
    pub async fn start(cfg: NodeConfig) -> Result<Arc<LocalNode>> {
        edition(&cfg, false)?;
        let rec = Arc::<Recovery>::default();
        let early = match cfg.listen_metrics {
            Some(addr) => Some(Recovering::listen(addr, rec.clone())?),
            None => None,
        };
        // (and serves as Community: the binary picks the edition, not the build's features)
        let opened = Self::open_with(cfg, rec, false).await;
        let metrics = early.map(Recovering::stop);
        let node = opened?;
        node.listen(metrics).await?;
        Ok(node)
    }

    /// A restore's batches (`Archive::restore`): those of this node's streams go to its log
    /// as a repair's do, each under its identity (one of a deleted stream is refused, a
    /// delete's record deletes: `durable`). Of each: whether this node holds it now, or
    /// `Err` of what it holds under the batch's identity with other bytes.
    pub async fn take(&self, batches: &[Batch]) -> Result<Vec<Result<bool, String>>> {
        let mine = |b: &&Batch| self.holds(&b.id.log.stream);
        // (together: one group commit, not one each)
        // (unfenced, as repair: a restore puts back every epoch of a writer, in any order)
        let stored = (batches.iter().filter(mine)).map(|b| self.store_unexpired(b, false));
        let mut stored = futures::future::join_all(stored).await.into_iter();
        let mut held = vec![];
        for b in batches {
            held.push(
                match mine(&b)
                    .then(|| stored.next().expect("one each"))
                    .transpose()?
                {
                    Some(Ok(Local::Stored | Local::Duplicate)) => Ok(true),
                    Some(Ok(Local::Conflict(e))) => Err(e),
                    Some(Err(_) | Ok(Local::Expired(_) | Local::Closed(_))) | None => Ok(false),
                },
            );
        }
        Ok(held)
    }

    /// One node on its own, of this build's edition.
    pub async fn open(cfg: NodeConfig) -> Result<Arc<LocalNode>> {
        let cluster = cfg!(feature = "enterprise");
        Self::open_with(cfg, Arc::default(), cluster).await
    }

    /// The local node of `Node::open_with`: `cluster`, whether this binary takes a cluster's
    /// config (`edition`).
    /// A directory a restore did not finish is refused, by either edition's node: it holds
    /// part of a backup (icecore-models `restore`, rules `refuse`, `refuse_enterprise`).
    pub async fn open_with(
        cfg: NodeConfig,
        rec: Arc<Recovery>,
        cluster: bool,
    ) -> Result<Arc<LocalNode>> {
        edition(&cfg, cluster)?;
        crate::backup::unfinished(&cfg.data_dir)?;
        Self::open_any(cfg, rec, cluster).await
    }

    /// A Community node of a directory a restore may have marked, for the restore alone
    /// (`backup::restore`: it goes on with what a killed one took).
    pub async fn open_restoring(cfg: NodeConfig) -> Result<Arc<LocalNode>> {
        edition(&cfg, false)?;
        Self::open_any(cfg, Arc::default(), false).await
    }

    async fn open_any(
        cfg: NodeConfig,
        rec: Arc<Recovery>,
        cluster: bool,
    ) -> Result<Arc<LocalNode>> {
        anyhow::ensure!(cfg.id < 32, "node id must be < 32");
        anyhow::ensure!(cfg.peers.len() <= 31, "too many peers");
        anyhow::ensure!(
            cfg.control || !cfg.audit,
            "audit is kept by the control plane: set control too"
        );
        let ((low, high), beat) = (cfg.control_election_ms, cfg.control_heartbeat_ms);
        anyhow::ensure!(
            beat < low && low < high,
            "control_election_ms [{low}, {high}] must rise from above control_heartbeat_ms ({beat})"
        );
        if cfg.require_encrypted_volume {
            // (where the directory will be, before anything is written there)
            let at = (cfg.data_dir.ancestors().find(|p| p.exists())).context("no data_dir")?;
            anyhow::ensure!(
                encrypted_volume(std::path::Path::new("/sys"), at)?,
                "data_dir {} is not on an encrypted volume (no dm-crypt device below it), and \
                 require_encrypted_volume is set",
                cfg.data_dir.display()
            );
        }
        // a compacted stream's newest values are kept in RAM per configured name
        if let Some((k, _)) = (cfg.streams.iter()).find(|(k, c)| k.ends_with('*') && c.compacted) {
            bail!("stream class {k:?} cannot be compacted: name each compacted stream");
        }
        #[cfg(feature = "agents")]
        extents::kept_by_age(&cfg)?;
        // (a node without `agents`: the design notes §4.3)
        #[cfg(not(feature = "agents"))]
        if let Some((k, _)) = cfg.streams.iter().find(|(_, c)| c.extents) {
            bail!("stream class {k:?}: extents is not in this build");
        }
        // (a byte cap or compaction would drop what the store does not hold yet)
        let store = cfg.object_store.is_some();
        if let Some((k, _)) = (cfg.streams.iter()).find(|(_, c)| {
            c.tier
                && !(c.retention_ms.is_some()
                    && c.retention_bytes.is_none()
                    && !c.compacted
                    && store)
        }) {
            bail!(
                "stream {k:?} tier: that takes retention_ms and the node's object_store, and \
                 no retention_bytes or compacted"
            );
        }
        if let Some((k, _)) =
            (cfg.streams.iter()).find(|(_, c)| c.remote_retention_ms.is_some() && !c.tier)
        {
            bail!("stream {k:?}: remote_retention_ms takes tier");
        }
        anyhow::ensure!(
            cfg.replace_after_ms.is_none() || cfg.control,
            "replace_after_ms needs control: the control plane's leader replaces a node"
        );
        // (a peer is gone after `MISSES` probes in a row, each up to a repair interval and an
        // RPC timeout apart: a shorter grace would not be the grace)
        let least = MISSES as u64 * (cfg.repair_interval_ms + cfg.rpc_timeout_ms);
        if let Some(after) = cfg.replace_after_ms {
            anyhow::ensure!(
                after >= least,
                "replace_after_ms {after}: at least {least} ({MISSES} times repair_interval_ms \
                 and rpc_timeout_ms), or a node is replaced for missing fewer probes"
            );
        }
        // the node's age limit drops a segment whole, held by the store or not; its byte cap
        // never cuts a tier class's stream (`fit`)
        anyhow::ensure!(
            cfg.object_store.is_none()
                || cfg.retention_ms.is_none()
                || !cfg.streams.values().any(|c| c.tier),
            "object_store and the node's retention_ms with a tier class: the age limit would \
             drop what the store does not hold yet"
        );
        let uploader = cfg.object_store.as_ref().map(crate::tier::Uploader::open);
        let uploader = uploader.transpose()?;
        #[cfg(feature = "export")]
        let mut exporter = (cfg.export.as_ref().map(crate::export::Exporter::open)).transpose()?;
        // (its PUTs wait for the uploads' limit too: one for all the node's background PUTs)
        #[cfg(feature = "export")]
        if let Some(x) = exporter.as_mut() {
            x.uploads = uploader.as_ref().and_then(|u| u.packer.uploads.clone());
        }
        #[cfg(not(feature = "export"))]
        let exporter: Option<()> = None;
        if let Some((k, _)) = cfg
            .streams
            .iter()
            .find(|(_, c)| c.export && exporter.is_none())
        {
            bail!("stream {k:?} export: that takes the node's export");
        }
        // (the gateway stores the spans encoded, as every event it writes: a class read as
        // stored would export their bytes, every column null)
        #[cfg(all(feature = "export", feature = "agents"))]
        if (cfg.export.as_ref()).is_some_and(|x| x.kind == crate::export::ExportKind::OtelTraces)
            && let Some((k, _)) = cfg.streams.iter().find(|(_, c)| c.export && !c.extents)
        {
            bail!(
                "stream {k:?} export: export.kind otel_traces reads the spans the gateway \
                 stores, encoded: the class needs extents: true"
            );
        }
        if let Some(w) = cfg.retained_share_warning() {
            tracing::warn!("{w}");
        }
        let _ = cfg.spare_fill_warning().inspect(|w| tracing::warn!("{w}"));
        if let Some(r) = cfg.copy_ratio.filter(|r| !r.is_finite() || *r < 0.0) {
            bail!("copy_ratio is {r}: a number of bytes copied for each taken in, 0 or more");
        }
        // (with the control plane, every tenant is a class)
        let classes = cfg.control || cfg.streams.keys().any(|k| k.ends_with('*'));
        if let Some((k, _)) = cfg.streams.iter().find(|(_, c)| c.copies == Some(0)) {
            bail!("stream {k:?} has 0 copies: a stream is on at least one node");
        }
        // a config that would not confine a token fails closed: an empty token is anyone's, a
        // peers' token that is the clients' separates nothing, and with scoped tokens given
        // out the unscoped one must not make a peer
        anyhow::ensure!(!cfg.token.is_empty(), "the token is empty");
        anyhow::ensure!(
            cfg.peer_token
                .as_ref()
                .is_none_or(|p| !p.is_empty() && *p != cfg.token),
            "the peers' token is empty or the clients' token"
        );
        anyhow::ensure!(
            cfg.tokens.is_empty() || cfg.peer_token.is_some(),
            "scoped tokens need a peers' token (peer_token): the unscoped token would make a peer"
        );
        // a scoped token that is also the unscoped or the peer token would not be confined
        let mut all = vec![&cfg.token];
        all.extend(&cfg.peer_token);
        for t in &cfg.tokens {
            anyhow::ensure!(!t.token.is_empty(), "a scoped token is empty");
            anyhow::ensure!(!all.contains(&&t.token), "a scoped token is given twice");
            anyhow::ensure!(
                !t.prefixes.iter().any(|p| p.is_empty()),
                "a scoped token's prefix is empty: that is every stream (the unscoped token's)"
            );
            anyhow::ensure!(
                !t.prefixes.iter().any(|p| crate::keys::reaches_ledger(p)),
                "a scoped token's prefix reaches the usage ledgers ({})",
                crate::keys::LEDGER
            );
            anyhow::ensure!(
                t.append_bytes_per_s != Some(0),
                "a scoped token's append rate is 0: a token that may not write has `write` false"
            );
            all.push(&t.token);
        }
        std::fs::create_dir_all(&cfg.data_dir)?;
        let reporting = cfg.report(&rec);
        // (the log counts the segments it opens itself)
        rec.phase("log segments", "segments", 0);
        let mut storage = cfg.storage();
        storage.progress = rec.steps.clone();
        let wal = open_wal(storage, cfg.commit_delay(), WAL_PATIENCE).await?;
        rec.phase("streams database", "databases", 1);
        let mut dedup = cfg
            .dedup_window_ms
            .map(|w| Streams::new(w.div_ceil(1000).max(1), 3, cfg.dedup_max_entries))
            .map(|s| s.capped(cfg.dedup_max_total_entries));
        cfg.say_plan();
        let since = cfg
            .dedup_window_ms
            .map(|w| (now_s() * 1000).saturating_sub(w));
        // the store: back to its checkpoint, then the log past it (dormant streams stay on disk)
        let db = crate::summary::Db::open(
            &cfg.data_dir.join("streams.redb"),
            cfg.summary_cache_bytes as usize,
        )
        .map_err(anyhow::Error::msg)?;
        db.fence_with(wal.fatal.clone());
        // (a cluster's list of nodes, which streams.redb holds from 11 on: `edition`'s
        // placement.json, carried)
        anyhow::ensure!(
            cluster || db.placement()?.is_none(),
            "{} holds a cluster's placement: {ONE_NODE}",
            cfg.data_dir.join("streams.redb").display()
        );
        let rebuilt = db.checkpoint().map_err(anyhow::Error::msg)?.is_none();
        // compacted streams: their snapshots, then whatever the log holds that is newer
        let compacted = cfg
            .streams
            .iter()
            .filter(|(_, s)| s.compacted)
            .map(|(n, _)| n.as_str());
        let mut compact: HashMap<String, Compact> =
            load_snapshots(&db, &cfg.data_dir, compacted.chain([POSITIONS]))?
                .into_iter()
                .map(|(n, m)| (n, Compact::new(m)))
                .collect();
        // (a streams database rebuilt from a log retention cut, a compacted stream's snapshot
        // not in it: the values of the keys retention dropped were in the one removed or lost,
        // streams.redb 12 on)
        if rebuilt && wal.reader.first_lsn() > 0 {
            for (name, _) in cfg.streams.iter().filter(|(_, s)| s.compacted) {
                ensure!(
                    db.snapshot(name)?.is_some(),
                    "{}: rebuilt from a log retention cut, without compacted stream {name:?}'s \
                     snapshot, which held the newest values of the keys it dropped; restore it, \
                     or replace the node empty (the design notes)",
                    cfg.data_dir.join("streams.redb").display(),
                );
            }
        }
        let store = Arc::new(Store::open_with(wal.reader.clone(), db, &rec)?);
        // the streams' retention floors of a node before the streams database: no release
        // kept since writes the file, and a rebuild without it would bring back what they forgot
        let p = cfg.data_dir.join("floors");
        if rebuilt && p.exists() {
            bail!(
                "{}: retention floors of format 1 (PCF1), of a node before the streams database: \
                 this node no longer reads them; remove the file to rebuild from the log, and what \
                 the streams' retention forgot comes back until it runs again",
                p.display()
            );
        }
        let n = store.totals().0;
        // the compacted streams' replay (bounded: those, not the log)
        let held: Vec<Vec<u64>> = compact.keys().map(|name| store.lsns(name)).collect();
        let total = held.iter().map(|l| l.len() as u64).sum();
        rec.phase("compacted replay", "batches", total);
        let mut replayed = 0;
        for ((name, m), lsns) in compact.iter_mut().zip(held) {
            // (a snapshot from before a delete of the stream holds what it deleted, which
            // would hide a new writer's value with an earlier event time)
            let floor = store.floor(name);
            m.retain(|_, ((_, _, epoch, _), ..)| *epoch >= floor);
            for lsn in lsns {
                if let Some(r) = wal.reader.read(lsn)? {
                    let b = Batch::parse(r.payload)?;
                    apply_compacted(m, &b, lsn);
                }
                replayed += 1;
                rec.at(replayed);
            }
        }
        // the dedup window's batches rebuild its index: the segments logged within it
        let mut rebuild_unread = 0;
        if let (Some(d), Some(since)) = (dedup.as_mut(), since) {
            // append times never go back: a segment's newest is no older than any before it
            let at = window_start(&wal.retirable(None, None).0, wal.reader.first_lsn(), since);
            rec.phase(
                "dedup window",
                "records",
                wal.reader.next_lsn().saturating_sub(at),
            );
            // a dormant stream's floor is in its summary: read once a stream, not once a batch
            let mut floors: HashMap<String, u64> = HashMap::new();
            // (`retains` wakes each stream the window names: they leave RAM as a pass's do,
            // `relieve_in_pass`, or a window of every stream would hold them all)
            let (budget, mut floor) = (cfg.hot_streams_bytes as usize, 0);
            // LSNs are dense: each chunk is the next 64k of them
            for from in (at..wal.reader.next_lsn()).step_by(1 << 16) {
                let es = wal.reader.entries(from, 1 << 16)?;
                for e in es.iter().filter(|e| e.meta.time_ms >= since) {
                    rec.at(e.lsn + 1 - at);
                    // (not a record another took the place of: a scrub's restore leaves the
                    // copy that did not read on disk, as a replacement and a copy forward do)
                    let retained = store.retains(e.lsn, &e.meta);
                    if store.over(relief_due(budget, floor)) {
                        // (not the stream just woken: one over the budget on its own was
                        // woken and put out again by each of its records)
                        // Limitation: keeps one stream; streams over the budget whose records
                        // alternate still wake once a record each. Keep the last few if so.
                        let keep = decode_record_key(&e.meta.key).ok().map(|(l, _)| l.stream);
                        store.relieve(budget, crate::store::now_ms(), keep.as_deref());
                        floor = store.hot_bytes();
                    }
                    if !retained {
                        continue;
                    }
                    // a record that does not read (a disk's damage) is skipped, warned of and
                    // counted: the node starts, its reads of the batch still fail until a scrub
                    // restores it, and its dedup ids are missing from the window till it
                    // expires (Scrub model, `rebuild_skips_unread`)
                    // (damage only: an I/O error, a dying disk's, still refuses the start)
                    let r = match wal.reader.read(e.lsn) {
                        Err(icecore_storage::Error::Corrupt(err)) => {
                            let key = String::from_utf8_lossy(&e.meta.key);
                            let seq = e.meta.first_seq;
                            tracing::warn!(lsn = e.lsn, %key, first_seq = seq, "dedup window: a batch that does not read is skipped: {err}");
                            rebuild_unread += 1;
                            None
                        }
                        r => r?,
                    };
                    if let Some(r) = r {
                        let b = Batch::parse(r.payload)?;
                        // (by this start's secret: the window is this node's alone)
                        let ds: Vec<u64> = digests(&b).into_iter().map(|(_, h)| h).collect();
                        // (no ids, no index: as `begin_local`, or every stream would have one)
                        if ds.is_empty() {
                            continue;
                        }
                        // (a deleted log's records are in the log until their segments go)
                        let s = &b.id.log.stream;
                        let floor = *floors.entry(s.clone()).or_insert_with(|| store.floor(s));
                        // (nor one past a gap its writer's newer epoch left: never read)
                        if b.id.log.epoch < floor || store.stranded(&b.id) {
                            continue;
                        }
                        d.record(&b.id.log.stream, &ds, now_s());
                    }
                }
            }
        }
        rec.done();
        drop(reporting);
        tracing::info!(node = cfg.id, batches = n, "recovered log");
        let cfg_id = cfg.id;
        let gate = crate::gate::Gate::new(cfg.disk_reserve(), cfg.memory_reserve());
        gate.look(
            volume(&cfg.data_dir).map(|v| v.0),
            crate::gate::available_memory(),
        );
        gate.warn_unknown(cfg.id, &cfg.data_dir);
        // a class's streams the replay loaded, trimmed before this start's checkpoint covers
        // them: a later start replays nothing of them, and a pass trims only the class's
        // streams in RAM, so one over its retention would stay so on disk until read or written
        if classes {
            let now = crate::store::now_ms();
            for name in store.streams_in_ram() {
                if let Some((_, s)) = cfg.stream(&name) {
                    trim(&store, &name, s, now);
                }
            }
        }
        // this boot, on disk before any peer follows it
        let incarnation = rand::random::<u64>().max(1);
        store.boot(incarnation, wal.reader.next_lsn());
        let p = store.begin_checkpoint();
        let synced = wal.sync().await.map(|_| ());
        store.end_checkpoint(p, synced)?;
        store.set_failpoint(cfg.storage_failpoints.fail_at); // tests: faults past the open
        let copy_credit = copy_credit_most(&cfg);
        let owned = Arc::new(crate::owned::Copies::open(store.db(), &cfg.data_dir)?);
        // (every owned stream's mark as its record has it: a feed, of every stream too, knows
        // each from the start, whether its owner speaks again or not)
        let copies = owned.all()?;
        // (a streams database rebuilt from the log, with owner logs in it and no copy: the
        // owners' fences were in the one removed or lost, streams.redb 11 on)
        if rebuilt && copies.is_empty() {
            let owner = store
                .frontiers(None)
                .into_iter()
                .find(|f| f.log.writer == OWNER);
            if let Some(f) = owner {
                bail!(
                    "{}: rebuilt from the log, which holds batches of owned stream {:?}: the \
                     owners' fences were in the streams database this rebuild replaced; restore \
                     it, or replace the node empty (the design notes)",
                    cfg.data_dir.join("streams.redb").display(),
                    f.log.stream
                );
            }
        }
        // (and each one's checkpoint, which its retention keeps: F1-4)
        for (s, c) in &copies {
            store.keep(s, c.ckpt);
        }
        // (and what each took as gone, which the store's view holds again: what it lacks there
        // is retention's, and a reader goes past it, as before a crash)
        let gone: Vec<(String, crate::owned::Copy)> =
            (copies.iter()).filter(|c| c.1.gone > 0).cloned().collect();
        let committed = (copies.into_iter())
            .map(|(s, c)| (s, (c.log, c.acked)))
            .collect();
        let node = Arc::new(LocalNode {
            uploader,
            #[cfg(feature = "export")]
            exporter,
            traffic: std::iter::once(None)
                .chain(cfg.tokens.iter().map(|t| Some(t).zip(t.append_bytes_per_s)))
                .map(|rate| Traffic {
                    limit: rate.map(|(t, r)| (r, rate_key(&t.token))),
                    ..Default::default()
                })
                .collect(),
            started: crate::clock::now(),
            trimmed: Default::default(),
            deletes: AtomicU64::new(0),
            admitted: [(); 2].map(|()| Meter::new(cfg.inflight_bytes)),
            cfg,
            store,
            wal,
            early_seals: AtomicUsize::new(EARLY_SEALS),
            crowded: AtomicBool::new(false),
            listeners: Default::default(),
            stopped: Default::default(),
            draining: Default::default(),
            inflight: Semaphore::new(16_384),
            admin: Arc::new(Semaphore::new(ADMIN_READS)),

            dedup: parking_lot::Mutex::new(dedup),
            dedup_dropped: AtomicU64::new(0),
            gaps: Default::default(),
            compact: parking_lot::Mutex::new(compact),
            pos_log: LogId {
                stream: POSITIONS.into(),
                writer: format!("node-{cfg_id}"),
                epoch: crate::clock::since_epoch().as_nanos() as u64,
            },
            pos_seq: AtomicU64::new(0),
            pos_time: AtomicU64::new(0),
            floor_log: LogId {
                stream: FLOORS.into(),
                writer: format!("node-{cfg_id}"),
                epoch: now_ns(),
            },
            floor_seq: AtomicU64::new(0),
            clean: Default::default(),
            pass: Default::default(),
            copied_bytes: AtomicU64::new(0),
            dedup_rebuild_unread: rebuild_unread,
            rewritten_bytes: AtomicU64::new(0),
            copy_credit: parking_lot::Mutex::new((0, 0, copy_credit)),
            copied_batches: AtomicU64::new(0),
            forced: Default::default(),
            vacate_errors: AtomicU64::new(0),
            vacate_failed: AtomicU64::new(0),
            checkpoints: AtomicU64::new(0),
            feed_idles: AtomicU64::new(0),
            doom_pass: AtomicU64::new(DOOM_PASS_BYTES),
            free_seen: AtomicU64::new(u64::MAX),
            looking: Default::default(),
            gate,
            rewrite_waits: AtomicU64::new(0),
            incarnation,
            classes,
            append_seconds: std::array::from_fn(|_| Histogram::new(SECONDS)),
            per_stream: Default::default(),
            requests: Default::default(),
            replicate_frames: AtomicU64::new(0),
            append_frames: AtomicU64::new(0),
            connections: Default::default(),
            retention_seconds: Histogram::new(SECONDS),
            ext: Default::default(),
            cluster,
            owned,
            held: Default::default(),
            committed: parking_lot::Mutex::new(committed),
            contested: Default::default(),
            hidden: AtomicUsize::new(0),
            owners: Default::default(),
        });
        for (s, c) in &gone {
            node.gone_below(s, c, c.gone);
        }
        Ok(node)
    }
}
