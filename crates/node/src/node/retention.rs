//! Retention: stream classes, trims, vacated segments, checkpoints and the copy-forward of kept batches.

use super::*;

impl LocalNode {
    /// What the stream is kept by: its own entry or its class in the config, else its
    /// tenant's class in the control plane (`control::Class`, under the key `<tenant>/*`).
    pub fn class(&self, stream: &str) -> Option<(String, StreamConfig)> {
        let (key, c) = self.classed(stream)?;
        Some((key.label(stream)?, c))
    }

    /// `classed` of this node's config and its tenants' classes.
    pub(super) fn classed(&self, stream: &str) -> Option<(ClassKey<'_>, StreamConfig)> {
        classed(&self.cfg, stream, || self.ext()?.class(stream))
    }

    /// Drops the readers' positions that are older than their stream's age limit: everything
    /// at or before such a position has expired, so a reader that comes back with it reads
    /// what one without a position reads. One per group and stream would otherwise stay for
    /// good. (A restart may replay an expired one from the log; the next pass drops it again.
    /// A position of unknown age, time 0, stays.)
    pub fn expire_positions(&self, now_ms: u64) {
        if let Some(m) = self.compact.lock().get_mut(POSITIONS) {
            m.retain(|key, ((time_us, ..), ..)| {
                let stream = std::str::from_utf8(key)
                    .ok()
                    .and_then(|k| k.split_once('\0'));
                let age = stream.and_then(|(_, s)| self.class(s)?.1.retention_ms);
                *time_us == 0 || age.is_none_or(|a| now_ms.saturating_sub(*time_us / 1000) <= a)
            });
        }
    }

    /// The client token's counters (none for a peer: its requests are the cluster's own).
    pub fn traffic(&self, ident: Ident) -> Option<&Traffic> {
        match ident {
            Ident::Client => self.traffic.first(),
            Ident::Scoped(i) => self.traffic.get(i + 1),
            Ident::Peer(..) | Ident::Key(_) => None,
        }
    }

    /// The streams with batches in the sealed segment that have a retention from a class, each
    /// trimmed to it: the cleaner asks the segment, not every stream of every class.
    /// Limitation: decodes every record's key; a segment's key table would name each log once
    async fn class_streams(
        &self,
        seg: &icecore_storage::Sealed,
        now: u64,
        relief: &mut usize,
    ) -> Result<Vec<String>> {
        if !self.classes {
            return Ok(vec![]);
        }
        // (what the index gave before an error: what is not read goes with the segment, as
        // before copying)
        let (names, err) = self.streams_read(seg);
        if let Some(e) = err {
            tracing::error!("{e}");
        }
        let names: Vec<String> = names.into_iter().filter(|s| self.retains(s)).collect();
        for some in names.chunks(256) {
            for name in some {
                self.expire(name, now);
            }
            self.relieve_in_pass(relief).await?;
        }
        Ok(names)
    }

    /// `Store::absorb` on a blocking thread: it waits for the last sealed segment's index and
    /// lets appends take the store's lock between its slices, and on the runtime's own thread
    /// it held those appends instead (`a_retention_pass_absorbing_a_segment_holds_no_worker`).
    pub(super) async fn absorb(&self) -> Result<()> {
        let store = self.store.clone();
        blocking(move || store.absorb()).await
    }

    /// `Store::vacate` on a blocking thread: its index reads (at 50,000 streams 0.3 to 0.9 s a
    /// pass) hold that, not the runtime's thread, which serves requests
    /// (`the_cap_s_vacate_and_trim_hold_no_worker`).
    /// The streams out of RAM it wakes go a few hundred at a time, RAM relieved between
    /// (`relieve_in_pass`): the cleaner's copies make every stream of a class one.
    pub(super) async fn vacate(&self, bases: Vec<u64>) -> Result<icecore_storage::Result<()>> {
        let (store, b) = (self.store.clone(), bases.clone());
        let asleep = blocking(move || store.vacate_ram(&b)).await?;
        let mut relief = 0;
        for some in asleep.chunks(256) {
            let (store, b, some) = (self.store.clone(), bases.clone(), some.to_vec());
            if let Err(e) = blocking(move || store.vacate_asleep(&b, &some)).await? {
                return Ok(Err(e));
            }
            self.relieve_in_pass(&mut relief).await?;
        }
        Ok(Ok(()))
    }

    /// `Store::trim` on a blocking thread, as `vacate`: its sweep of the streams holds the
    /// store's lock, and whoever waits for that (an append) waits, not the whole runtime.
    pub(super) async fn trim(&self, floor: u64) -> Result<()> {
        let store = self.store.clone();
        blocking(move || store.trim(floor)).await
    }

    /// Writes the store's checkpoint once the log has synced what it covers, on blocking
    /// threads: its commit's fsyncs under a loaded disk hold that, not a worker that answers
    /// requests (`a_checkpoint_stalled_on_its_disk_holds_no_worker`).
    pub async fn checkpoint(&self) -> Result<()> {
        self.checkpoints.fetch_add(1, Ordering::Relaxed);
        // (its summaries are taken under the store's lock: on a blocking thread too, so the
        // runtime goes on while it holds it, `a_checkpoint_waiting_for_the_store_s_lock_holds_no_worker`)
        let store = self.store.clone();
        let p = blocking(move || store.begin_checkpoint()).await?;
        let synced = match self.store.unchanged(&p) {
            true => Ok(()),
            false => self.wal.sync().await.map(|_| ()),
        };
        let (store, hold) = (
            self.store.clone(),
            self.cfg.storage_failpoints.hold_checkpoint.clone(),
        );
        blocking(move || {
            let _held = hold.as_ref().map(|h| h.lock());
            store.end_checkpoint(p, synced)
        })
        .await?
    }

    /// The node's bounds: drops the oldest segments, after the cleaner copies forward what
    /// streams with a retention of their own still retain in them. And the deletion bound:
    /// the segments up to the last that holds bytes of a stream deleted half
    /// `delete_within_ms` ago go too, everything they still retain copied forward first
    /// (the Followed model in crates/models/src/deletes.rs, Rewrite). Returns whether it checkpointed (before a drop).
    pub(super) async fn retain_segments(&self, now: u64) -> Result<bool> {
        self.rewrite_waits.store(0, Ordering::Relaxed);
        // (all that is doomed, once the oldest of it is due: one rewrite for every delete
        // made since the last, at most one every half bound)
        let due = (self.store.oldest_doomed())
            .is_some_and(|t| t <= now.saturating_sub(self.cfg.delete_within_ms / 2));
        let doomed = match due {
            true => self.follow_deletes().await?,
            false => None,
        };
        if self.cfg.retention_bytes.is_none() && self.cfg.retention_ms.is_none() && doomed.is_none()
        {
            return Ok(false);
        }
        let (segs, want, total) = self
            .wal
            .retirable(self.cfg.retention_bytes, self.cfg.retention_ms);
        // the segments the bounds drop; past them, those a delete dooms
        let mut doomed = doomed.map_or(0, |hi| segs.iter().take_while(|s| s.base <= hi).count());
        // absorbed ones only: a segment with a batch not marked durable yet waits for a pass
        let absorbed = self.store.absorbed_end();
        let n = segs.iter().take_while(|s| s.end <= absorbed).count();
        // the later ones' bytes take no room from the copies, or a segment waiting a pass would
        // force a cut of what streams retain; the log can be over the cap by them for that pass
        let waiting: u64 = segs[n..].iter().map(|s| s.bytes).sum();
        let segs = &segs[..n];
        // the node's age limit is a ceiling: nothing older than it is copied
        let min_time = self.cfg.retention_ms.map_or(0, |a| now.saturating_sub(a));
        let cap = self.cfg.retention_bytes.unwrap_or(u64::MAX);
        let limit = self.copy_limit();
        // the segments the bounds drop, and as many more as the copies of what streams retain in
        // them need room for
        let (mut n, mut left, mut keep) = (0, total - waiting, HashMap::<String, Vec<Kept>>::new());
        let mut relief = 0;
        let mut cost = 0;
        let own: Vec<&str> = (self.cfg.streams.keys())
            .filter(|s| self.retains(s))
            .map(|s| s.as_str())
            .collect();
        // (the node copies no more than its rule leaves: what is past it is cut, not copied,
        // and takes no room)
        let room = self.copy_room();
        // (what a delete dooms is copied whole, past the cap's rule: none of it is the cap's
        // to drop)
        let (mut whole, mut whole_cost) = (HashMap::<String, Vec<Kept>>::new(), 0);
        while let Some(s) = segs.get(n)
            && (n < want.max(doomed) || !fits(cost.min(room), limit, cap.saturating_sub(left)))
        {
            // (a pass's worth, then the next pass goes on)
            if (want..doomed).contains(&n) && n > want && whole_cost >= self.doom_pass_bytes() {
                doomed = n;
                continue;
            }
            // each once: a stream named in the config may also be under a class
            let of_classes = self.class_streams(s, now, &mut relief).await?;
            if (want..doomed).contains(&n) {
                // (a read that fails: nothing from here is dropped this pass; Abort)
                match self.whole(s, min_time, &mut relief).await? {
                    Ok(v) => {
                        whole_cost += v.values().flatten().map(|k| k.cost).sum::<u64>();
                        for (stream, v) in v {
                            whole.entry(stream).or_default().extend(v);
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            "deletes: the rewrite stops at the segment at {}: {e}; it goes on \
                             at the next pass",
                            s.base
                        );
                        doomed = n;
                        continue;
                    }
                }
            } else {
                let own: std::collections::BTreeSet<&str> = (own.iter().copied())
                    .chain(of_classes.iter().map(|s| s.as_str()))
                    .collect();
                let own: Vec<&str> = own.into_iter().collect();
                // a few hundred streams at a time: `retained` reads their index runs on a
                // blocking thread so Tokio workers keep serving appends
                for some in own.chunks(256) {
                    let (store, base, some) = (
                        self.store.clone(),
                        s.base,
                        some.iter().map(|&s| s.to_string()).collect::<Vec<_>>(),
                    );
                    let got = blocking(move || {
                        let refs: Vec<&str> = some.iter().map(String::as_str).collect();
                        store.retained(&[base], &refs, min_time)
                    })
                    .await?;
                    for (stream, v) in got {
                        cost += v.iter().map(|k| k.cost).sum::<u64>();
                        keep.entry(stream).or_default().extend(v);
                    }
                    self.relieve_in_pass(&mut relief).await?;
                }
            }
            left -= s.bytes;
            n += 1;
        }
        // (the copies need room until the segments are dropped: with less than twice what
        // they take free on the volume, the rewrite waits, said in the log and in
        // `icecore_deleted_oldest_seconds`, rather than fill the disk)
        if whole_cost > 0 && self.free_bytes().is_some_and(|free| free < 2 * whole_cost) {
            self.rewrite_waits.store(whole_cost, Ordering::Relaxed);
            tracing::warn!(
                "deletes: the rewrite would copy {whole_cost} bytes, and the volume has less \
                 than twice that free; it waits for a pass with room"
            );
            n = n.min(want);
            whole.clear();
            let from = segs.get(n).map_or(u64::MAX, |s| s.base);
            keep.values_mut()
                .for_each(|v| v.retain(|k| kept_below(k, from)));
        }
        let Some(end) = segs[..n].last().map(|s| s.end) else {
            return Ok(false);
        };
        let bases: Vec<u64> = segs[..n].iter().map(|s| s.base).collect();
        let budget = cap.saturating_sub(left).min(room);
        self.fit(&mut keep, budget, &bases, min_time);
        // (what a delete dooms first: a record of it that does not read back stops the pass
        // before anything is dropped)
        if !self.copy_forward(whole, true).await? {
            return Ok(false);
        }
        self.copy_forward(keep, false).await?;
        // a summary that does not read: nothing is dropped this pass, and the next does it all
        // again; a summary that never reads again (damage) holds the cap only so long, as the
        // disk would fill: then the cap drops all the same, as before `vacate` read summaries
        if let Err(e) = self.vacate(bases.clone()).await? {
            self.vacate_errors.fetch_add(1, Ordering::Relaxed);
            let n = self.vacate_failed.fetch_add(1, Ordering::Relaxed) + 1;
            if n < VACATE_TRIES {
                tracing::warn!("retention: vacating the segments to drop: {e}; they wait a pass");
                return Ok(false);
            }
            tracing::error!(
                "retention: vacating the segments to drop failed {n} passes in a row: {e}; the \
                 cap drops them all the same"
            );
        }
        self.vacate_failed.store(0, Ordering::Relaxed);
        // before the drop: what streams forgot stays forgotten across a restart (copies of it
        // outlive the segments about to be dropped), and the checkpoint then covers the log past
        // them, so a restart never needs what they held
        self.checkpoint().await?;
        // (nor drops a segment, fenced while the pass ran)
        if self.is_fatal() {
            return Ok(false);
        }
        // (what a delete dooms leaves the disk: no file of it is kept as a spare, whichever
        // rule drops it; RemoveDoomed)
        let removing = self
            .store
            .doomed_to(u64::MAX)
            .is_some_and(|hi| bases[0] <= hi);
        let floor = match removing {
            true => self.wal.drop_removing(end).await?,
            false => self.wal.drop_until(end).await?,
        };
        self.trim(floor).await?;
        Ok(true)
    }

    /// What the rewrite for a delete copies a pass, at most.
    fn doom_pass_bytes(&self) -> u64 {
        self.doom_pass.load(Ordering::Relaxed)
    }

    /// The write gate looks again: the volume's free bytes, read under `looking` right before
    /// they are stored, and the memory available (`memory`, read before: it is the slow part).
    pub fn look(&self, memory: Option<u64>) {
        let _one = self.looking.lock();
        self.gate.look(self.free_bytes(), memory);
    }

    /// The free bytes of the data directory's volume (None: not known).
    fn free_bytes(&self) -> Option<u64> {
        match self.free_seen.load(Ordering::Relaxed) {
            u64::MAX => volume(&self.cfg.data_dir).map(|(free, _)| free),
            seen => Some(seen),
        }
    }

    /// The deletion bound's part of a pass, once what is doomed is due: the spares and the
    /// active segment's tail scrubbed (they may hold what dropped segments held), and the
    /// active segment sealed if it holds doomed bytes, in one job of the WAL (`Wal::scrub`:
    /// the pool keeps its spares, so no roll waits). Returns how far the log is to be
    /// rewritten this pass: nothing while the active segment still holds doomed bytes (no
    /// spare was ready: the next pass seals it; Seal).
    async fn follow_deletes(&self) -> Result<Option<u64>> {
        let (seen, hi) = (self.store.residue(), self.store.doomed_to(u64::MAX));
        let in_active = |hi: u64| self.wal.reader.sealed().last().is_none_or(|s| s.1 <= hi);
        let seal = hi.is_some_and(in_active);
        // (a scrub that fails keeps the residue, said by the gauge, and the next pass tries
        // again; the node's own bounds go on meanwhile, or its disk would fill)
        if let Err(e) = self.wal.scrub(seal).await {
            tracing::warn!(
                "deletes: scrubbing the spares and the active segment's tail: {e}; the next \
                 pass tries again"
            );
            return Ok(None);
        }
        self.absorb().await?;
        self.store.scrubbed(seen);
        Ok(hi.filter(|&hi| !in_active(hi)))
    }

    /// What every stream retains in the segment, for a rewrite a delete dooms: all of it is
    /// within retention, so a stream its index names that does not read, or a run that does
    /// not, is an error (the Followed model, Abort), never a batch left to go with the segment.
    async fn whole(
        &self,
        seg: &icecore_storage::Sealed,
        min_time: u64,
        relief: &mut usize,
    ) -> Result<std::result::Result<HashMap<String, Vec<Kept>>, String>> {
        let names = match self.streams_in(seg) {
            Ok(names) => names.into_iter().collect::<Vec<_>>(),
            Err(e) => return Ok(Err(e)),
        };
        let mut out = HashMap::<String, Vec<Kept>>::new();
        for some in names.chunks(256) {
            let some: Vec<&str> = some.iter().map(|s| s.as_str()).collect();
            match self.store.retained_whole(&[seg.base], &some, min_time) {
                Ok(v) => out.extend(v),
                Err(e) => return Ok(Err(format!("{e}"))),
            }
            self.relieve_in_pass(relief).await?;
        }
        Ok(Ok(out))
    }

    /// The streams the segment's index names, and the error of an index that does not read
    /// (what is past it is not read). The
    /// cap's caller takes what was read (what is not copied goes with the segment, as before
    /// copying), a rewrite for a delete stops (`streams_in`). LSNs are dense: each chunk is the
    /// next 64k (the last may run into the next segment, whose streams are then trimmed a pass
    /// early).
    fn streams_read(
        &self,
        seg: &icecore_storage::Sealed,
    ) -> (std::collections::BTreeSet<String>, Option<String>) {
        let (mut names, mut err) = (std::collections::BTreeSet::new(), None);
        for from in (seg.base..seg.end).step_by(1 << 16) {
            let es = match self.wal.reader.entries(from, 1 << 16) {
                Ok(es) => es,
                Err(e) => {
                    err = Some(format!("reading the index of segment at {}: {e}", seg.base));
                    break;
                }
            };
            // (a key that does not decode is no record of a batch: the store indexes only
            // batches' records, and a segment it has not absorbed is not rewritten)
            let streams = es
                .iter()
                .filter_map(|e| decode_record_key(&e.meta.key).ok());
            names.extend(streams.map(|(l, _)| l.stream));
        }
        (names, err)
    }

    /// The streams the segment's index names, all of them (`streams_read`) or an error.
    fn streams_in(
        &self,
        seg: &icecore_storage::Sealed,
    ) -> std::result::Result<std::collections::BTreeSet<String>, String> {
        match self.streams_read(seg) {
            (names, None) => Ok(names),
            (_, Some(e)) => Err(e),
        }
    }

    /// The stream has a retention of its own, kept through the node cap (a compacted stream
    /// keeps its newest values in its snapshot instead).
    pub(super) fn retains(&self, stream: &str) -> bool {
        self.class(stream).is_some_and(|(_, c)| {
            !c.compacted && (c.retention_bytes.is_some() || c.retention_ms.is_some())
        })
    }

    /// How many bytes the node may copy forward now (the CopyBound model in crates/models/src/store.rs, the rule
    /// `"taken"`): a credit that each byte taken in adds `copy_ratio` to, each byte copied
    /// takes one from, and that is never more than the node's cap (`copy_ratio` unset: 1).
    /// Copies come round and are copied again, so with no bound a stream that may retain
    /// most of the cap has the node rewrite its log many times over; with it the node
    /// copies, over any stretch, no more than `copy_ratio` times what it took in and a cap's
    /// worth, and `fit` cuts what streams retain past that. A node starts with the whole
    /// credit (`Seeded`): what it had before is not kept, and one that started with less
    /// would cut a stream that fits when the cap reaches a run of it just after a restart. A
    /// delete's rewrite spends none of it (`Rewrite`): its copies are bounded by the
    /// deletes, and a large one would otherwise have the next passes cut streams that fit.
    /// A ratio past any stretch's copies (1e18 or more) is no bound, not a cap's worth.
    pub(super) fn copy_room(&self) -> u64 {
        let ratio = self.cfg.copy_ratio();
        if unbounded(ratio) {
            return u64::MAX;
        }
        let copied = self.copied_bytes.load(Ordering::Relaxed);
        let taken = (self.wal.stats.bytes.load(Ordering::Relaxed)).saturating_sub(copied);
        let copied = copied.saturating_sub(self.rewritten_bytes.load(Ordering::Relaxed));
        let mut at = self.copy_credit.lock();
        let (taken0, copied0, credit) = *at;
        let spent = copied.saturating_sub(copied0) as f64;
        let earned = ratio * taken.saturating_sub(taken0) as f64;
        let credit = ((credit - spent).max(0.0) + earned).min(copy_credit_most(&self.cfg));
        *at = (taken, copied, credit);
        credit as u64
    }

    pub(super) fn copy_limit(&self) -> u64 {
        copy_limit_for(&self.cfg)
    }

    /// The node cap wins over what streams retain: while copying `keep` would take the log past
    /// `budget` bytes, cuts the oldest batches of the stream furthest over its share of the cap.
    /// Every stream with a retention of its own has an equal share, so that is the one
    /// retaining the most bytes; cut it down to the next one, then both, and so on. Counts them.
    /// Limitation: each round asks every stream still kept for its bytes and cuts one down to the
    /// next, so it is quadratic in the streams being cut. Fine for the handful a config names;
    /// with a class's streams by the thousand, size the cap above what they retain (a
    /// per-class byte quota would keep them from reaching it: the design notes).
    /// An extents stream is cut only where an arena starts (`trim_arenas`), so it may stay
    /// over: then the others are cut, and what is left is copied all the same.
    pub(super) fn fit(
        &self,
        keep: &mut HashMap<String, Vec<Kept>>,
        budget: u64,
        bases: &[u64],
        min: u64,
    ) {
        // (an extents class's: `cut_arenas`)
        #[cfg(not(feature = "agents"))]
        let _ = (bases, min);
        let limit = self.copy_limit();
        let mut cost: u64 = keep.values().flatten().map(|k| k.cost).sum();
        // (extents streams that cannot be cut short of an arena's start this pass)
        let mut whole = std::collections::HashSet::new();
        while !fits(cost, limit, budget) {
            // (never a tier class's: what it keeps is not in the store yet, and the cap
            // does not drop it; the log is over its cap until the store takes it)
            let mut most: Vec<(u64, String)> = keep
                .iter()
                .filter(|(s, v)| !v.is_empty() && !self.tier_class(s) && !whole.contains(*s))
                .map(|(s, _)| (self.store.stream_bytes(s), s.clone()))
                .collect();
            most.sort_unstable_by(|a, b| b.cmp(a));
            let next = most.get(1).map_or(0, |x| x.0);
            // cost counts only what `keep` holds, so while it does not fit something is kept
            if most.is_empty() {
                tracing::error!(
                    "retention: over the cap by what pack classes have yet to pack, by \
                     extents arenas that are not cut short of their start, or by owned \
                     streams' checkpoints and what follows them"
                );
                break;
            }
            let (_, stream) = most.swap_remove(0);
            #[cfg(feature = "agents")]
            let arenas = (self.class(&stream).is_some_and(|(_, c)| c.extents)).then(|| {
                self.cut_arenas(keep, &stream, &mut cost, limit, budget, next, bases, min)
            });
            #[cfg(not(feature = "agents"))]
            let arenas = None;
            let cut = if let Some(cut) = arenas {
                if cut == 0 {
                    whole.insert(stream);
                    continue;
                }
                cut
            } else {
                let mut kept: HashMap<u64, Kept> =
                    keep[&stream].iter().map(|k| (k.lsn, *k)).collect();
                let cut = self.store.cut(&stream, |bytes, lsn| {
                    if fits(cost, limit, budget) || bytes < next {
                        return false;
                    }
                    if let Some(k) = kept.remove(&lsn) {
                        cost -= k.cost;
                    }
                    true
                });
                keep.insert(stream.clone(), kept.into_values().collect());
                // an owned stream's checkpoint, and what follows it, stay (`Store::cut`, model
                // rule `keep_checkpoint`): the cut goes on to the other streams
                if cut == 0 && self.store.kept(&stream).is_some() {
                    tracing::warn!(
                        "retention: owned stream {stream} is cut no further than its \
                         checkpoint: the cap is met from other streams, or not at all"
                    );
                    whole.insert(stream);
                    continue;
                }
                if cut == 0 {
                    tracing::error!("retention: stream {stream} could not be cut");
                    break;
                }
                cut
            };
            // by the class's key: a class is one series, however many streams it has
            let key = self.class(&stream).map_or(stream, |(k, _)| k);
            let mut forced = self.forced.lock();
            let n = forced.entry(key.clone()).or_default();
            // (once a key: what a class or a stream kept by age retains is not known at the
            // start, so `retained_share_warning` cannot say it)
            if *n == 0 {
                tracing::warn!(
                    "retention: the node cut stream {key} short of its retention: it retains \
                     more than the cap (retention_bytes) and the copies it allows (copy_ratio) \
                     hold; icecore_retention_forced_total counts the cuts \
                     (the design notes)"
                );
            }
            *n += cut as u64;
        }
    }

    /// Logs the kept batches again, oldest first, in groups of at most `copy_limit` bytes, each
    /// its own write to the log (appends go on between them) and each taking its batches'
    /// place in the store once written.
    /// With `whole` (a rewrite a delete dooms) a record that does not read stops the copy
    /// (false): nothing of the pass is dropped (the Followed model, Abort).
    pub async fn copy_forward(
        &self,
        keep: HashMap<String, Vec<Kept>>,
        whole: bool,
    ) -> Result<bool> {
        let mut all: Vec<Kept> = keep.into_values().flatten().collect();
        all.sort_unstable_by_key(|k| (k.time, k.lsn));
        let mut relief = 0;
        for lsns in groups(&all, self.copy_limit()) {
            let _g = self.clean.lock().await;
            // a record that does not read back goes with its segment, as before copying: failing
            // the pass would fail every later one at it, and the cap would drop nothing again
            let (reader, store) = (self.wal.reader.clone(), self.store.clone());
            let (recs, unread) = blocking(move || {
                let mut unread = false;
                let recs: Vec<_> = lsns
                    .iter()
                    .filter_map(|&l| match reader.read(l) {
                        Ok(Some(r)) => Some(r),
                        r => {
                            let e = r.err();
                            tracing::error!("retention: lsn {l} to copy does not read: {e:?}");
                            unread = true;
                            None
                        }
                    })
                    // a replacement may have superseded it since it was picked (the lock keeps
                    // replacements out from here to `moved`)
                    .filter(|r| store.retains(r.lsn, &r.meta))
                    .collect();
                (recs, unread)
            })
            .await?;
            if whole && unread {
                return Ok(false);
            }
            if !recs.is_empty() {
                let first = self
                    .wal
                    .copy(
                        recs.iter()
                            .map(|r| (r.meta.clone(), r.payload.clone()))
                            .collect(),
                    )
                    .await?;
                let bytes: usize = recs
                    .iter()
                    .map(|r| icecore_storage::record::encoded_len(r.meta.key.len(), r.payload.len()))
                    .sum();
                let count = recs.len() as u64;
                let store = self.store.clone();
                blocking(move || {
                    store.moved(
                        recs.iter()
                            .zip(first..)
                            .map(|(r, lsn)| (r.lsn, lsn, &r.meta, r.payload.len() as u32)),
                    );
                })
                .await?;
                if whole {
                    self.rewritten_bytes
                        .fetch_add(bytes as u64, Ordering::Relaxed);
                }
                self.copied_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
                self.copied_batches.fetch_add(count, Ordering::Relaxed);
            }
            self.relieve_in_pass(&mut relief).await?;
        }
        Ok(true)
    }
}
