//! Replication: a replica taken from a peer, the append's fan-out to its peers beside the
//! local write (`begin_local`/`finish_local`), and the batches still below target.

use super::*;

impl Node {
    /// `fenced` false: a hand-off's copy, taken as repair takes one (the
    /// CursorBound model, Repair). `from`: the peer that sent it and its incarnation.
    /// `accept`: when its origin accepted it, which it is logged with (None: a peer of a
    /// version before it, accepted now, here).
    pub(super) async fn replicate(
        &self,
        bytes: Bytes,
        fenced: bool,
        from: (u32, u64),
        accept: Option<u64>,
    ) -> Ack {
        let crc = batch_ident(&bytes);
        let mut ack = Ack {
            status: AckStatus::Rejected,
            copies: 0,
            nodes: 0,
            crc: ack_crc(crc),
        };
        let Some(mut batch) = Batch::parse(bytes)
            .ok()
            .filter(|b| !self.local.too_large(b))
        else {
            return ack;
        };
        batch.accept_ms = accept;
        // (the Placement model in crates/models/src/mesh_b.rs, Confine: the peer's list of nodes is not this node's)
        if !self.holds(&batch.id.log.stream) {
            ack.status = AckStatus::Unknown;
            return ack;
        }
        ack.crc = ack_crc(batch.ident()); // the origin compares identities, not the rewritten bytes' CRC
        #[cfg(feature = "agents")]
        if self.local.orphan(&batch) {
            tracing::debug!(
                "replica of {:?}: its arena's start is trimmed here",
                batch.id
            );
            ack.status = AckStatus::Conflict;
            return ack;
        }
        // the write gate (crates/models/src/gate.rs): a fresh replicate is a new write here
        // (`gate_fresh`), refused as a client's append, unless it is one this node holds (a
        // duplicate writes nothing: the model's `Written`); a hand-off's copy is taken as
        // repair's is, waiting if it would leave the floor (`repair_floor`). Either refusal is
        // no copy (`short_is_unknown`): its sender tries again
        let len = batch.bytes.len() as u64;
        let _admitted = match fenced {
            true if self.local.store.has(&batch.id, batch.ident()) => None,
            true => match self.local.gate.admit(len) {
                Ok(a) => Some(a),
                Err(_) => {
                    ack.status = AckStatus::Unknown;
                    return ack;
                }
            },
            false => match self.local.gate.repair(len) {
                Some(a) => Some(a),
                None => {
                    ack.status = AckStatus::Unknown;
                    return ack;
                }
            },
        };
        // (before it is stored: then its epoch is its writer's newest here). Limitation: taken
        // once an epoch, so a copy this node then fails to store leaves them held, the window
        // long; release on a later copy too if replicas failing a store turn out common
        let dedup = self.local.dedup.lock().is_some();
        let gaps = match dedup {
            true => self.local.store.stranded_by(&batch.id.log),
            false => vec![],
        };
        let stored = self.local.store_local(&batch, fenced).await;
        // the origin decided; record the ids it kept, so this node dedups too after a failover,
        // once this node holds them: ids of a batch it refused would drop a later batch's events
        // as duplicates of events it never stored (the Replication model in crates/models/src/mesh_a.rs, `Refuse`)
        if let (Ok(Local::Stored | Local::Duplicate), Some(d)) =
            (&stored, self.local.dedup.lock().as_mut())
        {
            // as the origin released the ids its writer's older epochs left past their gaps
            self.local.release_stranded(d, &batch.id.log.stream, gaps);
            let ds: Vec<u64> = digests(&batch).into_iter().map(|(_, h)| h).collect();
            d.record(&batch.id.log.stream, &ds, now_s());
        }
        match stored {
            Ok(Local::Stored) => {
                self.local.count(&batch.id.log.stream, |c| {
                    c.replicated_events += batch.kept();
                    c.replicated_bytes += batch.bytes.len() as u64;
                });
                ack.status = AckStatus::Ok
            }
            Ok(Local::Duplicate) => ack.status = AckStatus::Duplicate,
            Ok(Local::Conflict(e) | Local::Expired(e)) => {
                tracing::warn!("replica conflict: {e}");
                // this node holds other bytes than a peer's: settled with its peers, not
                // hidden (`replica_learns`), unless it knows its own acknowledged
                if let Some(ours) = self.local.store.get(&batch.id)
                    && !self.known_acked(&ours.id, ours.ident())
                {
                    self.local.settle_due(&ours);
                }
                ack.status = AckStatus::Conflict;
                return ack;
            }
            // (refused, not a conflict: the origin has nothing to yield to a majority for)
            Ok(Local::Closed(e)) => {
                tracing::debug!("replica refused: {e}");
                return ack;
            }
            Err(e) => {
                tracing::warn!("replica store failed: {e}");
                ack.status = AckStatus::Unknown;
                return ack;
            }
        }
        // the peer holds what it sent, in the incarnation its link's hello said (`Node::append`
        // writes before it fans out; RepairSkip's `from_b`): its repair need not be told of it.
        // Not a hand-off's copy: its sender gives the stream up after.
        // Limitation: an origin's write that fails without fencing its log (an `Invalid` it did
        // not check first) leaves this record; spec/README.md, Not verified
        // (0: a peer before the hello said it, whose repair a record would not help)
        if fenced && from.1 != 0 {
            self.acked_by(from.0, from.1, &batch.id, batch.end_seq());
        }
        ack.copies = 1;
        ack.nodes = 1 << self.local.cfg.id;
        ack
    }

    /// `finish_local`, or the outcome the append had already (`early`: stored before it fanned
    /// out).
    async fn local_or(
        &self,
        batch: &Batch,
        submitted: Option<Queued>,
        early: Option<Local>,
    ) -> Result<Local> {
        match early {
            Some(l) => Ok(l),
            None => self.local.finish_local(batch, submitted).await,
        }
    }

    /// The identity a peer's records of what this node holds are of (`Node::acked_whole`):
    /// its incarnation, and the streams it has given up since (`hand_off`: RepairSkip's
    /// `release_renews`, a stream got back is repaired from its peers' start, and what they
    /// recorded before it was given up says nothing of it).
    pub(super) fn asker(&self) -> u64 {
        (self.local.incarnation).wrapping_add(self.gave_up.load(Ordering::Acquire))
    }

    /// What the peer last said it is (`asker`, in its inventory requests): the tag of a
    /// replicate sent to it now (`ack_carries_incarnation`: never newer than what took it).
    /// 0: not yet.
    pub(super) fn asker_of(&self, peer: u32) -> u64 {
        self.askers.lock().get(&peer).copied().unwrap_or(0)
    }

    /// `append_to`, and whether this node held the batch already (a retry).
    pub(super) async fn append_timed(
        self: &Arc<Self>,
        copies: u8,
        bytes: Bytes,
        targets: Vec<Arc<Peer>>,
    ) -> (Ack, bool) {
        let crc = batch_ident(&bytes);
        let reject = Ack {
            status: AckStatus::Rejected,
            copies: 0,
            nodes: 0,
            crc: ack_crc(crc),
        };
        let _permit = self.local.inflight.acquire().await; // (never closed)
        let Ok(mut batch) = Batch::parse(bytes) else {
            return (reject, false);
        };
        // (a node that started acknowledges nothing till it looked: Placement rule
        // `restart_looks`; Unknown, which the client sends again)
        if !self.look(false).await {
            let unknown = Ack {
                status: AckStatus::Unknown,
                ..reject
            };
            return (unknown, false);
        }
        // (accepted now: the time its every copy is logged with, here and on its peers)
        batch.accept_ms = Some(icecore_node::store::now_ms());
        // (the Placement model in crates/models/src/mesh_b.rs, Confine: a client's append reaches here through `serve`,
        // which passes it to one of the stream's nodes; this is a peer whose list of nodes
        // differs, or a caller in this process)
        if !self.holds(&batch.id.log.stream) {
            let unknown = Ack {
                status: AckStatus::Unknown,
                ..reject
            };
            return (unknown, false);
        }
        if copies == 0
            || copies as usize > targets.len() + 1
            || self.local.too_large(&batch)
            || self.local.logs_full(&batch)
            || self.local.compacted_full(&batch)
        {
            return (reject, false); // cannot possibly satisfy: no side effects yet
        }
        // a peer records a replicate as held here (RepairSkip's `send_held`): a batch whose
        // reserve was not new (a retry, a closed epoch, an index that did not read) is stored
        // here first, and one this node did not take is answered before any peer is sent it
        let begun = match self.local.begin_local(batch) {
            Ok((b, None)) => (self.local.store_local(&b, true).await).map(|l| (b, None, Some(l))),
            r => r.map(|(b, s)| (b, s, None)),
        };
        let (batch, submitted, early) = match begun {
            Ok((_, _, Some(Local::Closed(e)))) => {
                tracing::debug!("append refused: {e}");
                return (reject, false);
            }
            // other bytes under the identity here, or what the log forgot: refused to the
            // client (Conflict), so sent to no peer either. A peer that lacks the identity would
            // store the refused bytes, which repair (by frontiers) never replaces, and a reader
            // there reads them in place of the acknowledged ones (model rule `conflict_stops`,
            // `RefusedNotHeld`: mesh/MC_conflict_told; found by the Jepsen suite's `dedup`)
            Ok((_, _, Some(Local::Conflict(e) | Local::Expired(e)))) => {
                tracing::debug!("append refused: {e}");
                let conflict = Ack {
                    status: AckStatus::Conflict,
                    ..reject
                };
                return (conflict, false);
            }
            Ok(x) => x,
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                let ack = Ack {
                    status: AckStatus::Unknown,
                    ..reject
                };
                return (ack, false);
            }
        };
        // counted below target from before it is sent, until each peer confirms it: a peer's
        // copy that repair sees first (a reply lost to a timeout) is never missed
        if submitted.is_some() {
            self.track(&batch, targets.iter().map(|p| 1 << p.cfg.id).sum());
        }
        if targets.len() == 2 {
            let domain = self.members().domain.clone();
            let mut it = targets.into_iter();
            let (p0, p1) = (it.next().unwrap(), it.next().unwrap());
            let (b_me, b0, b1) = three_domain_bits(&domain, &p0.cfg.domain, &p1.cfg.domain);
            let (id, end) = (batch.id.clone(), batch.end_seq());
            let accept = batch.accept_ms.unwrap_or(0);
            let peer_fut = |p: Arc<Peer>, bytes: Bytes| {
                let (node, id) = (self.clone(), id.clone());
                Box::pin(async move {
                    let t = crate::clock::now();
                    let inc = node.asker_of(p.cfg.id);
                    let r = node.replicate_to(&p, &bytes, accept).await;
                    if r.as_ref().is_ok_and(|a| a.is_success()) {
                        p.replicate.observe_since(t);
                    }
                    if r.as_ref().is_ok_and(|a| a.confirms(crc, p.cfg.id)) {
                        node.acked_by(p.cfg.id, inc, &id, end);
                    }
                    r
                })
            };
            let mut r0_fut = peer_fut(p0.clone(), batch.bytes.clone());
            let mut r1_fut = peer_fut(p1.clone(), batch.bytes.clone());
            let (mut r0_done, mut r1_done) = (false, false);
            let mut fan = Fanout::new(self.local.cfg.id, copies, crc);
            fan.joint = self.joint(&batch.id.log.stream, copies);
            let (mut reply, mut tail): (Option<(Ack, bool)>, _) = (None, None);
            {
                let mut local_fut = std::pin::pin!(self.local_or(&batch, submitted, early));
                let mut local_done = false;
                while !local_done || !r0_done || !r1_done {
                    enum Ev {
                        L(Result<Local>),
                        R(u32, u8, Result<Ack>),
                    }
                    let ev = tokio::select! {
                        r = &mut local_fut, if !local_done => { local_done = true; Ev::L(r) }
                        r = &mut r0_fut, if !r0_done => { r0_done = true; Ev::R(p0.cfg.id, b0, r) }
                        r = &mut r1_fut, if !r1_done => { r1_done = true; Ev::R(p1.cfg.id, b1, r) }
                    };
                    let said = match ev {
                        Ev::L(r) => {
                            if matches!(r, Ok(Local::Stored)) {
                                self.local.count(&batch.id.log.stream, |c| {
                                    c.appended_events += batch.kept();
                                    c.appended_bytes += batch.bytes.len() as u64;
                                });
                            }
                            fan.on_local(r, b_me)
                        }
                        Ev::R(pid, dom, r) => {
                            if r.as_ref().is_ok_and(|a| a.confirms(crc, pid)) {
                                self.confirmed(&batch.id, 1 << pid);
                            }
                            fan.on_remote(pid, dom, r)
                        }
                    };
                    if let Some(a) = said {
                        reply.get_or_insert(a);
                    }
                    // (answered before its copies end only with room for what they hold)
                    if reply.is_some() && {
                        tail = tail.or_else(|| self.tail_room(batch.bytes.len()));
                        tail.is_some()
                    } {
                        break;
                    }
                }
            }
            let out = reply.unwrap_or_else(|| fan.finish_unknown());
            // (acknowledged: this node keeps and serves it whatever a peer holds, the model's
            // `ack_settles`; the review of an earlier change, M3)
            let acked = out.0.is_success();
            if acked {
                self.acked_here(&batch.id);
            }
            if fan.peer_conflict && !acked {
                self.local.contest(&batch);
            }
            if r0_done && r1_done && !fan.peer_conflict {
                self.confirmed(&batch.id, if fan.mine { 0 } else { u32::MAX });
            } else {
                let node = self.clone();
                tokio::spawn(async move {
                    let _tail = tail;
                    let (a0, a1) = tokio::join!(
                        async { if r0_done { None } else { Some(r0_fut.await) } },
                        async { if r1_done { None } else { Some(r1_fut.await) } },
                    );
                    for (pid, dom, res) in [(p0.cfg.id, b0, a0), (p1.cfg.id, b1, a1)] {
                        if let Some(r) = res {
                            if r.as_ref().is_ok_and(|a| a.confirms(crc, pid)) {
                                node.confirmed(&batch.id, 1 << pid);
                            }
                            let _ = fan.on_remote(pid, dom, r);
                        }
                    }
                    node.confirmed(&batch.id, if fan.mine { 0 } else { u32::MAX });
                    if fan.peer_conflict && !acked {
                        node.contested(&batch).await;
                    }
                });
            }
            return out;
        }
        let (tx, rx) = oneshot::channel::<(Ack, bool)>();
        let node = self.clone();
        let domain = self.members().domain.clone();
        let joint = self.joint(&batch.id.log.stream, copies);
        tokio::spawn(async move {
            enum R {
                Local(Result<Local>),
                Remote(u32, String, Result<Ack>),
            }
            let mut futs = FuturesUnordered::new();
            {
                let node = node.clone();
                let batch = batch.clone();
                futs.push(Box::pin(async move {
                    R::Local(node.local_or(&batch, submitted, early).await)
                })
                    as std::pin::Pin<Box<dyn std::future::Future<Output = R> + Send>>);
            }
            for p in targets {
                let node = node.clone();
                let (bytes, accept) = (batch.bytes.clone(), batch.accept_ms.unwrap_or(0));
                let (id, end) = (batch.id.clone(), batch.end_seq());
                futs.push(Box::pin(async move {
                    let t = crate::clock::now();
                    let inc = node.asker_of(p.cfg.id);
                    let r = node.replicate_to(&p, &bytes, accept).await;
                    if r.as_ref().is_ok_and(|a| a.is_success()) {
                        p.replicate.observe_since(t);
                    }
                    if r.as_ref().is_ok_and(|a| a.confirms(crc, p.cfg.id)) {
                        node.acked_by(p.cfg.id, inc, &id, end);
                    }
                    R::Remote(p.cfg.id, p.cfg.domain.clone(), r)
                }));
            }
            let mut domains = HashSet::new();
            let mut nodes = 0u32;
            let mut mine = false; // this node holds it
            let mut held = false; // and had it already
            let mut tx = Some(tx);
            // its ack once it has its copies, sent with room for what the rest hold
            let (mut ok, mut tail) = (None, None);
            // a peer holds other bytes under the batch's identity
            let mut peer_conflict = false;
            let mut acked = false;
            while let Some(r) = futs.next().await {
                match r {
                    R::Local(Ok(l @ (Local::Stored | Local::Duplicate))) => {
                        if let Local::Stored = l {
                            node.local.count(&batch.id.log.stream, |c| {
                                c.appended_events += batch.kept();
                                c.appended_bytes += batch.bytes.len() as u64;
                            });
                        }
                        (mine, held) = (true, matches!(l, Local::Duplicate));
                        domains.insert(domain.clone());
                        nodes |= 1 << node.local.cfg.id;
                    }
                    R::Local(Ok(
                        l @ (Local::Conflict(_) | Local::Expired(_) | Local::Closed(_)),
                    )) => {
                        let status = match &l {
                            Local::Closed(_) => AckStatus::Rejected,
                            _ => AckStatus::Conflict,
                        };
                        if let Local::Conflict(e) | Local::Expired(e) | Local::Closed(e) = l {
                            tracing::debug!("append refused: {e}");
                        }
                        if let Some(tx) = tx.take() {
                            let ack = Ack {
                                status,
                                copies: 0,
                                nodes: 0,
                                crc: ack_crc(crc),
                            };
                            let _ = tx.send((ack, false));
                        }
                    }
                    R::Local(Err(e)) => tracing::warn!("local store failed: {e}"),
                    R::Remote(pid, domain, Ok(a)) if a.confirms(crc, pid) => {
                        node.confirmed(&batch.id, 1 << pid);
                        domains.insert(domain);
                        nodes |= 1 << pid;
                    }
                    R::Remote(pid, _, Ok(a)) => {
                        if a.status == AckStatus::Conflict {
                            if !acked {
                                node.local.contest(&batch);
                            }
                            peer_conflict = true;
                        }
                        tracing::debug!("peer {pid} did not confirm: {a:?}")
                    }
                    R::Remote(pid, _, Err(e)) => {
                        tracing::debug!("peer {pid} replicate failed: {e}")
                    }
                }
                // the accepting node's own copy is always one of them: reads here see the batch
                // right after the ack, and dedup's ordering argument holds (see begin_local)
                if domains.len() >= copies as usize
                    && nodes & (1 << node.local.cfg.id) != 0
                    && joint_met(&joint, nodes)
                    && tx.is_some()
                {
                    // acknowledged at its copies, whenever room lets the ack go (once: this arm
                    // runs again for each copy that comes while the ack waits for room)
                    if !acked {
                        acked = true;
                        node.acked_here(&batch.id);
                    }
                    let ack = Ack {
                        status: AckStatus::Ok,
                        copies: domains.len() as u8,
                        nodes,
                        crc: ack_crc(crc),
                    };
                    ok = Some((ack, held));
                    // Early completion; remaining copies finish in this task.
                    tail = tail.or_else(|| node.tail_room(batch.bytes.len()));
                    if tail.is_some() {
                        let _ = tx.take().map(|tx| tx.send(ok.take().unwrap()));
                    }
                }
            }
            if let Some(tx) = tx.take() {
                let unknown = Ack {
                    status: AckStatus::Unknown,
                    copies: domains.len() as u8,
                    nodes,
                    crc: ack_crc(crc),
                };
                let _ = tx.send(ok.unwrap_or((unknown, false)));
            }
            drop(tail);
            // its attempts are over: what is left unconfirmed counts (unless this node does not
            // hold it, and it is not this node's to count)
            node.confirmed(&batch.id, if mine { 0 } else { u32::MAX });
            match (peer_conflict, acked) {
                // (acknowledged after a peer's Conflict hid it: served again)
                (true, true) => node.local.settle(&batch.id),
                (true, false) => node.contested(&batch).await,
                _ => {}
            }
        });
        let lost = Ack {
            status: AckStatus::Unknown,
            copies: 0,
            nodes: 0,
            crc: ack_crc(crc),
        };
        rx.await.unwrap_or((lost, false))
    }

    /// Room among the bytes of copies that go on after their ack (`tail`) for a batch of `len`.
    fn tail_room(&self, len: usize) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let n = u32::try_from(len).ok()?;
        self.tail.clone().try_acquire_many_owned(n).ok()
    }

    /// The peer acknowledged the batch, sent while this node knew it at `inc` (`Acked`).
    pub(super) fn acked_by(&self, peer: u32, inc: u64, id: &BatchId, end: u64) {
        let mut g = self.acked.lock();
        let peers = g.entry(id.log.clone()).or_default();
        let i = match peers.iter().position(|(p, _)| *p == peer) {
            Some(i) => i,
            None => (peers.push((peer, Acked::default())), peers.len() - 1).1,
        };
        peers[i].1.record(inc, id.first_seq, end);
    }

    /// Whether `peer`, at its boot `asker`, acknowledged every sequence of the log below `end`
    /// from the first: an inventory for it leaves the log out of the page (RepairSkip.Hidden:
    /// not one it may lack). From the first, not from what retention left here: what this node
    /// holds below `end` is then all of it.
    /// Limitation: after this node restarts its record starts mid-log, so a log is named to the
    /// peer again till its new writes; record the floor it held when the record began if that
    /// costs a pass.
    pub(super) fn acked_whole(&self, peer: u32, asker: u64, log: &LogId, end: u64) -> bool {
        // (0: a peer of a release before it says, or a batch sent before this node knew the
        // peer's boot: no boot it acknowledged in)
        asker != 0
            && (self.acked.lock().get(log)).is_some_and(|ps| {
                ps.iter()
                    .any(|(p, a)| *p == peer && a.covers(asker, 0, end))
            })
    }

    /// A new batch, sent to `peers` (their bits): below target until they confirm it.
    pub(super) fn track(&self, b: &Batch, peers: u32) {
        if peers != 0 {
            let at = (b.end_seq(), b.ident(), peers, false, false);
            let mut g = self.under.lock();
            g.entry(b.id.log.clone())
                .or_default()
                .insert(b.id.first_seq, at);
        }
    }

    /// `peers` (bits) hold the batch now; none: the append's attempts at it are over.
    pub(super) fn confirmed(&self, id: &BatchId, peers: u32) {
        let mut g = self.under.lock();
        let Some(m) = g.get_mut(&id.log) else {
            return;
        };
        if let Some((_, _, missing, settled, _)) = m.get_mut(&id.first_seq) {
            *missing &= !peers;
            *settled |= peers == 0;
            if *missing == 0 {
                m.remove(&id.first_seq);
            }
        }
        if m.is_empty() {
            g.remove(&id.log);
        }
    }

    /// This node's append of `id` was acknowledged (at `copies`).
    pub(super) fn acked_here(&self, id: &BatchId) {
        if let Some(at) =
            (self.under.lock().get_mut(&id.log)).and_then(|m| m.get_mut(&id.first_seq))
        {
            at.4 = true;
        }
    }

    /// This node knows its batch `id` of identity `ident` acknowledged: its append was, and a
    /// peer has yet to confirm it (the model's `ackd`; in RAM, and once every peer confirmed it
    /// they hold it too).
    pub(super) fn known_acked(&self, id: &BatchId, ident: u64) -> bool {
        let g = self.under.lock();
        (g.get(&id.log).and_then(|m| m.get(&id.first_seq))).is_some_and(|at| at.4 && at.1 == ident)
    }

    /// The peer holds every sequence below each frontier's `contiguous`.
    pub(super) fn confirm(&self, peer: u32, theirs: &[Frontier]) {
        let mut g = self.under.lock();
        for t in theirs {
            let Some(m) = g.get_mut(&t.log) else {
                continue;
            };
            m.retain(|_, (end, _, missing, ..)| {
                if *end <= t.contiguous {
                    *missing &= !(1 << peer);
                }
                *missing != 0
            });
            if m.is_empty() {
                g.remove(&t.log);
            }
        }
    }

    /// Sends `p` again what it has not confirmed of the appends whose attempts are over (a reply
    /// lost, a send that failed): the lowest such batch of each log, once a repair pass, at most
    /// `RESEND_BATCHES` of them. Its ack (a duplicate's, if it holds it)
    /// clears the count and records it (RepairSkip's `resend`: a peer that took and recorded a
    /// batch leaves its log out of its inventory for this node, so no frontier of its clears it).
    /// Stops at the first send that fails or that the peer refuses (a conflict, a full disk, a
    /// closed epoch): it would refuse the next alike, and repair waits for each.
    pub(super) async fn resend_unconfirmed(&self, p: &Peer) {
        let bit = 1u32 << p.cfg.id;
        let lowest: Vec<(BatchId, u64, bool)> = (self.under.lock().iter())
            .filter_map(|(log, m)| {
                let (&first_seq, &(_, crc, _, _, acked)) =
                    m.iter().find(|(_, at)| at.3 && at.2 & bit != 0)?;
                let log = log.clone();
                Some((BatchId { log, first_seq }, crc, acked))
            })
            .take(RESEND_BATCHES)
            .collect();
        // Limitation: a count, not bytes (each up to the frame cap): a byte bound if large batches
        // make a pass's re-sends slow
        for (id, crc, acked) in lowest {
            let Some(b) = self.local.store.get(&id).filter(|b| b.ident() == crc) else {
                continue; // (`forget_gone`'s)
            };
            let inc = self.asker_of(p.cfg.id);
            let _ = self.peer_client(p).await; // (what it speaks: a peer that was down)
            let (kind, body) = replicate_one(p, self.local.cfg.id, &b);
            let Ok(f) = self.peer_raw(p, kind, body).await else {
                return;
            };
            self.resent.fetch_add(1, Ordering::Relaxed);
            let ack = parse_frame_ack(&f);
            if !ack.as_ref().is_ok_and(|a| a.confirms(crc, p.cfg.id)) {
                // (the fan-out's request lost to a partition: the peer's Conflict to it, model
                // rule `resend_learns`; the pass settles it after, `settle_contested`)
                if ack.is_ok_and(|a| a.status == AckStatus::Conflict) && !acked {
                    self.local.contest(&b);
                }
                return;
            }
            self.acked_by(p.cfg.id, inc, &id, b.end_seq());
            self.confirmed(&id, bit);
        }
    }

    /// Forgets batches this node no longer holds (retention or a delete took them): no peer
    /// can confirm them now. Retention takes a log's oldest first.
    pub(super) fn forget_gone(&self) {
        let logs: Vec<LogId> = self.under.lock().keys().cloned().collect();
        for log in logs {
            loop {
                let first = self.under.lock().get(&log).and_then(|m| {
                    let (&first_seq, &(_, crc, ..)) = m.first_key_value()?;
                    Some((first_seq, crc))
                });
                let Some((first_seq, crc)) = first else {
                    break;
                };
                let id = BatchId {
                    log: log.clone(),
                    first_seq,
                };
                if self.local.store.get(&id).is_some_and(|b| b.ident() == crc) {
                    break;
                }
                let mut g = self.under.lock();
                if let Some(m) = g.get_mut(&log) {
                    m.remove(&first_seq);
                    if m.is_empty() {
                        g.remove(&log);
                    }
                }
            }
        }
    }
}

/// One batch's replicate to `p` from `origin`: with when it was accepted (`Kind::ReplicateTimed`)
/// to a peer of protocol 7 when it is known, else `Kind::Replicate`. After `peer_client`:
/// what the peer speaks is known once its link is up.
/// Whether the confirmed `nodes` meet each list's count (Placement rule `joint_ack`).
fn joint_met(joint: &[(u32, u32)], nodes: u32) -> bool {
    joint
        .iter()
        .all(|&(of, need)| (nodes & of).count_ones() >= need)
}

pub(super) fn replicate_one(p: &Peer, origin: u32, b: &Batch) -> (Kind, Bytes) {
    match b
        .accept_ms
        .filter(|_| p.speaks.load(Ordering::Relaxed) >= TIMED_PROTOCOL)
    {
        Some(t) => (
            Kind::ReplicateTimed,
            encode_replicate_timed(origin, [(&b.bytes, t)]),
        ),
        None => (Kind::Replicate, encode_replicate(origin, &b.bytes)),
    }
}

/// Assigns each distinct failure domain among `(me, d0, d1)` a unique bit in `1 | 2 | 4`.
fn three_domain_bits(me: &str, d0: &str, d1: &str) -> (u8, u8, u8) {
    let b0 = if d0 == me { 1 } else { 2 };
    let b1 = if d1 == me {
        1
    } else if d1 == d0 {
        b0
    } else {
        4
    };
    (1, b0, b1)
}

/// Quorum state machine for the inline 2-peer replication fan-out.
struct Fanout {
    my_id: u32,
    copies: u8,
    /// The stream's nodes by each list since this node last settled, and how many of each
    /// must confirm too (Placement rule `joint_ack`: `Node::joint`).
    joint: Vec<(u32, u32)>,
    crc: u64,
    domains: u8,
    nodes: u32,
    mine: bool,
    held: bool,
    peer_conflict: bool,
}

impl Fanout {
    fn new(my_id: u32, copies: u8, crc: u64) -> Self {
        Self {
            my_id,
            copies,
            joint: vec![],
            crc,
            domains: 0,
            nodes: 0,
            mine: false,
            held: false,
            peer_conflict: false,
        }
    }

    fn on_local(&mut self, res: Result<Local>, dom_bit: u8) -> Option<(Ack, bool)> {
        match res {
            Ok(l @ (Local::Stored | Local::Duplicate)) => {
                (self.mine, self.held) = (true, matches!(l, Local::Duplicate));
                self.domains |= dom_bit;
                self.nodes |= 1 << self.my_id;
                self.try_quorum()
            }
            Ok(l @ (Local::Conflict(_) | Local::Expired(_) | Local::Closed(_))) => {
                let status = match &l {
                    Local::Closed(_) => AckStatus::Rejected,
                    _ => AckStatus::Conflict,
                };
                if let Local::Conflict(e) | Local::Expired(e) | Local::Closed(e) = l {
                    tracing::debug!("append refused: {e}");
                }
                Some((
                    Ack {
                        status,
                        copies: 0,
                        nodes: 0,
                        crc: ack_crc(self.crc),
                    },
                    false,
                ))
            }
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                None
            }
        }
    }

    fn on_remote(&mut self, pid: u32, dom_bit: u8, res: Result<Ack>) -> Option<(Ack, bool)> {
        match res {
            Ok(a) if a.confirms(self.crc, pid) => {
                self.domains |= dom_bit;
                self.nodes |= 1 << pid;
                self.try_quorum()
            }
            Ok(a) => {
                self.peer_conflict |= a.status == AckStatus::Conflict;
                tracing::debug!("peer {pid} did not confirm: {a:?}");
                None
            }
            Err(e) => {
                tracing::debug!("peer {pid} replicate failed: {e}");
                None
            }
        }
    }

    fn try_quorum(&self) -> Option<(Ack, bool)> {
        let copies = self.domains.count_ones() as u8;
        if copies >= self.copies
            && self.nodes & (1 << self.my_id) != 0
            && joint_met(&self.joint, self.nodes)
        {
            Some((
                Ack {
                    status: AckStatus::Ok,
                    copies,
                    nodes: self.nodes,
                    crc: ack_crc(self.crc),
                },
                self.held,
            ))
        } else {
            None
        }
    }

    fn finish_unknown(&self) -> (Ack, bool) {
        (
            Ack {
                status: AckStatus::Unknown,
                copies: self.domains.count_ones() as u8,
                nodes: self.nodes,
                crc: ack_crc(self.crc),
            },
            false,
        )
    }
}

#[cfg(test)]
mod model_fanout {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Step {
        LocalStored,
        LocalDuplicate,
        LocalConflict,
        LocalExpired,
        LocalClosed,
        LocalErr,
        Peer(usize, u8), // (0 or 1, 0=confirm, 1=conflict, 2=other_ack, 3=err)
    }

    fn step_strat() -> impl Strategy<Value = (Step, Step, Step)> {
        let local = prop_oneof![
            Just(Step::LocalStored),
            Just(Step::LocalDuplicate),
            Just(Step::LocalConflict),
            Just(Step::LocalExpired),
            Just(Step::LocalClosed),
            Just(Step::LocalErr),
        ];
        (local, 0u8..4, 0u8..4).prop_map(|(l, p0, p1)| (l, Step::Peer(0, p0), Step::Peer(1, p1)))
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// Why: the inline 2-peer fan-out state machine (`Fanout` + `three_domain_bits`)
        /// replaces `FuturesUnordered` + `HashSet<String>` on 3-node appends. It must produce
        /// the exact same `(Ack, held)` reply, early-return trigger, `mine`, and `peer_conflict`
        /// flags as the `HashSet<&str>` reference model for every arrival order, domain layout,
        /// and copy count.
        #[test]
        fn inline_two_peer_fanout_agrees_with_reference_model(
            (l, p0, p1) in step_strat(),
            perm in 0usize..6,
            copies in 1u8..=3,
            doms in (0u8..3, 0u8..3, 0u8..3),
            my_id in 0u32..4,
        ) {
            let names = ["d0", "d1", "d2"];
            let (me_d, d0, d1) = (names[doms.0 as usize], names[doms.1 as usize], names[doms.2 as usize]);
            let (id0, id1) = ((my_id + 1) % 4, (my_id + 2) % 4);
            let ident = 0x1234_5678_9abc_def0u64;
            let crc = ack_crc(ident);

            let orders = [
                [0, 1, 2], [0, 2, 1], [1, 0, 2],
                [1, 2, 0], [2, 0, 1], [2, 1, 0],
            ];
            let items = [l, p0, p1];
            let seq = orders[perm].map(|i| items[i].clone());

            // Reference model (mirrors the general HashSet<String> loop)
            let mut ref_domains: HashSet<&str> = HashSet::new();
            let mut ref_nodes = 0u32;
            let mut ref_mine = false;
            let mut ref_held = false;
            let mut ref_peer_conflict = false;
            let mut ref_reply: Option<(Ack, bool)> = None;

            // System under test
            let (b_me, b0, b1) = three_domain_bits(me_d, d0, d1);
            let mut sut = Fanout::new(my_id, copies, ident);
            let mut sut_reply: Option<(Ack, bool)> = None;

            for step in seq {
                match step {
                    Step::LocalStored => {
                        ref_mine = true;
                        ref_held = false;
                        ref_domains.insert(me_d);
                        ref_nodes |= 1 << my_id;
                        if let Some(r) = sut.on_local(Ok(Local::Stored), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalDuplicate => {
                        ref_mine = true;
                        ref_held = true;
                        ref_domains.insert(me_d);
                        ref_nodes |= 1 << my_id;
                        if let Some(r) = sut.on_local(Ok(Local::Duplicate), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalConflict => {
                        if ref_reply.is_none() {
                            ref_reply = Some((Ack { status: AckStatus::Conflict, copies: 0, nodes: 0, crc }, false));
                        }
                        if let Some(r) = sut.on_local(Ok(Local::Conflict("c".into())), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalExpired => {
                        if ref_reply.is_none() {
                            ref_reply = Some((Ack { status: AckStatus::Conflict, copies: 0, nodes: 0, crc }, false));
                        }
                        if let Some(r) = sut.on_local(Ok(Local::Expired("e".into())), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalClosed => {
                        if ref_reply.is_none() {
                            ref_reply = Some((Ack { status: AckStatus::Rejected, copies: 0, nodes: 0, crc }, false));
                        }
                        if let Some(r) = sut.on_local(Ok(Local::Closed("x".into())), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalErr => {
                        if let Some(r) = sut.on_local(Err(anyhow!("io")), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::Peer(idx, kind) => {
                        let (pid, pdom, pbit) = if idx == 0 { (id0, d0, b0) } else { (id1, d1, b1) };
                        let res = match kind {
                            0 => Ok(Ack { status: AckStatus::Ok, copies: 1, nodes: 1 << pid, crc }),
                            1 => Ok(Ack { status: AckStatus::Conflict, copies: 0, nodes: 0, crc }),
                            2 => Ok(Ack { status: AckStatus::Unknown, copies: 0, nodes: 0, crc }),
                            _ => Err(anyhow!("timeout")),
                        };
                        match &res {
                            Ok(a) if a.confirms(ident, pid) => {
                                ref_domains.insert(pdom);
                                ref_nodes |= 1 << pid;
                            }
                            Ok(a) => ref_peer_conflict |= a.status == AckStatus::Conflict,
                            Err(_) => {}
                        }
                        if let Some(r) = sut.on_remote(pid, pbit, res) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                }
                if ref_domains.len() >= copies as usize
                    && ref_nodes & (1 << my_id) != 0
                    && ref_reply.is_none()
                {
                    ref_reply = Some((
                        Ack {
                            status: AckStatus::Ok,
                            copies: ref_domains.len() as u8,
                            nodes: ref_nodes,
                            crc,
                        },
                        ref_held,
                    ));
                }
                prop_assert_eq!(&sut_reply, &ref_reply);
            }
            let ref_final = ref_reply.unwrap_or((
                Ack {
                    status: AckStatus::Unknown,
                    copies: ref_domains.len() as u8,
                    nodes: ref_nodes,
                    crc,
                },
                false,
            ));
            let sut_final = sut_reply.unwrap_or_else(|| sut.finish_unknown());
            prop_assert_eq!(sut_final, ref_final);
            prop_assert_eq!(sut.mine, ref_mine);
            prop_assert_eq!(sut.peer_conflict, ref_peer_conflict);
        }
    }

    #[test]
    fn fanout_bitmask_updates_are_idempotent() {
        let crc = 0xdead_beef;
        let mut f = Fanout::new(1, 2, crc as u64);
        assert!(f.on_local(Ok(Local::Stored), 1).is_none());
        assert!(f.on_local(Ok(Local::Stored), 1).is_none());
        assert_eq!(f.nodes, 1 << 1);
        assert_eq!(f.domains, 1);
        let ok = Ack {
            status: AckStatus::Ok,
            copies: 1,
            nodes: 1 << 2,
            crc,
        };
        let (ack1, _) = f.on_remote(2, 2, Ok(ok.clone())).unwrap();
        let (ack2, _) = f.on_remote(2, 2, Ok(ok)).unwrap();
        assert_eq!(ack1.nodes, (1 << 1) | (1 << 2));
        assert_eq!(ack2.nodes, (1 << 1) | (1 << 2));
        assert_eq!(f.domains, 3);
    }
}

#[cfg(test)]
#[cfg(feature = "enterprise")]
mod props {
    use super::*;
    use crate::rpc::read_frame;
    use bytes::BytesMut;
    use icecore_node::test_util::Buf;
    use tokio::io::AsyncWriteExt;

    /// Why: ack means durable, and the accepting node's own copy is one of an
    /// append's copies. The fan-out runs beside the local write (`begin_local`, then
    /// `finish_local` polled alongside the peers' replies), so peers can confirm enough copies
    /// while the local write is pending. With this node's group commit held, its peers hold
    /// the batch and confirm it, and the append still waits; once the write is durable it is
    /// acknowledged with this node among its nodes. Two nodes take the general fan-out, three
    /// the inline one (`Fanout`). This pins the append schedule step F of
    /// the design notes keeps across the split into `icecore-node` and `icecore-cluster`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[allow(clippy::await_holding_lock)] // (the held commit is the test: the WAL thread waits)
    async fn an_append_waits_for_its_local_write_though_its_peers_confirm_first() {
        for (n, copies) in [(2u32, 1u8), (3, 2)] {
            let dir = tempfile::tempdir().unwrap();
            let mut held = vec![];
            let mut addrs = vec![];
            for _ in 0..n {
                let s = tokio::net::TcpSocket::new_v4().unwrap();
                s.set_reuseaddr(true).unwrap();
                s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                addrs.push(s.local_addr().unwrap());
                held.push(s);
            }
            let domains = ["a", "b", "c"];
            let mut nodes = vec![];
            for i in 0..n {
                let dir = dir.path().join(format!("n{i}"));
                let mut c =
                    icecore_node::test_util::single(i, domains[i as usize], dir, "tok".into());
                c.listen_tcp = Some(addrs[i as usize]);
                c.peers = (0..n)
                    .filter(|&j| j != i)
                    .map(|j| PeerConfig {
                        id: j,
                        domain: domains[j as usize].into(),
                        addr: format!("tcp://{}", addrs[j as usize]).parse().unwrap(),
                    })
                    .collect();
                c.rpc_timeout_ms = 5000;
                let node = Node::open(c).await.unwrap();
                node.spawn_listeners().await.unwrap();
                nodes.push(node);
            }
            drop(held);
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let bytes = Batch::encode(&log, 1, &[(1, &b"x"[..])]).unwrap();
            let ident = Batch::parse(bytes.clone()).unwrap().ident();
            let id = BatchId { log, first_seq: 1 };
            let targets = nodes[0].targets("s");
            assert_eq!(targets.len(), n as usize - 1);
            let commit = nodes[0].local.wal.stats.commit.lock();
            let node = nodes[0].clone();
            let ack = tokio::spawn(async move { node.append_timed(copies, bytes, targets).await });
            let confirmed = || {
                nodes[1..].iter().all(|p| p.local.store.has(&id, ident))
                    && nodes[0].under.lock().is_empty()
            };
            for _ in 0..500 {
                if confirmed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(confirmed(), "{n} nodes: the peers did not confirm");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!nodes[0].local.store.has(&id, ident));
            assert!(
                !ack.is_finished(),
                "{n} nodes: acked before the local write"
            );
            drop(commit);
            let (ack, dup) = ack.await.unwrap();
            assert_eq!((ack.status, dup), (AckStatus::Ok, false), "{n} nodes");
            assert_eq!(ack.nodes, (1 << n) - 1, "{n} nodes");
            assert!(nodes[0].local.store.has(&id, ident));
        }
    }

    /// Why: an append acknowledged at its copies leaves its other copies to finish after the
    /// ack, each holding the batch's bytes until its peer answers or its deadline passes
    /// (`rpc::deadline`: time, and a batch's time grows with its size). Those bytes are held
    /// within `inflight_bytes` (`Node::tail`): with no room, the append waits for its copies
    /// before it is acknowledged, as it would without the early ack. Two silent peers, the
    /// inline fan-out (`Fanout`), and one, the general one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn copies_after_the_ack_hold_their_bytes_within_inflight_bytes() {
        // peers that take the hello and never answer a replicate
        let silent = || async {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = l.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let (mut s, _) = l.accept().await.unwrap();
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                            if f.kind == Kind::Hello {
                                let body = PEER_PROTOCOL.to_le_bytes().to_vec().into();
                                let mut out = BytesMut::new();
                                Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                                s.write_all(&out).await.unwrap();
                            }
                        }
                    });
                }
            });
            at
        };
        for peers in [2u32, 1] {
            for room in [64 << 20, 16] {
                let dir = tempfile::tempdir().unwrap();
                let mut c = NodeConfig::single(0, "a", dir.path().join("n0"), "tok".into());
                c.peers = Vec::new();
                for j in 1..=peers {
                    c.peers.push(PeerConfig {
                        id: j,
                        domain: ["b", "c"][j as usize - 1].into(),
                        addr: format!("tcp://{}", silent().await).parse().unwrap(),
                    });
                }
                (c.rpc_timeout_ms, c.inflight_bytes) = (1000, room);
                let node = Node::open(c).await.unwrap();
                let log = LogId {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch: 1,
                };
                let bytes = Batch::encode(&log, 1, &[(1, &b"x"[..])]).unwrap();
                let targets = node.targets("s");
                assert_eq!(targets.len(), peers as usize);
                let t = crate::clock::now();
                let (ack, _) = node.append_timed(1, bytes, targets).await;
                let (took, case) = (
                    crate::clock::now() - t,
                    format!("{peers} peers, room {room}"),
                );
                assert_eq!((ack.status, ack.nodes), (AckStatus::Ok, 1), "{case}");
                match room > 16 {
                    true => assert!(took < Duration::from_millis(500), "{case}: {took:?}"),
                    false => assert!(took >= Duration::from_millis(900), "{case}: {took:?}"),
                }
            }
        }
    }

    /// Why: a cluster node refuses a client's put that would grow a compacted stream's map
    /// past `compacted_stream_bytes_max` (finding 10) before any side effect, as the local
    /// node does: one that fits is taken, the next refused and not stored.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_past_a_compacted_stream_s_cap_is_refused_unstored() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().join("n0"), "tok".into());
        c.compacted_stream_bytes_max = 7; // (a 4-byte put fits; a second, not)
        let compacted = icecore_node::node::StreamConfig {
            compacted: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), compacted);
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let put = |seq: u64, k: &[u8]| {
            Batch::encode_keyed(&log, seq, &[(seq + 1, k, &b"vvv"[..])]).unwrap()
        };
        let (ack, _) = node.append_timed(1, put(0, b"a"), vec![]).await;
        assert_eq!(ack.status, AckStatus::Ok);
        let past = put(1, b"b");
        let ident = Batch::parse(past.clone()).unwrap().ident();
        let (ack, _) = node.append_timed(1, past, vec![]).await;
        assert_eq!(ack.status, AckStatus::Rejected);
        let id = BatchId {
            log: log.clone(),
            first_seq: 1,
        };
        assert!(!node.local.store.has(&id, ident));
    }

    /// Why: an append whose peer holds other bytes under the batch's identity (its ack a
    /// Conflict) is not acknowledged as durable, and this node asks the stream's nodes which
    /// bytes a majority holds, to log theirs in place of its own (`yield_to_majority`). When
    /// none does, the conflict stays, and the node says so. A body too short to carry a CRC
    /// is refused, its ack's crc 0.
    #[test]
    fn a_peer_s_conflict_is_not_acked_and_is_yielded_to_a_majority_or_logged_unresolved() {
        let buf = Buf::default();
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(buf.clone())
            .finish();
        let _sub = tracing::subscriber::set_default(sub);
        // (one thread: what the node logs is this thread's to capture)
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // a peer that answers every replicate with a Conflict, and holds nothing
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = l.local_addr().unwrap();
            let asked = Arc::new(parking_lot::Mutex::new(Vec::<Control>::new()));
            let seen = asked.clone();
            tokio::spawn(async move {
                loop {
                    let (mut s, _) = l.accept().await.unwrap();
                    let seen = seen.clone();
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                            let (kind, body) = match f.kind {
                                Kind::Hello => {
                                    (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec().into())
                                }
                                Kind::ReplicateMany | Kind::ReplicateTimed => {
                                    let a = Ack {
                                        status: AckStatus::Conflict,
                                        copies: 0,
                                        nodes: 0,
                                        crc: 0,
                                    };
                                    let n = match f.kind {
                                        Kind::ReplicateMany => {
                                            decode_replicate_many(f.body).unwrap().1.len()
                                        }
                                        _ => decode_replicate_timed(f.body).unwrap().1.len(),
                                    };
                                    (Kind::Ack, encode_acks(&vec![a; n]))
                                }
                                Kind::Control => {
                                    seen.lock().push(serde_json::from_slice(&f.body).unwrap());
                                    (Kind::ControlResp, Bytes::new())
                                }
                                _ => (Kind::ControlResp, Bytes::new()),
                            };
                            let mut out = BytesMut::new();
                            Frame::new(kind, f.req_id, body).encode_into(&mut out);
                            s.write_all(&out).await.unwrap();
                        }
                    });
                }
            });
            let d = tempfile::tempdir().unwrap();
            let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
            c.peers = vec![PeerConfig {
                id: 1,
                domain: "b".into(),
                addr: format!("tcp://{at}").parse().unwrap(),
            }];
            (c.target_copies, c.segment_size) = (2, 1 << 20);
            let node = Node::open(c).await.unwrap();
            let targets = node.members().peers.clone();
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let bytes = Batch::encode(&log, 0, &[(0, &b"ours"[..])]).unwrap();
            let id = Batch::parse(bytes.clone()).unwrap().id;
            let (ack, held) = node.append_timed(2, bytes, targets.clone()).await;
            assert_eq!(
                (ack.status, ack.copies, held),
                (AckStatus::Unknown, 1, false)
            );
            let unresolved = || {
                buf.text()
                    .contains("unresolved: no batch is held by a majority")
            };
            for _ in 0..500 {
                if unresolved() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(unresolved(), "{}", buf.text());
            let asked = asked.lock().clone();
            assert!(
                matches!(&asked[..], [Control::Fetch { ids }] if ids == &[id]),
                "{asked:?}"
            );
            let short = node
                .append_timed(2, Bytes::from_static(b"abc"), targets)
                .await;
            let want = Ack {
                status: AckStatus::Rejected,
                copies: 0,
                nodes: 0,
                crc: 0,
            };
            assert_eq!(short, (want, false));
        });
    }
}
