//! Requests: authentication, the access rules, and serving a frame (writes and control requests).

use super::*;

impl LocalNode {
    /// A live feed's batches in log order: `b` if it is due, and the batches it releases, by id
    /// (held ones, and ones durable before the feed began that follow it); nothing while its
    /// predecessor is missing. A batch below where the feed joined its log was never due.
    /// `held`: per log, the batches that landed before their predecessor, as (first sequence,
    /// end): their bytes are in the log, and a writer that leaves a gap makes every feed of its
    /// stream wait with all it writes after.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn in_log_order(
        &self,
        start: icecore_storage::Lsn,
        next: &mut HashMap<LogId, u64>,
        held: &mut HashMap<LogId, BTreeMap<u64, u64>>,
        log: LogId,
        first_seq: u64,
        end_seq: u64,
        bytes: Bytes,
    ) -> (Option<Bytes>, Vec<BatchId>) {
        let n = next.entry(log.clone()).or_insert(0);
        // (a contested batch waits as one not here yet does, held until it is settled:
        // `contest`, `settled_held`)
        let hidden = first_seq >= self.hidden_end(&log);
        match first_seq.cmp(n) {
            std::cmp::Ordering::Greater => {
                (held.entry(log).or_default()).insert(first_seq, end_seq);
                return (None, vec![]);
            }
            std::cmp::Ordering::Less => return (None, vec![]), // below where the feed joined the log
            std::cmp::Ordering::Equal if hidden => {
                (held.entry(log).or_default()).insert(first_seq, end_seq);
                return (None, vec![]);
            }
            std::cmp::Ordering::Equal => {}
        }
        *n = end_seq;
        let then = self.release(start, next, held, &log);
        (Some(bytes), then)
    }

    /// What `log` releases from where the feed is due in it (`next`), up to a contested batch:
    /// durable before the feed began, but past the gap the feed joined the log at (the client
    /// takes the log in sequence from the first batch it saw, so it is due: skipping it stalled
    /// the log on the client for good, crates/models/src/livefeed.rs), or held.
    fn release(
        &self,
        start: icecore_storage::Lsn,
        next: &mut HashMap<LogId, u64>,
        held: &mut HashMap<LogId, BTreeMap<u64, u64>>,
        log: &LogId,
    ) -> Vec<BatchId> {
        let n = next.entry(log.clone()).or_insert(0);
        let mut then = vec![];
        let h = held.entry(log.clone()).or_default();
        let hidden = self.hidden_end(log);
        while let Some(end) = (self.store.durable_below(log, *n, start))
            .or_else(|| h.get(n).copied())
            .filter(|_| *n < hidden)
        {
            h.remove(n);
            then.push(BatchId {
                log: log.clone(),
                first_seq: *n,
            });
            *n = end;
        }
        if h.is_empty() {
            held.remove(log);
        }
        then
    }

    /// What the feed's held logs release now that a contested batch they wait at is settled.
    pub(super) fn settled_held(
        &self,
        start: icecore_storage::Lsn,
        next: &mut HashMap<LogId, u64>,
        held: &mut HashMap<LogId, BTreeMap<u64, u64>>,
    ) -> Vec<BatchId> {
        let logs: Vec<LogId> = (held.iter())
            .filter(|(l, h)| next.get(*l).is_some_and(|n| h.contains_key(n)))
            .map(|(l, _)| l.clone())
            .collect();
        (logs.iter())
            .flat_map(|l| self.release(start, next, held, l))
            .collect()
    }

    pub fn authenticate(&self, body: &[u8]) -> Result<Ident> {
        let h: Hello = serde_json::from_slice(body)?;
        let is = |t: &str| constant_time_eq(h.token.as_bytes(), t.as_bytes());
        match h.node_id {
            None => {
                // every token is compared: a miss takes as long as a hit
                let scoped = (self.cfg.tokens.iter().enumerate()).fold(None, |found, (i, t)| {
                    is(&t.token).then_some(Ident::Scoped(i)).or(found)
                });
                let config = is(&self.cfg.token).then_some(Ident::Client).or(scoped);
                // A tenant's key, on a node that keeps the control plane. The config's tokens
                // come first, and whole: one shaped like a key (`pk_prod_ingest_8f3a`) stays
                // the token it is, and whether the plane is asked depends on the shape of
                // what was presented alone, never on how it compared to a config token.
                let key = || self.ext()?.key(&h.token);
                let key = self.cfg.control.then(key).flatten();
                config.or(key).context("bad token")
            }
            Some(id) => {
                // A holder of the peers' token may claim any node's id but this node's: one
                // the node's list does not have yet, or no longer has, is a peer all the same
                // (a node that joins asks before the others go by the list that has it; one
                // that leaves hands its streams off after they do).
                anyhow::ensure!(is(self.peer_token()), "bad token");
                anyhow::ensure!(id < 32 && id != self.cfg.id, "bad peer id {id}");
                Ok(Ident::Peer(id, h.incarnation.unwrap_or(0)))
            }
        }
    }
}

impl LocalNode {
    /// What this node's peers present, and it to them.
    pub fn peer_token(&self) -> &str {
        self.cfg.peer_token.as_deref().unwrap_or(&self.cfg.token)
    }
}

impl LocalNode {
    /// Whether the connection may do what the request needs. The unscoped token and peers may
    /// do anything a client can ask (replication has its own check); a scoped token only reads
    /// or writes, as it is allowed, streams under its prefixes that are not the node's own.
    pub(super) fn allow(&self, ident: Ident, need: Need<'_>) -> Result<()> {
        if let Need::Read(stream) | Need::Write(stream) = need
            && self.ext().is_some_and(|x| x.class_unknown(stream))
        {
            bail!(
                "stream {stream:?} waits: this node has not confirmed its copy of the \
                 tenants' classes since it started (ask again, or another node)"
            );
        }
        self.permit(ident, need)
    }

    /// `allow`, for a request that does not wait for the tenants' classes.
    pub(super) fn permit(&self, ident: Ident, need: Need<'_>) -> Result<()> {
        // a tenant's audit stream is written by the cluster alone (the Audit model: a record is a
        // committed action's): no token, key or operator deletes it
        if let Need::Write(stream) = need
            && self.cfg.audit
            && crate::keys::is_audit(stream.as_bytes())
            && !matches!(ident, Ident::Peer(..))
        {
            bail!("forbidden: {need:?}: an audit stream is the cluster's to write");
        }
        match ident {
            Ident::Scoped(i) if !self.cfg.tokens[i].allows(need) => bail!("forbidden: {need:?}"),
            // a key is asked for again at every request: revoked, or on a node that has not
            // confirmed its copy of the control plane within the lease, it opens nothing
            Ident::Key(k) => match self.ext().and_then(|x| x.scope(&k)) {
                Some(s) if key_allows(&s, need) => Ok(()),
                _ => bail!("forbidden: {need:?}"),
            },
            _ => Ok(()),
        }
    }

    /// Serves a request, and counts it under its client token.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn handle(self: &Arc<Self>, f: Frame, ident: Ident) -> Result<Frame> {
        let (tx, _) = mpsc::channel(1);
        Ok(self.answer(f, ident, None, &tx.into()).await?.0)
    }

    /// `handle` on a connection: `body` is the room the request's bytes hold (`admitted`), and
    /// the answer comes with the room it holds of the connection's `out`.
    pub(super) async fn answer(
        self: &Arc<Self>,
        f: Frame,
        ident: Ident,
        body: Option<OwnedSemaphorePermit>,
        out: &Out,
    ) -> Result<(Frame, Option<OwnedSemaphorePermit>)> {
        let control = f.kind == Kind::Control;
        let many = match f.kind {
            Kind::ReplicateMany | Kind::ReplicateTimed => Some(&self.replicate_frames),
            Kind::AppendMany => Some(&self.append_frames),
            _ => None,
        };
        let mut kind = match f.kind {
            Kind::Append | Kind::AppendMany => 1,
            Kind::Replicate | Kind::ReplicateMany | Kind::ReplicateTimed => 2,
            Kind::HashOnly => 7,
            _ => 5,
        };
        let r = self.serve(f, ident, body, out, &mut kind).await;
        let result = match &r {
            Ok((f, _)) if f.kind == Kind::Ack => !ack_frame_is_success(f) as usize,
            Ok(_) => 0,
            Err(e) if e.to_string().starts_with("forbidden") => 2,
            Err(_) => 1,
        };
        match &r {
            // (a frame of replicates or appends counts each, as a `Replicate` or an `Append` of
            // each would count)
            Ok((a, _)) if let Some(frames) = many => {
                frames.fetch_add(1, Ordering::Relaxed);
                for x in a.body.chunks(10) {
                    let failed = !matches!(x[0], 0 | 1) as usize;
                    self.requests[kind][failed].fetch_add(1, Ordering::Relaxed);
                }
            }
            _ => _ = self.requests[kind][result].fetch_add(1, Ordering::Relaxed),
        }
        if let Some(t) = self.traffic(ident).filter(|_| control) {
            t.requests.fetch_add(1, Ordering::Relaxed);
            match &r {
                Ok((f, _)) => t
                    .sent_bytes
                    .fetch_add(f.body.len() as u64, Ordering::Relaxed),
                Err(e) => {
                    let refused = e.to_string().starts_with("forbidden");
                    t.refused.fetch_add(refused as u64, Ordering::Relaxed)
                }
            };
        }
        r
    }

    /// Serves a request; `kind`: what `KINDS` calls it, for a control request.
    async fn serve(
        self: &Arc<Self>,
        f: Frame,
        ident: Ident,
        body: Option<OwnedSemaphorePermit>,
        out: &Out,
        kind: &mut usize,
    ) -> Result<(Frame, Option<OwnedSemaphorePermit>)> {
        let id = f.req_id;
        let cluster = self.cluster;
        if f.kind != Kind::Control {
            edition_serves(f.kind, None, cluster)?;
            // an ack: a line, whatever was sent
            return Ok((self.serve_write(f, ident).await?, None));
        }
        let c: Control = serde_json::from_slice(&f.body)?;
        // (what `KINDS` calls it)
        *kind = match c {
            Control::Read { .. }
            | Control::ReadCursor { .. }
            | Control::CursorAt { .. }
            | Control::Ends { .. }
            | Control::Position { .. }
            | Control::Latest { .. } => 3,
            Control::Commit { .. } => 4,
            _ => 5,
        };
        // a peer's repair is answered with what is here, whatever the node knows of the
        // classes: it trims by none it has not learnt, and the copies of a tenant's streams
        // must not wait for the control plane to have a leader
        match (&ident, &c) {
            (Ident::Peer(..), Control::FetchLog { .. }) => self.permit(ident, need(&c))?,
            _ => self.allow(ident, need(&c))?,
        }
        // an owner's requests to the nodes are a node's, which runs the owner (`owner`): an
        // SDK of a version before it is refused, loudly, rather than run a second owner
        if matches!(c, Control::Promise { .. } | Control::Own { .. })
            && !matches!(ident, Ident::Peer(..))
        {
            bail!(OWNER_MOVED);
        }
        edition_serves(Kind::Control, Some(&c), cluster)?;
        // a stream this node does not hold: one of its nodes answers, and the answer takes
        // its room here as one built here would. An owner's fetch of an owner log asks what
        // this node holds, and is answered here (`serve_control`: another node's answer would
        // be taken for this one's, OwnedLists `CatchUp`)
        let ext = self.ext();
        let mine = matches!(&c, Control::FetchLog { log, .. } if log.writer == OWNER);
        if let Some((stream, x)) =
            (on_its_nodes(&c).zip(ext)).filter(|(s, x)| !mine && x.passes_on(ident, s))
        {
            let request = f.body;
            drop(body);
            let room = out.room(answer_bound(&c)).await;
            // (applied again, a delete forgets a writer that started in between: an earlier change)
            let once = matches!(c, Control::Delete { .. } | Control::DeleteOwned { .. });
            let answer = x
                .forward(stream.into(), Kind::Control, request, once)
                .await?;
            // a read passed on is answered by another node: its "nothing more" is not this
            // node's, and counts toward no reader's end (Placement rule `own_end`:
            // crates/models/src/mesh_b.rs, MC_move_end_passed_on)
            ensure!(
                !matches!(c, Control::ReadCursor { .. }) || !no_batches(&answer),
                "this node does not hold stream {stream:?} by its list: the node it passed the \
                 read to says nothing for it"
            );
            return Ok((Frame::new(answer.kind, id, answer.body), room));
        }
        // the request is parsed: its bytes are gone, and the answer's room comes first
        drop((f, body));
        let room = out.room(answer_bound(&c)).await;
        Ok((self.serve_control(c, id, ident).await?, room))
    }

    /// An append or a replicate: its ack.
    pub(super) async fn serve_write(self: &Arc<Self>, f: Frame, ident: Ident) -> Result<Frame> {
        let id = f.req_id;
        match f.kind {
            Kind::Append => {
                let body = f.body.clone();
                let (copies, batch) = decode_append(f.body)?;
                let traffic = self.traffic(ident);
                let reject = |crc| {
                    let ack = Ack {
                        status: AckStatus::Rejected,
                        copies: 0,
                        nodes: 0,
                        crc: ack_crc(crc),
                    };
                    if let Some(t) = traffic {
                        t.refused.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(Frame::new(Kind::Ack, id, ack.encode()))
                };
                // the node's own streams (readers' positions, deletes) are written by the node:
                // `Control::Commit` and `Control::Delete` check what goes into them
                // (and a tenant's audit stream by the leader of the control plane: `drain_audit`)
                let audit = |s: &[u8]| {
                    self.cfg.audit && crate::keys::is_audit(s) && !matches!(ident, Ident::Peer(..))
                };
                if Batch::stream_of(&batch).is_some_and(|s| s.starts_with(b"__") || audit(s)) {
                    return reject(batch_ident(&batch));
                }
                let unknown = |batch: &Bytes| {
                    let ack = Ack {
                        status: AckStatus::Unknown,
                        copies: 0,
                        nodes: 0,
                        crc: ack_crc(batch_ident(batch)),
                    };
                    Ok(Frame::new(Kind::Ack, id, ack.encode()))
                };
                // (a tenant's stream on a node that has no copy of the classes yet: asked again)
                let stream = Batch::stream_of(&batch).and_then(|s| std::str::from_utf8(s).ok());
                let ext = self.ext();
                if stream.is_some_and(|s| ext.as_ref().is_some_and(|x| x.class_unknown(s))) {
                    return unknown(&batch);
                }
                // Limitation: a scoped token's batch is parsed twice (here for its stream, then by
                // `append`). One that does not parse is rejected here: its stream cannot be
                // checked, and passed on it would arrive at the stream's node as a peer's
                if let Ident::Scoped(_) | Ident::Key(_) = ident {
                    let Ok(b) = Batch::parse(batch.clone()) else {
                        return reject(batch_ident(&batch));
                    };
                    if let Err(e) = self.allow(ident, Need::Write(&b.id.log.stream)) {
                        tracing::debug!("append refused: {e}");
                        return reject(b.ident());
                    }
                }
                if let Some((crc, why)) = client_refuses(ident, &batch) {
                    tracing::debug!("append refused: {why}");
                    return reject(crc);
                }
                // (after the token's check: it looks at the stream, which loads an idle one)
                #[cfg(feature = "agents")]
                if let Some(why) = self.class_refuses(&batch, crate::store::now_ms()) {
                    tracing::debug!("append refused: {why}");
                    return reject(batch_ident(&batch));
                }
                let len = batch.len() as u64;
                // the token's rate: the append waits its turn, or is refused before any side
                // effect with the answer a client retries (`Unknown`, no copy)
                if let Some((t, (rate, key), x)) =
                    traffic.and_then(|t| Some((t, t.limit.as_ref()?, ext.clone()?)))
                {
                    let Some(wait) = x.admit_rate(key.clone(), *rate, len).await else {
                        t.over_rate.fetch_add(1, Ordering::Relaxed);
                        return unknown(&batch);
                    };
                    t.rate_wait_us.fetch_add(wait / 1000, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_nanos(wait)).await;
                }
                // over its streams' budget with no room to make (`relieve`): a stream that
                // is not in RAM waits, with the answer a client retries
                if self.crowded.load(Ordering::Relaxed)
                    && stream.is_some_and(|s| !self.store.in_ram(s))
                {
                    return unknown(&batch);
                }
                // a stream this node does not hold: one of its nodes accepts the append
                let on = |s: &&str| ext.as_ref().is_some_and(|x| x.passes_on(ident, s));
                let ack = match stream.filter(on).zip(ext) {
                    Some((stream, x)) => {
                        let answer = x.forward(stream.into(), Kind::Append, body, false).await;
                        answer.and_then(|f| parse_frame_ack(&f)).unwrap_or(Ack {
                            status: AckStatus::Unknown,
                            copies: 0,
                            nodes: 0,
                            crc: ack_crc(batch_ident(&batch)),
                        })
                    }
                    None => {
                        // the write gate (crates/models/src/gate.rs, Admit): refused before
                        // any side effect, with the answer a client retries
                        let Ok(_admitted) = self.gate.admit(len) else {
                            return unknown(&batch);
                        };
                        self.append(copies, batch).await
                    }
                };
                if let Some(t) = traffic.filter(|_| ack.is_success()) {
                    t.appends.fetch_add(1, Ordering::Relaxed);
                    t.append_bytes.fetch_add(len, Ordering::Relaxed);
                }
                Ok(Frame::new(Kind::Ack, id, ack.encode()))
            }
            Kind::AppendMany => {
                let appends = decode_append_many(f.body)?;
                // each append as an `Append` of it (the arm above), side by side, every check its
                // own (crates/models/src/append_many.rs, `each_as_append`); the answer goes once
                // each has its outcome (`answer_when_durable`), one that errs answered `Unknown`
                // in its place (`answer_every_batch`: the client reads ack i as append i's; its
                // crc 0: an append that errs may not even hold a batch)
                let acks = appends.into_iter().map(|a| async move {
                    let alone = Box::pin(self.serve_write(Frame::new(Kind::Append, id, a), ident));
                    let ack = alone.await.and_then(|f| Ack::decode(f.body));
                    ack.unwrap_or(Ack {
                        status: AckStatus::Unknown,
                        copies: 0,
                        nodes: 0,
                        crc: 0,
                    })
                });
                // (their writes one group under write caching: `Wal::held`)
                let acks = self.wal.held(futures::future::join_all(acks)).await;
                Ok(Frame::new(Kind::Ack, id, encode_acks(&acks)))
            }
            Kind::Replicate => {
                let Ident::Peer(pid, inc) = ident else {
                    bail!("replicate from non-peer connection")
                };
                let (origin, batch) = decode_replicate(f.body)?;
                let (origin, handoff) = (origin & !HANDOFF, origin & HANDOFF != 0);
                anyhow::ensure!(
                    origin == pid,
                    "replicate origin {origin} != authenticated peer {pid}"
                );
                let x = self.ext().context("this node has no peers")?;
                let ack = x.replicate(batch, !handoff, (pid, inc), None).await;
                Ok(Frame::new(Kind::Ack, id, ack.encode()))
            }
            Kind::ReplicateMany => bail!(REPLICATE_MANY_REMOVED),
            // a peer's replicates, each batch with when its origin accepted it, as a
            // `Replicate` of each, side by side, their writes meeting in a group commit
            // (crates/models/src/replicate_many.rs), or a hand-off's copy alone (its origin's
            // `HANDOFF` bit)
            Kind::ReplicateTimed => {
                let Ident::Peer(pid, inc) = ident else {
                    bail!("replicate from non-peer connection")
                };
                let (origin, batches) = decode_replicate_timed(f.body)?;
                let (origin, handoff) = (origin & !HANDOFF, origin & HANDOFF != 0);
                anyhow::ensure!(
                    origin == pid,
                    "replicate origin {origin} != authenticated peer {pid}"
                );
                anyhow::ensure!(
                    !handoff || batches.len() == 1,
                    "a hand-off's copy goes alone"
                );
                let x = self.ext().context("this node has no peers")?;
                let acks = (batches.into_iter())
                    // (a time of 0 is none: the batch is accepted here, now, as repair takes it)
                    .map(|(t, b)| {
                        let t = Some(t).filter(|&t| t > 0);
                        x.clone().replicate(b, !handoff, (pid, inc), t)
                    });
                // (their writes one group under write caching: `Wal::held`)
                let acks = self.wal.held(futures::future::join_all(acks)).await;
                Ok(Frame::new(Kind::Ack, id, encode_acks(&acks)))
            }
            Kind::Raft => {
                let Ident::Peer(pid, _) = ident else {
                    bail!("a message of the control plane from a non-peer connection")
                };
                let x = self.ext().context("this node keeps no control plane")?;
                Ok(Frame::new(Kind::Raft, id, x.raft(pid, f.body).await?))
            }
            Kind::HashOnly => bail!(HASH_ONLY_REMOVED),
            Kind::Owner => {
                let (req, tail): (OwnerReq, Bytes) = decode_owner(&f.body)?;
                if let OwnerReq::Peer { own } = req {
                    // a coordinator's `Control::Own`, its batch after the head
                    let Ident::Peer(..) = ident else {
                        bail!("an owner's batch to a peer from a non-peer connection")
                    };
                    let Control::Own {
                        stream,
                        epoch,
                        log,
                        gone,
                        acked,
                        ckpt,
                        ..
                    } = own
                    else {
                        bail!("a peer's owner request is a Control::Own")
                    };
                    let batch = Some(tail.to_vec());
                    let own = Control::Own {
                        stream,
                        epoch,
                        log,
                        batch,
                        gone,
                        acked,
                        ckpt,
                    };
                    return self.serve_control(own, id, ident).await;
                }
                self.allow(ident, Need::Write(req.stream()))?;
                if let OwnerReq::Fork { from, .. } = &req {
                    self.allow(ident, Need::Read(from))?;
                }
                let answer = crate::owner::serve(self, req, tail).await;
                Ok(Frame::new(Kind::Owner, id, answer))
            }
            k => bail!("unexpected frame {k:?}"),
        }
    }

    /// A peer's request about `stream` on its own account (its repair, its yield), served
    /// what is here; not a client's request it passed on, which arrives on the peer link as it
    /// came and is served as the client's: a node passes on only a stream it does not hold
    /// (`Ext::passes_on`), and repairs and yields only one it holds. A peer this node's list
    /// does not name for the stream is the client's door (the review of an earlier change: a contested
    /// batch reached a reader so; an owner log's fetch is never passed on). Limitation: by this
    /// node's list; a
    /// list change in flight serves either once as the other, until both lists agree.
    fn peer_own(&self, ident: Ident, stream: &str) -> bool {
        match ident {
            Ident::Peer(pid, _) => self.ext().is_none_or(|x| x.peer_holds(pid, stream)),
            _ => false,
        }
    }

    /// Answers a control request `serve` has allowed.
    pub(super) async fn serve_control(
        self: &Arc<Self>,
        c: Control,
        id: u64,
        ident: Ident,
    ) -> Result<Frame> {
        // a peer passed it on, and by this node's list the stream is not its own (the two
        // lists differ): an answer from here would say the stream is empty. What a peer asks
        // on its own account is answered with what is here: repair's fetches, and where the
        // stream ends (a delete counts its writers)
        let own = matches!(c, Control::FetchLog { .. } | Control::CursorAt { .. });
        if let Some(stream) = on_its_nodes(&c).filter(|s| !own && !self.holds(s)) {
            bail!("stream {stream:?} is not this node's by its list of nodes");
        }
        if let Control::Fetch { ids } = &c {
            let mut out = BytesMut::new();
            let streams: HashSet<&str> = ids.iter().map(|i| i.log.stream.as_str()).collect();
            for stream in streams {
                self.expire(stream, crate::store::now_ms());
            }
            for bid in ids {
                // (one that does not read is an error, not one this node lacks)
                if let Some(b) = self.store.try_get(bid).map_err(anyhow::Error::msg)? {
                    // (an owner log's batch is fetched as far as it is read, `owner_end`; a peer
                    // fetches what it holds, to yield, restore or scrub)
                    // (never passed on: `on_its_nodes`, so a peer's is its own)
                    let peer = matches!(ident, Ident::Peer(..));
                    if !peer && b.end_seq() > self.owner_end(&b.id.log) {
                        continue;
                    }
                    if out.len() + b.bytes.len() > MAX_FRAME_BYTES - 1024 {
                        break;
                    }
                    out.put_u32_le(b.bytes.len() as u32);
                    out.put_slice(&b.bytes);
                }
            }
            return Ok(Frame::new(Kind::Batches, id, out.freeze()));
        }
        if let Control::FetchLog {
            log,
            from_seq,
            max_bytes,
            times,
            end,
        } = &c
        {
            let max = (*max_bytes as usize).min(MAX_FRAME_BYTES / 2);
            let mut out = BytesMut::new();
            self.expire(&log.stream, crate::store::now_ms());
            // (a reader's stops at the first contested batch; a peer's repair takes it, settled
            // with its peers after: the Replication model's mesh/MC_contested_stalls, where a log
            // with two contents hidden, neither acknowledged, stalled for good)
            let batches = match self.peer_own(ident, &log.stream) {
                true => {
                    (self.store).log_batches_below(log, *from_seq, max, icecore_storage::Lsn::MAX)
                }
                false => self.log_batches_shared(log, *from_seq, max, icecore_storage::Lsn::MAX),
            };
            let batches = batches.map_err(anyhow::Error::msg)?;
            // An owner's fetch of an owner log is refused unless every number from it up to the
            // first batch answered (or the end the owner fetches to; with none named, the end of
            // the log here) is held here, or held as gone: the owner takes what the answer lacks
            // for this node's retention (`Owner::sync`'s `gone`), and the node it catches up
            // would hold a hole as gone and vouch for it to a hand-off (crates/models/src/
            // owned.rs, OwnedLists rules `source_says`, `whole_range`). An owner asks for what
            // this node holds (`passes_on` does not pass it on); a peer's fetch (repair's, an
            // older node's without `times` too) is answered with what is here.
            if log.writer == OWNER && !matches!(ident, Ident::Peer(..)) {
                let first = batches
                    .first()
                    .and_then(|(b, _)| Batch::parse(b.clone()).ok());
                let to = match (first.map(|b| b.id.first_seq), *end) {
                    (Some(f), e) => e.map_or(f, |e| e.min(f)),
                    (None, Some(e)) => e,
                    (None, None) => (self.store.frontier(log).high).max(from_seq + 1),
                };
                anyhow::ensure!(
                    self.store.past_gone(log, *from_seq) >= to,
                    "{log:?} is not held here from {from_seq} to {to}"
                );
            }
            for (b, _) in &batches {
                out.put_u32_le(b.len() as u32);
                out.put_slice(b);
            }
            // (a repair that asked: when each was accepted, which it logs it with)
            if *times {
                let ts: Vec<u64> = (batches.iter())
                    .map(|(_, lsn)| self.store.time_at(*lsn).unwrap_or(0))
                    .collect();
                let body = encode_timed_batches(&ts, &out);
                return Ok(Frame::new(Kind::TimedBatches, id, body));
            }
            return Ok(Frame::new(Kind::Batches, id, out.freeze()));
        }
        #[cfg(feature = "agents")]
        if let Control::ReadEvent { log, seq } = &c {
            anyhow::ensure!(
                *seq < self.owner_end(log),
                "{log:?} seq {seq} is not read here yet: its owner has not said it is acknowledged"
            );
            // what the node trimmed of a tier log is in the object store: the event's arena
            // is read from there on
            // (from the node first: an event it holds whole asks the store nothing, and
            // reads with the store away; `read_event` answers an event only if the node
            // holds it from its arena's start)
            let tier = self.uploader.is_some() && self.tier_class(&log.stream);
            let read = match self.read_event(log, *seq, None) {
                Ok(Ok(event)) => Ok(event),
                warm if !tier => warm?,
                _ => {
                    let cold = self.tier_pack(log).await?;
                    self.read_event(log, *seq, cold.as_ref())?
                }
            };
            return Ok(match read {
                Ok(event) => Frame::new(Kind::Batches, id, event.into()),
                Err(gone) => {
                    let none = serde_json::to_vec(&ControlResp::Event { gone })?;
                    Frame::new(Kind::ControlResp, id, none.into())
                }
            });
        }
        if let Control::ReadCursor {
            stream,
            cursor,
            max_bytes,
            times,
        } = &c
        {
            cursor_fits(cursor)?;
            let mut cursor = crate::store::cursor_from_wire(cursor.clone(), stream);
            self.owner_starts(stream, &mut cursor);
            let max = (*max_bytes as usize).min(MAX_FRAME_BYTES / 2);
            self.expire(stream, crate::store::now_ms());
            // (an owner log is read as far as its owner said, by one look: `owner_ends`)
            let end = self.owner_ends(stream);
            // (with when this node logged each, its record's time: 0 for a pack's)
            let cold = self.read_cursor_cold(stream, &cursor, max).await?;
            // read, kept and encoded off the runtime: a reader far behind reads its backlog
            // from absorbed segments, and copies it into its answer, a megabyte a time, on a
            // thread of its own, not on the one that serves the live feeds and the appends
            // (a reader catching up took 15% of a node's runtime thread)
            let (store, s, times) = (self.store.clone(), stream.clone(), *times);
            let (n, read, (kind, body)) = blocking(move || -> Result<_> {
                let batches = match cold {
                    Some((.., cold)) => cold.into_iter().map(|b| (b, 0)).collect(),
                    None => {
                        let read = store.read_logs_timed(&s, &cursor, max, None, &end);
                        read.map_err(anyhow::Error::msg)?.0
                    }
                };
                // (the reader's cursor is its own, moved by what it is sent: one held back is
                // asked for again until it is read)
                let (mut out, mut ts) = (BytesMut::new(), vec![]);
                for (b, t) in batches.iter().filter(|(b, _)| Self::is_readable(b, &end)) {
                    out.put_u32_le(b.len() as u32);
                    out.put_slice(b);
                    ts.push(*t);
                }
                let read = out.len();
                // (a reader that asked: when this node took each, its dedup window's time)
                Ok(match times {
                    true => (
                        ts.len(),
                        read,
                        (Kind::TimedBatches, encode_timed_batches(&ts, &out)),
                    ),
                    false => (ts.len(), read, (Kind::Batches, out.freeze())),
                })
            })
            .await??;
            // a node new to the stream may lack what its earlier nodes acknowledged: its
            // "nothing more" counts toward no reader's end (Placement rule `gained_unheard`:
            // crates/models/src/mesh_b.rs, MC_move_end_heard)
            // (and one that started looks first, `restart_looks`)
            if n == 0
                && let Some(x) = self.ext()
            {
                x.look().await;
            }
            ensure!(
                n > 0 || !self.ext().is_some_and(|x| x.unsettled(stream)),
                "this node says nothing more of stream {stream:?}: it is new to it since it last \
                 settled, has heard no peer since it started, or goes by its config's list of \
                 nodes and has not heard a majority of that list go by it"
            );
            self.count(stream, |c| c.read_bytes += read as u64);
            return Ok(Frame::new(kind, id, body));
        }
        let read = match &c {
            Control::Read { stream, .. } => Some(stream.clone()),
            _ => None,
        };
        if let Control::Inventory { format, .. } = c {
            // (0: a node before the binary format, which read JSON)
            ensure!(
                format == INVENTORY_FORMAT,
                "an inventory asked for in format {format}: this node answers in format \
                 {INVENTORY_FORMAT}"
            );
        }
        let resp = Bytes::from(self.control(c, ident).await?.encode()?);
        if let Some(stream) = read {
            self.count(&stream, |c| c.read_bytes += resp.len() as u64);
        }
        Ok(Frame::new(Kind::ControlResp, id, resp))
    }

    pub async fn control(self: &Arc<Self>, c: Control, ident: Ident) -> Result<ControlResp> {
        Ok(match c {
            Control::Status => {
                let _place = self.admin.acquire().await?;
                let node = self.clone();
                let status = move || {
                    #[cfg(any(test, feature = "test-util"))]
                    crate::panics::fault("status");
                    node.status()
                };
                ControlResp::Status(blocking(status).await?)
            }
            Control::Read {
                stream,
                from_time_us,
                limit,
            } => {
                #[cfg(any(test, feature = "test-util"))]
                crate::panics::fault(&format!("read {stream}"));
                self.expire(&stream, crate::store::now_ms());
                // (an owner log's events as far as it is read, taking none of the limit past
                // that, and its coverage no further, by one look)
                let end = self.owner_ends(&stream);
                let keep = |e: &Event| {
                    let log = LogId {
                        stream: e.stream.clone(),
                        writer: e.writer.clone(),
                        epoch: e.epoch,
                    };
                    e.seq < end(&log)
                };
                let (events, mut coverage) = (self.store)
                    .read_kept(&stream, from_time_us, limit.min(10_000) as usize, &keep)
                    .map_err(|e| anyhow!(e))?;
                for f in &mut coverage {
                    let end = end(&f.log);
                    (f.contiguous, f.high) = (f.contiguous.min(end), f.high.min(end));
                }
                ControlResp::Read { events, coverage }
            }
            Control::Scrub => {
                let (checked, damaged, restored, errors) = self.scrub().await?;
                ControlResp::Scrub {
                    checked,
                    damaged,
                    restored,
                    errors,
                }
            }
            Control::Streams {
                prefix,
                after,
                limit,
                local,
            } => {
                let (names, more) = self.streams(&prefix, &after, limit, local).await?;
                ControlResp::Streams { names, more }
            }
            c @ (Control::Repair
            | Control::Tenant { .. }
            | Control::Tenants
            | Control::Admit { .. }
            | Control::Placement
            | Control::Place { .. }
            | Control::Lacks { .. }
            | Control::Inventory { .. }) => {
                let x = self
                    .ext()
                    .context("an Enterprise request: this node is one node")?;
                return x.control(c, ident).await;
            }
            // (a cluster's node answers for a stream it holds: `Node::owned_control`)
            c @ (Control::Promise { .. } | Control::Own { .. } | Control::Owned { .. }) => {
                match self.ext() {
                    Some(x) => return x.control(c, ident).await,
                    None => self.owned_control(c).await?,
                }
            }
            c @ (Control::Scope { .. } | Control::ScopeOf { .. } | Control::Nodes { .. })
                if self.ext().is_some() =>
            {
                return self.ext().expect("a cluster").control(c, ident).await;
            }
            // (one node: it keeps no control plane, so it takes no key, and holds every stream)
            Control::Scope { .. } | Control::ScopeOf { .. } => ControlResp::Scope { scope: None },
            Control::Nodes { .. } => ControlResp::Nodes {
                nodes: vec![Member {
                    id: self.cfg.id,
                    domain: self.cfg.domain.clone(),
                    addr: String::new(),
                }],
                dedup: self.dedup_window(),
            },
            Control::Stored { prefix } => {
                let age = |n: &str| self.class(n)?.1.retention_ms;
                let (streams, bytes) = self.store.stored(&prefix, age, crate::store::now_ms())?;
                ControlResp::Stored { streams, bytes }
            }
            Control::Fetch { .. } | Control::ReadCursor { .. } | Control::FetchLog { .. } => {
                unreachable!()
            }
            #[cfg(feature = "agents")]
            Control::ReadEvent { .. } => unreachable!(),
            Control::Ends { stream } => {
                let (ends, newest) = self.store.ends(&stream)?;
                ControlResp::Ends {
                    ends: (ends.into_iter())
                        .map(|(l, (trimmed, end))| (l.writer, l.epoch, trimmed, end))
                        .collect(),
                    newest: newest.into_iter().collect(),
                }
            }
            Control::CursorAt { stream, time_ms } => {
                self.expire(&stream, crate::store::now_ms());
                let c = self.store.cursor_at(&stream, time_ms);
                ControlResp::Cursor {
                    order: vec![],
                    cursor: Some(crate::store::cursor_to_wire(&c, &stream)),
                    generation: 0,
                }
            }
            Control::Commit {
                group,
                stream,
                cursor,
                generation,
            } => {
                // (a position no read would take is refused now, not by every read after)
                cursor_fits(&cursor)?;
                // a commit is durable, replicated and kept in RAM, and a token that may only
                // read can make one: it names only writer logs its stream has here, so it
                // holds no more than the stream's writers put there
                if let Ident::Scoped(_) | Ident::Key(_) = ident {
                    // (positions are on every node, so any node takes the commit; the
                    // stream's writers are known to its nodes)
                    let has: HashSet<(String, u64)> = if self.holds(&stream) {
                        (self.store.frontiers(Some(&stream)).into_iter())
                            .map(|f| (f.log.writer, f.log.epoch))
                            .collect()
                    } else {
                        let end = Control::CursorAt {
                            stream: stream.clone(),
                            time_ms: u64::MAX,
                        };
                        let body = Bytes::from(serde_json::to_vec(&end)?);
                        let x = self.ext().context("a stream of no node")?;
                        let f = x
                            .forward(stream.clone(), Kind::Control, body, false)
                            .await?;
                        let end: ControlResp = serde_json::from_slice(&f.body)?;
                        let end = end.cursor().unwrap_or_default();
                        end.into_iter().map(|(w, e, _)| (w, e)).collect()
                    };
                    names_its_writers(&stream, &cursor, &has)?;
                }
                // a tenant's reader groups, at most its class's (`Class::position_groups_max`)
                if let Ident::Key(k) = &ident
                    && let Some(s) = self.ext().and_then(|x| x.scope(k))
                    && let Some(max) = s.class.position_groups_max
                {
                    self.groups_room(&s.prefix, &group, max)?;
                }
                self.commit_ranked(
                    &group,
                    &stream,
                    &crate::store::cursor_from_wire(cursor, &stream),
                    generation,
                )
                .await?;
                ControlResp::Committed
            }
            // (with its record's order: a client keeps the newest of several nodes' answers)
            Control::Position { group, stream } => match self.position_ordered(&group, &stream) {
                Some((o, generation, c)) => ControlResp::Cursor {
                    cursor: Some(crate::store::cursor_to_wire(&c, &stream)),
                    order: vec![o],
                    generation,
                },
                None => ControlResp::Cursor {
                    cursor: None,
                    order: vec![],
                    generation: 0,
                },
            },
            Control::Floor { stream } => ControlResp::Deleted {
                epoch: self.store.floor(&stream),
            },
            Control::Delete { stream } => {
                if let Some(x) = self.ext() {
                    return x.control(Control::Delete { stream }, ident).await;
                }
                ControlResp::Deleted {
                    epoch: self.delete_stream(&stream).await?,
                }
            }
            Control::DeleteOwned { stream, epoch } => {
                if let Some(x) = self.ext() {
                    return x
                        .control(Control::DeleteOwned { stream, epoch }, ident)
                        .await;
                }
                ControlResp::Deleted {
                    epoch: self.delete_owned(&stream, epoch).await?,
                }
            }
            Control::Latest { stream } => {
                // (a contested batch's puts, and what follows them in their log, read by no
                // one: `contest`. Limitation: a key whose newest put is one reads as none, the put
                // before it gone from the map; its other nodes' answers have it)
                let end = self.owner_ends(&stream);
                let readable = |o: &Order| {
                    let log = LogId {
                        stream: stream.clone(),
                        writer: o.1.clone(),
                        epoch: o.2,
                    };
                    o.3 < end(&log)
                };
                // an answer past one frame is never read (its client refuses the frame): said
                // so, before it is built
                let json = |m: &Compact| {
                    (m.iter().filter(|(_, (o, _, _))| readable(o)))
                        .map(|(k, (o, _, p))| latest_bytes(k, p, &o.1))
                        .sum::<u64>()
                };
                let big = (self.compact.lock().get(&stream)).map_or(0, json);
                anyhow::ensure!(
                    big <= MAX_FRAME_BYTES as u64,
                    "the newest values of {stream:?} are too large for Latest (about {big} \
                     bytes of answer, past a frame's {MAX_FRAME_BYTES}): read the stream from a \
                     consumer"
                );
                let (entries, order) =
                    (self.compact.lock().get(&stream)).map_or_else(Default::default, |m| {
                        m.iter()
                            .filter(|(_, (o, _, _))| readable(o))
                            .map(|(k, (o, _, p))| ((k.clone(), p.to_vec()), o.clone()))
                            .unzip()
                    });
                let floor = self.store.floor(&stream);
                ControlResp::Latest {
                    entries,
                    order,
                    floor,
                }
            }
        })
    }
}

/// At least the JSON one entry of a `Latest` answer takes, and not much more: up to 4 bytes a
/// key or value byte (`255,`), an order's three numbers and the entry's brackets (96), and its
/// writer's name.
pub(super) fn latest_bytes(k: &[u8], p: &[u8], writer: &str) -> u64 {
    4 * (k.len() + p.len()) as u64 + 96 + writer.len() as u64
}

/// Whether a read's answer holds no batch (`Kind::Batches` empty, or `Kind::TimedBatches` of
/// none).
pub(super) fn no_batches(f: &Frame) -> bool {
    match f.kind {
        Kind::Batches => f.body.is_empty(),
        Kind::TimedBatches => f.body.get(..4).is_some_and(|n| n == [0; 4]),
        _ => false,
    }
}
