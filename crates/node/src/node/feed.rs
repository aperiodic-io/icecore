//! Live feeds (`push_loop`).

use super::*;

impl LocalNode {
    /// Whether a live feed goes on (the KeyLease model in crates/models/src/control.rs, Push): a feed opened with a
    /// tenant's key is a request for as long as its connection lives, so the key is asked for
    /// again before the feed reads what it will push, and a key that is refused (revoked,
    /// expired, its tenant deleted, the node's copy not confirmed within the lease) ends the
    /// feed with that refusal, sent from the room the feed holds (`room`) so that it does not
    /// wait for more. What was read before the answer changed may still arrive. A
    /// token of the config is what it was when the feed began: nothing is asked.
    pub async fn feed_goes_on(
        &self,
        ident: Ident,
        stream: &str,
        req_id: u64,
        tx: &Out,
        room: &mut Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> bool {
        let Ident::Key(_) = ident else { return true };
        let Err(e) = self.allow(ident, Need::Read(stream)) else {
            return true;
        };
        let e = Frame::new(Kind::Error, req_id, Bytes::from(e.to_string()));
        let _ = tx.send(e, room).await;
        false
    }
}

impl LocalNode {
    /// A live feed of one stream from a reader's position (`Kind::Subscribe`): carried for a
    /// stream another node holds (`Ext::relay_feed`), else `cursor_feed`. A request without a
    /// stream and a cursor is refused (`Subscribe::decode`): there is no feed of the node's log.
    pub async fn push_loop(self: Arc<Self>, req: Frame, ident: Ident, tx: impl Into<Out>) {
        let tx: Out = tx.into();
        let sub = Subscribe::decode(&req.body).and_then(|sub| {
            self.allow(ident, Need::Read(&sub.stream))?;
            cursor_fits(&sub.cursor)?;
            Ok(sub)
        });
        let traffic = self.traffic(ident);
        let Subscribe { stream, cursor } = match sub {
            Ok(s) => s,
            Err(e) => {
                let result = 1 + e.to_string().starts_with("forbidden") as usize;
                self.requests[SUBSCRIBE][result].fetch_add(1, Ordering::Relaxed);
                if let Some(t) = traffic {
                    t.refused.fetch_add(1, Ordering::Relaxed);
                }
                let e = Frame::new(Kind::Error, req.req_id, Bytes::from(e.to_string()));
                let _ = tx.send(e, &mut None).await;
                return;
            }
        };
        self.requests[SUBSCRIBE][0].fetch_add(1, Ordering::Relaxed);
        if let Some(x) = self.ext().filter(|x| x.passes_on(ident, &stream)) {
            // (as this version writes it, which a holder of the protocol before takes too)
            let sub = Subscribe {
                stream: stream.clone(),
                cursor,
            };
            let req = Frame::new(
                req.kind,
                req.req_id,
                serde_json::to_vec(&sub).unwrap().into(),
            );
            return x.relay_feed(stream, req, ident, tx).await;
        }
        // (a peer carries a client's feed here, and the stream is not this node's by its
        // own list: a feed from here would never carry anything)
        if !self.holds(&stream) {
            let e = format!("stream {stream:?} is not this node's by its list of nodes");
            let e = Frame::new(Kind::Error, req.req_id, e.into());
            let _ = tx.send(e, &mut None).await;
            return;
        }
        self.expire(&stream, crate::store::now_ms());
        self.cursor_feed(&stream, cursor, req.req_id, ident, traffic, tx)
            .await
    }

    /// One read of a member of a live feed from `pos` (`many_feed`): the batches of `stream`
    /// there sent from `room`, each writer log in sequence from its live start (`live`,
    /// `in_log_order`). `pos` moves past what it read, and
    /// past the LSNs of other streams' batches. A batch that does not read ends the feed, and its
    /// reader asks again from where it is, of this node or another (`TailWatch`, `StopAtDamage`).
    #[allow(clippy::too_many_arguments)]
    async fn feed_read(
        &self,
        stream: &str,
        pos: &mut u64,
        live: &mut Live,
        gate: &mut Gate,
        req_id: u64,
        traffic: Option<&Traffic>,
        tx: &Out,
        room: &mut Option<OwnedSemaphorePermit>,
    ) -> Read {
        let (batches, next) = match self.store.tail_raw(*pos, Some(stream), 1 << 20) {
            Ok(read) => read,
            Err(e) => {
                let _ = tx
                    .send(Frame::new(Kind::Error, req_id, e.into()), &mut None)
                    .await;
                return Read::Ended;
            }
        };
        let moved = next != *pos;
        *pos = next;
        // (owner logs go by sequence, as far as they are read: `owner_due`)
        let batches: Vec<_> = (batches.into_iter())
            .filter(|b| b.0.writer != OWNER)
            .collect();
        let due = match self.owner_due(stream, gate) {
            Ok(due) => due,
            Err(e) => {
                let _ = tx
                    .send(Frame::new(Kind::Error, req_id, e.into()), &mut None)
                    .await;
                return Read::Ended;
            }
        };
        // (a contested batch settled since: what its log held behind it, sent first below)
        let mut freed = {
            let (start, next, held) = &mut *live;
            self.settled_held(*start, next, held)
        };
        let sent = !due.is_empty();
        for (stream_name, b) in due {
            if let Some(t) = traffic {
                t.sent_bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
            }
            self.count(&stream_name, |c| c.read_bytes += b.len() as u64);
            if !tx.send(Frame::new(Kind::Push, req_id, b), room).await {
                return Read::Ended;
            }
        }
        // (an owner log's backlog is sent a read's worth at a time: one sent reads again, and
        // does not wait for the next wake-up: an earlier change's review, finding 1)
        if batches.is_empty() && freed.is_empty() && sent {
            return Read::Sent;
        }
        if batches.is_empty() && freed.is_empty() {
            return if moved { Read::Moved } else { Read::Nothing };
        }
        for item in std::iter::once(None).chain(batches.into_iter().map(Some)) {
            let (stream_name, b, then) = match item {
                None => (stream.to_string(), None, std::mem::take(&mut freed)),
                Some((log, first_seq, end_seq, bytes)) => {
                    let stream_name = log.stream.clone();
                    let (start, next, held) = &mut *live;
                    let (b, then) =
                        self.in_log_order(*start, next, held, log, first_seq, end_seq, bytes);
                    // past `max_held_batches_per_feed` behind gaps: ended, not grown (finding
                    // 9); its client opens it again from its cursor. Limitation: counted over
                    // every held log, only when a batch was held
                    let max = self.cfg.max_held_batches_per_feed;
                    let count = || held.values().map(|h| h.len() as u64).sum::<u64>();
                    if b.is_none() && count() > max {
                        let why = format!(
                            "a feed of {stream_name:?} holds more than max_held_batches_per_feed \
                             ({max}) batches behind gaps in its writer logs; open it again"
                        );
                        tracing::warn!("{why}");
                        let _ =
                            (tx.send(Frame::new(Kind::Error, req_id, why.into()), &mut None)).await;
                        return Read::Ended;
                    }
                    (stream_name, b, then)
                }
            };
            // what it releases is read as it is sent: a log's backlog behind a gap is never in
            // memory at once
            let then = then.into_iter().map(|id| self.store.try_get_raw(&id));
            // (one gone since is passed over; one that does not read ends the feed)
            let all = std::iter::once(Ok(b)).chain(then);
            for b in all.filter_map(Result::transpose) {
                let b = match b {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = tx
                            .send(Frame::new(Kind::Error, req_id, e.into()), &mut None)
                            .await;
                        return Read::Ended;
                    }
                };
                if let Some(t) = traffic {
                    t.sent_bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
                }
                self.count(&stream_name, |c| c.read_bytes += b.len() as u64);
                if !tx.send(Frame::new(Kind::Push, req_id, b), room).await {
                    return Read::Ended;
                }
            }
        }
        Read::Sent
    }

    /// The batches of the owner logs of `stream` a live feed is
    /// due to send: of each, by sequence from where it last sent (where the feed joined it,
    /// `owner_gate`; else its start) as far as readers read it (`owner_end`), up to a gap. They go
    /// so, not in the node's log order: an owner log can land out of order (a node caught up
    /// behind an append), and is read only as far as its owner says is acknowledged, which a
    /// request with no batch moves (`acked`, which wakes the feeds). A log the feed did not
    /// place as it joined (`owner_gate`) goes from its run's start. (A batch that ends where
    /// the feed is never comes: `log_batches` gives none ending at or before where it reads
    /// from, and batches are never empty; so `end_seq() >= at` there is `> at`.)
    fn owner_due(&self, stream: &str, gate: &mut Gate) -> Result<Vec<(String, Bytes)>, String> {
        let mut out = vec![];
        for (log, start, end) in self.owner_logs(stream) {
            let at = gate.entry(log.clone()).or_insert(start); // (unplaced: `owner_gate`)
            if *at >= end {
                continue;
            }
            for b in self.store.log_batches(&log, *at, 1 << 20)? {
                let x = Batch::parse(b.clone()).map_err(|e| e.to_string())?;
                // (what retention took is passed over, F1-2; any other gap waits)
                if x.id.first_seq > *at && self.store.trimmed(&log, *at) {
                    *at = x.id.first_seq;
                }
                if x.id.first_seq > *at || x.end_seq() > end {
                    break;
                }
                // (one that ends where the feed is was sent: the feed never goes back)
                if x.end_seq() > *at {
                    *at = x.end_seq();
                    out.push((log.stream.clone(), b));
                }
            }
        }
        Ok(out)
    }

    /// The owner logs of `stream`, each with where its run starts
    /// (where its owner took over) and where readers stop in it now (`owner_end`).
    fn owner_logs(&self, stream: &str) -> Vec<(LogId, u64, u64)> {
        let logs: Vec<(LogId, u64)> = {
            let c = self.committed.lock();
            let owned = c.iter().filter(|(s, _)| s.as_str() == stream);
            (owned.flat_map(|(s, (runs, _))| {
                runs.iter().map(|r| {
                    let log = LogId {
                        stream: s.clone(),
                        writer: OWNER.into(),
                        epoch: r.0,
                    };
                    (log, r.1)
                })
            }))
            .collect()
        };
        (logs.into_iter())
            .map(|(log, start)| {
                let end = self.owner_ends(&log.stream)(&log);
                (log, start, end)
            })
            .collect()
    }

    /// Where a live feed that joins stands in each owner log (`owner_due`): where it joined the
    /// log (`live`), and no further than the mark, past which it holds what the mark frees
    /// later; a log new since, from its run's start. `marks` is `owner_logs` read before the
    /// live start (`MultiFeed`'s `OwnerJoin`, rule `mark_first`): read after, an ack between
    /// the two reads was taken as where the feed joined, and what it freed was never sent;
    /// read before, the mark is at most what it was at the live start, so the feed errs
    /// towards sending. The feed places them as it joins, before it is answered (rule
    /// `place_at_join`): placed at its first read, an ack once it was answered was taken so.
    fn owner_gate(live: &Live, marks: Vec<(LogId, u64, u64)>) -> Gate {
        (marks.into_iter())
            .map(|(log, start, end)| {
                let next = live.1.get(&log).copied();
                let at = next.map_or(0, |next| next.min(end)).max(start);
                (log, at)
            })
            .collect()
    }

    /// A live feed of a set of streams (`MultiFeed` in `crates/models`), opened by `first`
    /// and changed by the frames that come on its req_id (`changes`). Each member is fed as a
    /// live feed of it alone is (`push_loop`): from its live start, each writer log in sequence,
    /// a key asked for again before each read, and it reads only the members its wake-up marked
    /// (`Store::watch_many`), so a wake costs what is ready, not the size of the set.
    /// - `start_at_add`: a member's live start is taken as its add is applied, and the answer
    ///   (`FeedChanged`) goes on the wire before anything of it.
    /// - `wake_on_add` / `arm_first`: `WatchMany::add` marks it, and it is registered before it
    ///   is read.
    /// - `send_checks_generation`: changes are applied between two reads, on this task, so no
    ///   batch read of a member is sent after its remove's answer.
    ///
    ///
    /// A member the node does not hold is carried by one of its nodes (`Ext::relay_many`,
    /// MultiRelay), which answers its changes: a change is answered in parts, this node's and
    /// each carrying node's, each naming its streams.
    pub async fn many_feed(
        self: Arc<Self>,
        first: Frame,
        ident: Ident,
        tx: Out,
        mut changes: mpsc::Receiver<Frame>,
    ) {
        let req_id = first.req_id;
        let mut feed = self.store.watch_many();
        let mut members: HashMap<String, (u64, Live, Gate)> = HashMap::new();
        // the members carried by other nodes, once there is one
        type Relay = (
            mpsc::Sender<SubscribeMany>,
            tokio::task::JoinHandle<Option<String>>,
        );
        let mut relay: Option<Relay> = None;
        // (it ended its part: the feed ends, and says so)
        let end = async |relay: Option<Relay>| {
            if let Some((_, ended)) = relay
                && let Ok(Some(why)) = ended.await
            {
                let _ = tx
                    .send(Frame::new(Kind::Error, req_id, why.into()), &mut None)
                    .await;
            }
        };
        let mut change = Some(first);
        loop {
            // (a relay that ended its part, while the members here keep the feed busy)
            if relay.as_ref().is_some_and(|(r, _)| r.is_closed()) {
                return end(relay).await;
            }
            // the changes that came, between two reads
            while let Some(f) = change.take().or_else(|| changes.try_recv().ok()) {
                let Ok(c) = serde_json::from_slice::<SubscribeMany>(&f.body) else {
                    let e = Frame::new(Kind::Error, req_id, "not a feed's change".into());
                    let _ = tx.send(e, &mut None).await;
                    return;
                };
                let mut done = FeedChanged::default();
                let mut carried = SubscribeMany::default();
                let passed = |s: &str| self.ext().filter(|x| x.passes_on(ident, s));
                for stream in c.remove {
                    if members.remove(&stream).is_some() {
                        feed.remove(&stream);
                    } else if passed(&stream).is_some() {
                        carried.remove.push(stream);
                        continue;
                    }
                    done.removed.push(stream);
                }
                for stream in c.add {
                    if members.contains_key(&stream) {
                        done.added.push(stream);
                        continue;
                    }
                    let refused = if let Err(e) = self.allow(ident, Need::Read(&stream)) {
                        Some(e.to_string())
                    } else if passed(&stream).is_some() {
                        carried.add.push(stream);
                        continue;
                    } else if !self.holds(&stream) {
                        // (a peer carries a client's feed here, and the stream is not this
                        // node's by its own list: a feed from here would never carry anything)
                        Some(format!("stream {stream:?} is not this node's"))
                    } else {
                        None
                    };
                    if let Some(why) = refused {
                        done.refused.push((stream, why));
                        continue;
                    }
                    self.expire(&stream, crate::store::now_ms());
                    let marks = self.owner_logs(&stream); // (first: `owner_gate`)
                    let (pos, next) = self.store.live_start(Some(&stream));
                    feed.add(&stream);
                    let live = (pos, next, HashMap::new());
                    let gate = Self::owner_gate(&live, marks);
                    members.insert(stream.clone(), (pos, live, gate));
                    done.added.push(stream);
                }
                self.requests[SUBSCRIBE][0].fetch_add(1, Ordering::Relaxed);
                let carries = carried != SubscribeMany::default();
                if carries {
                    if relay.is_none()
                        && let Some(x) = self.ext()
                    {
                        let (to, from) = mpsc::channel(4);
                        let ended = tokio::spawn(x.relay_many(req_id, ident, tx.clone(), from));
                        relay = Some((to, ended));
                    }
                    // (the relay gone: it ended its part, which the loop's next turn says)
                    let (to, _) = relay.as_ref().expect("a relay");
                    let _ = to.send(carried).await;
                }
                if carries && done == FeedChanged::default() {
                    continue;
                }
                let body = Bytes::from(serde_json::to_vec(&done).expect("json"));
                if !tx
                    .send(Frame::new(Kind::ControlResp, req_id, body), &mut None)
                    .await
                {
                    return;
                }
            }
            // the members marked since the feed last looked
            let ready = feed.take_ready();
            if ready.is_empty() {
                self.feed_idles.fetch_add(1, Ordering::Relaxed);
                let relayed = async {
                    match &relay {
                        Some((r, _)) => r.closed().await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    () = feed.notify().notified() => {
                        // (`feed_wake_batch_ms`: the members that wake meanwhile are read in the
                        // same pass, `a_feed_woken_from_idle_waits_its_linger_and_reads_what_
                        // woke_meanwhile`)
                        if let Some(ms) = std::num::NonZeroU64::new(self.cfg.feed_wake_batch_ms) {
                            tokio::time::sleep(Duration::from_millis(ms.get())).await;
                        }
                    }
                    f = changes.recv() => match f {
                        Some(f) => change = Some(f),
                        None => return, // (its connection ended)
                    },
                    () = tx.closed() => return,
                    () = relayed => {}
                    // (its key asked for again with nothing to push, as a feed of one stream's:
                    // a key refused ends it within seconds, the KeyLease model in crates/models/src/control.rs, Push;
                    // a key is refused for every stream, so one member's check says)
                    () = key_asked_again(ident) => {
                        if let Some(stream) = members.keys().next()
                            && !self.feed_goes_on(ident, stream, req_id, &tx, &mut None).await
                        {
                            return;
                        }
                    }
                }
                continue;
            }
            // (a member let go has no mark: `WatchMany::remove`)
            for stream in ready {
                let (pos, live, gate) = members
                    .get_mut(&stream)
                    .expect("a marked stream is a member");
                loop {
                    let mut room = tx.room(FEED_READ).await;
                    if !self
                        .feed_goes_on(ident, &stream, req_id, &tx, &mut room)
                        .await
                    {
                        return;
                    }
                    let traffic = self.traffic(ident);
                    let read =
                        self.feed_read(&stream, pos, live, gate, req_id, traffic, &tx, &mut room);
                    match read.await {
                        Read::Ended => return,
                        Read::Moved => continue,
                        Read::Nothing => break,
                        // a read a member a wake: one with more is read again after the others
                        Read::Sent => {
                            feed.again(&stream);
                            break;
                        }
                    }
                }
            }
        }
    }

    /// A live feed of `stream` from a reader's position: what a cursor read from it gives
    /// (`Store::read_cursor`: per writer log in sequence, nothing skipped), then the same
    /// again whenever the stream has more (the CursorFeed model in crates/models/src/livefeed.rs). It reads its
    /// stream's batches and never the node's log, and of them only the logs with news since
    /// its last read (`Store::news`): a wake costs what changed, not every writer start the
    /// stream had. While it waits it costs the node a map entry (`Store::watch`). The reader
    /// keeps its own position (the end of the last batch it received, per writer log), so a
    /// feed lost with its connection or its node is opened again from there on any node.
    async fn cursor_feed(
        &self,
        stream: &str,
        cursor: WireCursor,
        req_id: u64,
        ident: Ident,
        traffic: Option<&Traffic>,
        tx: Out,
    ) {
        let mut cursor = crate::store::cursor_from_wire(cursor, stream);
        let mut news = crate::store::News::default();
        let mut watch = self.store.watch(stream);
        // An empty push confirms the feed: the client's subscribe waits for it. (A connection
        // that is gone ends the feed at its first send.)
        let confirm = Frame::new(Kind::Push, req_id, Bytes::new());
        let mut open = tx.send(confirm, &mut None).await;
        while open {
            // room for what it reads, before it reads: a feed whose connection takes nothing
            // waits here holding nothing
            let mut room = tx.room(CURSOR_FEED_READ).await;
            // registered before the read (ArmFirst): a batch readable after the read has
            // fired this
            let notified = watch.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self
                .feed_goes_on(ident, stream, req_id, &tx, &mut room)
                .await
            {
                return;
            }
            // the stream is no longer this node's (a newer list of nodes, `adopt_list`, which
            // wakes the feeds): its batches land elsewhere from now on, so the feed ends and
            // says so, and its reader opens another from its position (the
            // CursorFeed model, EndOnMove). A feed carried for another node ends the same way.
            if !self.holds(stream) {
                let e = format!("stream {stream:?} is not this node's by its list of nodes");
                let _ = tx
                    .send(Frame::new(Kind::Error, req_id, e.into()), &mut None)
                    .await;
                return;
            }
            // (a feed open for longer than the stream's age limit serves nothing past it)
            self.expire(stream, crate::store::now_ms());
            self.owner_starts(stream, &mut cursor);
            // (one look at where its owner logs are read to, for all of this pass)
            let end = self.owner_ends(stream);
            // (after the wake-up is armed: news after this wakes it, CursorNews's MarkAtPick)
            let logs = self.store.news(stream, &cursor, &mut news);
            let (batches, moved) = match self
                .read_cursor_cold(stream, &cursor, CURSOR_FEED_CHUNK)
                .await
            {
                Ok(Some((log, next, cold))) => (cold, vec![(log, next)]),
                Ok(None) => {
                    let chunk = CURSOR_FEED_CHUNK;
                    match (self.store).read_logs(stream, &cursor, chunk, Some(&logs), &end) {
                        Ok(read) => read,
                        // a batch that does not read: the feed ends, and says so, and its reader
                        // asks again from its position, of this node or another (`read_batch`)
                        Err(e) => {
                            let error = Frame::new(Kind::Error, req_id, e.into());
                            let _ = tx.send(error, &mut None).await;
                            return;
                        }
                    }
                }
                // the store did not answer: the feed ends, and its reader asks again
                Err(_) => return,
            };
            cursor.extend(moved);
            // (an owned stream is not tiered: the cold read is a writer's)
            let batches = Self::readable(batches, &end);
            if batches.is_empty() {
                drop(room);
                self.feed_idles.fetch_add(1, Ordering::Relaxed);
                // Caught up: the batches newly readable come from the ring (`Watch::live`, pushed
                // by `Store::mark_durable`), without the store's lock or a read. Anything else
                // that changes what a read gives (a replace, a delete, a move, a gap closed out
                // of order) fires `notified`, which beats the ring: what it holds may be gone
                // (the LivePush model in crates/models/src/livefeed.rs, WakeFirst). A lagged
                // ring (LagReads), a batch past the cursor's next (GapReads), an owner log and
                // a batch past its log's cap (CapEach) go back to the store's read too. (Not
                // retention: what comes from the ring is the stream's newest batch, which a feed
                // that read it before `expire` sends too.)
                while open {
                    let item = tokio::select! {
                        biased;
                        _ = &mut notified => break,
                        () = tx.closed() => return,
                        () = key_asked_again(ident) => break,
                        res = watch.live.recv() => match res {
                            Ok(b) => b,
                            Err(_) => break,
                        },
                    };
                    let expected = icecore_wire::cursor::position(&cursor, &item.log).unwrap_or(0);
                    if item.end_seq <= expected {
                        continue;
                    }
                    if item.log.writer == OWNER
                        || item.first_seq != expected
                        || item.end_seq > self.owner_end(&item.log)
                    {
                        break;
                    }
                    let mut room = tx.room(item.bytes.len()).await;
                    if !self
                        .feed_goes_on(ident, stream, req_id, &tx, &mut room)
                        .await
                    {
                        return;
                    }
                    if !self.holds(stream) {
                        let e =
                            format!("stream {stream:?} is not this node's by its list of nodes");
                        let _ = tx
                            .send(Frame::new(Kind::Error, req_id, e.into()), &mut None)
                            .await;
                        return;
                    }
                    cursor.insert(item.log, item.end_seq);
                    if let Some(t) = traffic {
                        t.sent_bytes
                            .fetch_add(item.bytes.len() as u64, Ordering::Relaxed);
                    }
                    self.count(stream, |c| c.read_bytes += item.bytes.len() as u64);
                    let push = Frame::new(Kind::Push, req_id, item.bytes);
                    open = tx.send(push, &mut room).await;
                }
                continue;
            }
            for bytes in batches {
                if let Some(t) = traffic {
                    t.sent_bytes
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                }
                self.count(stream, |c| c.read_bytes += bytes.len() as u64);
                let push = Frame::new(Kind::Push, req_id, bytes);
                open = open && tx.send(push, &mut room).await;
            }
        }
    }
}
