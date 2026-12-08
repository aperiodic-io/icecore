//! The listeners, their connections, shutdown and drain.

use super::*;

impl LocalNode {
    /// What `ControlResp::Nodes` says of the node's dedup window: its length and its cap.
    pub fn dedup_window(&self) -> Option<(u64, u64)> {
        (self.cfg.dedup_window_ms).map(|w| (w, self.cfg.dedup_max_entries as u64))
    }

    pub async fn spawn_listeners(self: &Arc<Self>) -> Result<()> {
        self.listen(None).await
    }

    /// Stops the node in place, for another to open its data directory in this process (a
    /// restart): `stop`, then its WAL is closed (`Wal::close`), so the log's directory is free
    /// when this returns, whatever task still holds the node (`Node::shutdown` stops the
    /// control plane between the two).
    pub async fn shutdown(&self) {
        self.stop();
        self.wal.close();
    }

    /// The node takes no write, and its listeners close with every connection they took.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        for l in self.listeners.lock().drain(..) {
            l.abort();
        }
    }

    /// SIGTERM's drain (`sigterm`): the node takes no connection and no request more, and
    /// answers those it took, each connection closing once what it took is answered and
    /// written; then its log is synced (what write caching acknowledged is on its disk too).
    /// Returns once every listener and connection ended, with the sync's error, a storage
    /// fault (exit 70). The caller's deadline (`drain_timeout_ms`) bounds it: a client that
    /// takes no answer holds its connection.
    pub async fn drain(&self) -> Result<()> {
        self.draining.send_replace(true);
        // Limitation: polls the listeners every 10 ms; a JoinSet of them if a drain's end
        // must be known sooner
        while !self.listeners.lock().iter().all(|l| l.is_finished()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.wal.sync().await.map(drop)
    }

    /// Starts the node's listeners; `metrics`: the metrics port's, if it is open already.
    pub async fn listen(self: &Arc<Self>, metrics: Option<std::net::TcpListener>) -> Result<()> {
        // with the listeners: what they serve is what brings streams into RAM
        let node = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(node) = node.upgrade() {
                // over the budget and none could leave (they are the active segment's), or the
                // checkpoint failed (the pass reports that): a look sorts the streams in RAM
                // under the store's lock, so the next one waits longer
                node.look(crate::gate::available_memory());
                let left = node.relieve().await.unwrap_or(Some(0));
                drop(node);
                let wait = relief_wait(left);
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
        });
        if let Some(addr) = self.cfg.listen_metrics {
            let l = match metrics {
                Some(l) => tokio::net::TcpListener::from_std(l)?,
                None => tokio::net::TcpListener::bind(addr)
                    .await
                    .with_context(|| format!("bind metrics {addr}"))?,
            };
            // (a listener holds the node, and its cluster, while it listens)
            let (node, ext) = (self.clone(), self.ext());
            let task = tokio::spawn(async move {
                let _ext = ext;
                // (its requests' tasks go with it: `shutdown`)
                let mut conns = tokio::task::JoinSet::new();
                let room = Arc::new(Semaphore::new(METRICS_CONNS));
                let mut draining = node.draining.subscribe();
                loop {
                    let (s, _) = tokio::select! {
                        biased;
                        _ = draining.wait_for(|d| *d) => break,
                        s = retried(|| l.accept()) => s,
                    };
                    while conns.try_join_next().is_some() {}
                    // (past the bound a connection is closed at once: the port takes no token)
                    let Ok(permit) = room.clone().try_acquire_owned() else {
                        continue;
                    };
                    let node = node.clone();
                    conns.spawn(async move {
                        let served = tokio::time::timeout(METRICS_WAIT, node.serve_http(s));
                        match served.await {
                            Ok(Err(e)) => tracing::debug!("metrics request: {e}"),
                            Err(_) => {
                                tracing::debug!("metrics request: took over {METRICS_WAIT:?}")
                            }
                            Ok(Ok(())) => {}
                        }
                        drop(permit);
                    });
                }
                // (drained: the port closes, and the task ends with its connections)
                drop(l);
                while conns.join_next().await.is_some() {}
            });
            self.listeners.lock().push(task.abort_handle());
        }
        if let Some(addr) = self.cfg.listen_tcp {
            let l = crate::transport::TcpListener::bind(addr)
                .await
                .with_context(|| format!("bind {addr}"))?;
            let tls = match &self.cfg.tls {
                Some(t) => Some(crate::transport::acceptor(&t.cert, &t.key)?),
                None => None,
            };
            let how = if tls.is_some() { "tls" } else { "tcp" };
            tracing::info!(node = self.cfg.id, "{how} listening on {addr}");
            let (node, ext) = (self.clone(), self.ext());
            let task = tokio::spawn(async move {
                let _ext = ext;
                // (its connections' tasks go with it: `shutdown`)
                let mut conns = tokio::task::JoinSet::new();
                let room = Arc::new(Semaphore::new(node.cfg.max_conns));
                let mut draining = node.draining.subscribe();
                loop {
                    let (s, _) = tokio::select! {
                        biased;
                        _ = draining.wait_for(|d| *d) => break,
                        s = retried(|| l.accept()) => s,
                    };
                    while conns.try_join_next().is_some() {}
                    // (past `max_conns` a connection is closed at once, holding nothing; a
                    // peer gives its place back after its hello, `serve_conn`)
                    // Limitation: a connection is a peer's only once its hello says so, so a
                    // flood of connections that send none (each let go within 5 s, 10 s with
                    // TLS) can keep a peer's redial out meanwhile; a reserve for peers by
                    // address if that is seen
                    let Ok(permit) = room.clone().try_acquire_owned() else {
                        tracing::debug!("refused a connection: {} served", node.cfg.max_conns);
                        continue;
                    };
                    let _ = s.set_nodelay(true);
                    let (node, tls) = (node.clone(), tls.clone());
                    conns.spawn(async move {
                        let Some(tls) = tls else {
                            let (r, w) = s.into_split();
                            return node
                                .serve_conn(Box::new(r), Box::new(w), Some(permit))
                                .await;
                        };
                        // (a client that never finishes its handshake does not keep the task;
                        // one that does not speak TLS is closed here)
                        let hello = tokio::time::timeout(Duration::from_secs(5), tls.accept(s));
                        if let Ok(Ok(s)) = hello.await {
                            let (r, w) = tokio::io::split(s);
                            node.serve_conn(Box::new(r), Box::new(w), Some(permit))
                                .await
                        }
                    });
                }
                // (drained: the port closes, and the task ends with its connections)
                drop(l);
                while conns.join_next().await.is_some() {}
            });
            self.listeners.lock().push(task.abort_handle());
        }
        Ok(())
    }

    /// `place`: the connection's among `max_conns` (`listen`), which a peer gives back once
    /// its hello says it is one: its connections are as many as its work, not a client's.
    pub(super) async fn serve_conn(
        self: Arc<Self>,
        mut r: BoxRead,
        w: BoxWrite,
        place: Option<OwnedSemaphorePermit>,
    ) {
        let mut buf = BytesMut::new();
        let first = read_frame_max(&mut r, &mut buf, MAX_HELLO_BYTES);
        let hello = match tokio::time::timeout(Duration::from_secs(5), first).await {
            Ok(Ok(Some(f))) if f.kind == Kind::Hello => f,
            _ => return,
        };
        let ident = match self.authenticate(&hello.body) {
            Ok(i) => i,
            Err(e) => {
                tracing::warn!("rejected connection: {e}");
                self.requests[HELLO][3].fetch_add(1, Ordering::Relaxed);
                return;
            }
        };
        self.requests[HELLO][0].fetch_add(1, Ordering::Relaxed);
        let role = matches!(ident, Ident::Peer(..)) as usize;
        let _place = place.filter(|_| role == 0);
        self.connections[role].fetch_add(1, Ordering::Relaxed);
        // (a client that takes none of its answers is dropped: `write_timeout_ms`)
        let after = Duration::from_millis(self.cfg.write_timeout_ms.max(1));
        let w = Box::new(crate::stalled::Stalled::new(w, after));
        self.clone().serve_frames(r, buf, w, hello, ident).await;
        self.connections[role].fetch_sub(1, Ordering::Relaxed);
    }

    /// A connection's frames after its hello.
    async fn serve_frames(
        self: Arc<Self>,
        mut r: BoxRead,
        mut buf: BytesMut,
        w: BoxWrite,
        hello: Frame,
        ident: Ident,
    ) {
        let (tx, rx) = mpsc::channel::<Frame>(4096);
        let meter = Meter::new(CONN_OUT_BYTES);
        let tx = Out::metered(tx, meter.clone());
        let writer = tokio::spawn(async move {
            let _ = write_loop_metered(w, rx, Some(meter)).await;
        });
        // (a connection's task cut short by `shutdown` ends its writes too: the socket closes,
        // and a feed on it ends with it. Otherwise its writer finishes what is queued)
        let _writer = Stopping(self.stopped.clone(), writer.abort_handle());
        // (the protocol this node speaks, to a peer and a client alike: a client of a version
        // before it reads no body)
        let speaks = Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes());
        let ack = Frame::new(Kind::Ack, hello.req_id, speaks);
        let _ = tx.send(ack, &mut None).await;
        // (a connection whose hello says no protocol with times, a relay of a version before
        // them among others, is answered a read's batches without them: an earlier change)
        let timed = serde_json::from_slice::<Hello>(&hello.body)
            .ok()
            .and_then(|h| h.protocol)
            .is_some_and(|p| p >= TIMED_PROTOCOL);
        let admitted = &self.admitted[matches!(ident, Ident::Peer(..)) as usize];
        let per_conn = Arc::new(Semaphore::new(4096));
        // live feeds are not requests: each is a task that walks the node's log for as long as
        // its connection lives, so a connection carries a bounded number of them
        let feeds = Arc::new(Semaphore::new(MAX_FEEDS_PER_CONN));
        // a feed ends with its connection: its task is stopped when this returns, not when it
        // next has a batch to send (a feed of an idle stream would never find out, and one
        // carried for another node would keep that node's feed too)
        let mut feeding = tokio::task::JoinSet::new();
        // the feeds of several streams open on this connection, by req_id: a change of one's set
        // is sent on its req_id (`Kind::SubscribeMany`)
        let mut many: HashMap<u64, mpsc::Sender<Frame>> = HashMap::new();
        let mut draining = self.draining.subscribe();
        loop {
            // (room for a frame's bytes before they are read: its sender waits for it, and the
            // next frame is not read until then; a drain takes none after it began)
            let read = tokio::select! {
                biased;
                _ = draining.wait_for(|d| *d) => break,
                // (its writer ended: the client took nothing for `write_timeout_ms`, or left)
                () = tx.closed() => break,
                read = read_frame_admitted(&mut r, &mut buf, admitted) => read,
            };
            let (f, body) = match read {
                Ok(Some(f)) => f,
                _ => break,
            };
            // a stopped node answers nothing: its listener's abort reaches this task when the
            // runtime gets to it, after `shutdown` has returned
            if self.stopped.load(Ordering::Acquire) {
                break;
            }
            // (a feed's request is parsed and let go: its room with it)
            let body = body.filter(|_| !matches!(f.kind, Kind::Subscribe | Kind::SubscribeMany));
            // a client's compressed blocks are decompressed before they are acknowledged
            // (`client_refuses`): the request holds what they decompress to as well, taken with
            // nothing held (two that held their bytes and waited for more could hold the whole
            // budget between them, for good)
            let raw = decompressed_bytes(&f, ident);
            let body = match raw {
                0 => body,
                _ => {
                    drop(body);
                    admitted.admit(13 + f.body.len() + raw).await
                }
            };
            if f.kind == Kind::SubscribeMany {
                many.retain(|_, c| !c.is_closed());
                if let Some(changes) = many.get(&f.req_id) {
                    // (its feed reads them in order; one that ended takes none)
                    let _ = changes.send(f).await;
                    continue;
                }
                let (node, tx, id) = (self.clone(), tx.clone(), f.req_id);
                match feeds.clone().try_acquire_owned() {
                    Ok(permit) => {
                        while feeding.try_join_next().is_some() {}
                        let (changes, rx) = mpsc::channel(16);
                        many.insert(id, changes);
                        feeding.spawn(async move {
                            node.many_feed(f, ident, tx, rx).await;
                            drop(permit);
                        });
                    }
                    Err(_) => {
                        let e =
                            format!("more than {MAX_FEEDS_PER_CONN} live feeds on a connection");
                        let _ = tx
                            .send(Frame::new(Kind::Error, id, Bytes::from(e)), &mut None)
                            .await;
                    }
                }
                continue;
            }
            if f.kind == Kind::Subscribe {
                let (node, tx, id) = (self.clone(), tx.clone(), f.req_id);
                match feeds.clone().try_acquire_owned() {
                    Ok(permit) => {
                        while feeding.try_join_next().is_some() {} // (those that ended)
                        feeding.spawn(async move {
                            node.push_loop(f, ident, tx).await;
                            drop(permit);
                        });
                    }
                    Err(_) => {
                        let e =
                            format!("more than {MAX_FEEDS_PER_CONN} live feeds on a connection");
                        let e = Frame::new(Kind::Error, id, Bytes::from(e));
                        let _ = tx.send(e, &mut None).await;
                    }
                }
                continue;
            }
            let Ok(permit) = per_conn.clone().acquire_owned().await else {
                break;
            };
            debug_assert!(body.is_some(), "the node's meters are never closed");
            let node = self.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let id = f.req_id;
                let (resp, mut room) = match node.answer(f, ident, body, &tx).await {
                    Ok(r) => r,
                    Err(e) => (
                        Frame::new(Kind::Error, id, Bytes::from(e.to_string())),
                        None,
                    ),
                };
                let _ = tx.send(untimed_answer(resp, timed), &mut room).await;
                drop(permit);
            });
        }
        // a drain closes the connection once what it took is answered and written: the writer
        // ends with the last sender, the requests' (its feeds end here)
        if *draining.borrow() {
            drop((tx, many));
            feeding.shutdown().await;
            let _ = writer.await;
            // (and what the client sent since is read and let go, a second at most, its end
            // of the socket closed by now: a socket closed with bytes unread is reset, and the
            // answers it has not yet sent go with it)
            let mut sink = tokio::io::sink();
            let rest = tokio::io::copy(&mut r, &mut sink);
            let _ = tokio::time::timeout(Duration::from_secs(1), rest).await;
        }
    }
}
