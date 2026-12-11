//! Reads: listing, digests, tails, seeks and reads of a stream.

use super::*;

impl Http {
    /// The names of the streams under `prefix` that hold something, a page of `limit` after
    /// `after`, as the list route answers: within `tenant`'s scope, and a tenant of one prefix
    /// need not say it.
    pub(crate) async fn list_as(
        &self,
        tenant: &Tenant,
        prefix: Option<String>,
        after: &str,
        limit: u32,
    ) -> Result<serde_json::Value, Refusal> {
        let prefix = match (prefix, &tenant.cfg.prefixes[..]) {
            (Some(p), _) => p,
            (None, [only]) => only.clone(),
            (None, _) => return refuse(StatusCode::BAD_REQUEST, "which prefix"),
        };
        scoped(
            tenant.cfg.allows(icecore_node::node::Need::List(&prefix)),
            &prefix,
        )?;
        match self.client.streams_page(&prefix, after, limit).await {
            Ok((streams, more)) => Ok(serde_json::json!({ "streams": streams, "more": more })),
            Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
        }
    }

    /// `stream`'s history as a digest (`chain`), on `tenant`'s behalf, as the digest route
    /// answers: within its scope, holding a tail's place while it reads, `digest_bytes` at
    /// most; the digest covers what it read, to its position.
    /// Limitation: a stream past DIGEST_BYTES is digested in part; a digest extended from a
    /// saved one's position and heads if long streams need whole digests
    pub(crate) async fn digest_as(
        &self,
        tenant: &Tenant,
        stream: &str,
    ) -> Result<serde_json::Value, Refusal> {
        scoped(tenant.cfg.reads(stream), stream)?;
        let _place = self.tail_place(tenant)?;
        let (mut chains, mut cursor) = (crate::chain::Chains::default(), String::new());
        let mut left = self.digest_bytes;
        while left > 0 {
            let max = left.min(MAX_READ_BYTES);
            left -= max;
            let (events, next) = self.read_as(tenant, stream, &cursor, max).await?;
            cursor = next;
            if events.is_empty() {
                break;
            }
            for e in &events {
                chains.add(&e.writer, e.epoch, e.seq, &e.payload);
            }
        }
        let logs = chains.logs();
        let digest = crate::chain::root(&logs).expect("heads of our own");
        Ok(serde_json::json!(crate::chain::Digest {
            digest,
            logs,
            cursor
        }))
    }

    /// The tail of `stream` from the position `from` (`Tailing`), holding its places
    /// (`tail_place`), as server-sent events; with `agui`, an AG-UI thread's.
    pub(super) fn tail(
        self: &Arc<Self>,
        tenant: &Arc<Tenant>,
        stream: String,
        from: &str,
        permit: (OwnedSemaphorePermit, OwnedSemaphorePermit),
        agui: Option<crate::agui::Tail>,
    ) -> Result<Response<Body>, Refusal> {
        let consumer = self.reader(&stream, from)?;
        let tail = Tailing {
            tenant: tenant.clone(),
            door: self.clone(),
            consumer,
            stream,
            woke: false,
            ended: false,
            agui,
            ends: self.tail_max.map(|m| crate::clock::tokio_now() + m),
            _permit: permit,
        };
        let frames = futures_util::stream::unfold(tail, |mut t| async move {
            let chunk = t.next().await?;
            Some((Ok::<_, Infallible>(Frame::data(Bytes::from(chunk))), t))
        });
        let mut r = Response::new(BodyExt::boxed(StreamBody::new(frames)));
        let h = r.headers_mut();
        h.insert(CONTENT_TYPE, "text/event-stream".parse().expect("a header"));
        h.insert("cache-control", "no-store".parse().expect("a header"));
        Ok(r)
    }

    /// A place among the tenant's tails, and one among the door's: what a tail holds while it
    /// follows its stream, and a digest while it reads one.
    pub(crate) fn tail_place(
        &self,
        tenant: &Tenant,
    ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), Refusal> {
        let places = (
            tenant.tails.clone().try_acquire_owned(),
            self.tails.clone().try_acquire_owned(),
        );
        let (Ok(mine), Ok(all)) = places else {
            return refuse(StatusCode::SERVICE_UNAVAILABLE, "too many tails open");
        };
        Ok((mine, all))
    }

    /// The position `from` stands for, as a token: a time is the first batch a node logged
    /// at or after it (the SDKs' seek, `Start::Time`: `Control::CursorAt` at the stream's
    /// preferred node), which counts against `tenant`'s rate and reads (`SEEK_BYTES`).
    pub(super) async fn seek(
        &self,
        tenant: &Tenant,
        stream: &str,
        from: From,
    ) -> Result<String, Refusal> {
        let ms = match from {
            From::Cursor(token) => return Ok(token),
            From::Time(ms) => ms,
        };
        self.rate(tenant, SEEK_BYTES).await?;
        tenant.meter(Use::ReadBytes, SEEK_BYTES);
        match self
            .client
            .consumer(stream, "", icecore_client::Start::Time(ms))
            .await
        {
            Ok(c) => Ok(cursor_token(c.cursor(), stream)),
            Err(e) => refuse(StatusCode::BAD_GATEWAY, format!("{e:#}")),
        }
    }

    /// A reader of `stream` from a position a client gave, that yields events whole.
    /// A raw stream's (`raw_stream`) events are given as they are stored, as the Rust SDK's
    /// producers write them; every other stream's are decoded.
    pub(crate) fn reader(&self, stream: &str, token: &str) -> Result<Consumer, Refusal> {
        let cursor = match parse_cursor(token, stream) {
            Ok(cursor) => cursor,
            Err(why) => return refuse(StatusCode::BAD_REQUEST, why),
        };
        let mut c = self.client.consumer_at(stream, cursor);
        c.set_extents(!raw_stream(stream));
        Ok(c)
    }
}

impl Http {
    /// Reads `stream` from the position `cursor` (a token this door gave; empty: the start)
    /// on `tenant`'s behalf, as the read route does: within its scope, `max` bytes of stored
    /// batches looked at (`MAX_READ_BYTES` at most), and metered as its read. The events
    /// whole, and the position after them.
    pub(crate) async fn read_as(
        &self,
        tenant: &Tenant,
        stream: &str,
        cursor: &str,
        max: u32,
    ) -> Result<(Vec<Event>, String), Refusal> {
        scoped(tenant.cfg.reads(stream), stream)?;
        self.still(tenant).await?;
        let mut c = self.reader(stream, cursor)?;
        // (an event the reader refused is said, never a position past it)
        let read = (c.poll(max.clamp(1, MAX_READ_BYTES)).await)
            .and_then(|e| c.take_refused().map_or(Ok(e), Err))
            .map_err(anyhow::Error::from)
            .and_then(|e| encoded_here(stream, &e).map(|()| e));
        match read {
            Ok(events) => {
                tenant.meter(Use::ReadBytes, read_bytes(&events));
                Ok((events, cursor_token(c.cursor(), stream)))
            }
            Err(e) => refuse(StatusCode::BAD_GATEWAY, format!("{e:#}")),
        }
    }

    /// All of `stream` there is, read as `read_as` reads it, `max` bytes a read: what a
    /// task's fold reads (an A2A task's, an MCP task's). Its events, and the position after.
    pub(crate) async fn read_whole_as(
        &self,
        tenant: &Tenant,
        stream: &str,
        max: u32,
    ) -> Result<(Vec<Event>, String), Refusal> {
        let (mut out, mut cursor) = (vec![], String::new());
        loop {
            let (events, next) = self.read_as(tenant, stream, &cursor, max).await?;
            if events.is_empty() {
                return Ok((out, cursor));
            }
            out.extend(events);
            cursor = next;
        }
    }

    /// Waits for a batch of `stream` past `from`, for `wait` at most (`Waited`). It reads
    /// nothing, so it takes no tenant: its caller has read up to `from` (`read_as`) within the
    /// tenant's scope. `from` is where a reader's reads stand (`Consumer::read_position`):
    /// from a page's position behind an event whose chunks are on their way, the wait ends at
    /// once.
    /// Limitation: a feed a wait, each a connection to its node (`MeshClient::tail`); a feed
    /// kept from wait to wait if tails of busy streams cost
    pub(crate) async fn wait_past(&self, stream: &str, from: &Cursor, wait: Duration) -> Waited {
        let feed = async {
            let mut feed = self.client.tail(stream, from).await.ok()?;
            feed.next().await?.ok()
        };
        match tokio::time::timeout(wait, feed).await {
            Ok(Some(_)) => Waited::More,
            Ok(None) => Waited::NoNode,
            Err(_) => Waited::Nothing,
        }
    }

    /// A live reader's wait (a tail's, an A2A task stream's, MCP's `wait`) for `stream`'s next
    /// batch past `from`, `wait` at most: a comment for its client if none came; None: read
    /// again. `woke`: the last wait ended with a batch, and the read after it found no event
    /// whole (a chunk of one on its way: a wait from there would end at once, for as long as
    /// the event is not whole), so this one waits after a pause; one with no node, after a
    /// longer one (within `wait`).
    pub(crate) async fn wait_live(
        &self,
        stream: &str,
        from: &Cursor,
        wait: Duration,
        woke: &mut bool,
    ) -> Option<String> {
        if std::mem::take(woke) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        match self.wait_past(stream, from, wait).await {
            Waited::More => *woke = true,
            Waited::NoNode => tokio::time::sleep(wait.min(Duration::from_secs(1))).await,
            Waited::Nothing => return Some(": nothing new\n\n".into()),
        }
        None
    }
}
