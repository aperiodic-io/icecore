//! Appends: the sessions' writers and their appends.

use super::*;

impl Http {
    /// Puts out the writer idle longest (one that no request holds): its stream's next
    /// append starts a new arena. False: there is none to put out.
    /// Limitation: looks at every writer; an order by last use if sessions churn at a limit.
    fn put_out(writers: &mut HashMap<String, Arc<tokio::sync::Mutex<Writer>>>) -> bool {
        let idle = |(name, w): (&String, &Arc<tokio::sync::Mutex<Writer>>)| {
            Some((w.try_lock().ok()?.used, name.clone()))
        };
        let Some((_, name)) = writers.iter().filter_map(idle).min() else {
            return false;
        };
        writers.remove(&name).is_some()
    }

    /// Holds the writers to `writers_bytes` together: while they hold more, the one idle
    /// longest goes (the one just used last). Called after an append has grown an arena.
    pub(super) fn shed(&self) {
        let mut writers = self.writers.lock();
        while self.held.load(Ordering::Relaxed) > self.writers_bytes && Self::put_out(&mut writers)
        {
        }
    }

    /// Writers idle past `writer_idle` let go of their arenas (`Producer::park`): a session
    /// that went quiet holds nothing here, and stores its context again if it goes on.
    pub(super) fn park_idle(&self) {
        let writers = self.writers.lock();
        for w in writers.values() {
            if let Ok(mut w) = w.try_lock()
                && w.bytes > 0
                && crate::clock::tokio_now() - w.used >= self.writer_idle
            {
                w.producer.park();
                w.count();
            }
        }
    }

    /// The stream's writer: the one it has, or a new one. Past `open_streams` the writer idle
    /// longest goes (`put_out`); none if every one is busy: the map holds `open_streams`
    /// writers, not one more for each stream appended to at once.
    pub(super) fn writer(&self, stream: &str) -> Option<Arc<tokio::sync::Mutex<Writer>>> {
        let mut writers = self.writers.lock();
        if let Some(w) = writers.get(stream) {
            return Some(w.clone());
        }
        if writers.len() >= self.open_streams && !Self::put_out(&mut writers) {
            return None;
        }
        let mut producer = self.client.producer(stream, &self.writer);
        if !raw_stream(stream) {
            producer.set_extents(Some(Default::default()));
        }
        let w = Writer {
            producer,
            used: crate::clock::tokio_now(),
            bytes: 0,
            held: self.held.clone(),
        };
        let w = Arc::new(tokio::sync::Mutex::new(w));
        writers.insert(stream.into(), w.clone());
        Some(w)
    }

    /// The stream's writer, once there is room for it: a request to one more stream than
    /// `open_streams` while every writer is busy waits for one to come free, and is not refused.
    // Limitation: polls every 5 ms; a `Notify` on a writer's release if many requests wait at once
    pub(super) async fn free_writer(&self, stream: &str) -> Arc<tokio::sync::Mutex<Writer>> {
        loop {
            if let Some(w) = self.writer(stream) {
                return w;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    pub(super) async fn append(
        &self,
        tenant: &Tenant,
        stream: &str,
        req: Request<Incoming>,
    ) -> Result<Response<Body>, Refusal> {
        // the body's length before any of it is read: room for it, and the tenant's rate
        let len = content_length(&req)?;
        // an event the client encoded comes with its key, and its time (the batch is the
        // request's alone: the Door model in crates/models/src/client.rs, SameBytes)
        let header = |name: &str| req.headers().get(name).and_then(|v| v.to_str().ok());
        // an owner's append says its claim's epoch, and the sequence number it expects if any
        let number = |name: &str| header(name).map(str::parse::<u64>).transpose();
        let numbers = (
            number("icecore-owner-epoch"),
            number("icecore-expect-seq"),
            number("icecore-time-us"),
        );
        let owned = match numbers {
            (Ok(None), _, _) => None,
            (Ok(Some(epoch)), Ok(expect), Ok(time)) => Some((epoch, expect, time)),
            _ => {
                return refuse(
                    StatusCode::BAD_REQUEST,
                    "Icecore-Owner-Epoch, Icecore-Expect-Seq and Icecore-Time-Us are numbers",
                );
            }
        };
        let extents = header(CONTENT_TYPE.as_str()) == Some(EXTENTS);
        // a raw event (the Rust SDK's agents' messages): as it is, under its dedup id
        // (an id is any string, sent percent-encoded: a header holds no other bytes)
        let dedup = match header("icecore-dedup-id").map(percent_decode) {
            None => None,
            Some(Some(id)) => Some(id.into_bytes()),
            Some(None) => {
                return refuse(
                    StatusCode::BAD_REQUEST,
                    "Icecore-Dedup-Id is percent-encoded UTF-8",
                );
            }
        };
        if raw_stream(stream) && extents {
            let why = "a stream under agents/ is raw: its events are not encoded";
            return refuse(StatusCode::BAD_REQUEST, why);
        }
        if dedup.is_some() && (!raw_stream(stream) || owned.is_some()) {
            let why =
                "a dedup id is a raw event's: a stream under <tenant>/agents/, not an owner's";
            return refuse(StatusCode::BAD_REQUEST, why);
        }
        let encoded = match extents && owned.is_none() {
            false => None,
            true => {
                let key = header("idempotency-key").and_then(idempotency_key);
                let time = header("icecore-time-us").map_or(Some(0), |t| t.parse().ok());
                let (Some(key), Some(time)) = (key, time) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "an encoded event takes an Idempotency-Key <writer>:<epoch>:<seq>, \
                         and a Icecore-Time-Us of microseconds if any",
                    );
                };
                Some((key, time))
            }
        };
        too_large_in(stream, len)?;
        self.admit(tenant, stream, len as u64).await?;
        let (body, _room) = self.body(req, len, 0).await?;
        if let Some((epoch, expect, time)) = owned {
            let time_us = time.unwrap_or(icecore_client::now_ms() * 1000);
            let at = (self.owned_append(stream, epoch, expect, extents, time_us, &body)).await?;
            return Ok(appended(tenant, at, body.len()));
        }
        // (what the event holds, as a reader gets it back: metered as the tenant's appended
        // bytes, whichever way it was sent; the body is what it sent for it)
        let logical;
        let stored = match encoded {
            Some(((writer, epoch, seq), time_us)) => {
                // (an event this door would not take whole it does not take encoded: every
                // reader rebuilds it)
                match icecore_wire::extents::check(&body, seq) {
                    Err(why) => {
                        let why = format!("not an encoded event: {why}");
                        return refuse(StatusCode::BAD_REQUEST, why);
                    }
                    Ok(len) if len > MAX_EVENT => {
                        let why = format!("an event of {len} bytes: at most {MAX_EVENT}");
                        return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
                    }
                    Ok(len) => logical = len,
                }
                // (lz4, not the SDKs' zstd: the batch is encoded again on each retry, and
                // zstd's bytes change between libzstd versions, so a retry through an upgraded
                // gateway would be a conflict, 409, not a duplicate)
                // Limitation: the lz4 block is `lz4_flex`'s, one version in the lockfile; a bump
                // that compressed differently would do the same: compression off here if a
                // bump ever does
                let mut p = self.client.producer_at(stream, &writer, epoch, seq);
                p.set_batch_codec(icecore_wire::proto::BatchCodec::Lz4);
                p.set_chunked(true);
                p.send(time_us, &[], &body);
                let at = serde_json::json!({
                    "writer": writer, "epoch": epoch, "seq": seq, "next_seq": p.position().1,
                });
                match p.sync().await {
                    Err(e) if e.downcast_ref::<Refused>().is_some() => {
                        let why = format!(
                            "{e:#}: the key names other bytes, or a log the stream takes no \
                             more of; nothing of this request is stored: send the event in a \
                             new writer log, from a reset"
                        );
                        return refuse(StatusCode::CONFLICT, why);
                    }
                    r => r.map(|()| at),
                }
            }
            None => {
                let at = self.put(tenant, stream, dedup.as_deref(), &body).await?;
                return Ok(json(StatusCode::OK, at));
            }
        };
        match stored {
            Ok(at) => Ok(appended(tenant, (at, logical), body.len())),
            Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
        }
    }

    /// Appends `body` as one event to `stream` on `tenant`'s behalf, by this door's writer of
    /// it, as the append route does: within the tenant's scope, `MAX_EVENT`, its quotas and
    /// rate (`admit`), and the room for requests (`room`), and metered as its append. Where
    /// it was stored (`writer`, `epoch`, `seq`). For the door's other routes: the proxy,
    /// MCP, OTLP, fork, digest and Durable Streams.
    pub(crate) async fn append_as(
        &self,
        tenant: &Tenant,
        stream: &str,
        body: Bytes,
    ) -> Result<serde_json::Value, Refusal> {
        scoped(tenant.cfg.writes(stream), stream)?;
        self.append_for(tenant, stream, body, false).await
    }

    /// `append_as`, in room its caller holds for it already (an OTLP request's, its body's and
    /// what it inflates to, for its spans), taking none again: holding the request's while it
    /// waited for a span's, two requests each waited for the other's (`MC_door_room_extra_
    /// after`).
    pub(crate) async fn append_as_held(
        &self,
        tenant: &Tenant,
        stream: &str,
        body: Bytes,
    ) -> Result<serde_json::Value, Refusal> {
        scoped(tenant.cfg.writes(stream), stream)?;
        self.append_for(tenant, stream, body, true).await
    }

    /// As `append_as`, on `tenant`'s behalf but not within its scope: for a stream the door
    /// writes for a request its caller checked (`crate::a2a`'s inbox, which an agent's clients
    /// write to through their tasks and do not read).
    pub(crate) async fn append_for(
        &self,
        tenant: &Tenant,
        stream: &str,
        body: Bytes,
        room_held: bool,
    ) -> Result<serde_json::Value, Refusal> {
        too_large_in(stream, body.len())?;
        self.admit(tenant, stream, body.len() as u64).await?;
        let _room = match room_held {
            true => None,
            false => self.room(body.len()).await?,
        };
        self.put(tenant, stream, None, &body).await
    }
}
