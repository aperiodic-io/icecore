//! A request's body, and the room, rate and admission it takes.

use super::*;

impl Http {
    /// The body of `req`, of the `len` bytes it said (`content_length`), with room for it among
    /// the requests in flight (`admitted`), within `body_timeout`: room for the whole length,
    /// taken at once when the first part of the body comes, not when its head does. A client
    /// that says a length and sends nothing holds no room (crates/models `DoorRoom`, rule
    /// `FirstPart`: taken at the head, it held the whole room for its `body_timeout`, and a
    /// request behind it waited as long, `MC_door_room_room_for_length`), and a body that has
    /// begun never waits for room holding some (taken part by part, two bodies that fit one at a
    /// time each held part and waited for the rest, `MC_door_room_per_part`). Told to come back
    /// (503) if no room came in time, 408 if the body did not. `more`: room the request needs
    /// once its body is in (what a gzip body may inflate to), taken in the same admission: taken
    /// after, holding the body's, two such requests each waited for the other's
    /// (`MC_door_room_extra_after`).
    /// Limitation: a body waiting for room holds its first part uncounted (connections times one
    /// of hyper's reads at most); taken before the first read if that ever matters.
    /// Limitation: a sender that sends a part and stalls holds the whole length until
    /// `body_timeout`, as a head did before; the node's half of the room for bodies on their way
    /// (`Meter::unread`) if they ever starve the rest.
    pub(crate) async fn body(
        &self,
        req: Request<Incoming>,
        len: usize,
        more: usize,
    ) -> Result<(Bytes, Option<OwnedSemaphorePermit>), Refusal> {
        use http_body_util::BodyExt;
        let waiting_room = std::sync::atomic::AtomicBool::new(false);
        let read = async {
            let mut body = http_body_util::Limited::new(req.into_body(), len);
            let (mut got, mut room) = (bytes::BytesMut::new(), None);
            while let Some(frame) = body.frame().await {
                // (trailers: passed over)
                let part = frame?.into_data().unwrap_or_default();
                // room for the whole length at the first part, at once: a body that has begun
                // never waits for room holding some (`MC_door_room_per_part`), and one that
                // never begins holds none (`admit` takes the whole budget at most)
                if room.is_none() && !part.is_empty() {
                    waiting_room.store(true, Ordering::Relaxed);
                    room = self.admitted.admit(len.saturating_add(more)).await;
                    waiting_room.store(false, Ordering::Relaxed);
                }
                got.extend_from_slice(&part);
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((got.freeze(), room))
        };
        match tokio::time::timeout(self.body_timeout, read).await {
            Ok(Ok(b)) => Ok(b),
            // (a body of no length said, chunked, past the most it was let have)
            Ok(Err(e)) if e.is::<http_body_util::LengthLimitError>() => refuse(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("a body past {len} bytes"),
            ),
            Ok(Err(_)) => refuse(
                StatusCode::BAD_REQUEST,
                "the body is not as long as it said",
            ),
            Err(_) if waiting_room.load(Ordering::Relaxed) => refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "no room for the request among those in flight: try again",
            ),
            Err(_) => refuse(StatusCode::REQUEST_TIMEOUT, "the body did not come"),
        }
    }

    /// The body of a request that says its length (`content_length`), `most` bytes at most
    /// (413, told as `what`'s: "an MCP request is at most …"), read as `body` reads it.
    pub(crate) async fn body_of(
        &self,
        req: Request<Incoming>,
        what: &str,
        most: usize,
    ) -> Result<Bytes, Refusal> {
        let len = content_length(&req)?;
        if len > most {
            let why = format!("{what} is at most {most} bytes");
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        Ok(self.body(req, len, 0).await?.0)
    }

    /// Room for a request of `len` bytes among those in flight (`Config::inflight_bytes`),
    /// within `body_timeout`: one behind a door full of others is told to come back.
    pub(crate) async fn room(&self, len: usize) -> Result<Option<OwnedSemaphorePermit>, Refusal> {
        match tokio::time::timeout(self.body_timeout, self.admitted.admit(len)).await {
            Ok(room) => Ok(room),
            Err(_) => refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "no room for the request among those in flight: try again",
            ),
        }
    }

    /// Stores `body` as one event by the stream's writer, metered as `tenant`'s append: where.
    /// Once more, by a new writer (a new log, a new arena), if the cluster refused it: a node
    /// closes a writer log gone idle (`StreamConfig::extents`), and a stream deleted under its
    /// writer takes nothing of it. Never after an outcome that is not known: the event may be
    /// stored, and a new writer's copy of it would be a second event.
    pub(super) async fn put(
        &self,
        tenant: &Tenant,
        stream: &str,
        dedup: Option<&[u8]>,
        body: &[u8],
    ) -> Result<serde_json::Value, Refusal> {
        if raw_stream(stream) && looks_encoded(body) {
            let why = "an agent stream's event is raw: these bytes begin as an encoded event's";
            return refuse(StatusCode::BAD_REQUEST, why);
        }
        let now_us = icecore_client::now_ms() * 1000;
        let mut stored = self.store(stream, now_us, dedup, body).await;
        if matches!(&stored, Err(e) if e.downcast_ref::<Refused>().is_some()) {
            stored = self.store(stream, now_us, dedup, body).await;
        }
        match stored {
            Ok(at) => {
                metered(tenant, body.len(), body.len());
                Ok(at)
            }
            Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
        }
    }

    /// Whether `tenant` may store `bytes` more to `stream`: within its quotas (a tenant at
    /// one stores no more, and reads and deletes as before), and its rate (it waits its turn,
    /// or is refused past the longest wait).
    pub(crate) async fn admit(
        &self,
        tenant: &Tenant,
        stream: &str,
        bytes: u64,
    ) -> Result<(), Refusal> {
        match tenant.held.admit(stream, bytes).await {
            Ok(()) => Ok(()),
            Err(admit::Refused::Quota(why)) => refuse(StatusCode::INSUFFICIENT_STORAGE, why),
            Err(admit::Refused::Rate) => refuse(
                StatusCode::TOO_MANY_REQUESTS,
                "over the append rate: try again",
            ),
        }
    }

    /// `bytes` of `tenant`'s rate: it waits its turn, or is refused past the longest wait.
    pub(super) async fn rate(&self, tenant: &Tenant, bytes: u64) -> Result<(), Refusal> {
        match tenant.held.rate(bytes).await {
            Ok(()) => Ok(()),
            Err(_) => refuse(
                StatusCode::TOO_MANY_REQUESTS,
                "over the append rate: try again",
            ),
        }
    }
}
