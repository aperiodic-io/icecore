//! Owned streams: claims, an owner's appends, control events and forks.

use super::*;

/// The bytes a node's fork copies in one append (`icecore_node::owner`'s): the room a fork
/// holds at the door while it runs.
const FORK_BATCH_BYTES: usize = 256 << 10;

impl Http {
    /// Takes `stream` over at a new epoch, as its owner on the client's behalf, and holds the
    /// owner for the client's appends (`owned_append`), within the tenant's scope, quotas and
    /// rate (`CLAIM_BYTES` of it) and its share of the door's owners (`Owners`): the epoch and
    /// the next sequence number.
    pub async fn claim_as(
        &self,
        tenant: &Tenant,
        stream: &str,
    ) -> Result<serde_json::Value, Refusal> {
        scoped(tenant.cfg.writes(stream), stream)?;
        // (an agent stream has many writers, and an owner's events skip `put`'s look: none owns it)
        if raw_stream(stream) {
            return refuse(
                StatusCode::BAD_REQUEST,
                "an agent stream (under agents/) is owned by no one",
            );
        }
        self.admit(tenant, stream, CLAIM_BYTES).await?;
        let owner = self
            .client
            .own(stream)
            .await
            .map_err(|e| owner_refusal(&e))?;
        // the stream's checkpoint and its last word, if a handoff (F1-4): a claim resumes from
        // them; one that does not read is not known (503), and the claim is not held
        let ckpt = (owner.read_checkpoint().await).map_err(|e| owner_refusal(&e))?;
        let handoff = (owner.last_handoff().await).map_err(|e| owner_refusal(&e))?;
        let mut claim = self.hold_claim(tenant, stream, owner)?;
        claim["checkpoint"] = match ckpt {
            Some((seq, state)) => serde_json::json!({ "seq": seq, "state": state }),
            None => serde_json::Value::Null,
        };
        claim["last_handoff"] = match handoff {
            Some((seq, from, to, note)) => {
                serde_json::json!({ "seq": seq, "from": from, "to": to, "note": note })
            }
            None => serde_json::Value::Null,
        };
        Ok(claim)
    }

    /// `POST /v1/streams/<s>/checkpoint` (`checkpoint`; the body: the owner's state, JSON) or
    /// `/handoff` (the body: `{"to", "note"}`): an owner's control event (F1-4), appended as an
    /// owner's event is, by the owner of the claim of `Icecore-Owner-Epoch` (with
    /// `Icecore-Expect-Seq` if any): where it was stored. A handoff fences no one (decision 6).
    pub(super) async fn control_event(
        &self,
        tenant: &Tenant,
        stream: &str,
        req: Request<Incoming>,
        checkpoint: bool,
    ) -> Result<Response<Body>, Refusal> {
        scoped(tenant.cfg.writes(stream), stream)?;
        let number = |name: &str| {
            let v = req
                .headers()
                .get(name)
                .map(|v| v.to_str().ok()?.parse::<u64>().ok());
            v.map(|n| n.ok_or(()))
        };
        let (Some(Ok(epoch)), Ok(expect)) = (
            number("icecore-owner-epoch"),
            number("icecore-expect-seq").transpose(),
        ) else {
            let why =
                "a control event is an owner's: Icecore-Owner-Epoch (and Icecore-Expect-Seq) numbers";
            return refuse(StatusCode::BAD_REQUEST, why);
        };
        let len = content_length(&req)?;
        // (before any of it is read: a body past it makes an event past it)
        if len > most_owned(stream) {
            let why = format!("an owner's event is at most {} bytes", most_owned(stream));
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        self.admit(tenant, stream, len as u64).await?;
        let (body, _room) = self.body(req, len, 0).await?;
        let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body) else {
            return refuse(StatusCode::BAD_REQUEST, "a control event's body is JSON");
        };
        let e = match (checkpoint, v["to"].as_str(), v["note"].as_str()) {
            (true, ..) => ControlEvent::Checkpoint { state: v },
            (false, Some(to), note) => ControlEvent::Handoff {
                from: epoch,
                to: to.into(),
                note: note.unwrap_or_default().into(),
            },
            (false, None, _) => {
                return refuse(
                    StatusCode::BAD_REQUEST,
                    r#"a handoff is {"to", "note"}: to whom"#,
                );
            }
        };
        let time_us = icecore_client::now_ms() * 1000;
        let at = self.owned_event(stream, epoch, expect, time_us, &e).await?;
        Ok(appended(tenant, at, body.len()))
    }

    /// The epoch of this door's owner of `stream`, if it holds one: a claim's that has not
    /// failed (`crate::a2a`'s writes go on as it).
    pub fn held_epoch(&self, stream: &str) -> Option<u64> {
        self.owners.lock().epoch_of(stream)
    }

    /// Holds `owner` of `stream`, the tenant's claim's, for the client's appends: its epoch
    /// and next sequence number, or 409 `fenced` if a newer claim is known.
    fn hold_claim(
        &self,
        tenant: &Tenant,
        stream: &str,
        owner: Owner,
    ) -> Result<serde_json::Value, Refusal> {
        let (epoch, next_seq) = (owner.epoch(), owner.len());
        let held = Held { owner, arena: None };
        // (two claims at once: the older one is superseded)
        let tenant = &tenant.cfg.prefixes[0];
        let claimed = self.owners.lock().claimed(tenant, stream, epoch, held);
        claimed.map_err(fenced)?;
        Ok(serde_json::json!({ "epoch": epoch, "next_seq": next_seq }))
    }

    /// Appends `body` as one event to `stream` as its owner of the claim of `epoch`, on
    /// `tenant`'s behalf, as the append route does with `Icecore-Owner-Epoch` (and
    /// `Icecore-Expect-Seq`: `expect`): within its scope, quotas and rate, and the room for
    /// requests (`room_held`: its caller holds room for it already, a post's body for its
    /// events, and takes none again: holding the body's while it waited for an event's, two
    /// posts each waited for the other's, `MC_door_room_extra_after`), and metered as its
    /// append. Where it was stored.
    pub async fn owned_as(
        &self,
        tenant: &Tenant,
        stream: &str,
        epoch: u64,
        expect: Option<u64>,
        body: &[u8],
        room_held: bool,
    ) -> Result<serde_json::Value, Refusal> {
        scoped(tenant.cfg.writes(stream), stream)?;
        self.admit(tenant, stream, body.len() as u64).await?;
        let _room = match room_held {
            true => None,
            false => self.room(body.len()).await?,
        };
        let time_us = icecore_client::now_ms() * 1000;
        let (at, logical) =
            (self.owned_append(stream, epoch, expect, false, time_us, body)).await?;
        metered(tenant, logical, body.len());
        Ok(at)
    }

    /// Appends `body` to an AG-UI thread's `stream` (`agui::post`) as its owner: the one this
    /// door holds, else a claim of it (`claim_as`). Where it was stored.
    ///
    /// Another door may have claimed the thread since (its posts went there): this door's
    /// owner is then fenced, or refuses an offset by its own stale count. It claims the thread
    /// back once, and checks the offset again against the claim, or (fenced, with no offset)
    /// answers 409 `fenced` with the thread's next offset: the takeover may have adopted the
    /// post (it reached some nodes), so it is not sent again (`MC_agui_bare_resend`). An offset
    /// sent again is safe: an adopted copy is refused `seq_mismatch` (`resend_expect` in
    /// `crates/models/src/agui.rs`).
    /// Limitation: two doors posting to one thread take it over from each other at every post;
    /// a thread's posts through one door (a route by thread) if agents post through many.
    pub(crate) async fn thread_append(
        &self,
        tenant: &Tenant,
        stream: &str,
        expect: Option<u64>,
        body: &[u8],
        room_held: bool,
    ) -> Result<serde_json::Value, Refusal> {
        let claim = async || {
            let claimed = self.claim_as(tenant, stream).await?;
            let at = |k: &str| claimed[k].as_u64().expect("a claim's epoch and next_seq");
            Ok::<_, Refusal>((at("epoch"), at("next_seq")))
        };
        let held = self.owners.lock().epoch_of(stream);
        let epoch = match held {
            Some(epoch) => epoch,
            None => claim().await?.0,
        };
        let done = (self.owned_as(tenant, stream, epoch, expect, body, room_held)).await;
        let Err(Refusal(StatusCode::CONFLICT, why)) = &done else {
            return done;
        };
        let why = why["code"].as_str().unwrap_or("");
        let stale = why == code::SEQ_MISMATCH && held.is_some();
        if !stale && ![code::FENCED, code::RECLAIM].contains(&why) {
            return done;
        }
        let (epoch, next_seq) = claim().await?;
        if expect.is_none() {
            return Err(refuse_as(
                StatusCode::CONFLICT,
                code::FENCED,
                "another door took the thread over during this post, and may hold it: \
                 post with Icecore-Expect-Seq to have a post sent again stored once",
                serde_json::json!({ "next_seq": next_seq }),
            ));
        }
        (self.owned_as(tenant, stream, epoch, expect, body, room_held)).await
    }

    /// The epoch this door holds `stream` at (its entry, not `Owners::epoch_of`), for tests.
    #[cfg(test)]
    pub(crate) fn epoch_held(&self, stream: &str) -> Option<u64> {
        self.owners.lock().entry(stream).map(|(e, _)| e)
    }

    /// The fork route (`POST /v1/streams/<A>/fork {"at": n, "to": B}`): its body, then
    /// `fork_as`.
    pub(super) async fn fork(
        &self,
        tenant: &Tenant,
        from: &str,
        req: Request<Incoming>,
    ) -> Result<Response<Body>, Refusal> {
        let body = http_body_util::Limited::new(req.into_body(), 64 << 10).collect();
        let body = match tokio::time::timeout(self.body_timeout, body).await {
            Ok(Ok(b)) => b.to_bytes(),
            Ok(Err(_)) => return refuse(StatusCode::BAD_REQUEST, "a fork's body is small JSON"),
            Err(_) => return refuse(StatusCode::REQUEST_TIMEOUT, "the body did not come"),
        };
        let asked: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        let (Some(at), Some(to)) = (asked["at"].as_u64(), asked["to"].as_str()) else {
            return refuse(
                StatusCode::BAD_REQUEST,
                r#"a fork is {"at": <events>, "to": "<stream>"}"#,
            );
        };
        Ok(json(
            StatusCode::OK,
            self.fork_as(tenant, from, at, to).await?,
        ))
    }

    /// Forks owned stream `from` at `at` to `to` on `tenant`'s behalf
    /// (the design notes F2-0a; `icecore_client::owned::fork`, the model
    /// `crates/models/src/fork.rs`): B, which the tenant may write, of A, which it may read
    /// (one tenant's: 403 otherwise), takes A's first `at` events and then the fork event,
    /// each batch within the tenant's quotas and rate, the door's room for requests, and
    /// metered as its appends, the whole within `FORK_TIMEOUT`. The door holds B's owner for
    /// the client as a claim's (`hold_claim`): the epoch and the next sequence number; or
    /// `{"whole": true}` if B already is this fork, whose owner keeps it (claim it to write).
    /// 409: `not_owned` (a plain A), `beyond_end` (beside `len`, how far A's nodes hold it),
    /// `conflict` (B is a fork of A at another point), `exists` (B is no fork of A).
    pub async fn fork_as(
        &self,
        tenant: &Tenant,
        from: &str,
        at: u64,
        to: &str,
    ) -> Result<serde_json::Value, Refusal> {
        let Some(to) = named(to.into()) else {
            return refuse(StatusCode::BAD_REQUEST, "not a stream's name to fork to");
        };
        scoped(
            tenant.cfg.reads(from) && tenant.cfg.writes(&to),
            &format!("{from} to {to}"),
        )?;
        self.admit(tenant, &to, CLAIM_BYTES).await?;
        // (the door's room for requests, a batch of the copy's while the node copies: 503 while
        // other requests hold it all, as an append)
        let _room = self.room(FORK_BATCH_BYTES).await?;
        // the clock the door's claims are taken at (`Client::own`): a fork is above one before it
        let epoch = icecore_client::epoch_nanos();
        let fork = icecore_client::owned::fork(&self.client, from, at, &to, epoch);
        let Ok(forked) = tokio::time::timeout(self.fork_timeout, fork).await else {
            return refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "the fork did not finish in time: ask again, and it goes on",
            );
        };
        let owner = forked.map_err(|e| {
            let e = match e.downcast::<Refusal>() {
                Ok(r) => return r,
                Err(e) => e,
            };
            let why = format!("{e:#}");
            let null = serde_json::Value::Null;
            match e.downcast_ref::<ForkRefused>() {
                Some(ForkRefused::NotOwned) => {
                    refuse_as(StatusCode::CONFLICT, code::NOT_OWNED, why, null)
                }
                Some(ForkRefused::BeyondEnd(len)) => refuse_as(
                    StatusCode::CONFLICT,
                    code::BEYOND_END,
                    why,
                    serde_json::json!({ "len": len }),
                ),
                Some(ForkRefused::Conflict) => {
                    refuse_as(StatusCode::CONFLICT, code::CONFLICT, why, null)
                }
                Some(ForkRefused::Exists) => {
                    refuse_as(StatusCode::CONFLICT, code::EXISTS, why, null)
                }
                None => owner_refusal(&e),
            }
        })?;
        // what it copied metered as an append (the node copies it, after the claim's admission)
        // Limitation: metered after, not admitted batch by batch; admit each batch at the node if
        // forks must keep to a tenant's rate
        let (owner, bytes) = owner;
        if let Some(o) = &owner {
            tenant.meter(Use::AppendedEvents, o.len());
            tenant.meter(Use::AppendedBytes, bytes);
            tenant.meter(Use::AppendedWireBytes, bytes);
        }
        match owner {
            Some(owner) => self.hold_claim(tenant, &to, owner),
            None => Ok(serde_json::json!({ "whole": true })),
        }
    }

    /// The owner this door holds for the claim of `stream` at `epoch`, once no other request
    /// holds it (`Owners`).
    async fn hold(
        &self,
        stream: &str,
        epoch: u64,
    ) -> Result<tokio::sync::OwnedMutexGuard<Held>, Refusal> {
        let held = match self.owners.lock().get(stream, epoch) {
            Found::Held(h) => h,
            Found::Fenced(newer) => return Err(fenced(newer)),
            Found::Reclaim => return Err(reclaim()),
        };
        let h = held.lock_owned().await;
        // (behind an append whose outcome is not known: its owner appends nothing more)
        if h.owner.is_poisoned() {
            drop(h);
            self.owners.lock().failed(stream, epoch, epoch);
            return Err(reclaim());
        }
        Ok(h)
    }

    /// An owner's read (`Icecore-Owner-Epoch`): its claim's log from sequence number `from`,
    /// about `max_bytes` of it, by the owner this door holds (`Owner::read`: the log as the
    /// owner took it over and appended, each event at its number, up to what is acknowledged;
    /// no superseded owner's), and the sequence number the next event takes; and the bytes
    /// of the events given, metered as the tenant's read.
    pub async fn owned_read(
        &self,
        stream: &str,
        epoch: u64,
        from: u64,
        max_bytes: u32,
    ) -> Result<(serde_json::Value, u64), Refusal> {
        let h = self.hold(stream, epoch).await?;
        match h.owner.read(from, max_bytes).await {
            Ok(events) => {
                let page = serde_json::json!({
                    "events": (events.iter())
                        .map(|(seq, body)| with_body(serde_json::json!({ "seq": seq }), body))
                        .collect::<Vec<_>>(),
                    "next_seq": h.owner.len(),
                });
                Ok((page, events.iter().map(|e| e.1.len() as u64).sum()))
            }
            Err(e) => Err(read_refusal(
                &e,
                self.client.deleted_below(stream).await,
                epoch,
            )),
        }
    }

    /// An owner's append (`Icecore-Owner-Epoch`), by the owner this door holds for the claim
    /// of that epoch (`Owners`). The body is one event: as it came, or with `encoded` one the
    /// client encoded for its claim's owner log, checked as an encoded append's is. Where it
    /// was stored, and the event's length as a reader gets it back.
    pub(super) async fn owned_append(
        &self,
        stream: &str,
        epoch: u64,
        expect: Option<u64>,
        encoded: bool,
        time_us: u64,
        body: &[u8],
    ) -> Result<(serde_json::Value, usize), Refusal> {
        let mut h = self.hold(stream, epoch).await?;
        let seq = h.owner.len();
        expected(seq, expect)?;
        if body.len() > most_owned(stream) {
            let most = most_owned(stream);
            let why = format!("an owner's event is at most {most} bytes");
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        // stored raw, as every owner stores its events (the SDKs' too), so that one reader
        // reads an owned stream whoever wrote it: an encoded event is decoded here, against
        // the arena of the client's encoded events since its last reset
        let arena = h.arena.take();
        let stored = match encoded {
            false => body.to_vec(),
            true => {
                let logical = match icecore_wire::extents::check(body, seq) {
                    Ok(len) => len,
                    Err(why) => {
                        return refuse(
                            StatusCode::BAD_REQUEST,
                            format!("not an encoded event: {why}"),
                        );
                    }
                };
                if logical > most_owned(stream) {
                    let why = format!(
                        "an owner's event is at most {} bytes, decoded",
                        most_owned(stream)
                    );
                    return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
                }
                let (back, recipe) =
                    icecore_wire::extents::header(body).expect("as `check` read it");
                let arena = match back {
                    0 => Some((Default::default(), seq)),
                    _ => arena.filter(|a| seq.checked_sub(back) == Some(a.1)),
                };
                let Some((mut dec, base)) = arena else {
                    let why = "an encoded event whose arena this door does not hold (it starts at a plain event, before one, or before the claim): send a reset";
                    return refuse(StatusCode::BAD_REQUEST, why);
                };
                match dec.decode(recipe) {
                    Ok(event) => {
                        h.arena = Some((dec, base));
                        event
                    }
                    Err(why) => {
                        return refuse(
                            StatusCode::BAD_REQUEST,
                            format!("not an encoded event: {why:#}"),
                        );
                    }
                }
            }
        };
        let logical = stored.len();
        let r = h.owner.append(&[(time_us, &stored)]).await;
        self.owner_answer(h, stream, epoch, r, logical).await
    }

    /// An owner's control event (`control_event`), as `owned_append` appends an event.
    async fn owned_event(
        &self,
        stream: &str,
        epoch: u64,
        expect: Option<u64>,
        time_us: u64,
        e: &ControlEvent,
    ) -> Result<(serde_json::Value, usize), Refusal> {
        let mut h = self.hold(stream, epoch).await?;
        expected(h.owner.len(), expect)?;
        let logical = e.encode().len();
        if logical > most_owned(stream) {
            let why = format!("an owner's event is at most {} bytes", most_owned(stream));
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        // (an encoded events' arena ends at an event that is not one)
        h.arena = None;
        let r = h.owner.append_control(time_us, e).await;
        self.owner_answer(h, stream, epoch, r, logical).await
    }

    /// What an owner's append of `logical` bytes that came to `r` answers: where it was stored,
    /// once the nodes heard it is acknowledged (`Owner::telling`, best effort): a reader that
    /// asks next, of any node, reads it (F1-1; the append tells them only in the background);
    /// or the refusal, and the claim is not held (refused, or not known: the client claims
    /// again). (The owner is let go of before the wait: a node that does not answer holds up no
    /// other request of the stream.)
    async fn owner_answer(
        &self,
        h: tokio::sync::OwnedMutexGuard<Held>,
        stream: &str,
        epoch: u64,
        r: icecore_client::Result<u64>,
        logical: usize,
    ) -> Result<(serde_json::Value, usize), Refusal> {
        match r {
            Ok(seq) => {
                let telling = h.owner.telling();
                drop(h);
                telling.await;
                let at = serde_json::json!({ "epoch": epoch, "seq": seq, "next_seq": seq + 1 });
                Ok((at, logical))
            }
            Err(e) => {
                let fence = match e.downcast_ref::<OwnerRefused>() {
                    Some(OwnerRefused::Fenced(newer)) => *newer,
                    _ => epoch,
                };
                drop(h);
                self.owners.lock().failed(stream, epoch, fence);
                Err(owner_refusal(&e))
            }
        }
    }

    /// Sends one event by the stream's writer: where it is stored. A writer whose append
    /// failed is dropped (an extents producer sends nothing after one).
    /// `dedup`: a raw stream's event's dedup id (`Icecore-Dedup-Id`), as the Rust SDK's
    /// producers send one.
    pub(super) async fn store(
        &self,
        stream: &str,
        now_us: u64,
        dedup: Option<&[u8]>,
        body: &[u8],
    ) -> icecore_client::Result<serde_json::Value> {
        let w = self.free_writer(stream).await;
        let mut g = w.lock().await;
        g.used = crate::clock::tokio_now();
        let (log, seq) = g.producer.position();
        let at = serde_json::json!({ "writer": log.writer, "epoch": log.epoch, "seq": seq });
        g.producer.send(now_us, dedup.unwrap_or_default(), body);
        let sent = g.producer.sync().await;
        (g.used, _) = (crate::clock::tokio_now(), g.count());
        drop(g);
        self.shed();
        if sent.is_err() {
            let mut writers = self.writers.lock();
            if writers.get(stream).is_some_and(|x| Arc::ptr_eq(x, &w)) {
                writers.remove(stream);
            }
        }
        sent.map(|()| at)
    }
}
