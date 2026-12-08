//! An export (`Exporting`) and a tail (`Tailing`) on their way.

use super::*;

/// An export on its way (`Route::Export`): its reader, read from the stream's start (or a
/// position) to its end, each read metered as the reads it is, and holding a tail's place.
pub(super) struct Exporting {
    /// Whose it is: asked about before every read (`Http::still`), as a tail's.
    pub(super) tenant: Arc<Tenant>,
    pub(super) door: Arc<Http>,
    pub(super) consumer: Consumer,
    /// The calls of a recording, when the rows are calls (`format=calls`).
    pub(super) calls: Option<crate::export::Calls>,
    /// The events whose time is in [from, to) µs are rows.
    pub(super) window: (u64, u64),
    /// Where the stream ended when the export began (`Client::end`): past it, it is done.
    pub(super) end: Cursor,
    pub(super) ended: bool,
    pub(super) _permit: (OwnedSemaphorePermit, OwnedSemaphorePermit),
}

impl Exporting {
    /// The rows of the next read (none of it may be in the window), or None at the end: the
    /// stream's end, or the reads past where it ended when the export began (a writer that
    /// goes on appending ends no export).
    async fn next(&mut self) -> Result<Option<String>> {
        if self.ended {
            return Ok(None);
        }
        if let Err(Refusal(_, why)) = self.door.still(&self.tenant).await {
            anyhow::bail!("{}", why["error"].as_str().unwrap_or("refused"));
        }
        let events = (self.consumer.poll(READ_BYTES).await)
            .and_then(|e| self.consumer.take_refused().map_or(Ok(e), Err))?;
        if let Some(e) = events.first() {
            encoded_here(&e.stream, &events)?;
        }
        self.tenant.meter(Use::ReadBytes, read_bytes(&events));
        let (from, to) = self.window;
        let mut rows = String::new();
        // (an event the stream held when the export began: below its log's end then)
        let held = |e: &&Event| {
            let log = icecore_wire::proto::LogId {
                stream: e.stream.clone(),
                writer: e.writer.clone(),
                epoch: e.epoch,
            };
            self.end.get(&log).is_some_and(|end| e.seq < *end)
        };
        for e in (events.iter())
            .filter(held)
            .filter(|e| (from..to).contains(&e.event_time_us))
        {
            match &mut self.calls {
                Some(calls) => rows.extend(calls.add(e)),
                None => rows += &crate::export::row(e),
            }
        }
        let read = self.consumer.read_position();
        let past = |(log, end): (&icecore_wire::proto::LogId, &u64)| {
            read.get(log).is_some_and(|at| at >= end)
        };
        if events.is_empty() || self.end.iter().all(past) {
            self.ended = true;
            rows.extend(self.calls.take().into_iter().flat_map(|c| c.rest()));
        }
        Ok(Some(rows))
    }

    /// The rows of its reads to the end, a chunk a read. A read that fails ends them with a
    /// row that says why, `{"error"}`: the answer's status went before its first read.
    pub(super) fn chunks(self) -> impl futures_util::Stream<Item = String> {
        futures_util::stream::unfold(self, |mut x| async move {
            let rows = match x.next().await {
                Ok(rows) => rows?,
                Err(e) => {
                    x.ended = true;
                    format!("{}\n", serde_json::json!({ "error": format!("{e:#}") }))
                }
            };
            Some((rows, x))
        })
    }
}

pub(super) struct Tailing {
    /// Whose it is: asked about before every read (`Http::still`).
    pub(super) tenant: Arc<Tenant>,
    pub(super) door: Arc<Http>,
    pub(super) consumer: Consumer,
    pub(super) stream: String,
    /// The last wait ended with a batch, and the read after it has not found an event yet.
    pub(super) woke: bool,
    pub(super) ended: bool,
    /// An AG-UI thread's tail (`agui`): its events one message each, from its offset.
    pub(super) agui: Option<crate::agui::Tail>,
    /// When it ends, whole, before its next read (`Config::tail_max_ms`): its client comes
    /// back with the last id it was given.
    pub(super) ends: Option<tokio::time::Instant>,
    pub(super) _permit: (
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    ),
}

impl Tailing {
    /// The next bytes of the event stream: a message (the events of one read, its id the
    /// position after them), or a comment when there has been nothing for a while. None:
    /// the stream ended (a read failed; the client was told).
    pub(super) async fn next(&mut self) -> Option<String> {
        if self.ended {
            return None;
        }
        loop {
            // (past its lifetime: ended whole, at a message's end; the next tail goes on
            // from the last id)
            let left = self
                .ends
                .map(|e| e.saturating_duration_since(crate::clock::tokio_now()));
            if left.is_some_and(|l| l.is_zero()) {
                self.ended = true;
                return None;
            }
            let read = match self.door.still(&self.tenant).await {
                Err(Refusal(_, why)) => Err(anyhow::anyhow!(
                    "{}",
                    why["error"].as_str().unwrap_or("refused")
                )),
                Ok(()) => (self.consumer.poll(READ_BYTES).await)
                    .and_then(|e| self.consumer.take_refused().map_or(Ok(e), Err))
                    .map_err(anyhow::Error::from)
                    .and_then(|e| encoded_here(&self.stream, &e).map(|()| e)),
            };
            match read {
                // (an AG-UI client takes every message's data as an event: a comment says why)
                Err(e) if self.agui.is_some() => {
                    self.ended = true;
                    return Some(format!(
                        ": ended: {}\n\n",
                        format!("{e:#}").replace('\n', " ")
                    ));
                }
                Err(e) => {
                    self.ended = true;
                    let why = serde_json::json!({ "error": format!("{e:#}") });
                    return Some(format!("event: error\ndata: {why}\n\n"));
                }
                Ok(events) if !events.is_empty() && self.agui.is_some() => {
                    self.woke = false;
                    self.tenant.meter(Use::ReadBytes, read_bytes(&events));
                    let frames = self.agui.as_mut()?.frames(&events);
                    if !frames.is_empty() {
                        return Some(frames);
                    }
                    continue;
                }
                Ok(events) if !events.is_empty() => {
                    self.woke = false;
                    self.tenant.meter(Use::ReadBytes, read_bytes(&events));
                    let cursor = cursor_token(self.consumer.cursor(), &self.stream);
                    let page = page(&events, &cursor);
                    return Some(format!(
                        "id: {}\ndata: {page}\n\n",
                        page["cursor"].as_str()?
                    ));
                }
                Ok(_) => {}
            }
            // (woken by a batch that completed no event, a chunk of one still on its way: the
            // feed would give the same batch again at once)
            if std::mem::take(&mut self.woke) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // nothing to read: wait for the stream's next batch, from where the reader's
            // reads stand (not its position, which stays at the start of an event it holds
            // chunks of: a feed from there gives the same batch at once, for as long as the
            // event is not whole, which may be for ever)
            // (a thread read to the end there was, with no follow: done)
            if self.agui.is_some_and(|a| !a.follow) {
                self.ended = true;
                return None;
            }
            let from = self.consumer.read_position();
            match (self.door)
                .wait_past(
                    &self.stream,
                    from,
                    left.map_or(self.door.keep_alive, |l| l.min(self.door.keep_alive)),
                )
                .await
            {
                Waited::More => self.woke = true,
                // (not a loop without a pause)
                Waited::NoNode => tokio::time::sleep(Duration::from_secs(1)).await,
                Waited::Nothing => return Some(": nothing new\n\n".into()),
            }
        }
    }
}
