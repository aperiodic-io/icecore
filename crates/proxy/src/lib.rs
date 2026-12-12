//! The model providers' proxy (the design notes): `/v1/proxy/{upstream}/...` forwards a call to
//! the upstream's base URL (`Config::proxy_upstreams`), with the request's own headers, and
//! records it in the stream `Icecore-Session` names, as the tenant `Icecore-Key` names.
//!
//! - **The recording** is a stream of JSON events, each with the call's `call` id (calls of
//!   one session may overlap): `request` (`upstream`, `method`, `path`, `body`) before the call
//!   goes; `response` (`status`, the `headers` worth keeping) once its head is back; `body`
//!   events, the answer's bytes as they came, each piece whole server-sent events (`Sse`);
//!   and `end`, with `done` if the answer ended as the provider ends one. A body that is not
//!   UTF-8 is `body_base64` (`text_base64`) instead.
//! - **The request goes through the writer** of the session (`Http::append_as`): the
//!   context an agent sends again with every call is stored once.
//! - **The answer is teed** (`Http::tee`): its bytes go to the client as each chunk comes,
//!   while a copy is recorded, coalesced while the last append is on its way. A client that
//!   goes away, or reads nothing for `body_timeout`, stops neither (one left behind has its
//!   connection cut once it reads again, `conn::Cut`), and the bytes waiting to be recorded hold the door's room for
//!   requests (`inflight_bytes`): past it the provider is read no faster than they are stored.
//! - **A replay** (`Icecore-Replay: <stream>`) answers the n-th call with the n-th recorded
//!   answer, counted by the replay's `Icecore-Session` (else by the stream replayed) since the
//!   door started (`Replays`), reading the stream only as far as that call's end. It refuses
//!   a call whose request is not the one recorded (409 `replay_mismatch`) and an answer that
//!   did not end (409 `replay_incomplete`). Nothing is sent to the provider, nor recorded.
//! - **Time travel** (`Icecore-Replay-Until: n`, with `Icecore-Session`): the first `n` calls
//!   are replayed and copied into the session, one event each (`Http::copy`), the rest go
//!   live and are recorded there. Where the run stands is the session's (`Http::held`, under
//!   `Proxy::session`'s lock, held by a task of its own), not a count in the door. A recording is no owned stream, so this is a
//!   copy through the session's writer, not a fork (`fork_as`).
#![forbid(unsafe_code)]

use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::StatusCode;
use hyper::body::{Frame, Incoming};
use hyper::{HeaderMap, Request, Response};
use icecore_gateway::http::{
    Adapter, Answer, Body, Http, MAX_EVENT, READ_BYTES, Refusal, Tenant, named, percent_decode,
    refuse, refuse_as,
};
use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::time::timeout;

/// The code of a replayed call whose request is not the one recorded.
pub const REPLAY_MISMATCH: &str = "replay_mismatch";
/// The code of a replayed call whose recorded answer did not end (`end` with `done`).
pub const REPLAY_INCOMPLETE: &str = "replay_incomplete";
/// Most bytes of a call's body: Anthropic's own limit for a request.
pub const MAX_CALL: usize = 32 << 20;
/// Bytes of an answer one recorded event holds at most: what came while an append was on its
/// way goes in one event, up to this; and an event longer than this is recorded as it comes.
const PIECE: usize = 1 << 20;

/// `/v1/proxy/<upstream><path>`: the upstream's name and the path that goes to it (empty, or
/// from its `/`). None: not a proxy path, or one that names no upstream.
pub fn route(path: &str) -> Option<(&str, &str)> {
    let rest = path.strip_prefix("/v1/proxy/")?;
    let at = rest.find('/').unwrap_or(rest.len());
    (at > 0).then(|| rest.split_at(at))
}

/// The headers of one hop alone (RFC 9110, 7.6.1), and those this door sets or reads itself:
/// `host` and `content-length` are the next hop's, `accept-encoding` is dropped so that the
/// copy of the answer is one the recording can read, and `icecore-*` are Icecore's.
const NOT_FORWARDED: [&str; 11] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "accept-encoding",
];

/// The headers that go on, each way: all but `NOT_FORWARDED`, those `Connection` names, and
/// Icecore's own.
pub fn forwarded(headers: &HeaderMap) -> HeaderMap {
    let named: Vec<String> = (headers.get_all(hyper::header::CONNECTION).iter())
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|n| n.trim().to_ascii_lowercase())
        .collect();
    let mut out = HeaderMap::new();
    for (k, v) in headers {
        let k_ = k.as_str();
        if !NOT_FORWARDED.contains(&k_)
            && !named.iter().any(|n| n == k_)
            && !k_.starts_with("icecore-")
        {
            out.append(k.clone(), v.clone());
        }
    }
    out
}

/// The answer's headers that go on to the client: `forwarded`'s, but for its cookies and CORS
/// headers, which would be the door's origin's (the door says its own CORS, `Http::handle`).
pub fn answered(headers: &HeaderMap) -> HeaderMap {
    let mut out = forwarded(headers);
    out.remove(hyper::header::SET_COOKIE);
    let cors: Vec<_> = (out.keys())
        .filter(|k| k.as_str().starts_with("access-control-"))
        .cloned()
        .collect();
    for k in cors {
        out.remove(k);
    }
    out
}

/// Whether an event's line ends the answer: `<field>:<value>`, one space after the colon or none.
fn ends(line: &[u8]) -> bool {
    let at = line.iter().position(|&b| b == b':').unwrap_or(line.len());
    let (field, value) = line.split_at(at);
    let value = value.get(1..).unwrap_or_default();
    let value = value.strip_prefix(b" ").unwrap_or(value);
    matches!(
        (field, value),
        (b"event", b"message_stop") | (b"data", b"[DONE]")
    )
}

/// Server-sent events cut at their ends (the blank line after an event's fields), however
/// the bytes come; `done` once a complete event ended the answer: Anthropic's
/// `event: message_stop`, OpenAI's `data: [DONE]`.
#[derive(Default)]
pub struct Sse {
    held: Vec<u8>,
    /// Where the line being read starts in `held`, and whether the event so far ends the answer.
    line: usize,
    ending: bool,
    pub done: bool,
}

impl Sse {
    /// Takes `bytes`; gives the events now complete, as they came.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<u8> {
        let from = self.held.len();
        self.held.extend_from_slice(bytes);
        let mut cut = 0;
        for i in from..self.held.len() {
            if self.held[i] != b'\n' {
                continue;
            }
            let line = &self.held[self.line..i];
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if line.is_empty() {
                (cut, self.done) = (i + 1, self.done || self.ending);
                self.ending = false;
            } else {
                self.ending |= ends(line);
            }
            self.line = i + 1;
        }
        self.line -= cut;
        self.held.drain(..cut).collect()
    }

    /// The bytes held: an event not yet complete.
    pub fn held(&self) -> usize {
        self.held.len()
    }

    /// The bytes held, taken: the next event starts after them.
    pub fn take(&mut self) -> Vec<u8> {
        (self.line, self.ending) = (0, false);
        std::mem::take(&mut self.held)
    }

    /// The bytes of an event that never completed.
    pub fn rest(self) -> Vec<u8> {
        self.held
    }
}

/// The proxy's part of the door: the upstreams, the client that reaches them, and the replays'
/// counts.
pub struct Proxy {
    upstreams: BTreeMap<String, String>,
    client: reqwest::Client,
    replays: parking_lot::Mutex<Replays>,
    /// Each time travel's session, by tenant and name: its lock, and where it stands.
    sessions: parking_lot::Mutex<HashMap<(String, String), Held>>,
    most: usize,
}

/// The calls each replay answered, by tenant and the name it counts by: `most` names a
/// tenant at most, past which its least recently used is forgotten (and never another's).
pub struct Replays {
    counts: HashMap<String, icecore_gateway::lru::Lru<String, usize>>,
    most: usize,
}

impl Replays {
    pub fn new(most: usize) -> Replays {
        let counts = HashMap::new();
        Replays { counts, most }
    }

    /// The index (from 0) of `tenant`'s next call counted by `by`.
    pub fn next(&mut self, tenant: &str, by: &str) -> usize {
        let mine = self.counts.entry(tenant.into()).or_default();
        if !mine.contains(by) {
            if mine.len() >= self.most {
                mine.put_out(|_| true);
            }
            mine.insert(by.into(), 0);
        }
        let n = mine.get(by).expect("counted");
        *n += 1;
        *n - 1
    }
}

impl Proxy {
    pub fn new(cfg: &icecore_gateway::Config) -> anyhow::Result<Proxy> {
        for (name, base) in &cfg.proxy_upstreams {
            upstream(name, base)?;
        }
        // (TLS by rustls, the platform's verifier, ring's crypto: as `cli`)
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            // (a provider pings a stream it has nothing to send on yet)
            .read_timeout(Duration::from_secs(600))
            .build()?;
        Ok(Proxy {
            upstreams: cfg.proxy_upstreams.clone(),
            client,
            replays: parking_lot::Mutex::new(Replays::new(cfg.open_streams.max(1))),
            sessions: Default::default(),
            most: cfg.open_streams.max(1),
        })
    }

    /// The lock of `tenant`'s `session`, and where it stands. Past `most` sessions, those no
    /// call holds are forgotten (read from their start again if they come back).
    /// Limitation: forgets any idle one, not the one idle longest; an order by last use if
    /// time travels churn at the bound
    fn session(&self, tenant: &str, session: &str) -> Held {
        let mut sessions = self.sessions.lock();
        let key = (tenant.to_string(), session.to_string());
        let held = sessions.entry(key).or_default().clone();
        // (past `most`, those no call holds go: this one is held now; ones held while every
        // session was busy go at the next call)
        while sessions.len() > self.most {
            let idle = sessions.iter().find(|(_, s)| Arc::strong_count(s) == 1);
            let Some(k) = idle.map(|(k, _)| k.clone()) else {
                break;
            };
            sessions.remove(&k);
        }
        held
    }
}

/// Where a call goes: the upstream's base and the path and query that came, as they came
/// (`route` gives a path that is empty or starts with `/`, so it names no other host). None:
/// a path with a `.` or `..` segment once decoded, split at `/` and `\` alike: every way the
/// URL's parser would climb above the base (`..`, `%2e%2e`, `\`), and `..%5c..` for a
/// provider's server that reads `%5c` as `\`. The base's path is the most a call reaches.
pub fn url(base: &str, path: &str) -> Option<reqwest::Url> {
    let decoded = percent_decode(path.split('?').next().unwrap_or_default())?;
    if decoded.split(['/', '\\']).any(|s| s == "." || s == "..") {
        return None;
    }
    reqwest::Url::parse(&format!("{base}{path}")).ok()
}

/// An upstream's base as `proxy_upstreams` names it: an `http` or `https` URL with a host,
/// and no query, fragment or credentials (a call's path and query go after it).
fn upstream(name: &str, base: &str) -> anyhow::Result<()> {
    let u = reqwest::Url::parse(base);
    let ok = u.as_ref().is_ok_and(|u| {
        matches!(u.scheme(), "http" | "https")
            && u.host_str().is_some()
            && u.query().is_none()
            && u.fragment().is_none()
            && u.username().is_empty()
            && u.password().is_none()
    });
    anyhow::ensure!(
        ok,
        "proxy_upstreams.{name}: {base:?} is not an http(s) base URL (a host, and no query, fragment or credentials)"
    );
    Ok(())
}

/// A body in an event: `<key>` as text if it is UTF-8, else `<key>_base64`.
fn put_body(v: &mut serde_json::Value, key: &str, body: &[u8]) {
    use base64::Engine;
    match std::str::from_utf8(body) {
        Ok(text) => v[key] = text.into(),
        Err(_) => v[format!("{key}_base64")] = STANDARD.encode(body).into(),
    }
}

/// The body `put_body` put in `v`.
fn get_body(v: &serde_json::Value, key: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    match v.get(key).and_then(|t| t.as_str()) {
        Some(text) => Some(text.as_bytes().to_vec()),
        None => (STANDARD.decode(v.get(format!("{key}_base64"))?.as_str()?)).ok(),
    }
}

/// The answer's headers worth recording: its ids, its rate limits, and its type (a replay
/// answers with them).
fn kept(name: &str) -> bool {
    matches!(
        name,
        "request-id" | "x-request-id" | "retry-after" | "content-type"
    ) || name.starts_with("anthropic-ratelimit-")
        || name.starts_with("x-ratelimit-")
}

/// One piece of a recording on its way to the session: an event, or bytes of the answer with
/// the door's room they hold.
enum Rec {
    Event(serde_json::Value),
    Bytes(Vec<u8>, Vec<OwnedSemaphorePermit>),
}

impl Adapter for Proxy {
    fn take(&self, door: &Arc<Http>, req: Request<Incoming>) -> Result<Answer, Request<Incoming>> {
        let Some((upstream, path)) = route(req.uri().path()) else {
            return Err(req);
        };
        let (upstream, path, door) = (upstream.to_string(), path.to_string(), door.clone());
        Ok(Box::pin(async move {
            Door(door).proxy(&upstream, path, req).await
        }))
    }
}

/// The door, as the proxy's code takes it: `Http`'s calls, and the proxy's own.
#[derive(Clone)]
struct Door(Arc<Http>);

impl std::ops::Deref for Door {
    type Target = Http;
    fn deref(&self) -> &Http {
        &self.0
    }
}

impl Door {
    /// A call through the proxy to `upstream`'s `path`: forwarded and recorded, or replayed.
    async fn proxy(
        &self,
        upstream: &str,
        path: String,
        req: Request<Incoming>,
    ) -> Result<Response<Body>, Refusal> {
        let header = |name: &str| req.headers().get(name).and_then(|v| v.to_str().ok());
        let tenant = self.tenant_of(header("icecore-key"), "Icecore-Key").await?;
        let Some(base) = self.part::<Proxy>().upstreams.get(upstream).cloned() else {
            return refuse(StatusCode::NOT_FOUND, format!("no upstream {upstream:?}"));
        };
        let stream = |name: &str| match header(name) {
            None => Ok(None),
            Some(s) => match named(s.into()) {
                Some(s) => Ok(Some(s)),
                None => refuse(
                    StatusCode::BAD_REQUEST,
                    format!("{name}: not a stream's name"),
                ),
            },
        };
        let (session, replay) = (stream("icecore-session")?, stream("icecore-replay")?);
        // (in the tenant's reach or not: `append_as` and `read_as` say)
        if session.is_none() && replay.is_none() {
            return refuse(
                StatusCode::BAD_REQUEST,
                "Icecore-Session: the stream it records to",
            );
        }
        // (time travel: the calls before `until` from the recording, copied into the
        // session, and the rest live, recorded there)
        let until = match header("icecore-replay-until").map(str::parse::<usize>) {
            None => None,
            Some(Ok(n)) if session.is_some() && replay.is_some() => Some(n),
            _ => {
                let why = "Icecore-Replay-Until is a count of calls, with Icecore-Replay, and \
                           records the rest in Icecore-Session";
                return refuse(StatusCode::BAD_REQUEST, why);
            }
        };
        let method = req.method().clone();
        let cut = req.extensions().get::<icecore_gateway::conn::Cut>().cloned();
        let path = match req.uri().query() {
            Some(q) => format!("{path}?{q}"),
            None => path,
        };
        let Some(to) = url(&base, &path) else {
            let why = format!("{path:?} reaches above upstream {upstream:?}");
            return refuse(StatusCode::BAD_REQUEST, why);
        };
        let headers = forwarded(req.headers());
        // the body's length before any of it is read, and room for it, as an append's
        let body = self.body_of(req, "a call's body", MAX_CALL).await?;
        let call = format!("{:016x}", rand::random::<u64>());
        let mut request = serde_json::json!({
            "type": "request", "call": call, "upstream": upstream, "method": method.as_str(),
            "path": path,
        });
        put_body(&mut request, "body", &body);
        let mut logged = false;
        if let (Some(r), Some(until), Some(s)) = (&replay, until, &session) {
            // time travel, in a task of its own that holds the session's lock to its end: a
            // request dropped mid-copy leaves the copy to finish, and the call sent again finds it
            let step =
                self.clone()
                    .travel(tenant.clone(), r.clone(), until, s.clone(), request.clone());
            // (a panic in the step is the request's, as it would be in it: the task is never
            // aborted)
            match tokio::spawn(step).await.expect("a time travel's step") {
                Ok(Some((head, body))) => return answer(&head, body),
                Ok(None) => logged = true,
                Err(e) => return Err(e),
            }
        } else if let Some(r) = replay {
            let by = session.clone().unwrap_or(r.clone());
            let n = self
                .part::<Proxy>()
                .replays
                .lock()
                .next(&tenant.cfg.prefixes[0], &by);
            let Some((_, head, body)) = self.recorded(&tenant, &r, n, &request).await? else {
                let why = format!("{r} records no call {}", n + 1);
                return Err(refuse_as(
                    StatusCode::CONFLICT,
                    REPLAY_MISMATCH,
                    why,
                    serde_json::Value::Null,
                ));
            };
            return answer(&head, body);
        }
        let session = session.expect("a session");
        if !logged {
            self.append_as(&tenant, &session, request.to_string().into())
                .await?;
        }
        let sent = (self.part::<Proxy>().client.request(method, to))
            .headers(headers)
            .body(body)
            .send()
            .await;
        let res = match sent {
            Ok(res) => res,
            Err(e) => {
                let why = format!("{upstream}: {e}");
                let end = serde_json::json!({
                    "type": "end", "call": call, "done": false, "error": why,
                });
                let _ = self
                    .append_as(&tenant, &session, end.to_string().into())
                    .await;
                return refuse(StatusCode::BAD_GATEWAY, why);
            }
        };
        let mut r = Response::builder().status(res.status().as_u16());
        *r.headers_mut().expect("a response") = answered(res.headers());
        // (each chunk goes to the client as it comes: a few chunks queued, then the provider
        // is read as fast as the client reads)
        let (tx, rx) = mpsc::channel::<Bytes>(16);
        tokio::spawn(self.clone().tee(tenant, session, call, res, tx));
        // (an empty chunk is the answer's end; a client left behind gets no end that would
        // say it has the answer whole: its connection is cut)
        let chunks = futures_util::stream::unfold((rx, cut), |(mut rx, cut)| async move {
            match rx.recv().await {
                Some(c) if c.is_empty() => None,
                Some(c) => Some((Ok::<_, Infallible>(Frame::data(c)), (rx, cut))),
                None => {
                    cut.as_ref().map(icecore_gateway::conn::Cut::cut);
                    std::future::pending().await
                }
            }
        });
        Ok(r.body(BodyExt::boxed(StreamBody::new(chunks)))
            .expect("a response"))
    }

    /// Sends the answer's bytes to the client as they come (as long as it is there), and
    /// records them in `session`, with its head and its end.
    async fn tee(
        self,
        tenant: Arc<Tenant>,
        session: String,
        call: String,
        mut res: reqwest::Response,
        tx: mpsc::Sender<Bytes>,
    ) {
        let (rec, rx) = mpsc::channel(64);
        let recorder = tokio::spawn(self.clone().record(tenant, session, call.clone(), rx));
        let mut headers = serde_json::Map::new();
        for (k, v) in res.headers() {
            if kept(k.as_str())
                && let Ok(v) = v.to_str()
            {
                headers.insert(k.as_str().into(), v.into());
            }
        }
        let sse = (res.headers().get(hyper::header::CONTENT_TYPE))
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("text/event-stream"));
        let _ = rec.send(Rec::Event(serde_json::json!({
            "type": "response", "call": call, "status": res.status().as_u16(), "headers": headers,
        }))).await;
        let (mut framed, mut held, mut ended) = (Sse::default(), vec![], true);
        let mut client = Some(tx);
        loop {
            let chunk = match res.chunk().await {
                Ok(Some(c)) => c,
                Ok(None) => break,
                Err(e) => {
                    tracing::debug!("proxy: the upstream's answer broke off: {e}");
                    ended = false;
                    break;
                }
            };
            // (the room the bytes hold until they are recorded: none left, and the provider
            // is read no faster than they are)
            held.extend(self.admitted.admit(chunk.len()).await);
            // (a client that went away, or reads nothing for `body_timeout`, is left behind:
            // the answer is still read and recorded whole)
            if let Some(to) = &client
                && !chunk.is_empty()
                && !matches!(
                    timeout(self.body_timeout, to.send(chunk.clone())).await,
                    Ok(Ok(()))
                )
            {
                client = None;
            }
            let piece = match sse {
                true if framed.held() <= PIECE => framed.push(&chunk),
                // (an event that never ends is recorded as it comes)
                true => [framed.push(&chunk), framed.take()].concat(),
                false => chunk.to_vec(),
            };
            if !piece.is_empty() {
                let _ = rec.send(Rec::Bytes(piece, std::mem::take(&mut held))).await;
            }
        }
        if let Some(to) = client {
            let _ = timeout(self.body_timeout, to.send(Bytes::new())).await;
        }
        let done = ended && (!sse || framed.done);
        let rest = framed.rest();
        if !rest.is_empty() {
            let _ = rec.send(Rec::Bytes(rest, held)).await;
        }
        let _ = rec
            .send(Rec::Event(
                serde_json::json!({ "type": "end", "call": call, "done": done }),
            ))
            .await;
        drop(rec);
        let _ = recorder.await;
    }

    /// Appends what `tee` sends, in order: the answer's bytes that came while the last append
    /// was on its way as one event. Stops at the first append refused.
    async fn record(
        self,
        tenant: Arc<Tenant>,
        session: String,
        call: String,
        mut rx: mpsc::Receiver<Rec>,
    ) {
        let mut next = rx.recv().await;
        while let Some(r) = next.take() {
            let event = match r {
                Rec::Event(v) => v,
                Rec::Bytes(mut bytes, held) => {
                    drop(held);
                    while bytes.len() < PIECE {
                        match rx.try_recv() {
                            Ok(Rec::Bytes(more, held)) => (_, _) = (bytes.extend(more), drop(held)),
                            Ok(other) => {
                                next = Some(other);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                    let mut v = serde_json::json!({ "type": "body", "call": call });
                    put_body(&mut v, "text", &bytes);
                    v
                }
            };
            if let Err(Refusal(status, why)) = self
                .append_as(&tenant, &session, event.to_string().into())
                .await
            {
                tracing::warn!("proxy: the recording of {session} stops: {status}: {why}");
                return;
            }
            if next.is_none() {
                next = rx.recv().await;
            }
        }
    }

    /// Answers `request` from the recording in `stream`: the n-th call counted by `by` gets
    /// the n-th call recorded, if its request is the one recorded.
    async fn recorded(
        &self,
        tenant: &Tenant,
        stream: &str,
        n: usize,
        request: &serde_json::Value,
    ) -> Result<Option<Recorded>, Refusal> {
        let refused =
            |code, why: String, more| Err(refuse_as(StatusCode::CONFLICT, code, why, more));
        // read on to the n-th call's end, holding a page and that call's answer alone
        // Limitation: reads the calls before it again for each call (quadratic in a session's
        // calls); a position kept with each replay's count if replays of long sessions get slow
        let (mut at, mut seen) = (String::new(), 0);
        let (mut recorded, mut head, mut body, mut end) = (None, None, vec![], None);
        'read: loop {
            let (page, next) = self.read_as(tenant, stream, &at, READ_BYTES).await?;
            if page.is_empty() {
                break;
            }
            at = next;
            for e in &page {
                let Ok(e) = serde_json::from_slice::<serde_json::Value>(&e.payload) else {
                    continue;
                };
                let Some(r) = &recorded else {
                    // (a request, or a call copied whole by a time travel)
                    let req = match e["type"].as_str() {
                        Some("request") => &e,
                        Some("call") => &e["request"],
                        _ => continue,
                    };
                    if seen < n {
                        seen += 1;
                        continue;
                    }
                    if !same(req, request) {
                        let why = format!("call {} is not the one {stream} records", n + 1);
                        let more = serde_json::json!({ "recorded": req });
                        return refused(REPLAY_MISMATCH, why, more);
                    }
                    if e["type"] == "call" {
                        let body = get_body(&e, "text").unwrap_or_default();
                        return Ok(Some((req.clone(), e["response"].clone(), body)));
                    }
                    recorded = Some(e);
                    continue;
                };
                if e["call"] != r["call"] {
                    continue;
                }
                match e["type"].as_str() {
                    Some("response") => head = Some(e),
                    Some("body") => body.extend(get_body(&e, "text").unwrap_or_default()),
                    Some("end") => {
                        end = Some(e);
                        break 'read;
                    }
                    _ => {}
                }
                if body.len() > MAX_EVENT {
                    let why = format!("call {} recorded more than {MAX_EVENT} bytes", n + 1);
                    return refuse(StatusCode::BAD_GATEWAY, why);
                }
            }
        }
        let Some(recorded) = recorded else {
            return Ok(None);
        };
        let (Some(head), Some(true)) = (head, end.and_then(|e| e["done"].as_bool())) else {
            let why = format!("{stream} records no whole answer to call {}", n + 1);
            return refused(REPLAY_INCOMPLETE, why, serde_json::Value::Null);
        };
        Ok(Some((recorded, head, body)))
    }

    /// Copies a recorded call into `session` as one event, `call`: its request, its head and
    /// its answer, whole (`done`), so that the session holds it whole or not at all (within
    /// the door's room for the event, `append_as`).
    async fn copy(
        &self,
        tenant: &Tenant,
        session: &str,
        request: serde_json::Value,
        head: &serde_json::Value,
        body: &[u8],
    ) -> Result<(), Refusal> {
        let mut e = serde_json::json!({
            "type": "call", "call": request["call"], "request": request, "response": head,
            "done": true,
        });
        put_body(&mut e, "text", body);
        self.append_as(tenant, session, e.to_string().into())
            .await
            .map(drop)
    }

    /// One call of a time travel from `recording` into `session`, under the session's lock
    /// (`Proxy::session`), which this task holds to its end: the recorded answer to give
    /// (copied into the session, or the copy of a call sent again), or None for a live call,
    /// its request appended in its place.
    async fn travel(
        self,
        tenant: Arc<Tenant>,
        recording: String,
        until: usize,
        session: String,
        request: serde_json::Value,
    ) -> Result<Option<(serde_json::Value, Vec<u8>)>, Refusal> {
        let cell = self
            .part::<Proxy>()
            .session(&tenant.cfg.prefixes[0], &session);
        let Ok(mut stands) = tokio::time::timeout(self.body_timeout, cell.lock_owned()).await
        else {
            let why = format!("{session} is busy with another call: try again");
            return refuse(StatusCode::SERVICE_UNAVAILABLE, why);
        };
        self.held(&tenant, &session, &mut stands).await?;
        let n = stands.calls;
        let next = match n < until {
            true => self.recorded(&tenant, &recording, n, &request).await,
            false => Ok(None),
        };
        // (the call just copied, sent again: answered from the copy, not copied twice)
        let again = match stands.last == Some(key(&request)) {
            true => self.copied(&tenant, &session, &stands.last_at).await?,
            false => None,
        };
        match (next, again) {
            (Ok(Some((recorded, head, body))), _) => {
                self.copy(&tenant, &session, recorded, &head, &body).await?;
                Ok(Some((head, body)))
            }
            (_, Some(copy)) => Ok(Some(copy)),
            (Err(e), None) => Err(e),
            (Ok(None), None) if stands.copied.contains(&key(&request)) => {
                let why = format!(
                    "{session} already holds this call: a new run of the cassette records into a new session"
                );
                Err(refuse_as(
                    StatusCode::CONFLICT,
                    REPLAY_MISMATCH,
                    why,
                    serde_json::Value::Null,
                ))
            }
            // (past `until`, or past the recording's end: live, its request in its place)
            (Ok(None), None) => {
                self.append_as(&tenant, &session, request.to_string().into())
                    .await?;
                Ok(None)
            }
        }
    }

    /// Reads `session` on from where `stands` last stood: the calls it copied, their requests,
    /// and its last call if that was a copy (with the position of the page it is in).
    async fn held(
        &self,
        tenant: &Tenant,
        session: &str,
        stands: &mut Stands,
    ) -> Result<(), Refusal> {
        loop {
            let (page, next) = self
                .read_as(tenant, session, &stands.at, READ_BYTES)
                .await?;
            if page.is_empty() {
                return Ok(());
            }
            for e in &page {
                let Ok(e) = serde_json::from_slice::<serde_json::Value>(&e.payload) else {
                    continue;
                };
                match e["type"].as_str() {
                    // (a live call: what follows is no retry of the call last copied; live
                    // calls are not counted, as they come only past `until` or the recording)
                    Some("request") => stands.last = None,
                    Some("call") => {
                        stands.calls += 1;
                        let k = key(&e["request"]);
                        stands.copied.push(k);
                        (stands.last, stands.last_at) = (Some(k), stands.at.clone());
                    }
                    _ => {}
                }
            }
            stands.at = next;
        }
    }

    /// The head and answer of the last call copied into `session`, in the page at `at` or
    /// after (None: it is not there to be read).
    async fn copied(
        &self,
        tenant: &Tenant,
        session: &str,
        at: &str,
    ) -> Result<Option<(serde_json::Value, Vec<u8>)>, Refusal> {
        let (mut at, mut last) = (at.to_string(), None);
        loop {
            let (page, next) = self.read_as(tenant, session, &at, READ_BYTES).await?;
            if page.is_empty() {
                break;
            }
            at = next;
            for e in &page {
                if let Ok(e) = serde_json::from_slice::<serde_json::Value>(&e.payload)
                    && e["type"] == "call"
                {
                    last = Some(e);
                }
            }
        }
        Ok(last.map(|e: serde_json::Value| {
            (
                e["response"].clone(),
                get_body(&e, "text").unwrap_or_default(),
            )
        }))
    }
}

/// A time travel's session's lock, and where it stands.
type Held = Arc<tokio::sync::Mutex<Stands>>;

/// A call found in a recording: its request, its head, its answer.
type Recorded = (serde_json::Value, serde_json::Value, Vec<u8>);

/// Where a time travel's session stands (`Http::held`): `calls` it copied and their keys,
/// its last call's key if that was a copy and the position of the page it is in, and the
/// position read up to.
#[derive(Default)]
pub(crate) struct Stands {
    calls: usize,
    copied: Vec<u64>,
    last: Option<u64>,
    last_at: String,
    at: String,
}

/// Whether two calls' requests are the same call: upstream, method, path and body.
fn same(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    ["upstream", "method", "path", "body", "body_base64"]
        .iter()
        .all(|k| a[k] == b[k])
}

/// A call's request as a key: what `same` compares.
fn key(r: &serde_json::Value) -> u64 {
    let k = serde_json::json!([
        r["upstream"],
        r["method"],
        r["path"],
        r["body"],
        r["body_base64"]
    ]);
    xxhash_rust::xxh3::xxh3_64(k.to_string().as_bytes())
}

/// A recorded answer as the agent gets it: its status, the headers worth keeping, its bytes.
fn answer(head: &serde_json::Value, body: Vec<u8>) -> Result<Response<Body>, Refusal> {
    let status = head["status"].as_u64().unwrap_or(500) as u16;
    let mut r = Response::builder().status(status);
    for (k, v) in head["headers"].as_object().into_iter().flatten() {
        if let (true, Some(v)) = (kept(k), v.as_str()) {
            r = r.header(k.as_str(), v);
        }
    }
    match r.body(Full::new(Bytes::from(body)).boxed()) {
        Ok(r) => Ok(r),
        Err(e) => refuse(StatusCode::BAD_GATEWAY, format!("the recorded answer: {e}")),
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use hyper::header::{HeaderName, HeaderValue};
    use proptest::prelude::*;

    /// One server-sent event's lines: a field each, Anthropic's and OpenAI's ends among them.
    fn event() -> impl Strategy<Value = Vec<String>> {
        let line = prop_oneof![
            Just("event: message_stop".to_string()),
            Just("data: [DONE]".to_string()),
            Just("data:[DONE]".to_string()),
            Just("event:message_stop".to_string()),
            Just("data:  [DONE]".to_string()),
            Just(": ping".to_string()),
            "(event|data|id): [a-z_{}\":\\[\\] ]{0,12}",
        ];
        prop::collection::vec(line, 1..4)
    }

    /// Whether an event's lines end the answer: Anthropic's `message_stop`, OpenAI's `[DONE]`.
    fn ends(lines: &[String]) -> bool {
        let end = [
            "event: message_stop",
            "data: [DONE]",
            "data:[DONE]",
            "event:message_stop",
        ];
        (lines.iter()).any(|l| end.contains(&l.as_str()))
    }

    proptest! {
        /// Why: the copy of an answer is recorded an event at a time while the bytes go on as
        /// they come, cut wherever the network cut them. Whatever the cuts, the events come
        /// out whole and the same, nothing is lost or added, and the answer is done exactly
        /// when a complete event ended it.
        #[test]
        fn server_sent_events_come_out_whole_and_the_same_however_the_bytes_are_cut(
            events in prop::collection::vec((event(), any::<bool>()), 0..6),
            torn in "(data: [a-z]{0,5})?",
            cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..8),
        ) {
            let mut bytes = vec![];
            for (lines, crlf) in &events {
                let nl = if *crlf { "\r\n" } else { "\n" };
                for l in lines {
                    bytes.extend(format!("{l}{nl}").as_bytes());
                }
                bytes.extend(nl.as_bytes());
            }
            let whole = bytes.len();
            bytes.extend(torn.as_bytes());
            let mut at: Vec<usize> = cuts.iter().map(|i| i.index(bytes.len() + 1)).collect();
            at.sort();
            let (mut sse, mut out, mut from) = (Sse::default(), vec![], 0);
            for to in at.into_iter().chain([bytes.len()]) {
                let got = sse.push(&bytes[from..to]);
                // (each piece ends where an event does)
                prop_assert!(got.is_empty() || got.ends_with(b"\n\n") || got.ends_with(b"\r\n\r\n"));
                out.extend(got);
                from = to;
            }
            prop_assert_eq!(out.len(), whole);
            prop_assert_eq!(sse.done, events.iter().any(|(l, _)| ends(l)));
            out.extend(sse.rest());
            prop_assert_eq!(out, bytes);
        }

        /// Why: an event too long to hold is taken as it comes: whatever is taken when,
        /// nothing is lost or added.
        #[test]
        fn bytes_taken_mid_event_lose_and_add_nothing(
            bytes in prop::collection::vec(prop_oneof![Just(b'\n'), Just(b'a'), Just(b'\r')], 0..60),
            cuts in prop::collection::vec((any::<prop::sample::Index>(), any::<bool>()), 0..8),
        ) {
            let mut at: Vec<_> = cuts.iter().map(|(i, t)| (i.index(bytes.len() + 1), *t)).collect();
            at.sort();
            let (mut sse, mut out, mut from) = (Sse::default(), vec![], 0);
            for (to, take) in at.into_iter().chain([(bytes.len(), false)]) {
                out.extend(sse.push(&bytes[from..to]));
                if take {
                    out.extend(sse.take());
                }
                from = to;
            }
            out.extend(sse.rest());
            prop_assert_eq!(out, bytes);
        }

        /// Why: the provider authenticates the request by its own headers, which must reach
        /// it unchanged, while a hop's headers (and those `Connection` names) are this
        /// connection's alone and Icecore's own (its key, its session) are not the provider's
        /// to see.
        #[test]
        fn the_provider_s_headers_go_on_and_a_hop_s_and_icecore_s_do_not(
            mine in prop::collection::vec(("[a-z][a-z0-9-]{0,10}", "[ -~]{0,12}"), 0..6),
            named in "[a-z][a-z0-9-]{0,10}",
        ) {
            let mut h = HeaderMap::new();
            let provider = [
                ("authorization", "Bearer sk-1"), ("x-api-key", "sk-2"),
                ("anthropic-version", "2023-06-01"), ("anthropic-beta", "a,b"),
                ("openai-organization", "org"), ("openai-project", "p"),
                ("content-type", "application/json"),
            ];
            let hop = [
                ("connection", format!("keep-alive, {named}")), ("keep-alive", "5".into()),
                ("proxy-authorization", "x".into()), ("te", "trailers".into()),
                ("trailer", "x".into()), ("transfer-encoding", "chunked".into()),
                ("upgrade", "h2c".into()), ("proxy-authenticate", "x".into()),
                ("host", "gw".into()), ("content-length", "3".into()),
                ("accept-encoding", "gzip".into()), ("icecore-key", "k".into()),
                ("icecore-session", "acme/s".into()), ("icecore-replay", "acme/r".into()),
                (named.as_str(), "x".into()),
            ];
            for (k, v) in provider {
                h.append(k, HeaderValue::from_static(v));
            }
            for (k, v) in &hop {
                h.append(HeaderName::from_bytes(k.as_bytes()).unwrap(), v.parse().unwrap());
            }
            for (k, v) in &mine {
                h.append(HeaderName::from_bytes(k.as_bytes()).unwrap(), v.parse().unwrap());
            }
            let out = forwarded(&h);
            let dropped = |k: &str| hop.iter().any(|(n, _)| *n == k) || k == named;
            for k in h.keys() {
                let want: Vec<_> = if dropped(k.as_str()) { vec![] } else { h.get_all(k).iter().collect() };
                prop_assert_eq!(out.get_all(k).iter().collect::<Vec<_>>(), want, "{}", k);
            }
            for (k, v) in provider {
                if !dropped(k) {
                    prop_assert_eq!(out.get(k).unwrap(), v);
                }
            }
            prop_assert!(out.keys().all(|k| h.contains_key(k)));
        }

        /// Why: the provider's answer reaches the agent through the door's origin, not the
        /// provider's: a cookie it sets would be the door's, for every page of that origin,
        /// and its CORS headers would say which pages may read the door (P1). Both stay
        /// behind, the rest goes on as a request's does (failed first: both went on).
        #[test]
        fn an_answer_s_cookies_and_cors_stay_behind(
            mine in prop::collection::vec(("[a-z][a-z0-9-]{0,10}", "[ -~]{0,12}"), 0..6),
        ) {
            let mut h = HeaderMap::new();
            let behind = [
                "set-cookie", "access-control-allow-origin", "access-control-allow-credentials",
                "access-control-allow-headers", "access-control-allow-methods",
                "access-control-expose-headers", "access-control-max-age",
            ];
            for k in behind {
                h.append(k, HeaderValue::from_static("x"));
            }
            for (k, v) in &mine {
                h.append(HeaderName::from_bytes(k.as_bytes()).unwrap(), v.parse().unwrap());
            }
            let out = answered(&h);
            let mut want = forwarded(&h);
            for k in behind {
                want.remove(k);
            }
            prop_assert_eq!(out, want);
        }

        /// Why: a replay's position is its tenant's alone. Each name counts its calls from 0;
        /// past `most` names a tenant's least recently used is forgotten, and never another
        /// tenant's (one tenant's many replays must not send another's back to its first call).
        #[test]
        fn replays_count_each_name_and_a_tenant_forgets_only_its_own(
            most in 1usize..4,
            steps in prop::collection::vec((0usize..3, 0usize..5), 0..60),
        ) {
            let mut r = Replays::new(most);
            // the reference: each tenant's names, least recently used first, with their counts
            let mut model: Vec<Vec<(usize, usize)>> = vec![vec![]; 3];
            for (t, by) in steps {
                let names = &mut model[t];
                let want = match names.iter().position(|(b, _)| *b == by) {
                    Some(i) => {
                        let (b, n) = names.remove(i);
                        names.push((b, n + 1));
                        n
                    }
                    None => {
                        if names.len() >= most {
                            names.remove(0);
                        }
                        names.push((by, 1));
                        0
                    }
                };
                prop_assert_eq!(r.next(&format!("t{t}/"), &format!("s{by}")), want);
            }
        }

        /// Why: a call goes to the host its upstream names, whatever path a client sends:
        /// the path is never read as another authority (SSRF).
        #[test]
        fn a_call_goes_to_its_upstream_s_host_whatever_the_path(
            path in "(/[ -~]{0,20}){0,3}(\\?[ -~]{0,10})?",
            host in "[a-z]{1,8}\\.(com|io)",
        ) {
            let base = format!("https://{host}");
            if let Some((_, path)) = route(&format!("/v1/proxy/anthropic{path}"))
                && let Some(u) = url(&base, path)
            {
                prop_assert_eq!(u.host_str(), Some(host.as_str()));
            }
        }

        /// Why: an upstream's base may name a path (a provider's account, a deployment); no
        /// path a client sends reaches above it (P1: `/v1/proxy/<upstream>/../../admin`), in
        /// any spelling the URL's parser resolves (`%2e`, `\\`): such a call goes nowhere
        /// (failed first: `/../../admin` went to the host's `/admin`).
        #[test]
        fn a_call_stays_under_its_upstream_s_base(
            segments in prop::collection::vec(
                prop::sample::select(vec!["..", ".", "%2e%2e", "%2E.", ".%2e", "a", "%2f..", "..%5c..", "v1", "a.b", "..."]),
                0..6,
            ),
            seps in prop::collection::vec(prop::sample::select(vec!["/", "\\"]), 6),
        ) {
            let base = "https://host.io/scoped/v1";
            let mut path = String::new();
            for (s, sep) in segments.iter().zip(&seps) {
                path.push_str(if path.is_empty() { "/" } else { sep });
                path.push_str(s);
            }
            // (a path of plain segments goes, under the base)
            let plain = segments.iter().all(|s| ["a", "v1", "a.b", "..."].contains(s));
            prop_assert!(!plain || url(base, &path).is_some_and(|u| u.path() == format!("/scoped/v1{}", path.replace('\\', "/"))), "{}", path);
            if let Some(u) = url(base, &path) {
                prop_assert_eq!(u.host_str(), Some("host.io"));
                prop_assert!(u.path() == "/scoped/v1" || u.path().starts_with("/scoped/v1/"), "{} from {}", u, path);
            }
        }

        /// Why: an upstream the config names wrong is refused at the start, loudly, not at a
        /// call: a base with no host, another scheme, a query, a fragment or credentials (a
        /// call's path and query go after the base).
        #[test]
        fn the_door_refuses_an_upstream_that_is_no_base_url(
            bad in prop::sample::select(vec![
                "api.anthropic.com", "ftp://host.io", "https://host.io/v1?key=1",
                "https://host.io#x", "https://user:pw@host.io", "file:///etc", "https://",
            ]),
            good in prop::sample::select(vec!["https://host.io", "http://127.0.0.1:8080/scoped/v1/"]),
        ) {
            let open = |base: &str| {
                let cfg = serde_json::json!({
                    "nodes": [], "node_token": "t", "tokens": [], "proxy_upstreams": {"p": base},
                });
                Proxy::new(&serde_json::from_value(cfg).unwrap()).map(|_| ())
            };
            let e = open(bad).unwrap_err().to_string();
            prop_assert!(e.contains("proxy_upstreams.p"), "{}", e);
            prop_assert!(open(good).is_ok());
        }

        /// Why: the door keeps where time travels' sessions stand, `open_streams` of them. A
        /// session it knows is never a reason to forget another; a new one past the bound
        /// forgets one no call holds; one a call holds is never forgotten (its lock would
        /// split in two).
        #[test]
        fn the_door_keeps_most_sessions_and_forgets_only_idle_ones(
            most in 1usize..4,
            steps in prop::collection::vec((0usize..6, any::<bool>()), 0..40),
        ) {
            let cfg = serde_json::json!({
                "nodes": [], "node_token": "t", "tokens": [], "open_streams": most,
            });
            let p = Proxy::new(&serde_json::from_value(cfg).unwrap()).unwrap();
            let mut held: Vec<(usize, Held)> = vec![];
            for (s, hold) in steps {
                let before: Vec<String> = p.sessions.lock().keys().map(|k| k.1.clone()).collect();
                let known = before.contains(&format!("s{s}"));
                let h = p.session("t/", &format!("s{s}"));
                let after = p.sessions.lock();
                // (a known session forgets none unless past the bound; every session a call
                // holds is kept, the same)
                if known && before.len() <= most {
                    prop_assert_eq!(after.len(), before.len());
                }
                for (n, h) in &held {
                    let k = ("t/".to_string(), format!("s{}", n));
                    let same = after.get(&k).is_some_and(|a| Arc::ptr_eq(a, h));
                    prop_assert!(same, "a session a call holds was forgotten");
                }
                let busy = held.len() + usize::from(!held.iter().any(|(n, _)| *n == s));
                prop_assert!(after.len() <= most.max(busy), "{} > {}", after.len(), most);
                drop(after);
                if hold {
                    held.push((s, h));
                }
            }
        }

        /// Why: the upstream is the path's first segment, and the rest goes to it as it came,
        /// so that a client's own base URL plus its paths reach the provider's.
        #[test]
        fn a_proxy_path_names_its_upstream_and_keeps_the_rest(
            up in "[a-z0-9_-]{1,10}", rest in "(/[ -~]{0,10}){0,3}",
        ) {
            let path = format!("/v1/proxy/{up}{rest}");
            prop_assert_eq!(route(&path), Some((up.as_str(), rest.as_str())));
            // (no upstream named: none)
            let (none, other) = (format!("/v1/proxy/{rest}"), format!("/v1/streams/{up}{rest}"));
            prop_assert_eq!(route(&none), None);
            prop_assert_eq!(route(&other), None);
        }
    }
}

#[cfg(test)]
mod model {
    use super::*;

    /// The door's products in these tests: the proxy alone.
    const PRODUCTS: icecore_gateway::http::Products = |cfg| Ok(vec![Arc::new(Proxy::new(cfg)?)]);
    use icecore_node::node::LocalNode as Node;
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;

    /// A call a provider was sent: its head (lower case) and body.
    type Sent = (String, Vec<u8>);

    /// A provider that answers every call with `head` and then `chunks`, one after another,
    /// each once `gate` lets it; the calls it was sent (head and body), in order.
    struct Provider {
        at: SocketAddr,
        calls: Arc<parking_lot::Mutex<Vec<Sent>>>,
        gate: Arc<Semaphore>,
    }

    async fn provider(head: &str, chunks: Vec<Vec<u8>>, gate: usize) -> Provider {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (at, calls, gate) = (
            l.local_addr().unwrap(),
            Arc::default(),
            Arc::new(Semaphore::new(gate)),
        );
        let p = Provider {
            at,
            calls: Arc::clone(&calls),
            gate: gate.clone(),
        };
        let head =
            format!("HTTP/1.1 {head}\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n");
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                let (calls, gate, head, chunks) =
                    (calls.clone(), gate.clone(), head.clone(), chunks.clone());
                tokio::spawn(async move {
                    let (h, body) = read_request(&mut s).await;
                    calls.lock().push((h, body));
                    s.write_all(head.as_bytes()).await.unwrap();
                    for c in chunks {
                        gate.acquire().await.unwrap().forget();
                        // (the provider breaks off)
                        if c == CLOSE {
                            return;
                        }
                        let c = [format!("{:x}\r\n", c.len()).as_bytes(), &c, b"\r\n"].concat();
                        if s.write_all(&c).await.is_err() {
                            return;
                        }
                    }
                    let _ = s.write_all(b"0\r\n\r\n").await;
                });
            }
        });
        p
    }

    /// A provider's chunk that closes the connection mid-answer.
    const CLOSE: &[u8] = b"<close>";

    /// A request's head (lower case) and its body, of `content-length` bytes.
    async fn read_request(s: &mut TcpStream) -> (String, Vec<u8>) {
        let mut got = vec![];
        while !got.windows(4).any(|w| w == b"\r\n\r\n") {
            let mut b = [0; 4096];
            let n = s.read(&mut b).await.unwrap();
            assert!(n > 0, "the request ended early");
            got.extend(&b[..n]);
        }
        let end = got.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let head = String::from_utf8_lossy(&got[..end]).to_ascii_lowercase();
        let len: usize = (head.lines())
            .find_map(|l| l.strip_prefix("content-length: "))
            .map_or(0, |n| n.trim().parse().unwrap());
        let mut body = got[end..].to_vec();
        while body.len() < len {
            let mut b = [0; 4096];
            let n = s.read(&mut b).await.unwrap();
            body.extend(&b[..n]);
        }
        (head, body)
    }

    /// A door to a node of its own that proxies `anthropic` to `upstream`.
    async fn door(upstream: SocketAddr) -> (SocketAddr, Arc<Node>, tempfile::TempDir) {
        let (node_at, node, dir) = node().await;
        let at = door_to(node_at, upstream, serde_json::json!({})).await;
        (at, node, dir)
    }

    /// A node alone, and where it listens.
    async fn node() -> (SocketAddr, Arc<Node>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = icecore_gateway::testkit::one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        (node_at, node, dir)
    }

    /// A door to the node at `node_at` that proxies `anthropic` to `upstream`, its config
    /// changed by `more`'s fields.
    async fn door_to(
        node_at: SocketAddr,
        upstream: SocketAddr,
        more: serde_json::Value,
    ) -> SocketAddr {
        door_with(node_at, upstream, more).await.0
    }

    /// As `door_to`, and the door, and its tenancy (which counts what each tenant used).
    async fn door_with(
        node_at: SocketAddr,
        upstream: SocketAddr,
        more: serde_json::Value,
    ) -> (
        SocketAddr,
        Arc<Http>,
        Arc<icecore_gateway::admit::testing::Counted>,
    ) {
        let mut config = serde_json::json!({
            "nodes": [format!("tcp://{node_at}")], "node_token": "tok",
            "tokens": [{"token": "acme", "prefixes": ["acme/"]},
                       {"token": "acme-reads", "prefixes": ["acme/"], "write": false}],
            "proxy_upstreams": {"anthropic": format!("http://{upstream}"), "down": "http://127.0.0.1:1"},
        });
        for (k, v) in more.as_object().unwrap() {
            config[k] = v.clone();
        }
        let cfg = serde_json::from_value(config).unwrap();
        let (http, counted) = icecore_gateway::testkit::open_counted(&cfg, PRODUCTS).unwrap();
        let at = http.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
        (at.unwrap(), http, counted)
    }

    /// Appends `event` to `stream` as tenant `acme`, as a recording written by hand.
    async fn post_event(at: SocketAddr, stream: &str, event: &serde_json::Value) {
        post_text(at, stream, &event.to_string()).await
    }

    /// Appends `body` to `stream` as tenant `acme`, as it is.
    async fn post_text(at: SocketAddr, stream: &str, body: &str) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST /v1/streams/{stream}/events HTTP/1.0\r\nauthorization: Bearer acme\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        s.write_all(&[head.as_bytes(), body.as_bytes()].concat())
            .await
            .unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let said = String::from_utf8_lossy(&got);
        assert!(said.starts_with("HTTP/1.0 200"), "{stream}: {said}");
    }

    /// A call through the door with `more` of the head; the connection, its head sent.
    async fn send(at: SocketAddr, path: &str, more: &str, body: &[u8]) -> TcpStream {
        let mut s = TcpStream::connect(at).await.unwrap();
        // (HTTP/1.0: the answer's end is the connection's)
        let head = format!(
            "POST {path} HTTP/1.0\r\nx-api-key: sk-1\r\nanthropic-version: 2023-06-01\r\n{more}content-length: {}\r\n\r\n",
            body.len()
        );
        s.write_all(&[head.as_bytes(), body].concat())
            .await
            .unwrap();
        s
    }

    /// A whole call: the status, the answer's head (lower case) and its body.
    async fn call(at: SocketAddr, path: &str, more: &str, body: &[u8]) -> (u16, String, Vec<u8>) {
        let mut s = send(at, path, more, body).await;
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let end = got.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let head = String::from_utf8_lossy(&got[..end]).to_ascii_lowercase();
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        (status, head, got[end..].to_vec())
    }

    /// The recording in `stream`, as JSON events, once it holds `until` of them.
    async fn recording(at: SocketAddr, stream: &str, until: usize) -> Vec<serde_json::Value> {
        for _ in 0..500 {
            let (mut events, mut cursor) = (vec![], String::new());
            loop {
                let path = format!("/v1/streams/{stream}/events?cursor={cursor}");
                let mut s = TcpStream::connect(at).await.unwrap();
                let head = format!("GET {path} HTTP/1.0\r\nauthorization: Bearer acme\r\n\r\n");
                s.write_all(head.as_bytes()).await.unwrap();
                let mut got = vec![];
                s.read_to_end(&mut got).await.unwrap();
                let end = got.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                let page: serde_json::Value =
                    serde_json::from_slice(&got[end..]).unwrap_or_default();
                let more = page["events"].as_array().cloned().unwrap_or_default();
                if more.is_empty() {
                    break;
                }
                // (an event that is not JSON is no part of a recording)
                events.extend(more.iter().filter_map(|e| {
                    serde_json::from_slice::<serde_json::Value>(&icecore_gateway::http::event_body(
                        e,
                    )?)
                    .ok()
                }));
                cursor = page["cursor"].as_str().unwrap().to_string();
            }
            if events.len() >= until {
                return events;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{stream} never held {until} events");
    }

    /// The recording in `stream` once it holds its call's end.
    async fn ended(at: SocketAddr, stream: &str) -> Vec<serde_json::Value> {
        let mut events = recording(at, stream, 1).await;
        while events.last().unwrap()["type"] != "end" {
            events = recording(at, stream, events.len() + 1).await;
        }
        events
    }

    /// The answer's bytes as the recording holds them.
    fn recorded_body(events: &[serde_json::Value]) -> Vec<u8> {
        (events.iter().filter(|e| e["type"] == "body"))
            .flat_map(|e| get_body(e, "text").unwrap())
            .collect()
    }

    /// Anthropic's events, each sent in two halves; the third's halves each longer than a
    /// piece (held past `PIECE`, it is recorded as it comes).
    fn anthropic() -> (Vec<u8>, Vec<Vec<u8>>) {
        let long = "x".repeat(3 * PIECE);
        let events = [
            "event: message_start\ndata: {\"type\":\"message_start\"}\n\n".to_string(),
            "event: content_block_delta\ndata: {\"text\":\"hello\"}\n\n".into(),
            format!("event: content_block_delta\ndata: {{\"text\":\"{long}\"}}\n\n"),
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
        ];
        let chunks = (events.iter())
            .flat_map(|e| {
                let (a, b) = e.as_bytes().split_at(e.len() / 2);
                [a.to_vec(), b.to_vec()]
            })
            .collect();
        (events.concat().into_bytes(), chunks)
    }

    const SSE: &str = "200 OK\r\ncontent-type: text/event-stream\r\nrequest-id: req_1\r\nx-ratelimit-remaining: 9\r\nkeep-alive: timeout=5";

    /// Why: the proxy is the agent's way to its provider. The answer reaches the agent byte
    /// for byte, with the provider's headers; the provider gets the agent's own headers and
    /// none of Icecore's; and the session records the request, the answer's head and every
    /// byte of it, and its end. A replay then answers the same call with the same bytes,
    /// counted by its own session, and refuses one that is not the call recorded.
    #[tokio::test]
    async fn a_call_reaches_the_provider_comes_back_whole_and_is_recorded_and_replayed() {
        let (answer, chunks) = anthropic();
        let p = provider(SSE, chunks, usize::MAX >> 4).await;
        let (at, _node, _dir) = door(p.at).await;
        let body = br#"{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}"#;
        let more =
            "icecore-key: acme\r\nicecore-session: acme/s1\r\nconnection: x-mine\r\nx-mine: 1\r\n";
        let (status, head, got) =
            call(at, "/v1/proxy/anthropic/v1/messages?beta=true", more, body).await;
        assert_eq!(status, 200, "{head}");
        assert!(got == answer, "the answer came back otherwise");
        assert!(
            head.contains("request-id: req_1") && !head.contains("keep-alive"),
            "{head}"
        );
        let (sent, sent_body) = p.calls.lock()[0].clone();
        assert!(
            sent.starts_with("post /v1/messages?beta=true http/1.1"),
            "{sent}"
        );
        assert!(
            sent.contains("x-api-key: sk-1") && sent.contains("anthropic-version: 2023-06-01"),
            "{sent}"
        );
        assert!(
            !sent.contains("icecore-") && !sent.contains("x-mine"),
            "{sent}"
        );
        assert_eq!(sent_body, body);
        let events = ended(at, "acme/s1").await;
        let req = &events[0];
        assert_eq!(
            (req["type"].as_str(), req["method"].as_str()),
            (Some("request"), Some("POST"))
        );
        assert_eq!(req["path"], "/v1/messages?beta=true");
        assert_eq!(get_body(req, "body").unwrap(), body);
        assert_eq!(events[1]["type"], "response");
        assert_eq!(events[1]["status"], 200);
        assert_eq!(events[1]["headers"]["request-id"], "req_1");
        assert_eq!(events[1]["headers"]["x-ratelimit-remaining"], "9");
        // (only the headers worth keeping: not the hop's)
        let kept: Vec<_> = events[1]["headers"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        assert_eq!(
            kept,
            ["content-type", "request-id", "x-ratelimit-remaining"]
        );
        assert!(recorded_body(&events) == answer);
        let end = events.last().unwrap();
        assert_eq!(
            (end["type"].as_str(), end["done"].as_bool()),
            (Some("end"), Some(true))
        );
        assert!(events.iter().all(|e| e["call"] == req["call"]));
        // (the provider's keys are the agent's: never recorded)
        for e in &events {
            assert!(
                !e.to_string().contains("sk-1") && !e.to_string().contains("sk-2"),
                "{e}"
            );
        }

        // a replay: the same call answered from the recording, and nothing sent on
        let replay = "icecore-key: acme-reads\r\nicecore-replay: acme/s1\r\n";
        let path = "/v1/proxy/anthropic/v1/messages?beta=true";
        let (status, head, got) = call(at, path, replay, body).await;
        assert_eq!(status, 200, "{head}");
        assert!(got == answer);
        assert!(
            head.contains("request-id: req_1") && head.contains("text/event-stream"),
            "{head}"
        );
        assert_eq!(p.calls.lock().len(), 1);
        // its second call: none recorded
        let (status, _, got) = call(at, path, replay, body).await;
        assert_eq!(status, 409, "{}", String::from_utf8_lossy(&got));
        assert!(String::from_utf8_lossy(&got).contains(REPLAY_MISMATCH));
        // counted by its own session: a new one starts at the first call, and another body is refused
        let other = "icecore-key: acme\r\nicecore-replay: acme/s1\r\nicecore-session: acme/r2\r\n";
        let (status, _, got) = call(at, path, other, b"{}").await;
        let said: serde_json::Value = serde_json::from_slice(&got).unwrap();
        assert_eq!(
            (status, said["code"].as_str()),
            (409, Some(REPLAY_MISMATCH))
        );
        assert_eq!(said["recorded"]["call"], req["call"]);
        let other = "icecore-key: acme\r\nicecore-replay: acme/s1\r\nicecore-session: acme/r3\r\n";
        assert_eq!(call(at, path, other, body).await.0, 200);
    }

    /// Why: who may call, and where it is recorded, are the tenant's: a call with no key, no
    /// session, a stream out of its reach, or an upstream not configured is refused before
    /// anything goes; and a provider that cannot be reached is a 502, recorded as a call that
    /// did not end.
    #[tokio::test]
    async fn a_call_is_refused_unless_it_names_its_tenant_session_and_upstream() {
        let p = provider(SSE, vec![], 0).await;
        let (at, _node, _dir) = door(p.at).await;
        let path = "/v1/proxy/anthropic/v1/messages";
        let cases = [
            ("", path, 401),
            (
                "icecore-key: nobody\r\nicecore-session: acme/a\r\n",
                path,
                401,
            ),
            ("icecore-key: acme\r\n", path, 400),
            ("icecore-key: acme\r\nicecore-session: __acme\r\n", path, 400),
            ("icecore-key: acme\r\nicecore-session: bolt/a\r\n", path, 403),
            (
                "icecore-key: acme-reads\r\nicecore-session: acme/a\r\n",
                path,
                403,
            ),
            ("icecore-key: acme\r\nicecore-replay: bolt/a\r\n", path, 403),
            // (a time travel records the rest somewhere, and counts in calls)
            (
                "icecore-key: acme\r\nicecore-replay: acme/a\r\nicecore-replay-until: 1\r\n",
                path,
                400,
            ),
            (
                "icecore-key: acme\r\nicecore-replay: acme/a\r\nicecore-session: acme/b\r\nicecore-replay-until: x\r\n",
                path,
                400,
            ),
            (
                "icecore-key: acme\r\nicecore-session: acme/a\r\n",
                "/v1/proxy/nope/v1/messages",
                404,
            ),
        ];
        for (more, path, want) in cases {
            let (status, _, got) = call(at, path, more, b"{}").await;
            assert_eq!(status, want, "{more}: {}", String::from_utf8_lossy(&got));
        }
        assert!(p.calls.lock().is_empty());
        let more = "icecore-key: acme\r\nicecore-session: acme/down\r\n";
        let (status, _, _) = call(at, "/v1/proxy/down/v1/messages", more, b"{}").await;
        assert_eq!(status, 502);
        let events = recording(at, "acme/down", 2).await;
        assert_eq!(
            (events[1]["type"].as_str(), events[1]["done"].as_bool()),
            (Some("end"), Some(false))
        );
        // a replay of a call with no answer recorded
        let replay = "icecore-key: acme\r\nicecore-replay: acme/down\r\n";
        assert_eq!(
            call(at, "/v1/proxy/down/v1/messages", replay, b"{}")
                .await
                .0,
            409
        );
    }

    /// Why: an upstream's base may name a path, and a call reaches nothing above it however
    /// it spells `..` (P1): it is refused, nothing goes to the provider, nothing is recorded.
    /// A call under it goes, and the provider's cookies and CORS headers stay behind: they
    /// would be the door's origin's (failed first: `/../../admin` went to the provider's
    /// `/admin`, and its cookie and CORS headers came back).
    #[tokio::test]
    async fn a_call_stays_under_its_upstream_s_path_and_its_cookies_stay_behind() {
        let head = format!(
            "{SSE}\r\nset-cookie: s=1\r\naccess-control-allow-origin: *\r\naccess-control-allow-credentials: true"
        );
        let p = provider(&head, vec![b"data: [DONE]\n\n".to_vec()], 1).await;
        let (node_at, _node, _dir) = node().await;
        let up = serde_json::json!({ "scoped": format!("http://{}/scoped/v1", p.at) });
        let at = door_to(node_at, p.at, serde_json::json!({ "proxy_upstreams": up })).await;
        let more = "icecore-key: acme\r\nicecore-session: acme/scoped\r\n";
        for path in [
            "/../../admin",
            "/%2e%2e/%2E%2e/admin",
            "/..%5c..%5cadmin",
            "/v1/..",
        ] {
            let (status, _, got) = call(at, &format!("/v1/proxy/scoped{path}"), more, b"{}").await;
            assert_eq!(status, 400, "{path}: {}", String::from_utf8_lossy(&got));
        }
        assert!(p.calls.lock().is_empty());
        let (status, head, _) = call(at, "/v1/proxy/scoped/messages?x=1", more, b"{}").await;
        assert_eq!(status, 200);
        assert!(head.contains("request-id: req_1"), "{head}");
        assert!(
            !head.contains("set-cookie") && !head.contains("access-control-"),
            "{head}"
        );
        let sent = p.calls.lock()[0].0.clone();
        assert!(sent.starts_with("post /scoped/v1/messages?x=1 "), "{sent}");
        // (the refused calls recorded nothing: the first event is the call that went)
        let events = recording(at, "acme/scoped", 1).await;
        assert_eq!(events[0]["path"], "/messages?x=1");
    }

    /// Why: a resume needs the answer whole, and the agent may be gone before it ends. The
    /// agent goes away after the first chunk; the provider is still read to its end and the
    /// session records all of it. And an answer that is no event stream (a provider's JSON)
    /// is recorded as it came, done when it ends.
    #[tokio::test]
    async fn an_agent_that_goes_away_leaves_the_answer_recorded_whole() {
        let (answer, chunks) = anthropic();
        let p = provider(SSE, chunks, 1).await;
        let (at, _node, _dir) = door(p.at).await;
        let more = "icecore-key: acme\r\nicecore-session: acme/gone\r\n";
        let mut s = send(at, "/v1/proxy/anthropic/v1/messages", more, b"{}").await;
        let mut b = [0; 4096];
        let mut got = vec![];
        while !got.windows(4).any(|w| w == b"\r\n\r\n") || got.ends_with(b"\r\n\r\n") {
            let n = s.read(&mut b).await.unwrap();
            assert!(n > 0);
            got.extend(&b[..n]);
        }
        drop(s);
        tokio::time::sleep(Duration::from_millis(100)).await;
        p.gate.add_permits(100);
        let events = ended(at, "acme/gone").await;
        assert!(recorded_body(&events) == answer);
        assert_eq!(events.last().unwrap()["done"], true);

        let json = provider(
            "200 OK\r\ncontent-type: application/json",
            vec![b"{\"a\":".to_vec(), b"1}".to_vec()],
            9,
        )
        .await;
        let (at, _node2, _dir2) = door(json.at).await;
        let more = "icecore-key: acme\r\nicecore-session: acme/json\r\n";
        let (status, _, got) = call(at, "/v1/proxy/anthropic/v1/messages", more, b"{}").await;
        assert_eq!((status, got.as_slice()), (200, &b"{\"a\":1}"[..]));
        let events = ended(at, "acme/json").await;
        assert_eq!(recorded_body(&events), b"{\"a\":1}");
        assert_eq!(events.last().unwrap()["done"], true);
    }

    /// Why: whatever the call and the answer, nothing is lost or made up. A body that is not
    /// UTF-8 is recorded and replayed as its bytes; a body cut short or never sent is refused
    /// (400, 408) and sends nothing; an answer the provider breaks off mid-event is recorded
    /// to its last byte and not done; a recording whose head cannot be answered with is a
    /// 502, not a made-up answer; and the replays' counts are held to `open_streams` names.
    #[tokio::test]
    async fn odd_calls_and_answers_are_recorded_as_they_are_or_refused() {
        let (event, torn) = ("data: {\"a\":1}\n\n", "data: tor");
        let chunks = vec![
            event.as_bytes().to_vec(),
            torn.as_bytes().to_vec(),
            CLOSE.to_vec(),
        ];
        let p = provider(SSE, chunks, usize::MAX >> 4).await;
        let (node_at, _node, _dir) = node().await;
        let more = serde_json::json!({ "body_timeout_ms": 300, "open_streams": 2 });
        let at = door_to(node_at, p.at, more).await;
        let path = "/v1/proxy/anthropic/v1/messages";

        // a body that is not UTF-8, broken off mid-event
        let binary = [0xff, 0xfe, 0, 1];
        let rec = "icecore-key: acme\r\nicecore-session: acme/bin\r\n";
        let (status, _, got) = call(at, path, rec, &binary).await;
        assert_eq!(
            (status, got.as_slice()),
            (200, format!("{event}{torn}").as_bytes())
        );
        let events = ended(at, "acme/bin").await;
        assert_eq!(get_body(&events[0], "body").unwrap(), binary);
        assert!(events[0].get("body_base64").is_some());
        assert_eq!(recorded_body(&events), format!("{event}{torn}").as_bytes());
        assert_eq!(events.last().unwrap()["done"], false);

        // an answer that did not end is not replayed as if it had
        let replay = "icecore-key: acme\r\nicecore-replay: acme/bin\r\n";
        let (status, _, got) = call(at, path, replay, &binary).await;
        let said: serde_json::Value = serde_json::from_slice(&got).unwrap();
        assert_eq!(
            (status, said["code"].as_str()),
            (409, Some(REPLAY_INCOMPLETE))
        );
        assert_eq!(p.calls.lock().len(), 1);

        // a body cut short, and one that never comes
        let mut h =
            format!("POST {path} HTTP/1.0\r\n{rec}content-length: 10\r\n\r\nabc").into_bytes();
        let mut s = TcpStream::connect(at).await.unwrap();
        s.write_all(&h).await.unwrap();
        s.shutdown().await.unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        assert!(
            String::from_utf8_lossy(&got).starts_with("HTTP/1.0 400"),
            "{}",
            String::from_utf8_lossy(&got)
        );
        h.truncate(h.len() - 3);
        let mut s = TcpStream::connect(at).await.unwrap();
        s.write_all(&h).await.unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        assert!(
            String::from_utf8_lossy(&got).starts_with("HTTP/1.0 408"),
            "{}",
            String::from_utf8_lossy(&got)
        );
        assert_eq!(p.calls.lock().len(), 1);

        // a recording written by hand, whose head cannot be answered with
        let request = |c: &str| serde_json::json!({"type": "request", "call": c, "upstream": "anthropic", "method": "POST", "path": "/v1/messages", "body": "{}"});
        let head = |c: &str, h: serde_json::Value| serde_json::json!({"type": "response", "call": c, "status": 200, "headers": h});
        let end = |c: &str| serde_json::json!({"type": "end", "call": c, "done": true});
        for e in [
            request("c"),
            head("c", serde_json::json!({"content-type": "bad\nvalue"})),
            end("c"),
        ] {
            post_event(at, "acme/fake", &e).await;
        }
        let replay = "icecore-key: acme\r\nicecore-replay: acme/fake\r\n";
        assert_eq!(call(at, path, replay, b"{}").await.0, 502);

        // one that answers with headers not worth keeping: they are not sent back; and one
        // with no end; among them another call's events, one of a kind a replay does not
        // read, and one that is not JSON
        let h = serde_json::json!({"content-type": "text/plain", "set-cookie": "x"});
        let body = serde_json::json!({"type": "body", "call": "d", "text": "hi"});
        let note = serde_json::json!({"type": "note", "call": "d"});
        post_text(at, "acme/hand", "not json").await;
        for e in [
            request("d"),
            head("d", h),
            request("e"),
            note,
            body,
            end("d"),
            head("e", serde_json::json!({})),
        ] {
            post_event(at, "acme/hand", &e).await;
        }
        let replay = "icecore-key: acme\r\nicecore-replay: acme/hand\r\n";
        let (status, head, got) = call(at, path, replay, b"{}").await;
        assert_eq!((status, got.as_slice()), (200, &b"hi"[..]), "{head}");
        assert!(
            head.contains("content-type: text/plain") && !head.contains("set-cookie"),
            "{head}"
        );
        let (status, _, got) = call(at, path, replay, b"{}").await;
        let said: serde_json::Value = serde_json::from_slice(&got).unwrap();
        assert_eq!(
            (status, said["code"].as_str()),
            (409, Some(REPLAY_INCOMPLETE))
        );

        // a recorded answer of `MAX_EVENT` bytes is answered with, and one past it is not held
        let mb = serde_json::json!({"type": "body", "call": "f", "text": "y".repeat(1 << 20)});
        for (stream, mbs, want) in [
            ("acme/edge", MAX_EVENT >> 20, 200),
            ("acme/huge", (MAX_EVENT >> 20) + 1, 502),
        ] {
            post_event(at, stream, &request("f")).await;
            let h =
                serde_json::json!({"type": "response", "call": "f", "status": 200, "headers": {}});
            post_event(at, stream, &h).await;
            for _ in 0..mbs {
                post_event(at, stream, &mb).await;
            }
            post_event(at, stream, &end("f")).await;
            let replay = format!("icecore-key: acme\r\nicecore-replay: {stream}\r\n");
            let (status, _, got) = call(at, path, &replay, b"{}").await;
            assert_eq!(status, want, "{stream}");
            assert!(want != 200 || got.len() == MAX_EVENT);
        }

        // a call's body says its length, and is at most `MAX_CALL`: refused before it is read
        let mut s = TcpStream::connect(at).await.unwrap();
        s.write_all(format!("POST {path} HTTP/1.0\r\n{rec}\r\n").as_bytes())
            .await
            .unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        assert!(
            String::from_utf8_lossy(&got).starts_with("HTTP/1.0 411"),
            "{}",
            String::from_utf8_lossy(&got)
        );
        let mut s = TcpStream::connect(at).await.unwrap();
        let h = format!(
            "POST {path} HTTP/1.0\r\n{rec}content-length: {}\r\n\r\n",
            MAX_CALL + 1
        );
        s.write_all(h.as_bytes()).await.unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let said = String::from_utf8_lossy(&got);
        assert!(said.starts_with("HTTP/1.0 413"), "{said}");
        assert!(said.contains("a call's body is at most"), "{said}");
        assert_eq!(p.calls.lock().len(), 1);
    }

    /// Why: a replay holds only what it answers with. The first call of a recording whose
    /// second call is large is answered having read about a page: not the whole stream,
    /// however large (several replays of a large stream at once must not hold it each).
    #[tokio::test]
    async fn a_replay_reads_only_as_far_as_its_call() {
        let p = provider(SSE, vec![], 0).await;
        let (node_at, _node, _dir) = node().await;
        let (at, _http, counted) = door_with(node_at, p.at, serde_json::json!({})).await;
        let request = |c: &str, b: &str| serde_json::json!({"type": "request", "call": c, "upstream": "anthropic", "method": "POST", "path": "/v1/messages", "body": b});
        let head = |c: &str| serde_json::json!({"type": "response", "call": c, "status": 200, "headers": {}});
        let body = |c: &str, t: String| serde_json::json!({"type": "body", "call": c, "text": t});
        let end = |c: &str| serde_json::json!({"type": "end", "call": c, "done": true});
        for e in [
            request("a", "1"),
            head("a"),
            body("a", "one".into()),
            end("a"),
            request("b", "2"),
            head("b"),
        ] {
            post_event(at, "acme/big", &e).await;
        }
        // (letters at random: lz4 finds no match in them, zstd stores them in about 0.6 of
        // their bytes, so a page of stored bytes reads up to about twice as many)
        let mut x = 1u64;
        let mut text = || -> String {
            (0..1 << 20)
                .map(|_| {
                    x = x
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    (b'a' + (x >> 59) as u8 % 26) as char
                })
                .collect()
        };
        let large: Vec<String> = (0..6).map(|_| text()).collect();
        for t in &large {
            post_event(at, "acme/big", &body("b", t.clone())).await;
        }
        post_event(at, "acme/big", &end("b")).await;
        let read = || counted.used("acme/", icecore_gateway::admit::Use::ReadBytes);
        let before = read();
        let path = "/v1/proxy/anthropic/v1/messages";
        let replay = "icecore-key: acme\r\nicecore-replay: acme/big\r\n";
        let (status, _, got) = call(at, path, replay, b"1").await;
        assert_eq!((status, got.as_slice()), (200, &b"one"[..]));
        let first = read() - before;
        // (call b's 6 MiB read whole would be past it)
        assert!(first < 3 << 20, "{first} bytes read for a call of 3");
        let (status, _, got) = call(at, path, replay, b"2").await;
        assert!(status == 200 && got == large.concat().as_bytes());
    }

    /// Why: an agent that stops reading does not hold the recording up: past
    /// `body_timeout` it is left behind, and the answer is read and recorded whole.
    /// Why: an agent that stops reading holds up neither the recording nor the door. The
    /// recording goes on whole; the agent left behind (it read nothing for `body_timeout`) is
    /// cut off once it reads again, with no last chunk that would say it has the answer whole,
    /// and its connection gives back its place among the door's (P0.6; failed first: its
    /// answer waited forever once `tee` let go of it, and the place with it).
    #[tokio::test]
    async fn an_agent_that_stops_reading_does_not_hold_the_recording_up() {
        let event = format!("data: {}\n\n", "x".repeat(64 << 10));
        // (7.5 MiB: past what the kernel and hyper hold for a client that reads nothing, about
        // 4.5 MiB on loopback, and no more: recorded through fsynced appends, CI's load stalls it)
        let chunks = vec![event.into_bytes(); 120];
        let all = chunks.concat();
        let p = provider(SSE, chunks, usize::MAX >> 4).await;
        let (node_at, _node, _dir) = node().await;
        let more = serde_json::json!({ "body_timeout_ms": 300 });
        let (at, http, _) = door_with(node_at, p.at, more).await;
        // (the door's accept holds one place while it waits for a connection)
        let idle = icecore_gateway::frames::MAX_CONNS - 1;
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = "POST /v1/proxy/anthropic/v1/messages HTTP/1.1\r\nhost: x\r\n\
                    icecore-key: acme\r\nicecore-session: acme/stuck\r\ncontent-length: 2\r\n\r\n{}";
        s.write_all(head.as_bytes()).await.unwrap();
        let mut b = [0; 1024];
        assert!(s.read(&mut b).await.unwrap() > 0);
        // (the agent reads no more, and stays connected)
        let events = tokio::time::timeout(Duration::from_secs(30), ended(at, "acme/stuck"))
            .await
            .expect("the recording is held up by the agent");
        assert!(recorded_body(&events) == all);
        // the agent reads again: what was on its way, then the connection's end, no last chunk
        let mut got = vec![];
        let read = tokio::time::timeout(Duration::from_secs(10), s.read_to_end(&mut got));
        let _ = read.await.expect("the agent left behind waits forever");
        assert!(!got.is_empty() && !got.ends_with(b"0\r\n\r\n"));
        for _ in 0..100 {
            if http.conns.available_permits() == idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the agent's connection holds its place");
    }

    /// Why: an agent on HTTP/1.1 is told its answer ended whole by the last chunk, and keeps
    /// its connection for its next call: only one left behind is cut (mutants: the answer's
    /// end taken for one left behind was cut, and no test told, each on HTTP/1.0).
    #[tokio::test]
    async fn a_whole_answer_ends_with_its_last_chunk_and_keeps_the_connection() {
        let p = provider(SSE, vec![b"data: [DONE]\n\n".to_vec()], usize::MAX >> 4).await;
        let (at, _node, _dir) = door(p.at).await;
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = "POST /v1/proxy/anthropic/v1/messages HTTP/1.1\r\nhost: x\r\n\
                    icecore-key: acme\r\nicecore-session: acme/whole\r\ncontent-length: 2\r\n\r\n{}";
        for _ in 0..2 {
            s.write_all(head.as_bytes()).await.unwrap();
            let mut got = vec![];
            while !got.ends_with(b"0\r\n\r\n") {
                let mut b = [0; 1024];
                let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut b));
                let n = n.await.expect("the answer's end").unwrap();
                assert!(n > 0, "cut: {}", String::from_utf8_lossy(&got));
                got.extend(&b[..n]);
            }
            assert!(String::from_utf8_lossy(&got).contains("data: [DONE]"));
        }
    }

    /// Why: a client that never reads keeps no place at the door (P0.6: no route's answer was
    /// bounded in time, and such readers held the door's places as long as they liked). Its
    /// connection is dropped once the door could write it nothing for `write_timeout_ms`,
    /// and the recording goes on whole (failed first: its place was held to the test's end).
    #[tokio::test]
    async fn a_client_that_never_reads_is_dropped_and_gives_back_its_place() {
        let event = format!("data: {}\n\n", "x".repeat(64 << 10));
        // (7.5 MiB: past what the kernel and hyper hold for a client that reads nothing, about
        // 4.5 MiB on loopback, and no more: recorded through fsynced appends, CI's load stalls it)
        let chunks = vec![event.into_bytes(); 120];
        let all = chunks.concat();
        let p = provider(SSE, chunks, usize::MAX >> 4).await;
        let (node_at, _node, _dir) = node().await;
        let more = serde_json::json!({ "body_timeout_ms": 600_000, "write_timeout_ms": 500 });
        let (at, http, _) = door_with(node_at, p.at, more).await;
        let idle = icecore_gateway::frames::MAX_CONNS - 1;
        let rec = "icecore-key: acme\r\nicecore-session: acme/never\r\n";
        let _s = send(at, "/v1/proxy/anthropic/v1/messages", rec, b"{}").await;
        // (the client reads nothing, and stays connected)
        let events = tokio::time::timeout(Duration::from_secs(30), ended(at, "acme/never"))
            .await
            .expect("the recording is held up by the client");
        assert!(recorded_body(&events) == all);
        for _ in 0..100 {
            if http.conns.available_permits() == idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the client's connection holds its place");
    }

    /// Why: a recording that can no longer be appended to stops, and the agent's answer does
    /// not: the nodes cut off mid-answer, the agent still gets every byte.
    #[tokio::test]
    async fn a_recording_cut_off_from_the_nodes_stops_and_the_answer_goes_on() {
        let (answer, chunks) = anthropic();
        let p = provider(SSE, chunks, 1).await;
        let (node_at, _node, _dir) = node().await;
        let (via, relay) = icecore_gateway::testkit::relay(node_at).await;
        let more = serde_json::json!({ "append_deadline_ms": 1000, "rpc_timeout_ms": 300 });
        let at = door_to(via, p.at, more).await;
        let rec = "icecore-key: acme\r\nicecore-session: acme/cut\r\n";
        let mut s = send(at, "/v1/proxy/anthropic/v1/messages", rec, b"{}").await;
        let mut got = vec![];
        while !got.windows(4).any(|w| w == b"\r\n\r\n") || got.ends_with(b"\r\n\r\n") {
            let mut b = [0; 4096];
            let n = s.read(&mut b).await.unwrap();
            assert!(n > 0);
            got.extend(&b[..n]);
        }
        relay.abort();
        tokio::time::sleep(Duration::from_millis(100)).await;
        p.gate.add_permits(100);
        s.read_to_end(&mut got).await.unwrap();
        let end = got.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        assert!(got[end..] == answer);
        // (and the recording's appends give up within their deadline)
        tokio::time::sleep(Duration::from_secs(3)).await;
    }

    /// Why: the recording keeps up with the answer, and says only what the answer said. An
    /// event too long to hold is recorded while it is still coming; what comes while an
    /// append is on its way is coalesced into few appends, not one an event; and an event
    /// stream that ends without the provider's last event is not done.
    #[tokio::test]
    async fn the_recording_keeps_up_with_the_answer_and_says_whether_it_ended() {
        let (node_at, _node, _dir) = node().await;
        let rec = |s: &str| format!("icecore-key: acme\r\nicecore-session: acme/{s}\r\n");
        let path = "/v1/proxy/anthropic/v1/messages";

        // a long event: its first half (more than a piece) is recorded before the rest is sent
        let (answer, chunks) = anthropic();
        let p = provider(SSE, chunks, 5).await;
        let at = door_to(node_at, p.at, serde_json::json!({})).await;
        let s = send(at, path, &rec("long"), b"{}").await;
        let mut events = recording(at, "acme/long", 1).await;
        while recorded_body(&events).len() < answer.len() / 3 {
            events = recording(at, "acme/long", events.len() + 1).await;
        }
        assert!(events.iter().all(|e| e["type"] != "end"));
        p.gate.add_permits(100);
        drop(s);
        assert!(recorded_body(&ended(at, "acme/long").await) == answer);

        // 300 events at once: few appends; and no `message_stop`: not done
        let many: Vec<Vec<u8>> = (0..300)
            .map(|i| format!("event: content_block_delta\ndata: {{\"i\":{i}}}\n\n").into_bytes())
            .collect();
        let p = provider(SSE, many.clone(), usize::MAX >> 4).await;
        let at = door_to(node_at, p.at, serde_json::json!({})).await;
        assert_eq!(call(at, path, &rec("many"), b"{}").await.2, many.concat());
        let events = ended(at, "acme/many").await;
        assert!(recorded_body(&events) == many.concat());
        let bodies = events.iter().filter(|e| e["type"] == "body").count();
        assert!(bodies < 100, "{bodies} appends for 300 events");
        assert_eq!(events.last().unwrap()["done"], false);
    }

    /// A provider's small answer, and its chunks.
    fn small() -> (Vec<u8>, Vec<Vec<u8>>) {
        let chunks = vec![
            b"event: message_start\ndata: {}\n\n".to_vec(),
            b"event: message_stop\ndata: {}\n\n".to_vec(),
        ];
        (chunks.concat(), chunks)
    }

    /// Records calls with these bodies in `stream`, and waits until each is whole there.
    async fn record(at: SocketAddr, stream: &str, bodies: &[&[u8]]) {
        let rec = format!("icecore-key: acme\r\nicecore-session: {stream}\r\n");
        for body in bodies {
            assert_eq!(
                call(at, "/v1/proxy/anthropic/v1/messages", &rec, body)
                    .await
                    .0,
                200
            );
        }
        let ends = |e: &[serde_json::Value]| e.iter().filter(|e| e["type"] == "end").count();
        let mut events = recording(at, stream, 1).await;
        while ends(&events) < bodies.len() {
            events = recording(at, stream, events.len() + 1).await;
        }
    }

    /// The headers of a time travel from `recording` into `session`, up to call `until`.
    fn travel(recording: &str, session: &str, until: usize) -> String {
        format!(
            "icecore-key: acme\r\nicecore-replay: {recording}\r\nicecore-session: {session}\r\nicecore-replay-until: {until}\r\n"
        )
    }

    /// The bodies of the calls `stream` holds, in order: copied (`call`) and live (`request`).
    async fn calls_in(at: SocketAddr, stream: &str) -> Vec<Vec<u8>> {
        (recording(at, stream, 0).await.iter())
            .filter_map(|e| match e["type"].as_str() {
                Some("call") => get_body(&e["request"], "body"),
                Some("request") => get_body(e, "body"),
                _ => None,
            })
            .collect()
    }

    /// Why: time travel. A session replayed up to call `until` answers its first calls from
    /// the recording (the provider is not asked) and copies them into the new session, then
    /// goes live and records the rest there: the new session is a whole recording of its
    /// own, replayed with no provider at all. Its position is the session's, not the door's:
    /// a gateway started again mid-run goes on where the session stands.
    #[tokio::test]
    async fn time_travel_replays_the_first_calls_and_records_the_rest_live() {
        let (answer, chunks) = small();
        let p = provider(SSE, chunks, usize::MAX >> 4).await;
        let (node_at, _node, _dir) = node().await;
        let at = door_to(node_at, p.at, serde_json::json!({})).await;
        let path = "/v1/proxy/anthropic/v1/messages";
        record(at, "acme/rec", &[b"1", b"2", b"3"]).await;
        assert_eq!(p.calls.lock().len(), 3);

        let fork = travel("acme/rec", "acme/fork", 2);
        for (body, asked) in [(b"1", 3), (b"2", 3)] {
            let (status, head, got) = call(at, path, &fork, body).await;
            assert_eq!((status, got.as_slice()), (200, answer.as_slice()), "{head}");
            assert!(head.contains("request-id: req_1"), "{head}");
            assert_eq!(p.calls.lock().len(), asked);
        }
        // (another gateway, as one started again: it goes on from the session)
        let at = door_to(node_at, p.at, serde_json::json!({})).await;
        let (status, _, got) = call(at, path, &fork, b"3").await;
        assert_eq!((status, got.as_slice()), (200, answer.as_slice()));
        assert_eq!(p.calls.lock().len(), 4);
        assert_eq!(p.calls.lock()[3].1, b"3");
        let mut events = recording(at, "acme/fork", 1).await;
        while events.last().unwrap()["type"] != "end" {
            events = recording(at, "acme/fork", events.len() + 1).await;
        }
        assert_eq!(
            calls_in(at, "acme/fork").await,
            [b"1".to_vec(), b"2".to_vec(), b"3".to_vec()]
        );
        // a copied call again after a live one: no retry of it, but a second run (409)
        let (status, _, got) = call(at, path, &fork, b"2").await;
        assert_eq!(status, 409, "{}", String::from_utf8_lossy(&got));
        assert_eq!(calls_in(at, "acme/fork").await.len(), 3);

        // the fork replayed whole, with no provider asked
        let again =
            "icecore-key: acme\r\nicecore-replay: acme/fork\r\nicecore-session: acme/again\r\n";
        for body in [b"1", b"2", b"3"] {
            let (status, _, got) = call(at, path, again, body).await;
            assert_eq!((status, got.as_slice()), (200, answer.as_slice()));
        }
        assert_eq!(p.calls.lock().len(), 4);
    }

    /// Why: a model client sends a call again after an error, and may send calls at once. A
    /// copied call is one event: copies of the same call sent at once, or sent again, leave
    /// it in the session once and answer each the same. A second run into a session that
    /// already holds the run is refused, not recorded live after it. And an `until` past the
    /// recording's last call goes live at its end.
    #[tokio::test]
    async fn time_travel_copies_each_call_once_and_refuses_a_second_run() {
        let (answer, chunks) = small();
        let p = provider(SSE, chunks, usize::MAX >> 4).await;
        let (at, _node, _dir) = door(p.at).await;
        let path = "/v1/proxy/anthropic/v1/messages";
        record(at, "acme/rec", &[b"1", b"2"]).await;

        // (the session may hold other events: they are no calls)
        post_text(at, "acme/twice", "not json").await;
        post_event(at, "acme/twice", &serde_json::json!({"type": "note"})).await;
        let twice = travel("acme/rec", "acme/twice", 2);
        // a call that is not the recording's first is refused, and copies nothing
        let (status, _, got) = call(at, path, &twice, b"x").await;
        let said: serde_json::Value = serde_json::from_slice(&got).unwrap();
        assert_eq!(
            (status, said["code"].as_str()),
            (409, Some(REPLAY_MISMATCH)),
            "{said}"
        );
        let at_once = (0..5).map(|_| call(at, path, &twice, b"1"));
        for (status, _, got) in futures::future::join_all(at_once).await {
            assert_eq!((status, got.as_slice()), (200, answer.as_slice()));
        }
        assert_eq!(calls_in(at, "acme/twice").await, [b"1".to_vec()]);
        for _ in 0..2 {
            let (status, _, got) = call(at, path, &twice, b"2").await;
            assert_eq!((status, got.as_slice()), (200, answer.as_slice()));
        }
        assert_eq!(
            calls_in(at, "acme/twice").await,
            [b"1".to_vec(), b"2".to_vec()]
        );
        // a second run: its first call is one the session already holds
        let (status, _, got) = call(at, path, &twice, b"1").await;
        let said: serde_json::Value = serde_json::from_slice(&got).unwrap();
        assert_eq!(
            (status, said["code"].as_str()),
            (409, Some(REPLAY_MISMATCH)),
            "{said}"
        );
        assert_eq!(calls_in(at, "acme/twice").await.len(), 2);
        assert_eq!(p.calls.lock().len(), 2);

        // past the recording's end: live
        let long = travel("acme/rec", "acme/long", 5);
        for body in [b"1", b"2", b"9"] {
            assert_eq!(call(at, path, &long, body).await.0, 200);
        }
        assert_eq!(p.calls.lock().len(), 3);
        assert_eq!(p.calls.lock()[2].1, b"9");
    }

    /// A relay to `node` that holds each chunk `delay` before passing it on, either way.
    async fn slow_relay(node: SocketAddr, delay: Duration) -> SocketAddr {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let via = l.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((from, _)) = l.accept().await {
                let to = TcpStream::connect(node).await.unwrap();
                let ((fr, fw), (tr, tw)) = (from.into_split(), to.into_split());
                let pass = |mut r: tokio::net::tcp::OwnedReadHalf,
                            mut w: tokio::net::tcp::OwnedWriteHalf| async move {
                    let mut b = vec![0; 1 << 16];
                    while let Ok(n) = r.read(&mut b).await {
                        tokio::time::sleep(delay).await;
                        if n == 0 || w.write_all(&b[..n]).await.is_err() {
                            return;
                        }
                    }
                };
                tokio::spawn(pass(fr, tw));
                tokio::spawn(pass(tr, fw));
            }
        });
        via
    }

    /// Why: a model client gives up on a call (a timeout) and sends it again, whenever. The
    /// call's copy goes on to its end however the first request ends, under the session's
    /// lock, so the call sent again finds it and is answered from it: the session holds
    /// each call once, whenever the first request was dropped.
    #[tokio::test]
    async fn a_time_travel_call_dropped_mid_copy_and_sent_again_is_copied_once() {
        let (answer, chunks) = small();
        let p = provider(SSE, chunks, usize::MAX >> 4).await;
        let (node_at, _node, _dir) = node().await;
        let at = door_to(node_at, p.at, serde_json::json!({})).await;
        record(at, "acme/rec", &[b"1", b"2"]).await;
        let via = slow_relay(node_at, Duration::from_millis(20)).await;
        let slow = door_to(via, p.at, serde_json::json!({})).await;
        let path = "/v1/proxy/anthropic/v1/messages";
        for d in 0..16u64 {
            let session = format!("acme/drop-{d}");
            let travel = travel("acme/rec", &session, 2);
            let s = send(slow, path, &travel, b"1").await;
            tokio::time::sleep(Duration::from_millis(15 * d)).await;
            drop(s);
            let (status, _, got) = call(slow, path, &travel, b"1").await;
            assert_eq!(
                (status, got.as_slice()),
                (200, answer.as_slice()),
                "{session}"
            );
            tokio::time::sleep(Duration::from_millis(400)).await;
            assert_eq!(calls_in(at, &session).await, [b"1".to_vec()], "{session}");
        }
    }

    /// Why: a session's lock is its own. A call that waits past `body_timeout` for its
    /// session is told to come back (503), while another session's call goes on; sessions
    /// past `open_streams` are forgotten and read again from their start.
    #[tokio::test]
    async fn each_time_travel_session_has_its_own_lock_and_a_bounded_wait() {
        let (answer, chunks) = small();
        let p = provider(SSE, chunks, usize::MAX >> 4).await;
        let (node_at, _node, _dir) = node().await;
        let at = door_to(node_at, p.at, serde_json::json!({})).await;
        record(at, "acme/rec", &[b"1", b"2"]).await;
        let via = slow_relay(node_at, Duration::from_millis(100)).await;
        let more = serde_json::json!({ "body_timeout_ms": 300, "open_streams": 1 });
        let slow = door_to(via, p.at, more).await;
        let path = "/v1/proxy/anthropic/v1/messages";
        let (x, y) = (
            travel("acme/rec", "acme/x", 2),
            travel("acme/rec", "acme/y", 2),
        );
        let ((a, _, aw), (b, _, bw), (c, _, got)) = tokio::join!(
            call(slow, path, &x, b"1"),
            async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                call(slow, path, &x, b"1").await
            },
            async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                call(slow, path, &y, b"1").await
            },
        );
        // (with what each said: a 502 on CI twice, whose cause the codes alone did not say)
        let said = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        let bodies = (said(&aw), said(&bw), said(&got));
        assert_eq!((a, b, c), (200, 503, 200), "{bodies:?}");
        assert_eq!(got, answer);
        // (one session at most: x was forgotten for y, and is read again from its start)
        assert_eq!(call(slow, path, &x, b"2").await.0, 200);
        assert_eq!(calls_in(at, "acme/x").await, [b"1".to_vec(), b"2".to_vec()]);
        // (and a third, with x and y idle: one of them goes)
        assert_eq!(
            call(slow, path, &travel("acme/rec", "acme/z", 2), b"1")
                .await
                .0,
            200
        );
    }
}
