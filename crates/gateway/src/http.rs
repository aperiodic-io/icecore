//! The HTTP door (see the crate's header for the requests).
//!
//! - **The gateway is the writer** of a stream appended to over HTTP: one `Producer` a stream
//!   (`Http::writer`), context extents on, a writer log named after this gateway process. A
//!   stream's appends through one gateway go one at a time, in the order they arrive; through
//!   two gateways they are two writer logs, each with its own arena.
//! - **An append is stored at least once.** The client has no identity to retry under: one
//!   whose answer was lost and who sends the event again stores it twice. The SDK's producer
//!   is the exactly-once path.
//! - **Unless the client encoded it.** A client with the codec (`Content-Type: EXTENTS`) is
//!   its own writer log's encoder, and names each event's batch in its `Idempotency-Key`
//!   (`<writer>:<epoch>:<seq>`). The door checks the bytes (`extents::check`) and sends them
//!   as that batch, a function of the request alone: a retry through any gateway, a
//!   restarted one too, is a duplicate (the Door model in crates/models/src/client.rs). The answer's `next_seq` is
//!   the key of the log's next event. A 409 says the key names other bytes: nothing of the
//!   request is stored, and the event goes again in a new writer log, from a reset.
//! - **A position is a page's.** A read answers with the position after the events it gave,
//!   and a tail sends each read as one message whose id is that position, so a client that
//!   reconnects with `Last-Event-ID` gets the next message and none again.
//! - **Or the client owns the stream** (`Http::claim`, `Http::owned_append`): the door takes
//!   it over on the client's behalf and holds the owner under its epoch (`Owners`); an append
//!   of an epoch it does not hold is refused, never served by an owner rebuilt
//!   (the design notes, O2).
//! - **Every stream here is an extents stream.** A reader gets an error for a stream that was
//!   written without the mode (by an SDK that did not set it).
use crate::Config;
use crate::admit::{self, Grant, Use};
use crate::frames::Shared;
use anyhow::Result;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{self, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use icecore_client::owned::{ControlEvent, ForkRefused, Owner};
use icecore_client::{Client, Consumer, Cursor, Event, Producer};
use icecore_node::keys::LEDGER;
use icecore_node::node::{TokenConfig, constant_time_eq};
use icecore_wire::client::Refused;
use icecore_wire::cursor::{cursor_from_wire, cursor_to_wire};
use icecore_wire::proto::{OWNER, Refused as OwnerRefused, WireCursor};
use icecore_wire::rpc::Meter;
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

// (a child of this module's, for the door's own parts: `Http`, `Tenant`, `Refusal`)
#[path = "proxy.rs"]
pub mod proxy;

pub(crate) type Body = BoxBody<Bytes, Infallible>;

/// Most bytes of one event appended over HTTP. A larger one is the SDK's (it sends an event
/// in chunks as it reads it; here the whole body is held while it is encoded).
pub const MAX_EVENT: usize = 64 << 20;
/// The content type of an append whose body is an event the client encoded
/// (`icecore_wire::extents::Encoder::encode`), sent with its `Idempotency-Key`.
pub const EXTENTS: &str = "application/x-icecore-extents";
/// Bytes of stored batches a read looks at by default, and at most. What a page holds is
/// bounded apart from it: the events of a read rebuild to about
/// `icecore_client::POLL_REBUILT_BYTES` at most (and one event whatever its size), and the
/// page's position is after the last of them.
pub const READ_BYTES: u32 = 1 << 20;
const MAX_READ_BYTES: u32 = 8 << 20;
/// Most bytes of a stream's name: what the nodes store (a longer one could be routed and
/// never appended to).
pub(crate) const MAX_NAME: usize = icecore_wire::proto::MAX_NAME;
/// Tails open at once: each holds its stream's arena while it follows it. (Eight tenants at
/// `TENANT_TAILS` fill the door.)
const MAX_TAILS: usize = 1024;
/// Tails a tenant's token has open at once: no tenant holds all of the door's.
pub const TENANT_TAILS: usize = 128;
/// Bytes of stored batches one digest request reads at most: it covers what it read, and its
/// position says where that ends.
const DIGEST_BYTES: u32 = 256 << 20;
/// A tail with nothing to send says so this often, so that a dead connection is noticed.
const KEEP_ALIVE: Duration = Duration::from_secs(15);

/// What a request asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    List,
    Usage,
    Append(String),
    Read(String),
    Tail(String),
    Delete(String),
    /// `POST /v1/streams/<s>/claim`: the gateway takes the stream over as its owner.
    Claim(String),
    /// `POST /v1/streams/<s>/fork`: the gateway forks the owned stream (`{at, to}`).
    Fork(String),
    /// `POST /v1/streams/<s>/checkpoint` (the owner's state) and `/handoff` (`{to, note}`):
    /// an owner's control event (F1-4, `control_event`).
    Checkpoint(String),
    Handoff(String),
    /// `POST /v1/streams/<s>/share?ttl_s=`: a read-only link to the stream (`share`).
    Share(String),
    /// `POST /v1/traces`: OTLP/HTTP spans (`crate::otlp`).
    Traces,
    /// `POST /v1/logs`: OTLP/HTTP log records (`crate::otlp`).
    Logs,
    /// `GET /v1/streams/<s>/digest`: the stream's history as a digest (`chain`).
    Digest(String),
    /// `POST /v1/agui/threads/<t>/events` (`/input`: true): an AG-UI thread's (`agui`).
    AguiPost(String, bool),
    /// `GET /v1/agui/threads/<t>/events` (`/input`: true): an AG-UI thread's, as SSE.
    AguiTail(String, bool),
    /// `GET /v1/streams/<s>/export?format=`: the stream as rows for eval tools (`export`).
    Export(String),
    /// `GET /v1/streams/<s>/cursor?group=`: a reader group's committed position (an agent's
    /// mailbox, `icecore_client::agent`), and `POST` to commit one.
    Position(String),
    Commit(String),
}

/// `%XX` decoded; None if it is not UTF-8 or a `%` is not followed by two hex digits.
pub fn percent_decode(s: &str) -> Option<String> {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < b.len() {
        if b[i] == b'%' {
            let hex = std::str::from_utf8(b.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// A stream's name as it goes into a path: `/` stays, since a name is a path under its
/// tenant's prefix.
pub fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// A name a stream may have here: 1 to `MAX_NAME` bytes, no control character (NUL, `\r`,
/// `\n`, ...) and no `..` segment among them, and not one of the nodes' own.
pub(crate) fn named(stream: String) -> Option<String> {
    let ok = !stream.is_empty()
        && stream.len() <= MAX_NAME
        && !stream.contains(|c: char| c.is_ascii_control())
        && !stream.split('/').any(|s| s == "..");
    (ok && !stream.starts_with("__") && !stream.starts_with(LEDGER)).then_some(stream)
}

/// The route of a method and a path (no query), for every request that needs a tenant's
/// token (`/health` does not, and is answered before). A stream's name is everything between
/// `/v1/streams/` and the last segment, which says what is asked of it; a name that ends in
/// `/events`, `/tail`, `/claim`, `/fork`, `/share`, `/checkpoint` or `/handoff` cannot be
/// deleted through this door.
pub fn route(method: &Method, path: &str) -> Option<Route> {
    if path == "/v1/streams" {
        return (method == Method::GET).then_some(Route::List);
    }
    if path == "/v1/usage" {
        return (method == Method::GET).then_some(Route::Usage);
    }
    if path == "/v1/traces" {
        return (method == Method::POST).then_some(Route::Traces);
    }
    if path == "/v1/logs" {
        return (method == Method::POST).then_some(Route::Logs);
    }
    if let Some((thread, input)) = crate::agui::route(path) {
        return match *method {
            Method::POST => Some(Route::AguiPost(thread, input)),
            Method::GET => Some(Route::AguiTail(thread, input)),
            _ => None,
        };
    }
    let rest = path.strip_prefix("/v1/streams/")?;
    let stream = |suffix: &str| named(percent_decode(rest.strip_suffix(suffix)?)?);
    match *method {
        Method::POST => (stream("/events").map(Route::Append))
            .or(stream("/claim").map(Route::Claim))
            .or(stream("/fork").map(Route::Fork))
            .or(stream("/checkpoint").map(Route::Checkpoint))
            .or(stream("/handoff").map(Route::Handoff))
            .or(stream("/share").map(Route::Share))
            .or(stream("/cursor").map(Route::Commit)),
        Method::GET => (stream("/events").map(Route::Read))
            .or(stream("/tail").map(Route::Tail))
            .or(stream("/digest").map(Route::Digest))
            .or(stream("/export").map(Route::Export))
            .or(stream("/cursor").map(Route::Position)),
        Method::DELETE => named(percent_decode(rest)?).map(Route::Delete),
        _ => None,
    }
}

/// An idempotency key, `<writer>:<epoch>:<seq>`: the batch identity of an event a client
/// encoded (its writer log and the event's first sequence number). None: not one.
pub fn idempotency_key(key: &str) -> Option<(String, u64, u64)> {
    let mut parts = key.rsplitn(3, ':');
    let (seq, epoch) = (parts.next()?.parse().ok()?, parts.next()?.parse().ok()?);
    let writer = parts
        .next()
        .filter(|w| !w.is_empty() && w.len() <= MAX_NAME)?;
    Some((writer.into(), epoch, seq))
}

/// A query string's parameters; None if one does not decode.
pub fn params(query: &str) -> Option<HashMap<String, String>> {
    let mut out = HashMap::new();
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.insert(percent_decode(k)?, percent_decode(&v.replace('+', " "))?);
    }
    Some(out)
}

/// A position as a client holds it: opaque to it, and safe in a URL and in an SSE id.
pub fn cursor_token(cursor: &Cursor, stream: &str) -> String {
    let wire = cursor_to_wire(cursor, stream);
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(&wire).expect("a cursor is JSON"))
}

/// Whether `stream` is raw at this door: one under `<tenant>/agents/`, the agent conventions'
/// streams of the Rust SDK (`icecore_client::agent`: a mailbox, its replies, a session's input
/// and output, a checkpoint store), whose producers write raw events, each message under its correlation
/// id as its dedup id. Its mode is its name's, so no append can change how it is read: this
/// door writes it raw and reads it as stored, and an encoded append or a dedup id elsewhere
/// is refused (the design notes).
pub(crate) fn raw_stream(stream: &str) -> bool {
    let mut parts = stream.splitn(3, '/');
    parts.next();
    parts.next() == Some("agents") && parts.next().is_some_and(|rest| !rest.is_empty())
}

/// The most bytes of a raw stream's event: what one plain batch takes (a raw writer cuts no
/// event in chunks: an agent's reader would get them cut), less room for the batch's head.
pub const RAW_EVENT: usize = icecore_wire::proto::MAX_BATCH_BYTES - (64 << 10);

/// An event too large for `stream`: `MAX_EVENT`, or `RAW_EVENT` for a raw stream.
fn too_large_in(stream: &str, len: usize) -> Result<(), Refusal> {
    match raw_stream(stream) && len > RAW_EVENT {
        true => refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("an event of an agent stream is at most {RAW_EVENT} bytes (one raw record)"),
        ),
        false => too_large(len),
    }
}

/// Whether an event's bytes begin as an encoded event an older gateway wrote into a raw
/// stream: a chunk tag, then format version 1 (the extents codec's). No gateway wrote a later
/// version there, so a raw event that begins as one is raw, and is read and put as such.
fn looks_encoded(p: &[u8]) -> bool {
    p.len() > 1 && p[0] <= icecore_wire::chunks::ABORT && p[1] == 1
}

/// A raw stream's event an older gateway wrote encoded (before `agents/` was raw) is refused
/// to its reader, never given as garbled bytes: this door writes no event that looks like one
/// there (`put`), so no key can wedge a raw stream's readers.
fn encoded_here(stream: &str, events: &[Event]) -> Result<()> {
    match events
        .iter()
        .find(|e| raw_stream(stream) && looks_encoded(&e.payload))
    {
        Some(e) => anyhow::bail!(
            "stream {stream} holds an encoded event ({} seq {}), written before streams under \
             agents/ were raw: it is not read as raw bytes",
            e.writer,
            e.seq
        ),
        None => Ok(()),
    }
}

/// The longest position token taken: a cursor of `MAX_CURSOR_LOGS` writer logs of names of
/// about 30 bytes (each log about 60 bytes of token), and within what a request's line or
/// header may hold (hyper's buffer, about 400 KiB).
pub const MAX_CURSOR_BYTES: usize = 256 << 10;

/// Where a client asked a read or a tail to start: at a cursor it holds (empty: the
/// stream's start), or at a time, the millisecond the nodes log at.
enum From {
    Cursor(String),
    Time(u64),
}

/// `cursor` and `from_time` as a client gave them (an empty cursor is none): where it asked
/// to start, or 400: both, or a time that is not one.
fn asked(cursor: Option<&String>, from_time: Option<&String>) -> Result<From, Refusal> {
    let cursor = cursor.filter(|c| !c.is_empty());
    let Some(t) = from_time else {
        return Ok(From::Cursor(cursor.cloned().unwrap_or_default()));
    };
    if cursor.is_some() {
        return refuse(
            StatusCode::BAD_REQUEST,
            "a read starts at a cursor or at a from_time, not both",
        );
    }
    match from_time_ms(t) {
        Some(ms) => Ok(From::Time(ms)),
        None => refuse(
            StatusCode::BAD_REQUEST,
            "from_time is microseconds since 1970",
        ),
    }
}

/// `from_time` (microseconds since 1970, digits only) as the millisecond the nodes log at,
/// floored so that the time's own millisecond is in; None: not a time.
pub fn from_time_ms(v: &str) -> Option<u64> {
    let digits = !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit());
    digits
        .then(|| v.parse::<u64>().ok())
        .flatten()
        .map(|us| us / 1000)
}

/// The position a token stands for (empty: the stream's start), or why it is none: not a
/// token this door gave, or over what a node takes (`MAX_CURSOR_LOGS` logs) or this door
/// does (`MAX_CURSOR_BYTES`). Refused here, nothing is sent to the nodes for it.
pub fn parse_cursor(token: &str, stream: &str) -> Result<Cursor, String> {
    use icecore_wire::proto::MAX_CURSOR_LOGS;
    if token.is_empty() {
        return Ok(Cursor::new());
    }
    if token.len() > MAX_CURSOR_BYTES {
        return Err(format!("a position is at most {MAX_CURSOR_BYTES} bytes"));
    }
    let not = || "not a position this service gave".to_string();
    let raw = URL_SAFE_NO_PAD.decode(token).map_err(|_| not())?;
    let wire: WireCursor = serde_json::from_slice(&raw).map_err(|_| not())?;
    if wire.len() > MAX_CURSOR_LOGS {
        return Err(format!(
            "a position names at most {MAX_CURSOR_LOGS} writer logs, this one {}: read on \
             from a position given since",
            wire.len()
        ));
    }
    Ok(cursor_from_wire(wire, stream))
}

/// An event as JSON: its body as `text` when it is UTF-8 (a model request is: escaping it
/// costs a few percent where base64 costs a third), else as `base64`.
pub fn event_json(e: &Event) -> serde_json::Value {
    let v = serde_json::json!({
        "writer": e.writer, "epoch": e.epoch, "seq": e.seq, "time_us": e.event_time_us,
    });
    with_body(v, &e.payload)
}

/// `v` with `body` as `text` when it is UTF-8, else as `base64`.
fn with_body(mut v: serde_json::Value, body: &[u8]) -> serde_json::Value {
    match std::str::from_utf8(body) {
        Ok(text) => v["text"] = text.into(),
        Err(_) => v["base64"] = STANDARD.encode(body).into(),
    }
    v
}

/// The body of an event as `event_json` wrote it.
pub fn event_body(v: &serde_json::Value) -> Option<Vec<u8>> {
    match v.get("text").and_then(|t| t.as_str()) {
        Some(text) => Some(text.as_bytes().to_vec()),
        None => STANDARD.decode(v.get("base64")?.as_str()?).ok(),
    }
}

/// A request refused: the status and the body, `{"error", "code", ...}` (`refusal_body`, or
/// a code of its own where a status has several: 409 is `conflict`, `fenced`, `reclaim`,
/// `seq_mismatch`, `not_owned`, `beyond_end` or `exists`).
#[derive(Debug)]
pub(crate) struct Refusal(pub(crate) StatusCode, pub(crate) serde_json::Value);

/// As an error, for what returns one (a fork's charge for a batch): its body's words.
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.0, self.1)
    }
}

impl std::error::Error for Refusal {}

pub(crate) fn refuse<T>(status: StatusCode, why: impl Into<String>) -> Result<T, Refusal> {
    Err(Refusal(status, refusal_body(status, &why.into())))
}

/// A refusal with its own code, and what else its body says (an object, or null).
fn refuse_as(
    status: StatusCode,
    code: &'static str,
    why: impl Into<String>,
    more: serde_json::Value,
) -> Refusal {
    let mut body = serde_json::json!({ "error": why.into(), "code": code });
    if let serde_json::Value::Object(more) = more {
        body.as_object_mut().expect("an object").extend(more);
    }
    Refusal(status, body)
}

/// The machine-readable `code` of an error body, beside its `error` text (which is for
/// people and may change): a client branches on the code.
pub mod code {
    pub const BAD_REQUEST: &str = "bad_request";
    pub const UNAUTHORIZED: &str = "unauthorized";
    pub const FORBIDDEN: &str = "forbidden";
    pub const NOT_FOUND: &str = "not_found";
    pub const TIMEOUT: &str = "timeout";
    /// An `Idempotency-Key` that names other bytes, or a log the stream takes no more of.
    pub const CONFLICT: &str = "conflict";
    pub const LENGTH_REQUIRED: &str = "length_required";
    pub const TOO_LARGE: &str = "too_large";
    pub const RATE_LIMITED: &str = "rate_limited";
    pub const BAD_GATEWAY: &str = "bad_gateway";
    pub const UNAVAILABLE: &str = "unavailable";
    /// 507: the tenant is at its quota of bytes or streams.
    pub const QUOTA: &str = "quota";
    /// A status this door does not answer with.
    pub const ERROR: &str = "error";
    // The owner routes' (the design notes, decision 1):
    /// 409: an owner's epoch below the stream's fence (beside `epoch`, the newer owner's).
    pub const FENCED: &str = "fenced";
    /// 404: the stream was deleted (beside `deleted_below`).
    pub const DELETED: &str = "deleted";
    /// 409: this gateway holds no owner of the epoch; claim again.
    pub const RECLAIM: &str = "reclaim";
    /// 409: a `Icecore-Expect-Seq` that is not the stream's next sequence number (beside
    /// `next_seq`).
    pub const SEQ_MISMATCH: &str = "seq_mismatch";
    /// 409: a fork of a stream that is not owned (the design notes, decision 4).
    pub const NOT_OWNED: &str = "not_owned";
    /// 409: a fork past the stream's end (beside `len`, how many events it has).
    pub const BEYOND_END: &str = "beyond_end";
    /// 409: a fork to a stream that exists and is no fork of the stream forked.
    pub const EXISTS: &str = "exists";
}

/// The code of a refusal with `status`: each status this door answers with is one rule.
fn code_of(status: StatusCode) -> &'static str {
    match status {
        StatusCode::BAD_REQUEST => code::BAD_REQUEST,
        StatusCode::UNAUTHORIZED => code::UNAUTHORIZED,
        StatusCode::FORBIDDEN => code::FORBIDDEN,
        StatusCode::NOT_FOUND => code::NOT_FOUND,
        StatusCode::REQUEST_TIMEOUT => code::TIMEOUT,
        StatusCode::CONFLICT => code::CONFLICT,
        StatusCode::LENGTH_REQUIRED => code::LENGTH_REQUIRED,
        StatusCode::PAYLOAD_TOO_LARGE => code::TOO_LARGE,
        StatusCode::TOO_MANY_REQUESTS => code::RATE_LIMITED,
        StatusCode::BAD_GATEWAY => code::BAD_GATEWAY,
        StatusCode::SERVICE_UNAVAILABLE => code::UNAVAILABLE,
        StatusCode::INSUFFICIENT_STORAGE => code::QUOTA,
        _ => code::ERROR,
    }
}

/// What a refusal answers with: `{"error": why, "code": ...}`.
pub(crate) fn refusal_body(status: StatusCode, why: &str) -> serde_json::Value {
    serde_json::json!({ "error": why, "code": code_of(status) })
}

pub(crate) fn json(status: StatusCode, v: serde_json::Value) -> Response<Body> {
    let body = Full::new(Bytes::from(v.to_string())).boxed();
    let mut r = Response::new(body);
    *r.status_mut() = status;
    (r.headers_mut()).insert(CONTENT_TYPE, "application/json".parse().expect("a header"));
    r
}

/// The length a request says its body is, before any of it is read: 411 if it says none.
pub(crate) fn content_length(req: &Request<Incoming>) -> Result<usize, Refusal> {
    let len = req
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok());
    match len.and_then(|v| v.parse::<usize>().ok()) {
        Some(len) => Ok(len),
        None => refuse(StatusCode::LENGTH_REQUIRED, "Content-Length"),
    }
}

/// 403 unless `ok`: the tenant's scope does not take `stream`.
fn scoped(ok: bool, stream: &str) -> Result<(), Refusal> {
    match ok {
        true => Ok(()),
        false => refuse(StatusCode::FORBIDDEN, format!("forbidden: {stream}")),
    }
}

/// 413 past `MAX_EVENT`: a larger event is the SDK's.
fn too_large(len: usize) -> Result<(), Refusal> {
    match len > MAX_EVENT {
        false => Ok(()),
        true => refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("an event over HTTP is at most {MAX_EVENT} bytes: larger ones are the SDK's"),
        ),
    }
}

/// What a wait past a position found (`Http::wait_past`).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Waited {
    /// A batch past it: read again.
    More,
    /// Nothing for as long as the wait.
    Nothing,
    /// No node gave a feed, or it ended: read again after a pause, and a read with no node
    /// left fails and says so (a tail ends with its error, not a keep-alive).
    NoNode,
}

/// 409 `fenced`: an owner of epoch `newer` took the stream over.
fn fenced(newer: u64) -> Refusal {
    let why = format!("fenced: an owner of epoch {newer} took the stream over");
    refuse_as(
        StatusCode::CONFLICT,
        code::FENCED,
        why,
        serde_json::json!({ "epoch": newer }),
    )
}

/// What a claim counts as of its tenant's append rate: a promise and an owner's log on
/// every node of the stream, and a durable copy record.
/// Limitation: a fixed price; the nodes' own cost of a takeover if tenants claim at a rate.
pub(crate) const CLAIM_BYTES: u64 = 64 << 10;
/// What a seek (`from_time`) counts as of its tenant's append rate and of its reads: the
/// node it asks may read the stream's index past the time under its lock
/// (`Store::cursor_at`).
/// Limitation: a fixed price; the node's own cost of the seek (its `viewed` and
/// `unlocked_reads`) if tenants seek at a rate.
const SEEK_BYTES: u64 = 64 << 10;

/// The longest a fork copies before the door gives up on it (503): asked again, it goes on
/// where it got to.
const FORK_TIMEOUT: Duration = Duration::from_secs(300);

/// 409 `reclaim`: this door holds no owner of the epoch that can append; claim again.
fn reclaim() -> Refusal {
    let why = "this gateway holds no owner of the stream at that epoch: claim it again";
    refuse_as(
        StatusCode::CONFLICT,
        code::RECLAIM,
        why,
        serde_json::Value::Null,
    )
}

/// What an owner's refusal answers with (`Owner::takeover`, `Owner::append`): a newer owner's
/// fence 409 `fenced`, a delete 404 `deleted`, anything else 503.
pub(crate) fn owner_refusal(e: &icecore_client::Error) -> Refusal {
    match e.refused() {
        Some(OwnerRefused::Fenced(newer)) => fenced(*newer),
        Some(OwnerRefused::Deleted(floor)) => refuse_as(
            StatusCode::NOT_FOUND,
            code::DELETED,
            format!("{e:#}"),
            serde_json::json!({ "deleted_below": floor }),
        ),
        _ => Refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            refusal_body(StatusCode::SERVICE_UNAVAILABLE, &format!("{e:#}")),
        ),
    }
}

/// What an owner's read that failed with `e` answers: a read is told of a delete by no node,
/// as an append is, so the nodes' floor says (`floor`): one above the claim's `epoch` is 404
/// `deleted`; else, or with no floor known, `e`'s refusal (`owner_refusal`).
fn read_refusal(
    e: &icecore_client::Error,
    floor: icecore_client::Result<u64>,
    epoch: u64,
) -> Refusal {
    match floor {
        Ok(floor) if floor > epoch => {
            owner_refusal(&icecore_client::Error::new(OwnerRefused::Deleted(floor)))
        }
        _ => owner_refusal(e),
    }
}

/// The owners this door holds (the design notes, decision 3 and O2): a stream's, of
/// its newest claim through this door, under that claim's epoch. A request of another epoch
/// is never served by it (model rule `epoch_key`, `MC_owned_gateway_stream_key`), nor by an
/// owner rebuilt at its epoch (O2, `MC_owned_resume`): below the epoch held it is `fenced`,
/// else `reclaim` (`MC_owned_reclaim`).
struct Owners<T> {
    held: HashMap<String, Entry<T>>,
    uses: u64,
    /// The owners a tenant holds at most (`Config::open_streams`); with the streams whose
    /// newest epoch it keeps with no owner, twice that.
    most: usize,
}

/// A stream's newest epoch here, the tenant that claimed it, its owner (None: it failed or
/// was put out, and its client claims again), and when it was last used (a count of uses).
struct Entry<T> {
    tenant: String,
    epoch: u64,
    owner: Option<Pen<T>>,
    used: u64,
}

/// An owner a request holds while it appends.
type Pen<T> = Arc<tokio::sync::Mutex<T>>;

/// What an owned request finds (`Owners::get`).
enum Found<T> {
    Held(Pen<T>),
    /// A newer epoch's.
    Fenced(u64),
    Reclaim,
}

impl<T> Owners<T> {
    fn new(most: usize) -> Owners<T> {
        Owners {
            held: HashMap::new(),
            uses: 0,
            most,
        }
    }

    /// The stream of `tenant`'s used longest ago that `pick` takes, if any.
    fn oldest(&self, tenant: &str, pick: impl Fn(&Entry<T>) -> bool) -> Option<String> {
        (self.held.iter())
            .filter(|(_, e)| e.tenant == tenant && pick(e))
            .min_by_key(|(_, e)| e.used)
            .map(|(s, _)| s.clone())
    }

    /// Holds `owner`, of `tenant`'s claim of `stream` at `epoch`; Err: a newer epoch's is
    /// known (the claim is superseded). Past `most` owners of the tenant's, its one used
    /// longest ago that no request holds is put out (its client claims again), and its epoch
    /// kept, so that a client it superseded is still fenced; past `2 * most` streams of the
    /// tenant's, the epoch with no owner used longest ago is forgotten. One tenant's claims put out none of another's.
    /// Limitation: looks at every stream for the one to put out; an order by last use per
    /// tenant if claims churn at the limit.
    fn claimed(&mut self, tenant: &str, stream: &str, epoch: u64, owner: T) -> Result<(), u64> {
        if let Some(e) = self.held.get(stream).filter(|e| e.epoch > epoch) {
            return Err(e.epoch);
        }
        self.uses += 1;
        let other = |e: &Entry<T>| e.owner.is_some();
        let live = (self.held.iter())
            .filter(|(s, e)| e.tenant == tenant && other(e) && *s != stream)
            .count();
        if live >= self.most {
            let idle = |e: &Entry<T>| e.owner.as_ref().is_some_and(|o| Arc::strong_count(o) == 1);
            if let Some(s) = self.oldest(tenant, idle).filter(|s| s != stream) {
                self.held.get_mut(&s).expect("held").owner = None;
            }
        }
        let all = (self.held.iter())
            .filter(|(s, e)| e.tenant == tenant && *s != stream)
            .count();
        if all >= 2 * self.most
            && let Some(s) = self.oldest(tenant, |e| e.owner.is_none())
        {
            self.held.remove(&s);
        }
        let entry = Entry {
            tenant: tenant.into(),
            epoch,
            owner: Some(Arc::new(tokio::sync::Mutex::new(owner))),
            used: self.uses,
        };
        self.held.insert(stream.into(), entry);
        Ok(())
    }

    /// The epoch of the owner held of `stream`, if one is.
    fn newest(&self, stream: &str) -> Option<u64> {
        (self.held.get(stream)).and_then(|e| e.owner.as_ref().map(|_| e.epoch))
    }

    fn get(&mut self, stream: &str, epoch: u64) -> Found<T> {
        self.uses += 1;
        match self.held.get_mut(stream) {
            Some(e) if e.epoch > epoch => Found::Fenced(e.epoch),
            Some(e) if e.epoch == epoch && e.owner.is_some() => {
                e.used = self.uses;
                Found::Held(e.owner.clone().expect("an owner"))
            }
            _ => Found::Reclaim,
        }
    }

    /// The epoch of the owner of `stream` held, if one is.
    fn epoch_of(&self, stream: &str) -> Option<u64> {
        let e = self.held.get(stream)?;
        e.owner.is_some().then_some(e.epoch)
    }

    /// The owner of `stream` at `epoch` failed: its client claims again. `fence`: the epoch
    /// the nodes said fences it (its own if they did not), which the epochs below are fenced by.
    fn failed(&mut self, stream: &str, epoch: u64, fence: u64) {
        if let Some(e) = self.held.get_mut(stream).filter(|e| e.epoch == epoch) {
            (e.epoch, e.owner) = (fence.max(epoch), None);
        }
    }
}

/// The most bytes of one owner's event to `stream`: one batch, in a `Control::Own` a node
/// takes (one frame, `MAX_FRAME_BYTES`), where a batch is JSON numbers, up to four bytes a
/// byte, and a MiB is left for the rest of the request (its runs).
/// Limitation: about 3.75 MiB; a binary frame for an owner's batch (`Control::Own`) if larger
/// events are wanted.
pub(crate) fn most_owned(stream: &str) -> usize {
    use icecore_wire::proto::MAX_FRAME_BYTES;
    (MAX_FRAME_BYTES - (1 << 20)) / 4 - 44 - stream.len() - OWNER.len()
}

/// An owner this door holds, and the arena its client's encoded events are decoded against:
/// the decoder of the events since the client's last reset, and where that reset is (None:
/// the next encoded event must be a reset).
// Limitation: a decoder an owner, up to the codec's arena bound each; drop idle ones if owners pile up
struct Held {
    owner: Owner,
    arena: Option<(icecore_wire::extents::Decoder, u64)>,
}

struct Writer {
    producer: Producer,
    /// On tokio's clock, as the door's look at idle writers (`spawn_listener`) is.
    used: tokio::time::Instant,
    /// What the producer held when it was last counted (`Producer::extent_bytes`), and the
    /// door's total it is counted in (`Http::held`): taken off when the writer goes.
    bytes: usize,
    held: Arc<AtomicUsize>,
}

impl Writer {
    /// Counts what the producer holds now in the door's total.
    fn count(&mut self) {
        let now = self.producer.extent_bytes();
        self.held.fetch_add(now, Ordering::Relaxed);
        self.held.fetch_sub(self.bytes, Ordering::Relaxed);
        self.bytes = now;
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.held.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// Who a request is from: the holder of one of the config's tokens, or of a key the control
/// plane issued, as the nodes say it is now (`Http::tenant`).
pub(crate) struct Tenant {
    pub(crate) cfg: TokenConfig,
    /// Its rate, quotas and ledger (`Admit::held`).
    pub(crate) held: Arc<dyn admit::Held>,
    /// Its key, if it came with one: a tail asks about it again as it goes.
    key: Option<Key>,
    /// When the share link it came with expires (Unix seconds): a tail ends then.
    expires_s: Option<u64>,
    /// `TENANT_TAILS`: a token's own, or the one of a key's tenant (`Http::places`).
    pub(crate) tails: Arc<Semaphore>,
}

impl Tenant {
    /// Adds `n` to what the tenant used (`Held::meter`).
    pub(crate) fn meter(&self, what: Use, n: u64) {
        self.held.meter(what, n);
    }
}

/// The tails of a tenant that comes with keys, and of the links it gave (`Http::places`).
type Places = (Arc<Semaphore>, Arc<Semaphore>);

/// The bytes of events sent to a reader, as it got them.
pub(crate) fn read_bytes(events: &[Event]) -> u64 {
    events.iter().map(|e| e.payload.len() as u64).sum()
}

/// A key a request came with: its token, or the one that gave its share link, by name (the
/// link holds no secret). Asked about while it is used (`Http::taken`).
#[derive(Clone)]
enum Key {
    Token(String),
    Link(crate::share::KeyOf),
}

pub struct Http {
    pub(crate) client: Client,
    tenants: Vec<Arc<Tenant>>,
    /// The tenancy and the tokens', as the frames door holds them too.
    pub shared: Shared,
    /// The tails of each tenant that comes with keys (`TENANT_TAILS` over all of them), and of
    /// the links it gave (`LINK_TAILS`), by its prefix.
    places: parking_lot::Mutex<HashMap<String, Places>>,
    /// The bytes of requests held (the frames door holds its own: `Shared`).
    pub(crate) admitted: Meter,
    /// The owners of the streams claimed through this door.
    owners: parking_lot::Mutex<Owners<Held>>,
    /// The sessions this door writes: a producer each, with the stream's arena.
    writers: parking_lot::Mutex<HashMap<String, Arc<tokio::sync::Mutex<Writer>>>>,
    pub(crate) open_streams: usize,
    /// The Durable Streams streams this door serves (`durable`).
    pub(crate) durable: crate::durable::Streams,
    /// The bytes the writers hold together, and the most they may (`Config::writers_bytes`).
    held: Arc<AtomicUsize>,
    writers_bytes: usize,
    /// `Config::writer_idle_ms`.
    writer_idle: Duration,
    /// This process as a writer: two gateways are two writers of a stream.
    writer: String,
    /// `Config::body_timeout_ms`.
    pub(crate) body_timeout: Duration,
    /// `Config::tail_max_ms` (None: 0, tails last).
    pub(crate) tail_max: Option<Duration>,
    /// `Config::write_timeout_ms` (`conn::Stalled`).
    write_timeout: Duration,
    /// The spans `POST /v1/traces` stored lately, and is storing, a tenant (`crate::otlp::Spans`).
    pub(crate) spans: parking_lot::Mutex<crate::otlp::Spans>,
    /// The origins `/mcp` serves (`mcp::origins`).
    pub(crate) mcp_origins: Vec<String>,
    pub(crate) tails: Arc<Semaphore>,
    conns: Arc<Semaphore>,
    pub(crate) tls: Option<icecore_node::node::TlsConfig>,
    /// `Config::public_url` (`a2a::public_url`).
    pub(crate) public_url: Option<String>,
    /// `KEEP_ALIVE` (a field for its test, which does not wait that long).
    pub keep_alive: Duration,
    /// How long a Durable Streams long poll waits (`durable::LONG_POLL`; a field for tests).
    pub long_poll: Duration,
    /// How long a Durable Streams SSE response lasts (`durable::SSE_FOR`; a field for tests).
    pub sse_for: Duration,
    /// `FORK_TIMEOUT` (a field for its test).
    pub(crate) fork_timeout: Duration,
    /// `Config::share_secret`: the key of the share links (`share`); None: none are given.
    pub(crate) share_secret: Option<Vec<u8>>,
    /// `Config::cors_origins`.
    pub(crate) cors_origins: Vec<String>,
    proxy: proxy::Proxy,
    /// `DIGEST_BYTES` (a field for its test).
    digest_bytes: u32,
    /// `a2a::TASK_EVENTS` (a field for its test).
    pub(crate) a2a_events: u64,
}

/// Tails a tenant's share links have open at once: links are public, and hold none of the
/// tenant's own `TENANT_TAILS`.
pub const LINK_TAILS: usize = TENANT_TAILS / 4;
// (a smaller pool than the tenant's own, and some)
const _: () = assert!(LINK_TAILS > 0 && LINK_TAILS < TENANT_TAILS);

/// The viewer (`GET /ui`): one page, no build step.
const UI: &str = include_str!("ui.html");

/// The viewer's content security policy: its own script and styles (by their hashes) and no
/// others, requests to this door alone, and no page that frames it.
static UI_CSP: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let hash = |tag: &str| {
        let inner = UI.split_once(&format!("<{tag}>"));
        let inner = inner.and_then(|(_, s)| s.split_once(&format!("</{tag}>")));
        let inner = inner.unwrap_or_else(|| panic!("the page has its {tag}")).0;
        STANDARD.encode(ring::digest::digest(
            &ring::digest::SHA256,
            inner.as_bytes(),
        ))
    };
    format!(
        "default-src 'none'; script-src 'sha256-{}'; style-src 'sha256-{}'; \
         connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
        hash("script"),
        hash("style")
    )
});

/// The fewest bytes of a `share_secret`: an HMAC-SHA256 key of less is weaker than its tag.
pub const MIN_SHARE_SECRET: usize = 32;

impl Http {
    pub fn open(cfg: &Config) -> Result<Arc<Http>> {
        Http::open_with(cfg, Shared::open(cfg, crate::DEFAULT_ADMIT)?)
    }

    /// `open`, holding with the frames door what they `share` (`icecore_gateway::open`).
    pub fn open_with(cfg: &Config, shared: Shared) -> Result<Arc<Http>> {
        let client = shared.client.clone();
        // (a gateway's own writer: no two gateways, and no two starts of one, share it)
        let nonce: u64 = rand::random();
        let share_secret = cfg.share_secret.as_ref().map(|s| s.as_bytes().to_vec());
        anyhow::ensure!(
            share_secret
                .as_ref()
                .is_none_or(|s| s.len() >= MIN_SHARE_SECRET),
            "share_secret is at least {MIN_SHARE_SECRET} bytes"
        );
        let mut door = Http {
            places: Default::default(),
            share_secret,
            cors_origins: cfg.cors_origins.clone(),
            shared,
            admitted: Meter::new(cfg.inflight_bytes),
            client,
            tenants: vec![],
            writers: Default::default(),
            owners: parking_lot::Mutex::new(Owners::new(cfg.open_streams.max(1))),
            open_streams: cfg.open_streams.max(1),
            held: Default::default(),
            writers_bytes: cfg.writers_bytes,
            writer_idle: Duration::from_millis(cfg.writer_idle_ms.max(1)),
            writer: format!("http-{nonce:016x}"),
            body_timeout: Duration::from_millis(cfg.body_timeout_ms.max(1)),
            tail_max: (cfg.tail_max_ms > 0).then(|| Duration::from_millis(cfg.tail_max_ms)),
            write_timeout: Duration::from_millis(cfg.write_timeout_ms.max(1)),
            spans: parking_lot::Mutex::new(crate::otlp::Spans::new(crate::otlp::SEEN)),
            mcp_origins: crate::mcp::origins(&cfg.cors_origins),
            tails: Arc::new(Semaphore::new(MAX_TAILS)),
            conns: Arc::new(Semaphore::new(crate::frames::MAX_CONNS)),
            tls: cfg.tls.clone(),
            public_url: crate::a2a::public_url(cfg.public_url.as_deref())?,
            keep_alive: KEEP_ALIVE,
            durable: Default::default(),
            long_poll: crate::durable::LONG_POLL,
            sse_for: crate::durable::SSE_FOR,
            fork_timeout: FORK_TIMEOUT,
            proxy: proxy::Proxy::new(cfg)?,
            digest_bytes: DIGEST_BYTES,
            a2a_events: crate::a2a::TASK_EVENTS,
        };
        for (t, held) in door.shared.tenants.clone() {
            let tenant = Tenant {
                cfg: t,
                held,
                key: None,
                expires_s: None,
                tails: Arc::new(Semaphore::new(TENANT_TAILS)),
            };
            door.tenants.push(Arc::new(tenant));
        }
        Ok(Arc::new(door))
    }

    /// The tails of the tenant under `prefix` that comes with keys, and of its links.
    fn places(&self, prefix: &str) -> Places {
        let new = || {
            let tails = Arc::new(Semaphore::new(TENANT_TAILS));
            (tails, Arc::new(Semaphore::new(LINK_TAILS)))
        };
        self.places
            .lock()
            .entry(prefix.into())
            .or_insert_with(new)
            .clone()
    }

    /// Listens at `at`, and returns where (the config may ask for port 0).
    pub async fn spawn_listener(self: &Arc<Self>, at: SocketAddr) -> Result<SocketAddr> {
        let l = tokio::net::TcpListener::bind(at).await?;
        let at = l.local_addr()?;
        let tls = match &self.tls {
            Some(t) => Some(icecore_wire::transport::acceptor(&t.cert, &t.key)?),
            None => None,
        };
        tracing::info!("gateway's HTTP door listening on {at}");
        // writers idle past `writer_idle` let go of their arenas
        let door = Arc::downgrade(self);
        let every = self.writer_idle / 2;
        tokio::spawn(async move {
            while let Some(door) = door.upgrade() {
                door.park_idle();
                drop(door);
                tokio::time::sleep(every.max(Duration::from_millis(10))).await;
            }
        });
        let door = self.clone();
        tokio::spawn(async move {
            // (past the limit a connection waits to be accepted, and holds nothing here)
            while let Ok(permit) = door.conns.clone().acquire_owned().await {
                let s = crate::frames::accepted(&l).await;
                let _ = s.set_nodelay(true);
                let s = crate::conn::Stalled::new(s, door.write_timeout);
                let (door, tls) = (door.clone(), tls.clone());
                tokio::spawn(async move {
                    let cut = crate::conn::Cut::default();
                    let svc = hyper::service::service_fn({
                        let cut = cut.clone();
                        move |mut req: Request<Incoming>| {
                            req.extensions_mut().insert(cut.clone());
                            let door = door.clone();
                            async move { Ok::<_, Infallible>(door.handle(req).await) }
                        }
                    });
                    let mut http = hyper::server::conn::http1::Builder::new();
                    // (a client that never sends its request does not keep the task)
                    http.timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(10));
                    let served = match tls {
                        None => cut.or(http.serve_connection(TokioIo::new(s), svc)).await,
                        Some(tls) => {
                            let hello = tokio::time::timeout(Duration::from_secs(5), tls.accept(s));
                            let Ok(Ok(s)) = hello.await else { return };
                            cut.or(http.serve_connection(TokioIo::new(s), svc)).await
                        }
                    };
                    if let Err(e) = served {
                        tracing::debug!("http connection: {e}");
                    }
                    drop(permit);
                });
            }
        });
        Ok(at)
    }

    /// The tenant a request's bearer token names: every token of the config is compared,
    /// each to its end; a token that is none of them and is shaped as a key is its tenant's
    /// if the nodes take the key now (`Keys`: asked again every `KEY_TTL`). 401: no tenant's.
    /// 503: a key, and no node to say whether it is good.
    pub(crate) async fn tenant(&self, req: &Request<Incoming>) -> Result<Arc<Tenant>, Refusal> {
        let given = req.headers().get(AUTHORIZATION);
        let bearer = given.and_then(|g| g.to_str().ok()?.strip_prefix("Bearer "));
        self.tenant_of(bearer, "Authorization: Bearer").await
    }

    /// The tenant of `token`, as `tenant` says; `header`: where a request carries it.
    async fn tenant_of(&self, token: Option<&str>, header: &str) -> Result<Arc<Tenant>, Refusal> {
        let unknown = || {
            refuse(
                StatusCode::UNAUTHORIZED,
                format!("a tenant's token: {header}"),
            )
        };
        let Some(token) = token else {
            return unknown();
        };
        let mut found = None;
        for t in &self.tenants {
            if constant_time_eq(token.as_bytes(), t.cfg.token.as_bytes()) {
                found = Some(t.clone());
            }
        }
        if let Some(t) = found {
            return Ok(t);
        }
        match self.shared.admit.key(token).await {
            Ok(Some((cfg, held))) => {
                let (tails, _) = self.places(&cfg.prefixes[0]);
                Ok(Arc::new(Tenant {
                    cfg,
                    held,
                    key: Some(Key::Token(token.into())),
                    expires_s: None,
                    tails,
                }))
            }
            Ok(None) => unknown(),
            Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
        }
    }

    /// The origin of a page `cors_origins` allows, from the request's `Origin`.
    pub(crate) fn origin(&self, req: &Request<Incoming>) -> Option<HeaderValue> {
        let o = req.headers().get(header::ORIGIN)?;
        crate::share::allowed(&self.cors_origins, o.to_str().ok()?).then(|| o.clone())
    }

    async fn handle(self: Arc<Self>, req: Request<Incoming>) -> Response<Body> {
        let origin = self.origin(&req);
        let mut r = match self.serve(req).await {
            Ok(r) => r,
            Err(Refusal(status, body)) => json(status, body),
        };
        // (a page of an allowed origin reads the answer; any other page's browser does not;
        // and a cache keyed by the path alone gives no origin another's answer)
        let h = r.headers_mut();
        if !self.cors_origins.is_empty() {
            h.insert(header::VARY, HeaderValue::from_static("origin"));
        }
        // (`*` is said as `*`: a page's origin given back is one a browser would send
        // credentials to)
        if let Some(o) = origin {
            let any = self.cors_origins.iter().any(|o| o == "*");
            let o = if any {
                HeaderValue::from_static("*")
            } else {
                o
            };
            h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, o);
        }
        r
    }

    /// A browser's preflight: 204 for a page of an allowed origin (the request it asks about
    /// still needs its token or share), with no token; 403 for any other.
    fn preflight(&self, req: &Request<Incoming>) -> Result<Response<Body>, Refusal> {
        if self.origin(req).is_none() {
            return refuse(
                StatusCode::FORBIDDEN,
                "no page of that origin calls this door",
            );
        }
        let mut r = Response::new(Full::new(Bytes::new()).boxed());
        *r.status_mut() = StatusCode::NO_CONTENT;
        let h = r.headers_mut();
        let allow = |v: &'static str| HeaderValue::from_static(v);
        h.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            allow("GET, HEAD, POST, PUT, DELETE"),
        );
        // (and the Durable Streams protocol's: `durable`)
        h.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            allow(
                "authorization, content-type, idempotency-key, last-event-id, icecore-share, \
                 icecore-owner-epoch, icecore-expect-seq, icecore-time-us, if-none-match, \
                 producer-id, producer-epoch, producer-seq, stream-closed, stream-seq, \
                 stream-ttl, stream-expires-at, stream-forked-from, stream-fork-offset, \
                 stream-fork-sub-offset",
            ),
        );
        h.insert(header::ACCESS_CONTROL_MAX_AGE, allow("600"));
        Ok(r)
    }

    /// The reader a share link stands for (`share::verify`): the tenant it is metered to,
    /// reading exactly its stream, on a read, a tail or a digest of that stream and nothing else. 401:
    /// not a share this gateway gave, or expired; 403: another request or another stream.
    async fn shared(&self, route: &Route, share: &str) -> Result<Arc<Tenant>, Refusal> {
        let now_s = icecore_client::now_ms() / 1000;
        let secret = self.share_secret.as_deref().unwrap_or_default();
        let claims = (!secret.is_empty()).then(|| crate::share::verify(secret, share, now_s));
        let Some(Some(claims)) = claims else {
            return refuse(
                StatusCode::UNAUTHORIZED,
                "not a share link this gateway gave, or expired",
            );
        };
        // (an AG-UI thread's stream is under its tenant's first prefix, as a link names it)
        let thread;
        let stream = match route {
            Route::Read(stream) | Route::Tail(stream) | Route::Digest(stream) => stream,
            Route::AguiTail(t, input) => {
                thread = crate::agui::stream(&claims.t, t, *input);
                &thread
            }
            _ => {
                return refuse(
                    StatusCode::FORBIDDEN,
                    "a share link reads, tails and digests its stream: nothing else",
                );
            }
        };
        // (exactly its stream: not one its name is a prefix of)
        if *stream != claims.s {
            return refuse(StatusCode::FORBIDDEN, format!("forbidden: {stream}"));
        }
        // a link a key gave reads while the nodes say the key is taken and reads its stream;
        // and the key is its tenant's (signed by this door, it is: checked all the same)
        let revoked = "the key that gave this link is revoked, or reads it no more";
        if claims
            .k
            .as_ref()
            .is_some_and(|k| claims.t != format!("{}/", k.t))
        {
            return refuse(StatusCode::UNAUTHORIZED, revoked);
        }
        let key = claims.k.map(Key::Link);
        if let Some(k) = &key {
            match self.taken(k).await {
                Ok(Some((cfg, _))) if cfg.reads(stream) => {}
                Ok(_) => return refuse(StatusCode::UNAUTHORIZED, revoked),
                Err(e) => return refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
            }
        }
        let (_, links) = self.places(&claims.t);
        let held = self.shared.admit.held(&claims.t, None);
        let cfg = TokenConfig {
            token: String::new(),
            prefixes: vec![claims.s],
            read: true,
            write: false,
            append_bytes_per_s: None,
        };
        Ok(Arc::new(Tenant {
            cfg,
            held,
            key,
            expires_s: Some(claims.e),
            tails: links,
        }))
    }

    /// What the nodes say a key opens now: a token's, or a link's key by name.
    async fn taken(&self, k: &Key) -> anyhow::Result<Option<Grant>> {
        let admit = &self.shared.admit;
        match k {
            Key::Token(token) => admit.key(token).await,
            Key::Link(k) => match k.digest() {
                Some(d) => admit.key_of(&k.t, &k.k, d).await,
                None => Ok(None),
            },
        }
    }

    /// Whether `tenant` reads on: asked before every read and wait of a live one (a tail, an
    /// export, a Durable Streams SSE response or long poll, and `read_as`'s readers: an A2A
    /// stream). Its key revoked (the nodes are asked every `KEY_TTL`) or its share link
    /// expired: 401. No node to say whether the key is taken: 503, as at the door. Either
    /// way it ends, and its client is told why.
    pub(crate) async fn still(&self, tenant: &Tenant) -> Result<(), Refusal> {
        if (tenant.expires_s).is_some_and(|e| icecore_client::now_ms() / 1000 >= e) {
            return refuse(StatusCode::UNAUTHORIZED, "the share link expired");
        }
        match &tenant.key {
            Some(k) => match self.taken(k).await {
                Ok(Some(_)) => Ok(()),
                Ok(None) => refuse(StatusCode::UNAUTHORIZED, "the key is not taken"),
                Err(e) => refuse(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("no node said whether the key is taken: {e:#}"),
                ),
            },
            None => Ok(()),
        }
    }

    async fn serve(self: &Arc<Self>, req: Request<Incoming>) -> Result<Response<Body>, Refusal> {
        match (req.method(), req.uri().path()) {
            (&Method::GET, "/health") => {
                return Ok(json(StatusCode::OK, serde_json::json!({ "ok": true })));
            }
            (&Method::GET, "/ui") => {
                let mut r = Response::new(Full::new(Bytes::from_static(UI.as_bytes())).boxed());
                let h = r.headers_mut();
                h.insert(
                    CONTENT_TYPE,
                    HeaderValue::from_static("text/html; charset=utf-8"),
                );
                let csp = HeaderValue::from_str(&UI_CSP).expect("a header");
                h.insert(header::CONTENT_SECURITY_POLICY, csp);
                h.insert(
                    header::REFERRER_POLICY,
                    HeaderValue::from_static("no-referrer"),
                );
                h.insert(
                    header::X_CONTENT_TYPE_OPTIONS,
                    HeaderValue::from_static("nosniff"),
                );
                return Ok(r);
            }
            (&Method::OPTIONS, _) => return self.preflight(&req),
            _ => {}
        }
        // the Durable Streams protocol's own layout (`durable`)
        if let Some(name) = req.uri().path().strip_prefix(crate::durable::PATH) {
            let name = name.to_string();
            let tenant = self.tenant(&req).await?;
            tenant.meter(Use::Requests, 1);
            return crate::durable::serve(self, &tenant, &name, req).await;
        }
        if let Some((upstream, path)) = proxy::route(req.uri().path()) {
            let (upstream, path) = (upstream.to_string(), path.to_string());
            return self.proxy(&upstream, path, req).await;
        }
        if req.uri().path() == "/mcp" {
            return self.mcp(req).await;
        }
        if let Some((agent, card)) = crate::a2a::route(req.uri().path()) {
            return self.a2a(agent, card, req).await;
        }
        let Some(route) = route(req.method(), req.uri().path()) else {
            return refuse(StatusCode::NOT_FOUND, "no such request");
        };
        let Some(mut q) = params(req.uri().query().unwrap_or("")) else {
            return refuse(StatusCode::BAD_REQUEST, "the query does not decode");
        };
        // (a share in `Icecore-Share`, where a client can set a header; `?share=` for an
        // `EventSource`, which cannot)
        if let Some(share) = req
            .headers()
            .get("icecore-share")
            .and_then(|v| v.to_str().ok())
        {
            q.entry("share".into()).or_insert_with(|| share.into());
        }
        let held = match q.get("share") {
            Some(share) => self.shared(&route, share).await?,
            None => self.tenant(&req).await?,
        };
        let tenant = &*held;
        tenant.meter(Use::Requests, 1);
        match route {
            Route::Traces => crate::otlp::post::<crate::otlp::Span>(self, held.clone(), req).await,
            Route::Logs => crate::otlp::post::<crate::otlp::Log>(self, held.clone(), req).await,
            Route::Append(stream) => {
                scoped(tenant.cfg.writes(&stream), &stream)?;
                self.append(tenant, &stream, req).await
            }
            Route::Claim(stream) => Ok(json(StatusCode::OK, self.claim_as(tenant, &stream).await?)),
            Route::AguiPost(thread, input) => {
                crate::agui::post(self, tenant, &thread, input, req).await
            }
            Route::Fork(from) => self.fork(tenant, &from, req).await,
            Route::Checkpoint(stream) => self.control_event(tenant, &stream, req, true).await,
            Route::Handoff(stream) => self.control_event(tenant, &stream, req, false).await,
            Route::Position(ref stream) | Route::Commit(ref stream) => {
                // a reader's own place: what its key reads it commits
                scoped(tenant.cfg.reads(stream), stream)?;
                let named = |g: &&String| !g.is_empty() && g.len() <= MAX_NAME && !g.contains('\0');
                let Some(group) = q.get("group").filter(named) else {
                    let why = format!(
                        "a position is a group's: ?group= of 1 to {MAX_NAME} bytes, no NUL"
                    );
                    return refuse(StatusCode::BAD_REQUEST, why);
                };
                let unknown = |e: icecore_client::Error| {
                    refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}"))
                };
                if matches!(route, Route::Commit(_)) {
                    let len = content_length(&req)?;
                    if len > MAX_CURSOR_BYTES {
                        return refuse(StatusCode::PAYLOAD_TOO_LARGE, "not a position: too long");
                    }
                    // (a commit is a record on every node of the stream: it counts as a claim does)
                    self.admit(tenant, stream, CLAIM_BYTES).await?;
                    let (body, _room) = self.body(req, len, 0).await?;
                    let token = std::str::from_utf8(&body).unwrap_or("\0");
                    let cursor = parse_cursor(token, stream)
                        .or_else(|why| refuse(StatusCode::BAD_REQUEST, why))?;
                    // a position names only writer logs the stream has, as a node checks a key's
                    // commit (the door commits under the nodes' token: an earlier change)
                    if !cursor.is_empty() {
                        let end = match self.client.end(stream).await {
                            Ok(end) => end,
                            Err(e) => return unknown(e),
                        };
                        let has = end.keys().map(|l| (l.writer.clone(), l.epoch)).collect();
                        let wire = cursor_to_wire(&cursor, stream);
                        if let Err(why) = icecore_node::node::names_its_writers(stream, &wire, &has)
                        {
                            return refuse(StatusCode::BAD_REQUEST, format!("{why:#}"));
                        }
                    }
                    return match self.client.commit(group, stream, &cursor).await {
                        Ok(()) => Ok(json(
                            StatusCode::OK,
                            serde_json::json!({ "committed": true }),
                        )),
                        Err(e) => unknown(e),
                    };
                }
                let start = icecore_client::Start::Committed {
                    or: Box::new(icecore_client::Start::Beginning),
                };
                let c = match self.client.consumer(stream, group, start).await {
                    Ok(c) => c,
                    Err(e) => return unknown(e),
                };
                // (none committed: the stream's start, the empty position)
                let cursor = match c.cursor().is_empty() {
                    true => String::new(),
                    false => cursor_token(c.cursor(), stream),
                };
                Ok(json(
                    StatusCode::OK,
                    serde_json::json!({ "cursor": cursor }),
                ))
            }
            Route::Share(stream) => {
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let Some(secret) = &self.share_secret else {
                    return refuse(
                        StatusCode::NOT_FOUND,
                        "this gateway gives no share links: it has no share_secret",
                    );
                };
                let most = crate::share::MOST_TTL_S;
                let ttl = q.get("ttl_s").map_or(Some(3600), |t| t.parse().ok());
                let Some(ttl) = ttl.filter(|t| (1..=most).contains(t)) else {
                    return refuse(StatusCode::BAD_REQUEST, format!("ttl_s is 1 to {most}"));
                };
                let claims = crate::share::Claims {
                    t: tenant.cfg.prefixes[0].clone(),
                    e: icecore_client::now_ms() / 1000 + ttl,
                    s: stream,
                    // (a key's link dies with the key: `shared` asks about it, by name)
                    k: match &tenant.key {
                        Some(Key::Token(token)) => crate::share::KeyOf::of_token(token),
                        _ => None,
                    },
                };
                let share = crate::share::sign(secret, &claims);
                Ok(json(
                    StatusCode::OK,
                    serde_json::json!({ "share": share, "expires_s": claims.e }),
                ))
            }
            Route::Delete(stream) => {
                scoped(tenant.cfg.writes(&stream), &stream)?;
                // (its writer's arena is of the deleted stream: the next append starts anew)
                self.writers.lock().remove(&stream);
                match self.client.delete(&stream).await {
                    Ok(epoch) => Ok(json(
                        StatusCode::OK,
                        serde_json::json!({ "deleted_below": epoch }),
                    )),
                    Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
                }
            }
            // (an owner's read holds its owner and names its claim: an owner's, as the nodes
            // take a fetch of an owner log)
            Route::Read(stream) if req.headers().contains_key("icecore-owner-epoch") => {
                scoped(tenant.cfg.writes(&stream), &stream)?;
                let number = |v: Option<&str>| v.map(str::parse::<u64>).transpose();
                let epoch = req.headers().get("icecore-owner-epoch");
                let epoch = number(epoch.and_then(|v| v.to_str().ok()));
                if q.contains_key("from_time") {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "an owner reads from a sequence number (from), not a from_time",
                    );
                }
                let from = number(q.get("from").map(String::as_str));
                let (Ok(Some(epoch)), Ok(from)) = (epoch, from) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "Icecore-Owner-Epoch and from are numbers",
                    );
                };
                let max = q.get("max_bytes").and_then(|m| m.parse().ok());
                let max = max.unwrap_or(READ_BYTES).clamp(1, MAX_READ_BYTES);
                let read = self.owned_read(&stream, epoch, from.unwrap_or(0), max);
                let (page, bytes) = read.await?;
                tenant.meter(Use::ReadBytes, bytes);
                Ok(json(StatusCode::OK, page))
            }
            Route::Read(stream) => {
                // (the scope first: a seek is a read of the stream)
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let from = asked(q.get("cursor"), q.get("from_time"))?;
                let from = self.seek(tenant, &stream, from).await?;
                let max = q.get("max_bytes").and_then(|m| m.parse().ok());
                let (events, cursor) =
                    (self.read_as(tenant, &stream, &from, max.unwrap_or(READ_BYTES))).await?;
                let mut r = json(StatusCode::OK, page(&events, &cursor));
                // (a link's read is kept by no cache: it would outlive the link)
                if q.contains_key("share") {
                    let h = r.headers_mut();
                    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                }
                Ok(r)
            }
            Route::Digest(stream) => {
                let mut r = json(StatusCode::OK, self.digest_as(tenant, &stream).await?);
                // (a link's digest is kept by no cache: it would outlive the link)
                if q.contains_key("share") {
                    let h = r.headers_mut();
                    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                }
                Ok(r)
            }
            Route::Export(stream) => {
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let format = q.get("format").map(String::as_str);
                let Some(format) = crate::export::Format::parse(format) else {
                    return refuse(StatusCode::BAD_REQUEST, "format is jsonl or calls");
                };
                let at = |name: &str, or: u64| q.get(name).map_or(Some(or), |v| v.parse().ok());
                let (Some(from_ms), Some(to_ms)) = (at("from_ms", 0), at("to_ms", u64::MAX)) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "from_ms and to_ms are milliseconds",
                    );
                };
                let consumer = self.reader(&stream, q.get("cursor").map_or("", String::as_str))?;
                // (to where the stream ends now: it ends however fast a writer appends; and a
                // cluster that cannot say is a status, not a body cut short)
                let end = match self.client.end(&stream).await {
                    Ok(end) => end,
                    Err(e) => return refuse(StatusCode::BAD_GATEWAY, format!("{e:#}")),
                };
                let x = Exporting {
                    end,
                    tenant: held.clone(),
                    door: self.clone(),
                    consumer,
                    calls: (format == crate::export::Format::Calls).then(Default::default),
                    window: (from_ms.saturating_mul(1000), to_ms.saturating_mul(1000)),
                    ended: false,
                    _permit: self.tail_place(tenant)?,
                };
                let frames = futures_util::StreamExt::map(x.chunks(), |rows| {
                    Ok::<_, Infallible>(Frame::data(Bytes::from(rows)))
                });
                let mut r = Response::new(BodyExt::boxed(StreamBody::new(frames)));
                let h = r.headers_mut();
                h.insert(CONTENT_TYPE, "application/jsonl".parse().expect("a header"));
                Ok(r)
            }
            Route::Tail(stream) => {
                // a client that reconnects says where it was in a header
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let last = req
                    .headers()
                    .get("last-event-id")
                    .and_then(|v| v.to_str().ok());
                // (what it asked is checked, then its place taken, then it seeks: an
                // EventSource reconnects to the URL it opened, its time too, and its last
                // message's id is where it was)
                let from = asked(q.get("cursor"), q.get("from_time"))?;
                let permit = self.tail_place(tenant)?;
                let from = match last {
                    Some(id) => id.to_string(),
                    None => self.seek(tenant, &stream, from).await?,
                };
                self.tail(&held, stream, &from, permit, None)
            }
            Route::AguiTail(thread, input) => {
                let last = req.headers().get("last-event-id");
                let last = last.and_then(|v| v.to_str().ok());
                let Some(at) = crate::agui::from(last, q.get("offset").map(String::as_str)) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "offset and Last-Event-ID are offsets",
                    );
                };
                // (a link's thread is its stream: `shared` checked it is this one)
                let prefix = &tenant.cfg.prefixes[0];
                let stream = match q.contains_key("share") {
                    true => prefix.clone(),
                    false => crate::agui::stream(prefix, &thread, input),
                };
                let follow = q.get("follow").is_none_or(|f| f != "0");
                let agui = crate::agui::Tail { from: at, follow };
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let permit = self.tail_place(tenant)?;
                self.tail(&held, stream, "", permit, Some(agui))
            }
            Route::Usage => {
                // every record whose interval ends in [from_ms, to_ms)
                let at = |name: &str, or: u64| q.get(name).map_or(Some(or), |v| v.parse().ok());
                let (Some(from), Some(to)) = (at("from_ms", 0), at("to_ms", u64::MAX)) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "from_ms and to_ms are milliseconds",
                    );
                };
                let prefix = tenant.cfg.prefixes.first().map_or("", String::as_str);
                match self.shared.admit.usage(prefix, from, to).await {
                    Some(Ok(u)) => Ok(json(StatusCode::OK, u)),
                    Some(Err(e)) => refuse(StatusCode::BAD_GATEWAY, format!("{e:#}")),
                    None => refuse(
                        StatusCode::NOT_FOUND,
                        "the usage ledger is the Enterprise gateway's (icecore-gateway)",
                    ),
                }
            }
            Route::List => {
                let after = q.get("after").map_or("", String::as_str);
                let limit = q.get("limit").and_then(|l| l.parse().ok()).unwrap_or(100);
                let page = self.list_as(tenant, q.get("prefix").cloned(), after, limit);
                Ok(json(StatusCode::OK, page.await?))
            }
        }
    }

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
    fn tail(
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
    async fn seek(&self, tenant: &Tenant, stream: &str, from: From) -> Result<String, Refusal> {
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
    fn shed(&self) {
        let mut writers = self.writers.lock();
        while self.held.load(Ordering::Relaxed) > self.writers_bytes && Self::put_out(&mut writers)
        {
        }
    }

    /// Writers idle past `writer_idle` let go of their arenas (`Producer::park`): a session
    /// that went quiet holds nothing here, and stores its context again if it goes on.
    fn park_idle(&self) {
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
    fn writer(&self, stream: &str) -> Option<Arc<tokio::sync::Mutex<Writer>>> {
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
    async fn free_writer(&self, stream: &str) -> Arc<tokio::sync::Mutex<Writer>> {
        loop {
            if let Some(w) = self.writer(stream) {
                return w;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn append(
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
    async fn put(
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
    async fn rate(&self, tenant: &Tenant, bytes: u64) -> Result<(), Refusal> {
        match tenant.held.rate(bytes).await {
            Ok(()) => Ok(()),
            Err(_) => refuse(
                StatusCode::TOO_MANY_REQUESTS,
                "over the append rate: try again",
            ),
        }
    }

    /// Takes `stream` over at a new epoch, as its owner on the client's behalf, and holds the
    /// owner for the client's appends (`owned_append`), within the tenant's scope, quotas and
    /// rate (`CLAIM_BYTES` of it) and its share of the door's owners (`Owners`): the epoch and
    /// the next sequence number.
    pub(crate) async fn claim_as(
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
    async fn control_event(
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
    pub(crate) fn held_epoch(&self, stream: &str) -> Option<u64> {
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
    pub(crate) async fn owned_as(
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
        let held = self.owners.lock().newest(stream);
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

    /// The epoch this door holds `stream` at (its entry, not `Owners::newest`), for tests.
    #[cfg(test)]
    pub(crate) fn epoch_held(&self, stream: &str) -> Option<u64> {
        self.owners.lock().held.get(stream).map(|e| e.epoch)
    }

    /// The fork route (`POST /v1/streams/<A>/fork {"at": n, "to": B}`): its body, then
    /// `fork_as`.
    async fn fork(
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
    pub(crate) async fn fork_as(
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
        // each batch the copy appends: admitted, given room, and metered as an append
        let to_ = &to;
        let charge = |bytes: u64, events: u64| async move {
            let refused = icecore_client::Error::new;
            self.admit(tenant, to_, bytes).await.map_err(refused)?;
            let room = self.room(bytes as usize).await.map_err(refused)?;
            tenant.meter(Use::AppendedEvents, events);
            tenant.meter(Use::AppendedBytes, bytes);
            tenant.meter(Use::AppendedWireBytes, bytes);
            Ok(room)
        };
        // the clock the door's claims are taken at (`Client::own`): a fork is above one before it
        let epoch = icecore_client::epoch_nanos();
        let fork = icecore_client::owned::fork(&self.client, from, at, &to, epoch, charge);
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
    pub(crate) async fn owned_read(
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
    async fn owned_append(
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
    async fn store(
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

/// An append's answer, `at` (where it was stored, and the event's length as a reader gets it
/// back), metered as the tenant's: `wire` is the body's bytes.
/// 409 `seq_mismatch` if an owner's append expects (`Icecore-Expect-Seq`) another sequence
/// number than the stream's next, `seq`.
fn expected(seq: u64, expect: Option<u64>) -> Result<(), Refusal> {
    match expect.filter(|&x| x != seq) {
        None => Ok(()),
        Some(x) => Err(refuse_as(
            StatusCode::CONFLICT,
            code::SEQ_MISMATCH,
            format!("the stream's next sequence number is {seq}, not {x}"),
            serde_json::json!({ "next_seq": seq }),
        )),
    }
}

fn appended(
    tenant: &Tenant,
    (at, logical): (serde_json::Value, usize),
    wire: usize,
) -> Response<Body> {
    metered(tenant, logical, wire);
    json(StatusCode::OK, at)
}

/// An append stored, metered as the tenant's: `logical` is the event's length as a reader
/// gets it back (whichever way it was sent), `wire` the body's bytes.
pub(crate) fn metered(tenant: &Tenant, logical: usize, wire: usize) {
    tenant.meter(Use::AppendedEvents, 1);
    tenant.meter(Use::AppendedBytes, logical as u64);
    tenant.meter(Use::AppendedWireBytes, wire as u64);
}

/// What a read answers with, and what a tail sends as one message: the events, and the
/// position after them.
pub(crate) fn page(events: &[Event], cursor: &str) -> serde_json::Value {
    serde_json::json!({
        "events": events.iter().map(event_json).collect::<Vec<_>>(),
        "cursor": cursor,
    })
}

/// An export on its way (`Route::Export`): its reader, read from the stream's start (or a
/// position) to its end, each read metered as the reads it is, and holding a tail's place.
struct Exporting {
    /// Whose it is: asked about before every read (`Http::still`), as a tail's.
    tenant: Arc<Tenant>,
    door: Arc<Http>,
    consumer: Consumer,
    /// The calls of a recording, when the rows are calls (`format=calls`).
    calls: Option<crate::export::Calls>,
    /// The events whose time is in [from, to) µs are rows.
    window: (u64, u64),
    /// Where the stream ended when the export began (`Client::end`): past it, it is done.
    end: Cursor,
    ended: bool,
    _permit: (OwnedSemaphorePermit, OwnedSemaphorePermit),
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
    fn chunks(self) -> impl futures_util::Stream<Item = String> {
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

struct Tailing {
    /// Whose it is: asked about before every read (`Http::still`).
    tenant: Arc<Tenant>,
    door: Arc<Http>,
    consumer: Consumer,
    stream: String,
    /// The last wait ended with a batch, and the read after it has not found an event yet.
    woke: bool,
    ended: bool,
    /// An AG-UI thread's tail (`agui`): its events one message each, from its offset.
    agui: Option<crate::agui::Tail>,
    /// When it ends, whole, before its next read (`Config::tail_max_ms`): its client comes
    /// back with the last id it was given.
    ends: Option<tokio::time::Instant>,
    _permit: (
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    ),
}

impl Tailing {
    /// The next bytes of the event stream: a message (the events of one read, its id the
    /// position after them), or a comment when there has been nothing for a while. None:
    /// the stream ended (a read failed; the client was told).
    async fn next(&mut self) -> Option<String> {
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

#[cfg(test)]
pub(crate) mod props {
    use super::*;
    use icecore_wire::proto::LogId;
    use proptest::prelude::*;

    /// A name the door takes (`named`), of 1 to 40 characters: any but control ones (`/`, `%`,
    /// spaces, `.`, any script), no `..` segment, none of the nodes' own (`__`, the ledger's
    /// `_usage/`). Built so, not filtered: a filter of any non-NUL string rejected most draws
    /// and aborted the property at random (CI run 47255214507: 1024 global rejects to 248).
    pub(crate) fn stream_name() -> impl Strategy<Value = String> {
        "[^\\x00-\\x1f\\x7f]{1,40}".prop_map(|n| {
            let n = (n.split('/'))
                .map(|s| if s == ".." { "._." } else { s })
                .collect::<Vec<_>>()
                .join("/");
            if n.starts_with('_') {
                format!("a{n}")
            } else {
                n
            }
        })
    }

    /// Why: a name the nodes cannot store (over `proto::MAX_NAME` bytes) was routed here
    /// up to 512 bytes: its append failed in the writer's flush and was answered 503, "try
    /// again", for something that can never work. It is no stream at this door (404).
    #[test]
    fn a_name_longer_than_the_nodes_store_is_no_stream_here() {
        let path = |n: usize| format!("/v1/streams/{}/events", "a".repeat(n));
        let most = icecore_wire::proto::MAX_NAME;
        assert_eq!(route(&Method::POST, &path(most + 1)), None);
        assert_eq!(
            route(&Method::POST, &path(most)),
            Some(Route::Append("a".repeat(most)))
        );
    }

    /// Why: a stream's name goes into logs, headers (a share's claims, a cursor) and the
    /// paths an operator reads: one with a control character (`\r`, `\n`) or a `..` segment
    /// is no stream at this door, in any request, however it is spelled on the way (P1:
    /// `named` took both; failed first: `a\r\nb` and `a/../b` were streams).
    #[test]
    fn a_name_with_a_control_character_or_a_dot_dot_segment_is_no_stream_here() {
        for bad in [
            "a\r\nb", "a\nb", "a\tb", "a\x7fb", "a\x1bb", "a/../b", "..", "../a", "a/..",
        ] {
            assert_eq!(named(bad.into()), None, "{bad:?}");
            let path = format!("/v1/streams/{}/events", percent_encode(bad));
            assert_eq!(route(&Method::POST, &path), None, "{bad:?}");
        }
        for good in ["a/b", "a..b", "a/.../b", "a/.b", "acme/session-1", "é/ü"] {
            assert_eq!(named(good.into()), Some(good.into()), "{good:?}");
        }
    }

    /// Why: a position names a log per writer start the reader has read, and a node takes
    /// a cursor of at most `MAX_CURSOR_LOGS` of them. One over it was sent on to the nodes
    /// to be refused there; and the token was cut at 64 KiB, about 1,400 logs of short
    /// names, so a position the readers' fold had not yet folded (it folds from a quarter
    /// of the cap) was refused as "not a position" (an earlier change's follow-ups). A position
    /// is refused here, saying why, past either cap; one at it is taken.
    #[test]
    fn a_position_is_taken_up_to_what_a_node_takes_and_refused_past_it_saying_so() {
        for short in 0..3 {
            use icecore_wire::proto::{MAX_CURSOR_LOGS, MAX_NAME};
            let token = |logs: &[(String, u64)]| {
                let wire: WireCursor = logs.iter().map(|(w, e)| (w.clone(), *e, 0)).collect();
                URL_SAFE_NO_PAD.encode(serde_json::to_vec(&wire).unwrap())
            };
            let named = |n: usize| {
                (0..n as u64)
                    .map(|e| ("w".repeat(1 + short), e))
                    .collect::<Vec<_>>()
            };
            let at = parse_cursor(&token(&named(MAX_CURSOR_LOGS)), "s");
            assert_eq!(at.map(|c| c.len()), Ok(MAX_CURSOR_LOGS));
            let over = parse_cursor(&token(&named(MAX_CURSOR_LOGS + 1)), "s").unwrap_err();
            assert!(
                over.contains(&format!("at most {MAX_CURSOR_LOGS} writer logs")),
                "{}",
                over
            );
            // a token of exactly the byte cap (long names: fewer logs than the cap), and one more
            let json = MAX_CURSOR_BYTES / 4 * 3;
            let mut logs = vec![];
            let size = |logs: &[(String, u64)]| {
                serde_json::to_vec(&logs.iter().map(|(w, e)| (w, e, 0)).collect::<Vec<_>>())
                    .unwrap()
                    .len()
            };
            while json - size(&logs) > 2 * MAX_NAME {
                logs.push(("x".repeat(200 + short), logs.len() as u64));
            }
            let e = logs.len() as u64;
            logs.push((String::new(), e));
            let left = json - size(&logs);
            logs.last_mut().unwrap().0 = "y".repeat(left);
            let exact = token(&logs);
            assert_eq!(exact.len(), MAX_CURSOR_BYTES);
            assert_eq!(parse_cursor(&exact, "s").map(|c| c.len()), Ok(logs.len()));
            let over = parse_cursor(&format!("{exact}A"), "s").unwrap_err();
            assert!(
                over.contains(&format!("at most {MAX_CURSOR_BYTES} bytes")),
                "{}",
                over
            );
        }
    }

    /// Why: a client branches on what the door refused, and two refusals can share a status
    /// (an idempotency-key conflict and a fenced owner are both 409; a typo and a deleted
    /// stream both 404). Each status the door answers with names its own `code`, and the
    /// reserved owner codes are none of them (the design notes, decision 1).
    #[test]
    fn each_refusal_s_status_names_its_code() {
        // (as an error, which a fork's charge for a batch is: its status and its body)
        let r = refuse_as(
            StatusCode::CONFLICT,
            code::EXISTS,
            "why",
            serde_json::Value::Null,
        );
        let said = r.to_string();
        assert!(
            said.contains("409") && said.contains("exists") && said.contains("why"),
            "{said}"
        );
        let table = [
            (StatusCode::BAD_REQUEST, "bad_request"),
            (StatusCode::UNAUTHORIZED, "unauthorized"),
            (StatusCode::FORBIDDEN, "forbidden"),
            (StatusCode::NOT_FOUND, "not_found"),
            (StatusCode::REQUEST_TIMEOUT, "timeout"),
            (StatusCode::CONFLICT, "conflict"),
            (StatusCode::LENGTH_REQUIRED, "length_required"),
            (StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
            (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
            (StatusCode::BAD_GATEWAY, "bad_gateway"),
            (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            (StatusCode::INSUFFICIENT_STORAGE, "quota"),
        ];
        for (status, want) in table {
            assert_eq!(code_of(status), want, "{status}");
        }
        assert_eq!(code_of(StatusCode::IM_A_TEAPOT), code::ERROR);
        let named: std::collections::HashSet<_> = table.iter().map(|(_, c)| *c).collect();
        let owner = [
            code::FENCED,
            code::DELETED,
            code::RECLAIM,
            code::SEQ_MISMATCH,
        ];
        for reserved in owner {
            assert!(!named.contains(reserved), "{reserved}");
        }
        assert_eq!(owner, ["fenced", "deleted", "reclaim", "seq_mismatch"]);
    }

    /// Why: an event of `MAX_EVENT` bytes is taken over HTTP, by the append route and by the
    /// door's other routes alike (`too_large`); one byte more is the SDK's (413).
    #[test]
    fn an_event_of_the_most_bytes_is_taken_and_one_more_is_not() {
        assert!(too_large(MAX_EVENT).is_ok());
        let Err(Refusal(status, body)) = too_large(MAX_EVENT + 1) else {
            panic!("an event over MAX_EVENT taken")
        };
        assert_eq!(
            (status, body["code"].as_str()),
            (StatusCode::PAYLOAD_TOO_LARGE, Some("too_large"))
        );
    }

    proptest! {
        /// Why: a stream's name is a tenant's to choose, and it travels in a path. Whatever
        /// the name, the path made of it must come back as that stream and that request,
        /// and never as another's.
        #[test]
        fn a_stream_s_path_comes_back_as_that_stream_and_that_request(name in stream_name()) {
            prop_assert!(named(name.clone()).is_some(), "{:?}", name);
            let path = format!("/v1/streams/{}", percent_encode(&name));
            prop_assert_eq!(percent_decode(&percent_encode(&name)), Some(name.clone()));
            let events = format!("{path}/events");
            let tail = format!("{path}/tail");
            prop_assert_eq!(route(&Method::POST, &events), Some(Route::Append(name.clone())));
            prop_assert_eq!(route(&Method::GET, &events), Some(Route::Read(name.clone())));
            prop_assert_eq!(route(&Method::GET, &tail), Some(Route::Tail(name.clone())));
            prop_assert_eq!(route(&Method::DELETE, &path), Some(Route::Delete(name.clone())));
            prop_assert_eq!(route(&Method::PUT, &events), None);
            let claim = format!("{path}/claim");
            prop_assert_eq!(route(&Method::POST, &claim), Some(Route::Claim(name.clone())));
            prop_assert_eq!(route(&Method::GET, &claim), None);
            let fork = format!("{path}/fork");
            prop_assert_eq!(route(&Method::POST, &fork), Some(Route::Fork(name.clone())));
            let (ckpt, handoff) = (format!("{path}/checkpoint"), format!("{path}/handoff"));
            prop_assert_eq!(route(&Method::POST, &ckpt), Some(Route::Checkpoint(name.clone())));
            prop_assert_eq!(route(&Method::POST, &handoff), Some(Route::Handoff(name.clone())));
            prop_assert_eq!(route(&Method::GET, &ckpt), None);
            let share = format!("{path}/share");
            prop_assert_eq!(route(&Method::POST, &share), Some(Route::Share(name.clone())));
            prop_assert_eq!(route(&Method::GET, &share), None);
            let digest = format!("{path}/digest");
            prop_assert_eq!(route(&Method::GET, &digest), Some(Route::Digest(name.clone())));
            prop_assert_eq!(route(&Method::POST, &digest), None);
            let export = format!("{path}/export");
            prop_assert_eq!(route(&Method::GET, &export), Some(Route::Export(name.clone())));
            prop_assert_eq!(route(&Method::POST, &export), None);
        }

        /// Why: a read of a deleted stream must say deleted, not "try again", and a read that
        /// failed otherwise must not say deleted: a claim above an earlier delete's floor (a
        /// name used again) is no deleted stream. Whatever the epochs: a floor above the
        /// claim's is 404 `deleted` with that floor; one at or below it, or none known, is the
        /// failure's own refusal.
        #[test]
        fn a_failed_owner_s_read_says_deleted_only_above_its_claim(epoch in 1..u64::MAX, by in 0..u64::MAX) {
            let failed = || icecore_client::Error::new(std::io::Error::other("node 0 holds nothing at 0"));
            let above = epoch.saturating_add(by.max(1));
            let Refusal(status, body) = read_refusal(&failed(), Ok(above), epoch);
            prop_assert_eq!((status, body["deleted_below"].as_u64()), (StatusCode::NOT_FOUND, Some(above)));
            for floor in [Ok(epoch), Ok(epoch.saturating_sub(by)), Err(icecore_client::Error::new(std::io::Error::other("no node")))] {
                let Refusal(status, body) = read_refusal(&failed(), floor, epoch);
                prop_assert_eq!((status, body["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some(code::UNAVAILABLE)));
            }
        }

        /// Why: an owner's refusal is what its client branches on: a newer owner (stop, or
        /// claim again), a delete (the session is gone), or a fault (try again). Whatever the
        /// epochs, a fence is 409 `fenced` with the newer epoch, a delete 404 `deleted` with
        /// its floor, and anything else 503.
        #[test]
        fn an_owner_s_refusal_says_its_code_and_epoch(e in any::<u64>(), ctx in ".{0,20}") {
            let says = |r: OwnerRefused| owner_refusal(&icecore_client::Error::new(r));
            let Refusal(status, body) = says(OwnerRefused::Fenced(e));
            prop_assert_eq!(status, StatusCode::CONFLICT);
            prop_assert_eq!(body["code"].as_str(), Some(code::FENCED));
            prop_assert_eq!(body["epoch"].as_u64(), Some(e));
            let Refusal(status, body) = says(OwnerRefused::Deleted(e));
            prop_assert_eq!(status, StatusCode::NOT_FOUND);
            prop_assert_eq!(body["code"].as_str(), Some(code::DELETED));
            prop_assert_eq!(body["deleted_below"].as_u64(), Some(e));
            let other = icecore_client::Error::new(std::io::Error::other(ctx.clone()));
            for other in [icecore_client::Error::new(OwnerRefused::Malformed), other] {
                let Refusal(status, body) = owner_refusal(&other);
                prop_assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
                prop_assert_eq!(body["code"].as_str(), Some(code::UNAVAILABLE));
            }
        }

        /// Why: `from_time` is a stranger's string. Any count of microseconds comes back
        /// as the millisecond the nodes log at (floored: the time's own millisecond is in);
        /// anything else (a sign, a fraction, an exponent, past u64) is no time, never another.
        #[test]
        fn a_time_is_microseconds_as_digits_and_anything_else_is_none(us in any::<u64>(), junk in prop_oneof!["[-+0-9e. a-z]{0,24}", "[-+]?[0-9]{1,6}"]) {
            prop_assert_eq!(from_time_ms(&us.to_string()), Some(us / 1000));
            prop_assert_eq!(from_time_ms(&format!("00{us}")), Some(us / 1000));
            match from_time_ms(&junk) {
                Some(ms) => {
                    prop_assert!(!junk.is_empty() && junk.bytes().all(|b| b.is_ascii_digit()));
                    prop_assert_eq!(ms, junk.parse::<u64>().unwrap() / 1000);
                }
                None => prop_assert!(junk.is_empty() || !junk.bytes().all(|b| b.is_ascii_digit()) || junk.parse::<u64>().is_err()),
            }
        }

        /// Why: a path is a stranger's bytes. Any path is a request this door knows or none:
        /// never a panic, never a stream with no name, a NUL or the nodes' own prefix.
        #[test]
        fn any_path_is_a_request_of_a_nameable_stream_or_none(path in ".{0,60}", m in 0usize..4) {
            let method = [Method::GET, Method::POST, Method::DELETE, Method::PUT][m].clone();
            match route(&method, &path) {
                Some(Route::Append(s) | Route::Read(s) | Route::Tail(s) | Route::Delete(s) | Route::Claim(s) | Route::Fork(s) | Route::Checkpoint(s) | Route::Handoff(s) | Route::Share(s) | Route::Export(s) | Route::Digest(s) | Route::Position(s) | Route::Commit(s)) => {
                    prop_assert!(!s.is_empty() && s.len() <= MAX_NAME);
                    prop_assert!(!s.contains('\0') && !s.starts_with("__"));
                }
                Some(Route::List) => prop_assert_eq!(path, "/v1/streams"),
                Some(Route::Usage) => prop_assert_eq!(path, "/v1/usage"),
                Some(Route::Traces) => prop_assert!(path == "/v1/traces" && m == 1),
                Some(Route::Logs) => prop_assert!(path == "/v1/logs" && m == 1),
                Some(Route::AguiPost(t, input) | Route::AguiTail(t, input)) => {
                    prop_assert!(crate::agui::thread_ok(&t) && m < 2);
                    prop_assert_eq!(crate::agui::route(&path), Some((t, input)));
                }
                None => {}
            }
        }

        /// Why: a position leaves the service in a URL or an SSE id and comes back from a
        /// stranger. What comes back as given must be the position it was; anything else is
        /// refused or is some position of this stream, never a panic.
        #[test]
        fn a_position_s_token_comes_back_as_the_position_and_any_other_string_as_one_or_none(
            logs in prop::collection::btree_map(("[a-z]{1,6}", 0u64..5), 0u64..1000, 0..5),
            junk in ".{0,80}",
        ) {
            let cursor: Cursor = (logs.into_iter())
                .map(|((writer, epoch), next)| (LogId { stream: "s".into(), writer, epoch }, next))
                .collect();
            let token = cursor_token(&cursor, "s");
            prop_assert!(token.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'));
            prop_assert_eq!(parse_cursor(&token, "s"), Ok(cursor));
            if let Ok(c) = parse_cursor(&junk, "s") {
                prop_assert!(c.keys().all(|l| l.stream == "s"));
            }
            prop_assert_eq!(parse_cursor("", "s"), Ok(Cursor::new()));
        }

        /// Why: an event's body is any bytes, and JSON holds text. Whatever the bytes, the
        /// reader must get them back exactly; and text must travel as text, since base64
        /// would add a third to every model request sent back.
        #[test]
        fn an_event_s_body_comes_back_from_its_json_whatever_its_bytes(
            body in prop::collection::vec(any::<u8>(), 0..200),
            text in ".{0,100}",
        ) {
            let event = |payload: Vec<u8>| Event {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
                seq: 2,
                event_time_us: 3,
                payload: payload.into(),
            };
            let v = event_json(&event(body.clone()));
            prop_assert_eq!(event_body(&v), Some(body.clone()));
            prop_assert_eq!(v.get("text").is_some(), std::str::from_utf8(&body).is_ok());
            // through its text, as a client reads it
            let v: serde_json::Value = serde_json::from_str(&event_json(&event(text.clone().into_bytes())).to_string()).unwrap();
            prop_assert_eq!(v["text"].as_str(), Some(text.as_str()));
            prop_assert_eq!((v["writer"].as_str(), v["epoch"].as_u64(), v["seq"].as_u64()), (Some("w"), Some(1), Some(2)));
        }

        /// Why: the key is the batch an encoded event is stored as. A writer of any name
        /// (colons too) and any epoch and sequence must come back as they were; any other
        /// string is a key of a nameable writer or none, and never a panic.
        #[test]
        fn an_idempotency_key_comes_back_as_its_batch_and_any_other_string_as_one_or_none(
            writer in "[^\\x00]{1,40}", epoch: u64, seq: u64, any in ".{0,60}",
        ) {
            let key = format!("{writer}:{epoch}:{seq}");
            prop_assert_eq!(idempotency_key(&key), Some((writer.clone(), epoch, seq)));
            if let Some((w, _, _)) = idempotency_key(&any) {
                prop_assert!(!w.is_empty() && w.len() <= MAX_NAME && any.starts_with(&w));
            }
            let most = "w".repeat(MAX_NAME);
            let key = format!("{most}:{epoch}:{seq}");
            prop_assert_eq!(idempotency_key(&key), Some((most.clone(), epoch, seq)));
            prop_assert_eq!(idempotency_key(&format!("w{key}")), None);
            for bad in [format!(":{epoch}:{seq}"), format!("w:{seq}"), format!("{writer}:x:{seq}")] {
                prop_assert_eq!(idempotency_key(&bad), None, "{}", bad);
            }
        }

        /// Why: the `code` is added to bodies clients already parse. Whatever the status and
        /// the words, the body keeps `error` as the door said it, and says the status's code.
        #[test]
        fn a_refusal_s_body_keeps_its_words_and_says_its_code(status in 400u16..600, why in ".{0,60}") {
            let status = StatusCode::from_u16(status).unwrap();
            let body = refusal_body(status, &why);
            prop_assert_eq!(body["error"].as_str(), Some(why.as_str()));
            prop_assert_eq!(body["code"].as_str(), Some(code_of(status)));
            prop_assert_eq!(body.as_object().map(|o| o.len()), Some(2));
        }

        /// Why: a query is a stranger's bytes too: its parameters decode or the request is
        /// refused, and a `+` is a space as a form sends it.
        #[test]
        fn a_query_s_parameters_decode_or_it_is_refused(k in "[a-z]{1,5}", v in "[^\\x00]{0,20}") {
            let q = format!("{k}={}&other=1+2", percent_encode(&v).replace('/', "%2F"));
            let got = params(&q).unwrap();
            prop_assert_eq!(got.get(&k), Some(&v));
            prop_assert_eq!(got.get("other").map(String::as_str), Some("1 2"));
            prop_assert_eq!(params("a=%zz"), None);
            prop_assert_eq!(params("a=%f"), None);
            prop_assert_eq!(params("").map(|p| p.len()), Some(0));
        }
    }
}

/// The door on one node over loopback, where a test needs a limit of its own (the tests of
/// the door as a tenant meets it are `tests/model.rs`).
#[cfg(test)]
pub(crate) mod model {
    use super::*;
    use crate::admit::testing::{Counted, Room};
    use icecore_node::node::{LocalNode as Node, NodeConfig};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// A node alone, with the default settings but small segments. The default's 1 GiB is
    /// zero-filled at open and again by the spare preallocator: 2 GiB of writes per test, and
    /// on a disk shared with the other tests' nodes this node's appends and commits wait
    /// behind theirs, past an append's deadline (30 s seen in CI).
    pub(crate) fn one_node(dir: &std::path::Path) -> NodeConfig {
        let mut node = NodeConfig::single(0, "d0", dir.into(), "tok".into());
        node.segment_size = 1 << 20;
        node
    }

    /// A door to a cluster of one node, changed by `change` before it listens.
    pub(crate) async fn door(
        change: impl FnOnce(&mut Http),
    ) -> (SocketAddr, Arc<Node>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let (_held, at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (http, at) = door_to(at, change).await;
        drop(http);
        (at, node, dir)
    }

    /// Why: a tenant's rate is its own token's at the HTTP door too: a share whose tokens
    /// come in another order than the config's must not give one tenant another's limiter.
    #[test]
    fn each_tenant_of_the_door_takes_its_own_limiter_whatever_the_order_of_the_share() {
        let cfg: Config = serde_json::from_value(serde_json::json!({
            "nodes": ["tcp://127.0.0.1:1"], "node_token": "nodes",
            "tokens": [{"token": "a", "prefixes": ["acme/"], "append_bytes_per_s": 1000},
                       {"token": "b", "prefixes": ["bolt/"], "append_bytes_per_s": 5000}]}))
        .unwrap();
        let reversed: Vec<_> = cfg.tokens.iter().rev().cloned().collect();
        let client = Client::connect(&["tcp://127.0.0.1:1"], "nodes").unwrap();
        let counted = Counted::new();
        let share = Shared::new(client, "nodes", &reversed, counted.clone()).unwrap();
        let door = Http::open_with(&cfg, share).unwrap();
        for t in &door.tenants {
            let key = counted.rate_of(&t.held).expect("a rate");
            assert_eq!(key, icecore_node::node::rate_key(&t.cfg.token));
        }
    }

    /// A door to the node at `node`: a gateway of its cluster, and where it listens.
    /// The door's `i`th tenant of its config.
    pub(crate) fn tenant_of(door: &Http, i: usize) -> Arc<Tenant> {
        door.tenants[i].clone()
    }

    /// The door's `i`th tenant with a key no node takes (these nodes keep no control plane):
    /// a revoked key's, from its next question on.
    pub(crate) fn revoked(door: &Http, i: usize) -> Arc<Tenant> {
        let t = &door.tenants[i];
        Arc::new(Tenant {
            cfg: t.cfg.clone(),
            held: t.held.clone(),
            key: Some(Key::Token("pk_acme_k1_s3cret".into())),
            expires_s: None,
            tails: t.tails.clone(),
        })
    }

    /// The door's `i`th token from now on the tenant `revoked` says.
    pub(crate) fn revoke(door: &mut Http, i: usize) {
        door.tenants[i] = revoked(door, i);
    }

    pub(crate) async fn door_to(
        node: SocketAddr,
        change: impl FnOnce(&mut Http),
    ) -> (Arc<Http>, SocketAddr) {
        let (http, at, _) = door_counted(node, change).await;
        (http, at)
    }

    /// The door of `cfg`, with a tenancy for tests that counts what each tenant used
    /// (`admit::testing::Counted`).
    pub(crate) fn open_counted(cfg: &Config) -> Result<(Arc<Http>, Arc<Counted>)> {
        let counted = Counted::new();
        let admit = counted.clone();
        let shared = Shared::open(cfg, move |_| admit as Arc<dyn admit::Admit>)?;
        Ok((Http::open_with(cfg, shared)?, counted))
    }

    /// `open_counted`'s door.
    pub(crate) fn open(cfg: &Config) -> Result<Arc<Http>> {
        Ok(open_counted(cfg)?.0)
    }

    /// A door no node can say anything of a key to (`Counted::unsaid`): as with no node up.
    fn open_unsaid(cfg: &Config) -> Arc<Http> {
        let admit = |_: &Client| Counted::unsaid() as Arc<dyn admit::Admit>;
        Http::open_with(cfg, Shared::open(cfg, admit).unwrap()).unwrap()
    }

    /// As `door_to`, with the door's tenancy, which counts what each tenant used.
    pub(crate) async fn door_counted(
        node: SocketAddr,
        change: impl FnOnce(&mut Http),
    ) -> (Arc<Http>, SocketAddr, Arc<Counted>) {
        let config = format!(
            r#"{{"nodes": ["tcp://{node}"], "node_token": "tok",
                "tokens": [{{"token": "acme", "prefixes": ["acme/"]}},
                           {{"token": "acme-reads", "prefixes": ["acme/"], "write": false}},
                           {{"token": "acme-team", "prefixes": ["acme/team/"]}},
                           {{"token": "bolt", "prefixes": ["bolt/"]}},
                           {{"token": "acme-client", "prefixes": ["acme/echo/tasks/"]}}]}}"#
        );
        let (mut http, counted) = open_counted(&serde_json::from_str(&config).unwrap()).unwrap();
        change(Arc::get_mut(&mut http).unwrap());
        let at = http.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
        (http, at.unwrap(), counted)
    }

    /// One request and its answer: the status, and the body as JSON.
    async fn ask(
        at: SocketAddr,
        method: &str,
        path: &str,
        token: &str,
        body: &[u8],
    ) -> (u16, serde_json::Value) {
        ask_with(at, method, path, token, "", body).await
    }

    /// As `ask`, with more of the head (`name: value\r\n` each).
    pub(crate) async fn ask_with(
        at: SocketAddr,
        method: &str,
        path: &str,
        token: &str,
        more: &str,
        body: &[u8],
    ) -> (u16, serde_json::Value) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nauthorization: Bearer {token}\r\nconnection: close\r\n{more}content-length: {}\r\n\r\n",
            body.len()
        );
        s.write_all(&[head.as_bytes(), body].concat())
            .await
            .unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8(got).unwrap();
        let (head, body) = got.split_once("\r\n\r\n").unwrap();
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        (status, serde_json::from_str(body).unwrap_or_default())
    }

    /// One request over HTTP/1.0 (an answer the connection's end delimits, not chunked): the
    /// status and the body as it came.
    async fn ask_raw(at: SocketAddr, path: &str, token: &str) -> (u16, String) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!("GET {path} HTTP/1.0\r\nauthorization: Bearer {token}\r\n\r\n");
        s.write_all(head.as_bytes()).await.unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8(got).unwrap();
        let (head, body) = got.split_once("\r\n\r\n").unwrap();
        (
            head.split(' ').nth(1).unwrap().parse().unwrap(),
            body.into(),
        )
    }

    /// Why: an export is how an eval tool gets a session, so it is the session's events as the
    /// door reads them, a row each, through the reader's rules: within the tenant's scope,
    /// metered as its reads, holding a tail's place while it streams (it holds the stream's
    /// arena as a tail does), cut to an event-time window. An owned stream's rows are its
    /// owner's events at their dense offsets under the claim's epoch; a proxy recording's
    /// `calls` are its calls. A format it does not make is refused, not answered as another.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_exports_as_its_events_a_row_each_within_the_reader_s_rules() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (http, at, counted) =
            door_counted(node_at, |h| h.tails = Arc::new(Semaphore::new(1))).await;
        let read = || counted.used("acme/", Use::ReadBytes);
        let sent: [&[u8]; 4] = [
            b"{\"role\":\"user\"}",
            b"two\nlines",
            b"\xff\x00",
            b"[1, 2]",
        ];
        for body in sent {
            let (status, a) = ask(at, "POST", "/v1/streams/acme/s/events", "acme", body).await;
            assert_eq!(status, 200, "{a}");
        }
        let before = read();
        let (status, out) = ask_raw(at, "/v1/streams/acme/s/export", "acme").await;
        assert_eq!(status, 200, "{out}");
        let rows: Vec<serde_json::Value> = out
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(rows.len(), 4, "{out}");
        assert_eq!(rows[0]["payload"], serde_json::json!({"role": "user"}));
        assert_eq!(rows[1]["text"], "two\nlines");
        assert_eq!(rows[2]["base64"], "/wA=");
        assert_eq!(rows[3]["payload"], serde_json::json!([1, 2]));
        for (i, r) in rows.iter().enumerate() {
            assert_eq!(
                (r["stream"].as_str(), r["seq"].as_u64()),
                (Some("acme/s"), Some(i as u64))
            );
        }
        assert!(read() > before, "an export is metered as reads");
        // a stream of more than one read (`READ_BYTES` of stored batches): every event of it
        let big: Vec<Vec<u8>> = (0..4u8)
            .map(|i| {
                // (bytes that do not repeat: stored as large as they are)
                let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ u64::from(i);
                (0..600_000)
                    .map(|_| {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        x as u8
                    })
                    .collect()
            })
            .collect();
        for body in &big {
            let (status, a) = ask(at, "POST", "/v1/streams/acme/big/events", "acme", body).await;
            assert_eq!(status, 200, "{a}");
        }
        let (_, out) = ask_raw(at, "/v1/streams/acme/big/export", "acme").await;
        let got: Vec<Vec<u8>> = (out.lines())
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .map(|r| STANDARD.decode(r["base64"].as_str().unwrap()).unwrap())
            .collect();
        assert!(got == big, "{} of {} events", got.len(), big.len());
        // an event-time window: none before 1970's first ms, none after now, all in it
        let t = rows[0]["time_us"].as_u64().unwrap() / 1000;
        let window = |q: String| async move {
            ask_raw(at, &format!("/v1/streams/acme/s/export?{q}"), "acme").await
        };
        assert_eq!(window("to_ms=1".into()).await, (200, String::new()));
        assert_eq!(
            window(format!("from_ms={}", t + 3_600_000)).await,
            (200, String::new())
        );
        assert_eq!(
            window(format!("from_ms={t}&to_ms={}", t + 3_600_000))
                .await
                .1
                .lines()
                .count(),
            4
        );

        // an owned stream: its owner's log, dense from 0 under the claim's epoch
        let (status, c) = ask(at, "POST", "/v1/streams/acme/o/claim", "acme", b"").await;
        assert_eq!(status, 200, "{c}");
        let epoch = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        // (the first stamped an hour ahead, as a writer's clock may be: event times out of
        // order end no export early, and drop no event from one with no window)
        let ahead = (icecore_client::now_ms() + 3_600_000) * 1000;
        for (e, time) in [(b"e0", Some(ahead)), (b"e1", None), (b"e2", None)] {
            let head = match time {
                Some(t) => format!("{epoch}icecore-time-us: {t}\r\n"),
                None => epoch.clone(),
            };
            let (status, a) =
                ask_with(at, "POST", "/v1/streams/acme/o/events", "acme", &head, e).await;
            assert_eq!(status, 200, "{a}");
        }
        // (an owner's events are read once it told the nodes they are acknowledged, which it
        // does after the append, F1-1: an export reads what a reader reads)
        let start = crate::clock::now();
        let out = loop {
            let (_, out) = ask_raw(at, "/v1/streams/acme/o/export", "acme").await;
            if out.lines().count() >= 3 || crate::clock::elapsed(start) > Duration::from_secs(10) {
                break out;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let owned: Vec<(String, u64, u64)> = (out.lines())
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .map(|r| {
                (
                    r["writer"].as_str().unwrap().into(),
                    r["epoch"].as_u64().unwrap(),
                    r["seq"].as_u64().unwrap(),
                )
            })
            .collect();
        let e = c["epoch"].as_u64().unwrap();
        assert_eq!(
            owned,
            [
                (OWNER.into(), e, 0),
                (OWNER.into(), e, 1),
                (OWNER.into(), e, 2)
            ]
        );

        // a recording's calls, a row each
        let recorded = [
            serde_json::json!({"type": "request", "call": "c1", "upstream": "openai", "method": "POST", "path": "/v1/chat/completions", "body": "{\"messages\":[]}"}),
            serde_json::json!({"type": "response", "call": "c1", "status": 200, "headers": {}}),
            serde_json::json!({"type": "body", "call": "c1", "text": "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"}),
            serde_json::json!({"type": "end", "call": "c1", "done": true}),
        ];
        for v in recorded {
            let body = v.to_string();
            assert_eq!(
                ask(
                    at,
                    "POST",
                    "/v1/streams/acme/rec/events",
                    "acme",
                    body.as_bytes()
                )
                .await
                .0,
                200
            );
        }
        let (status, out) = ask_raw(at, "/v1/streams/acme/rec/export?format=calls", "acme").await;
        assert_eq!(status, 200, "{out}");
        let call: serde_json::Value = serde_json::from_str(out.trim_end()).unwrap();
        assert_eq!(
            (
                call["call"].as_str(),
                call["answer"].as_str(),
                call["done"].as_bool()
            ),
            (Some("c1"), Some("hi"), Some(true))
        );

        // refused: a format it does not make, a bad window, another tenant's stream, a tail's
        // place that is taken
        assert_eq!(
            ask_raw(at, "/v1/streams/acme/s/export?format=parquet", "acme")
                .await
                .0,
            400
        );
        assert_eq!(
            ask_raw(at, "/v1/streams/acme/s/export?from_ms=x", "acme")
                .await
                .0,
            400
        );
        assert_eq!(
            ask_raw(at, "/v1/streams/bolt/s/export", "acme").await.0,
            403
        );
        let held = http.tails.clone().try_acquire_owned().unwrap();
        assert_eq!(
            ask_raw(at, "/v1/streams/acme/s/export", "acme").await.0,
            503
        );
        drop(held);
        assert_eq!(
            ask_raw(at, "/v1/streams/acme/s/export", "acme").await.0,
            200
        );

        // a key no longer taken (these nodes keep no control plane: none is) ends an export at
        // its next read, as a tail; with no node to read from: a status before any row, and a
        // read that fails once rows went ends them with a row that says why
        let tenant = tenant_of(&http, 0);
        let exporting = |tenant: Arc<Tenant>| Exporting {
            _permit: http.tail_place(&tenant).unwrap(),
            tenant,
            door: http.clone(),
            consumer: http.reader("acme/s", "").unwrap(),
            calls: None,
            window: (0, u64::MAX),
            end: Cursor::new(),
            ended: false,
        };
        let ended = |rows: Vec<String>| {
            let [last] = &rows[..] else {
                panic!("{rows:?}")
            };
            let last: serde_json::Value = serde_json::from_str(last.trim_end()).unwrap();
            assert!(
                last["error"].is_string() && last.get("stream").is_none(),
                "{last}"
            );
            last["error"].as_str().unwrap().to_string()
        };
        // it ends where the stream ended when it began, whatever was appended since
        let mut upto = exporting(tenant.clone());
        upto.end = http.client.end("acme/s").await.unwrap();
        for body in [b"later 1", b"later 2"] {
            let (status, a) = ask(at, "POST", "/v1/streams/acme/s/events", "acme", body).await;
            assert_eq!(status, 200, "{a}");
        }
        let rows: Vec<String> = futures_util::StreamExt::collect(upto.chunks()).await;
        // (one read reaches the end: a read past it, of what was appended since, is not made)
        assert_eq!(rows.len(), 1, "{rows:?}");
        let rows = rows.concat();
        assert_eq!(rows.lines().count(), 4, "{rows}");
        assert_eq!(
            ask_raw(at, "/v1/streams/acme/s/export", "acme")
                .await
                .1
                .lines()
                .count(),
            6
        );
        let revoked = exporting(revoked(&http, 0));
        let rows = futures_util::StreamExt::collect(revoked.chunks());
        let rows = tokio::time::timeout(Duration::from_secs(10), rows).await;
        let said = ended(rows.expect("the export ends"));
        assert!(said.contains("not taken"), "{said}");
        // a stream whose end no node says: 502 before any row
        let (_gone, nowhere) = door_to("127.0.0.1:1".parse().unwrap(), |_| {}).await;
        let (status, said) = ask_raw(nowhere, "/v1/streams/acme/s/export", "acme").await;
        assert_eq!(status, 502, "{said}");
        node.shutdown().await;
        assert_eq!(
            ask_raw(at, "/v1/streams/acme/s/export", "acme").await.0,
            502
        );
        ended(futures_util::StreamExt::collect(exporting(tenant.clone()).chunks()).await);
    }

    /// Why: a tail of a revoked key's, or of an expired share link's, ends at its next read,
    /// its client told why and sent none of the stream (what every live read now
    /// asks before it reads or waits, `Http::still`).
    #[tokio::test]
    async fn a_tail_ends_when_its_key_is_revoked_or_its_link_expired() {
        let (_at, node, _dir) = door(|_| {}).await;
        let (http, at) = door_to(node.cfg.listen_tcp.unwrap(), |_| {}).await;
        let (status, a) = ask(at, "POST", "/v1/streams/acme/s/events", "acme", b"held").await;
        assert_eq!(status, 200, "{a}");
        let t = tenant_of(&http, 0);
        let expired = Arc::new(Tenant {
            cfg: t.cfg.clone(),
            held: t.held.clone(),
            key: None,
            expires_s: Some(1),
            tails: t.tails.clone(),
        });
        for (tenant, why) in [(revoked(&http, 0), "not taken"), (expired, "expired")] {
            let place = http.tail_place(&tenant).unwrap();
            let r = http
                .tail(&tenant, "acme/s".into(), "", place, None)
                .unwrap();
            let body = tokio::time::timeout(Duration::from_secs(10), r.into_body().collect());
            let body = body.await.expect("the tail ends").unwrap().to_bytes();
            let said = String::from_utf8_lossy(&body);
            assert!(said.starts_with("event: error"), "{said}");
            assert!(said.contains(why) && !said.contains("held"), "{said}");
        }
    }

    /// Why: a fork through the door (the design notes, F2-0a): `POST
    /// /v1/streams/<A>/fork {at, to}` copies owned A's first `at` events into B, then the
    /// fork event, and holds B's owner for the caller, whose events go on at `at + 1`. A
    /// retry answers the same B; another point is 409 `conflict`; past A's end 409
    /// `beyond_end`; a plain stream 409 `not_owned`; another tenant's stream 403.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_forks_an_owned_stream_through_the_door() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_http, at, counted) = door_counted(node_at, |_| {}).await;
        let appended = || counted.used("acme/", Use::AppendedBytes);
        let (status, c) = ask(at, "POST", "/v1/streams/acme/a/claim", "acme", b"").await;
        assert_eq!(status, 200, "{c}");
        let epoch = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        for e in [b"e0", b"e1", b"e2"] {
            let (status, a) =
                ask_with(at, "POST", "/v1/streams/acme/a/events", "acme", &epoch, e).await;
            assert_eq!(status, 200, "{a}");
        }
        let fork = |body: &'static str, token: &'static str| async move {
            ask(
                at,
                "POST",
                "/v1/streams/acme/a/fork",
                token,
                body.as_bytes(),
            )
            .await
        };
        let before = appended();
        let (status, f) = fork(r#"{"at": 2, "to": "acme/b"}"#, "acme").await;
        assert_eq!((status, f["next_seq"].as_u64()), (200, Some(3)), "{f}");
        // the copy is metered as the tenant's appends: A's two, and the fork event
        let fe = String::from_utf8(icecore_client::owned::fork_event("acme/a", 2)).unwrap();
        assert_eq!(appended() - before, 4 + fe.len() as u64);
        let b_epoch = format!("icecore-owner-epoch: {}\r\n", f["epoch"]);
        let (status, a) = ask_with(
            at,
            "POST",
            "/v1/streams/acme/b/events",
            "acme",
            &b_epoch,
            b"own",
        )
        .await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(3)), "{a}");
        // B reads over HTTP as A's first two, the fork event, its own
        let end = crate::clock::now() + Duration::from_secs(10);
        let texts = loop {
            let (status, r) = ask(at, "GET", "/v1/streams/acme/b/events", "acme", b"").await;
            assert_eq!(status, 200, "{r}");
            let evs = r["events"].as_array().unwrap();
            let seqs: Vec<u64> = evs.iter().map(|e| e["seq"].as_u64().unwrap()).collect();
            if evs.len() == 4 || crate::clock::now() > end {
                assert_eq!(seqs, [0, 1, 2, 3], "{r}");
                break (evs.iter())
                    .map(|e| e["text"].as_str().unwrap().to_string())
                    .collect::<Vec<_>>();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!(texts, ["e0", "e1", &fe, "own"]);
        // a retry finds B whole, and another point is refused: neither fences B's owner
        let (status, f) = fork(r#"{"at": 2, "to": "acme/b"}"#, "acme").await;
        assert_eq!((status, f["whole"].as_bool()), (200, Some(true)), "{f}");
        let code =
            |r: (u16, serde_json::Value)| (r.0, r.1["code"].as_str().unwrap_or("").to_string());
        assert_eq!(
            code(fork(r#"{"at": 1, "to": "acme/b"}"#, "acme").await),
            (409, "conflict".into())
        );
        let b_events = "/v1/streams/acme/b/events";
        let (status, a) = ask_with(at, "POST", b_events, "acme", &b_epoch, b"own").await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(4)), "{a}");
        // a stream that exists and is no fork of A: a writer's, another owner's
        let (status, a) = ask(at, "POST", "/v1/streams/acme/w/events", "acme", b"plain").await;
        assert_eq!(status, 200, "{a}");
        assert_eq!(
            code(fork(r#"{"at": 2, "to": "acme/w"}"#, "acme").await),
            (409, "exists".into())
        );
        let (status, c) = ask(at, "POST", "/v1/streams/acme/o/claim", "acme", b"").await;
        assert_eq!(status, 200, "{c}");
        let o_epoch = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        let o_events = "/v1/streams/acme/o/events";
        let (status, a) = ask_with(at, "POST", o_events, "acme", &o_epoch, b"theirs").await;
        assert_eq!(status, 200, "{a}");
        assert_eq!(
            code(fork(r#"{"at": 2, "to": "acme/o"}"#, "acme").await),
            (409, "exists".into())
        );
        let (status, a) = ask_with(at, "POST", o_events, "acme", &o_epoch, b"on").await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(1)), "{a}");
        // A of another tenant, B of the caller's
        assert_eq!(
            code(
                ask(
                    at,
                    "POST",
                    "/v1/streams/bolt/a/fork",
                    "acme",
                    br#"{"at": 0, "to": "acme/x"}"#
                )
                .await
            ),
            (403, "forbidden".into())
        );
        let (status, r) = fork(r#"{"at": 9, "to": "acme/c"}"#, "acme").await;
        assert_eq!(
            (status, r["code"].as_str(), r["len"].as_u64()),
            (409, Some("beyond_end"), Some(3)),
            "{r}"
        );
        assert_eq!(
            code(fork(r#"{"at": 1, "to": "bolt/b"}"#, "acme").await),
            (403, "forbidden".into())
        );
        assert_eq!(
            code(fork(r#"{"at": 1, "to": "bolt/b"}"#, "bolt").await),
            (403, "forbidden".into())
        );
        assert_eq!(
            code(fork(r#"{"at": 1, "to": "acme/d"}"#, "acme-reads").await),
            (403, "forbidden".into())
        );
        assert_eq!(
            code(fork(r#"{"at": "x"}"#, "acme").await),
            (400, "bad_request".into())
        );
        // (not a name a stream may have: the nodes' own)
        assert_eq!(
            code(fork(r#"{"at": 1, "to": "__x"}"#, "acme").await),
            (400, "bad_request".into())
        );
        let (status, a) = ask(at, "POST", "/v1/streams/acme/p/events", "acme", b"plain").await;
        assert_eq!(status, 200, "{a}");
        let plain = ask(
            at,
            "POST",
            "/v1/streams/acme/p/fork",
            "acme",
            br#"{"at": 1, "to": "acme/e"}"#,
        )
        .await;
        assert_eq!(code(plain), (409, "not_owned".into()));
        // a body past a fork's small JSON
        let big = vec![b' '; 65 << 10];
        assert_eq!(
            code(ask(at, "POST", "/v1/streams/acme/a/fork", "acme", &big).await),
            (400, "bad_request".into())
        );
        // B the door claimed just before, empty: a fork not begun, claimed above that claim
        // (the diff's mutants: an epoch below the door's claims passed every test)
        let (status, c) = ask(at, "POST", "/v1/streams/acme/claimed/claim", "acme", b"").await;
        assert_eq!(status, 200, "{c}");
        let (status, f) = fork(r#"{"at": 2, "to": "acme/claimed"}"#, "acme").await;
        assert_eq!(status, 200, "{f}");
        assert!(f["epoch"].as_u64() > c["epoch"].as_u64(), "{f} {c}");
    }

    use proptest::prelude::{Strategy, TestCaseError, prop_assert, prop_assert_eq};

    /// A step of a walk of forks through the door (the model's actions, `crates/models/src/
    /// fork.rs`): A's owner appends; a fork of A at the walk's `at` or one past it, its
    /// request dropped after so many µs (the client gone, or the door with it); another
    /// claim of B that writes; the fork's caller writes B's own.
    #[derive(Clone, Debug)]
    enum Walk {
        AAppend,
        Fork(bool, Option<u64>),
        Claim,
        Own,
    }

    /// B's events as a client with no SDK reads them, by sequence number.
    async fn read_b(at: SocketAddr) -> Vec<(u64, String)> {
        let (status, r) = ask(at, "GET", "/v1/streams/acme/b/events", "acme", b"").await;
        assert_eq!(status, 200, "{r}");
        let events = r["events"].as_array().unwrap();
        let mut got: Vec<(u64, String)> = (events.iter())
            .map(|e| {
                (
                    e["seq"].as_u64().unwrap(),
                    e["text"].as_str().unwrap().into(),
                )
            })
            .collect();
        got.sort();
        got
    }

    /// Whether the door said its node did not answer in time (503 "unavailable", `refused`
    /// in `icecore_client::owned`, "n of the m nodes needed ..."): the outcome is unknown, and a client asks again. A runner
    /// whose disk stalls past the door's `rpc_timeout` answers so (an earlier change's CI, job
    /// 143743041462: the walk's first claim).
    fn unanswered(r: &(u16, serde_json::Value)) -> bool {
        r.0 == 503 && r.1.to_string().contains("nodes needed")
    }

    /// Why: a node slow past the door's `rpc_timeout` fails a fork's claim of B or its copy
    /// as "n of the m nodes needed took the log" (`icecore_client::owned`), not only "...
    /// answered" as a read does: the walk asked again for the one and failed on the other
    /// (a 503 in an earlier change's CI, `forks_through_the_door_keep_the_models_invariants`).
    #[test]
    fn a_node_fault_of_a_claim_is_unanswered_as_one_of_a_read_is() {
        for why in [
            "1 of the 2 nodes needed answered",
            "1 of the 2 nodes needed took the log",
        ] {
            let r = (
                503,
                serde_json::json!({ "code": "unavailable", "error": why }),
            );
            assert!(unanswered(&r), "{why}");
        }
        let in_time = serde_json::json!({ "error": "the fork did not finish in time" });
        assert!(!unanswered(&(503, in_time)));
    }

    /// `ask`, asked again while the door's node does not answer in time (`unanswered`), at
    /// most 20 times.
    async fn ask_until_answered(
        at: SocketAddr,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> (u16, serde_json::Value) {
        let mut r = ask(at, method, path, "acme", body).await;
        for _ in 0..20 {
            if !unanswered(&r) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            r = ask(at, method, path, "acme", body).await;
        }
        r
    }

    /// Walks of forks through the door's route (`Http::fork` and `fork_as`: its scope, its
    /// charge of each batch, `hold_claim`), against the model's invariants as a client with no SDK
    /// reads B: A's committed events each at its number (`CommittedOnly`, `NoSuperseded`,
    /// `PrefixIntact`), a fork event only at its `at` after all of them (`Provenance`); a fork
    /// past A's end is `beyond_end`, one with nothing in its way finishes, and `conflict` or
    /// `exists` only once B holds another's event or a copy past the walk's `at`.
    async fn fork_walk(at0: u64, steps: Vec<Walk>) -> Result<(), TestCaseError> {
        let (at, _node, _dir) = door(|_| {}).await;
        let (status, c) = ask_until_answered(at, "POST", "/v1/streams/acme/a/claim", b"").await;
        prop_assert_eq!(status, 200, "{}", c);
        let a_epoch = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        let (mut a, mut pen, mut other) = (vec![], None::<String>, false);
        let mut cut_before = false;
        for (e, st) in steps.iter().enumerate() {
            match st {
                Walk::AAppend => {
                    let p = format!("a{e}");
                    let path = "/v1/streams/acme/a/events";
                    let (status, r) =
                        ask_with(at, "POST", path, "acme", &a_epoch, p.as_bytes()).await;
                    prop_assert_eq!(status, 200, "{}", r);
                    a.push(p);
                    // (until A's readers read it: a fork reads A as they do)
                    let end = crate::clock::now() + Duration::from_secs(10);
                    loop {
                        let (_, r) = ask(at, "GET", "/v1/streams/acme/a/events", "acme", b"").await;
                        if r["events"].as_array().is_some_and(|v| v.len() == a.len()) {
                            break;
                        }
                        prop_assert!(crate::clock::now() < end, "A reads short");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
                Walk::Fork(past, cut) => {
                    let n = at0 + *past as u64;
                    let body = format!(r#"{{"at": {n}, "to": "acme/b"}}"#);
                    // a fork asked again while one cut short before still writes B (at the
                    // door, or its append on its way to the node: the model's zombie) is
                    // told to ask again, and is, as a client would; with none, never. One
                    // its node did not answer in time (`unanswered`) is asked again too, at
                    // most 20 times: an attempt whose outcome is unknown, as one cut short
                    let unknown = std::cell::Cell::new(false);
                    let req = async {
                        for _ in 0..20 {
                            let r = ask(
                                at,
                                "POST",
                                "/v1/streams/acme/a/fork",
                                "acme",
                                body.as_bytes(),
                            )
                            .await;
                            let again = r.0 == 503 && r.1.to_string().contains("ask again");
                            if unanswered(&r) {
                                unknown.set(true);
                            } else if !(again && (cut_before || unknown.get())) {
                                return r;
                            }
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        (0, serde_json::Value::Null)
                    };
                    let r = match cut {
                        Some(us) => tokio::time::timeout(Duration::from_micros(*us), req)
                            .await
                            .ok(),
                        None => Some(req.await),
                    };
                    cut_before |= cut.is_some() || unknown.get();
                    other |= *past && n <= a.len() as u64;
                    let finished = matches!(r, Some((200, _)));
                    match r {
                        None => {}
                        Some((200, f)) => {
                            prop_assert!(n <= a.len() as u64, "forked past A's end: {}", f);
                            if f["epoch"].is_u64() {
                                pen = Some(format!("icecore-owner-epoch: {}\r\n", f["epoch"]));
                            }
                            other |= *past;
                        }
                        Some((409, f)) => match f["code"].as_str() {
                            Some("beyond_end") => prop_assert!(n > a.len() as u64, "{}", f),
                            Some("conflict" | "exists") => prop_assert!(other, "{}", f),
                            _ => return Err(TestCaseError::fail(format!("{st:?}: {f}"))),
                        },
                        Some((status, f)) => {
                            return Err(TestCaseError::fail(format!("{st:?}: {status} {f}")));
                        }
                    }
                    if cut.is_none() && !other && n <= a.len() as u64 {
                        prop_assert!(finished, "{:?} did not finish", st);
                    }
                }
                Walk::Claim => {
                    let (status, c) =
                        ask_until_answered(at, "POST", "/v1/streams/acme/b/claim", b"").await;
                    prop_assert_eq!(status, 200, "{}", c);
                    let x = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
                    let path = "/v1/streams/acme/b/events";
                    let (status, r) =
                        ask_with(at, "POST", path, "acme", &x, format!("x{e}").as_bytes()).await;
                    prop_assert_eq!(status, 200, "{}", r);
                    other = true;
                }
                Walk::Own => {
                    if let Some(p) = &pen {
                        let path = "/v1/streams/acme/b/events";
                        let _ =
                            ask_with(at, "POST", path, "acme", p, format!("o{e}").as_bytes()).await;
                    }
                }
            }
            let got = read_b(at).await;
            for (seq, text) in &got {
                if text.starts_with('a') {
                    prop_assert_eq!(a.get(*seq as usize), Some(text), "B's {}", seq);
                }
                if text.starts_with('{') {
                    let v: serde_json::Value = serde_json::from_str(text).unwrap();
                    let j = v["at"].as_u64().unwrap();
                    prop_assert_eq!(*seq, j, "a fork event out of place");
                    for k in 0..j as usize {
                        prop_assert_eq!(got.get(k).map(|e| &e.1), a.get(k), "B's {}", k);
                    }
                }
            }
        }
        Ok(())
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig { cases: 24, failure_persistence: None, ..Default::default() })]
        /// Why: what a fork promises, kept at the door (above).
        #[test]
        fn forks_through_the_door_keep_the_models_invariants(
            at0 in 0u64..3,
            steps in proptest::collection::vec(proptest::prop_oneof![
                4 => proptest::strategy::Just(Walk::AAppend),
                4 => (proptest::bool::weighted(0.15), proptest::option::of(0u64..20_000))
                    .prop_map(|(p, cut)| Walk::Fork(p, cut)),
                1 => proptest::strategy::Just(Walk::Claim),
                2 => proptest::strategy::Just(Walk::Own),
            ], 1..14),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(fork_walk(at0, steps))?;
        }
    }

    /// Why: a fork's copy is held to the door's room for requests batch by batch, as an
    /// append is (503 while other requests hold it all), and to the door's time for a fork
    /// (503: asked again, it goes on).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fork_is_held_to_the_door_s_room_and_time() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (http, at) = door_to(node_at, |h| h.body_timeout = Duration::from_millis(200)).await;
        let (status, c) = ask(at, "POST", "/v1/streams/acme/a/claim", "acme", b"").await;
        assert_eq!(status, 200, "{c}");
        let epoch = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        let path = "/v1/streams/acme/a/events";
        let (status, a) = ask_with(at, "POST", path, "acme", &epoch, b"e0").await;
        assert_eq!(status, 200, "{a}");
        let body = br#"{"at": 1, "to": "acme/b"}"#;
        let all = http.admitted.admit(usize::MAX).await;
        let (status, r) = ask(at, "POST", "/v1/streams/acme/a/fork", "acme", body).await;
        assert_eq!(
            (status, r["code"].as_str()),
            (503, Some("unavailable")),
            "{r}"
        );
        drop(all);
        let (_, at) = door_to(node_at, |h| h.fork_timeout = Duration::from_micros(1)).await;
        let (status, r) = ask(at, "POST", "/v1/streams/acme/a/fork", "acme", body).await;
        assert_eq!(
            (status, r["code"].as_str()),
            (503, Some("unavailable")),
            "{r}"
        );
        assert!(r["error"].as_str().unwrap().contains("in time"), "{r}");
    }

    /// Why (`DoorRoom` in crates/models, rule `FirstPart`): a client that sends an append's head
    /// and no body holds no room, so an append that is ready is answered while that client
    /// still waits for its 408. Room taken at the head, it held all of it for its
    /// `body_timeout`, and the ready append waited as long for room and was told to come back
    /// (an earlier change's CI, single-node.feature's "A client that sends a head and no body does not hold
    /// another append"; failed first: the ready append waited the 20 s `body_timeout` and the
    /// idle client was answered first).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_head_with_no_body_holds_no_room_a_ready_append_needs() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (http, at) = door_to(node_at, |h| {
            h.admitted = Meter::new(1 << 20);
            h.body_timeout = Duration::from_secs(20);
        })
        .await;
        let mut idle = TcpStream::connect(at).await.unwrap();
        let head = "POST /v1/streams/acme/idle/events HTTP/1.1\r\nauthorization: Bearer acme\r\ncontent-length: 1048576\r\n\r\n";
        idle.write_all(head.as_bytes()).await.unwrap();
        // (time for the door to read the head: on a runner slower than this the test only
        // passes more easily, never fails)
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(http.admitted.held(), 0, "room held for a head with no body");
        let (status, r) = ask(at, "POST", "/v1/streams/acme/ready/events", "acme", b"e").await;
        assert_eq!(status, 200, "{r}");
        let mut said = [0u8; 64];
        let early = tokio::time::timeout(Duration::from_millis(1), idle.read(&mut said)).await;
        assert!(
            early.is_err(),
            "the idle client was answered first: {early:?}"
        );
    }

    /// Why (`DoorRoom` in crates/models, `MC_door_room_per_part`): two honest bodies of 0.7 of
    /// the room, sent at once, are both served. Room taken part by part, each held what came
    /// and waited for room for the rest, and neither got it (an earlier change's review): taken for the whole
    /// length at the first part, the second waits holding nothing until the first is done.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_bodies_that_fit_one_at_a_time_are_both_served() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (http, at) = door_to(node_at, |h| {
            h.admitted = Meter::new(1 << 20);
            h.body_timeout = Duration::from_secs(10);
        })
        .await;
        let len = 700 << 10;
        let mut conns = vec![];
        for (i, s) in ["a", "b"].iter().enumerate() {
            let mut c = TcpStream::connect(at).await.unwrap();
            let head = format!(
                "POST /v1/streams/acme/{s}/events HTTP/1.1\r\nauthorization: Bearer acme\r\nconnection: close\r\ncontent-length: {len}\r\n\r\n"
            );
            c.write_all(head.as_bytes()).await.unwrap();
            c.write_all(&vec![b'x'; len / 2]).await.unwrap();
            // (each half in, as the door holds room for it: one after the other)
            let held = async {
                while http.admitted.held() < (i + 1) * len / 2 {
                    tokio::task::yield_now().await;
                }
            };
            let _ = tokio::time::timeout(Duration::from_secs(5), held).await;
            conns.push(c);
        }
        let rest = conns.into_iter().map(|mut c| async move {
            c.write_all(&vec![b'x'; len - len / 2]).await.unwrap();
            let mut got = vec![];
            c.read_to_end(&mut got).await.unwrap();
            String::from_utf8_lossy(&got).to_string()
        });
        for got in futures::future::join_all(rest).await {
            assert!(got.starts_with("HTTP/1.1 200"), "{got}");
        }
    }

    /// Why: a fork's body that does not come gives the door's room back (408), and one the
    /// nodes cannot answer is said as the owner's refusal is (503), never held.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fork_with_no_body_or_no_node_is_refused() {
        let (_, at) = door_to("127.0.0.1:1".parse().unwrap(), |h| {
            h.body_timeout = Duration::from_millis(100);
        })
        .await;
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = "POST /v1/streams/acme/a/fork HTTP/1.1\r\nauthorization: Bearer acme\r\nconnection: close\r\ncontent-length: 40\r\n\r\n";
        s.write_all(head.as_bytes()).await.unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8(got).unwrap();
        assert!(got.starts_with("HTTP/1.1 408"), "{got}");
        let body = br#"{"at": 1, "to": "acme/b"}"#;
        let (status, r) = ask(at, "POST", "/v1/streams/acme/a/fork", "acme", body).await;
        assert_eq!(
            (status, r["code"].as_str()),
            (503, Some("unavailable")),
            "{r}"
        );
    }

    /// Why: a writer holds its session's arena. One in use keeps it; one idle `writer_idle`
    /// lets go of it within half that again (the door looks every half of it). And the
    /// writers are held to `open_streams` and `writers_bytes`: at a limit they all stay,
    /// past it the one idle longest goes. On the runtime's paused clock, the door's.
    #[tokio::test(start_paused = true)]
    async fn a_writer_lets_go_when_idle_and_the_writers_are_held_to_their_limits() {
        let idle = Duration::from_millis(1000);
        let (door, _) = door_to("127.0.0.1:1".parse().unwrap(), |h| {
            (h.writer_idle, h.open_streams, h.writers_bytes) = (idle, 2, 10);
        })
        .await;
        // a writer that holds `bytes`, as an append leaves it
        let holds = |name: &str, bytes: usize| {
            let w = door.writer(name).unwrap();
            let mut g = w.try_lock().unwrap();
            g.held.fetch_add(bytes, Ordering::Relaxed);
            g.bytes += bytes;
        };
        let bytes = |name: &str| door.writers.lock()[name].try_lock().unwrap().bytes;
        holds("acme/a", 4);
        tokio::time::sleep(idle - Duration::from_millis(1)).await;
        assert_eq!(bytes("acme/a"), 4, "in use");
        tokio::time::sleep(idle / 2).await;
        assert_eq!(bytes("acme/a"), 0, "idle");
        // at `open_streams` both stay; one more puts the one idle longest out
        holds("acme/b", 0);
        assert_eq!(door.writers.lock().len(), 2);
        holds("acme/c", 0);
        assert!(!door.writers.lock().contains_key("acme/a"));
        // every writer busy: no third, and none put out (one more a stream)
        let (b, c) = (
            door.writer("acme/b").unwrap(),
            door.writer("acme/c").unwrap(),
        );
        let busy = (b.try_lock().unwrap(), c.try_lock().unwrap());
        assert!(door.writer("acme/d").is_none());
        assert_eq!(door.writers.lock().len(), 2);
        // a request for one more waits for a writer to come free, and is not refused
        let wait = Duration::from_secs(5);
        assert!(
            tokio::time::timeout(wait, door.free_writer("acme/d"))
                .await
                .is_err()
        );
        let d = tokio::spawn({
            let door = door.clone();
            async move { door.free_writer("acme/d").await }
        });
        tokio::time::sleep(wait).await;
        drop(busy);
        drop(tokio::time::timeout(wait, d).await.unwrap().unwrap());
        drop((b, c)); // (a writer put out lets go of its bytes once none holds it)
        // at `writers_bytes` both stay; a byte more puts one out
        holds("acme/c", 10);
        door.shed();
        assert_eq!(door.writers.lock().len(), 2);
        holds("acme/c", 1);
        door.shed();
        assert!(door.held.load(Ordering::Relaxed) <= 10);
    }

    /// A relay to the node at `node`: where it listens, and its task. The task aborted, the
    /// relay and every connection through it end (the node is gone to whoever used it).
    /// Why: a tenant over HTTP owns a stream through the door (the design notes, F1-5):
    /// its claim takes the stream over at a new epoch, its appends under that epoch take the
    /// next sequence numbers, a newer claim fences it (409 `fenced`, with the newer epoch), a
    /// door that does not hold its owner (restarted, or another) answers 409 `reclaim` and
    /// never appends at that epoch, a claim again holds every event acknowledged, an expected
    /// sequence number that is not the next is 409 `seq_mismatch`, and a deleted stream 404
    /// `deleted`. An encoded event is checked as an encoded append's is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_owns_a_stream_through_the_door() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        // (segments that take the largest owner's event: a node takes no batch past its own)
        node.segment_size = 16 << 20;
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at) = door_to(node_at, |_| {}).await;
        let s = "/v1/streams/acme/s";
        let claim = |at| async move { ask(at, "POST", &format!("{s}/claim"), "acme", b"").await };
        let append = |at, more: String, body: &'static [u8]| async move {
            ask_with(at, "POST", &format!("{s}/events"), "acme", &more, body).await
        };
        let epoch = |e: u64| format!("icecore-owner-epoch: {e}\r\n");
        let (status, c1) = claim(at).await;
        assert_eq!(status, 200, "{c1}");
        let (e1, next) = (c1["epoch"].as_u64().unwrap(), c1["next_seq"].as_u64());
        assert_eq!(next, Some(0));
        for seq in 0..3u64 {
            let (status, a) = append(at, epoch(e1), b"event").await;
            assert_eq!(
                (status, a["seq"].as_u64(), a["epoch"].as_u64()),
                (200, Some(seq), Some(e1)),
                "{a}"
            );
            assert_eq!(a["next_seq"].as_u64(), Some(seq + 1));
        }
        // the sequence number expected, and one that is not the next
        let (status, a) = append(at, epoch(e1) + "icecore-expect-seq: 3\r\n", b"event").await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(3)), "{a}");
        let (status, a) = append(at, epoch(e1) + "icecore-expect-seq: 3\r\n", b"event").await;
        assert_eq!(
            (status, a["code"].as_str(), a["next_seq"].as_u64()),
            (409, Some("seq_mismatch"), Some(4)),
            "{a}"
        );
        // an encoded event, for the claim's own log: its arena starts in it
        let mut enc = icecore_wire::extents::Encoder::new(Default::default());
        let encoded: &'static [u8] = enc.encode(0, b"encoded").unwrap().leak();
        let ct = format!("content-type: {EXTENTS}\r\n");
        let (status, a) = append(at, epoch(e1) + &ct, encoded).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(4)), "{a}");
        let (status, a) = append(at, epoch(e1) + &ct, b"not encoded").await;
        assert_eq!(
            (status, a["code"].as_str()),
            (400, Some("bad_request")),
            "{a}"
        );
        let (status, a) = append(at, "icecore-owner-epoch: x\r\n".into(), b"event").await;
        assert_eq!(status, 400, "{a}");
        // not the tenant's: no claim
        let (status, _) = ask(at, "POST", "/v1/streams/bolt/s/claim", "acme", b"").await;
        assert_eq!(status, 403);
        // a newer claim fences the first: here, the door knows; through another door, the
        // nodes say it
        let (status, c2) = claim(at).await;
        let e2 = c2["epoch"].as_u64().unwrap();
        assert_eq!((status, c2["next_seq"].as_u64()), (200, Some(5)), "{c2}");
        let (status, a) = append(at, epoch(e1), b"late").await;
        assert_eq!(
            (status, a["code"].as_str(), a["epoch"].as_u64()),
            (409, Some("fenced"), Some(e2)),
            "{a}"
        );
        let (other, other_at) = door_to(node_at, |_| {}).await;
        let (status, c3) = claim(other_at).await;
        let e3 = c3["epoch"].as_u64().unwrap();
        assert_eq!((status, c3["next_seq"].as_u64()), (200, Some(5)), "{c3}");
        let (status, a) = append(at, epoch(e2), b"late").await;
        assert_eq!(
            (status, a["code"].as_str(), a["epoch"].as_u64()),
            (409, Some("fenced"), Some(e3)),
            "{a}"
        );
        // and once refused, it stays fenced
        let (status, a) = append(at, epoch(e2), b"late").await;
        assert_eq!((status, a["code"].as_str()), (409, Some("fenced")), "{a}");
        // a door that does not hold the owner of an epoch reclaims, whatever the epoch: the
        // first door holds none of e3's, the second none of e1's
        let (status, a) = append(at, epoch(e3), b"elsewhere").await;
        assert_eq!((status, a["code"].as_str()), (409, Some("reclaim")), "{a}");
        drop((door, other));
        let (_door, at) = door_to(node_at, |_| {}).await;
        let (status, a) = append(at, epoch(e3), b"restarted").await;
        assert_eq!((status, a["code"].as_str()), (409, Some("reclaim")), "{a}");
        // the client claims again, and holds every event acknowledged
        let (status, c4) = claim(at).await;
        let e4 = c4["epoch"].as_u64().unwrap();
        assert_eq!((status, c4["next_seq"].as_u64()), (200, Some(5)), "{c4}");
        let (status, a) = append(at, epoch(e4), b"event").await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(5)), "{a}");
        // an encoded event whose arena starts before the claim's log: refused (its log
        // starts at the claim's next sequence number, 5, and this one goes back 7 from 6)
        let mut enc = icecore_wire::extents::Encoder::new(Default::default());
        enc.encode(0, b"reset").unwrap();
        let back: &'static [u8] = enc.encode(7, b"reset, and on").unwrap().leak();
        let (status, a) = append(at, epoch(e4) + &ct, back).await;
        assert_eq!(
            (status, a["code"].as_str()),
            (400, Some("bad_request")),
            "{a}"
        );
        // the most an owner's event holds (bytes that take the most JSON in its request), and
        // one byte more
        let most = most_owned("acme/s");
        assert_eq!(most, (16 << 20) / 4 - (1 << 18) - 44 - 6 - 7);
        let full: &'static [u8] = vec![255u8; most].leak();
        let (status, a) = append(at, epoch(e4), full).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(6)), "{a}");
        let over: &'static [u8] = vec![255u8; most + 1].leak();
        let (status, a) = append(at, epoch(e4), over).await;
        assert_eq!(
            (status, a["code"].as_str()),
            (413, Some("too_large")),
            "{a}"
        );
        // the bound is the event's as stored, decoded: an encoded one small on the wire that
        // decodes past it is refused too
        let mut big = icecore_wire::extents::Encoder::new(Default::default());
        let half = vec![7u8; most / 2 + 1];
        let first: &'static [u8] = big.encode(7, &half).unwrap().leak();
        let (status, a) = append(at, epoch(e4) + &ct, first).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(7)), "{a}");
        let full: &'static [u8] = big.encode(8, &vec![7u8; most]).unwrap().leak();
        let (status, a) = append(at, epoch(e4) + &ct, full).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(8)), "{a}");
        let twice: &'static [u8] = big.encode(9, &half.repeat(2)).unwrap().leak();
        assert!(twice.len() < most, "{} bytes on the wire", twice.len());
        let (status, a) = append(at, epoch(e4) + &ct, twice).await;
        assert_eq!(
            (status, a["code"].as_str()),
            (413, Some("too_large")),
            "{a}"
        );
        // deleted: its owner is told, and the name claimed again starts anew
        let (status, d) = ask(at, "DELETE", s, "acme", b"").await;
        assert_eq!(status, 200, "{d}");
        let (status, a) = append(at, epoch(e4), b"gone").await;
        assert_eq!((status, a["code"].as_str()), (404, Some("deleted")), "{a}");
        assert!(a["deleted_below"].as_u64().unwrap() > e4, "{a}");
        let (status, c5) = claim(at).await;
        assert_eq!((status, c5["next_seq"].as_u64()), (200, Some(0)), "{c5}");
        drop(node);
    }

    /// Why: a 200 to an owner's append means a reader that asks next reads it, on any
    /// connection (read-your-writes). A node gives a reader an owner's events only once the
    /// owner told it they are acknowledged (F1-1), which `Owner::append` does in the
    /// background: answered before that tell, a resumable stream's first read after its
    /// owner's first append found nothing (`clients/typescript/test/resumable-stream.test.js`,
    /// 'two readers'). An owner's control event is answered so too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_owned_append_answered_is_read_at_once_from_any_connection() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let s = "/v1/streams/acme/ryw";
        let (status, c) = ask(at, "POST", &format!("{s}/claim"), "acme", b"").await;
        assert_eq!(status, 200, "{c}");
        let owner = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        let events = format!("{s}/events");
        for i in 0..40 {
            let (status, a) = match i % 10 {
                9 => {
                    ask_with(
                        at,
                        "POST",
                        &format!("{s}/checkpoint"),
                        "acme",
                        &owner,
                        b"{}",
                    )
                    .await
                }
                _ => ask_with(at, "POST", &events, "acme", &owner, b"e").await,
            };
            assert_eq!(status, 200, "{a}");
            // two readers, each on a connection of its own, at once
            for reader in ["acme", "acme-reads"] {
                let (status, r) = ask(at, "GET", &events, reader, b"").await;
                assert_eq!(status, 200, "{r}");
                let n = r["events"].as_array().map(Vec::len);
                assert_eq!(n, Some(i + 1), "after append {i}: {r}");
            }
        }
        drop(node);
    }

    /// Why: who comes with a key is its tenancy's to say (`Admit::key`): a key it takes is its
    /// tenant's, under that tenant's prefix alone and metered to it, and a share link the key
    /// gave reads while the tenancy takes the key (`Admit::key_of`). The door this crate opens
    /// (`Http::open`) is the Community one: a token's rate refuses it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_s_tenant_and_its_links_are_its_tenancy_s_to_say() {
        let (_at, node, _dir) = door(|_| {}).await;
        let node_at = node.cfg.listen_tcp.unwrap();
        let secret = |h: &mut Http| h.share_secret = Some(SECRET.to_vec());
        let (_door, at, counted) = door_counted(node_at, secret).await;
        let key = "pk_kilo_k1_s3cret";
        counted.grant(key, "kilo/", Room::None);
        let events = "/v1/streams/kilo/s/events";
        assert_eq!(ask(at, "POST", events, key, b"hi").await.0, 200);
        assert_eq!(counted.used("kilo/", Use::AppendedEvents), 1);
        let theirs = "/v1/streams/acme/s/events";
        assert_eq!(ask(at, "POST", theirs, key, b"no").await.0, 403);
        let (status, given) = ask(at, "POST", "/v1/streams/kilo/s/share", key, b"").await;
        assert_eq!(status, 200, "{given}");
        let link = format!("{events}?share={}", given["share"].as_str().unwrap());
        let (status, page) = ask(at, "GET", &link, "", b"").await;
        assert_eq!(
            (status, page["events"][0]["text"].as_str()),
            (200, Some("hi"))
        );
        // the key narrowed to streams the link's is not one of: the link reads no more
        counted.grant(key, "kilo/other/", Room::None);
        assert_eq!(ask(at, "GET", &link, "", b"").await.0, 401);
        let cfg = |rate: Option<u64>| {
            serde_json::from_value(serde_json::json!({
                "nodes": ["tcp://127.0.0.1:1"], "node_token": "tok",
                "tokens": [{"token": "acme", "prefixes": ["acme/"], "append_bytes_per_s": rate}],
            }))
            .unwrap()
        };
        assert!(Http::open(&cfg(None)).is_ok());
        let e = Http::open(&cfg(Some(1000))).map(|_| ()).unwrap_err();
        assert!(format!("{e:#}").contains("Enterprise"), "{e:#}");
        drop(node);
    }

    /// Why: an encoded event is appended at the client's own (writer, epoch, seq), its batch
    /// encoded here again on each retry. zstd's bytes change between libzstd versions, so a
    /// retry through an upgraded gateway would be other bytes at the same identity: a
    /// conflict (409), not a duplicate. This door's batches stay lz4 (PCZ2), whose block is
    /// the same from every gateway; the SDKs, which resend their own bytes, write zstd.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_encoded_event_goes_in_an_lz4_batch_the_same_on_every_retry() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let mut enc = icecore_wire::extents::Encoder::new(Default::default());
        let encoded = enc.encode(0, &[b'x'; 300]).unwrap();
        let head = format!("content-type: {EXTENTS}\r\nidempotency-key: w:1:0\r\n");
        for _ in 0..2 {
            let path = "/v1/streams/acme/s/events";
            let (status, r) = ask_with(at, "POST", path, "acme", &head, &encoded).await;
            assert_eq!(status, 200, "{r}");
        }
        let client = Client::connect(&[format!("tcp://{node_at}")], "tok").unwrap();
        let mut tail = client.tail("acme/s", &Cursor::default()).await.unwrap();
        let b = tail.next().await.unwrap().unwrap();
        assert_eq!(&b.bytes[..4], icecore_wire::proto::BATCH_MAGIC_Z);
        drop(node);
    }

    /// Why: a tenant owns a session's stream to write it alone, and everyone else reads it.
    /// An owned stream holds one shape of event, the raw payload every owner stores (the
    /// SDKs' and this door's), so a read and a tail through the door give back each event as
    /// its owner appended it, plain or encoded on the wire, and an SDK owner that takes the
    /// stream over reads the same; the door reads a stream an SDK owner wrote as well.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_owned_stream_s_events_are_read_and_tailed_back_whoever_wrote_them() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let client = Client::connect(&[format!("tcp://{node_at}")], "tok").unwrap();
        let s = "/v1/streams/acme/owned";
        let (status, c) = ask(at, "POST", &format!("{s}/claim"), "acme", b"").await;
        assert_eq!(status, 200, "{c}");
        let owner = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        let ct = format!("content-type: {EXTENTS}\r\n");
        let post = |head: String, body: Vec<u8>| async move {
            ask_with(at, "POST", &format!("{s}/events"), "acme", &head, &body).await
        };
        // (a read gives an owner's events once its owner told the nodes they are
        // acknowledged, which it does after the append: `n` of them, within 10 s)
        let read = |stream: &'static str, n: usize| async move {
            let start = crate::clock::now();
            loop {
                let path = format!("/v1/streams/{stream}/events");
                let (status, r) = ask(at, "GET", &path, "acme", b"").await;
                assert_eq!(status, 200, "{r}");
                let events = r["events"].as_array().unwrap();
                let texts: Vec<_> = (events.iter())
                    .map(|e| e["text"].as_str().map(String::from))
                    .collect();
                if texts.len() >= n || crate::clock::elapsed(start) > Duration::from_secs(10) {
                    return texts;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let mut enc = icecore_wire::extents::Encoder::new(Default::default());
        let (encoded, on) = (
            enc.encode(2, b"third, encoded").unwrap(),
            enc.encode(3, b"third, encoded, and on").unwrap(),
        );
        for (head, body) in [
            (owner.clone(), b"first".to_vec()),
            (owner.clone(), b"second".to_vec()),
            (owner.clone() + &ct, encoded),
            (owner.clone() + &ct, on),
        ] {
            let (status, a) = post(head, body).await;
            assert_eq!(status, 200, "{a}");
        }
        let want = [
            "first",
            "second",
            "third, encoded",
            "third, encoded, and on",
        ];
        assert_eq!(
            read("acme/owned", 4).await,
            want.map(|t| Some(t.to_string()))
        );
        let (_s, got) = tail_of(at, "acme/owned", "and on", 1).await;
        let (first, second) = (
            got.find("\"first\"").unwrap(),
            got.find("\"second\"").unwrap(),
        );
        assert!(first < second, "{got}");
        // a plain event starts no arena of the client's: an encoded one whose arena starts at
        // it or before was encoded against what the door does not hold, and is refused
        let (status, a) = post(owner.clone(), b"fifth".to_vec()).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(4)), "{a}");
        let mut at_plain = icecore_wire::extents::Encoder::new(Default::default());
        at_plain.encode(4, b"fifth").unwrap();
        for back in [
            enc.encode(5, b"and on and on").unwrap(),
            at_plain.encode(5, b"fifth, and on").unwrap(),
        ] {
            let (status, a) = post(owner.clone() + &ct, back).await;
            assert_eq!(
                (status, a["code"].as_str()),
                (400, Some("bad_request")),
                "{a}"
            );
        }
        // one whose bytes do not decode to what its recipe says (damaged on its way) too
        let mut damaged = icecore_wire::extents::Encoder::new(Default::default())
            .encode(5, b"sixth")
            .unwrap();
        *damaged.last_mut().unwrap() ^= 1;
        let (status, a) = post(owner.clone() + &ct, damaged).await;
        assert_eq!(
            (status, a["code"].as_str()),
            (400, Some("bad_request")),
            "{a}"
        );
        assert!(
            a["error"]
                .as_str()
                .unwrap()
                .starts_with("not an encoded event"),
            "{a}"
        );
        // a newer claim's events go on from the first's, and a read from the start gives both
        let (status, c) = ask(at, "POST", &format!("{s}/claim"), "acme", b"").await;
        assert_eq!((status, c["next_seq"].as_u64()), (200, Some(5)), "{c}");
        let newer = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        let (status, a) = post(newer, b"sixth".to_vec()).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(5)), "{a}");
        let mut want = want.map(String::from).to_vec();
        want.extend(["fifth".into(), "sixth".into()]);
        assert_eq!(
            read("acme/owned", 6).await,
            want.iter().cloned().map(Some).collect::<Vec<_>>()
        );
        // an SDK owner that takes the stream over reads every event as its owner appended it
        let taken = client.own("acme/owned").await.unwrap();
        let got: Vec<_> = taken
            .read(0, 1 << 20)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, p)| p)
            .collect();
        assert_eq!(
            got,
            [
                "first",
                "second",
                "third, encoded",
                "third, encoded, and on",
                "fifth",
                "sixth"
            ]
            .map(bytes::Bytes::from)
        );
        // and the door reads, and tails, what an SDK owner wrote
        let mut sdk = client.own("acme/sdk").await.unwrap();
        sdk.append(&[(1, b"by the sdk"), (2, b"and again")])
            .await
            .unwrap();
        assert_eq!(
            read("acme/sdk", 2).await,
            ["by the sdk", "and again"].map(|t| Some(t.to_string()))
        );
        let (_s, got) = tail_of(at, "acme/sdk", "and again", 1).await;
        assert!(got.contains("by the sdk"), "{got}");
        drop(node);
    }

    /// Why: an agent's mailbox and reply streams are the Rust SDK's (`icecore_client::agent`):
    /// raw events, each message under its correlation id as its dedup id. A stream's mode is
    /// its name's (`raw_stream`): under `<tenant>/agents/` and `sessions/` the door writes it
    /// raw (a message under its percent-encoded id, stored once where the nodes keep dedup ids:
    /// the same id as a Rust producer's) and reads it as stored, what a Rust agent wrote
    /// included. Elsewhere no append makes a stream raw, and nothing is encoded there: no key
    /// can make a stream unreadable to its readers (found in review).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_agent_s_stream_is_raw_by_its_name_and_no_append_changes_a_stream_s_mode() {
        for (name, raw) in [
            ("acme/agents/a/inbox", true),
            ("acme/agents/sessions/s/in", true),
            ("acme/sessions/s/in", false),
            ("acme/agents/x", true),
            ("acme/agents", false),
            ("acme/agents/", false),
            ("acme/agentsx/a", false),
            ("acme/s", false),
            ("agents", false),
        ] {
            assert_eq!(raw_stream(name), raw, "{name}");
        }
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        node.dedup_window_ms = Some(60_000);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let client = Client::connect(&[format!("tcp://{node_at}")], "tok").unwrap();
        let inbox = "/v1/streams/acme/agents/a1/inbox";
        let post = |path: String, head: String, body: Vec<u8>| async move {
            ask_with(at, "POST", &path, "acme", &head, &body).await
        };
        let texts = |r: serde_json::Value| -> Vec<String> {
            r["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["text"].as_str().unwrap().to_string())
                .collect()
        };
        let message = b"[\"r-1\",\"acme/agents/c1/replies\"]\n{\"q\":1}".to_vec();
        for _ in 0..2 {
            let (status, a) = post(
                format!("{inbox}/events"),
                "icecore-dedup-id: r-1\r\n".into(),
                message.clone(),
            )
            .await;
            assert_eq!(status, 200, "{a}");
        }
        // an id of any characters, percent-encoded: its bytes are the dedup id, as a Rust
        // producer's message of that id
        for _ in 0..2 {
            let (status, a) = post(
                format!("{inbox}/events"),
                "icecore-dedup-id: r-%C3%A9%2F2\r\n".into(),
                b"[\"r-\xc3\xa9/2\",\"\"]\n".to_vec(),
            )
            .await;
            assert_eq!(status, 200, "{a}");
        }
        let mut p = client.producer("acme/agents/a1/inbox", "rust");
        let m = icecore_client::agent::Message {
            id: "r-é/2".into(),
            reply_to: String::new(),
            body: Default::default(),
        };
        p.message(&m);
        p.sync().await.unwrap();
        // (with no dedup id, an event there is raw too)
        let (status, _) = post(
            format!("{inbox}/events"),
            String::new(),
            b"[\"r-3\",\"\"]\n".to_vec(),
        )
        .await;
        assert_eq!(status, 200);
        let (status, r) = ask(at, "GET", &format!("{inbox}/events"), "acme", b"").await;
        assert_eq!(status, 200, "{r}");
        let want = [
            std::str::from_utf8(&message).unwrap(),
            "[\"r-é/2\",\"\"]\n",
            "[\"r-3\",\"\"]\n",
        ];
        assert_eq!(texts(r), want);
        // what a Rust agent sends, read and tailed as it is
        let mut p = client.producer("acme/agents/c1/replies", "agent-a1");
        let reply = icecore_client::agent::Message {
            id: "r-1".into(),
            reply_to: String::new(),
            body: "42".into(),
        };
        p.message(&reply);
        p.sync().await.unwrap();
        let (_, r) = ask(
            at,
            "GET",
            "/v1/streams/acme/agents/c1/replies/events",
            "acme",
            b"",
        )
        .await;
        assert_eq!(
            icecore_client::agent::Message::decode(texts(r)[0].as_bytes()).unwrap(),
            reply
        );
        // (wait for the id: a header's `date:` can hold "42")
        let (_s, got) = tail_of(at, "acme/agents/c1/replies", "r-1", 1).await;
        let data = &got[got.find("data:").expect(&got)..];
        assert!(data.contains("r-1") && data.contains("42"), "{got}");
        // elsewhere a dedup id is refused, and the stream's readers read on as before; and an
        // agent's stream takes nothing encoded, nor an owner's raw event
        let (status, _) = post(
            "/v1/streams/acme/s/events".into(),
            String::new(),
            b"plain".to_vec(),
        )
        .await;
        assert_eq!(status, 200);
        let (status, _) = post(
            "/v1/streams/acme/s/events".into(),
            "icecore-dedup-id: x\r\n".into(),
            b"[\"x\",\"\"]\n".to_vec(),
        )
        .await;
        assert_eq!(status, 400);
        let (status, r) = ask(at, "GET", "/v1/streams/acme/s/events", "acme", b"").await;
        assert_eq!((status, texts(r)), (200, vec!["plain".to_string()]));
        let mut enc = icecore_wire::extents::Encoder::new(Default::default());
        let encoded = enc.encode(0, b"x").unwrap();
        let head = format!("content-type: {EXTENTS}\r\nidempotency-key: w:1:0\r\n");
        let (status, _) = post(format!("{inbox}/events"), head, encoded).await;
        assert_eq!(status, 400);
        let (status, _) = post(
            format!("{inbox}/events"),
            "icecore-dedup-id: r-9\r\nicecore-owner-epoch: 1\r\n".into(),
            b"x".to_vec(),
        )
        .await;
        assert_eq!(status, 400);
        let (status, _) = post(
            format!("{inbox}/events"),
            "icecore-dedup-id: r-%zz\r\n".into(),
            b"x".to_vec(),
        )
        .await;
        assert_eq!(status, 400);
        drop(node);
    }

    /// Why: an agent stream holds raw events of at most what one raw record takes, none that
    /// begins as an encoded event's, and nothing an owner writes: so nothing in it looks like
    /// an encoded event. One an older gateway wrote encoded there
    /// (before `agents/` was raw) is refused to a reader, never given as garbled bytes (found
    /// in review).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_agent_s_stream_takes_raw_events_in_one_record_and_refuses_what_was_encoded_before()
    {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        node.segment_size = 16 << 20;
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let inbox = "/v1/streams/acme/agents/a1/inbox";
        let frame = |len: usize| [&b"[\"r\",\"\"]\n"[..], &vec![b'x'; len - 9]].concat();
        let (status, a) = ask(
            at,
            "POST",
            &format!("{inbox}/events"),
            "acme",
            &frame(RAW_EVENT),
        )
        .await;
        assert_eq!(status, 200, "{a}");
        // (refused by its head: the door answers before the body, and reads none of it)
        let mut c = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST {inbox}/events HTTP/1.1\r\nauthorization: Bearer acme\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            RAW_EVENT + 1
        );
        c.write_all(head.as_bytes()).await.unwrap();
        let mut got = vec![];
        c.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8_lossy(&got).to_string();
        let a: serde_json::Value =
            serde_json::from_str(got.split_once("\r\n\r\n").unwrap().1).unwrap();
        let status: u16 = got.split(' ').nth(1).unwrap().parse().unwrap();
        assert_eq!(
            (status, a["code"].as_str()),
            (413, Some("too_large")),
            "{a}"
        );
        // (raw bytes of any shape, a plain agent's JSON too; none that begins as an encoded event's)
        // (one byte; a tag with no codec's version after it; that version after no tag: raw)
        assert_eq!(RAW_EVENT, icecore_wire::proto::MAX_BATCH_BYTES - (64 << 10));
        // (`\x00\x02`: version 2's bytes, which no gateway ever wrote into a raw stream: raw)
        let cases: [(&[u8], u16); 5] = [
            (b"{\"from\":\"alice\"}", 200),
            (b"\x00", 200),
            (b"\x00\x02x", 200),
            (b"{\x01", 200),
            (b"\x00\x01encoded", 400),
        ];
        for (body, want) in cases {
            let (status, _) = ask(at, "POST", &format!("{inbox}/events"), "acme", body).await;
            assert_eq!(status, want);
        }
        // and read back as stored: a raw event that begins as version 2's wedges no reader
        // (found by review: a read refused the stream for good)
        let (status, r) = ask(at, "GET", &format!("{inbox}/events"), "acme", b"").await;
        assert_eq!(status, 200, "{r}");
        let (status, _) = ask(at, "POST", &format!("{inbox}/claim"), "acme", b"").await;
        assert_eq!(status, 400);
        // what an older gateway wrote encoded under agents/ (format version 1: a whole event's
        // tag, then the version): refused, never read as its bytes
        let client = Client::connect(&[format!("tcp://{node_at}")], "tok").unwrap();
        let mut p = client.producer("acme/agents/old/inbox", "http-older");
        p.send(1, &[], b"\x00\x01\x00recipe");
        p.sync().await.unwrap();
        let (status, r) = ask(
            at,
            "GET",
            "/v1/streams/acme/agents/old/inbox/events",
            "acme",
            b"",
        )
        .await;
        assert_eq!(status, 502, "{r}");
        assert!(r["error"].as_str().unwrap().contains("encoded"), "{r}");
        let (_s, got) = tail_of(at, "acme/agents/old/inbox", "event: error", 1).await;
        assert!(!got.contains("data: {\"cursor\""), "{got}");
        // exported, a raw stream's events are as stored (JSON, text, else base64), and an
        // encoded one ends the export with why, as a read does
        let out = "/v1/streams/acme/agents/x/out";
        for body in [&b"{\"q\":1}"[..], b"plain", b"\xff\x00"] {
            let (status, a) = ask(at, "POST", &format!("{out}/events"), "acme", body).await;
            assert_eq!(status, 200, "{a}");
        }
        let (status, rows) = ask_raw(at, &format!("{out}/export"), "acme").await;
        let rows: Vec<serde_json::Value> = (rows.lines())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(status, 200);
        assert_eq!(
            (rows.iter())
                .map(|r| [&r["payload"], &r["text"], &r["base64"]])
                .collect::<Vec<_>>(),
            [
                [
                    &serde_json::json!({"q": 1}),
                    &serde_json::Value::Null,
                    &serde_json::Value::Null
                ],
                [
                    &serde_json::Value::Null,
                    &"plain".into(),
                    &serde_json::Value::Null
                ],
                [
                    &serde_json::Value::Null,
                    &serde_json::Value::Null,
                    &"/wA=".into()
                ],
            ]
        );
        let (_, rows) = ask_raw(at, "/v1/streams/acme/agents/old/inbox/export", "acme").await;
        let [row] = &rows.lines().collect::<Vec<_>>()[..] else {
            panic!("{rows}")
        };
        assert!(
            row.starts_with("{\"error\"") && row.contains("encoded"),
            "{row}"
        );
        drop(node);
    }

    /// Why: an agent reads its mailbox from where it last committed, through a restart: its
    /// group's position on the stream, kept by the nodes. A client with no SDK reads and
    /// commits it, and it is the same group a Rust agent's `mailbox` reads from.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_group_s_position_is_committed_and_read_back_by_any_client() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let s = "/v1/streams/acme/agents/a1/inbox";
        for id in ["r-1", "r-2"] {
            let head = format!("icecore-dedup-id: {id}\r\n");
            let body = format!("[\"{id}\",\"acme/replies\"]\n");
            let (status, a) = ask_with(
                at,
                "POST",
                &format!("{s}/events"),
                "acme",
                &head,
                body.as_bytes(),
            )
            .await;
            assert_eq!(status, 200, "{a}");
        }
        let (status, c) = ask(at, "GET", &format!("{s}/cursor?group=a1"), "acme", b"").await;
        assert_eq!((status, c["cursor"].as_str()), (200, Some("")), "{c}");
        let (_, r) = ask(at, "GET", &format!("{s}/events?max_bytes=1"), "acme", b"").await;
        assert_eq!(r["events"].as_array().unwrap().len(), 1, "{r}");
        let after_one = r["cursor"].as_str().unwrap().to_string();
        let (status, c) = ask(
            at,
            "POST",
            &format!("{s}/cursor?group=a1"),
            "acme",
            after_one.as_bytes(),
        )
        .await;
        assert_eq!(status, 200, "{c}");
        let (status, c) = ask(at, "GET", &format!("{s}/cursor?group=a1"), "acme", b"").await;
        assert_eq!(
            (status, c["cursor"].as_str()),
            (200, Some(after_one.as_str())),
            "{c}"
        );
        // a Rust agent's mailbox of the same group reads on from there
        let client = Client::connect(&[format!("tcp://{node_at}")], "tok").unwrap();
        let mut mailbox = client.mailbox("acme", "a1").await.unwrap();
        let next = mailbox.poll(1 << 20).await.unwrap();
        let ids: Vec<_> = next
            .iter()
            .map(|e| {
                icecore_client::agent::Message::decode(&e.payload)
                    .unwrap()
                    .id
            })
            .collect();
        assert_eq!(ids, ["r-2"]);
        // not a position, or another tenant's stream: refused
        let (status, _) = ask(
            at,
            "POST",
            &format!("{s}/cursor?group=a1"),
            "acme",
            b"not a position",
        )
        .await;
        assert_eq!(status, 400);
        let (status, _) = ask(at, "GET", "/v1/streams/bolt/s/cursor?group=a1", "acme", b"").await;
        assert_eq!(status, 403);
        let (status, _) = ask(at, "GET", &format!("{s}/cursor"), "acme", b"").await;
        assert_eq!(status, 400);
        // a position that names a writer log the stream does not have, or a group no node
        // takes, is refused: nothing made up is kept on the nodes (found in review)
        let mut made_up = Cursor::new();
        let log = icecore_client::LogId {
            stream: "acme/agents/a1/inbox".into(),
            writer: "nobody".into(),
            epoch: 1,
        };
        made_up.insert(log, 1);
        let made_up = cursor_token(&made_up, "acme/agents/a1/inbox");
        let (status, c) = ask(
            at,
            "POST",
            &format!("{s}/cursor?group=a1"),
            "acme",
            made_up.as_bytes(),
        )
        .await;
        assert_eq!(status, 400, "{c}");
        let long = "g".repeat(MAX_NAME + 1);
        for group in ["a%001", long.as_str()] {
            let (status, _) =
                ask(at, "GET", &format!("{s}/cursor?group={group}"), "acme", b"").await;
            assert_eq!(status, 400, "{group}");
        }
        // (a body at the bound is read, and is not a position; one past it is not read)
        for (len, want) in [(MAX_CURSOR_BYTES, 400), (MAX_CURSOR_BYTES + 1, 413)] {
            let long = vec![b'a'; len];
            let (status, _) = ask(at, "POST", &format!("{s}/cursor?group=a1"), "acme", &long).await;
            assert_eq!(status, want, "{len}");
        }
        // with no node to ask: not known, said so
        let (_gone, gone_at) = door_to("127.0.0.1:1".parse().unwrap(), |_| {}).await;
        let (status, _) = ask(gone_at, "GET", &format!("{s}/cursor?group=a1"), "acme", b"").await;
        assert_eq!(status, 503);
        let (status, _) = ask(
            gone_at,
            "POST",
            &format!("{s}/cursor?group=a1"),
            "acme",
            after_one.as_bytes(),
        )
        .await;
        assert_eq!(status, 503);
        // (the stream's start, which names no log, goes to the nodes as it is)
        let (status, _) = ask(
            gone_at,
            "POST",
            &format!("{s}/cursor?group=a1"),
            "acme",
            b"",
        )
        .await;
        assert_eq!(status, 503);
        drop(node);
    }

    /// Why: an event the door's reader cannot decode (not an extents event: a plain
    /// producer's, or damaged) is refused to the client, as a read's error and a tail's last
    /// message. Passed over with the position moving on, the client would never know it was
    /// there (AGENTS.md: old data reads or is refused loudly, never silently truncated).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_event_the_door_cannot_decode_is_refused_not_passed_over() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let client = Client::connect(&[format!("tcp://{node_at}")], "tok").unwrap();
        let mut p = client.producer("acme/plain", "not-encoded");
        p.send(1, &[], b"not an extents event");
        p.sync().await.unwrap();
        let (status, r) = ask(at, "GET", "/v1/streams/acme/plain/events", "acme", b"").await;
        assert_eq!(status, 502, "{r}");
        let (_s, got) = tail_of(at, "acme/plain", "event: error", 1).await;
        assert!(!got.contains("data: {\"cursor\""), "{got}");
        drop(node);
    }

    /// Why: an append whose future is dropped mid-flight (a client gone, a timeout) may have
    /// reached some nodes. An owner that then appended other bytes at the same sequence
    /// number would put two logs at one epoch, which a later takeover can resolve against
    /// the acknowledged one (the model's `MC_owned_resume`). A cancelled append leaves the
    /// owner to take over again: its next append is refused, never acknowledged.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_cancelled_mid_flight_leaves_the_owner_to_take_over_again() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let client = Client::connect(&[format!("tcp://{node_at}")], "tok").unwrap();
        let mut owner = client.own("acme/c").await.unwrap();
        // (polled once and dropped: whether the node got it is not known to the owner)
        use futures::FutureExt;
        let cancelled = owner.append(&[(1, b"x")]).now_or_never();
        assert!(cancelled.is_none(), "the append did not wait on the node");
        let after = owner.append(&[(2, b"other bytes")]).await;
        assert!(
            after.is_err(),
            "{after:?}: acknowledged after a cancelled append"
        );
        drop(node);
    }

    /// Why: a request behind an append whose outcome is not known (one that failed, or whose
    /// client went away mid-flight) finds its owner unable to append. Its client must claim
    /// again, and is told so: 409 `reclaim`, not a 503 that says to try the same again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_behind_an_unknown_outcome_is_told_to_reclaim() {
        use futures::FutureExt;
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at) = door_to(node_at, |_| {}).await;
        let (status, c) = ask(at, "POST", "/v1/streams/acme/q/claim", "acme", b"").await;
        assert_eq!(status, 200, "{c}");
        let epoch = c["epoch"].as_u64().unwrap();
        // the append of a request whose client went away: polled once, and dropped
        let Found::Held(held) = door.owners.lock().get("acme/q", epoch) else {
            panic!("held")
        };
        let mut h = held.try_lock().unwrap();
        assert!(h.owner.append(&[(1, b"x")]).now_or_never().is_none());
        drop(h);
        let more = format!("icecore-owner-epoch: {epoch}\r\n");
        for _ in 0..2 {
            let (status, a) =
                ask_with(at, "POST", "/v1/streams/acme/q/events", "acme", &more, b"y").await;
            assert_eq!((status, a["code"].as_str()), (409, Some("reclaim")), "{a}");
        }
        drop(node);
    }

    /// Why: a claim costs every node of the stream a promise, an owner's log and a durable
    /// copy record. A tenant's claims count against its rate as its appends do (and its
    /// quotas, `Http::admit`): at a claim a second, the next claim at once is refused (429: it
    /// would wait longer than a request may).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_claims_count_against_its_rate() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let config = format!(
            r#"{{"nodes": ["tcp://{node_at}"], "node_token": "tok",
                "tokens": [{{"token": "slow", "prefixes": ["slow/"], "append_bytes_per_s": {}}}]}}"#,
            CLAIM_BYTES
        );
        let http = open(&serde_json::from_str(&config).unwrap()).unwrap();
        let at = http
            .spawn_listener("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let mut said = vec![];
        for i in 0..8 {
            let path = format!("/v1/streams/slow/s{i}/claim");
            said.push(ask(at, "POST", &path, "slow", b"").await.0);
        }
        assert_eq!(said[0], 200, "{said:?}");
        assert!(said.contains(&429), "{said:?}");
        drop(node);
    }

    /// Why: a commit is a record on every node of the stream: a key's commits count against
    /// its tenant's rate as its claims do, so no key keeps the nodes busy with them (found in
    /// review).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_commits_count_against_its_rate() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let config = format!(
            r#"{{"nodes": ["tcp://{node_at}"], "node_token": "tok",
                "tokens": [{{"token": "slow", "prefixes": ["slow/"], "append_bytes_per_s": {CLAIM_BYTES}}}]}}"#
        );
        let http = open(&serde_json::from_str(&config).unwrap()).unwrap();
        let at = http
            .spawn_listener("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let mut said = vec![];
        for i in 0..8 {
            let path = format!("/v1/streams/slow/agents/a/inbox/cursor?group=g{i}");
            said.push(ask(at, "POST", &path, "slow", b"").await.0);
        }
        assert_eq!(said[0], 200, "{said:?}");
        assert!(said.contains(&429), "{said:?}");
        drop(node);
    }

    /// Why: a seek (`from_time`) may read a stream's index past its time on a node, under
    /// the node's lock, and a share link is public. Each seek counts against its tenant's rate
    /// (at a seek a second, the next at once is refused, 429) and its reads, a fixed price,
    /// while a read from a cursor is neither; a tail that seeks takes its place first; and a
    /// tail's from_time is checked though Last-Event-ID wins over it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_seek_counts_against_its_tenant_s_rate_and_reads() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let config = format!(
            r#"{{"nodes": ["tcp://{node_at}"], "node_token": "tok",
                "tokens": [{{"token": "slow", "prefixes": ["slow/"], "append_bytes_per_s": {}}}]}}"#,
            SEEK_BYTES
        );
        let (mut http, counted) = open_counted(&serde_json::from_str(&config).unwrap()).unwrap();
        Arc::get_mut(&mut http).unwrap().tails = Arc::new(Semaphore::new(0));
        let at = http
            .spawn_listener("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let read_bytes = || counted.used("slow/", Use::ReadBytes);
        // reads from a cursor: no charge
        for _ in 0..4 {
            assert_eq!(
                ask(at, "GET", "/v1/streams/slow/s/events", "slow", b"")
                    .await
                    .0,
                200
            );
        }
        assert_eq!(read_bytes(), 0);
        let mut said = vec![];
        for _ in 0..8 {
            said.push(
                ask(
                    at,
                    "GET",
                    "/v1/streams/slow/s/events?from_time=0",
                    "slow",
                    b"",
                )
                .await
                .0,
            );
        }
        assert_eq!(said[0], 200, "{said:?}");
        assert!(said.contains(&429), "{said:?}");
        assert!(read_bytes() >= SEEK_BYTES, "{}", read_bytes());
        // a tail with no place free is refused before it seeks: nothing more is charged
        let charged = read_bytes();
        let tail = "/v1/streams/slow/s/tail?from_time=0";
        let (status, why) = ask(at, "GET", tail, "slow", b"").await;
        assert_eq!(status, 503, "{why}");
        assert_eq!(read_bytes(), charged);
        // what is not a time is refused on a tail, Last-Event-ID or not
        for head in ["", "last-event-id: x\r\n"] {
            let (status, why) = ask_with(
                at,
                "GET",
                "/v1/streams/slow/s/tail?from_time=soon",
                "slow",
                head,
                b"",
            )
            .await;
            assert_eq!(status, 400, "{head:?}: {why}");
        }
        drop(node);
    }

    /// Why: a list names its prefix unless its tenant has one alone (400 `which prefix`),
    /// and a list no node answers is 503, as the route answers (`Http::list_as`).
    #[tokio::test]
    async fn a_list_asks_which_prefix_of_a_tenant_of_several_and_no_node_is_unavailable() {
        let (door, _) = door_to("127.0.0.1:1".parse().unwrap(), |_| {}).await;
        let cfg = r#"{"token": "t", "prefixes": ["acme/", "bolt/"]}"#;
        let two = Tenant {
            cfg: serde_json::from_str(cfg).unwrap(),
            held: Counted::new().quota(Room::None),
            key: None,
            expires_s: None,
            tails: Arc::new(Semaphore::new(1)),
        };
        let Err(Refusal(status, body)) = door.list_as(&two, None, "", 10).await else {
            panic!("a list of no prefix answered for a tenant of two")
        };
        assert_eq!(
            (status, body["error"].as_str()),
            (StatusCode::BAD_REQUEST, Some("which prefix"))
        );
        let Err(Refusal(status, _)) = door.list_as(&two, Some("bolt/".into()), "", 10).await else {
            panic!("a list answered with no node")
        };
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    /// Why: a claim stores a copy record of a stream on every node of it. A tenant at its
    /// quota of streams claims no new one, and one at its quota of bytes claims nothing
    /// (507, as its appends are refused), and both the claim and the append ask the same
    /// rule (`Http::admit`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_at_its_quota_claims_no_more() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, _, counted) = door_counted(node_at, |_| {}).await;
        let tenant = |quota| Tenant {
            cfg: door.tenants[0].cfg.clone(),
            held: counted.quota(quota),
            key: None,
            expires_s: None,
            tails: Arc::new(Semaphore::new(1)),
        };
        let one = tenant(Room::Streams(1));
        assert!(door.claim_as(&one, "acme/a").await.is_ok());
        let Err(Refusal(status, body)) = door.claim_as(&one, "acme/b").await else {
            panic!("a second stream claimed past a quota of one")
        };
        assert_eq!(
            (status, body["code"].as_str()),
            (StatusCode::INSUFFICIENT_STORAGE, Some("quota")),
            "{body}"
        );
        // (the stream it holds it may claim again)
        assert!(door.claim_as(&one, "acme/a").await.is_ok());
        let full = tenant(Room::Full);
        let Err(Refusal(status, body)) = door.claim_as(&full, "acme/c").await else {
            panic!("claimed at a quota of bytes")
        };
        assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{body}");
        drop(node);
    }

    /// Why: an agent that claims its session again (a restart, a replica) must read what the
    /// session recorded before it takes a step, to return a result recorded instead of
    /// running the step twice. The plain read skips an owner's events (they are not in the
    /// codec's form), so an owner reads through the owner this door holds for its claim: the
    /// owner's log, earlier claims' events included, each at its sequence number, up to what
    /// is acknowledged, a page at a time; refused as an append is (`fenced`, `reclaim`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_checkpoint_and_a_handoff_reach_the_next_claim() {
        // Why: the owner routes' control events (F1-4): a claim resumes from the stream's
        // checkpoint and is told its last word if a handoff, and a handoff fences no one (the
        // next claim is not its `to`'s); a control event is an owner's append, with its
        // epoch's fence and its expected number, and a body that says what it is.
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        // (segments that take the largest owner's event: a node takes no batch past its own)
        node.segment_size = 16 << 20;
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let s = "/v1/streams/acme/ck";
        let epoch = |c: &serde_json::Value| format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        let (_, c1) = ask(at, "POST", &format!("{s}/claim"), "acme", b"").await;
        assert_eq!(
            (&c1["checkpoint"], &c1["last_handoff"]),
            (&serde_json::Value::Null, &serde_json::Value::Null),
            "{c1}"
        );
        let post = |path: &'static str, head: String, body: &'static [u8]| async move {
            ask_with(at, "POST", &format!("{s}/{path}"), "acme", &head, body).await
        };
        let (status, a) = post("events", epoch(&c1), b"one").await;
        assert_eq!(status, 200, "{a}");
        let (status, a) = post("checkpoint", epoch(&c1), br#"{"step":1}"#).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(1)), "{a}");
        let expect = format!("{}icecore-expect-seq: 5\r\n", epoch(&c1));
        let (status, a) = post("checkpoint", expect, b"{}").await;
        assert_eq!(
            (status, a["code"].as_str()),
            (409, Some("seq_mismatch")),
            "{a}"
        );
        for (path, head, body) in [
            ("checkpoint", String::new(), &b"{}"[..]),
            ("checkpoint", epoch(&c1), b"not json"),
            ("handoff", epoch(&c1), br#"{"note":"to no one"}"#),
        ] {
            let (status, a) = post(path, head, body).await;
            assert_eq!(status, 400, "{path}: {a}");
        }
        // (an event past what an owner's frame holds, as an append of one is refused)
        // (said before any of the body is read: headers alone, and the answer)
        let path = format!("{s}/checkpoint");
        let mut conn = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST {path} HTTP/1.1\r\nauthorization: Bearer acme\r\nconnection: close\r\n{}content-length: {}\r\n\r\n",
            epoch(&c1),
            most_owned("acme/ck") + 1
        );
        conn.write_all(head.as_bytes()).await.unwrap();
        let mut got = vec![];
        conn.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8(got).unwrap();
        assert!(got.starts_with("HTTP/1.1 413"), "{got}");
        // (a body within it whose event, with its type, is past it: refused once encoded)
        let edge = serde_json::to_vec(&"x".repeat(most_owned("acme/ck") - 2)).unwrap();
        let (status, a) = ask_with(at, "POST", &path, "acme", &epoch(&c1), &edge).await;
        assert_eq!(status, 413, "{a}");
        let (status, a) = post("handoff", epoch(&c1), br#"{"to":"agent-b","note":"yours"}"#).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(2)), "{a}");
        // anyone claims after a handoff, and is told it and the checkpoint
        let (status, c2) = ask(at, "POST", &format!("{s}/claim"), "acme", b"").await;
        assert_eq!(status, 200, "{c2}");
        let want = serde_json::json!({ "seq": 1, "state": { "step": 1 } });
        assert_eq!(c2["checkpoint"], want, "{c2}");
        let want =
            serde_json::json!({ "seq": 2, "from": c1["epoch"], "to": "agent-b", "note": "yours" });
        assert_eq!(c2["last_handoff"], want, "{c2}");
        let (status, a) = post("handoff", epoch(&c1), br#"{"to":"c"}"#).await;
        assert_eq!((status, a["code"].as_str()), (409, Some("fenced")), "{a}");
        // a checkpoint written since is the next claim's; the handoff is no longer the last word
        let (status, a) = post("checkpoint", epoch(&c2), br#"[2]"#).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(3)), "{a}");
        let (_, c3) = ask(at, "POST", &format!("{s}/claim"), "acme", b"").await;
        let want = serde_json::json!({ "seq": 3, "state": [2] });
        assert_eq!(
            (&c3["checkpoint"], &c3["last_handoff"]),
            (&want, &serde_json::Value::Null),
            "{c3}"
        );
        // a checkpoint of exactly the most an owner's event holds is taken
        let empty = ControlEvent::Checkpoint { state: "".into() }.encode().len();
        let most = serde_json::to_vec(&"x".repeat(most_owned("acme/ck") - empty)).unwrap();
        let path = format!("{s}/checkpoint");
        let (status, a) = ask_with(at, "POST", &path, "acme", &epoch(&c3), &most).await;
        // (a node whose disk stalls past the door's deadline, 1.5 s and 4 MB/s of the request,
        // leaves the outcome unknown: 503, and the owner appends no more. As a client must, a
        // new claim says whether it was stored, and the checkpoint goes again if not: an earlier change's
        // CI, run 47228621667, its 4 MB here)
        if unanswered(&(status, a.clone())) {
            let claim = format!("{s}/claim");
            let (status, c4) = ask_until_answered(at, "POST", &claim, b"").await;
            assert_eq!(status, 200, "{c4}");
            if c4["checkpoint"]["seq"] != 4 {
                let (status, a) = ask_with(at, "POST", &path, "acme", &epoch(&c4), &most).await;
                assert_eq!((status, a["seq"].as_u64()), (200, Some(4)), "{a}");
            }
            return;
        }
        assert_eq!((status, a["seq"].as_u64()), (200, Some(4)), "{a}");
    }

    #[tokio::test]
    async fn an_owner_reads_its_claim_s_log() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at, counted) = door_counted(node_at, |_| {}).await;
        let s = "/v1/streams/acme/j";
        let epoch = |c: &serde_json::Value| format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        let (_, c1) = ask(at, "POST", &format!("{s}/claim"), "acme", b"").await;
        for body in [b"one".as_slice(), b"two", &[0xff, 0]] {
            let (status, a) = ask_with(
                at,
                "POST",
                &format!("{s}/events"),
                "acme",
                &epoch(&c1),
                body,
            )
            .await;
            assert_eq!(status, 200, "{a}");
        }
        let read = |at, e: String, q: &'static str| async move {
            ask_with(at, "GET", &format!("{s}/events{q}"), "acme", &e, b"").await
        };
        let (status, r) = read(at, epoch(&c1), "").await;
        assert_eq!(status, 200, "{r}");
        assert_eq!(r["next_seq"].as_u64(), Some(3), "{r}");
        let seqs: Vec<_> = r["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["seq"].as_u64().unwrap())
            .collect();
        assert_eq!(seqs, [0, 1, 2], "{r}");
        assert_eq!(r["events"][1]["text"].as_str(), Some("two"), "{r}");
        assert_eq!(r["events"][2]["base64"].as_str(), Some("/wA="), "{r}");
        // (metered as the tenant's read: the events' bytes)
        assert_eq!(counted.used("acme/", Use::ReadBytes), 8);
        let (_, r) = read(at, epoch(&c1), "?from=1").await;
        assert_eq!(r["events"][0]["seq"].as_u64(), Some(1), "{r}");
        let (status, r) = read(at, epoch(&c1), "?from=x").await;
        assert_eq!(status, 400, "{r}");
        // an owner's read holds its owner and names its claim: the owner's, not a reader's
        let path = format!("{s}/events");
        let (status, r) = ask_with(at, "GET", &path, "acme-reads", &epoch(&c1), b"").await;
        assert_eq!(
            (status, r["code"].as_str()),
            (403, Some("forbidden")),
            "{r}"
        );
        // a newer claim reads the earlier claim's events; the earlier one is fenced
        let (_, c2) = ask(at, "POST", &format!("{s}/claim"), "acme", b"").await;
        let (_, r) = read(at, epoch(&c2), "?from=2").await;
        assert_eq!(
            (r["events"][0]["seq"].as_u64(), r["next_seq"].as_u64()),
            (Some(2), Some(3)),
            "{r}"
        );
        let (status, r) = read(at, epoch(&c1), "").await;
        assert_eq!((status, r["code"].as_str()), (409, Some("fenced")), "{r}");
        // a deleted stream: 404 `deleted`, as an append is told (not a 503 to try again)
        let (status, d) = ask(at, "DELETE", s, "acme", b"").await;
        assert_eq!(status, 200, "{d}");
        let (status, r) = read(at, epoch(&c2), "").await;
        assert_eq!((status, r["code"].as_str()), (404, Some("deleted")), "{r}");
        assert_eq!(r["deleted_below"], d["deleted_below"], "{r}");
        // a door that does not hold the claim's owner
        drop(door);
        let (_door, at) = door_to(node_at, |_| {}).await;
        let (status, r) = read(at, epoch(&c2), "").await;
        assert_eq!((status, r["code"].as_str()), (409, Some("reclaim")), "{r}");
        // the nodes not answering: 503, the outcome of a read being nothing to lose
        let (_, c3) = ask(at, "POST", &format!("{s}/claim"), "acme", b"").await;
        let events = format!("{s}/events");
        let (status, a) = ask_with(at, "POST", &events, "acme", &epoch(&c3), b"one").await;
        assert_eq!(status, 200, "{a}");
        node.shutdown().await;
        let (status, r) = read(at, epoch(&c3), "").await;
        assert_eq!(
            (status, r["code"].as_str()),
            (503, Some("unavailable")),
            "{r}"
        );
    }

    /// Why: the door's other routes (the proxy, MCP, OTLP, fork, digest, Durable Streams)
    /// append and read on a tenant's behalf (`append_as`, `read_as`, `wait_past`), and each
    /// is a way round the append route's rules if it keeps them apart. They must keep them
    /// all: the tenant's scope, the size of an event, its quotas, its rate and the room for
    /// requests refuse as the route does, nothing refused is stored, and what is stored and
    /// read is metered to the tenant. A reader waits past a position until the stream has
    /// more, or for as long as it said.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_appends_and_reads_on_its_behalf_keep_the_door_s_rules() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, http, counted) = door_counted(node_at, |h| {
            (h.admitted, h.body_timeout) = (Meter::new(1 << 20), Duration::from_millis(50));
        })
        .await;
        let tenant = |i: usize, quota| Tenant {
            cfg: door.tenants[i].cfg.clone(),
            held: counted.quota(quota),
            key: None,
            expires_s: None,
            tails: Arc::new(Semaphore::new(1)),
        };
        fn refused<T>(r: Result<T, Refusal>) -> (u16, String) {
            match r {
                Err(Refusal(status, body)) => {
                    (status.as_u16(), body["code"].as_str().unwrap().into())
                }
                Ok(_) => (200, String::new()),
            }
        }
        let acme = tenant(0, Room::None);
        let at = door
            .append_as(&acme, "acme/s", Bytes::from_static(b"one"))
            .await;
        let at = at.unwrap();
        assert_eq!(
            (at["seq"].as_u64(), at["writer"].as_str()),
            (Some(0), Some(&*door.writer))
        );
        let counts = |t: &Tenant| {
            [
                Use::AppendedEvents,
                Use::AppendedBytes,
                Use::AppendedWireBytes,
                Use::ReadBytes,
            ]
            .map(|what| counted.used_by(&t.held, what))
        };
        assert_eq!(counts(&acme), [1, 3, 3, 0]);
        let one = |n: usize| Bytes::from(vec![7u8; n]);
        // out of scope, read only, too large, at a quota: refused, nothing stored or metered
        let reads = tenant(1, Room::None);
        let full = tenant(0, Room::Full);
        for (t, stream, body, want) in [
            (&acme, "bolt/s", one(1), (403, "forbidden")),
            (&reads, "acme/s", one(1), (403, "forbidden")),
            (&acme, "acme/s", one(MAX_EVENT + 1), (413, "too_large")),
            (&full, "acme/s", one(1), (507, "quota")),
        ] {
            let got = refused(door.append_as(t, stream, body).await);
            assert_eq!((got.0, &*got.1), want, "{stream}");
        }
        // no room among the requests in flight: told to come back
        let held = door.admitted.admit(1 << 20).await;
        let got = refused(door.append_as(&acme, "acme/s", one(1)).await);
        assert_eq!((got.0, &*got.1), (503, "unavailable"));
        drop(held);
        assert_eq!(counts(&acme), [1, 3, 3, 0]);
        assert_eq!(counts(&reads)[..3], [0; 3]);
        // read back from the start; then nothing past the position it gave
        let (events, cursor) = door
            .read_as(&reads, "acme/s", "", READ_BYTES)
            .await
            .unwrap();
        assert_eq!(
            events.iter().map(|e| &e.payload[..]).collect::<Vec<_>>(),
            [b"one"]
        );
        assert_eq!(counts(&reads)[3], 3);
        // stamped with the time it was stored, in microseconds
        let (stamped, now_us) = (events[0].event_time_us, icecore_client::now_ms() * 1000);
        assert!(
            stamped <= now_us && now_us - stamped < 60_000_000,
            "{stamped} at {now_us}"
        );
        let (none, same) = door.read_as(&reads, "acme/s", &cursor, 1).await.unwrap();
        assert_eq!((none.len(), &same), (0, &cursor));
        for (stream, from, want) in [
            ("bolt/s", "", (403, "forbidden")),
            ("acme/s", "junk!", (400, "bad_request")),
        ] {
            let got = refused(door.read_as(&reads, stream, from, READ_BYTES).await);
            assert_eq!((got.0, &*got.1), want, "{stream} {from}");
        }
        // a wait past the end: for as long as it said, or until the next append
        let past = parse_cursor(&cursor, "acme/s").unwrap();
        let quiet = door
            .wait_past("acme/s", &past, Duration::from_millis(100))
            .await;
        assert_eq!(quiet, Waited::Nothing);
        let waiting = {
            let (door, past) = (door.clone(), past.clone());
            tokio::spawn(async move {
                door.wait_past("acme/s", &past, Duration::from_secs(20))
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        door.append_as(&acme, "acme/s", one(2)).await.unwrap();
        assert_eq!(waiting.await.unwrap(), Waited::More);
        // with no node to give a feed: said so, apart from a quiet stream (a tail ends with
        // its read's error, not a keep-alive)
        let config = r#"{"nodes": ["tcp://127.0.0.1:1"], "node_token": "tok",
            "append_deadline_ms": 200, "tokens": [{"token": "acme", "prefixes": ["acme/"]}]}"#;
        let gone = open_unsaid(&serde_json::from_str(config).unwrap());
        let none = gone
            .wait_past("acme/s", &past, Duration::from_secs(30))
            .await;
        assert_eq!(none, Waited::NoNode);
        // a stream deleted under its writer takes nothing of it: the event goes once more,
        // by a new writer
        door.client.delete("acme/s").await.unwrap();
        let again = door.append_as(&acme, "acme/s", one(4)).await.unwrap();
        assert_ne!(again["writer"], serde_json::Value::Null);
        let (events, _) = door
            .read_as(&reads, "acme/s", "", READ_BYTES)
            .await
            .unwrap();
        assert_eq!(
            events.iter().map(|e| e.payload.len()).collect::<Vec<_>>(),
            [4]
        );
        // with no node to store or read from: 503 (the outcome is not known), 502
        let got = refused(gone.append_as(&gone.tenants[0], "acme/s", one(1)).await);
        assert_eq!((got.0, &*got.1), (503, "unavailable"));
        let got = refused(
            gone.read_as(&gone.tenants[0], "acme/s", "", READ_BYTES)
                .await,
        );
        assert_eq!((got.0, &*got.1), (502, "bad_gateway"));
        // a key, and no node to say whether it is taken: 503, as at the door (not 401: the
        // key may be good)
        let got = refused(
            gone.read_as(&revoked(&gone, 0), "acme/s", "", READ_BYTES)
                .await,
        );
        assert_eq!((got.0, &*got.1), (503, "unavailable"));
        // the list route keeps the tenant's scope
        assert_eq!(
            ask(http, "GET", "/v1/streams?prefix=bolt/", "acme", b"")
                .await
                .0,
            403
        );
        // a rate: an append that would wait longer than a request may is refused
        let config = format!(
            r#"{{"nodes": ["tcp://{node_at}"], "node_token": "tok",
                "tokens": [{{"token": "slow", "prefixes": ["slow/"], "append_bytes_per_s": 1}}]}}"#
        );
        let slow = open(&serde_json::from_str(&config).unwrap()).unwrap();
        let mut said = vec![];
        for _ in 0..4 {
            let r = slow
                .append_as(&slow.tenants[0], "slow/s", one(1 << 10))
                .await;
            said.push(refused(r).0);
        }
        assert!(said.contains(&429), "{said:?}");
        drop(node);
    }

    /// Why: a tail is how a page follows a session live. It must send the events already
    /// stored as one message whose id is the position after them, then each new event as it
    /// is stored, as the next message.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tail_sends_what_is_stored_and_then_each_new_event() {
        let (at, _node, _dir) = door(|d| d.keep_alive = Duration::from_secs(30)).await;
        let events = "/v1/streams/acme/quiet/events";
        assert_eq!(ask(at, "POST", events, "acme", b"first").await.0, 200);
        let (mut s, mut got) = tail(at, "data:", 1).await;
        assert!(
            got.contains("\"text\":\"first\"") && got.contains("id: "),
            "{got}"
        );
        assert_eq!(ask(at, "POST", events, "acme", b"second").await.0, 200);
        let mut buf = [0u8; 1024];
        while got.matches("data:").count() < 2 {
            let read = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf));
            let n = read
                .await
                .unwrap_or_else(|_| panic!("no second event in {got:?}"));
            got.push_str(std::str::from_utf8(&buf[..n.unwrap()]).unwrap());
        }
        let second = got.rsplit("data:").next().unwrap();
        assert!(
            second.contains("\"text\":\"second\"") && !second.contains("first"),
            "{got}"
        );
    }

    /// One request and its whole answer as text (head and body), with more of the head.
    async fn raw(at: SocketAddr, method: &str, path: &str, more: &str) -> String {
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nconnection: close\r\n{more}content-length: 0\r\n\r\n"
        );
        s.write_all(head.as_bytes()).await.unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        String::from_utf8(got).unwrap()
    }

    const SECRET: [u8; 32] = [7; 32];

    /// Why: a share link is a read of one stream by anyone who holds it, with no token. It
    /// must read and tail exactly its stream (not one its name is a prefix of), metered to
    /// the tenant that gave it; refuse every other request, a link changed, expired or
    /// signed under another secret, and a door with no secret; and live no longer than a
    /// week. Only a tenant that reads a stream shares it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_share_link_reads_and_tails_its_stream_alone() {
        let (_, node, _dir) = door(|_| {}).await;
        let node_at = node.cfg.listen_tcp.unwrap();
        let (_door, at, counted) =
            door_counted(node_at, |h| h.share_secret = Some(SECRET.to_vec())).await;
        for (stream, body) in [("acme/s1", "one"), ("acme/s10", "ten")] {
            let path = format!("/v1/streams/{stream}/events");
            assert_eq!(ask(at, "POST", &path, "acme", body.as_bytes()).await.0, 200);
        }
        let (status, given) = ask(
            at,
            "POST",
            "/v1/streams/acme/s1/share?ttl_s=60",
            "acme",
            b"",
        )
        .await;
        assert_eq!(status, 200, "{given}");
        let now_s = icecore_client::now_ms() / 1000;
        let expires = given["expires_s"].as_u64().unwrap();
        assert!((now_s + 59..=now_s + 61).contains(&expires), "{given}");
        let share = given["share"].as_str().unwrap().to_string();
        // a week at most, a second at least, and only of a stream the tenant reads
        for (path, token, want) in [
            ("/v1/streams/acme/s1/share?ttl_s=604800", "acme-reads", 200),
            ("/v1/streams/acme/s1/share", "acme", 200),
            ("/v1/streams/acme/s1/share?ttl_s=604801", "acme", 400),
            ("/v1/streams/acme/s1/share?ttl_s=0", "acme", 400),
            ("/v1/streams/acme/s1/share?ttl_s=soon", "acme", 400),
            ("/v1/streams/acme/s1/share", "bolt", 403),
        ] {
            assert_eq!(
                ask(at, "POST", path, token, b"").await.0,
                want,
                "{path} {token}"
            );
        }
        // read with no token, metered to the tenant that gave it
        let read_bytes = || counted.used("acme/", Use::ReadBytes);
        let before = read_bytes();
        let (status, page) = ask(
            at,
            "GET",
            &format!("/v1/streams/acme/s1/events?share={share}"),
            "",
            b"",
        )
        .await;
        assert_eq!(
            (status, page["events"][0]["text"].as_str()),
            (200, Some("one")),
            "{page}"
        );
        assert_eq!(read_bytes(), before + 3);
        // (what a link reads is kept by no cache; a door with no origins varies by none)
        let got = raw(
            at,
            "GET",
            &format!("/v1/streams/acme/s1/events?share={share}"),
            "",
        )
        .await;
        assert!(
            got.contains("cache-control: no-store") && !got.contains("vary"),
            "{got}"
        );
        // and tailed
        let mut s = TcpStream::connect(at).await.unwrap();
        let ask_tail = format!("GET /v1/streams/acme/s1/tail?share={share} HTTP/1.1\r\n\r\n");
        s.write_all(ask_tail.as_bytes()).await.unwrap();
        let (mut got, mut buf) = (String::new(), [0u8; 1024]);
        while !got.contains("data:") {
            let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf)).await;
            got.push_str(std::str::from_utf8(&buf[..n.unwrap().unwrap()]).unwrap());
        }
        assert!(
            got.starts_with("HTTP/1.1 200") && got.contains("\"text\":\"one\""),
            "{got}"
        );
        // and digested, kept by no cache
        let got = raw(
            at,
            "GET",
            &format!("/v1/streams/acme/s1/digest?share={share}"),
            "",
        )
        .await;
        assert!(
            got.starts_with("HTTP/1.1 200") && got.contains("cache-control: no-store"),
            "{got}"
        );
        assert!(
            got.contains("\"digest\"") && got.contains("\"events\":1"),
            "{got}"
        );
        // the same link in a header (`Icecore-Share`), where a client can set one: out of the
        // URLs that logs and referrers keep (P1; failed first: 401), and still its stream alone
        let in_head = format!("icecore-share: {share}\r\n");
        let got = raw(at, "GET", "/v1/streams/acme/s1/events", &in_head).await;
        assert!(
            got.starts_with("HTTP/1.1 200")
                && got.contains("cache-control: no-store")
                && got.contains("\"text\":\"one\""),
            "{got}"
        );
        let got = raw(at, "GET", "/v1/streams/acme/s10/events", &in_head).await;
        assert!(!got.starts_with("HTTP/1.1 200"), "{got}");
        // nothing else: another stream, one its name is a prefix of, any write, a list
        let with = |path: &str| {
            format!(
                "{path}{}share={share}",
                if path.contains('?') { '&' } else { '?' }
            )
        };
        for (method, path) in [
            ("GET", "/v1/streams/acme/s10/events"),
            ("GET", "/v1/streams/acme/s2/tail"),
            ("GET", "/v1/streams/acme/s10/digest"),
            ("POST", "/v1/streams/acme/s1/events"),
            ("DELETE", "/v1/streams/acme/s1"),
            ("POST", "/v1/streams/acme/s1/claim"),
            ("POST", "/v1/streams/acme/s1/share"),
            ("GET", "/v1/streams?prefix=acme/s1"),
            ("GET", "/v1/usage"),
            ("POST", "/v1/traces"),
            ("POST", "/v1/logs"),
        ] {
            let (status, said) = ask(at, method, &with(path), "", b"x").await;
            assert_eq!(
                (status, said["code"].as_str()),
                (403, Some("forbidden")),
                "{method} {path}: {said}"
            );
        }
        // changed, expired, or under another secret: no share of this door's
        let claims = |e| crate::share::Claims {
            t: "acme/".into(),
            s: "acme/s1".into(),
            e,
            k: None,
        };
        let mut changed = share.clone().into_bytes();
        changed[3] ^= 1;
        for bad in [
            String::from_utf8(changed).unwrap(),
            crate::share::sign(&SECRET, &claims(now_s - 1)),
            crate::share::sign(&[8; 32], &claims(now_s + 60)),
            "junk".into(),
        ] {
            let (status, said) = ask(
                at,
                "GET",
                &format!("/v1/streams/acme/s1/events?share={bad}"),
                "",
                b"",
            )
            .await;
            assert_eq!(
                (status, said["code"].as_str()),
                (401, Some("unauthorized")),
                "{bad}: {said}"
            );
        }
        // a link a key gave reads while the nodes take the key: these nodes keep no control
        // plane and take none (401), and a key it names badly is none either
        let keyed = |k: crate::share::KeyOf| {
            let claims = crate::share::Claims {
                t: "acme/".into(),
                s: "acme/s1".into(),
                e: now_s + 60,
                k: Some(k),
            };
            crate::share::sign(&SECRET, &claims)
        };
        let named = crate::share::KeyOf::of_token("pk_acme_k1_s3cret").unwrap();
        for k in [
            named.clone(),
            crate::share::KeyOf {
                d: "junk".into(),
                ..named.clone()
            },
            crate::share::KeyOf {
                t: "ACME".into(),
                ..named.clone()
            },
        ] {
            let path = format!("/v1/streams/acme/s1/events?share={}", keyed(k.clone()));
            let (status, said) = ask(at, "GET", &path, "", b"").await;
            assert_eq!(status, 401, "{k:?}: {said}");
            assert!(
                said["error"].as_str().unwrap().contains("revoked"),
                "{said}"
            );
        }
        // with no node to say whether the key is taken: 503, and nothing read
        let config = format!(
            r#"{{"nodes": ["tcp://127.0.0.1:1"], "node_token": "tok", "tokens": [],
                "share_secret": "{}"}}"#,
            "s".repeat(MIN_SHARE_SECRET)
        );
        let gone = open_unsaid(&serde_json::from_str(&config).unwrap());
        let secret = "s".repeat(MIN_SHARE_SECRET).into_bytes();
        let claims = crate::share::Claims {
            t: "acme/".into(),
            s: "acme/s1".into(),
            e: now_s + 60,
            k: Some(named),
        };
        let link = crate::share::sign(&secret, &claims);
        let Err(Refusal(status, body)) = gone.shared(&Route::Read("acme/s1".into()), &link).await
        else {
            panic!("a key's link read with no node to ask about the key")
        };
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        // a key of another tenant than the link's is none of its: refused before any node is
        // asked (here there is none, which would be 503)
        let theirs = crate::share::KeyOf::of_token("pk_bolt_k1_s3cret").unwrap();
        let claims = crate::share::Claims {
            k: Some(theirs),
            ..claims
        };
        let link = crate::share::sign(&secret, &claims);
        let Err(Refusal(status, body)) = gone.shared(&Route::Read("acme/s1".into()), &link).await
        else {
            panic!("a link read under another tenant's key")
        };
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        // a door with no secret gives none and takes none
        let (_plain, plain) = door_to(node_at, |_| {}).await;
        assert_eq!(
            ask(plain, "POST", "/v1/streams/acme/s1/share", "acme", b"")
                .await
                .0,
            404
        );
        let path = format!("/v1/streams/acme/s1/events?share={share}");
        assert_eq!(ask(plain, "GET", &path, "", b"").await.0, 401);
        // a secret too short to sign with is a config the gateway refuses
        let config = format!(
            r#"{{"nodes": ["tcp://{node_at}"], "node_token": "tok", "tokens": [],
                "share_secret": "{}"}}"#,
            "s".repeat(MIN_SHARE_SECRET - 1)
        );
        let short = open(&serde_json::from_str(&config).unwrap()).map(|_| ());
        assert!(short.unwrap_err().to_string().contains("share_secret"));
        let config = config.replace(
            &"s".repeat(MIN_SHARE_SECRET - 1),
            &"s".repeat(MIN_SHARE_SECRET),
        );
        assert!(open(&serde_json::from_str(&config).unwrap()).is_ok());
    }

    /// Asks for a tail with `share` and no token: the connection, and what came until `until`
    /// was in it.
    async fn tail_shared(
        at: SocketAddr,
        stream: &str,
        share: &str,
        until: &str,
    ) -> (TcpStream, String) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let ask = format!("GET /v1/streams/{stream}/tail?share={share} HTTP/1.1\r\n\r\n");
        s.write_all(ask.as_bytes()).await.unwrap();
        let (mut got, mut buf) = (String::new(), [0u8; 1024]);
        while !got.contains(until) {
            let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf)).await;
            let n = n
                .unwrap_or_else(|_| panic!("no {until:?} in {got:?}"))
                .unwrap();
            assert!(n > 0, "closed: {got}");
            got.push_str(std::str::from_utf8(&buf[..n]).unwrap());
        }
        (s, got)
    }

    /// Why: a link lives as long as it says. A tail opened with it before it expired must
    /// end, saying why, once it has, not follow the stream for as long as it stays open.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tail_by_a_share_link_ends_when_the_link_expires() {
        let (at, _node, _dir) = door(|h| {
            (h.share_secret, h.keep_alive) = (Some(SECRET.to_vec()), Duration::from_millis(100));
        })
        .await;
        assert_eq!(
            ask(at, "POST", "/v1/streams/acme/s1/events", "acme", b"one")
                .await
                .0,
            200
        );
        let e = icecore_client::now_ms() / 1000 + 2;
        let claims = crate::share::Claims {
            t: "acme/".into(),
            s: "acme/s1".into(),
            e,
            k: None,
        };
        let share = crate::share::sign(&SECRET, &claims);
        let (_s, got) = tail_shared(at, "acme/s1", &share, "event: error").await;
        assert!(
            got.contains("\"text\":\"one\"") && got.contains("expired"),
            "{got}"
        );
        assert!(
            icecore_client::now_ms() / 1000 >= e,
            "ended before it expired: {got}"
        );
    }

    /// Why: a link is public, and its tenant's own tails must not be at its mercy. A link's
    /// tails take places of their own (`LINK_TAILS` a tenant), never its tenant's: with
    /// those full, a link's next tail is told to come back (503) and the tenant's token
    /// still tails.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_link_s_tails_take_no_place_of_its_tenant_s() {
        let (at, _node, _dir) = door(|h| h.share_secret = Some(SECRET.to_vec())).await;
        let (status, given) = ask(at, "POST", "/v1/streams/acme/quiet/share", "acme", b"").await;
        assert_eq!(status, 200, "{given}");
        let share = given["share"].as_str().unwrap().to_string();
        let mut held = vec![];
        for _ in 0..LINK_TAILS {
            let (s, got) = tail_shared(at, "acme/quiet", &share, "\r\n\r\n").await;
            assert!(got.starts_with("HTTP/1.1 200"), "{got}");
            held.push(s);
        }
        let path = format!("/v1/streams/acme/quiet/tail?share={share}");
        let (status, said) = ask(at, "GET", &path, "", b"").await;
        assert_eq!(status, 503, "{said}");
        let (_mine, got) = tail(at, "\r\n\r\n", 1).await;
        assert!(
            got.starts_with("HTTP/1.1 200"),
            "the tenant's own tail: {got}"
        );
        // a link's tail that closes gives its place to the next
        drop(held.pop());
        let end = crate::clock::now() + Duration::from_secs(10);
        loop {
            let mut s = TcpStream::connect(at).await.unwrap();
            let ask = format!("GET {path} HTTP/1.1\r\n\r\n");
            s.write_all(ask.as_bytes()).await.unwrap();
            let mut buf = [0u8; 12];
            s.read_exact(&mut buf).await.unwrap();
            if &buf == b"HTTP/1.1 200" {
                break;
            }
            assert!(crate::clock::now() < end, "the place was not given back");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Why: a page of another origin reads the door's answers only if the browser is told it
    /// may, and asks first (a preflight, with no token) for any request with a token. A page
    /// of a listed origin is told so on every answer and its preflight is answered 204; any
    /// other page is told nothing and its preflight refused. And the viewer itself is served
    /// with no token.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_page_of_a_listed_origin_calls_the_door_and_another_does_not() {
        let (at, _node, _dir) = door(|h| h.cors_origins = vec!["https://app.example".into()]).await;
        let (listed, other) = (
            "origin: https://app.example\r\n",
            "origin: https://evil.example\r\n",
        );
        let allowed = |got: &str| got.contains("access-control-allow-origin: https://app.example");
        let ok = raw(at, "OPTIONS", "/v1/streams/acme/s/tail", listed).await;
        assert!(ok.starts_with("HTTP/1.1 204") && allowed(&ok), "{ok}");
        assert!(
            ok.contains("access-control-allow-headers: authorization,")
                && ok.contains("vary: origin"),
            "{ok}"
        );
        assert!(
            ok.contains("access-control-allow-methods: GET, HEAD, POST, PUT, DELETE"),
            "{ok}"
        );
        assert!(ok.contains("icecore-share"), "{ok}");
        let no = raw(at, "OPTIONS", "/v1/streams/acme/s/tail", other).await;
        assert!(
            no.starts_with("HTTP/1.1 403") && !no.contains("access-control-allow-origin"),
            "{no}"
        );
        let none = raw(at, "OPTIONS", "/v1/streams", "").await;
        assert!(none.starts_with("HTTP/1.1 403"), "{none}");
        // every answer, a refusal too, tells a listed page and no other
        let token = "authorization: Bearer acme\r\n";
        let got = raw(at, "GET", "/v1/streams", &format!("{listed}{token}")).await;
        assert!(got.starts_with("HTTP/1.1 200") && allowed(&got), "{got}");
        let got = raw(
            at,
            "GET",
            "/v1/streams/bolt/s/events",
            &format!("{listed}{token}"),
        )
        .await;
        assert!(got.starts_with("HTTP/1.1 403") && allowed(&got), "{got}");
        let got = raw(at, "GET", "/v1/streams", &format!("{other}{token}")).await;
        assert!(
            got.starts_with("HTTP/1.1 200") && !got.contains("access-control"),
            "{got}"
        );
        // (a cache keyed by the path alone would give one origin's answer to another)
        assert!(got.contains("vary: origin"), "{got}");
        let got = raw(at, "GET", "/v1/streams", token).await;
        assert!(got.contains("vary: origin"), "{got}");
        // `*` lets any page call it, and says `*`: never a page's origin given back, which a
        // browser would take with credentials (P1; failed first: the origin came back)
        let (any, _node, _dir) = door(|h| h.cors_origins = vec!["*".into()]).await;
        let got = raw(any, "OPTIONS", "/v1/streams", other).await;
        assert!(
            got.starts_with("HTTP/1.1 204") && got.contains("access-control-allow-origin: *\r\n"),
            "{got}"
        );
        let got = raw(any, "GET", "/v1/streams", &format!("{other}{token}")).await;
        assert!(
            got.contains("access-control-allow-origin: *\r\n") && !got.contains("evil.example"),
            "{got}"
        );
        // the viewer and the health check, with no token
        let health = raw(at, "GET", "/health", "").await;
        assert!(
            health.starts_with("HTTP/1.1 200") && health.contains("{\"ok\":true}"),
            "{health}"
        );
        let ui = raw(at, "GET", "/ui", "").await;
        assert!(
            ui.starts_with("HTTP/1.1 200") && ui.contains("content-type: text/html"),
            "{ui}"
        );
        assert!(
            ui.contains("<title>Icecore viewer</title>") && ui.contains("/tail"),
            "{ui}"
        );
        // the page runs its own script and no other, talks to this door alone, is framed by
        // no page, and sends no referrer (a link's share is in its URL)
        let (head, page) = ui.split_once("\r\n\r\n").unwrap();
        let script = page
            .split_once("<script>")
            .unwrap()
            .1
            .split_once("</script>")
            .unwrap()
            .0;
        let digest = ring::digest::digest(&ring::digest::SHA256, script.as_bytes());
        let hash = format!("'sha256-{}'", STANDARD.encode(digest.as_ref()));
        // (its own styles by their hash too, and no inline style: P1, failed first: style-src
        // was 'unsafe-inline')
        let style = page
            .split_once("<style>")
            .unwrap()
            .1
            .split_once("</style>")
            .unwrap()
            .0;
        let digest = ring::digest::digest(&ring::digest::SHA256, style.as_bytes());
        let style = format!("style-src 'sha256-{}'", STANDARD.encode(digest.as_ref()));
        let csp = head
            .lines()
            .find_map(|l| l.strip_prefix("content-security-policy: "))
            .unwrap();
        for want in [
            "default-src 'none'",
            &format!("script-src {hash}"),
            &style,
            "connect-src 'self'",
            "frame-ancestors 'none'",
        ] {
            assert!(csp.contains(want), "{want} in {csp}");
        }
        assert!(!csp.contains("unsafe"), "{csp}");
        assert!(
            head.contains("referrer-policy: no-referrer")
                && head.contains("x-content-type-options: nosniff"),
            "{head}"
        );
        assert!(page.contains("sessionStorage") && !page.contains("localStorage"));
    }

    pub(crate) async fn relay(node: SocketAddr) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let via = relay.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            while let Ok((mut from, _)) = relay.accept().await {
                let mut to = TcpStream::connect(node).await.unwrap();
                conns.spawn(async move {
                    let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                });
            }
        });
        (via, task)
    }

    /// Asks for a tail of a stream, and returns the connection and what came until `until`
    /// was in it `times` times.
    async fn tail(at: SocketAddr, until: &str, times: usize) -> (TcpStream, String) {
        tail_of(at, "acme/quiet", until, times).await
    }

    /// As `tail`, of `stream`.
    async fn tail_of(
        at: SocketAddr,
        stream: &str,
        until: &str,
        times: usize,
    ) -> (TcpStream, String) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let ask =
            format!("GET /v1/streams/{stream}/tail HTTP/1.1\r\nauthorization: Bearer acme\r\n\r\n");
        s.write_all(ask.as_bytes()).await.unwrap();
        let (mut got, mut buf) = (String::new(), [0u8; 1024]);
        while got.matches(until).count() < times {
            let read = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf));
            let n = read
                .await
                .unwrap_or_else(|_| panic!("no {until:?} in {got:?}"));
            got.push_str(std::str::from_utf8(&buf[..n.unwrap()]).unwrap());
        }
        (s, got)
    }

    /// Why: a tail of a quiet session sends nothing for hours, and a proxy or a browser
    /// closes a connection that says nothing. The tail must say that there is nothing new,
    /// again and again, as a comment a client's parser passes over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tail_with_nothing_to_send_says_so_as_often_as_its_keep_alive() {
        let (at, _node, _dir) = door(|d| d.keep_alive = Duration::from_millis(50)).await;
        let (_s, got) = tail(at, ": nothing new\n\n", 3).await;
        assert!(got.starts_with("HTTP/1.1 200"), "{got}");
        assert!(got.contains("content-type: text/event-stream"), "{got}");
        assert!(!got.contains("data:"), "{got}");
    }

    /// Why: a wait (MCP's `wait`, a tail) reads, then waits past what it read. An append that
    /// lands between the two ends the wait at once, never at its deadline (CI: the MCP wait
    /// of an empty stream answered an empty page after its 20 s, its event posted meanwhile).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_between_a_wait_s_read_and_its_feed_ends_the_wait() {
        let (_at, node, _dir) = door(|_| {}).await;
        let (http, at) = door_to(node.cfg.listen_tcp.unwrap(), |_| {}).await;
        let tenant = http.tenants[0].clone();
        for (stream, before) in [("acme/empty", false), ("acme/some", true)] {
            let path = format!("/v1/streams/{stream}/events");
            if before {
                assert_eq!(ask(at, "POST", &path, "acme", b"first").await.0, 200);
            }
            let (_, next) = http.read_as(&tenant, stream, "", READ_BYTES).await.unwrap();
            // (the append, between the read and the wait's feed)
            assert_eq!(ask(at, "POST", &path, "acme", b"between").await.0, 200);
            let from = http.reader(stream, &next).unwrap();
            let started = crate::clock::now();
            let waited = http
                .wait_past(stream, from.cursor(), Duration::from_secs(5))
                .await;
            let took = crate::clock::elapsed(started);
            assert!(
                matches!(waited, Waited::More) && took < Duration::from_secs(2),
                "{stream}: {took:?}, the append between was missed"
            );
        }
    }

    /// Why: a tail holds a place among its tenant's and the door's while it lasts, and a
    /// client that never reads an idle tail is never dropped for it (its keep-alives fill its
    /// buffers in days). A tail ends, whole, at `tail_max_ms`, reading or not, and the client
    /// that comes back with its last id (an `EventSource` does) goes on from there: no event
    /// lost, none twice (the review of an earlier change; failed first: the tail never ended).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tail_ends_at_its_lifetime_and_its_last_id_goes_on_from_there() {
        let life = Duration::from_millis(800);
        let (at, _node, _dir) =
            door(|d| (d.tail_max, d.keep_alive) = (Some(life), Duration::from_millis(100))).await;
        let post = |body: &'static str| async move {
            let path = "/v1/streams/acme/life/events";
            assert_eq!(ask(at, "POST", path, "acme", body.as_bytes()).await.0, 200);
        };
        let texts = |got: &str| -> Vec<String> {
            (got.lines().filter_map(|l| l.strip_prefix("data: ")))
                .flat_map(|d| {
                    let page: serde_json::Value = serde_json::from_str(d).unwrap();
                    let events = page["events"].as_array().cloned().unwrap_or_default();
                    events
                        .into_iter()
                        .map(|e| e["text"].as_str().unwrap().to_string())
                })
                .collect()
        };
        post("e0").await;
        post("e1").await;
        let started = crate::clock::now();
        let mut s = TcpStream::connect(at).await.unwrap();
        let ask_ = "GET /v1/streams/acme/life/tail HTTP/1.1\r\nauthorization: Bearer acme\r\n\r\n";
        s.write_all(ask_.as_bytes()).await.unwrap();
        let mut got = vec![];
        let read = tokio::time::timeout(Duration::from_secs(10), async {
            let mut b = [0; 4096];
            while !got.ends_with(b"0\r\n\r\n") {
                let n = s.read(&mut b).await.unwrap();
                assert!(n > 0, "cut, not ended");
                got.extend(&b[..n]);
            }
        });
        read.await.expect("the tail outlives its lifetime");
        let lasted = crate::clock::elapsed(started);
        assert!(lasted >= life && lasted < life * 4, "{lasted:?}");
        let got = String::from_utf8(got).unwrap();
        assert_eq!(texts(&got), ["e0", "e1"]);
        let last = got
            .lines()
            .rev()
            .find_map(|l| l.strip_prefix("id: "))
            .unwrap()
            .to_string();
        post("e2").await;
        post("e3").await;
        let mut s = TcpStream::connect(at).await.unwrap();
        let again = format!(
            "GET /v1/streams/acme/life/tail HTTP/1.1\r\nauthorization: Bearer acme\r\nlast-event-id: {last}\r\n\r\n"
        );
        s.write_all(again.as_bytes()).await.unwrap();
        let (mut got, mut b) = (String::new(), [0; 4096]);
        while !got.contains("e3") {
            let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut b)).await;
            got.push_str(std::str::from_utf8(&b[..n.expect("e3").unwrap()]).unwrap());
        }
        assert_eq!(texts(&got), ["e2", "e3"]);
    }

    /// Why: a config that names no `tail_max_ms` ends tails at an hour; 0 lets them last.
    #[test]
    fn a_tail_lives_an_hour_unless_the_config_says_otherwise() {
        let cfg = |more: serde_json::Value| {
            let mut c = serde_json::json!({"nodes": ["tcp://127.0.0.1:1"], "node_token": "t", "tokens": []});
            c.as_object_mut()
                .unwrap()
                .extend(more.as_object().unwrap().clone());
            Http::open(&serde_json::from_value(c).unwrap())
                .unwrap()
                .tail_max
        };
        assert_eq!(cfg(serde_json::json!({})), Some(Duration::from_secs(3600)));
        assert_eq!(cfg(serde_json::json!({"tail_max_ms": 0})), None);
        assert_eq!(
            cfg(serde_json::json!({"tail_max_ms": 5})),
            Some(Duration::from_millis(5))
        );
    }

    /// Why: an event whose last chunks never came (an append that failed between batches,
    /// a writer killed inside an event) leaves its first chunks in the stream for good. A
    /// tail's reader stands at the start of that event, so a feed opened from there gave
    /// the same batch at once, the read after it found no whole event, and the tail dialled
    /// its node again a hundred times a second, never saying "nothing new". A tail waits
    /// from where its reads stand: for the batch after the chunks it holds. Each feed is a
    /// wait, and each wait ends in "nothing new": the feeds are counted against what the
    /// tail said once it has ended (its node gone), not against what the test read by
    /// then, which a busy machine lets the door run ahead of.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tail_behind_an_event_that_never_completes_waits_and_says_nothing_is_new() {
        let (_at, node, _dir) = door(|_| {}).await;
        let (via, relay) = relay(node.cfg.listen_tcp.unwrap()).await;
        let (_door, at) = door_to(via, |d| d.keep_alive = Duration::from_millis(100)).await;
        let log = icecore_wire::proto::LogId {
            stream: "acme/quiet".into(),
            writer: "cut".into(),
            epoch: 1,
        };
        let first = icecore_wire::chunks::chunks(&[7u8; 100], 60).next().unwrap();
        let b = icecore_wire::proto::Batch::encode(&log, 0, &[(0, &first[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let (mut s, mut got) = tail(at, ": nothing new\n\n", 5).await;
        // the node goes: the tail's next read fails, it says so and ends, and opens no feed
        relay.abort();
        let mut buf = [0u8; 1024];
        while !got.contains("event: error") {
            let read = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf));
            let n = read.await.expect("the tail went on").unwrap();
            assert!(n > 0, "closed after {got:?}");
            got.push_str(std::str::from_utf8(&buf[..n]).unwrap());
        }
        let (waits, events) = (
            got.matches(": nothing new\n\n").count(),
            got.matches("data:"),
        );
        assert_eq!(events.count(), 1, "the error alone: {got}");
        let feeds = node.metrics();
        let feeds = feeds
            .lines()
            .find(|l| l.starts_with("icecore_requests_total{kind=\"subscribe\",outcome=\"ok\"}"));
        let feeds: u64 = feeds.unwrap().rsplit(' ').next().unwrap().parse().unwrap();
        assert!(
            feeds <= waits as u64 + 3,
            "{feeds} feeds opened for {waits} waits"
        );
    }

    /// Why: each tail holds its stream's arena and a feed from a node, so the tails open at
    /// once are bounded. One past the bound must be told to come back (503), not queued; and
    /// a tail whose client has gone must give its place to the next.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tail_past_the_door_s_bound_is_refused_until_one_closes() {
        let (at, _node, _dir) = door(|d| {
            d.tails = Arc::new(Semaphore::new(1));
            d.keep_alive = Duration::from_millis(50);
        })
        .await;
        let (first, _) = tail(at, ": nothing new\n\n", 1).await;
        let (_, refused) = tail(at, "}", 1).await;
        assert!(refused.starts_with("HTTP/1.1 503"), "{refused}");
        assert!(
            refused.ends_with(r#"{"code":"unavailable","error":"too many tails open"}"#),
            "{refused}"
        );
        drop(first);
        // (the door learns that the first has gone when it next writes to it)
        let mut got = String::new();
        for _ in 0..100 {
            if got.starts_with("HTTP/1.1 200") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            got = tail(at, "\r\n\r\n", 1).await.1;
        }
        assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    }

    /// Why: a digest reads its stream from the start, and a stream may be long or never
    /// stop growing. One request must answer after a bounded read, with a digest of what it
    /// read that verifies and a position that reads on from there; and it holds a tail's
    /// place while it reads, so that digests are bounded as tails are.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_digest_reads_a_bounded_prefix_and_holds_a_tail_s_place() {
        let (at, _node, _dir) = door(|d| {
            d.digest_bytes = 1;
            d.tails = Arc::new(Semaphore::new(1));
            d.keep_alive = Duration::from_millis(50);
        })
        .await;
        let events = "/v1/streams/acme/d/events";
        for b in [&b"one"[..], b"two", b"three"] {
            assert_eq!(ask(at, "POST", events, "acme", b).await.0, 200);
        }
        let (status, d) = ask(at, "GET", "/v1/streams/acme/d/digest", "acme", b"").await;
        assert_eq!(status, 200, "{d}");
        let d: crate::chain::Digest = serde_json::from_value(d).unwrap();
        let covered: u64 = d.logs.iter().map(|l| l.events).sum();
        assert!((1..3).contains(&covered), "{d:?}");
        let page = |cursor: String| async move {
            let (status, page) =
                ask(at, "GET", &format!("{events}?cursor={cursor}"), "acme", b"").await;
            assert_eq!(status, 200, "{page}");
            page["events"].as_array().unwrap().clone()
        };
        assert_eq!(page(d.cursor.clone()).await.len() as u64, 3 - covered);
        let mut v = crate::chain::Verifier::new(&d).unwrap();
        for e in page(String::new()).await {
            let (w, ep, seq) = (
                e["writer"].as_str().unwrap(),
                e["epoch"].as_u64().unwrap(),
                e["seq"].as_u64().unwrap(),
            );
            v.add(w, ep, seq, &event_body(&e).unwrap());
        }
        assert_eq!(v.finish(), Ok(()));
        // with the door's one place taken by a tail, a digest waits for none
        let (_held, _) = tail(at, ": nothing new\n\n", 1).await;
        let (status, why) = ask(at, "GET", "/v1/streams/acme/d/digest", "acme", b"").await;
        assert_eq!(status, 503, "{why}");
    }
}

/// The door's owners (`Owners`) against a reference that takes the same steps: the model's
/// rules `epoch_key` and reclaim (`crates/models/src/owned.rs`, F1-5).
#[cfg(test)]
mod model_owners {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Step {
        Claim(usize, u64),
        Get(usize, u64),
        Fail(usize, u64, u64),
    }

    fn step() -> impl Strategy<Value = Step> {
        let (s, e) = (0..5usize, 1..12u64);
        prop_oneof![
            (s.clone(), e.clone()).prop_map(|(s, e)| Step::Claim(s, e)),
            (s.clone(), e.clone()).prop_map(|(s, e)| Step::Get(s, e)),
            (s, e.clone(), e).prop_map(|(s, e, f)| Step::Fail(s, e, f)),
        ]
    }

    /// What `Owners::get` found, its owner as its epoch.
    fn found(f: Found<u64>) -> (&'static str, u64) {
        match f {
            Found::Held(o) => ("held", *o.try_lock().unwrap()),
            Found::Fenced(e) => ("fenced", e),
            Found::Reclaim => ("reclaim", 0),
        }
    }

    /// Stream `s` and its tenant: two tenants, the streams split between them.
    fn name(s: usize) -> String {
        format!("t{}/{s}", s % 2)
    }

    fn tenant(s: usize) -> String {
        format!("t{}", s % 2)
    }

    proptest! {
        /// Why: an owned append must be served by the owner of its own claim's epoch and no
        /// other: an owner of a newer claim would acknowledge a client it fenced (the model's
        /// `MC_owned_gateway_stream_key`), and one rebuilt at the epoch after its owner was
        /// lost can lose acknowledged events (`MC_owned_resume`). Along any claims of two
        /// tenants (in any order of epochs, as claims at once finish), requests and failures,
        /// the door finds what the reference does: the owner claimed at that very epoch while
        /// it has not failed or been put out, `fenced` below the newest epoch it knows, and
        /// `reclaim` otherwise. A tenant's owners are held to `most` (its streams with
        /// the epochs it keeps without one, to twice that); a claim puts out only its own tenant's, and an owner put out keeps
        /// its epoch, so a client it superseded is still fenced.
        #[test]
        fn an_owned_request_is_served_by_its_own_claim_s_owner_or_refused(
            steps in proptest::collection::vec(step(), 1..80),
            most in 1..4usize,
        ) {
            let mut door = Owners::new(most);
            // per stream: the newest epoch, and whether its owner is held
            let mut want: HashMap<usize, (u64, bool)> = HashMap::new();
            for st in steps {
                match st {
                    Step::Claim(s, e) => {
                        let newest = want.get(&s).map_or(0, |w| w.0);
                        let got = door.claimed(&tenant(s), &name(s), e, e);
                        if newest > e {
                            prop_assert_eq!(got, Err(newest));
                        } else {
                            prop_assert_eq!(got, Ok(()));
                            want.insert(s, (e, true));
                        }
                        // an owner put out, or an epoch forgotten: the claiming tenant's alone
                        for (o, w) in want.iter_mut() {
                            match door.held.get(&name(*o)) {
                                Some(d) if d.owner.is_some() => {}
                                Some(d) => {
                                    prop_assert_eq!(d.epoch, w.0, "an epoch put out is kept");
                                    prop_assert!(!w.1 || o % 2 == s % 2, "{} put out by {}", o, s);
                                    w.1 = false;
                                }
                                None => prop_assert_eq!(o % 2, s % 2, "{} forgotten by {}", o, s),
                            }
                        }
                        want.retain(|o, _| door.held.contains_key(&name(*o)));
                    }
                    Step::Get(s, e) => {
                        let want = match want.get(&s) {
                            Some(&(n, _)) if n > e => ("fenced", n),
                            Some(&(n, true)) if n == e => ("held", e),
                            _ => ("reclaim", 0),
                        };
                        prop_assert_eq!(found(door.get(&name(s), e)), want);
                    }
                    Step::Fail(s, e, f) => {
                        door.failed(&name(s), e, f);
                        if let Some(w) = want.get_mut(&s).filter(|w| w.0 == e) {
                            *w = (f.max(e), false);
                        }
                    }
                }
                for t in ["t0", "t1"] {
                    let of = |live: bool| (door.held.values())
                        .filter(|d| d.tenant == t && d.owner.is_some() == live)
                        .count();
                    prop_assert!(of(true) <= most && of(true) + of(false) <= 2 * most, "{}: {} {}", t, of(true), of(false));
                }
            }
        }
    }

    /// Why: an owner a request holds is in the middle of an append: putting it out would
    /// leave that append's client to claim again while it is acknowledged. At the limit, the
    /// tenant's one used longest ago that no request holds goes, and keeps its epoch (its
    /// superseded clients are still fenced); with every one held, none goes. Another
    /// tenant's claims put out none of them.
    #[test]
    fn an_owner_a_request_holds_is_not_put_out() {
        let live = |door: &Owners<u64>, s: &str| door.held[s].owner.is_some();
        // (none held: the one used longest ago goes, a claim and a request each a use; over
        // fresh maps, whose order of iteration differs, so no tie is broken by it)
        for _ in 0..16 {
            let mut door = Owners::new(2);
            door.claimed("t", "a", 1, 1).unwrap();
            door.claimed("t", "b", 1, 1).unwrap();
            assert!(matches!(door.get("a", 1), Found::Held(_)));
            door.claimed("t", "c", 1, 1).unwrap();
            assert!(live(&door, "a") && !live(&door, "b"));
            door.claimed("t", "d", 1, 1).unwrap();
            assert!(
                live(&door, "c") && !live(&door, "a"),
                "claims alone order them"
            );
        }
        // a tenant below its share keeps its owners and epochs, whatever another holds
        let mut door = Owners::new(2);
        door.claimed("t", "a", 1, 1).unwrap();
        door.claimed("t", "b", 1, 1).unwrap();
        door.claimed("t", "c", 1, 1).unwrap();
        door.claimed("u", "x", 1, 1).unwrap();
        door.claimed("u", "y", 1, 1).unwrap();
        assert!(
            live(&door, "x") && live(&door, "y"),
            "u's own owners, at its share"
        );
        door.claimed("t", "d", 1, 1).unwrap();
        assert!(
            matches!(door.get("a", 0), Found::Fenced(1)),
            "t's epochs, below twice its share"
        );
        let mut door = Owners::new(2);
        door.claimed("t", "a", 1, 1).unwrap();
        door.claimed("t", "b", 1, 1).unwrap();
        assert!(matches!(door.get("a", 1), Found::Held(_)));
        door.claimed("t", "c", 1, 1).unwrap();
        assert!(live(&door, "a") && !live(&door, "b"));
        assert!(matches!(door.get("b", 0), Found::Fenced(1)));
        assert!(matches!(door.get("b", 1), Found::Reclaim));
        door.claimed("t", "a", 2, 2).unwrap();
        door.claimed("t", "d", 1, 1).unwrap();
        assert!(live(&door, "a") && !live(&door, "c") && live(&door, "d"));
        // another tenant's claims: t's owners stay
        for s in ["x", "y", "z"] {
            door.claimed("u", s, 1, 1).unwrap();
        }
        assert!(live(&door, "a") && live(&door, "d"));
        // past `2 * most` streams of the tenant's, the epoch without an owner used longest
        // ago is forgotten
        door.claimed("t", "e", 1, 1).unwrap();
        assert!(!door.held.contains_key("b") && !live(&door, "c") && !live(&door, "a"));
        assert!(live(&door, "d") && live(&door, "e"));

        let mut door = Owners::new(2);
        door.claimed("t", "a", 1, 1).unwrap();
        door.claimed("t", "b", 1, 1).unwrap();
        let Found::Held(a) = door.get("a", 1) else {
            panic!("a")
        };
        door.claimed("t", "c", 1, 1).unwrap();
        assert!(live(&door, "a") && !live(&door, "b"));
        let Found::Held(c) = door.get("c", 1) else {
            panic!("c")
        };
        door.claimed("t", "d", 1, 1).unwrap();
        let held = door.held.values().filter(|d| d.owner.is_some()).count();
        assert_eq!(held, 3, "every owner held: none put out");
        drop((a, c));
    }
}
