//! Routes: a request's path and query as a `Route`, stream names, cursors and events as JSON.

use super::*;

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
pub(super) fn too_large_in(stream: &str, len: usize) -> Result<(), Refusal> {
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
pub(super) fn looks_encoded(p: &[u8]) -> bool {
    p.len() > 1 && p[0] <= icecore_wire::chunks::ABORT && p[1] == 1
}

/// A raw stream's event an older gateway wrote encoded (before `agents/` was raw) is refused
/// to its reader, never given as garbled bytes: this door writes no event that looks like one
/// there (`put`), so no key can wedge a raw stream's readers.
pub(super) fn encoded_here(stream: &str, events: &[Event]) -> Result<()> {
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
pub(super) enum From {
    Cursor(String),
    Time(u64),
}

/// `cursor` and `from_time` as a client gave them (an empty cursor is none): where it asked
/// to start, or 400: both, or a time that is not one.
pub(super) fn asked(cursor: Option<&String>, from_time: Option<&String>) -> Result<From, Refusal> {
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
pub(super) fn with_body(mut v: serde_json::Value, body: &[u8]) -> serde_json::Value {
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
