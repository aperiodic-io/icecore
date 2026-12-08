//! Refusals: a request refused (`Refusal`), its status and code (`code`), and the answers' JSON.

use super::*;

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
pub(super) fn refuse_as(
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
pub(super) fn code_of(status: StatusCode) -> &'static str {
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
pub(super) fn scoped(ok: bool, stream: &str) -> Result<(), Refusal> {
    match ok {
        true => Ok(()),
        false => refuse(StatusCode::FORBIDDEN, format!("forbidden: {stream}")),
    }
}

/// 413 past `MAX_EVENT`: a larger event is the SDK's.
pub(super) fn too_large(len: usize) -> Result<(), Refusal> {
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
pub(super) fn fenced(newer: u64) -> Refusal {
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
pub(super) const SEEK_BYTES: u64 = 64 << 10;

/// The longest a fork copies before the door gives up on it (503): asked again, it goes on
/// where it got to.
pub(super) const FORK_TIMEOUT: Duration = Duration::from_secs(300);

/// 409 `reclaim`: this door holds no owner of the epoch that can append; claim again.
pub(super) fn reclaim() -> Refusal {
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
pub(super) fn read_refusal(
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
