//! `/a2a/<agent>`: an agent's tasks, served over the Agent2Agent protocol (A2A 1.0, its
//! JSON-RPC binding, with SSE for the streaming methods), each task a stream (the design notes
//! an earlier change; the model `crates/models/src/a2a.rs`, `A2aTasks`).
//!
//! - **An agent is a prefix** the tenant's token writes, not under `<tenant>/agents/` (the
//!   agent conventions' streams are raw, and owned by no one: 400): `<agent>/tasks/<id>` holds each task,
//!   `<agent>/inbox` the messages for the agent's worker. Its card is
//!   `GET /a2a/<agent>/.well-known/agent-card.json`, under the same token.
//! - **A task is its stream**, an owned one: its events are A2A's `StreamResponse`s (`task`
//!   first, then `statusUpdate`, `artifactUpdate` and the client's later `message`s), and the
//!   task is their fold (`fold`). `GetTask` reads it, so a task outlives the gateway that made
//!   it, and any gateway serves it.
//! - **A write reads the task and appends at the sequence number its read ended at**
//!   (`Http::a2a_write`, model rule `cas`), as the task's owner: a write between is read and
//!   decided on again. What a task takes is decided on the task as read (`apply`, rule
//!   `checked`): nothing after a terminal state, `submitted` only first.
//! - **`SendMessage`** makes the task (its id is the message's, `task_id`, rule `derived`: a
//!   message sent again is the same task) or adds to the one it names, then queues the message
//!   in the inbox (after the task's stream, rule `stored_first`; again on every retry, rule
//!   `requeue`), then answers. Without `returnImmediately` it waits, `MAX_WAIT` at most, for
//!   the task to end or ask for input.
//! - **`SendStreamingMessage` and `SubscribeToTask`** answer with SSE: the task as it stands,
//!   then each update its stream takes, until one ends it or asks for input (the client's own
//!   messages are not sent back).
//! - **The worker** reads the inbox as any stream (`GET /v1/streams/<agent>/inbox/tail`), and
//!   writes the task with `icecore.UpdateTask` on this endpoint: a `statusUpdate` or an
//!   `artifactUpdate`. Delivery is at least once: a message sent again is queued again. Each
//!   inbox event is `{"id": "<taskId>:<messageId>", "message"}`: a worker handles an id once,
//!   and passes over a message whose task it has moved past.
//! - **Clients and the worker hold different keys.** A key that writes `<agent>/tasks/` sends
//!   messages (the door queues them in the inbox for it, `Http::append_for`), reads, cancels
//!   and subscribes to tasks, and reads the card. `icecore.UpdateTask` takes a key that reads
//!   the inbox: the worker's, which no client's key need be. A task is any such key's by its
//!   id, which is as hard to guess as its message's id: there is no client of its own per key.
//! - **A task is bounded**: `TASK_EVENTS` events, the last kept for the status that ends it; a
//!   read with no `historyLength` gives the last `DEFAULT_HISTORY` messages.
//! - **Not served:** push notifications (`-32003`, and the card says so), `ListTasks` and the
//!   extended card (`-32004`), the 0.3 methods. A request whose `A2A-Version` is not 1.0 is
//!   `-32009`; one with none is served as 1.0.
use crate::mcp::{Fail, refusal};
use bytes::Bytes;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{ALLOW, CONTENT_TYPE, HOST};
use hyper::{Method, Request, Response, StatusCode};
use icecore_gateway::admit::Use;
use icecore_gateway::http::{
    Body, Http, READ_BYTES, Refusal, Tenant, code, event_body, json as answer_json, named,
    percent_decode, percent_encode,
};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

/// The protocol version served.
pub const VERSION: &str = "1.0";
/// Where the endpoints are: `/a2a/<agent>`, and its card below it.
pub const PREFIX: &str = "/a2a/";
pub const CARD: &str = "/.well-known/agent-card.json";
/// The longest a `SendMessage` without `returnImmediately` waits for its task to end.
pub const MAX_WAIT: Duration = Duration::from_secs(60);
/// The most events a task's stream holds: past `TASK_EVENTS - 1`, only the status that ends
/// it (`Http::a2a_write`).
/// Limitation: a count, not bytes (each event is an owner's, ~3.75 MiB at most); a byte bound
/// if tasks carry large artifacts
pub const TASK_EVENTS: u64 = 1000;
/// The messages of a task's history a read gives when it asks for no length.
pub const DEFAULT_HISTORY: u64 = 100;
/// The worker's method.
pub const UPDATE: &str = "icecore.UpdateTask";
/// Writes a task takes at most of one request before it gives up (503): each try lost to a
/// write between, or to another gateway's claim.
const WRITE_TRIES: usize = 16;

/// The JSON-RPC error codes this door answers with (A2A 1.0, "Error Handling").
pub mod err {
    pub const PARSE: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const INTERNAL: i64 = -32603;
    pub const TASK_NOT_FOUND: i64 = -32001;
    pub const NOT_CANCELABLE: i64 = -32002;
    pub const PUSH_UNSUPPORTED: i64 = -32003;
    pub const UNSUPPORTED: i64 = -32004;
    pub const VERSION: i64 = -32009;
}

/// The states that end a task, and those that wait on its client.
pub const TERMINAL: [&str; 4] = [
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
];
pub const INTERRUPTED: [&str; 2] = ["TASK_STATE_INPUT_REQUIRED", "TASK_STATE_AUTH_REQUIRED"];
pub const SUBMITTED: &str = "TASK_STATE_SUBMITTED";
pub const WORKING: &str = "TASK_STATE_WORKING";

fn fail(status: u16, id: &Value, code: i64, message: impl Into<String>) -> Fail {
    Fail {
        status,
        id: id.clone(),
        code,
        message: message.into(),
        data: Value::Null,
    }
}

/// The agent a path under `PREFIX` names, and whether it asks for its card: a name the door
/// takes, short enough that its task streams are too.
pub fn route(path: &str) -> Option<(String, bool)> {
    let (path, card) = path.strip_suffix(CARD).map_or((path, false), |p| (p, true));
    let agent = named(percent_decode(path.strip_prefix(PREFIX)?)?)?;
    named(task_stream(&agent, &"0".repeat(32)))?;
    Some((agent, card))
}

/// The stream of the messages for `agent`'s worker.
pub fn inbox(agent: &str) -> String {
    format!("{agent}/inbox")
}

/// The stream of `agent`'s task `id`.
pub fn task_stream(agent: &str, id: &str) -> String {
    format!("{agent}/tasks/{id}")
}

/// A task's id: of the message that made it (model rule `derived`), 32 hex digits.
pub fn task_id(message_id: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, message_id.as_bytes());
    digest.as_ref()[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Whether `id` is one `task_id` gives: anything else names no task (and no stream).
pub fn is_task_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether a request's `A2A-Version` is served: 1.0 (any patch), or none.
pub fn version_ok(v: Option<&str>) -> bool {
    v.is_none_or(|v| {
        let patch = v.strip_prefix("1.0.");
        v == VERSION
            || patch.is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    })
}

/// A JSON-RPC request: its id, method and params.
#[derive(Debug, Clone, PartialEq)]
pub struct Call {
    pub id: Value,
    pub method: String,
    pub params: Value,
}

/// The request in `body`.
pub fn parse(body: &[u8]) -> Result<Call, Fail> {
    let (id, method, params) = crate::mcp::envelope(body, false)?;
    let id = id.expect("a request's");
    Ok(Call { id, method, params })
}

/// What a request asks of the door.
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    Send {
        message: Value,
        stream: bool,
        now: bool,
        history: Option<u64>,
    },
    Get {
        id: String,
        history: Option<u64>,
    },
    Cancel {
        id: String,
    },
    Subscribe {
        id: String,
    },
    Update {
        id: String,
        event: Value,
    },
    Fail(Fail),
}

/// Why `m` is not a client's message for a task, if it is not.
fn message(m: &Value) -> Result<(), String> {
    let id = m["messageId"].as_str().is_some_and(|i| !i.is_empty());
    let parts = m["parts"].as_array().is_some_and(|p| !p.is_empty());
    let ids = ["taskId", "contextId"]
        .iter()
        .all(|k| m[k].is_null() || m[k].is_string());
    match (id, parts, m["role"] == "ROLE_USER", ids) {
        (true, true, true, true) => Ok(()),
        _ => Err("a message has a messageId, the role ROLE_USER, parts, and ids as strings".into()),
    }
}

/// What `call` asks: its params checked as far as they can be without the task.
pub fn step(call: &Call) -> Step {
    let (id, p) = (&call.id, &call.params);
    let refused = |code, why: &str| Step::Fail(fail(200, id, code, why));
    let invalid = |why: &str| refused(err::INVALID_PARAMS, why);
    // (a length absent or null is `DEFAULT_HISTORY`; anything else is a count)
    let history = |v: &Value| match v {
        Value::Null => Some(Some(DEFAULT_HISTORY)),
        v => v.as_u64().map(Some),
    };
    let task = |t: Option<&str>| match t {
        None => Err(invalid("id is the task's id")),
        Some(t) if is_task_id(t) => Ok(t.to_string()),
        Some(t) => Err(refused(err::TASK_NOT_FOUND, &format!("no task {t}"))),
    };
    match call.method.as_str() {
        m @ ("SendMessage" | "SendStreamingMessage") => {
            if let Err(why) = message(&p["message"]) {
                return invalid(&why);
            }
            let c = &p["configuration"];
            let Some(history) = history(&c["historyLength"]) else {
                return invalid("historyLength is a count");
            };
            Step::Send {
                message: p["message"].clone(),
                stream: m == "SendStreamingMessage",
                now: c["returnImmediately"] == true,
                history,
            }
        }
        "GetTask" => match (task(p["id"].as_str()), history(&p["historyLength"])) {
            (Ok(id), Some(history)) => Step::Get { id, history },
            (Ok(_), None) => invalid("historyLength is a count"),
            (Err(s), _) => s,
        },
        "CancelTask" => task(p["id"].as_str()).map_or_else(|s| s, |id| Step::Cancel { id }),
        "SubscribeToTask" => task(p["id"].as_str()).map_or_else(|s| s, |id| Step::Subscribe { id }),
        UPDATE => {
            let kinds = ["statusUpdate", "artifactUpdate"].map(|k| p.get(k).map(|b| (k, b)));
            let ((Some((kind, b)), None) | (None, Some((kind, b)))) = (kinds[0], kinds[1]) else {
                return invalid("an update is a statusUpdate or an artifactUpdate");
            };
            match task(b["taskId"].as_str()) {
                Ok(id) => {
                    let event =
                        Value::Object([(kind.to_string(), b.clone())].into_iter().collect());
                    Step::Update { id, event }
                }
                Err(s) => s,
            }
        }
        m if m.ends_with("PushNotificationConfig") || m.ends_with("PushNotificationConfigs") => {
            refused(
                err::PUSH_UNSUPPORTED,
                "push notifications are not served: subscribe",
            )
        }
        m @ ("ListTasks" | "GetExtendedAgentCard") => {
            refused(err::UNSUPPORTED, &format!("{m} is not served"))
        }
        m => refused(err::METHOD_NOT_FOUND, &format!("Method not found: {m}")),
    }
}

/// Why an event does not apply to a task (`apply`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// The task ended in this state.
    Terminal(String),
    /// No task yet, and the event is not one.
    NoTask,
    /// A task's stream starts with its task, once.
    Again,
    /// A status that is no state, or submitted again.
    State(String),
    /// Not one of `StreamResponse`'s.
    Unknown,
}

/// `task` (None: its stream is empty) after `event`, or why it does not take it (model rule
/// `checked`).
pub fn apply(task: Option<&Value>, event: &Value) -> Result<Value, Refused> {
    let Some((kind, body)) = event
        .as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.iter().next())
    else {
        return Err(Refused::Unknown);
    };
    let Some(task) = task else {
        return match kind.as_str() {
            "task" if body.is_object() && state(body) == SUBMITTED => Ok(body.clone()),
            "task" => Err(Refused::State(state(body).into())),
            _ => Err(Refused::NoTask),
        };
    };
    if TERMINAL.contains(&state(task)) {
        return Err(Refused::Terminal(state(task).into()));
    }
    let mut t = task.clone();
    let push = |t: &mut Value, key: &str, v: Value| match t[key].as_array_mut() {
        Some(a) => a.push(v),
        None => t[key] = json!([v]),
    };
    match kind.as_str() {
        "task" => return Err(Refused::Again),
        "statusUpdate" => {
            let s = state(body);
            let known = TERMINAL.contains(&s) || INTERRUPTED.contains(&s) || s == WORKING;
            if !known {
                return Err(Refused::State(s.into()));
            }
            t["status"] = body["status"].clone();
        }
        "artifactUpdate" => {
            let a = &body["artifact"];
            let (Some(id), Some(parts)) = (a["artifactId"].as_str(), a["parts"].as_array()) else {
                return Err(Refused::Unknown);
            };
            let had = (t["artifacts"].as_array_mut())
                .and_then(|all| all.iter_mut().find(|x| x["artifactId"] == id));
            match had {
                Some(x) if body["append"] == true => {
                    // (a stored artifact has parts: `apply` took it with them)
                    let had = x["parts"].as_array().into_iter().flatten();
                    x["parts"] = had.chain(parts).cloned().collect();
                }
                Some(x) => *x = a.clone(),
                None => push(&mut t, "artifacts", a.clone()),
            }
        }
        "message" if body.is_object() => push(&mut t, "history", body.clone()),
        _ => return Err(Refused::Unknown),
    }
    Ok(t)
}

/// `task` after a stream's `events`: each one `apply` takes, in order (one it does not take
/// was stored by none of this door's writes, and is passed over).
pub fn fold<'a>(task: Option<Value>, events: impl IntoIterator<Item = &'a Value>) -> Option<Value> {
    (events.into_iter()).fold(task, |t, e| apply(t.as_ref(), e).ok().or(t))
}

/// The state of `task`.
pub fn state(task: &Value) -> &str {
    task["status"]["state"].as_str().unwrap_or_default()
}

/// Whether a stream to a client ends after `event`: a status (or task) that ends the task or
/// waits on its client.
pub fn ends(event: &Value) -> bool {
    let s = event.get("statusUpdate").or(event.get("task")).map(state);
    s.is_some_and(|s| TERMINAL.contains(&s) || INTERRUPTED.contains(&s))
}

/// `task` with only its last `history` messages, if a length was asked for.
pub fn trimmed(task: &Value, history: Option<u64>) -> Value {
    let mut t = task.clone();
    if let (Some(n), Some(h)) = (history, t.get_mut("history").and_then(Value::as_array_mut)) {
        let keep = (n as usize).min(h.len());
        h.drain(..h.len() - keep);
    }
    t
}

/// What a stream sends a client for `event`, an answer to request `id`: None for a message of
/// its client's (not sent back).
pub fn frame(id: &Value, event: &Value) -> Option<String> {
    if event.get("message").is_some() {
        return None;
    }
    let answer = json!({ "jsonrpc": "2.0", "id": id, "result": event });
    Some(format!("data: {answer}\n\n"))
}

/// The time `ms` after the epoch, as RFC 3339 in UTC, to the millisecond.
pub fn rfc3339(ms: u64) -> String {
    let t = chrono::DateTime::from_timestamp_millis(ms as i64).unwrap_or_default();
    t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// The message of a `SendMessage`, as stored: its task's id and context filled in (`task`:
/// the task it is sent to, if it names one).
pub fn stored_message(message: &Value, id: &str, task: Option<&Value>) -> Value {
    let mut m = message.clone();
    let given = message.get("contextId").filter(|c| c.is_string());
    let context = task.map(|t| &t["contextId"]).or(given).cloned();
    m["taskId"] = json!(id);
    m["contextId"] = context.unwrap_or(json!(id));
    m
}

/// The event that makes task `id` from `message` (stored as `stored_message` gives it) at
/// `ms`.
pub fn first_event(message: &Value, ms: u64) -> Value {
    json!({ "task": {
        "id": message["taskId"],
        "contextId": message["contextId"],
        "status": { "state": SUBMITTED, "timestamp": rfc3339(ms) },
        "history": [message],
    }})
}

/// The worker's event for `task`, from its `icecore.UpdateTask` (`event`, as `step` took it):
/// its ids filled in, and a status's time.
pub fn worker_event(task: &Value, event: &Value, ms: u64) -> Result<Value, String> {
    let Some((kind, b)) = event.as_object().and_then(|o| o.iter().next()) else {
        return Err("an update is a statusUpdate or an artifactUpdate".into());
    };
    let mut b = b.clone();
    if !b.is_object() {
        return Err(format!("{kind} is an object"));
    }
    match b.get("contextId").filter(|c| !c.is_null()) {
        None => b["contextId"] = task["contextId"].clone(),
        Some(c) if *c == task["contextId"] => {}
        Some(_) => return Err("contextId is the task's".into()),
    }
    b["taskId"] = task["id"].clone();
    match kind.as_str() {
        "statusUpdate" => {
            if !b["status"]["state"].is_string() {
                return Err("a statusUpdate's status has a state".into());
            }
            if b["status"].get("timestamp").is_none() {
                b["status"]["timestamp"] = json!(rfc3339(ms));
            }
        }
        _ => {
            let a = &b["artifact"];
            let id = a["artifactId"].as_str().is_some_and(|i| !i.is_empty());
            let parts = a["parts"].as_array().is_some_and(|p| !p.is_empty());
            if !id || !parts {
                return Err("an artifact has an artifactId and parts".into());
            }
        }
    }
    Ok(Value::Object([(kind.clone(), b)].into_iter().collect()))
}

/// The agent's card: served at `url`.
/// A2A (`PREFIX`) as a product of the door: the URL its cards name (`public_url`), and the
/// events a task holds at most (`TASK_EVENTS`; a field for its test).
pub struct A2a {
    pub(crate) public_url: Option<String>,
    pub(crate) events: u64,
}

impl A2a {
    pub fn new(cfg: &icecore_gateway::Config) -> anyhow::Result<A2a> {
        let public_url = public_url(cfg.public_url.as_deref())?;
        Ok(A2a {
            public_url,
            events: TASK_EVENTS,
        })
    }
}

impl icecore_gateway::http::Adapter for A2a {
    fn take(
        &self,
        door: &Arc<Http>,
        req: Request<Incoming>,
    ) -> Result<icecore_gateway::http::Answer, Request<Incoming>> {
        let Some((agent, card)) = route(req.uri().path()) else {
            return Err(req);
        };
        let door = door.clone();
        Ok(Box::pin(async move {
            crate::AgentDoor(door).a2a(agent, card, req).await
        }))
    }
}

/// `Config::public_url`, checked: an `http` or `https` URL with a host and no query, fragment
/// or credentials; without its last `/` (a card's path goes after it).
pub(crate) fn public_url(url: Option<&str>) -> anyhow::Result<Option<String>> {
    let Some(url) = url else { return Ok(None) };
    let u = reqwest::Url::parse(url);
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
        "public_url: {url:?} is not an http(s) URL (a host, and no query, fragment or credentials)"
    );
    Ok(Some(url.trim_end_matches('/').to_string()))
}

pub fn card(agent: &str, url: &str) -> Value {
    json!({
        "name": agent,
        "description": format!(
            "Tasks for the agent whose streams are under {agent}/: each task is a durable, \
             replicated stream, served by any gateway"
        ),
        "supportedInterfaces": [{ "url": url, "protocolBinding": "JSONRPC", "protocolVersion": VERSION }],
        "version": env!("CARGO_PKG_VERSION"),
        "capabilities": { "streaming": true, "pushNotifications": false },
        "securitySchemes": { "bearer": { "httpAuthSecurityScheme": { "scheme": "Bearer" } } },
        "securityRequirements": [{ "schemes": { "bearer": {} } }],
        "defaultInputModes": ["text/plain", "application/json"],
        "defaultOutputModes": ["text/plain", "application/json"],
        "skills": [],
    })
}

/// A door's refusal, as the error of the answer to request `id`: its status, and its body as
/// the error's data.
fn door_fail(id: &Value, Refusal(status, body): Refusal) -> Fail {
    let message = body["error"].as_str().unwrap_or("refused").to_string();
    Fail {
        data: body,
        ..fail(status.as_u16(), id, err::INTERNAL, message)
    }
}

/// Why a task does not take an event, as the error of the answer to request `id`.
fn refused_fail(id: &Value, why: Refused) -> Fail {
    match why {
        Refused::Terminal(s) => fail(200, id, err::UNSUPPORTED, format!("the task is {s}")),
        Refused::NoTask => fail(200, id, err::TASK_NOT_FOUND, "no such task"),
        why => fail(
            200,
            id,
            err::INVALID_PARAMS,
            format!("the task takes no such update: {why:?}"),
        ),
    }
}

/// 403, as the door's refusal: the key's scope does not take it.
fn forbidden(id: &Value, why: String) -> Fail {
    let body = icecore_gateway::http::refusal_body(StatusCode::FORBIDDEN, &why);
    door_fail(id, Refusal(StatusCode::FORBIDDEN, body))
}

fn not_found(id: &Value) -> Fail {
    fail(200, id, err::TASK_NOT_FOUND, "no such task")
}

/// The HTTP answer of a refused request.
fn answer(f: &Fail) -> Response<Body> {
    let status = StatusCode::from_u16(f.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    answer_json(status, refusal(f))
}

/// Whether a write lost to a write between (read again) or to another claim (claim again):
/// a refusal of one of these codes (each is a 409's alone).
fn again(r: &Refusal) -> bool {
    let lost = [code::SEQ_MISMATCH, code::FENCED, code::RECLAIM];
    lost.iter().any(|c| r.1["code"] == *c)
}

/// `message`'s place in `task`'s history.
fn had<'a>(task: &'a Value, message_id: &Value) -> Option<&'a Value> {
    let history = task["history"].as_array()?;
    history.iter().find(|m| m["messageId"] == *message_id)
}

/// A stream to a client (`SendStreamingMessage`, `SubscribeToTask`), or a blocking send's wait:
/// the task as it stands, then each update its stream takes, until one ends it or asks for
/// input.
struct Follow {
    door: Arc<Http>,
    tenant: Arc<Tenant>,
    stream: String,
    /// The request it answers.
    id: Value,
    cursor: String,
    pub(crate) task: Value,
    /// The task as it stood when the stream started, to be sent first.
    first: Option<String>,
    ended: bool,
    /// Its last wait ended with a batch (`Http::wait_live`).
    woke: bool,
    _place: (
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    ),
}

impl Follow {
    /// The next bytes to the client: the task first, then the frames of the updates of one
    /// read, or a comment when nothing came for a while. None: it ended.
    async fn next(&mut self) -> Option<String> {
        if self.ended {
            return None;
        }
        if let Some(first) = self.first.take() {
            self.ended = TERMINAL.contains(&state(&self.task));
            return Some(first);
        }
        loop {
            let read = (self.door).read_as(&self.tenant, &self.stream, &self.cursor, READ_BYTES);
            let (events, next) = match read.await {
                Ok(read) => read,
                Err(r) => {
                    self.ended = true;
                    let f = refusal(&door_fail(&self.id, r));
                    return Some(format!("event: error\ndata: {f}\n\n"));
                }
            };
            let mut out = String::new();
            for e in &events {
                let Ok(event) = serde_json::from_slice::<Value>(&e.payload) else {
                    continue;
                };
                let Ok(task) = apply(Some(&self.task), &event) else {
                    continue;
                };
                self.task = task;
                out.extend(frame(&self.id, &event));
                if ends(&event) {
                    self.ended = true;
                    return Some(out);
                }
            }
            self.cursor = next;
            if !out.is_empty() {
                self.woke = false;
                return Some(out);
            }
            let from = self.door.reader(&self.stream, &self.cursor).ok()?;
            let (door, wait) = (&self.door, self.door.keep_alive);
            if let Some(comment) =
                (door.wait_live(&self.stream, from.cursor(), wait, &mut self.woke)).await
            {
                return Some(comment);
            }
        }
    }
}

impl crate::AgentDoor {
    /// `/a2a/<agent>` and its card (the module's header): the tenant's token, the method, the
    /// body and its version, then the request, stepped (`step`) and served on the tenant's
    /// behalf.
    pub(crate) async fn a2a(
        &self,
        agent: String,
        card: bool,
        req: Request<Incoming>,
    ) -> Result<Response<Body>, Refusal> {
        let tenant = self.tenant(&req).await?;
        // (a task is an owned stream; one under `<tenant>/agents/` is raw and owned by no one)
        if icecore_gateway::http::raw_stream(&task_stream(&agent, "")) {
            let why = format!(
                "{agent}: an A2A agent's tasks are owned streams, and one under <tenant>/agents/ \
                 is raw and owned by no one: name the agent elsewhere, as <tenant>/a2a/<name>"
            );
            return icecore_gateway::http::refuse(StatusCode::BAD_REQUEST, why);
        }
        let allowed = if card { Method::GET } else { Method::POST };
        if *req.method() != allowed {
            let mut r = answer_json(
                StatusCode::METHOD_NOT_ALLOWED,
                json!({ "error": format!("{allowed} only"), "code": code::ERROR }),
            );
            (r.headers_mut()).insert(ALLOW, allowed.as_str().parse().expect("a header"));
            return Ok(r);
        }
        if card {
            if !tenant.cfg.writes(&task_stream(&agent, "")) {
                return icecore_gateway::http::refuse(
                    StatusCode::FORBIDDEN,
                    format!("forbidden: {agent}"),
                );
            }
            // (the gateway's public URL; else the Host, a host and a port alone, with the
            // scheme the door listens with: a gateway behind a proxy that ends TLS is given
            // its `public_url`)
            let base = match &self.part::<A2a>().public_url {
                Some(base) => base.clone(),
                None => {
                    let host = req.headers().get(HOST).and_then(|h| h.to_str().ok());
                    let host = host.filter(|h| {
                        !h.contains('@') && h.parse::<hyper::http::uri::Authority>().is_ok()
                    });
                    let Some(host) = host else {
                        let why = "a card names its Host: a host and a port alone";
                        return icecore_gateway::http::refuse(StatusCode::BAD_REQUEST, why);
                    };
                    let scheme = if self.tls.is_some() { "https" } else { "http" };
                    format!("{scheme}://{host}")
                }
            };
            let url = format!("{base}{PREFIX}{}", percent_encode(&agent));
            return Ok(answer_json(StatusCode::OK, self::card(&agent, &url)));
        }
        let version = req.headers().get("a2a-version");
        let version = version.map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned());
        let body = (self.body_of(req, "an A2A request", crate::mcp::MAX_BODY)).await?;
        let call = match parse(&body) {
            Ok(call) => call,
            Err(f) => return Ok(answer(&f)),
        };
        let id = call.id.clone();
        if !version_ok(version.as_deref()) {
            let why = format!(
                "A2A-Version {}: this door serves {VERSION}",
                version.unwrap_or_default()
            );
            return Ok(answer(&fail(200, &id, err::VERSION, why)));
        }
        let served = match step(&call) {
            Step::Fail(f) => Err(f),
            Step::Get { id: task, history } => {
                let read = self.a2a_read(&tenant, &task_stream(&agent, &task)).await;
                match read.map_err(|r| door_fail(&id, r)) {
                    Ok((Some(t), _)) => Ok(trimmed(&t, history)),
                    Ok((None, _)) => Err(not_found(&id)),
                    Err(f) => Err(f),
                }
            }
            Step::Cancel { id: task } => {
                let stream = task_stream(&agent, &task);
                self.a2a_write(&tenant, &stream, true, &id, |t| {
                    let t = t.ok_or_else(|| not_found(&id))?;
                    if TERMINAL.contains(&state(t)) {
                        let why = format!("the task is {}", state(t));
                        return Err(fail(200, &id, err::NOT_CANCELABLE, why));
                    }
                    let canceled =
                        json!({ "taskId": t["id"], "status": { "state": "TASK_STATE_CANCELED" } });
                    let update = json!({ "statusUpdate": canceled });
                    let e = worker_event(t, &update, icecore_client::now_ms()).expect("a status");
                    Ok(Some(e))
                })
                .await
            }
            // (the worker's: a key that reads the inbox, which no client's key need)
            Step::Update { .. } if !tenant.cfg.reads(&inbox(&agent)) => {
                let why = format!("forbidden: {}: the worker's key reads it", inbox(&agent));
                Err(forbidden(&id, why))
            }
            Step::Update { id: task, event } => {
                let stream = task_stream(&agent, &task);
                self.a2a_write(&tenant, &stream, true, &id, |t| {
                    let t = t.ok_or_else(|| not_found(&id))?;
                    match worker_event(t, &event, icecore_client::now_ms()) {
                        Ok(e) => Ok(Some(e)),
                        Err(why) => Err(fail(200, &id, err::INVALID_PARAMS, why)),
                    }
                })
                .await
            }
            Step::Subscribe { id: task } => {
                let stream = task_stream(&agent, &task);
                match (self.a2a_follow(&tenant, stream, &id, Some(DEFAULT_HISTORY))).await {
                    Ok(f) if TERMINAL.contains(&state(&f.task)) => {
                        let why = format!("the task is {}: nothing more comes", state(&f.task));
                        Err(fail(200, &id, err::UNSUPPORTED, why))
                    }
                    f => return Ok(f.map_or_else(|f| answer(&f), sse)),
                }
            }
            Step::Send {
                message,
                stream,
                now,
                history,
            } => match self.a2a_message(&tenant, &agent, &message, &id).await {
                Err(f) => Err(f),
                Ok(t) => {
                    let at = task_stream(&agent, t["id"].as_str().unwrap_or_default());
                    if stream {
                        let f = self.a2a_follow(&tenant, at, &id, history).await;
                        return Ok(f.map_or_else(|f| answer(&f), sse));
                    }
                    let done = now || ends(&json!({ "task": t }));
                    let t = match done {
                        true => Ok(t),
                        false => self.a2a_wait(&tenant, at, &id).await,
                    };
                    t.map(|t| json!({ "task": trimmed(&t, history) }))
                }
            },
        };
        Ok(match served {
            Ok(v) => answer_json(
                StatusCode::OK,
                json!({ "jsonrpc": "2.0", "id": id, "result": v }),
            ),
            Err(f) => answer(&f),
        })
    }

    /// The task `stream` holds (None: none), read as its readers read it, and the position
    /// after it.
    async fn a2a_read(
        &self,
        tenant: &Tenant,
        stream: &str,
    ) -> Result<(Option<Value>, String), Refusal> {
        let (events, cursor) = self.read_whole_as(tenant, stream, READ_BYTES).await?;
        let parsed = events
            .iter()
            .filter_map(|e| serde_json::from_slice(&e.payload).ok());
        Ok((fold(None, &parsed.collect::<Vec<Value>>()), cursor))
    }

    /// The task `stream` holds, read by this door's owner of it at `epoch`, and the sequence
    /// number its next event takes.
    /// Limitation: a write reads the whole task (O(n²) for a task of n events); a fold kept by
    /// the owner, at its sequence number, if tasks run to thousands of updates
    async fn a2a_fold(
        &self,
        tenant: &Tenant,
        stream: &str,
        epoch: u64,
    ) -> Result<(Option<Value>, u64), Refusal> {
        let (mut task, mut from) = (None, 0);
        loop {
            let (page, bytes) = self.owned_read(stream, epoch, from, READ_BYTES).await?;
            tenant.meter(Use::ReadBytes, bytes);
            let next = page["next_seq"].as_u64().unwrap_or_default();
            let events = page["events"].as_array().cloned().unwrap_or_default();
            let parsed = events
                .iter()
                .filter_map(|e| serde_json::from_slice(&event_body(e)?).ok());
            task = fold(task, &parsed.collect::<Vec<Value>>());
            from = events
                .last()
                .and_then(|e| e["seq"].as_u64())
                .map_or(from, |s| s + 1);
            if events.is_empty() || from >= next {
                return Ok((task, next));
            }
        }
    }

    /// Writes task `stream` as `decide` says on the task as read (None: nothing to write; Err:
    /// refused), as the stream's owner, at the sequence number the read ended at (model rule
    /// `cas`): lost to a write between, it reads and decides again; to another claim, it
    /// claims again. What the task takes is `apply`'s (rule `checked`). `exists`: a task that
    /// must be there, whose stream is not claimed if it is not. The task after.
    async fn a2a_write(
        &self,
        tenant: &Tenant,
        stream: &str,
        exists: bool,
        id: &Value,
        mut decide: impl FnMut(Option<&Value>) -> Result<Option<Value>, Fail>,
    ) -> Result<Value, Fail> {
        let failed = |r| door_fail(id, r);
        // (the scope first: a held stream is read below with no claim, which would check it)
        if !tenant.cfg.writes(stream) {
            return Err(forbidden(id, format!("forbidden: {stream}")));
        }
        for _ in 0..WRITE_TRIES {
            let epoch = match self.held_epoch(stream) {
                Some(epoch) => epoch,
                None => {
                    if exists
                        && self
                            .a2a_read(tenant, stream)
                            .await
                            .map_err(failed)?
                            .0
                            .is_none()
                    {
                        return Err(not_found(id));
                    }
                    let claim = self.claim_as(tenant, stream).await.map_err(failed)?;
                    claim["epoch"].as_u64().unwrap_or_default()
                }
            };
            // (Ok: answered, or refused for what the task is; Err: the door's refusal)
            let tried = async {
                let (task, next) = self.a2a_fold(tenant, stream, epoch).await?;
                let event = match decide(task.as_ref()) {
                    Ok(Some(event)) => event,
                    Ok(None) => return Ok(task.ok_or_else(|| not_found(id))),
                    Err(f) => return Ok(Err(f)),
                };
                // (past its bound a task takes only the status that ends it: it can always end)
                let ending = TERMINAL.contains(&state(&event["statusUpdate"]));
                if next + 1 >= self.part::<A2a>().events && !ending {
                    let why = format!("the task holds {next} events: it takes only its end");
                    return Ok(Err(fail(200, id, err::INVALID_PARAMS, why)));
                }
                let after = match apply(task.as_ref(), &event) {
                    Ok(after) => after,
                    Err(why) => return Ok(Err(refused_fail(id, why))),
                };
                let body = event.to_string();
                // (answered once readers read it, `owner_answer`: a `GetTask` after the answer,
                // or a stream from any gateway, has it)
                (self.owned_as(tenant, stream, epoch, Some(next), body.as_bytes(), false)).await?;
                Ok(Ok(after))
            };
            match tried.await {
                Ok(answered) => return answered,
                Err(r) if again(&r) => continue,
                Err(r) => return Err(failed(r)),
            }
        }
        let why = "the task took too many writes at once: try again";
        Err(fail(503, id, err::INTERNAL, why))
    }

    /// `SendMessage`'s write: the task `message` makes (its id is the message's, model rule
    /// `derived`), or the one it names, takes it, unless it holds it already (sent again);
    /// then it is queued for the worker: after the task's stream (rule `stored_first`), and
    /// again when sent again (rule `requeue`). The task.
    async fn a2a_message(
        &self,
        tenant: &Tenant,
        agent: &str,
        message: &Value,
        id: &Value,
    ) -> Result<Value, Fail> {
        let of = message["taskId"].as_str();
        let task = match of {
            Some(t) if is_task_id(t) => t.to_string(),
            Some(_) => return Err(not_found(id)),
            None => task_id(message["messageId"].as_str().unwrap_or_default()),
        };
        let mid = &message["messageId"];
        let stream = task_stream(agent, &task);
        // (the inbox is written for the client, as its task is: within the task's scope,
        // which `a2a_write` checks first)
        let t = self
            .a2a_write(tenant, &stream, of.is_some(), id, |t| {
                let invalid = |why: &str| Err(fail(200, id, err::INVALID_PARAMS, why));
                let Some(t) = t else {
                    let first = first_event(
                        &stored_message(message, &task, None),
                        icecore_client::now_ms(),
                    );
                    return Ok(Some(first));
                };
                let stored = stored_message(message, &task, of.map(|_| t));
                if let Some(had) = had(t, mid) {
                    return match *had == stored {
                        true => Ok(None),
                        false => invalid("the task holds another message of this messageId"),
                    };
                }
                let context = message["contextId"].as_str();
                if of.is_none() || context.is_some_and(|c| t["contextId"] != c) {
                    return invalid("the message is of another context than its task");
                }
                Ok(Some(json!({ "message": stored })))
            })
            .await?;
        let stored = had(&t, mid).cloned().unwrap_or_default();
        let dedup = format!("{task}:{}", mid.as_str().unwrap_or_default());
        let queued = json!({ "id": dedup, "message": stored }).to_string();
        let inbox = inbox(agent);
        (self.append_for(tenant, &inbox, queued.into(), false).await)
            .map_err(|r| door_fail(id, r))?;
        Ok(t)
    }

    /// A stream to request `id`'s client of task `stream` (`Follow`), from the task as it
    /// stands, in a place among the tenant's tails and the door's.
    async fn a2a_follow(
        &self,
        tenant: &Arc<Tenant>,
        stream: String,
        id: &Value,
        history: Option<u64>,
    ) -> Result<Follow, Fail> {
        let place = self.tail_place(tenant).map_err(|r| door_fail(id, r))?;
        let (task, cursor) =
            (self.a2a_read(tenant, &stream).await).map_err(|r| door_fail(id, r))?;
        let task = task.ok_or_else(|| not_found(id))?;
        let first = frame(id, &json!({ "task": trimmed(&task, history) }));
        Ok(Follow {
            door: self.0.clone(),
            tenant: tenant.clone(),
            stream,
            id: id.clone(),
            cursor,
            task,
            first,
            ended: false,
            woke: false,
            _place: place,
        })
    }

    /// A blocking `SendMessage`'s wait: task `stream` once it ends or asks for input, or as
    /// it stands after `MAX_WAIT`.
    async fn a2a_wait(
        &self,
        tenant: &Arc<Tenant>,
        stream: String,
        id: &Value,
    ) -> Result<Value, Fail> {
        let mut f = self.a2a_follow(tenant, stream, id, None).await?;
        let _ = tokio::time::timeout(MAX_WAIT, async { while f.next().await.is_some() {} }).await;
        Ok(f.task)
    }
}

/// The answer that streams `follow` to its client, as SSE.
fn sse(follow: Follow) -> Response<Body> {
    let frames = futures_util::stream::unfold(follow, |mut f| async move {
        let chunk = f.next().await?;
        Some((Ok::<_, Infallible>(Frame::data(Bytes::from(chunk))), f))
    });
    let mut r = Response::new(BodyExt::boxed(StreamBody::new(frames)));
    let h = r.headers_mut();
    h.insert(CONTENT_TYPE, "text/event-stream".parse().expect("a header"));
    h.insert("cache-control", "no-store".parse().expect("a header"));
    r
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn msg(id: &str) -> Value {
        json!({"messageId": id, "role": "ROLE_USER", "parts": [{"text": "hi"}]})
    }

    fn task(state: &str) -> Value {
        json!({"id": "t", "contextId": "c", "status": {"state": state}, "history": [msg("m")]})
    }

    fn status(state: &str) -> Value {
        json!({"statusUpdate": {"taskId": "t", "contextId": "c", "status": {"state": state}}})
    }

    fn artifact(id: &str, text: &str, append: bool) -> Value {
        json!({"artifactUpdate": {"taskId": "t", "contextId": "c", "append": append,
            "artifact": {"artifactId": id, "parts": [{"text": text}]}}})
    }

    /// An event of any kind a stream may hold, and some it may not.
    fn event() -> impl Strategy<Value = Value> {
        let states = prop::sample::select(vec![
            SUBMITTED,
            WORKING,
            "TASK_STATE_COMPLETED",
            "TASK_STATE_FAILED",
            "TASK_STATE_CANCELED",
            "TASK_STATE_REJECTED",
            "TASK_STATE_INPUT_REQUIRED",
            "TASK_STATE_AUTH_REQUIRED",
            "TASK_STATE_UNSPECIFIED",
            "working",
        ]);
        prop_oneof![
            states.clone().prop_map(|s| json!({"task": task(s)})),
            states.prop_map(status),
            ("[ab]", "[xy]", any::<bool>()).prop_map(|(i, t, a)| artifact(&i, &t, a)),
            "[mn][0-9]".prop_map(|m| json!({"message": msg(&m)})),
            Just(json!({"other": {}})),
            Just(json!(7)),
        ]
    }

    /// The reference: what a task is after each event, by A2A's rules as this door reads
    /// them, kept apart from the JSON.
    #[derive(Debug, Default)]
    struct Reference {
        exists: bool,
        state: String,
        /// Each artifact's id and the texts of its parts.
        artifacts: Vec<(String, Vec<String>)>,
        history: usize,
    }

    impl Reference {
        /// Whether it takes `e`; if it does, it changes.
        fn step(&mut self, e: &Value) -> bool {
            let valid = |s: &str| {
                s.starts_with("TASK_STATE_") && s != "TASK_STATE_UNSPECIFIED" && s != SUBMITTED
            };
            if let Some(t) = e.get("task") {
                if self.exists || state(t) != SUBMITTED {
                    return false;
                }
                (self.exists, self.state, self.history) = (true, state(t).into(), 1);
                return true;
            }
            if !self.exists || TERMINAL.contains(&self.state.as_str()) {
                return false;
            }
            if let Some(u) = e.get("statusUpdate") {
                let s = state(u);
                if !valid(s) {
                    return false;
                }
                self.state = s.into();
                return true;
            }
            if let Some(u) = e.get("artifactUpdate") {
                let a = &u["artifact"];
                let id = a["artifactId"].as_str().unwrap().to_string();
                let text = a["parts"][0]["text"].as_str().unwrap().to_string();
                match self.artifacts.iter_mut().find(|x| x.0 == id) {
                    Some(x) if u["append"] == true => x.1.push(text),
                    Some(x) => x.1 = vec![text],
                    None => self.artifacts.push((id, vec![text])),
                }
                return true;
            }
            if e.get("message").is_some() {
                self.history += 1;
                return true;
            }
            false
        }
    }

    proptest! {
        /// Why: a task is its stream's fold, so what `apply` takes and what it makes of the
        /// task decides every answer: after every event it agrees with the reference, takes
        /// nothing after a terminal state (model `TerminalIsFinal`) and no second task or
        /// submitted status (`SubmittedFirst`), and `fold` is `apply` over the events.
        #[test]
        fn apply_agrees_with_the_reference_after_every_event(
            events in prop::collection::vec(event(), 0..24)
        ) {
            let (mut r, mut t): (Reference, Option<Value>) = Default::default();
            let mut taken = vec![];
            for e in &events {
                let took = r.step(e);
                match apply(t.as_ref(), e) {
                    Ok(next) => {
                        prop_assert!(took, "took {e} on {t:?}");
                        t = Some(next);
                        taken.push(e.clone());
                    }
                    Err(why) => {
                        prop_assert!(!took, "refused {e} on {t:?}: {why:?}");
                        // (a terminal task says so to any of `StreamResponse`'s events)
                        let known = ["task", "statusUpdate", "artifactUpdate", "message"]
                            .iter()
                            .any(|k| e.get(k).is_some());
                        if let Some(t) = &t && TERMINAL.contains(&state(t)) && known {
                            prop_assert_eq!(why, Refused::Terminal(state(t).into()));
                        }
                    }
                }
                let Some(t) = &t else { continue };
                prop_assert_eq!(state(t), r.state.as_str());
                prop_assert_eq!(t["history"].as_array().map_or(0, Vec::len), r.history);
                let arts: Vec<(String, Vec<String>)> = t["artifacts"]
                    .as_array()
                    .map(|a| a.iter().map(|a| (
                        a["artifactId"].as_str().unwrap().to_string(),
                        a["parts"].as_array().unwrap().iter()
                            .map(|p| p["text"].as_str().unwrap().to_string()).collect(),
                    )).collect())
                    .unwrap_or_default();
                prop_assert_eq!(&arts, &r.artifacts);
            }
            prop_assert_eq!(fold(None, &events), t.clone());
            prop_assert_eq!(fold(None, &taken), t);
        }

        /// Why: the id is the stream's last name and the message's identity (model rule
        /// `derived`): the same message is the same task, two messages two tasks, and the id
        /// is one `is_task_id` takes, safe in a stream's name.
        #[test]
        fn a_task_s_id_is_its_message_s(a in ".{0,40}", b in ".{0,40}") {
            prop_assert_eq!(task_id(&a), task_id(&a));
            prop_assert!(is_task_id(&task_id(&a)));
            prop_assert_eq!(task_id(&a) == task_id(&b), a == b);
            prop_assert!(named(task_stream("acme/agent", &task_id(&a))).is_some());
        }

        /// Why: an id from a client names a stream: only one `task_id` gives is taken, so no
        /// id reaches another stream (`../`, a `/`, an upper-case twin).
        #[test]
        fn only_a_task_id_is_one(s in "[0-9a-fA-F/.]{0,40}") {
            let ok = s.len() == 32 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
            prop_assert_eq!(is_task_id(&s), ok);
        }

        /// Why: a request is whatever bytes come: none panics the door, and each is a call
        /// or refused as JSON-RPC says.
        #[test]
        fn any_bytes_are_a_call_or_refused(body in prop::collection::vec(any::<u8>(), 0..64)) {
            if let Err(f) = parse(&body) {
                prop_assert!([err::PARSE, err::INVALID_REQUEST].contains(&f.code));
            }
        }

        /// Why: a status's time is RFC 3339, as A2A's `Timestamp` is in JSON: each day of
        /// four centuries (leap years, and the century rule) against counting the days.
        #[test]
        fn a_time_is_rfc_3339(days in 0u64..146_097, ms in 0u64..86_400_000) {
            let (mut y, mut m, mut left) = (1970u64, 1u64, days);
            loop {
                let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
                let len = [31, if leap { 29 } else { 28 }, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m as usize - 1];
                if left < len { break; }
                left -= len;
                (y, m) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
            }
            let want = format!(
                "{y:04}-{m:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
                left + 1, ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60, ms % 1000
            );
            prop_assert_eq!(rfc3339(days * 86_400_000 + ms), want);
        }
    }

    /// A JSON-RPC envelope's parts, each absent or of a kind a client may send.
    fn envelope() -> impl Strategy<Value = Vec<u8>> {
        let part = |vs: Vec<Option<Value>>| proptest::sample::select(vs);
        let jsonrpc = part(vec![
            None,
            Some(json!("2.0")),
            Some(json!("1.0")),
            Some(json!(2)),
        ]);
        let id = part(vec![
            None,
            Some(json!("s")),
            Some(json!(7)),
            Some(json!(null)),
            Some(json!({})),
        ]);
        let method = part(vec![None, Some(json!("ping")), Some(json!(5))]);
        let params = part(vec![
            None,
            Some(json!({})),
            Some(json!({"k": 1})),
            Some(json!([])),
            Some(json!(3)),
        ]);
        let whole = (jsonrpc, id, method, params).prop_map(|(j, i, m, p)| {
            let fields = [("jsonrpc", j), ("id", i), ("method", m), ("params", p)];
            let o: serde_json::Map<_, _> = (fields.into_iter())
                .filter_map(|(k, v)| Some((k.to_string(), v?)))
                .collect();
            serde_json::to_vec(&o).unwrap()
        });
        prop_oneof![
            8 => whole,
            1 => proptest::sample::select(vec![b"{".to_vec(), b"[]".to_vec(), b"3".to_vec()]),
        ]
    }

    proptest! {
        /// Why: MCP and A2A take one JSON-RPC 2.0 envelope (`mcp::envelope`), and a client
        /// of either is answered by the same rules: a request is one object of version 2.0,
        /// whose id is a string or a number (an MCP notification has none), with a method and
        /// an object of params; a refusal names the request's id where it has a valid one.
        /// Each of the two doors' parsers agrees with this reference on any envelope (failed
        /// first: MCP's refusal of a version other than 2.0 named no id).
        #[test]
        fn mcp_and_a2a_parse_one_json_rpc_envelope(body in envelope()) {
            let want = |notify: bool| -> Result<(Option<Value>, String, Value), (i64, Value)> {
                let Ok(v) = serde_json::from_slice::<Value>(&body) else {
                    return Err((err::PARSE, Value::Null));
                };
                let Some(m) = v.as_object() else {
                    return Err((err::INVALID_REQUEST, Value::Null));
                };
                let id = m.get("id").filter(|i| i.is_string() || i.is_number()).cloned();
                let refused = Err((err::INVALID_REQUEST, id.clone().unwrap_or(Value::Null)));
                let params = m.get("params").cloned().unwrap_or(json!({}));
                match (m.get("jsonrpc"), m.get("method").and_then(Value::as_str)) {
                    (Some(j), Some(method)) if j == "2.0" && params.is_object()
                        && (id.is_some() || (notify && !m.contains_key("id"))) =>
                    {
                        Ok((id, method.into(), params))
                    }
                    _ => refused,
                }
            };
            let a2a = parse(&body).map(|c| (Some(c.id), c.method, c.params));
            prop_assert_eq!(a2a.map_err(|f| (f.code, f.id)), want(false));
            let mcp = crate::mcp::parse(|_| None, &body).map(|r| (r.id, r.method, r.params));
            prop_assert_eq!(mcp.map_err(|f| (f.code, f.id)), want(true));
        }
    }

    /// Why: each request is a call, or the refusal JSON-RPC 2.0 names.
    #[test]
    fn a_request_is_one_json_rpc_object_with_an_id_and_a_method() {
        let ok = parse(br#"{"jsonrpc":"2.0","id":"x","method":"GetTask","params":{"id":"a"}}"#);
        let want = Call {
            id: json!("x"),
            method: "GetTask".into(),
            params: json!({"id": "a"}),
        };
        assert_eq!(ok, Ok(want));
        let no_params = parse(br#"{"jsonrpc":"2.0","id":1,"method":"GetTask"}"#).unwrap();
        assert_eq!(no_params.params, json!({}));
        let refused: [(&[u8], i64, Value); 8] = [
            (b"{", err::PARSE, Value::Null),
            (b"[]", err::INVALID_REQUEST, Value::Null),
            (br#"{"id":1,"method":"m"}"#, err::INVALID_REQUEST, json!(1)),
            (
                br#"{"jsonrpc":"1.0","id":1,"method":"m"}"#,
                err::INVALID_REQUEST,
                json!(1),
            ),
            (
                br#"{"jsonrpc":"2.0","method":"m"}"#,
                err::INVALID_REQUEST,
                Value::Null,
            ),
            (
                br#"{"jsonrpc":"2.0","id":{},"method":"m"}"#,
                err::INVALID_REQUEST,
                Value::Null,
            ),
            (
                br#"{"jsonrpc":"2.0","id":2}"#,
                err::INVALID_REQUEST,
                json!(2),
            ),
            (
                br#"{"jsonrpc":"2.0","id":2,"method":"m","params":[]}"#,
                err::INVALID_REQUEST,
                json!(2),
            ),
        ];
        for (body, code, id) in refused {
            let f = parse(body).unwrap_err();
            assert_eq!((f.code, f.id, f.status), (code, id, 400), "{body:?}");
        }
    }

    /// Why: the path names the agent: a prefix the door takes, with room under it for its
    /// streams, or its card.
    #[test]
    fn a_path_names_an_agent_or_its_card() {
        assert_eq!(route("/a2a/acme/echo"), Some(("acme/echo".into(), false)));
        assert_eq!(
            route("/a2a/acme/e%20cho/.well-known/agent-card.json"),
            Some(("acme/e cho".into(), true))
        );
        assert_eq!(route("/a2a/"), None);
        assert_eq!(route("/a2a/.well-known/agent-card.json"), None);
        assert_eq!(route("/a2a/__x"), None);
        assert_eq!(route("/a2a/a%zz"), None);
        assert_eq!(route("/mcp"), None);
        let room = icecore_gateway::http::MAX_NAME - "/tasks/".len() - 32;
        assert!(route(&format!("/a2a/{}", "a".repeat(room))).is_some());
        assert_eq!(route(&format!("/a2a/{}", "a".repeat(room + 1))), None);
    }

    /// Why: a client of another version is told so (`-32009`); 1.0, of any patch, or none
    /// (curl, a worker), is served.
    #[test]
    fn version_one_zero_or_none_is_served() {
        for v in [None, Some("1.0"), Some("1.0.3")] {
            assert!(version_ok(v), "{v:?}");
        }
        for v in [
            Some("0.3"),
            Some("1.1"),
            Some("2.0"),
            Some("1.00"),
            Some(""),
            Some("1"),
            Some("1.0."),
            Some("1.0.x"),
        ] {
            assert!(!version_ok(v), "{v:?}");
        }
    }

    /// Why: each method is the step it says, its params checked; what this door does not
    /// serve is refused with A2A's code for it.
    #[test]
    fn each_method_is_its_step() {
        let call = |method: &str, params: Value| Call {
            id: json!(1),
            method: method.into(),
            params,
        };
        let code = |s: Step| match s {
            Step::Fail(f) => (f.status, f.code),
            s => panic!("{s:?}"),
        };
        let m = msg("m1");
        let send =
            json!({"message": m, "configuration": {"returnImmediately": true, "historyLength": 2}});
        assert_eq!(
            step(&call("SendMessage", send)),
            Step::Send {
                message: m.clone(),
                stream: false,
                now: true,
                history: Some(2)
            }
        );
        // (no length asked for: the last `DEFAULT_HISTORY` messages)
        assert_eq!(
            step(&call("SendStreamingMessage", json!({"message": m}))),
            Step::Send {
                message: m.clone(),
                stream: true,
                now: false,
                history: Some(DEFAULT_HISTORY)
            }
        );
        assert_eq!(
            step(&call("GetTask", json!({"id": task_id("m1")}))),
            Step::Get {
                id: task_id("m1"),
                history: Some(DEFAULT_HISTORY)
            }
        );
        for bad in [
            json!({}),
            json!({"message": {"role": "ROLE_USER", "parts": [{"text": "x"}]}}),
            json!({"message": {"messageId": "", "role": "ROLE_USER", "parts": [{"text": "x"}]}}),
            json!({"message": {"messageId": "m", "role": "ROLE_USER", "parts": []}}),
            json!({"message": {"messageId": "m", "role": "ROLE_AGENT", "parts": [{"text": "x"}]}}),
            json!({"message": {"messageId": "m", "role": "ROLE_USER", "parts": [{"text": "x"}], "taskId": 5}}),
            json!({"message": m, "configuration": {"historyLength": -1}}),
        ] {
            assert_eq!(
                code(step(&call("SendMessage", bad.clone()))),
                (200, err::INVALID_PARAMS),
                "{bad}"
            );
        }
        let id = task_id("m1");
        assert_eq!(
            step(&call("GetTask", json!({"id": id, "historyLength": 0}))),
            Step::Get {
                id: id.clone(),
                history: Some(0)
            }
        );
        assert_eq!(
            step(&call("CancelTask", json!({"id": id}))),
            Step::Cancel { id: id.clone() }
        );
        assert_eq!(
            step(&call("SubscribeToTask", json!({"id": id}))),
            Step::Subscribe { id: id.clone() }
        );
        let bad_length = json!({"id": id, "historyLength": -1});
        assert_eq!(
            code(step(&call("GetTask", bad_length))),
            (200, err::INVALID_PARAMS)
        );
        for m in ["GetTask", "CancelTask", "SubscribeToTask"] {
            assert_eq!(
                code(step(&call(m, json!({"id": "../x"})))),
                (200, err::TASK_NOT_FOUND),
                "{m}"
            );
            assert_eq!(
                code(step(&call(m, json!({})))),
                (200, err::INVALID_PARAMS),
                "{m}"
            );
        }
        let su = status(WORKING);
        assert_eq!(
            step(&call(
                UPDATE,
                json!({"statusUpdate": {"taskId": id, "status": {"state": WORKING}}})
            )),
            Step::Update {
                id: id.clone(),
                event: json!({"statusUpdate": {"taskId": id, "status": {"state": WORKING}}})
            }
        );
        // (the task an update names is its own: one of no task, or two kinds at once, is not one)
        assert_eq!(code(step(&call(UPDATE, su))), (200, err::TASK_NOT_FOUND));
        for bad in [
            json!({}),
            json!({"statusUpdate": {"taskId": id}, "artifactUpdate": {"taskId": id}}),
        ] {
            assert_eq!(
                code(step(&call(UPDATE, bad.clone()))),
                (200, err::INVALID_PARAMS),
                "{bad}"
            );
        }
        assert_eq!(
            code(step(&call("CreateTaskPushNotificationConfig", json!({})))),
            (200, err::PUSH_UNSUPPORTED)
        );
        assert_eq!(
            code(step(&call("ListTasks", json!({})))),
            (200, err::UNSUPPORTED)
        );
        assert_eq!(
            code(step(&call("message/send", json!({})))),
            (200, err::METHOD_NOT_FOUND)
        );
    }

    /// Why: a stream to a client ends where A2A's does (a terminal or interrupted status),
    /// and sends each update as the answer to its request, but not the client's own messages.
    #[test]
    fn a_stream_frames_updates_and_ends_where_the_task_waits_or_ends() {
        for s in TERMINAL.iter().chain(&INTERRUPTED) {
            assert!(ends(&status(s)), "{s}");
            assert!(ends(&json!({"task": task(s)})), "{s}");
        }
        for s in [SUBMITTED, WORKING] {
            assert!(!ends(&status(s)), "{s}");
            assert!(!ends(&json!({"task": task(s)})), "{s}");
        }
        assert!(!ends(&artifact("a", "x", false)));
        assert!(!ends(&json!({"message": msg("m")})));
        let f = frame(&json!(7), &status(WORKING)).unwrap();
        let data: Value =
            serde_json::from_str(f.strip_prefix("data: ").unwrap().trim_end()).unwrap();
        assert!(f.ends_with("\n\n"));
        assert_eq!(
            data,
            json!({"jsonrpc": "2.0", "id": 7, "result": status(WORKING)})
        );
        assert_eq!(frame(&json!(7), &json!({"message": msg("m")})), None);
    }

    /// Why: `historyLength` keeps the last messages, and none at 0.
    #[test]
    fn a_history_length_keeps_the_last_messages() {
        let mut t = task(WORKING);
        t["history"] = json!([msg("a"), msg("b"), msg("c")]);
        assert_eq!(trimmed(&t, None), t);
        assert_eq!(trimmed(&t, Some(5)), t);
        assert_eq!(trimmed(&t, Some(2))["history"], json!([msg("b"), msg("c")]));
        assert_eq!(trimmed(&t, Some(0))["history"], json!([]));
    }

    /// Why: what is stored makes the same task however often it is sent: a message's task and
    /// context are filled in (a new task's context is its id), and the first event is the
    /// task, submitted, at the time given.
    #[test]
    fn a_message_makes_its_task() {
        let id = task_id("m1");
        let m = stored_message(&msg("m1"), &id, None);
        assert_eq!(
            (m["taskId"].as_str(), m["contextId"].as_str()),
            (Some(&*id), Some(&*id))
        );
        let mut with = msg("m1");
        with["contextId"] = json!("ctx");
        assert_eq!(stored_message(&with, &id, None)["contextId"], "ctx");
        let t = task(WORKING);
        let follow = stored_message(&msg("m2"), "t", Some(&t));
        assert_eq!(
            (follow["taskId"].as_str(), follow["contextId"].as_str()),
            (Some("t"), Some("c"))
        );
        let e = first_event(&m, 0);
        assert_eq!(e["task"]["id"], json!(id));
        assert_eq!(e["task"]["contextId"], json!(id));
        assert_eq!(
            e["task"]["status"],
            json!({"state": SUBMITTED, "timestamp": "1970-01-01T00:00:00.000Z"})
        );
        assert_eq!(e["task"]["history"], json!([m]));
        assert!(apply(None, &e).is_ok());
    }

    /// Why: the worker's update is its task's: the ids filled in from the task, a context of
    /// another task's refused, and a status stamped with its time if it has none.
    #[test]
    fn a_worker_s_update_is_its_task_s() {
        let t = task(WORKING);
        let e = worker_event(
            &t,
            &json!({"statusUpdate": {"taskId": "t", "status": {"state": WORKING}}}),
            0,
        )
        .unwrap();
        assert_eq!(
            e,
            json!({"statusUpdate": {"taskId": "t", "contextId": "c",
            "status": {"state": WORKING, "timestamp": "1970-01-01T00:00:00.000Z"}}})
        );
        let stamped = json!({"statusUpdate": {"taskId": "t", "contextId": "c", "status": {"state": WORKING, "timestamp": "x"}}});
        assert_eq!(worker_event(&t, &stamped, 0).unwrap(), stamped);
        let a = worker_event(&t, &json!({"artifactUpdate": {"taskId": "t", "artifact": {"artifactId": "a", "parts": [{"text": "x"}]}}}), 0).unwrap();
        assert_eq!(a["artifactUpdate"]["contextId"], "c");
        for bad in [
            json!({"statusUpdate": {"taskId": "t", "contextId": "other", "status": {"state": WORKING}}}),
            json!({"statusUpdate": {"taskId": "t"}}),
            json!({"artifactUpdate": {"taskId": "t", "artifact": {"parts": [{"text": "x"}]}}}),
            json!({"artifactUpdate": {"taskId": "t", "artifact": {"artifactId": "a", "parts": []}}}),
            json!({"artifactUpdate": {"taskId": "t"}}),
        ] {
            assert!(worker_event(&t, &bad, 0).is_err(), "{bad}");
        }
    }

    /// Why: a client branches on the error's code: each is the number A2A 1.0 gives it (and
    /// JSON-RPC 2.0, for its own), as the SDKs map them.
    #[test]
    fn each_error_code_is_a2a_s() {
        let codes = [
            (err::PARSE, -32700),
            (err::INVALID_REQUEST, -32600),
            (err::METHOD_NOT_FOUND, -32601),
            (err::INVALID_PARAMS, -32602),
            (err::INTERNAL, -32603),
            (err::TASK_NOT_FOUND, -32001),
            (err::NOT_CANCELABLE, -32002),
            (err::PUSH_UNSUPPORTED, -32003),
            (err::UNSUPPORTED, -32004),
            (err::VERSION, -32009),
        ];
        for (ours, a2a) in codes {
            assert_eq!(ours, a2a);
        }
    }

    /// Why: the last day of an era of 400 years, a leap day of a century that is one, which
    /// random days rarely land on.
    #[test]
    fn an_era_s_last_day_is_its_date() {
        let day = |d: u64| rfc3339(d * 86_400_000);
        assert_eq!(day(11_016), "2000-02-29T00:00:00.000Z");
        assert_eq!(day(11_017), "2000-03-01T00:00:00.000Z");
        assert_eq!(day(157_113), "2400-02-29T00:00:00.000Z");
    }

    /// Why: what no write of this door stores (a tenant may claim a task's stream and append
    /// to it itself) is refused by `apply`, and so passed over by the fold; each refusal is
    /// the A2A error a client is told; the worker's update is a kind of update, an object.
    #[test]
    fn what_no_write_stores_is_refused() {
        let t = task(WORKING);
        for bad in [
            json!({"artifactUpdate": {"artifact": {"parts": [{"text": "x"}]}}}),
            json!({"artifactUpdate": {"artifact": {"artifactId": "a", "parts": "x"}}}),
            json!({"message": 5}),
        ] {
            assert_eq!(apply(Some(&t), &bad), Err(Refused::Unknown), "{bad}");
        }
        // (a stream starts with its task, submitted, and has one)
        let first = apply(None, &json!({"task": task(WORKING)}));
        assert_eq!(first, Err(Refused::State(WORKING.into())));
        assert_eq!(apply(None, &status(WORKING)), Err(Refused::NoTask));
        let again = apply(Some(&t), &json!({"task": task(SUBMITTED)}));
        assert_eq!(again, Err(Refused::Again));
        for bad in [json!(5), json!({}), json!({"statusUpdate": 5})] {
            assert!(worker_event(&t, &bad, 0).is_err(), "{bad}");
        }
        let id = json!(3);
        let codes = [
            (Refused::NoTask, err::TASK_NOT_FOUND),
            (
                Refused::Terminal("TASK_STATE_FAILED".into()),
                err::UNSUPPORTED,
            ),
            (Refused::State(SUBMITTED.into()), err::INVALID_PARAMS),
            (Refused::Again, err::INVALID_PARAMS),
        ];
        for (why, code) in codes {
            let f = refused_fail(&id, why.clone());
            assert_eq!(
                (f.status, f.code, f.id.clone()),
                (200, code, id.clone()),
                "{why:?}"
            );
        }
    }

    /// Why: a client reads the card to find the endpoint and what it serves: JSON-RPC 1.0 at
    /// the door's own URL, streaming, no push notifications, a bearer token.
    #[test]
    fn the_card_says_where_and_what() {
        let c = card("acme/echo", "http://h/a2a/acme/echo");
        assert_eq!(c["name"], "acme/echo");
        assert_eq!(
            c["supportedInterfaces"],
            json!([{"url": "http://h/a2a/acme/echo", "protocolBinding": "JSONRPC", "protocolVersion": VERSION}])
        );
        assert_eq!(
            c["capabilities"],
            json!({"streaming": true, "pushNotifications": false})
        );
        assert_eq!(
            c["securitySchemes"]["bearer"]["httpAuthSecurityScheme"]["scheme"],
            "Bearer"
        );
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::{door, door_to};
    use icecore_gateway::testkit::{ask_with, one_node};
    use icecore_node::node::LocalNode as Node;
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const AT: &str = "/a2a/acme/echo";

    /// A request to `AT` as `token`: the status, and the answer.
    async fn rpc(at: SocketAddr, token: &str, method: &str, params: Value) -> (u16, Value) {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let head = "a2a-version: 1.0\r\n";
        ask_with(at, "POST", AT, token, head, body.to_string().as_bytes()).await
    }

    /// The result of a request that must have one.
    async fn ok(at: SocketAddr, method: &str, params: Value) -> Value {
        let (status, said) = rpc(at, "acme", method, params).await;
        assert_eq!(status, 200, "{said}");
        assert!(said.get("error").is_none(), "{method}: {said}");
        said["result"].clone()
    }

    /// The error code of a request that must be refused, with the HTTP status it came with.
    async fn refused(at: SocketAddr, token: &str, method: &str, params: Value) -> (u16, i64) {
        let (status, said) = rpc(at, token, method, params).await;
        let code = said["error"]["code"].as_i64();
        (status, code.unwrap_or_else(|| panic!("{method}: {said}")))
    }

    fn msg(id: &str, text: &str) -> Value {
        json!({"messageId": id, "role": "ROLE_USER", "parts": [{"text": text}]})
    }

    fn send(m: Value) -> Value {
        json!({"message": m, "configuration": {"returnImmediately": true}})
    }

    fn status(task: &str, state: &str) -> Value {
        json!({"statusUpdate": {"taskId": task, "status": {"state": state}}})
    }

    fn artifact(task: &str, text: &str, append: bool) -> Value {
        json!({"artifactUpdate": {"taskId": task, "append": append,
            "artifact": {"artifactId": "out", "parts": [{"text": text}]}}})
    }

    /// The inbox's events, as JSON.
    async fn inbox_of(at: SocketAddr) -> Vec<Value> {
        let path = "/v1/streams/acme/echo/inbox/events";
        let (status, page) = ask_with(at, "GET", path, "acme", "", b"").await;
        assert_eq!(status, 200, "{page}");
        (page["events"].as_array().unwrap().iter())
            .map(|e| serde_json::from_str(e["text"].as_str().unwrap()).unwrap())
            .collect()
    }

    /// A streaming request's answer, read to its end (the door ends it where the task ends or
    /// waits): the JSON of each `data:` line, and the comments.
    async fn sse(at: SocketAddr, method: &str, params: Value) -> (Vec<Value>, usize) {
        let body = json!({"jsonrpc": "2.0", "id": 9, "method": method, "params": params});
        let body = body.to_string();
        let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST {AT} HTTP/1.1\r\nauthorization: Bearer acme\r\nconnection: close\r\n\
             accept: text/event-stream\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        s.write_all(head.as_bytes()).await.unwrap();
        let mut got = String::new();
        s.read_to_string(&mut got).await.unwrap();
        assert!(got.contains("content-type: text/event-stream"), "{got}");
        let data = (got.lines())
            .filter_map(|l| l.strip_prefix("data: "))
            .map(|d| serde_json::from_str(d).unwrap())
            .collect();
        (data, got.lines().filter(|l| l.starts_with(':')).count())
    }

    /// Waits for the inbox to hold `n` messages.
    async fn queued(at: SocketAddr, n: usize) {
        for _ in 0..500 {
            if inbox_of(at).await.len() >= n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the inbox never held {n}");
    }

    /// Why: a task is its stream: a message makes it (once, however often it is sent: its id
    /// is the message's) and queues it for the worker (again when sent again: delivery is at
    /// least once); the worker's updates move it and add to its artifacts; a read returns it
    /// as its updates left it; and once it ends it takes nothing more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_task_is_its_stream_from_message_to_end() {
        let (at, _node, _dir) = door(|_| {}).await;
        let id = task_id("m1");
        let t = ok(at, "SendMessage", send(msg("m1", "hi"))).await;
        assert_eq!(t["task"]["id"], json!(id));
        assert_eq!(state(&t["task"]), SUBMITTED);
        let stored = &t["task"]["history"][0];
        assert_eq!(
            (stored["taskId"].as_str(), stored["contextId"].as_str()),
            (Some(&*id), Some(&*id))
        );
        let queued = json!({"id": format!("{id}:m1"), "message": stored});
        assert_eq!(inbox_of(at).await, vec![queued]);
        // sent again: the same task, queued again
        let again = ok(at, "SendMessage", send(msg("m1", "hi"))).await;
        assert_eq!(again["task"], t["task"]);
        assert_eq!(inbox_of(at).await.len(), 2);
        // another message of the same id: refused, and queued nowhere
        let other = refused(at, "acme", "SendMessage", send(msg("m1", "bye"))).await;
        assert_eq!(other, (200, err::INVALID_PARAMS));
        assert_eq!(inbox_of(at).await.len(), 2);
        // the worker's updates
        assert_eq!(state(&ok(at, UPDATE, status(&id, WORKING)).await), WORKING);
        ok(at, UPDATE, artifact(&id, "x", false)).await;
        let a = ok(at, UPDATE, artifact(&id, "y", true)).await;
        assert_eq!(
            a["artifacts"][0]["parts"],
            json!([{"text": "x"}, {"text": "y"}])
        );
        let resubmit = refused(at, "acme", UPDATE, status(&id, SUBMITTED)).await;
        assert_eq!(resubmit, (200, err::INVALID_PARAMS));
        // an update of another context, or an artifact of no parts: refused, and not stored
        let mut elsewhere = status(&id, WORKING);
        elsewhere["statusUpdate"]["contextId"] = json!("another");
        let empty =
            json!({"artifactUpdate": {"taskId": id, "artifact": {"artifactId": "e", "parts": []}}});
        for bad in [elsewhere, empty] {
            assert_eq!(
                refused(at, "acme", UPDATE, bad.clone()).await,
                (200, err::INVALID_PARAMS),
                "{bad}"
            );
        }
        let artifacts = ok(at, "GetTask", json!({"id": id})).await["artifacts"].clone();
        assert_eq!(artifacts.as_array().unwrap().len(), 1, "{artifacts}");
        let done = ok(at, UPDATE, status(&id, "TASK_STATE_COMPLETED")).await;
        let got = ok(at, "GetTask", json!({"id": id})).await;
        assert_eq!(got, done);
        assert_eq!(state(&got), "TASK_STATE_COMPLETED");
        assert!(got["status"]["timestamp"].is_string(), "{got}");
        assert_eq!(
            got["artifacts"][0]["parts"],
            json!([{"text": "x"}, {"text": "y"}])
        );
        let none = ok(at, "GetTask", json!({"id": id, "historyLength": 0})).await;
        assert_eq!(none["history"], json!([]));
        // ended: nothing more
        let terminal = [
            ("CancelTask", json!({"id": id}), err::NOT_CANCELABLE),
            (UPDATE, status(&id, WORKING), err::UNSUPPORTED),
            (UPDATE, artifact(&id, "z", true), err::UNSUPPORTED),
            (
                "SendMessage",
                send(json!({"messageId": "m2", "role": "ROLE_USER",
                "parts": [{"text": "more"}], "taskId": id})),
                err::UNSUPPORTED,
            ),
            ("SubscribeToTask", json!({"id": id}), err::UNSUPPORTED),
        ];
        for (method, params, code) in terminal {
            assert_eq!(
                refused(at, "acme", method, params).await,
                (200, code),
                "{method}"
            );
        }
        assert_eq!(ok(at, "GetTask", json!({"id": id})).await, done);
        // a task no message made: not found, and no stream is claimed for it
        let nobody = task_id("nobody");
        for (method, params) in [
            ("GetTask", json!({"id": nobody})),
            ("CancelTask", json!({"id": nobody})),
            ("SubscribeToTask", json!({"id": nobody})),
            (UPDATE, status(&nobody, WORKING)),
            (
                "SendMessage",
                send(json!({"messageId": "m3", "role": "ROLE_USER",
                "parts": [{"text": "x"}], "taskId": nobody})),
            ),
            (
                "SendMessage",
                send(json!({"messageId": "m4", "role": "ROLE_USER",
                "parts": [{"text": "x"}], "taskId": "../inbox"})),
            ),
        ] {
            let r = refused(at, "acme", method, params).await;
            assert_eq!(r, (200, err::TASK_NOT_FOUND), "{method}");
        }
        let (status, list) = ask_with(
            at,
            "GET",
            "/v1/streams?prefix=acme/echo/tasks/",
            "acme",
            "",
            b"",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(
            list["streams"],
            json!([format!("acme/echo/tasks/{id}")]),
            "{list}"
        );
    }

    /// Why: a client answers a task that asks for input with a message of that task: the task's
    /// history and the worker's inbox take it, in the task's context; a message of another
    /// context is refused; and a client cancels a task that has not ended.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_message_of_a_task_joins_it_and_a_cancel_ends_it() {
        let (at, _node, _dir) = door(|_| {}).await;
        let id = task_id("q1");
        ok(at, "SendMessage", send(msg("q1", "book a flight"))).await;
        let asks = ok(at, UPDATE, status(&id, "TASK_STATE_INPUT_REQUIRED")).await;
        assert_eq!(state(&asks), "TASK_STATE_INPUT_REQUIRED");
        let mut reply = msg("q2", "to Lisbon");
        reply["taskId"] = json!(id);
        let t = ok(at, "SendMessage", send(reply.clone())).await;
        let history = t["task"]["history"].as_array().unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(
            (
                history[1]["messageId"].as_str(),
                history[1]["contextId"].as_str()
            ),
            (Some("q2"), Some(&*id))
        );
        let inbox = inbox_of(at).await;
        let queued = json!({"id": format!("{id}:q2"), "message": history[1]});
        assert_eq!(inbox.last().unwrap(), &queued);
        // the same reply again: the same task, queued again
        let again = ok(at, "SendMessage", send(reply.clone())).await;
        assert_eq!(again["task"]["history"].as_array().unwrap().len(), 2);
        assert_eq!(inbox_of(at).await.len(), inbox.len() + 1);
        let mut elsewhere = msg("q3", "x");
        (elsewhere["taskId"], elsewhere["contextId"]) = (json!(id), json!("another"));
        let r = refused(at, "acme", "SendMessage", send(elsewhere)).await;
        assert_eq!(r, (200, err::INVALID_PARAMS));
        let canceled = ok(at, "CancelTask", json!({"id": id})).await;
        assert_eq!(state(&canceled), "TASK_STATE_CANCELED");
        assert_eq!(ok(at, "GetTask", json!({"id": id})).await, canceled);
        let late = refused(at, "acme", UPDATE, status(&id, "TASK_STATE_COMPLETED")).await;
        assert_eq!(late, (200, err::UNSUPPORTED));
    }

    /// Why: `SendStreamingMessage` answers with the task, then each update as its stream takes
    /// it, and ends where the task ends; `SubscribeToTask` starts at the task as it stands; a
    /// stream ends where the task asks for input, and says it is alive while nothing comes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_sends_the_task_then_its_updates_until_it_ends() {
        let (at, _node, _dir) = door(|d| d.keep_alive = Duration::from_millis(50)).await;
        let id = task_id("s1");
        let streaming = tokio::spawn(sse(
            at,
            "SendStreamingMessage",
            json!({"message": msg("s1", "go")}),
        ));
        queued(at, 1).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        ok(at, UPDATE, status(&id, WORKING)).await;
        let subscribed = tokio::spawn(sse(at, "SubscribeToTask", json!({"id": id})));
        tokio::time::sleep(Duration::from_millis(100)).await;
        ok(at, UPDATE, artifact(&id, "x", false)).await;
        ok(at, UPDATE, status(&id, "TASK_STATE_COMPLETED")).await;
        let (frames, alive) = streaming.await.unwrap();
        assert!(
            frames.iter().all(|f| f["id"] == 9 && f["jsonrpc"] == "2.0"),
            "{frames:?}"
        );
        let results: Vec<&Value> = frames.iter().map(|f| &f["result"]).collect();
        assert_eq!(results.len(), 4, "{results:?}");
        assert_eq!(state(&results[0]["task"]), SUBMITTED);
        assert_eq!(state(&results[1]["statusUpdate"]), WORKING);
        assert_eq!(
            results[2]["artifactUpdate"]["artifact"]["parts"],
            json!([{"text": "x"}])
        );
        assert_eq!(state(&results[3]["statusUpdate"]), "TASK_STATE_COMPLETED");
        assert!(alive >= 1, "no keep-alive while nothing came");
        let (frames, _) = subscribed.await.unwrap();
        let results: Vec<&Value> = frames.iter().map(|f| &f["result"]).collect();
        assert_eq!(results.len(), 3, "{results:?}");
        assert_eq!(state(&results[0]["task"]), WORKING);
        assert!(results[1].get("artifactUpdate").is_some());
        assert_eq!(state(&results[2]["statusUpdate"]), "TASK_STATE_COMPLETED");
        // asks for input: the stream ends there, and the client's reply is not sent back
        let id = task_id("s2");
        ok(at, "SendMessage", send(msg("s2", "go"))).await;
        let mut reply = msg("s3", "more");
        reply["taskId"] = json!(id);
        ok(at, "SendMessage", send(reply)).await;
        let subscribed = tokio::spawn(sse(at, "SubscribeToTask", json!({"id": id})));
        tokio::time::sleep(Duration::from_millis(100)).await;
        ok(at, UPDATE, status(&id, "TASK_STATE_AUTH_REQUIRED")).await;
        let (frames, _) = subscribed.await.unwrap();
        assert_eq!(frames.len(), 2, "{frames:?}");
        assert_eq!(
            frames[0]["result"]["task"]["history"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            state(&frames[1]["result"]["statusUpdate"]),
            "TASK_STATE_AUTH_REQUIRED"
        );
    }

    /// Why: a `SendMessage` without `returnImmediately` answers once its task ends (or asks
    /// for input), as A2A's blocking send does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_blocking_send_answers_when_its_task_ends() {
        let (at, _node, _dir) = door(|_| {}).await;
        let id = task_id("b1");
        let waiting = tokio::spawn(rpc(
            at,
            "acme",
            "SendMessage",
            json!({"message": msg("b1", "go")}),
        ));
        queued(at, 1).await;
        ok(at, UPDATE, status(&id, WORKING)).await;
        assert!(!waiting.is_finished(), "answered while the task works");
        ok(at, UPDATE, status(&id, "TASK_STATE_FAILED")).await;
        let (status, said) = waiting.await.unwrap();
        assert_eq!(status, 200, "{said}");
        assert_eq!(state(&said["result"]["task"]), "TASK_STATE_FAILED");
    }

    /// Why: a task outlives the gateway that made it: another gateway (a restarted one holds
    /// nothing either) reads it and writes it, taking its stream over; the first one's next
    /// write claims it back and is decided on what the other wrote (model rule `cas`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn another_gateway_serves_and_writes_the_same_task() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_a, a) = door_to(node_at, |_| {}).await;
        let (_b, b) = door_to(node_at, |_| {}).await;
        let id = task_id("g1");
        let made = ok(a, "SendMessage", send(msg("g1", "hi"))).await;
        assert_eq!(ok(b, "GetTask", json!({"id": id})).await, made["task"]);
        ok(b, UPDATE, status(&id, WORKING)).await;
        ok(a, UPDATE, artifact(&id, "x", false)).await;
        let done = ok(b, UPDATE, status(&id, "TASK_STATE_COMPLETED")).await;
        assert_eq!(done["artifacts"][0]["parts"], json!([{"text": "x"}]));
        assert_eq!(ok(a, "GetTask", json!({"id": id})).await, done);
        let r = refused(a, "acme", "CancelTask", json!({"id": id})).await;
        assert_eq!(r, (200, err::NOT_CANCELABLE));
        // a message sent again through the other gateway is the same task
        let again = ok(b, "SendMessage", send(msg("g1", "hi"))).await;
        assert_eq!(again["task"], done);
        drop(node);
    }

    /// Why: a `public_url` the config names wrong is refused at the start, loudly, not named in
    /// every card: no host, another scheme, a query, a fragment or credentials. A good one is
    /// named without its last `/` (a card's path goes after it).
    #[test]
    fn the_door_refuses_a_public_url_that_is_no_http_url() {
        for bad in [
            "gw.example.com",
            "ftp://gw",
            "https://gw/?x=1",
            "https://gw/#x",
            "https://u:p@gw",
            "https://",
        ] {
            let e = public_url(Some(bad)).unwrap_err().to_string();
            assert!(e.contains("public_url"), "{bad}: {e}");
        }
        assert_eq!(public_url(None).unwrap(), None);
        let edge = public_url(Some("https://gw.example.com/edge/")).unwrap();
        assert_eq!(edge.as_deref(), Some("https://gw.example.com/edge"));
    }

    /// Why: an Agent Card says where its agent is reached, and a client goes there with its
    /// token. A gateway given `public_url` names that, whatever Host a request says; one with
    /// none names the Host only if it is a host and a port alone (P1: the raw Host went into
    /// the card; failed first: the Host was named, whatever it held).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_card_names_the_public_url_or_a_host_and_port_alone() {
        let card = format!("{AT}{CARD}");
        let public = |d: &mut Http| {
            d.part_mut::<A2a>().public_url = Some("https://gw.example.com/edge".into())
        };
        let (at, _node, _dir) = door(public).await;
        let (status, c) = ask_with(at, "GET", &card, "acme", "host: evil.example\r\n", b"").await;
        assert_eq!(status, 200, "{c}");
        let url = &c["supportedInterfaces"][0]["url"];
        assert_eq!(url, "https://gw.example.com/edge/a2a/acme/echo");
        let (at, _node, _dir) = door(|_| {}).await;
        for host in [
            "u@evil.example",
            "h/x",
            "h:9:9",
            "h?x",
            "h#x",
            "h\\x",
            "h x",
        ] {
            let (status, c) =
                ask_with(at, "GET", &card, "acme", &format!("host: {host}\r\n"), b"").await;
            assert_eq!(status, 400, "{host}: {c}");
        }
        let (status, c) = ask_with(at, "GET", &card, "acme", "host: [::1]:9\r\n", b"").await;
        assert_eq!(
            (status, &c["supportedInterfaces"][0]["url"]),
            (200, &json!("http://[::1]:9/a2a/acme/echo"))
        );
    }

    /// Why: what the door does not serve it refuses as A2A says, and a token reaches only what
    /// its scope does: the card names the endpoint as the client reached it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_door_refuses_what_it_does_not_serve() {
        let (at, _node, _dir) = door(|_| {}).await;
        let (status, _) = ask_with(at, "POST", AT, "nobody", "", b"{}").await;
        assert_eq!(status, 401);
        let (status, _) = ask_with(at, "GET", AT, "acme", "", b"").await;
        assert_eq!(status, 405);
        let card_path = format!("{AT}{CARD}");
        let (status, _) = ask_with(at, "POST", &card_path, "acme", "", b"").await;
        assert_eq!(status, 405);
        let (status, c) =
            ask_with(at, "GET", &card_path, "acme-client", "host: h:9\r\n", b"").await;
        assert_eq!(status, 200, "{c}");
        assert_eq!(
            c["supportedInterfaces"][0]["url"],
            "http://h:9/a2a/acme/echo"
        );
        let (status, _) = ask_with(at, "GET", &card_path, "bolt", "host: h\r\n", b"").await;
        assert_eq!(status, 403);
        let body =
            json!({"jsonrpc": "2.0", "id": 1, "method": "GetTask", "params": {"id": task_id("x")}});
        let (status, said) = ask_with(
            at,
            "POST",
            AT,
            "acme",
            "a2a-version: 0.3\r\n",
            body.to_string().as_bytes(),
        )
        .await;
        assert_eq!(
            (status, said["error"]["code"].as_i64()),
            (200, Some(err::VERSION)),
            "{said}"
        );
        let (status, said) =
            ask_with(at, "POST", AT, "acme", "", body.to_string().as_bytes()).await;
        assert_eq!(
            (status, said["error"]["code"].as_i64()),
            (200, Some(err::TASK_NOT_FOUND)),
            "{said}"
        );
        let (status, said) = ask_with(at, "POST", AT, "acme", "", b"{").await;
        assert_eq!(
            (status, said["error"]["code"].as_i64()),
            (400, Some(err::PARSE)),
            "{said}"
        );
        assert_eq!(
            refused(at, "acme", "ListTasks", json!({})).await,
            (200, err::UNSUPPORTED)
        );
        // a token that only reads: it reads, and writes nothing (the door's 403, as the error's data)
        let (status, said) = rpc(at, "acme-reads", "SendMessage", send(msg("r1", "x"))).await;
        assert_eq!(
            (status, said["error"]["code"].as_i64()),
            (403, Some(err::INTERNAL)),
            "{said}"
        );
        assert_eq!(said["error"]["data"]["code"], code::FORBIDDEN);
        assert!(inbox_of(at).await.is_empty());
        ok(at, "SendMessage", send(msg("r2", "x"))).await;
        let (status, said) = rpc(at, "acme-reads", "GetTask", json!({"id": task_id("r2")})).await;
        assert_eq!(status, 200, "{said}");
        assert_eq!(said["result"]["id"], json!(task_id("r2")));
        // another tenant's token reaches none of it
        let r = refused(at, "bolt", "GetTask", json!({"id": task_id("r2")})).await;
        assert_eq!(r, (403, err::INTERNAL));
    }

    /// Why: a tenant may claim a task's stream and append to it itself: what it appends that
    /// no write of the door would is passed over by a read and by a stream, which goes on to
    /// the task's end; the client's own message is not sent back; and the door's next write,
    /// its claim fenced by the tenant's, claims again and lands.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_own_events_in_a_task_s_stream_are_passed_over() {
        let (at, _node, _dir) = door(|_| {}).await;
        let id = task_id("t1");
        ok(at, "SendMessage", send(msg("t1", "go"))).await;
        let subscribed = tokio::spawn(sse(at, "SubscribeToTask", json!({"id": id})));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let stream = format!("/v1/streams/acme/echo/tasks/{id}");
        let (code, c) = ask_with(at, "POST", &format!("{stream}/claim"), "acme", "", b"").await;
        assert_eq!(code, 200, "{c}");
        let epoch = format!("icecore-owner-epoch: {}\r\n", c["epoch"]);
        let resubmit = json!({"statusUpdate": {"status": {"state": SUBMITTED}}}).to_string();
        for e in [b"not json".as_slice(), resubmit.as_bytes()] {
            let path = format!("{stream}/events");
            let (code, a) = ask_with(at, "POST", &path, "acme", &epoch, e).await;
            assert_eq!(code, 200, "{a}");
        }
        let mut reply = msg("t2", "more");
        reply["taskId"] = json!(id);
        ok(at, "SendMessage", send(reply)).await;
        let done = ok(at, UPDATE, status(&id, "TASK_STATE_COMPLETED")).await;
        assert_eq!(done["history"].as_array().unwrap().len(), 2);
        assert_eq!(ok(at, "GetTask", json!({"id": id})).await, done);
        let (frames, _) = subscribed.await.unwrap();
        let results: Vec<&Value> = frames.iter().map(|f| &f["result"]).collect();
        assert_eq!(results.len(), 2, "{results:?}");
        assert_eq!(state(&results[0]["task"]), SUBMITTED);
        assert_eq!(state(&results[1]["statusUpdate"]), "TASK_STATE_COMPLETED");
    }

    /// Why: a request over the bound was refused as "an MCP request is at most …" (the
    /// body reader was MCP's): a client of A2A is told of an A2A request, before a byte of
    /// its body is read.
    #[tokio::test]
    async fn an_oversized_request_is_refused_in_a2a_s_words() {
        let (at, _node, _dir) = door(|_| {}).await;
        let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST {AT} HTTP/1.1\r\nauthorization: Bearer acme\r\ncontent-length: {}\r\n\r\n",
            crate::mcp::MAX_BODY + 1
        );
        s.write_all(head.as_bytes()).await.unwrap();
        let mut got = String::new();
        while !got.contains("bytes\"") {
            let mut b = [0; 4096];
            let n = s.read(&mut b).await.unwrap();
            assert!(n > 0, "{got}");
            got.push_str(&String::from_utf8_lossy(&b[..n]));
        }
        assert!(got.starts_with("HTTP/1.1 413"), "{got}");
        assert!(got.contains("an A2A request is at most"), "{got}");
    }

    /// Why: a stream to a client went on sending a task's updates after its key was revoked,
    /// for as long as the client held it: it asks about the key before every
    /// read, and ends with the error, the update not sent.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_ends_when_its_key_is_revoked() {
        let (_at, node, _dir) = door(|_| {}).await;
        let (http, at) = door_to(node.cfg.listen_tcp.unwrap(), |_| {}).await;
        let id = task_id("r1");
        ok(at, "SendMessage", send(msg("r1", "go"))).await;
        let tenant = icecore_gateway::testkit::tenant_of(&http, 0);
        let stream = task_stream("acme/echo", &id);
        let mut f = crate::AgentDoor(http.clone())
            .a2a_follow(&tenant, stream, &json!(9), None)
            .await
            .unwrap();
        assert!(f.next().await.unwrap().contains(SUBMITTED));
        f.tenant = icecore_gateway::testkit::revoked(&http, 0);
        ok(at, UPDATE, status(&id, WORKING)).await;
        let ten = Duration::from_secs(10);
        let said = tokio::time::timeout(ten, f.next()).await;
        let said = said.expect("the stream ends").unwrap();
        assert!(
            said.starts_with("event: error") && !said.contains(WORKING),
            "{said}"
        );
        assert!(tokio::time::timeout(ten, f.next()).await.unwrap().is_none());
    }

    /// Why: a stream whose nodes go ends with the error, as JSON-RPC's, and does not hang.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_whose_nodes_go_ends_with_its_error() {
        let (_at, node, _dir) = door(|_| {}).await;
        let (via, relay) = icecore_gateway::testkit::relay(node.cfg.listen_tcp.unwrap()).await;
        let (_door, at) = door_to(via, |d| d.keep_alive = Duration::from_millis(100)).await;
        let id = task_id("n1");
        ok(at, "SendMessage", send(msg("n1", "go"))).await;
        let subscribed = tokio::spawn(sse(at, "SubscribeToTask", json!({"id": id})));
        tokio::time::sleep(Duration::from_millis(300)).await;
        relay.abort();
        let (frames, _) = tokio::time::timeout(Duration::from_secs(30), subscribed)
            .await
            .expect("the stream went on")
            .unwrap();
        assert_eq!(frames.len(), 2, "{frames:?}");
        assert_eq!(state(&frames[0]["result"]["task"]), SUBMITTED);
        assert_eq!(frames[1]["error"]["code"], err::INTERNAL, "{frames:?}");
        assert_eq!(frames[1]["id"], 9);
    }

    /// Why: the door's limits hold here as on its routes: an update larger than an owner's
    /// event is refused (413, as the error's data), a stream with no place among the tails is
    /// refused (503), and a card asked for with no `Host` names none (400).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_door_s_limits_hold() {
        let (at, _node, _dir) = door(|_| {}).await;
        let id = task_id("l1");
        ok(at, "SendMessage", send(msg("l1", "go"))).await;
        let huge = artifact(&id, &"x".repeat(4 << 20), false);
        let (status, said) = rpc(at, "acme", UPDATE, huge).await;
        assert_eq!(
            (status, said["error"]["code"].as_i64()),
            (413, Some(err::INTERNAL)),
            "{status}"
        );
        assert_eq!(said["error"]["data"]["code"], code::TOO_LARGE);
        let (status, _) = ask_with(at, "GET", &format!("{AT}{CARD}"), "acme", "", b"").await;
        assert_eq!(status, 400);
        let (at, _node, _dir) = door(|d| d.tails = Arc::new(tokio::sync::Semaphore::new(0))).await;
        let (status, said) = rpc(
            at,
            "acme",
            "SendStreamingMessage",
            json!({"message": msg("l2", "go")}),
        )
        .await;
        assert_eq!(
            (status, said["error"]["code"].as_i64()),
            (503, Some(err::INTERNAL)),
            "{said}"
        );
        let r = refused(at, "acme", "SubscribeToTask", json!({"id": task_id("l2")})).await;
        assert_eq!(r, (503, err::INTERNAL));
    }

    /// Why: a write that loses every try to another claim gives up after `WRITE_TRIES` (503,
    /// to try again), and does not spin.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_write_that_always_loses_gives_up() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (a, at) = door_to(node_at, |_| {}).await;
        let (b, _) = door_to(node_at, |_| {}).await;
        let id = task_id("w1");
        ok(at, "SendMessage", send(msg("w1", "go"))).await;
        let stream = task_stream("acme/echo", &id);
        let (ta, tb) = (
            icecore_gateway::testkit::tenant_of(&a, 0),
            icecore_gateway::testkit::tenant_of(&b, 0),
        );
        let mut tries = 0;
        let one = json!(1);
        let door = crate::AgentDoor(a.clone());
        let lost = door.a2a_write(&ta, &stream, true, &one, |t| {
            tries += 1;
            // (another gateway claims the task between this try's read and its append)
            let claim = b.claim_as(&tb, &stream);
            let claimed =
                tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(claim));
            assert!(claimed.is_ok(), "{claimed:?}");
            let t = t.unwrap();
            Ok(Some(worker_event(t, &status(&id, WORKING), 0).unwrap()))
        });
        let f = lost.await.unwrap_err();
        assert_eq!((f.status, f.code), (503, err::INTERNAL), "{f:?}");
        assert_eq!(tries, WRITE_TRIES);
        drop(node);
    }

    /// Why: a task's writes go on as the door's claim of its stream, and take it over only
    /// when another claim came between: each claim costs every node of the stream a promise.
    /// And a message names a task by the id this door gave it, never another stream the
    /// tenant wrote under `tasks/` itself.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_task_s_writes_go_on_as_one_claim() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let _node = Node::open(node).await.unwrap();
        _node.spawn_listeners().await.unwrap();
        let (http, at) = door_to(node_at, |_| {}).await;
        let id = task_id("c1");
        let stream = task_stream("acme/echo", &id);
        ok(at, "SendMessage", send(msg("c1", "go"))).await;
        let claimed = http.held_epoch(&stream);
        assert!(claimed.is_some());
        for s in [WORKING, "TASK_STATE_INPUT_REQUIRED", WORKING] {
            ok(at, UPDATE, status(&id, s)).await;
            assert_eq!(http.held_epoch(&stream), claimed);
        }
        // a stream of the tenant's own under tasks/, shaped as a task: no task of this door's
        let mut own = first_event(&stored_message(&msg("x", "x"), "mine", None), 0);
        own["task"]["id"] = json!("mine");
        let path = "/v1/streams/acme/echo/tasks/mine/events";
        let (code, _) = ask_with(at, "POST", path, "acme", "", own.to_string().as_bytes()).await;
        assert_eq!(code, 200);
        let mut joins = msg("c2", "x");
        joins["taskId"] = json!("mine");
        let r = refused(at, "acme", "SendMessage", send(joins)).await;
        assert_eq!(r, (200, err::TASK_NOT_FOUND));
    }

    /// Why: an agent's clients and its worker hold different keys: a key of the agent's
    /// tasks alone sends messages (the door queues them for it), reads, cancels and subscribes
    /// to tasks, and reads the card; it reads no inbox (no other client's messages) and
    /// writes no update (no forged completion), which the worker's key, which reads the inbox,
    /// does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_s_key_reaches_tasks_and_not_the_worker_s_side() {
        let (at, _node, _dir) = door(|_| {}).await;
        let id = task_id("k1");
        let (code, said) = rpc(at, "acme-client", "SendMessage", send(msg("k1", "hi"))).await;
        assert_eq!(code, 200, "{said}");
        assert_eq!(said["result"]["task"]["id"], json!(id));
        assert_eq!(inbox_of(at).await.len(), 1);
        let (code, _) = ask_with(
            at,
            "GET",
            "/v1/streams/acme/echo/inbox/events",
            "acme-client",
            "",
            b"",
        )
        .await;
        assert_eq!(code, 403);
        let forged = refused(
            at,
            "acme-client",
            UPDATE,
            status(&id, "TASK_STATE_COMPLETED"),
        )
        .await;
        assert_eq!(forged, (403, err::INTERNAL));
        ok(at, UPDATE, status(&id, WORKING)).await;
        let (code, said) = rpc(at, "acme-client", "GetTask", json!({"id": id})).await;
        assert_eq!((code, state(&said["result"])), (200, WORKING), "{said}");
        let (code, said) = rpc(at, "acme-client", "CancelTask", json!({"id": id})).await;
        assert_eq!(
            (code, state(&said["result"])),
            (200, "TASK_STATE_CANCELED"),
            "{said}"
        );
        let card = format!("{AT}{CARD}");
        let (code, _) = ask_with(at, "GET", &card, "acme-reads", "host: h\r\n", b"").await;
        assert_eq!(code, 403, "a key that writes no task reads no card");
    }

    /// Why: an agent's tasks are its tenant's. Another tenant's write of one is refused before
    /// the task is read, whether or not this door holds the task's stream: its answer must not
    /// say whether the task exists or how it ended (a cancel was decided on the task as read,
    /// then refused only at the write).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn another_tenant_learns_nothing_of_a_task() {
        let (at, _node, _dir) = door(|_| {}).await;
        let (running, ended) = (task_id("x1"), task_id("x2"));
        ok(at, "SendMessage", send(msg("x1", "hi"))).await;
        ok(at, "SendMessage", send(msg("x2", "hi"))).await;
        ok(at, UPDATE, status(&ended, "TASK_STATE_COMPLETED")).await;
        for task in [&running, &ended, &task_id("nobody")] {
            let r = refused(at, "bolt", "CancelTask", json!({"id": task})).await;
            assert_eq!(r, (403, err::INTERNAL), "{task}");
        }
        assert_eq!(
            state(&ok(at, "GetTask", json!({"id": running})).await),
            SUBMITTED
        );
    }

    /// Why: a task's stream is bounded: past `a2a_events - 1` events it takes nothing but the
    /// status that ends it (-32602 otherwise), so a task always ends, and a write's read of it
    /// is bounded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_task_s_events_are_bounded_and_it_can_always_end() {
        let (at, _node, _dir) = door(|d| d.part_mut::<A2a>().events = 4).await;
        let id = task_id("z1");
        ok(at, "SendMessage", send(msg("z1", "go"))).await;
        ok(at, UPDATE, status(&id, WORKING)).await;
        ok(at, UPDATE, artifact(&id, "x", false)).await;
        let full = refused(at, "acme", UPDATE, artifact(&id, "y", true)).await;
        assert_eq!(full, (200, err::INVALID_PARAMS));
        let mut more = msg("z2", "more");
        more["taskId"] = json!(id);
        assert_eq!(
            refused(at, "acme", "SendMessage", send(more)).await,
            (200, err::INVALID_PARAMS)
        );
        let done = ok(at, UPDATE, status(&id, "TASK_STATE_COMPLETED")).await;
        assert_eq!(done["artifacts"][0]["parts"], json!([{"text": "x"}]));
    }

    /// Why: a stream under `<tenant>/agents/` is raw and owned by no one (the agent
    /// conventions', the design notes), and a task is an owned stream: an agent named there is
    /// refused at once, saying where to name it, not at its first task's claim; the card too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_agent_under_agents_is_refused_and_told_where_to_be() {
        let (at, _node, _dir) = door(|_| {}).await;
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": send(msg("a1", "x"))});
        let (code, said) = ask_with(
            at,
            "POST",
            "/a2a/acme/agents/echo",
            "acme",
            "",
            body.to_string().as_bytes(),
        )
        .await;
        assert_eq!(code, 400, "{said}");
        assert!(
            said["error"].as_str().unwrap().contains("agents/"),
            "{said}"
        );
        let card = format!("/a2a/acme/agents/echo{CARD}");
        let (code, _) = ask_with(at, "GET", &card, "acme", "host: h\r\n", b"").await;
        assert_eq!(code, 400);
        let (status, list) = ask_with(
            at,
            "GET",
            "/v1/streams?prefix=acme/agents/",
            "acme",
            "",
            b"",
        )
        .await;
        assert_eq!(
            (status, list["streams"].clone()),
            (200, json!([])),
            "{list}"
        );
    }
}
