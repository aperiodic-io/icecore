//! `POST /mcp`: the HTTP door's streams, served to agents over the Model Context Protocol.
//!
//! - **Both eras on one endpoint.** A request whose `_meta` names `MODERN` (2026-07-28) is
//!   served statelessly: its `MCP-Protocol-Version`, `Mcp-Method` and `Mcp-Name` headers must
//!   say what its body says (400, `HEADER_MISMATCH`), and a version this door does not speak
//!   is 400 `UNSUPPORTED_VERSION`. Any other request is the legacy era's (2025-11-25 and
//!   before): `initialize` mints no session id, `notifications/initialized` is answered 202,
//!   `ping` is answered `{}`, and the tools are the same.
//! - **A tool is a door's request.** Each maps onto the request a client with no SDK makes
//!   (`door`), under the same token and the same rules, and its answer is the door's answer:
//!   as `structuredContent`, and as text beside it. A refusal is the tool's error
//!   (`isError`), its body the door's (`{"error", "code"}`).
//! - **`icecore://streams/{name}`** reads a stream from its start, a page.
//! - **`GET` and `DELETE` are 405**: no stream of the server's own, and no session to end.
//! - **An `Origin` not named in `Config::cors_origins` is 403**, before anything else: a page
//!   in a browser that reaches the door is not an agent (DNS rebinding), and `*` admits none
//!   here (`origins`).
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{ALLOW, ORIGIN};
use hyper::{Method, Request, Response, StatusCode};
use icecore_gateway::http::{
    Body, Http, READ_BYTES, Refusal, Tenant, code, json as answer_json, page, refuse,
};
use serde_json::{Value, json};
use std::time::Duration;

/// The protocol revision served statelessly.
pub const MODERN: &str = "2026-07-28";
/// The legacy revisions served, newest first: `initialize` answers with the client's if it is
/// one of them, else the first.
pub const LEGACY: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];
/// The resource template's prefix: `icecore://streams/{name}`.
pub const STREAM_URI: &str = "icecore://streams/";
/// Most bytes of a request's body.
/// Limitation: an event of `MAX_EVENT` sent as base64 does not fit; the HTTP route's body, or
/// the SDK, takes one that large.
pub const MAX_BODY: usize = 16 << 20;
/// Longest wait of the `wait` tool, and its default.
pub const MAX_WAIT_MS: u64 = 30_000;
pub const WAIT_MS: u64 = 10_000;

/// The JSON-RPC error codes this door answers with.
pub mod err {
    pub const PARSE: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const INTERNAL: i64 = -32603;
    /// A required header missing, or saying other than the body.
    pub const HEADER_MISMATCH: i64 = -32020;
    pub const UNSUPPORTED_VERSION: i64 = -32022;
    /// A method of an extension the client did not declare (`tasks/*`).
    pub const MISSING_CAPABILITY: i64 = -32021;
}

/// A request refused before any tool runs: the HTTP status and the JSON-RPC error.
#[derive(Debug, Clone, PartialEq)]
pub struct Fail {
    pub status: u16,
    pub id: Value,
    pub code: i64,
    pub message: String,
    pub data: Value,
}

fn fail(status: u16, id: &Value, code: i64, message: impl Into<String>) -> Fail {
    let (id, message, data) = (id.clone(), message.into(), Value::Null);
    Fail {
        status,
        id,
        code,
        message,
        data,
    }
}

/// A request as parsed: a notification has no `id`; `modern` is its era.
#[derive(Debug, Clone, PartialEq)]
pub struct Rpc {
    pub id: Option<Value>,
    pub method: String,
    pub params: Value,
    pub modern: bool,
}

/// A header's value as the client meant it: one in the base64 sentinel (`=?base64?…?=`) is
/// decoded, and is None if it does not decode to UTF-8.
pub fn header_value(raw: &str) -> Option<String> {
    match raw
        .strip_prefix("=?base64?")
        .and_then(|r| r.strip_suffix("?="))
    {
        Some(b64) => String::from_utf8(STANDARD.decode(b64).ok()?).ok(),
        None => Some(raw.into()),
    }
}

/// A JSON-RPC 2.0 request's envelope in `body` (MCP's and A2A's): its id (None: a
/// notification, a request only where `notify`), method and params (an object, `{}` if
/// none). A refusal carries the request's id where it has a valid one (a string or a number).
pub fn envelope(body: &[u8], notify: bool) -> Result<(Option<Value>, String, Value), Fail> {
    let null = Value::Null;
    let msg: Value = serde_json::from_slice(body)
        .map_err(|e| fail(400, &null, err::PARSE, format!("not JSON: {e}")))?;
    // (a batch is no request of MCP's since 2025-06-18, nor of A2A's)
    let Some(m) = msg.as_object() else {
        return Err(fail(
            400,
            &null,
            err::INVALID_REQUEST,
            "a request is one JSON-RPC object",
        ));
    };
    let id = m.get("id").filter(|id| id.is_string() || id.is_number());
    let bad = |why: &str| Err(fail(400, id.unwrap_or(&null), err::INVALID_REQUEST, why));
    if m.get("jsonrpc") != Some(&json!("2.0")) {
        return bad("not JSON-RPC 2.0");
    }
    if id.is_none() && m.get("id").is_some() {
        return bad("an id is a string or a number");
    }
    if id.is_none() && !notify {
        return bad("a request has an id, a string or a number");
    }
    let Some(method) = m.get("method").and_then(Value::as_str) else {
        return bad("no method");
    };
    let params = m.get("params").cloned().unwrap_or(json!({}));
    if !params.is_object() {
        return bad("params are an object");
    }
    Ok((id.cloned(), method.into(), params))
}

/// The request in `body`, checked against its headers (`header`: a value by its lower-case
/// name, as sent). The era is the body's: `initialize` is legacy; a `_meta` that names a
/// version, or an `MCP-Protocol-Version` of `MODERN`, is modern; anything else is legacy.
pub fn parse(header: impl Fn(&str) -> Option<String>, body: &[u8]) -> Result<Rpc, Fail> {
    let (id, method, params) = envelope(body, true)?;
    let at = id.clone().unwrap_or(Value::Null);
    let method = method.as_str();
    let meta = &params["_meta"];
    let said = meta.get("io.modelcontextprotocol/protocolVersion");
    let version = header("mcp-protocol-version");
    let supported = || std::iter::once(MODERN).chain(LEGACY).collect::<Vec<_>>();
    let unsupported = |v: &str| Fail {
        data: json!({ "supported": supported(), "requested": v }),
        ..fail(
            400,
            &at,
            err::UNSUPPORTED_VERSION,
            "Unsupported protocol version",
        )
    };
    let mismatch = |why: String| fail(400, &at, err::HEADER_MISMATCH, why);
    let rpc = |modern| Rpc {
        id: id.clone(),
        method: method.into(),
        params: params.clone(),
        modern,
    };
    // `initialize` selects the legacy era, whatever else the request says
    if method == "initialize" {
        return Ok(rpc(false));
    }
    match (version.as_deref(), said) {
        (Some(v), _) if v != MODERN && !LEGACY.contains(&v) => return Err(unsupported(v)),
        (None | Some(_), None) if version.as_deref() != Some(MODERN) => return Ok(rpc(false)),
        (_, Some(s)) if s.as_str() != Some(MODERN) => {
            return Err(unsupported(
                &s.as_str().map_or(s.to_string(), str::to_string),
            ));
        }
        (Some(MODERN), Some(_)) => {}
        (v, s) => {
            let header = v.map_or("none".into(), |v| format!("'{v}'"));
            let body = s.map_or("none".into(), |s| s.to_string());
            if s.is_none() {
                let why = "_meta names no io.modelcontextprotocol/protocolVersion";
                return Err(fail(400, &at, err::INVALID_PARAMS, why));
            }
            return Err(mismatch(format!(
                "Header mismatch: MCP-Protocol-Version header value {header} does not match \
                 body value {body}"
            )));
        }
    }
    if !meta["io.modelcontextprotocol/clientCapabilities"].is_object() {
        let why = "_meta names no io.modelcontextprotocol/clientCapabilities";
        return Err(fail(400, &at, err::INVALID_PARAMS, why));
    }
    // the routing headers say what the body says (a value's case matters)
    let named = match method {
        "tools/call" | "prompts/get" => Some(&params["name"]),
        "resources/read" => Some(&params["uri"]),
        "tasks/get" | "tasks/update" | "tasks/cancel" => Some(&params["taskId"]),
        _ => None,
    };
    let checks = [
        ("Mcp-Method", Some(json!(method))),
        ("Mcp-Name", named.cloned()),
    ];
    for (name, body) in checks {
        let Some(body) = body else { continue };
        let sent = header(&name.to_lowercase()).and_then(|v| header_value(&v));
        if sent.as_deref() != body.as_str() {
            let sent = sent.map_or("none".into(), |s| format!("'{s}'"));
            return Err(mismatch(format!(
                "Header mismatch: {name} header value {sent} does not match body value {body}"
            )));
        }
    }
    Ok(rpc(true))
}

/// MCP (`/mcp`) as a product of the door: the `Origin`s it serves (`origins`).
pub struct Mcp {
    pub(crate) origins: Vec<String>,
}

impl Mcp {
    pub fn new(cfg: &icecore_gateway::Config) -> Mcp {
        Mcp {
            origins: origins(&cfg.cors_origins),
        }
    }
}

impl icecore_gateway::http::Adapter for Mcp {
    fn take(
        &self,
        door: &std::sync::Arc<Http>,
        req: Request<Incoming>,
    ) -> Result<icecore_gateway::http::Answer, Request<Incoming>> {
        if req.uri().path() != "/mcp" {
            return Err(req);
        }
        let door = door.clone();
        Ok(Box::pin(
            async move { crate::AgentDoor(door).mcp(req).await },
        ))
    }
}

/// The `Origin`s `/mcp` serves, of the door's CORS origins: those named, never `*`.
pub fn origins(cors: &[String]) -> Vec<String> {
    cors.iter().filter(|o| *o != "*").cloned().collect()
}

/// What the door does for a tool: a request a client with no SDK makes (`Http`'s routes).
#[derive(Debug, Clone, PartialEq)]
pub enum Door {
    Append {
        stream: String,
        body: Vec<u8>,
    },
    Read {
        stream: String,
        cursor: String,
        max_bytes: Option<u32>,
    },
    Wait {
        stream: String,
        cursor: String,
        timeout_ms: u64,
    },
    List {
        prefix: Option<String>,
        after: String,
        limit: Option<u32>,
    },
    Claim {
        stream: String,
    },
    Digest {
        stream: String,
    },
    Fork {
        stream: String,
        at: u64,
        to: String,
    },
    AppendOwned {
        stream: String,
        epoch: u64,
        expect_seq: Option<u64>,
        body: Vec<u8>,
    },
}

/// The door's request for tool `name` called with `args`; Err: why the arguments are not
/// that tool's (the tool's error, not the protocol's).
pub fn door(name: &str, args: &Value) -> Result<Door, String> {
    let Some(args) = args.as_object() else {
        return Err("arguments are an object".into());
    };
    // an argument absent (or null) is None; one of another type is the tool's error
    fn opt<T: serde::de::DeserializeOwned>(
        args: &serde_json::Map<String, Value>,
        name: &str,
    ) -> Result<Option<T>, String> {
        match args.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => serde_json::from_value(v.clone())
                .map(Some)
                .map_err(|e| format!("{name}: {e}")),
        }
    }
    let need = |name: &str| format!("{name} is required");
    // a name the door takes (`named`), as its routes do: none of the nodes' own, no NUL, no
    // longer than they store
    let stream = || {
        let s = opt::<String>(args, "stream")?.ok_or_else(|| need("stream"))?;
        icecore_gateway::http::named(s).ok_or_else(|| "stream: not a stream's name here".to_string())
    };
    let cursor = || Ok::<_, String>(opt::<String>(args, "cursor")?.unwrap_or_default());
    // an event's body as `event_json` says one: `text`, or `base64` if it is not UTF-8
    let body = || {
        let text = opt::<String>(args, "text")?;
        let b64 = opt::<String>(args, "base64")?;
        match (text, b64) {
            (Some(t), None) => Ok(t.into_bytes()),
            (None, Some(b)) => STANDARD.decode(b).map_err(|e| format!("base64: {e}")),
            _ => Err("the event is text or base64, one of them".to_string()),
        }
    };
    Ok(match name {
        "append" => Door::Append {
            stream: stream()?,
            body: body()?,
        },
        "read" => Door::Read {
            stream: stream()?,
            cursor: cursor()?,
            max_bytes: opt(args, "max_bytes")?,
        },
        "wait" => Door::Wait {
            stream: stream()?,
            cursor: cursor()?,
            timeout_ms: opt::<u64>(args, "timeout_ms")?.map_or(WAIT_MS, |t| t.min(MAX_WAIT_MS)),
        },
        "list_streams" => Door::List {
            prefix: opt(args, "prefix")?,
            after: opt::<String>(args, "after")?.unwrap_or_default(),
            limit: opt(args, "limit")?,
        },
        "claim" => Door::Claim { stream: stream()? },
        "digest" => Door::Digest { stream: stream()? },
        "fork" => Door::Fork {
            stream: stream()?,
            at: opt(args, "at")?.ok_or_else(|| need("at"))?,
            to: opt::<String>(args, "to")?
                .and_then(icecore_gateway::http::named)
                .ok_or_else(|| "to: a stream's name here is required".to_string())?,
        },
        "append_owned" => Door::AppendOwned {
            stream: stream()?,
            epoch: opt(args, "epoch")?.ok_or_else(|| need("epoch"))?,
            expect_seq: opt(args, "expect_seq")?,
            body: body()?,
        },
        _ => return Err(format!("Unknown tool: {name}")),
    })
}

/// What the door does with a request.
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    /// A notification: 202, no body.
    Accepted,
    /// Answered here: the result.
    Done(Value),
    /// A tool's door request; its answer goes through `tool_result`.
    Door(Door),
    /// `resources/read` of a stream; its page goes through `resource_result`.
    Read(String),
    /// A tool run as a task (`tasks`): its door request, the tool and its arguments.
    TaskCreate(Door, String, Value),
    /// `tasks/get`, `tasks/update` or `tasks/cancel` of a task, by its id.
    Task(TaskOp, String),
    Fail(Fail),
}

/// What a client asks of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskOp {
    Get,
    Update,
    Cancel,
}

/// What `rpc` asks of the door.
pub fn step(rpc: &Rpc) -> Step {
    let id = rpc.id.clone().unwrap_or(Value::Null);
    if rpc.id.is_none() {
        return Step::Accepted;
    }
    // what every client may cache an hour: the same for every tenant
    let public = |mut v: Value| {
        (v["ttlMs"], v["cacheScope"]) = (json!(3_600_000), json!("public"));
        Step::Done(v)
    };
    let p = &rpc.params;
    match rpc.method.as_str() {
        "server/discover" => public(json!({
            "supportedVersions": [MODERN],
            "capabilities": capabilities(),
            "instructions": INSTRUCTIONS,
            "_meta": { "io.modelcontextprotocol/serverInfo": server_info() },
        })),
        "initialize" => {
            let asked = p["protocolVersion"].as_str().filter(|v| LEGACY.contains(v));
            Step::Done(json!({
                "protocolVersion": asked.unwrap_or(LEGACY[0]),
                "capabilities": capabilities(),
                "serverInfo": server_info(),
                "instructions": INSTRUCTIONS,
            }))
        }
        "ping" => Step::Done(json!({})),
        "tools/list" => public(json!({ "tools": tools() })),
        "resources/list" => public(json!({ "resources": [] })),
        "resources/templates/list" => public(json!({ "resourceTemplates": [{
            "uriTemplate": format!("{STREAM_URI}{{name}}"),
            "name": "stream",
            "description": "A stream's events from its start, a page, and the position after them",
            "mimeType": "application/json",
        }]})),
        "resources/read" => {
            let stream = p["uri"].as_str().and_then(|u| u.strip_prefix(STREAM_URI));
            match stream
                .and_then(icecore_gateway::http::percent_decode)
                .and_then(icecore_gateway::http::named)
            {
                Some(stream) => Step::Read(stream),
                None => Step::Fail(Fail {
                    data: json!({ "uri": p["uri"] }),
                    ..fail(200, &id, err::INVALID_PARAMS, "Resource not found")
                }),
            }
        }
        "tools/call" => {
            let name = p["name"].as_str().unwrap_or_default();
            if !TOOLS.iter().any(|t| t.0 == name) {
                let why = format!("Unknown tool: {name}");
                return Step::Fail(fail(200, &id, err::INVALID_PARAMS, why));
            }
            let none = json!({});
            let args = p.get("arguments").filter(|a| !a.is_null()).unwrap_or(&none);
            match door(name, args) {
                // a tool that takes long is a task, for a client that has tasks (`tasks`)
                Ok(d) if declares_tasks(rpc) && crate::tasks::TASK_TOOLS.contains(&name) => {
                    Step::TaskCreate(d, name.into(), args.clone())
                }
                Ok(d) => Step::Door(d),
                Err(why) => Step::Done(tool_result(Err(json!({
                    "error": why, "code": icecore_gateway::http::code::BAD_REQUEST,
                })))),
            }
        }
        m @ ("tasks/get" | "tasks/update" | "tasks/cancel") => {
            if !declares_tasks(rpc) {
                let why = format!("{m} is the {TASKS_EXT} extension's: declare it");
                return Step::Fail(Fail {
                    data: json!({ "requiredCapabilities": { "extensions": { TASKS_EXT: {} } } }),
                    ..fail(400, &id, err::MISSING_CAPABILITY, why)
                });
            }
            let op = match m {
                "tasks/get" => TaskOp::Get,
                "tasks/update" => TaskOp::Update,
                _ => TaskOp::Cancel,
            };
            match p["taskId"].as_str() {
                Some(task) => Step::Task(op, task.into()),
                None => Step::Fail(fail(200, &id, err::INVALID_PARAMS, "taskId is required")),
            }
        }
        m => Step::Fail(fail(
            404,
            &id,
            err::METHOD_NOT_FOUND,
            format!("Method not found: {m}"),
        )),
    }
}

/// What a client is told the door is for.
const INSTRUCTIONS: &str = "Durable, replicated streams of events. Append to a stream, read \
    it from a position (each read gives the position after it), and wait for news past one. \
    Claim a stream to own it: an owned append says its claim's epoch, and a newer claim fences it.";

fn capabilities() -> Value {
    json!({ "tools": {}, "resources": {}, "extensions": { TASKS_EXT: {} } })
}

/// The tasks extension's name.
pub const TASKS_EXT: &str = "io.modelcontextprotocol/tasks";

/// The client declared the tasks extension on this request (`_meta`'s client capabilities).
fn declares_tasks(rpc: &Rpc) -> bool {
    let caps = &rpc.params["_meta"]["io.modelcontextprotocol/clientCapabilities"];
    caps["extensions"][TASKS_EXT].is_object()
}

fn server_info() -> Value {
    json!({ "name": "icecore", "version": env!("CARGO_PKG_VERSION") })
}

/// The tools: a name, what it does, and its arguments' properties (name, JSON type,
/// required, description).
type Prop = (&'static str, &'static str, bool, &'static str);
const STREAM: Prop = (
    "stream",
    "string",
    true,
    "The stream's name, under the tenant's prefix",
);
const CURSOR: Prop = (
    "cursor",
    "string",
    false,
    "A position a read or a wait gave; none: the stream's start",
);
const TEXT: Prop = ("text", "string", false, "The event's body, as text");
const BASE64: Prop = ("base64", "string", false, "Or its bytes, in base64");
const TOOLS: [(&str, &str, &[Prop]); 8] = [
    (
        "append",
        "Appends an event to a stream; answers once it is stored on two nodes, with where.",
        &[STREAM, TEXT, BASE64],
    ),
    (
        "read",
        "Reads a stream's events after a position: the events, and the position after them.",
        &[
            STREAM,
            CURSOR,
            (
                "max_bytes",
                "integer",
                false,
                "Bytes of stored events to look at",
            ),
        ],
    ),
    (
        "wait",
        "Waits for events after a position, a bounded time, and reads them: the events (none \
         if none came) and the position to wait from next.",
        &[
            STREAM,
            CURSOR,
            (
                "timeout_ms",
                "integer",
                false,
                "Longest wait, at most 30000; 10000 by default",
            ),
        ],
    ),
    (
        "list_streams",
        "Lists the names of the streams under a prefix that hold something.",
        &[
            (
                "prefix",
                "string",
                false,
                "The prefix; the tenant's own if it has one",
            ),
            ("after", "string", false, "The last name of the page before"),
            ("limit", "integer", false, "Names a page holds"),
        ],
    ),
    (
        "claim",
        "Takes a stream over as its owner at a new epoch: the epoch and the next sequence number.",
        &[STREAM],
    ),
    (
        "append_owned",
        "Appends an event as the stream's owner of a claim's epoch: refused if a newer claim \
         fenced it, or if expect_seq is not the next sequence number.",
        &[
            STREAM,
            ("epoch", "integer", true, "The claim's epoch"),
            (
                "expect_seq",
                "integer",
                false,
                "The sequence number the event must take",
            ),
            TEXT,
            BASE64,
        ],
    ),
    (
        "digest",
        "Gives a stream's history as a tamper-evident digest: each writer log's head and the \
         root over them, to the position read (a long stream is digested in part).",
        &[STREAM],
    ),
    (
        "fork",
        "Forks an owned stream at a point: the new stream takes its first `at` events and a fork \
         event, and the agent owns it (the epoch and next sequence number, to append_owned). \
         Refused if the stream is not owned (not_owned), holds fewer events (beyond_end, with \
         len), or the new stream exists (exists) or is a fork at another point (conflict).",
        &[
            STREAM,
            (
                "at",
                "integer",
                true,
                "How many of the stream's first events the fork takes",
            ),
            (
                "to",
                "string",
                true,
                "The new stream's name, which the tenant may write",
            ),
        ],
    ),
];

fn tools() -> Vec<Value> {
    let tool = |(name, does, props): &(&str, &str, &[Prop])| {
        let properties: serde_json::Map<_, _> = (props.iter())
            .map(|(p, ty, _, d)| (p.to_string(), json!({ "type": ty, "description": d })))
            .collect();
        let required: Vec<_> = props.iter().filter(|p| p.2).map(|p| p.0).collect();
        json!({
            "name": name,
            "description": does,
            "inputSchema": { "type": "object", "properties": properties, "required": required },
        })
    };
    TOOLS.iter().map(tool).collect()
}

/// A tool's result: the door's answer, or its refusal's body as the tool's error.
pub fn tool_result(answer: Result<Value, Value>) -> Value {
    let (v, error) = match answer {
        Ok(v) => (v, false),
        Err(v) => (v, true),
    };
    json!({
        "resultType": "complete",
        "content": [{ "type": "text", "text": v.to_string() }],
        "structuredContent": v,
        "isError": error,
    })
}

/// `resources/read`'s result: the page of the stream at `uri`.
pub fn resource_result(uri: &str, page: &Value) -> Value {
    json!({
        "contents": [{ "uri": uri, "mimeType": "application/json", "text": page.to_string() }],
        "ttlMs": 0,
        "cacheScope": "private",
    })
}

/// The JSON-RPC response to request `id`: `result` with its `resultType`.
pub fn reply(id: &Value, mut result: Value) -> Value {
    if result.get("resultType").is_none() {
        result["resultType"] = json!("complete");
    }
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

/// The JSON-RPC error response of `f`.
pub fn refusal(f: &Fail) -> Value {
    let mut e = json!({ "code": f.code, "message": f.message });
    if !f.data.is_null() {
        e["data"] = f.data.clone();
    }
    json!({ "jsonrpc": "2.0", "id": f.id, "error": e })
}

impl crate::AgentDoor {
    /// `/mcp` (the module's header): the Origin, the method, the tenant's token and the body,
    /// then the request, stepped (`step`) and its door request made on the tenant's behalf.
    pub(crate) async fn mcp(&self, req: Request<Incoming>) -> Result<Response<Body>, Refusal> {
        let origin = req.headers().get(ORIGIN);
        if origin.is_some_and(|o| {
            !self
                .part::<Mcp>()
                .origins
                .iter()
                .any(|a| a.as_bytes() == o.as_bytes())
        }) {
            return refuse(StatusCode::FORBIDDEN, "forbidden: an origin not allowed");
        }
        if req.method() != Method::POST {
            let mut r = answer_json(
                StatusCode::METHOD_NOT_ALLOWED,
                json!({ "error": "POST only", "code": code::ERROR }),
            );
            r.headers_mut()
                .insert(ALLOW, "POST".parse().expect("a header"));
            return Ok(r);
        }
        let tenant = self.tenant(&req).await?;
        let header = |name: &str| {
            let v = req.headers().get(name)?;
            Some(String::from_utf8_lossy(v.as_bytes()).into_owned())
        };
        let headers: Vec<_> = ["mcp-protocol-version", "mcp-method", "mcp-name"]
            .map(|h| (h, header(h)))
            .into();
        let body = self.body_of(req, "an MCP request", MAX_BODY).await?;
        let rpc = match parse(|h| headers.iter().find(|x| x.0 == h)?.1.clone(), &body) {
            Ok(rpc) => rpc,
            Err(f) => return Ok(answer(&f)),
        };
        let id = rpc.id.clone().unwrap_or(Value::Null);
        let result = match step(&rpc) {
            Step::Accepted => {
                let mut r = Response::new(Full::new(Bytes::new()).boxed());
                *r.status_mut() = StatusCode::ACCEPTED;
                return Ok(r);
            }
            Step::Fail(f) => return Ok(answer(&f)),
            Step::Done(v) => v,
            Step::Door(d) => tool_result(self.door_as(&tenant, d).await.map_err(|r| r.1)),
            // (a tenant that cannot write its tasks' streams gets the tool's answer itself)
            Step::TaskCreate(d, ..) if !crate::tasks::writes_tasks(&tenant) => {
                tool_result(self.door_as(&tenant, d).await.map_err(|r| r.1))
            }
            Step::TaskCreate(d, tool, args) => match self.task_create(&tenant, d, tool, args).await
            {
                Ok(created) => created,
                Err(Refusal(_, body)) => tool_result(Err(body)),
            },
            Step::Task(op, task) => match self.task(&tenant, op, &task).await {
                Ok(v) => v,
                Err((code, message, data)) => {
                    return Ok(answer(&Fail {
                        data,
                        ..fail(200, &id, code, message)
                    }));
                }
            },
            Step::Read(stream) => match self.read_as(&tenant, &stream, "", READ_BYTES).await {
                Ok((events, cursor)) => {
                    let uri = rpc.params["uri"].as_str().unwrap_or_default();
                    resource_result(uri, &page(&events, &cursor))
                }
                // (the door's refusal, as the resource's: a stream the token does not
                // reach is not found)
                Err(Refusal(_, body)) => {
                    return Ok(answer(&Fail {
                        data: json!({ "uri": rpc.params["uri"], "refusal": body }),
                        ..fail(200, &id, err::INVALID_PARAMS, "Resource not found")
                    }));
                }
            },
        };
        Ok(answer_json(StatusCode::OK, reply(&id, result)))
    }

    /// The door's request `d`, on `tenant`'s behalf: its answer, or its refusal.
    pub(crate) async fn door_as(&self, tenant: &Tenant, d: Door) -> Result<Value, Refusal> {
        match d {
            Door::Append { stream, body } => self.append_as(tenant, &stream, body.into()).await,
            Door::Read {
                stream,
                cursor,
                max_bytes,
            } => {
                let max = max_bytes.unwrap_or(READ_BYTES);
                let (events, cursor) = self.read_as(tenant, &stream, &cursor, max).await?;
                Ok(page(&events, &cursor))
            }
            Door::Wait {
                stream,
                cursor,
                timeout_ms,
            } => {
                // a place among the tenant's tails and the door's while it waits: it holds a
                // live feed as a tail does
                let places = (
                    tenant.tails.clone().try_acquire_owned(),
                    self.tails.clone().try_acquire_owned(),
                );
                let (Ok(_mine), Ok(_all)) = places else {
                    return refuse(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "too many waits and tails open",
                    );
                };
                let deadline =
                    icecore_gateway::clock::tokio_now() + Duration::from_millis(timeout_ms);
                let (mut cursor, mut woke) = (cursor, false);
                loop {
                    let (events, next) = self.read_as(tenant, &stream, &cursor, READ_BYTES).await?;
                    let left =
                        deadline.saturating_duration_since(icecore_gateway::clock::tokio_now());
                    if !events.is_empty() || left.is_zero() {
                        return Ok(page(&events, &next));
                    }
                    // (the read after says why, if no node is left)
                    let from = self.reader(&stream, &next)?;
                    self.wait_live(&stream, from.cursor(), left, &mut woke)
                        .await;
                    cursor = next;
                }
            }
            Door::List {
                prefix,
                after,
                limit,
            } => {
                self.list_as(tenant, prefix, &after, limit.unwrap_or(100))
                    .await
            }
            Door::Claim { stream } => self.claim_as(tenant, &stream).await,
            Door::Digest { stream } => self.digest_as(tenant, &stream).await,
            Door::Fork { stream, at, to } => self.fork_as(tenant, &stream, at, &to).await,
            Door::AppendOwned {
                stream,
                epoch,
                expect_seq,
                body,
            } => {
                self.owned_as(tenant, &stream, epoch, expect_seq, &body, false)
                    .await
            }
        }
    }
}

/// The HTTP answer of a refused request.
fn answer(f: &Fail) -> Response<Body> {
    answer_json(
        StatusCode::from_u16(f.status).expect("a status"),
        refusal(f),
    )
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashMap;

    fn headers(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let h: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_lowercase(), v.to_string()))
            .collect();
        move |k| h.get(k).cloned()
    }

    fn modern_body(method: &str, params: Value) -> Vec<u8> {
        let mut params = params;
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": MODERN,
            "io.modelcontextprotocol/clientCapabilities": {},
        });
        json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
            .to_string()
            .into_bytes()
    }

    /// Why: the spec's table of what a server checks on a POST (Streamable HTTP, "Server
    /// Validation", "Protocol Version Header"; base protocol, "_meta"). Each row is a request
    /// and what it must get: served in an era, or refused with that status and code.
    #[test]
    fn each_request_of_the_spec_s_table_is_served_or_refused_as_it_says() {
        let call = modern_body("tools/call", json!({"name": "read", "arguments": {}}));
        let list = modern_body("tools/list", json!({}));
        let res = modern_body("resources/read", json!({"uri": "icecore://streams/a/b"}));
        let v = ("mcp-protocol-version", MODERN);
        let no_meta = br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#;
        let bad_meta = br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}"#;
        let later = br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2030-01-01","io.modelcontextprotocol/clientCapabilities":{}}}}"#;
        let number = br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":5,"io.modelcontextprotocol/clientCapabilities":{}}}}"#;
        let init = br#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"c","version":"1"}}}"#;
        let note = br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
        let ping = br#"{"jsonrpc":"2.0","id":"p","method":"ping"}"#;
        type Row<'a> = (Vec<(&'a str, &'a str)>, &'a [u8], Result<bool, (u16, i64)>);
        let rows: Vec<Row> = vec![
            // modern, every header as the body says
            (
                vec![v, ("mcp-method", "tools/call"), ("mcp-name", "read")],
                &call,
                Ok(true),
            ),
            (vec![v, ("mcp-method", "tools/list")], &list, Ok(true)),
            (
                vec![
                    v,
                    ("mcp-method", "resources/read"),
                    ("mcp-name", "icecore://streams/a/b"),
                ],
                &res,
                Ok(true),
            ),
            // a name in the base64 sentinel is the name
            (
                vec![
                    v,
                    ("mcp-method", "tools/call"),
                    ("mcp-name", "=?base64?cmVhZA==?="),
                ],
                &call,
                Ok(true),
            ),
            // a required header missing, or saying other than the body: -32020
            (
                vec![("mcp-method", "tools/list")],
                &list,
                Err((400, err::HEADER_MISMATCH)),
            ),
            (vec![v], &list, Err((400, err::HEADER_MISMATCH))),
            (
                vec![v, ("mcp-method", "tools/call")],
                &list,
                Err((400, err::HEADER_MISMATCH)),
            ),
            (
                vec![v, ("mcp-method", "tools/call")],
                &call,
                Err((400, err::HEADER_MISMATCH)),
            ),
            (
                vec![v, ("mcp-method", "tools/call"), ("mcp-name", "append")],
                &call,
                Err((400, err::HEADER_MISMATCH)),
            ),
            (
                vec![
                    v,
                    ("mcp-method", "resources/read"),
                    ("mcp-name", "icecore://streams/a"),
                ],
                &res,
                Err((400, err::HEADER_MISMATCH)),
            ),
            (
                vec![
                    ("mcp-protocol-version", "2025-11-25"),
                    ("mcp-method", "tools/list"),
                ],
                &list,
                Err((400, err::HEADER_MISMATCH)),
            ),
            // case matters in a value
            (
                vec![v, ("mcp-method", "Tools/List")],
                &list,
                Err((400, err::HEADER_MISMATCH)),
            ),
            // a version this door does not speak: -32022
            (
                vec![
                    ("mcp-protocol-version", "1900-01-01"),
                    ("mcp-method", "tools/list"),
                ],
                &list,
                Err((400, err::UNSUPPORTED_VERSION)),
            ),
            (
                vec![("mcp-protocol-version", "1900-01-01")],
                ping,
                Err((400, err::UNSUPPORTED_VERSION)),
            ),
            // a body of a version not spoken, whatever the header: -32022
            (
                vec![v, ("mcp-method", "tools/list")],
                later,
                Err((400, err::UNSUPPORTED_VERSION)),
            ),
            (
                vec![v, ("mcp-method", "tools/list")],
                number,
                Err((400, err::UNSUPPORTED_VERSION)),
            ),
            // the modern header with no _meta, or _meta without its capabilities: -32602
            (
                vec![v, ("mcp-method", "tools/list")],
                no_meta,
                Err((400, err::INVALID_PARAMS)),
            ),
            (
                vec![v, ("mcp-method", "tools/list")],
                bad_meta,
                Err((400, err::INVALID_PARAMS)),
            ),
            // legacy: initialize whatever the headers, the rest with a legacy version or none
            (vec![], init, Ok(false)),
            (vec![v], init, Ok(false)),
            (
                vec![("mcp-protocol-version", "2025-11-25")],
                note,
                Ok(false),
            ),
            (
                vec![("mcp-protocol-version", "2025-06-18")],
                ping,
                Ok(false),
            ),
            (vec![], no_meta, Ok(false)),
            // not a request
            (vec![], b"{", Err((400, err::PARSE))),
            (vec![], b"[]", Err((400, err::INVALID_REQUEST))),
            (
                vec![],
                br#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#,
                Err((400, err::INVALID_REQUEST)),
            ),
            (
                vec![],
                br#"{"jsonrpc":"1.0","id":1,"method":"ping"}"#,
                Err((400, err::INVALID_REQUEST)),
            ),
            (
                vec![],
                br#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#,
                Err((400, err::INVALID_REQUEST)),
            ),
            (
                vec![],
                br#"{"jsonrpc":"2.0","id":{},"method":"ping"}"#,
                Err((400, err::INVALID_REQUEST)),
            ),
            (
                vec![],
                br#"{"jsonrpc":"2.0","id":1}"#,
                Err((400, err::INVALID_REQUEST)),
            ),
            (
                vec![],
                br#"{"jsonrpc":"2.0","id":1,"method":"ping","params":[]}"#,
                Err((400, err::INVALID_REQUEST)),
            ),
        ];
        for (i, (h, body, want)) in rows.into_iter().enumerate() {
            let got = parse(headers(&h), body);
            let got = got.map(|r| r.modern).map_err(|f| (f.status, f.code));
            assert_eq!(got, want, "row {i}: {}", String::from_utf8_lossy(body));
        }
        // the unsupported version's data names what is, and what was asked
        let f = parse(headers(&[("mcp-protocol-version", "1900-01-01")]), ping).unwrap_err();
        assert_eq!(f.data["requested"], "1900-01-01");
        assert_eq!(f.data["supported"][0], MODERN);
        assert_eq!(f.id, json!("p"));
        let f = parse(headers(&[v, ("mcp-method", "tools/list")]), number).unwrap_err();
        assert_eq!(f.data["requested"], "5");
        // a notification has no id
        let n = parse(headers(&[]), note).unwrap();
        assert_eq!(
            (n.id, n.method.as_str()),
            (None, "notifications/initialized")
        );
    }

    proptest! {
        /// Why: the body is a stranger's: whatever it is, it is a request or a refusal of one
        /// with a JSON-RPC code, never a panic.
        #[test]
        fn any_body_is_a_request_or_refused_with_a_code(
            body in proptest::collection::vec(any::<u8>(), 0..200),
            version in prop_oneof![Just(None), Just(Some(MODERN.to_string())), ".{0,12}".prop_map(Some)],
        ) {
            let h = |k: &str| (k == "mcp-protocol-version").then(|| version.clone()).flatten();
            if let Err(f) = parse(h, &body) {
                prop_assert!(f.status == 400);
                prop_assert!([err::PARSE, err::INVALID_REQUEST, err::INVALID_PARAMS,
                    err::HEADER_MISMATCH, err::UNSUPPORTED_VERSION].contains(&f.code));
            }
        }

        /// Why: `Mcp-Name` is the body's tool, sent plainly or in the sentinel, or the request
        /// is refused: a proxy that routes on the header routes what the server runs.
        #[test]
        fn a_tool_s_name_header_is_served_only_when_it_is_the_body_s(
            body_name in "[a-z_]{1,10}", header_name in "[a-z_]{1,10}", sentinel in any::<bool>(),
        ) {
            let body = modern_body("tools/call", json!({"name": body_name, "arguments": {}}));
            let sent = match sentinel {
                true => format!("=?base64?{}?=", STANDARD.encode(&header_name)),
                false => header_name.clone(),
            };
            let h = headers(&[("mcp-protocol-version", MODERN), ("mcp-method", "tools/call"),
                ("mcp-name", &sent)]);
            match parse(h, &body) {
                Ok(r) => prop_assert!(r.modern && body_name == header_name),
                Err(f) => prop_assert!(f.code == err::HEADER_MISMATCH && body_name != header_name),
            }
        }

        /// Why: each tool is one door request, its arguments carried over as they came; an
        /// event's body as text or base64, as the door's events say it (`event_json`).
        #[test]
        fn each_tool_maps_onto_its_door_request(
            stream in crate::stream_name(), text in ".{0,40}", bytes in proptest::collection::vec(any::<u8>(), 0..40),
            cursor in "[A-Za-z0-9_-]{0,20}", n in any::<u32>(), epoch in any::<u64>(), seq in proptest::option::of(any::<u64>()),
            wait in any::<u64>(), limit in proptest::option::of(0u32..1000),
        ) {
            let b64 = STANDARD.encode(&bytes);
            prop_assert_eq!(door("append", &json!({"stream": stream, "text": text})),
                Ok(Door::Append { stream: stream.clone(), body: text.clone().into_bytes() }));
            prop_assert_eq!(door("append", &json!({"stream": stream, "base64": b64})),
                Ok(Door::Append { stream: stream.clone(), body: bytes.clone() }));
            prop_assert_eq!(door("read", &json!({"stream": stream, "cursor": cursor, "max_bytes": n})),
                Ok(Door::Read { stream: stream.clone(), cursor: cursor.clone(), max_bytes: Some(n) }));
            prop_assert_eq!(door("read", &json!({"stream": stream})),
                Ok(Door::Read { stream: stream.clone(), cursor: String::new(), max_bytes: None }));
            prop_assert_eq!(door("wait", &json!({"stream": stream, "cursor": cursor, "timeout_ms": wait})),
                Ok(Door::Wait { stream: stream.clone(), cursor: cursor.clone(), timeout_ms: wait.min(MAX_WAIT_MS) }));
            prop_assert_eq!(door("wait", &json!({"stream": stream})),
                Ok(Door::Wait { stream: stream.clone(), cursor: String::new(), timeout_ms: WAIT_MS }));
            prop_assert_eq!(door("list_streams", &json!({"prefix": stream, "after": cursor, "limit": limit})),
                Ok(Door::List { prefix: Some(stream.clone()), after: cursor.clone(), limit }));
            prop_assert_eq!(door("list_streams", &json!({})),
                Ok(Door::List { prefix: None, after: String::new(), limit: None }));
            prop_assert_eq!(door("claim", &json!({"stream": stream})),
                Ok(Door::Claim { stream: stream.clone() }));
            prop_assert_eq!(door("fork", &json!({"stream": stream, "at": epoch, "to": format!("{stream}-b")})),
                Ok(Door::Fork { stream: stream.clone(), at: epoch, to: format!("{stream}-b") }));
            prop_assert_eq!(door("digest", &json!({"stream": stream})),
                Ok(Door::Digest { stream: stream.clone() }));
            prop_assert_eq!(door("append_owned", &json!({"stream": stream, "epoch": epoch, "expect_seq": seq, "text": text})),
                Ok(Door::AppendOwned { stream: stream.clone(), epoch, expect_seq: seq, body: text.clone().into_bytes() }));
            // what is not the tool's arguments is its error, never a request
            for (tool, args) in [
                ("append", json!({"text": text})),
                ("append", json!({"stream": stream})),
                ("append", json!({"stream": stream, "base64": "!"})),
                ("append", json!({"stream": 1, "text": text})),
                ("read", json!({"stream": stream, "max_bytes": "x"})),
                ("read", json!({"stream": stream, "cursor": 3})),
                ("wait", json!({})),
                ("claim", json!({})),
                ("list_streams", json!({"limit": -1})),
                ("append_owned", json!({"stream": stream, "text": text})),
                ("append_owned", json!({"stream": stream, "epoch": epoch, "expect_seq": "1", "text": text})),
                ("read", json!([])),
                ("fork", json!({"stream": stream})),
                ("fork", json!({"stream": stream, "at": 1})),
                ("fork", json!({"stream": stream, "to": stream})),
                ("fork", json!({"stream": stream, "at": -1, "to": stream})),
                ("fork", json!({"stream": stream, "at": 1, "to": "__x"})),
            ] {
                prop_assert!(door(tool, &args).is_err(), "{} {}", tool, args);
            }
            // a name the door does not take, for every tool that names a stream (`named`)
            let long = "a".repeat(icecore_gateway::http::MAX_NAME + 1);
            for bad in ["__x", "_usage/acme", "a\0b", &long] {
                for tool in ["append", "read", "wait", "claim", "append_owned", "digest"] {
                    let args = json!({"stream": bad, "epoch": 1, "text": "x"});
                    prop_assert!(door(tool, &args).is_err(), "{} {}", tool, bad);
                }
            }
            // (at its bound a name is one)
            let most = json!({"stream": "a".repeat(icecore_gateway::http::MAX_NAME)});
            prop_assert!(door("read", &most).is_ok());
        }
    }

    fn rpc(method: &str, params: Value) -> Rpc {
        Rpc {
            id: Some(json!(7)),
            method: method.into(),
            params,
            modern: true,
        }
    }

    fn done(s: Step) -> Value {
        match s {
            Step::Done(v) => v,
            other => panic!("not answered here: {other:?}"),
        }
    }

    /// Why: what a client discovers and lists is what the spec says a result holds: a
    /// `resultType` on every result, caching hints on the cacheable ones, an `inputSchema` on
    /// every tool, and the stream's resource template. A legacy client's `initialize` gets a
    /// version it speaks, and no session.
    #[test]
    fn discovery_and_lists_say_what_the_spec_asks_of_them() {
        let d = reply(&json!(7), done(step(&rpc("server/discover", json!({})))));
        assert_eq!(d["id"], 7);
        let d = &d["result"];
        assert_eq!(d["resultType"], "complete");
        assert_eq!(d["supportedVersions"], json!([MODERN]));
        assert!(
            d["capabilities"]["tools"].is_object() && d["capabilities"]["resources"].is_object()
        );
        assert_eq!(
            d["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
            "icecore"
        );
        assert!(d["ttlMs"].as_u64().is_some() && d["cacheScope"] == "public");
        let t = reply(&json!(7), done(step(&rpc("tools/list", json!({})))));
        let t = &t["result"];
        assert!(t["ttlMs"].as_u64().is_some() && t["cacheScope"] == "public");
        let names: Vec<_> = t["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "append",
                "read",
                "wait",
                "list_streams",
                "claim",
                "append_owned",
                "digest",
                "fork"
            ]
        );
        for tool in t["tools"].as_array().unwrap() {
            assert_eq!(tool["inputSchema"]["type"], "object", "{tool}");
            assert!(tool["description"].is_string(), "{tool}");
            // every property a schema requires is one it describes
            for r in tool["inputSchema"]["required"]
                .as_array()
                .into_iter()
                .flatten()
            {
                assert!(
                    tool["inputSchema"]["properties"][r.as_str().unwrap()].is_object(),
                    "{tool}"
                );
            }
        }
        let r = done(step(&rpc("resources/templates/list", json!({}))));
        assert_eq!(
            r["resourceTemplates"][0]["uriTemplate"],
            "icecore://streams/{name}"
        );
        assert!(r["ttlMs"].as_u64().is_some() && r["cacheScope"] == "public");
        let r = done(step(&rpc("resources/list", json!({}))));
        assert_eq!(r["resources"], json!([]));
        let mut init = rpc("initialize", json!({"protocolVersion": "2025-06-18"}));
        init.modern = false;
        let i = done(step(&init));
        assert_eq!(i["protocolVersion"], "2025-06-18");
        assert_eq!(i["serverInfo"]["name"], "icecore");
        init.params = json!({"protocolVersion": "2030-01-01"});
        assert_eq!(done(step(&init))["protocolVersion"], LEGACY[0]);
        assert_eq!(done(step(&rpc("ping", json!({})))), json!({}));
    }

    /// Why: a notification is answered 202; a method this door has not is 404 -32601; a
    /// tool it has not, or a resource that is not a stream's, is -32602 (the protocol's
    /// error); a tool's bad arguments are the tool's error, which an agent reads and fixes.
    #[test]
    fn each_request_steps_to_its_answer() {
        let mut note = rpc("notifications/initialized", json!({}));
        note.id = None;
        assert_eq!(step(&note), Step::Accepted);
        let Step::Fail(f) = step(&rpc("tools/frobnicate", json!({}))) else {
            panic!()
        };
        assert_eq!(
            (f.status, f.code, f.id),
            (404, err::METHOD_NOT_FOUND, json!(7))
        );
        let Step::Fail(f) = step(&rpc(
            "tools/call",
            json!({"name": "frobnicate", "arguments": {}}),
        )) else {
            panic!()
        };
        assert_eq!((f.status, f.code), (200, err::INVALID_PARAMS));
        let bad = step(&rpc(
            "tools/call",
            json!({"name": "append", "arguments": {"stream": "a/b"}}),
        ));
        let Step::Done(r) = bad else {
            panic!("{bad:?}")
        };
        assert_eq!(
            (r["isError"].clone(), r["resultType"].clone()),
            (json!(true), json!("complete"))
        );
        assert!(
            r["structuredContent"]["error"]
                .as_str()
                .unwrap()
                .contains("text or base64")
        );
        let ok = step(&rpc(
            "tools/call",
            json!({"name": "claim", "arguments": {"stream": "a/b"}}),
        ));
        assert_eq!(
            ok,
            Step::Door(Door::Claim {
                stream: "a/b".into()
            })
        );
        // (no arguments at all is an empty object's)
        let none = step(&rpc("tools/call", json!({"name": "list_streams"})));
        assert_eq!(
            none,
            Step::Door(Door::List {
                prefix: None,
                after: String::new(),
                limit: None
            })
        );
        let read = step(&rpc(
            "resources/read",
            json!({"uri": "icecore://streams/a/b%20c"}),
        ));
        assert_eq!(read, Step::Read("a/b c".into()));
        for uri in [
            json!("icecore://other/a"),
            json!("icecore://streams/"),
            json!(3),
            json!("icecore://streams/%ff"),
            // a name the door does not take (`named`): the nodes' own, a ledger, NUL, too long
            json!("icecore://streams/__x"),
            json!("icecore://streams/_usage/acme"),
            json!("icecore://streams/a%00b"),
            json!(format!(
                "icecore://streams/{}",
                "a".repeat(icecore_gateway::http::MAX_NAME + 1)
            )),
        ] {
            let Step::Fail(f) = step(&rpc("resources/read", json!({"uri": uri}))) else {
                panic!("{uri}")
            };
            assert_eq!((f.code, f.data["uri"].clone()), (err::INVALID_PARAMS, uri));
        }
    }

    proptest! {
        /// Why: an agent reads a tool's answer from `structuredContent`, an older client from
        /// its text: the two are the door's answer, and a refusal is the tool's error.
        #[test]
        fn a_tool_s_result_is_the_door_s_answer_both_ways(k in "[a-z]{1,8}", v in ".{0,20}", ok in any::<bool>()) {
            let answer = json!({ k.clone(): v });
            let r = tool_result(if ok { Ok(answer.clone()) } else { Err(answer.clone()) });
            prop_assert_eq!(&r["structuredContent"], &answer);
            prop_assert_eq!(&r["isError"], &json!(!ok));
            prop_assert_eq!(&r["resultType"], &json!("complete"));
            let text: Value = serde_json::from_str(r["content"][0]["text"].as_str().unwrap()).unwrap();
            prop_assert_eq!(text, answer.clone());
            let page = resource_result("icecore://streams/x", &answer);
            prop_assert_eq!(&page["contents"][0]["uri"], &json!("icecore://streams/x"));
            prop_assert_eq!(&page["contents"][0]["mimeType"], &json!("application/json"));
            prop_assert_eq!(&page["cacheScope"], &json!("private"));
            prop_assert_eq!(page["ttlMs"].as_u64(), Some(0));
            let e = refusal(&Fail { data: answer.clone(), ..fail(400, &json!(v), err::HEADER_MISMATCH, k.clone()) });
            prop_assert_eq!(&e["error"]["code"], &json!(err::HEADER_MISMATCH));
            prop_assert_eq!(&e["error"]["message"], &json!(k));
            prop_assert_eq!(&e["error"]["data"], &answer);
            prop_assert_eq!(&e["id"], &json!(v));
            prop_assert_eq!(&e["jsonrpc"], &json!("2.0"));
        }
    }

    /// Why: a local door the viewer opens to any page (`*`, `icecore-gateway dev`) is still
    /// closed to a page's calls of an agent's tools: only an origin named is served.
    #[test]
    fn mcp_serves_the_origins_named_and_never_any() {
        let cors = ["*".to_string(), "https://a.example".into(), "*".into()];
        assert_eq!(origins(&cors), ["https://a.example"]);
        assert!(origins(&[]).is_empty());
    }

    fn declaring(method: &str, params: Value) -> Rpc {
        let mut r = rpc(method, params);
        r.params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": MODERN,
            "io.modelcontextprotocol/clientCapabilities": {
                "extensions": { "io.modelcontextprotocol/tasks": {} },
            },
        });
        r
    }

    /// Why: tasks are the extension's (2026-07-28): a server that has them says so; a client
    /// that declares the extension gets a tool that takes long as a task, and every other
    /// tool as before; one that does not gets no task, and its `tasks/*` are -32021 (the
    /// spec: a server "MUST NOT return CreateTaskResult to a client that did not include the
    /// extension capability").
    #[test]
    fn tasks_are_given_only_to_a_client_that_declares_them() {
        let d = done(step(&rpc("server/discover", json!({}))));
        assert!(d["capabilities"]["extensions"]["io.modelcontextprotocol/tasks"].is_object());
        let wait = json!({"name": "wait", "arguments": {"stream": "acme/s"}});
        let want = Door::Wait {
            stream: "acme/s".into(),
            cursor: String::new(),
            timeout_ms: WAIT_MS,
        };
        assert_eq!(
            step(&declaring("tools/call", wait.clone())),
            Step::TaskCreate(want.clone(), "wait".into(), json!({"stream": "acme/s"}))
        );
        assert_eq!(step(&rpc("tools/call", wait)), Step::Door(want));
        let fork =
            json!({"name": "fork", "arguments": {"stream": "acme/a", "at": 1, "to": "acme/b"}});
        assert!(matches!(
            step(&declaring("tools/call", fork)),
            Step::TaskCreate(Door::Fork { .. }, ..)
        ));
        // a tool that does not take long, and one whose arguments are not its own, are as before
        let read = json!({"name": "read", "arguments": {"stream": "acme/s"}});
        assert!(matches!(
            step(&declaring("tools/call", read)),
            Step::Door(Door::Read { .. })
        ));
        let bad = json!({"name": "wait", "arguments": {}});
        assert!(
            matches!(step(&declaring("tools/call", bad)), Step::Done(r) if r["isError"] == true)
        );
        let id = "0123456789abcdef0123456789abcdef";
        for (m, op) in [
            ("tasks/get", TaskOp::Get),
            ("tasks/update", TaskOp::Update),
            ("tasks/cancel", TaskOp::Cancel),
        ] {
            assert_eq!(
                step(&declaring(m, json!({"taskId": id}))),
                Step::Task(op, id.into()),
                "{m}"
            );
            let Step::Fail(f) = step(&rpc(m, json!({"taskId": id}))) else {
                panic!("{m}")
            };
            assert_eq!((f.status, f.code), (400, err::MISSING_CAPABILITY), "{m}");
            assert_eq!(
                f.data["requiredCapabilities"]["extensions"]["io.modelcontextprotocol/tasks"],
                json!({})
            );
            let Step::Fail(f) = step(&declaring(m, json!({}))) else {
                panic!("{m}")
            };
            assert_eq!(f.code, err::INVALID_PARAMS, "{m}");
        }
        // `tasks/list` and `tasks/result` are not the 2026-07-28 extension's
        for m in ["tasks/list", "tasks/result"] {
            let Step::Fail(f) = step(&declaring(m, json!({}))) else {
                panic!("{m}")
            };
            assert_eq!(f.code, err::METHOD_NOT_FOUND, "{m}");
        }
        // a task's result says it is one; any other says it is complete
        let created = json!({"resultType": "task", "taskId": id, "status": "working"});
        assert_eq!(reply(&json!(1), created)["result"]["resultType"], "task");
        assert_eq!(
            reply(&json!(1), json!({}))["result"]["resultType"],
            "complete"
        );
    }

    /// Why: a request of a task names it in `Mcp-Name` (the extension: `taskId`), as a tool's
    /// call names its tool: a proxy that routes on the header routes what the server does.
    #[test]
    fn a_task_s_request_names_it_in_its_header() {
        let id = "0123456789abcdef0123456789abcdef";
        for m in ["tasks/get", "tasks/update", "tasks/cancel"] {
            let body = modern_body(m, json!({"taskId": id}));
            let v = ("mcp-protocol-version", MODERN);
            let ok = parse(headers(&[v, ("mcp-method", m), ("mcp-name", id)]), &body);
            assert!(ok.is_ok(), "{m}: {ok:?}");
            for name in [None, Some("ffff")] {
                let mut h = vec![v, ("mcp-method", m)];
                h.extend(name.map(|n| ("mcp-name", n)));
                let f = parse(headers(&h), &body).unwrap_err();
                assert_eq!(f.code, err::HEADER_MISMATCH, "{m} {name:?}");
            }
        }
    }

    /// Why: a code is a wire value a client branches on: each is the spec's number.
    #[test]
    fn each_error_code_is_the_spec_s() {
        let codes = [
            err::PARSE,
            err::INVALID_REQUEST,
            err::METHOD_NOT_FOUND,
            err::INVALID_PARAMS,
        ];
        assert_eq!(codes, [-32700, -32600, -32601, -32602]);
        assert_eq!(
            (err::HEADER_MISMATCH, err::UNSUPPORTED_VERSION),
            (-32020, -32022)
        );
        assert_eq!((err::MISSING_CAPABILITY, err::INTERNAL), (-32021, -32603));
    }

    /// Why: a non-UTF-8 header value in the sentinel is no value at all.
    #[test]
    fn a_header_s_sentinel_decodes_or_is_none() {
        assert_eq!(header_value("=?base64?w6k=?=").as_deref(), Some("é"));
        assert_eq!(header_value("=?base64?/w==?="), None);
        assert_eq!(header_value("=?base64?!?="), None);
        assert_eq!(header_value("plain").as_deref(), Some("plain"));
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::{door, door_to};
    use icecore_gateway::testkit::{ask_with, relay};
    use std::net::SocketAddr;

    /// A modern request's headers and body.
    fn modern(method: &str, mut params: Value) -> (String, Vec<u8>) {
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": MODERN,
            "io.modelcontextprotocol/clientCapabilities": {},
        });
        let mut head = format!("mcp-protocol-version: {MODERN}\r\nmcp-method: {method}\r\n");
        if let Some(name) = params["name"].as_str().or(params["uri"].as_str()) {
            head.push_str(&format!("mcp-name: {name}\r\n"));
        }
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        (head, body.to_string().into_bytes())
    }

    /// `tool` called with `args` as `token`: its result.
    async fn call(at: SocketAddr, token: &str, tool: &str, args: Value) -> Value {
        let (head, body) = modern("tools/call", json!({"name": tool, "arguments": args}));
        let (status, said) = ask_with(at, "POST", "/mcp", token, &head, &body).await;
        assert_eq!(status, 200, "{said}");
        said["result"].clone()
    }

    /// The door's answer through the tool: its `structuredContent`, and whether it is an error.
    async fn tool(at: SocketAddr, token: &str, name: &str, args: Value) -> (bool, Value) {
        let r = call(at, token, name, args).await;
        let text: Value = serde_json::from_str(r["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text, r["structuredContent"]);
        (r["isError"] == true, r["structuredContent"].clone())
    }

    /// Why: a tool is the door's own request, under the same token and rules: what it answers,
    /// and what it refuses, is what the route answers for the same request.
    #[tokio::test]
    async fn each_tool_answers_what_its_route_answers() {
        let (at, _node, _dir) = door(|_| {}).await;
        let route = |m: &'static str,
                     p: String,
                     t: &'static str,
                     more: &'static str,
                     b: &'static [u8]| {
            async move { ask_with(at, m, &p, t, more, b).await }
        };
        let (bad, appended) = tool(
            at,
            "acme",
            "append",
            json!({"stream": "acme/s", "text": "hello"}),
        )
        .await;
        assert!(!bad && appended["seq"] == 0, "{appended}");
        let b64 = STANDARD.encode([0xff, 0, 1]);
        let (bad, _) = tool(
            at,
            "acme",
            "append",
            json!({"stream": "acme/s", "base64": b64}),
        )
        .await;
        assert!(!bad);
        let (status, page) =
            route("GET", "/v1/streams/acme/s/events".into(), "acme", "", b"").await;
        assert_eq!(status, 200);
        assert_eq!(page["events"][0]["text"], "hello");
        assert_eq!(page["events"][1]["base64"], b64);
        let (bad, read) = tool(at, "acme", "read", json!({"stream": "acme/s"})).await;
        assert!(!bad);
        assert_eq!(read, page);
        let (_, rest) = tool(
            at,
            "acme",
            "read",
            json!({"stream": "acme/s", "cursor": page["cursor"]}),
        )
        .await;
        assert_eq!(rest["events"], json!([]));
        let (_, listed) = tool(at, "acme", "list_streams", json!({})).await;
        let (_, routed) = route("GET", "/v1/streams".into(), "acme", "", b"").await;
        assert_eq!(
            (listed.clone(), listed["streams"].clone()),
            (routed, json!(["acme/s"]))
        );
        // the digest is the route's
        let (bad, digest) = tool(at, "acme", "digest", json!({"stream": "acme/s"})).await;
        let (_, routed) = route("GET", "/v1/streams/acme/s/digest".into(), "acme", "", b"").await;
        assert!(!bad && digest["digest"].is_string(), "{digest}");
        assert_eq!(digest, routed);
        // the resource is the read from the start
        let (head, body) = modern("resources/read", json!({"uri": "icecore://streams/acme/s"}));
        let (status, said) = ask_with(at, "POST", "/mcp", "acme", &head, &body).await;
        assert_eq!(status, 200, "{said}");
        let text: Value =
            serde_json::from_str(said["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text, page);
        // a stream another tenant's: not found, saying the door's refusal
        let (head, body) = modern("resources/read", json!({"uri": "icecore://streams/bolt/s"}));
        let (_, said) = ask_with(at, "POST", "/mcp", "acme", &head, &body).await;
        assert_eq!(said["error"]["code"], err::INVALID_PARAMS, "{said}");
        assert_eq!(
            said["error"]["data"]["refusal"]["code"], "forbidden",
            "{said}"
        );
        // refused as the route refuses: out of scope, read-only, a bad position
        let (_, route_403) =
            route("POST", "/v1/streams/acme/s/events".into(), "bolt", "", b"x").await;
        for (token, name, args) in [
            ("bolt", "append", json!({"stream": "acme/s", "text": "x"})),
            (
                "acme-reads",
                "append",
                json!({"stream": "acme/s", "text": "x"}),
            ),
            ("bolt", "read", json!({"stream": "acme/s"})),
            (
                "bolt",
                "wait",
                json!({"stream": "acme/s", "timeout_ms": 10}),
            ),
            ("bolt", "claim", json!({"stream": "acme/s"})),
            ("bolt", "digest", json!({"stream": "acme/s"})),
            (
                "bolt",
                "append_owned",
                json!({"stream": "acme/s", "epoch": 1, "text": "x"}),
            ),
            ("bolt", "list_streams", json!({"prefix": "acme/"})),
        ] {
            let (bad, said) = tool(at, token, name, args).await;
            assert!(bad, "{token} {name}: {said}");
            assert_eq!(said["code"], route_403["code"], "{token} {name}: {said}");
        }
        let (bad, said) = tool(
            at,
            "acme",
            "read",
            json!({"stream": "acme/s", "cursor": "junk"}),
        )
        .await;
        let (_, routed) = route(
            "GET",
            "/v1/streams/acme/s/events?cursor=junk".into(),
            "acme",
            "",
            b"",
        )
        .await;
        assert!(bad);
        assert_eq!(said, routed);
        // an owner's: claim, appends at its numbers, and the route's 409 for another number
        let (bad, claim) = tool(at, "acme", "claim", json!({"stream": "acme/o"})).await;
        assert!(!bad && claim["next_seq"] == 0, "{claim}");
        let epoch = claim["epoch"].as_u64().unwrap();
        for seq in 0..2 {
            let args = json!({"stream": "acme/o", "epoch": epoch, "expect_seq": seq, "text": "e"});
            let (bad, at_) = tool(at, "acme", "append_owned", args).await;
            assert!(!bad && at_["seq"] == seq, "{at_}");
        }
        let args = json!({"stream": "acme/o", "epoch": epoch, "expect_seq": 7, "text": "e"});
        let (bad, mcp_409) = tool(at, "acme", "append_owned", args).await;
        let more = format!("icecore-owner-epoch: {epoch}\r\nicecore-expect-seq: 7\r\n");
        let (status, route_409) =
            ask_with(at, "POST", "/v1/streams/acme/o/events", "acme", &more, b"e").await;
        assert!(bad);
        assert_eq!((status, mcp_409.clone()), (409, route_409));
        assert_eq!(mcp_409["next_seq"], 2);
        // a fork through the tool is the route's: a fresh one takes A's first events and the
        // fork event; asked again, the same answer; refused as the route refuses
        let fork = |body: &'static str| async move {
            ask_with(
                at,
                "POST",
                "/v1/streams/acme/o/fork",
                "acme",
                "",
                body.as_bytes(),
            )
            .await
        };
        let (status, routed) = fork(r#"{"at": 1, "to": "acme/o-route"}"#).await;
        assert_eq!(
            (status, routed["next_seq"].as_u64()),
            (200, Some(2)),
            "{routed}"
        );
        let (bad, forked) = tool(
            at,
            "acme",
            "fork",
            json!({"stream": "acme/o", "at": 1, "to": "acme/o-tool"}),
        )
        .await;
        assert!(!bad, "{forked}");
        assert_eq!(forked["next_seq"], routed["next_seq"], "{forked}");
        let (_, again) = fork(r#"{"at": 1, "to": "acme/o-route"}"#).await;
        let (_, tool_again) = tool(
            at,
            "acme",
            "fork",
            json!({"stream": "acme/o", "at": 1, "to": "acme/o-route"}),
        )
        .await;
        assert_eq!(tool_again, again);
        for (body, args) in [
            (
                r#"{"at": 99, "to": "acme/o-far"}"#,
                json!({"stream": "acme/o", "at": 99, "to": "acme/o-far"}),
            ),
            (
                r#"{"at": 0, "to": "acme/o-route"}"#,
                json!({"stream": "acme/o", "at": 0, "to": "acme/o-route"}),
            ),
            (
                r#"{"at": 1, "to": "bolt/x"}"#,
                json!({"stream": "acme/o", "at": 1, "to": "bolt/x"}),
            ),
        ] {
            let (status, routed) = fork(body).await;
            let (bad, said) = tool(at, "acme", "fork", args).await;
            assert!(bad && status >= 400, "{body}: {said}");
            assert_eq!(said, routed, "{body}");
        }
        let (bad, said) = tool(
            at,
            "acme",
            "fork",
            json!({"stream": "acme/s", "at": 1, "to": "acme/s2"}),
        )
        .await;
        assert!(bad);
        assert_eq!(said["code"], "not_owned", "{said}");
        // a newer claim through the route fences the tool's owner
        let (_, newer) = route("POST", "/v1/streams/acme/o/claim".into(), "acme", "", b"").await;
        let args = json!({"stream": "acme/o", "epoch": epoch, "text": "late"});
        let (bad, said) = tool(at, "acme", "append_owned", args).await;
        assert!(bad);
        assert_eq!(
            (said["code"].clone(), said["epoch"].clone()),
            (json!("fenced"), newer["epoch"].clone())
        );
    }

    /// Why: `wait` is bounded: with nothing new it ends at its bound with a position to wait
    /// from, and an event appended meanwhile ends it at once with the event.
    #[tokio::test]
    async fn a_wait_ends_at_its_bound_or_when_an_event_comes() {
        let (at, _node, _dir) = door(|_| {}).await;
        let started = icecore_gateway::clock::now();
        let (bad, page) = tool(
            at,
            "acme",
            "wait",
            json!({"stream": "acme/w", "timeout_ms": 300}),
        )
        .await;
        assert!(
            !bad && page["events"] == json!([]) && page["cursor"].is_string(),
            "{page}"
        );
        assert!(
            icecore_gateway::clock::elapsed(started) >= Duration::from_millis(300),
            "{:?}",
            icecore_gateway::clock::elapsed(started)
        );
        let cursor = page["cursor"].clone();
        let waiting = tokio::spawn(async move {
            let args = json!({"stream": "acme/w", "cursor": cursor, "timeout_ms": 20_000});
            tool(at, "acme", "wait", args).await
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let started = icecore_gateway::clock::now();
        let (status, _) =
            ask_with(at, "POST", "/v1/streams/acme/w/events", "acme", "", b"news").await;
        assert_eq!(status, 200);
        let (bad, page) = waiting.await.unwrap();
        assert!(!bad && page["events"][0]["text"] == "news", "{page}");
        assert!(
            icecore_gateway::clock::elapsed(started) < Duration::from_secs(10),
            "{:?}",
            icecore_gateway::clock::elapsed(started)
        );
    }

    /// Why: a wait holds a live feed as a tail does, so it takes a place among the tenant's
    /// tails and the door's for as long as it waits: past them it is refused (503), and a
    /// place freed lets the next through. A token cannot crowd out every tenant's tails.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wait_takes_a_tail_s_place_while_it_waits() {
        let (at, _node, _dir) =
            door(|h| h.tails = std::sync::Arc::new(tokio::sync::Semaphore::new(1))).await;
        let holding = tokio::spawn(async move {
            let args = json!({"stream": "acme/p", "timeout_ms": 20_000});
            tool(at, "acme", "wait", args).await
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (bad, said) = tool(
            at,
            "acme",
            "wait",
            json!({"stream": "acme/q", "timeout_ms": 10}),
        )
        .await;
        assert!(bad, "{said}");
        assert_eq!(said["code"], code::UNAVAILABLE, "{said}");
        // (and a tail, which shares the places)
        let (status, _) = ask_with(at, "GET", "/v1/streams/acme/q/tail", "acme", "", b"").await;
        assert_eq!(status, 503);
        // the wait ends with an event, and its place goes to the next
        let (status, _) = ask_with(at, "POST", "/v1/streams/acme/p/events", "acme", "", b"e").await;
        assert_eq!(status, 200);
        let (bad, page) = holding.await.unwrap();
        assert!(!bad && page["events"][0]["text"] == "e", "{page}");
        let (bad, said) = tool(
            at,
            "acme",
            "wait",
            json!({"stream": "acme/q", "timeout_ms": 10}),
        )
        .await;
        assert!(!bad, "{said}");
    }

    /// Why: a wait whose node goes is no wait for ever, nor an empty page: the read after it
    /// fails and the tool says so, as a tail ends with its error (`Waited::NoNode`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wait_whose_node_goes_ends_with_the_read_s_error() {
        let (_at, node, _dir) = door(|_| {}).await;
        let (via, relay) = relay(node.cfg.listen_tcp.unwrap()).await;
        let (_door, at) = door_to(via, |_| {}).await;
        let (bad, page) = tool(at, "acme", "read", json!({"stream": "acme/gone"})).await;
        assert!(!bad, "{page}");
        let cursor = page["cursor"].clone();
        let waiting = tokio::spawn(async move {
            let args = json!({"stream": "acme/gone", "cursor": cursor, "timeout_ms": 30_000});
            tool(at, "acme", "wait", args).await
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        relay.abort();
        let started = icecore_gateway::clock::now();
        let (bad, said) = waiting.await.unwrap();
        assert!(bad, "{said}");
        assert_eq!(said["code"], code::BAD_GATEWAY, "{said}");
        let took = icecore_gateway::clock::elapsed(started);
        assert!(took < Duration::from_secs(20), "{took:?}");
    }

    /// Why: an Origin not allowed is refused before the token is looked at (DNS rebinding);
    /// one the operator allows is served; `GET` and `DELETE` are 405; a notification 202
    /// with no body; a body that is not JSON a JSON-RPC parse error at 400.
    #[tokio::test]
    async fn the_endpoint_answers_what_the_transport_says() {
        let good = "https://agents.example";
        let (at, _node, _dir) = door(|h| {
            h.part_mut::<Mcp>().origins = vec![good.into()];
            h.body_timeout = Duration::from_millis(200);
        })
        .await;
        let (head, body) = modern("tools/list", json!({}));
        let evil = format!("{head}origin: https://evil.example\r\n");
        assert_eq!(
            ask_with(at, "POST", "/mcp", "nobody", &evil, &body).await.0,
            403
        );
        assert_eq!(
            ask_with(at, "POST", "/mcp", "acme", &evil, &body).await.0,
            403
        );
        let ok = format!("{head}origin: {good}\r\n");
        let (status, said) = ask_with(at, "POST", "/mcp", "acme", &ok, &body).await;
        assert_eq!(
            (status, said["result"]["tools"].as_array().map(Vec::len)),
            (200, Some(8))
        );
        assert_eq!(
            ask_with(at, "POST", "/mcp", "nobody", &head, &body).await.0,
            401
        );
        for m in ["GET", "DELETE", "PUT"] {
            assert_eq!(ask_with(at, m, "/mcp", "acme", "", b"").await.0, 405, "{m}");
        }
        let note = br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
        assert_eq!(
            ask_with(at, "POST", "/mcp", "acme", "", note).await,
            (202, Value::Null)
        );
        let (status, said) = ask_with(at, "POST", "/mcp", "acme", "", b"{").await;
        assert_eq!(
            (status, said["error"]["code"].as_i64()),
            (400, Some(err::PARSE))
        );
        let (head, body) = modern("tools/frobnicate", json!({}));
        let (status, said) = ask_with(at, "POST", "/mcp", "acme", &head, &body).await;
        let code = said["error"]["code"].as_i64();
        assert_eq!((status, code), (404, Some(err::METHOD_NOT_FOUND)), "{said}");
        // the body's bound, told before a byte of it is read
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // (and with no length, or a body shorter than its length)
        let chunked = "transfer-encoding: chunked\r\n\r\n0\r\n\r\n".to_string();
        let short = "content-length: 10\r\n\r\nabc".to_string();
        for (more, status) in [
            (format!("content-length: {}\r\n\r\n", MAX_BODY + 1), "413"),
            (format!("content-length: {MAX_BODY}\r\n\r\n"), "408"),
            (chunked, "411"),
            (short, "400"),
        ] {
            let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
            let head = format!("POST /mcp HTTP/1.1\r\nauthorization: Bearer acme\r\n{more}");
            s.write_all(head.as_bytes()).await.unwrap();
            if status == "400" {
                s.shutdown().await.unwrap();
            }
            let mut got = [0u8; 12];
            s.read_exact(&mut got).await.unwrap();
            assert_eq!(&got[9..12], status.as_bytes(), "{more}");
            // (the bound in MCP's words: `body_of` serves A2A and the proxy too)
            if status == "413" {
                let mut said = String::new();
                while !said.contains("an MCP request is at most") {
                    let mut b = [0; 4096];
                    let n = s.read(&mut b).await.unwrap();
                    assert!(n > 0, "{said}");
                    said.push_str(&String::from_utf8_lossy(&b[..n]));
                }
            }
        }
    }
}
