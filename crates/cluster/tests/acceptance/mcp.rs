//! Agents over MCP (features/mcp.feature): the service's gateway's `POST /mcp`, called with
//! `curl` as an agent's MCP client sends it.

use super::*;
use serde_json::{Value, json};
use std::collections::HashMap;

const MODERN: &str = "2026-07-28";

/// What a scenario's agents hold: the position each has read its inbox to, the messages
/// each sent, and each owner's stream and claim.
#[derive(Debug, Default)]
pub struct Mcp {
    cursors: HashMap<String, String>,
    sent: HashMap<String, u64>,
    owners: HashMap<String, (String, u64)>,
    /// The agent's task: its reference (the official SDK's), or its id.
    task: String,
}

/// An agent's inbox: the stream other agents send it messages on.
fn inbox(agent: &str) -> String {
    format!("acme/agents/{agent}")
}

/// Posts `body` to `/mcp` as `tenant` ("": no token) with `headers`: the status, the
/// response's head, and its body as JSON (null if it is none).
fn post(w: &Mesh, tenant: &str, headers: &[String], body: &Value) -> (u16, String, Value) {
    let (head, file) = (w.root().join("mcp.head"), w.root().join("mcp.json"));
    std::fs::write(&file, body.to_string()).unwrap();
    let (head_s, data) = (head.display().to_string(), format!("@{}", file.display()));
    let mut args = vec!["-X", "POST", "-D", &head_s, "--data-binary", &data];
    args.extend(["-H", "Content-Type: application/json"]);
    args.extend(["-H", "Accept: application/json, text/event-stream"]);
    for h in headers {
        args.extend(["-H", h]);
    }
    let (status, said) = curl(w, tenant, &args, "/mcp");
    let head = std::fs::read_to_string(&head).unwrap_or_default();
    (
        status,
        head,
        serde_json::from_str(&said).unwrap_or(Value::Null),
    )
}

/// A request of the 2026-07-28 revision, its headers as its body says.
fn modern(method: &str, mut params: Value) -> (Vec<String>, Value) {
    params["_meta"] = json!({
        "io.modelcontextprotocol/protocolVersion": MODERN,
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {"name": "acceptance", "version": "1"},
    });
    let mut headers = vec![
        format!("MCP-Protocol-Version: {MODERN}"),
        format!("Mcp-Method: {method}"),
    ];
    if let Some(name) = params["name"].as_str().or(params["uri"].as_str()) {
        headers.push(format!("Mcp-Name: {name}"));
    }
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    (headers, body)
}

/// Calls `tool` with `args` as tenant "acme": its result (200, and no protocol error).
fn call(w: &Mesh, tool: &str, args: Value) -> Value {
    let (headers, body) = modern("tools/call", json!({"name": tool, "arguments": args}));
    let (status, _, said) = post(w, "acme", &headers, &body);
    assert_eq!(status, 200, "{tool}: {said}");
    let r = said["result"].clone();
    assert_eq!(r["resultType"], "complete", "{tool}: {said}");
    r
}

/// As `call`, and the tool did what it was asked: its answer.
fn ok(w: &Mesh, tool: &str, args: Value) -> Value {
    let r = call(w, tool, args);
    assert_eq!(r["isError"], false, "{tool}: {r}");
    r["structuredContent"].clone()
}

/// The messages of a page's events, as JSON.
fn messages(page: &Value) -> Vec<Value> {
    let events = page["events"].as_array().expect("a page's events");
    let text = |e: &Value| serde_json::from_str(e["text"].as_str().expect("text")).unwrap();
    events.iter().map(text).collect()
}

#[given(
    regex = r#"^the service's gateway where tenant "(\w+)" holds a token for "([\w/]+)", allowing origin "([^"]+)"$"#
)]
async fn gateway_allowing(w: &mut Mesh, tenant: String, prefix: String, origin: String) {
    // the operator's config with the origin added, the gateway started again on it
    let tokens = json!([{"token": format!("tok-{tenant}"), "prefixes": [prefix]}]);
    service_gateway_of(w, tokens, "").await;
    let file = w.root().join("gateway.json");
    let mut cfg: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    cfg["cors_origins"] = json!([origin]);
    std::fs::write(&file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    restart_gateway(w).await;
}

#[when(
    regex = r#"^agent "(\w+)" sends (\d+) messages to agent "(\w+)" over MCP as tenant "acme"$"#
)]
async fn sends(w: &mut Mesh, from: String, n: u64, to: String) {
    for _ in 0..n {
        let k = w.mcp.sent.get(&from).copied().unwrap_or(0);
        let text = json!({"from": from, "n": k}).to_string();
        let at = ok(w, "append", json!({"stream": inbox(&to), "text": text}));
        assert!(at["seq"].is_u64(), "{at}");
        w.mcp.sent.insert(from.clone(), k + 1);
    }
}

#[when(regex = r#"^agent "(\w+)" waits for its messages over MCP and answers each$"#)]
async fn answers(w: &mut Mesh, agent: String) {
    // every message sent to it so far, each once and in order, then an answer to each
    let want: u64 = w.mcp.sent.values().sum();
    let mut got = w
        .mcp
        .cursors
        .get(&format!("{agent}-n"))
        .map_or(0, |n| n.parse().unwrap());
    let deadline = Instant::now() + Duration::from_secs(60);
    while got < want {
        assert!(
            Instant::now() < deadline,
            "{agent} has {got} of {want} messages"
        );
        let cursor = w.mcp.cursors.get(&agent).cloned().unwrap_or_default();
        let args = json!({"stream": inbox(&agent), "cursor": cursor, "timeout_ms": 5000});
        let page = ok(w, "wait", args);
        for m in messages(&page) {
            assert_eq!(m["n"].as_u64(), Some(got), "{agent}'s messages: {page}");
            let from = m["from"].as_str().unwrap();
            let text = json!({"from": agent, "answer": got}).to_string();
            ok(w, "append", json!({"stream": inbox(from), "text": text}));
            got += 1;
        }
        let next = page["cursor"].as_str().expect("a position").to_string();
        w.mcp.cursors.insert(agent.clone(), next);
    }
    w.mcp.cursors.insert(format!("{agent}-n"), got.to_string());
}

#[then(regex = r#"^agent "(\w+)" reads (\d+) answers over MCP, each once and in order$"#)]
async fn reads_answers(w: &mut Mesh, agent: String, n: u64) {
    let (mut got, mut cursor) = (vec![], String::new());
    loop {
        let page = ok(
            w,
            "read",
            json!({"stream": inbox(&agent), "cursor": cursor}),
        );
        let more = messages(&page);
        if more.is_empty() {
            break;
        }
        got.extend(more.iter().map(|m| m["answer"].as_u64().unwrap()));
        cursor = page["cursor"].as_str().unwrap().to_string();
    }
    assert_eq!(got, (0..n).collect::<Vec<_>>());
}

#[then(regex = r#"^agent "(\w+)" lists streams "([\w/-]+)" and "([\w/-]+)" over MCP$"#)]
async fn lists(w: &mut Mesh, _agent: String, a: String, b: String) {
    let page = ok(w, "list_streams", json!({"prefix": "acme/agents/"}));
    assert_eq!(page["streams"], json!([a, b]), "{page}");
}

#[then(regex = r#"^agent "(\w+)" reads the resource "([^"]+)" and finds (\d+) messages$"#)]
async fn reads_resource(w: &mut Mesh, _agent: String, uri: String, n: usize) {
    let (headers, body) = modern("resources/read", json!({"uri": uri}));
    let (status, _, said) = post(w, "acme", &headers, &body);
    assert_eq!(status, 200, "{said}");
    let content = &said["result"]["contents"][0];
    assert_eq!(content["uri"], json!(uri), "{said}");
    let page: Value = serde_json::from_str(content["text"].as_str().unwrap()).unwrap();
    assert_eq!(messages(&page).len(), n, "{page}");
}

#[then(
    regex = r#"^agent "(\w+)"'s wait over MCP for (\d+) ms finds nothing and gives a position$"#
)]
async fn waits_for_nothing(w: &mut Mesh, agent: String, ms: u64) {
    let started = Instant::now();
    let page = ok(
        w,
        "wait",
        json!({"stream": inbox(&agent), "timeout_ms": ms}),
    );
    let took = started.elapsed();
    assert_eq!(page["events"], json!([]), "{page}");
    assert!(page["cursor"].is_string(), "{page}");
    assert!(took >= Duration::from_millis(ms) / 2, "waited {took:?}");
    assert!(
        took < Duration::from_millis(ms) + Duration::from_secs(5),
        "waited {took:?}"
    );
}

/// A request of the legacy revision: no `_meta`, the version in its header once initialized.
fn legacy(w: &Mesh, method: &str, id: Option<u64>, params: Value) -> (u16, String, Value) {
    let mut body = json!({"jsonrpc": "2.0", "method": method, "params": params});
    if let Some(id) = id {
        body["id"] = id.into();
    }
    let headers = match method {
        "initialize" => vec![],
        _ => vec!["MCP-Protocol-Version: 2025-11-25".to_string()],
    };
    post(w, "acme", &headers, &body)
}

#[then(
    regex = r#"^a legacy MCP client initializes as tenant "acme" with revision "([\d-]+)" and is given no session$"#
)]
async fn legacy_initializes(w: &mut Mesh, version: String) {
    let params = json!({"protocolVersion": version, "capabilities": {},
        "clientInfo": {"name": "legacy", "version": "1"}});
    let (status, head, said) = legacy(w, "initialize", Some(0), params);
    assert_eq!(status, 200, "{said}");
    assert_eq!(said["result"]["protocolVersion"], json!(version), "{said}");
    assert!(
        said["result"]["capabilities"]["tools"].is_object(),
        "{said}"
    );
    assert!(!head.to_lowercase().contains("mcp-session-id"), "{head}");
}

#[then(regex = r#"^a legacy MCP client's notification "([\w/]+)" is answered 202$"#)]
async fn legacy_notification(w: &mut Mesh, method: String) {
    let (status, _, said) = legacy(w, &method, None, json!({}));
    assert_eq!((status, said), (202, Value::Null));
}

#[then(regex = r"^a legacy MCP client's ping is answered$")]
async fn legacy_ping(w: &mut Mesh) {
    let (status, _, said) = legacy(w, "ping", Some(1), json!({}));
    assert_eq!((status, said["id"].as_u64()), (200, Some(1)), "{said}");
    assert!(said["result"].is_object(), "{said}");
}

#[then(regex = r#"^a legacy MCP client lists the tools "([\w, ]+)"$"#)]
async fn legacy_lists(w: &mut Mesh, names: String) {
    let (status, _, said) = legacy(w, "tools/list", Some(2), json!({}));
    assert_eq!(status, 200, "{said}");
    let tools = said["result"]["tools"].as_array().expect("tools");
    let got: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(got.join(", "), names);
    assert!(tools.iter().all(|t| t["inputSchema"]["type"] == "object"));
}

#[when(
    regex = r#"^agent "(\w+)" claims stream "([\w/-]+)" over MCP and appends (\d+) events as its owner$"#
)]
async fn claims_and_appends(w: &mut Mesh, agent: String, stream: String, n: u64) {
    let claim = ok(w, "claim", json!({"stream": stream}));
    let (epoch, next) = (
        claim["epoch"].as_u64().unwrap(),
        claim["next_seq"].as_u64().unwrap(),
    );
    // (what the owners before it appended, all of it: the new owner's numbers follow on)
    let before: u64 = w.mcp.sent.get(&stream).copied().unwrap_or(0);
    assert_eq!(next, before, "{claim}");
    for seq in next..next + n {
        let args = json!({"stream": stream, "epoch": epoch, "expect_seq": seq,
            "text": format!("{agent} {seq}")});
        let at = ok(w, "append_owned", args);
        assert_eq!(at["seq"].as_u64(), Some(seq), "{at}");
    }
    w.mcp.sent.insert(stream.clone(), next + n);
    w.mcp.owners.insert(agent, (stream, epoch));
}

#[then(
    regex = r#"^agent "(\w+)"'s next owned append over MCP is the tool's error, saying code "(\w+)"$"#
)]
async fn owned_refused(w: &mut Mesh, agent: String, code: String) {
    let (stream, epoch) = w.mcp.owners[&agent].clone();
    let r = call(
        w,
        "append_owned",
        json!({"stream": stream, "epoch": epoch, "text": "late"}),
    );
    assert_eq!(r["isError"], true, "{r}");
    assert_eq!(r["structuredContent"]["code"], json!(code), "{r}");
}

#[then(
    regex = r"^an MCP request whose Mcp-Name header is not its tool's is answered 400 with error -32020$"
)]
async fn name_mismatch(w: &mut Mesh) {
    let (mut headers, body) = modern("tools/call", json!({"name": "read", "arguments": {}}));
    headers.retain(|h| !h.starts_with("Mcp-Name"));
    headers.push("Mcp-Name: append".into());
    let (status, _, said) = post(w, "acme", &headers, &body);
    assert_eq!(
        (status, said["error"]["code"].as_i64()),
        (400, Some(-32020)),
        "{said}"
    );
}

#[then(
    regex = r#"^an MCP request of revision "([\d-]+)" is answered 400 with error -32022, naming revision "([\d-]+)"$"#
)]
async fn unsupported(w: &mut Mesh, asked: String, served: String) {
    let (mut headers, mut body) = modern("tools/list", json!({}));
    headers[0] = format!("MCP-Protocol-Version: {asked}");
    body["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] = json!(asked);
    let (status, _, said) = post(w, "acme", &headers, &body);
    assert_eq!(
        (status, said["error"]["code"].as_i64()),
        (400, Some(-32022)),
        "{said}"
    );
    let supported = said["error"]["data"]["supported"].as_array().unwrap();
    assert!(supported.contains(&json!(served)), "{said}");
    assert_eq!(said["error"]["data"]["requested"], json!(asked), "{said}");
}

#[then(regex = r"^an MCP request with no token is answered 401$")]
async fn no_token(w: &mut Mesh) {
    let (headers, body) = modern("tools/list", json!({}));
    assert_eq!(post(w, "", &headers, &body).0, 401);
}

#[then(regex = r#"^an MCP request from origin "([^"]+)" is answered (\d+)$"#)]
async fn from_origin(w: &mut Mesh, origin: String, status: u16) {
    let (mut headers, body) = modern("tools/list", json!({}));
    headers.push(format!("Origin: {origin}"));
    let (got, _, said) = post(w, "acme", &headers, &body);
    assert_eq!(got, status, "{said}");
}

#[then(regex = r"^a (GET|DELETE) of the MCP endpoint is answered 405$")]
async fn not_allowed(w: &mut Mesh, method: String) {
    let (status, said) = curl(w, "acme", &["-X", &method], "/mcp");
    assert_eq!(status, 405, "{said}");
}

#[then(
    regex = r#"^agent "(\w+)"'s digest of stream "([\w/-]+)" over MCP is the gateway's digest of it$"#
)]
async fn digests(w: &mut Mesh, _agent: String, stream: String) {
    let d = ok(w, "digest", json!({"stream": stream}));
    let (status, said) = curl(w, "acme", &[], &format!("/v1/streams/{stream}/digest"));
    assert_eq!(status, 200, "{said}");
    let routed: Value = serde_json::from_str(&said).unwrap();
    assert!(d["digest"].is_string(), "{d}");
    assert_eq!(d, routed);
}

/// The official SDK's client (`mcp-tasks/tasks.mjs`), its packages installed once a run as the
/// lockfile pins them: what it prints.
fn sdk(w: &Mesh, args: &[&str]) -> String {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    let dir = format!("{}/tests/acceptance/mcp-tasks", env!("CARGO_MANIFEST_DIR"));
    INSTALLED.call_once(|| {
        let out = Command::new("npm")
            .args(["ci", "--ignore-scripts", "--no-audit", "--no-fund"])
            .current_dir(&dir)
            .output()
            .expect("npm");
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    });
    let url = format!("http://127.0.0.1:{}/mcp", w.http_port.unwrap());
    let out = Command::new("node")
        .arg("tasks.mjs")
        .args(args.iter().take(1))
        .arg(url)
        .arg("tok-acme")
        .args(args.iter().skip(1))
        .current_dir(&dir)
        .output()
        .expect("node");
    let said = String::from_utf8_lossy(&out.stdout).to_string();
    let why = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}{why}");
    said.trim().to_string()
}

#[when(
    regex = r#"^an agent with the official MCP SDK starts "wait" on stream "([\w/-]+)" for (\d+) ms as a task, keeps its reference and goes$"#
)]
async fn sdk_starts(w: &mut Mesh, stream: String, ms: u64) {
    let reference = sdk(w, &["start", &stream, &ms.to_string()]);
    let r: Value = serde_json::from_str(&reference).expect("a reference");
    assert_eq!(r["generation"], "v2", "{r}");
    w.mcp.task = reference;
}

#[then(
    regex = r#"^the agent with the official MCP SDK resumes the task from its reference and it completed with that message$"#
)]
async fn sdk_resumes(w: &mut Mesh) {
    let said = sdk(w, &["resume", &w.mcp.task.clone()]);
    let outcome: Value = serde_json::from_str(&said).expect("an outcome");
    assert_eq!(outcome["status"], "completed", "{outcome}");
    let page = &outcome["result"]["structuredContent"];
    assert_eq!(messages(page).len(), 1, "{outcome}");
    assert_eq!(messages(page)[0]["from"], "bob", "{outcome}");
}

#[when(
    regex = r#"^agent "(\w+)" sends 1 message to stream "([\w/-]+)" over MCP as tenant "acme"$"#
)]
async fn sends_to_stream(w: &mut Mesh, from: String, stream: String) {
    let text = json!({"from": from, "n": 0}).to_string();
    ok(w, "append", json!({"stream": stream, "text": text}));
}

/// A request of a client that declares the tasks extension.
fn declaring(method: &str, params: Value) -> (Vec<String>, Value) {
    let (mut headers, mut body) = modern(method, params);
    body["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"] =
        json!({"extensions": {"io.modelcontextprotocol/tasks": {}}});
    if let Some(id) = body["params"]["taskId"].as_str() {
        headers.push(format!("Mcp-Name: {id}"));
    }
    (headers, body)
}

#[when(
    regex = r#"^an agent that declares tasks starts "wait" on stream "([\w/-]+)" for (\d+) ms as a task$"#
)]
async fn declares_and_starts(w: &mut Mesh, stream: String, ms: u64) {
    let args = json!({"stream": stream, "timeout_ms": ms});
    let (headers, body) = declaring("tools/call", json!({"name": "wait", "arguments": args}));
    let (status, _, said) = post(w, "acme", &headers, &body);
    assert_eq!(status, 200, "{said}");
    assert_eq!(said["result"]["resultType"], "task", "{said}");
    w.mcp.task = said["result"]["taskId"].as_str().unwrap().to_string();
}

#[when(regex = r"^the agent cancels its task$")]
async fn cancels(w: &mut Mesh) {
    let (headers, body) = declaring("tasks/cancel", json!({"taskId": w.mcp.task}));
    let (status, _, said) = post(w, "acme", &headers, &body);
    assert_eq!(
        (status, said["result"]["resultType"].as_str()),
        (200, Some("complete")),
        "{said}"
    );
}

fn task_status(w: &Mesh) -> String {
    let (headers, body) = declaring("tasks/get", json!({"taskId": w.mcp.task}));
    let (status, _, said) = post(w, "acme", &headers, &body);
    assert_eq!(status, 200, "{said}");
    said["result"]["status"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

#[then(regex = r#"^the agent's task is "(\w+)", and still is a second later$"#)]
async fn task_is(w: &mut Mesh, want: String) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while task_status(w) == "working" && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(task_status(w), want);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(task_status(w), want);
}

#[then(
    regex = r#"^a client that does not declare tasks gets the answer of "wait" on stream "([\w/-]+)" for (\d+) ms itself$"#
)]
async fn undeclared_wait(w: &mut Mesh, stream: String, ms: u64) {
    let r = call(w, "wait", json!({"stream": stream, "timeout_ms": ms}));
    assert_eq!(
        (r["resultType"].as_str(), r["isError"].as_bool()),
        (Some("complete"), Some(false)),
        "{r}"
    );
    assert!(r["structuredContent"]["cursor"].is_string(), "{r}");
}

#[then(regex = r#"^a client that does not declare tasks is answered -32021 to "tasks/get"$"#)]
async fn undeclared_tasks(w: &mut Mesh) {
    let id = "0123456789abcdef0123456789abcdef";
    let (mut headers, body) = modern("tasks/get", json!({"taskId": id}));
    headers.push(format!("Mcp-Name: {id}"));
    let (status, _, said) = post(w, "acme", &headers, &body);
    assert_eq!(
        (status, said["error"]["code"].as_i64()),
        (400, Some(-32021)),
        "{said}"
    );
}

#[when(
    regex = r#"^agent "(\w+)" forks stream "([\w/-]+)" at (\d+) to "([\w/-]+)" over MCP and appends to the fork as its owner$"#
)]
async fn forks(w: &mut Mesh, agent: String, stream: String, at: u64, to: String) {
    // the fork holds the stream's first `at` events and the fork event; its owner goes on
    let f = ok(w, "fork", json!({"stream": stream, "at": at, "to": to}));
    assert_eq!(f["next_seq"].as_u64(), Some(at + 1), "{f}");
    let args = json!({"stream": to, "epoch": f["epoch"], "expect_seq": at + 1,
        "text": format!("{agent} after the fork")});
    let a = ok(w, "append_owned", args);
    assert_eq!(a["seq"].as_u64(), Some(at + 1), "{a}");
    // asked again, the same fork: whole, with nothing appended twice
    let again = ok(w, "fork", json!({"stream": stream, "at": at, "to": to}));
    assert_eq!(again["whole"], true, "{again}");
}
