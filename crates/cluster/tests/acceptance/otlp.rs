//! GenAI traces over OTLP/HTTP (features/otlp.feature): the OpenTelemetry Python SDK's
//! exporter posts an agent's spans to the service's gateway's `/v1/traces`.

use super::*;
use std::io::BufRead;
use std::sync::atomic::AtomicUsize;

pub(crate) const REPO: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

/// The spans the exporter sent: their ids, and the trace of the one of no conversation.
#[derive(Debug, Default)]
pub struct Exported {
    pub(crate) spans: Vec<String>,
    pub(crate) trace: String,
    /// What a tenant appended through the gateway's HTTP door (features/export-cluster.feature).
    pub(crate) events: Vec<String>,
    /// Answers the network lost on the way back.
    lost: usize,
    /// The trace of the span `otlp_full.py`'s span links to.
    pub(crate) link: String,
}

/// Every span `stream` holds, read page by page through the HTTP door as `tenant`.
fn spans_of(w: &Mesh, tenant: &str, stream: &str) -> Vec<serde_json::Value> {
    let (mut cursor, mut out) = (String::new(), vec![]);
    loop {
        let path = format!("/v1/streams/{stream}/events?cursor={cursor}");
        let (status, said) = curl(w, tenant, &[], &path);
        assert_eq!(status, 200, "{said}");
        let page: serde_json::Value = serde_json::from_str(&said).unwrap();
        let events = page["events"].as_array().unwrap();
        if events.is_empty() {
            return out;
        }
        for e in events {
            out.push(serde_json::from_str(e["text"].as_str().unwrap()).unwrap());
        }
        cursor = page["cursor"].as_str().unwrap().into();
    }
}

/// A relay to the gateway's HTTP door that loses every `nth` answer on the way back: the
/// gateway answered, and the exporter hears its connection close instead. Where it listens,
/// and how many it lost so far.
pub async fn lossy_relay(door: u16, nth: usize) -> (u16, Arc<AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let answers = Arc::new(AtomicUsize::new(0));
    let lost = Arc::new(AtomicUsize::new(0));
    let counted = lost.clone();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (answers, lost) = (answers.clone(), lost.clone());
            tokio::spawn(async move {
                let Ok(server) = tokio::net::TcpStream::connect(("127.0.0.1", door)).await else {
                    return;
                };
                let ((mut cr, mut cw), (mut sr, mut sw)) =
                    (client.into_split(), server.into_split());
                let up = tokio::spawn(async move { tokio::io::copy(&mut cr, &mut sw).await });
                let mut buf = vec![0; 64 << 10];
                while let Ok(n @ 1..) = sr.read(&mut buf).await {
                    if answers.fetch_add(1, Ordering::Relaxed) % nth == nth - 1 {
                        lost.fetch_add(1, Ordering::Relaxed);
                        break; // (lost: both connections close)
                    }
                    if cw.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
                up.abort();
            });
        }
    });
    (port, counted)
}

#[when(
    regex = r#"^the OpenTelemetry Python SDK exports (\d+) GenAI spans of conversation "([\w-]+)" as tenant "(\w+)" through a network that loses every (\d+)th answer, and the node the gateway writes stream "([\w/-]+)" to first is killed while it does$"#
)]
async fn exports_through_a_kill(
    w: &mut Mesh,
    n: usize,
    conversation: String,
    tenant: String,
    nth: usize,
    stream: String,
) {
    let (relay, lost) = lossy_relay(w.http_port.unwrap(), nth).await;
    let url = format!("http://127.0.0.1:{relay}/v1/traces");
    let mut child = Command::new("python3")
        .arg(format!(
            "{REPO}/crates/cluster/tests/acceptance/otlp_export.py"
        ))
        .args([url, format!("tok-{tenant}"), conversation, n.to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    let lines = Arc::new(std::sync::Mutex::new(vec![]));
    let reader = {
        let (out, lines) = (child.stdout.take().unwrap(), lines.clone());
        std::thread::spawn(move || {
            for l in std::io::BufReader::new(out).lines() {
                lines.lock().unwrap().push(l.unwrap());
            }
        })
    };
    // a third of the spans ended: the node goes while the rest are exported
    let deadline = Instant::now() + Duration::from_secs(60);
    while lines.lock().unwrap().len() < n / 3 {
        assert!(Instant::now() < deadline, "the exporter is slow to start");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let first = icecore_gateway::frames::preferred(&stream, w.n);
    w.kill(first);
    w.killed = Some(first);
    let out = tokio::task::spawn_blocking(move || child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    reader.join().unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the exporter failed: {said}");
    let lines = std::mem::take(&mut *lines.lock().unwrap());
    let (trace, spans) = lines.split_last().unwrap();
    w.exported = Exported {
        spans: spans.to_vec(),
        trace: trace.strip_prefix("trace ").unwrap().into(),
        lost: lost.load(Ordering::Relaxed),
        ..Exported::default()
    };
    assert_eq!(w.exported.spans.len(), n);
}

#[then(
    regex = r#"^stream "([\w/-]+)" holds each of the exporter's spans once as tenant "(\w+)", with its GenAI fields, every other attribute and its messages$"#
)]
async fn holds_each_once(w: &mut Mesh, stream: String, tenant: String) {
    let held = spans_of(w, &tenant, &stream);
    let ids: Vec<&str> = held.iter().map(|s| s["spanId"].as_str().unwrap()).collect();
    let (mut got, mut want) = (ids.clone(), w.exported.spans.clone());
    got.sort();
    want.sort();
    assert_eq!(got, want, "each span once");
    for s in &held {
        let i = s["inputTokens"].as_u64().unwrap();
        assert_eq!(s["outputTokens"].as_u64(), Some(2 * i), "{s}");
        assert_eq!(s["requestModel"], "gpt-5", "{s}");
        assert_eq!(s["providerName"], "openai", "{s}");
        assert_eq!(s["operationName"], "chat", "{s}");
        assert_eq!(
            s["inputMessages"][0]["parts"][0]["content"],
            format!("turn {i}"),
            "{s}"
        );
        assert_eq!(s["outputMessages"][0]["role"], "assistant", "{s}");
        let a = s["attributes"].as_object().unwrap();
        let keys: Vec<&String> = a.keys().collect();
        assert_eq!(keys, ["server.address"], "{s}");
        assert_eq!(s["name"], "chat gpt-5", "{s}");
    }
}

#[then(
    regex = r#"^the exporter's span of no conversation is in its trace's stream under "([\w/-]+)" as tenant "(\w+)"$"#
)]
async fn span_of_no_conversation(w: &mut Mesh, prefix: String, tenant: String) {
    let stream = format!("{prefix}traces/{}", w.exported.trace);
    let held = spans_of(w, &tenant, &stream);
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0]["traceId"], w.exported.trace.as_str());
    assert_eq!(held[0]["operationName"], "execute_tool");
}

#[then(
    regex = r"^the network lost at least one of the gateway's answers, which the exporter sent again$"
)]
async fn lost_answers(w: &mut Mesh) {
    // (each lost answer's spans were stored and sent again: the step before found each once)
    assert!(
        w.exported.lost >= 1,
        "no answer was lost: the scenario tried no retry"
    );
}

/// Runs `otlp_full.py` against `endpoint` as `tenant` (of `service`, if any): what it sent.
pub(crate) fn export_full(
    endpoint: &str,
    tenant: &str,
    conversation: &str,
    service: &str,
) -> Exported {
    let mut args = vec![
        endpoint.to_string(),
        format!("tok-{tenant}"),
        conversation.into(),
    ];
    if !service.is_empty() {
        args.push(service.into());
    }
    let out = Command::new("python3")
        .arg(format!(
            "{REPO}/crates/cluster/tests/acceptance/otlp_full.py"
        ))
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the exporter failed: {said}");
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    let said = |what: &str| -> String {
        let line = text
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{what} ")));
        line.unwrap_or_else(|| panic!("no {what} in {text}")).into()
    };
    Exported {
        spans: vec![said("span")],
        trace: said("trace"),
        link: said("link"),
        ..Exported::default()
    }
}

#[when(
    regex = r#"^the OpenTelemetry Python SDK (?:of service "([\w-]+)" )?exports a GenAI span of conversation "([\w-]+)" with more attributes, an event and a link, and a log record of its reply, as tenant "(\w+)"(?: through a network that loses every (\d+)nd answer)?$"#
)]
async fn exports_a_whole_call(
    w: &mut Mesh,
    service: String,
    conversation: String,
    tenant: String,
    nth: String,
) {
    let (port, lost) = match nth.parse() {
        Ok(nth) => {
            let (relay, lost) = lossy_relay(w.http_port.unwrap(), nth).await;
            (relay, Some(lost))
        }
        Err(_) => (w.http_port.unwrap(), None),
    };
    let endpoint = format!("http://127.0.0.1:{port}");
    let exported = tokio::task::spawn_blocking(move || {
        export_full(&endpoint, &tenant, &conversation, &service)
    })
    .await
    .unwrap();
    w.exported = Exported {
        lost: lost.map_or(0, |l| l.load(Ordering::Relaxed)),
        ..exported
    };
}

#[then(
    regex = r#"^stream "([\w/-]+)" holds the exporter's span once as tenant "(\w+)", with every attribute it was sent, its event and link, and its messages in and out$"#
)]
async fn holds_the_whole_span(w: &mut Mesh, stream: String, tenant: String) {
    let held = spans_of(w, &tenant, &stream);
    let spans: Vec<_> = held.iter().filter(|s| s["signal"].is_null()).collect();
    assert_eq!(spans.len(), 1, "{held:?}");
    let s = spans[0];
    assert_eq!(s["version"], 3, "{s}");
    assert_eq!(
        (s["spanId"].as_str(), s["traceId"].as_str()),
        (Some(&*w.exported.spans[0]), Some(&*w.exported.trace)),
        "{s}"
    );
    assert_eq!(
        (s["conversationId"].as_str(), s["requestModel"].as_str()),
        (Some("chat-2"), Some("gpt-5")),
        "{s}"
    );
    assert_eq!(
        (s["inputTokens"].as_u64(), s["outputTokens"].as_u64()),
        (Some(3), Some(5)),
        "{s}"
    );
    let a = &s["attributes"];
    assert_eq!(
        *a,
        serde_json::json!({ "server.address": "api.openai.com", "app.user.tier": "gold", "app.retries": 2 }),
        "{s}"
    );
    assert_eq!(s["events"][0]["name"], "app.cache.miss", "{s}");
    assert_eq!(s["events"][0]["attributes"]["key"], "k-1", "{s}");
    assert_eq!(s["links"][0]["traceId"], w.exported.link.as_str(), "{s}");
    assert_eq!(s["links"][0]["attributes"]["why"], "context", "{s}");
    assert_eq!(
        s["inputMessages"],
        serde_json::json!([{ "role": "user", "parts": [{ "type": "text", "content": "hello" }] }]),
        "{s}"
    );
}

#[then(
    regex = r#"^the exporter's log record is in its trace's stream under "([\w/-]+)" once as tenant "(\w+)", found by its span's id, with its reply as a message out$"#
)]
async fn holds_the_log_record(w: &mut Mesh, prefix: String, tenant: String) {
    // (a log record names no conversation as the SDKs write it: its trace's stream, joined to
    // its span by its ids; review of an earlier change)
    let stream = format!("{prefix}traces/{}", w.exported.trace);
    let held = spans_of(w, &tenant, &stream);
    let span = w.exported.spans[0].as_str();
    let logs: Vec<_> = (held.iter())
        .filter(|s| s["signal"] == "log" && s["spanId"] == span)
        .collect();
    assert_eq!(logs.len(), 1, "{held:?}");
    let l = logs[0];
    assert_eq!(
        (l["spanId"].as_str(), l["traceId"].as_str()),
        (Some(&*w.exported.spans[0]), Some(&*w.exported.trace)),
        "{l}"
    );
    assert_eq!(l["eventName"], "gen_ai.choice", "{l}");
    let want = serde_json::json!([{ "role": "assistant", "parts": [{ "type": "text", "content": "reply" }], "finish_reason": "stop", "index": 0 }]);
    assert_eq!(l["outputMessages"], want, "{l}");
    assert!(
        l["body"].is_null(),
        "the reply is stored once, as the message: {l}"
    );
}

/// Claude Code's OTLP/JSON as it exports a session (code.claude.com/docs/en/monitoring-usage):
/// `session.id` on every record, never `gen_ai.conversation.id`; a prompt event of no trace,
/// an API request event in its interaction's trace, and the interaction's span.
fn claude_code(session: &str) -> (String, String) {
    let (trace, span) = ("5b".repeat(16), "6c".repeat(8));
    let attr = |k: &str, v: &str| serde_json::json!({ "key": k, "value": { "stringValue": v } });
    let resource = serde_json::json!({ "attributes": [attr("service.name", "claude-code")] });
    let log = |name: &str, ids: bool| {
        let mut l = serde_json::json!({
            "timeUnixNano": if ids { "1700000000000000002" } else { "1700000000000000001" },
            "body": { "stringValue": format!("claude_code.{name}") },
            "attributes": [attr("session.id", session), attr("event.name", name)],
        });
        if ids {
            (l["traceId"], l["spanId"]) = (trace.clone().into(), span.clone().into());
        }
        l
    };
    let logs = serde_json::json!({ "resourceLogs": [{ "resource": resource, "scopeLogs": [{
        "logRecords": [log("user_prompt", false), log("api_request", true)] }] }] });
    let spans = serde_json::json!({ "resourceSpans": [{ "resource": resource, "scopeSpans": [{
        "spans": [{ "traceId": trace, "spanId": span, "name": "claude_code.interaction", "kind": 1,
            "startTimeUnixNano": "1700000000000000000", "endTimeUnixNano": "1700000000000000003",
            "attributes": [attr("session.id", session), attr("span.type", "interaction")] }] }] }] });
    (logs.to_string(), spans.to_string())
}

#[when(
    regex = r#"^Claude Code exports session "([\w-]+)"'s prompt event of no trace, its API request event and its interaction span as tenant "(\w+)", and exports them all again$"#
)]
async fn claude_code_exports(w: &mut Mesh, session: String, tenant: String) {
    let (logs, spans) = claude_code(&session);
    for _ in 0..2 {
        for (path, body) in [("/v1/logs", &logs), ("/v1/traces", &spans)] {
            let json = [
                "-H",
                "Content-Type: application/json",
                "--data-binary",
                body,
            ];
            let (status, said) = curl(w, &tenant, &json, path);
            assert_eq!((status, said.as_str()), (200, "{}"), "{path}");
        }
    }
}

#[then(
    regex = r#"^stream "([\w/-]+)" holds Claude Code's prompt event, its API request event and its interaction span, each once, as tenant "(\w+)"$"#
)]
async fn holds_the_claude_code_session(w: &mut Mesh, stream: String, tenant: String) {
    let held = spans_of(w, &tenant, &stream);
    let names: Vec<_> = (held.iter())
        .map(|e| match e["signal"].as_str() {
            Some("log") => e["attributes"]["event.name"].as_str().unwrap_or_default(),
            _ => e["name"].as_str().unwrap_or_default(),
        })
        .collect();
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(
        sorted,
        ["api_request", "claude_code.interaction", "user_prompt"],
        "{held:?}"
    );
    let prompt = held
        .iter()
        .find(|e| e["signal"] == "log" && e["traceId"] == "");
    assert!(prompt.is_some(), "the prompt event of no trace: {held:?}");
}
