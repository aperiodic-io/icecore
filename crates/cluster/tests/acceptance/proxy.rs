//! The model providers' proxy (features/proxy.feature): an agent calls a model provider
//! through the service's gateway, which streams the answer back and records the call. The
//! provider is a small HTTP server in this process, which streams an answer of server-sent
//! events, each once its gate lets it.

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

/// The provider a scenario started, and what the agent sent and got.
#[derive(Debug, Default)]
pub struct Proxy {
    /// The upstream's name, and where the provider listens.
    pub upstream: Option<(String, u16)>,
    /// The path of the upstream's base the gateway is given (none: the provider's root).
    path: String,
    pub(crate) provider: Arc<Provider>,
    /// Each call the agent made as it recorded and as it replayed: its body and the answer.
    pub(crate) recorded: Vec<(Vec<u8>, Vec<u8>)>,
    replayed: Vec<Vec<u8>>,
    /// A call still on its way (its provider holds).
    held: Option<tokio::task::JoinHandle<()>>,
    /// A time travel's tenant and headers.
    travel: Option<(String, String)>,
}

#[derive(Debug)]
pub(crate) struct Provider {
    pub(crate) events: usize,
    /// The calls it was sent: each one's head (lower case) and body.
    calls: Mutex<Vec<(String, Vec<u8>)>>,
    /// An event goes once the gate lets it.
    gate: Semaphore,
    /// Down: it takes a call's connection and closes it, answering nothing.
    down: AtomicBool,
}

impl Default for Provider {
    fn default() -> Provider {
        let (calls, gate) = (Mutex::default(), Semaphore::new(0));
        Provider {
            events: 0,
            calls,
            gate,
            down: AtomicBool::new(false),
        }
    }
}

/// The answer to call `n` (from 0) of `events` server-sent events, as `upstream` frames them:
/// Anthropic's named events ending in `message_stop`, OpenAI's `data:` ending in `[DONE]`.
fn answer(upstream: &str, n: usize, events: usize) -> Vec<String> {
    (0..events)
        .map(|i| match (upstream, i) {
            ("openai", i) if i + 1 == events => "data: [DONE]\n\n".to_string(),
            ("openai", i) => format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"call {n} word {i}\"}}}}]}}\n\n"),
            (_, 0) => "event: message_start\ndata: {\"type\":\"message_start\"}\n\n".into(),
            (_, i) if i + 1 == events => "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
            (_, i) => format!("event: content_block_delta\ndata: {{\"delta\":{{\"text\":\"call {n} word {i}\"}}}}\n\n"),
        })
        .collect()
}

/// A request's head (lower case) and body, of its `content-length`.
async fn read_request(s: &mut TcpStream) -> Option<(String, Vec<u8>)> {
    let mut got = vec![];
    let end = loop {
        if let Some(at) = got.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        let mut b = [0; 4096];
        let n = s.read(&mut b).await.ok().filter(|n| *n > 0)?;
        got.extend(&b[..n]);
    };
    let head = String::from_utf8_lossy(&got[..end]).to_ascii_lowercase();
    let len: usize = (head.lines())
        .find_map(|l| l.strip_prefix("content-length: "))
        .map_or(0, |n| n.trim().parse().unwrap());
    let mut body = got[end..].to_vec();
    while body.len() < len {
        let mut b = [0; 4096];
        let n = s.read(&mut b).await.ok().filter(|n| *n > 0)?;
        body.extend(&b[..n]);
    }
    Some((head, body))
}

#[given(regex = r#"^a model provider "(\w+)" that streams (\d+) events$"#)]
async fn provider(w: &mut Mesh, upstream: String, events: usize) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let p = Arc::new(Provider {
        events,
        ..Default::default()
    });
    (w.proxy.provider, w.proxy.upstream) = (p.clone(), Some((upstream.clone(), port)));
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            let (p, upstream) = (p.clone(), upstream.clone());
            tokio::spawn(async move {
                if p.down.load(Ordering::Relaxed) {
                    return;
                }
                let Some(call) = read_request(&mut s).await else {
                    return;
                };
                let n = {
                    let mut calls = p.calls.lock().unwrap();
                    calls.push(call);
                    calls.len()
                };
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nrequest-id: req_{n}\r\n\
                     x-ratelimit-remaining-requests: 99\r\nset-cookie: provider=1\r\n\
                     access-control-allow-origin: https://provider.example\r\n\
                     access-control-allow-credentials: true\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n"
                );
                let _ = s.write_all(head.as_bytes()).await;
                for e in answer(&upstream, n - 1, p.events) {
                    p.gate.acquire().await.unwrap().forget();
                    // (each event in two chunks: the gateway cuts the copy at events' ends)
                    let (a, b) = e.as_bytes().split_at(e.len() / 2);
                    for c in [a, b] {
                        let c = [format!("{:x}\r\n", c.len()).as_bytes(), c, b"\r\n"].concat();
                        if s.write_all(&c).await.is_err() {
                            return;
                        }
                    }
                }
                let _ = s.write_all(b"0\r\n\r\n").await;
            });
        }
    });
}

#[given(regex = r#"^a model provider "(\w+)" under path "([^"]+)" that streams (\d+) events$"#)]
async fn provider_under(w: &mut Mesh, upstream: String, path: String, events: usize) {
    provider(w, upstream, events).await;
    w.proxy.path = path;
}

/// What the gateway's config says of the provider: its upstream.
pub fn upstreams(w: &Mesh) -> Option<serde_json::Value> {
    let (name, port) = w.proxy.upstream.as_ref()?;
    Some(serde_json::json!({ name: format!("http://127.0.0.1:{port}{}", w.proxy.path) }))
}

#[when(regex = r#"^the operator starts the service's gateway with upstream "(\w+)" at "([^"]+)"$"#)]
async fn gateway_with_upstream(w: &mut Mesh, name: String, base: String) {
    let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    w.http_port = Some(port);
    let cfg = serde_json::json!({
        "listen_http": format!("127.0.0.1:{port}"),
        "nodes": w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "node_token": w.token,
        "tokens": [{"token": "tok-acme", "prefixes": ["acme/"]}],
        "proxy_upstreams": { name: base },
    });
    let file = w.root().join("gateway.json");
    std::fs::write(&file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    let log = std::fs::File::create(w.root().join("gateway.log")).unwrap();
    let child = Command::new(gateway_bin())
        .arg("--config")
        .arg(file)
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .expect("spawn the gateway");
    *w.gateway.lock().unwrap() = Some(child);
}

#[then(
    regex = r#"^tenant "(\w+)"'s agent calling "(\w+)" through the proxy in session "([\w/-]+)" at "([^"]+)" is answered 400, and the provider is called no time$"#
)]
async fn call_above(w: &mut Mesh, tenant: String, upstream: String, session: String, path: String) {
    let more = format!("icecore-session: {session}\r\n");
    // (`call` sends to `<upstream>/v1/messages`)
    let to = format!("{upstream}{path}");
    let (status, got) = call(
        w.http_port.unwrap(),
        &to,
        &tenant,
        &more,
        &request(0),
        |_| true,
    )
    .await;
    assert_eq!(status, 400, "{}", String::from_utf8_lossy(&got));
    assert!(w.proxy.provider.calls.lock().unwrap().is_empty());
}

#[then(
    regex = r#"^the provider was sent the call under "([^"]+)", and the agent got none of its cookies and CORS headers$"#
)]
async fn sent_under(w: &mut Mesh, path: String) {
    let head = w.proxy.provider.calls.lock().unwrap()[0].0.clone();
    assert!(
        head.starts_with(&format!("post {path}/v1/messages ")),
        "{head}"
    );
    // (the answer's head, as the agent gets it)
    let (name, _) = w.proxy.upstream.clone().unwrap();
    w.proxy.provider.gate.add_permits(1000);
    let mut s = TcpStream::connect(("127.0.0.1", w.http_port.unwrap()))
        .await
        .unwrap();
    let body = request(0);
    let call = format!(
        "POST /v1/proxy/{name}/v1/messages HTTP/1.0\r\nicecore-key: tok-acme\r\n\
         icecore-session: acme/heads\r\ncontent-length: {}\r\n\r\n",
        body.len()
    );
    s.write_all(&[call.as_bytes(), &body].concat())
        .await
        .unwrap();
    let mut got = vec![];
    s.read_to_end(&mut got).await.unwrap();
    let got = String::from_utf8_lossy(&got).to_ascii_lowercase();
    let head = got.split("\r\n\r\n").next().unwrap();
    assert!(
        head.starts_with("http/1.0 200") && head.contains("request-id: "),
        "{head}"
    );
    assert!(
        !head.contains("set-cookie")
            && !head.contains("provider.example")
            && !head.contains("allow-credentials"),
        "{head}"
    );
}

/// Makes a call through the gateway's proxy as `tenant`, with `more` headers: the status and
/// the answer's body. `each(events)` is told how many events have come, as they come;
/// it says false to go away.
async fn call(
    port: u16,
    upstream: &str,
    tenant: &str,
    more: &str,
    body: &[u8],
    mut each: impl FnMut(usize) -> bool,
) -> (u16, Vec<u8>) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    // (HTTP/1.0: the answer ends with the connection, and comes as it was sent)
    let head = format!(
        "POST /v1/proxy/{upstream}/v1/messages HTTP/1.0\r\nicecore-key: tok-{tenant}\r\n\
         x-api-key: sk-agent\r\nanthropic-version: 2023-06-01\r\ncontent-type: application/json\r\n\
         {more}content-length: {}\r\n\r\n",
        body.len()
    );
    s.write_all(&[head.as_bytes(), body].concat())
        .await
        .unwrap();
    let (mut got, mut seen) = (vec![], 0);
    loop {
        let mut b = [0; 4096];
        let n = tokio::time::timeout(Duration::from_secs(20), s.read(&mut b))
            .await
            .expect("the answer stalls")
            .unwrap();
        if n == 0 {
            break;
        }
        got.extend(&b[..n]);
        if let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
            let events = got[end + 4..].windows(2).filter(|w| w == b"\n\n").count();
            if events > seen {
                seen = events;
                if !each(events) {
                    return (0, vec![]);
                }
            }
        }
    }
    let end = got
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("an answer")
        + 4;
    let status = String::from_utf8_lossy(&got[..end])
        .split(' ')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, got[end..].to_vec())
}

fn request(n: usize) -> Vec<u8> {
    let turns: Vec<String> = (0..=n)
        .map(|i| format!("{{\"role\":\"user\",\"content\":\"turn {i}\"}}"))
        .collect();
    format!(
        "{{\"model\":\"m\",\"stream\":true,\"messages\":[{}]}}",
        turns.join(",")
    )
    .into_bytes()
}

#[when(
    regex = r#"^tenant "(\w+)"'s agent calls "(\w+)" through the proxy in session "([\w/-]+)", reading each event before the provider sends the next$"#
)]
async fn calls_reading_each(w: &mut Mesh, tenant: String, upstream: String, session: String) {
    let p = w.proxy.provider.clone();
    p.gate.add_permits(1);
    let body = request(0);
    let more = format!("icecore-session: {session}\r\n");
    // (the provider sends an event only once the agent has the one before: an answer held
    // back anywhere on the way stalls)
    let (status, got) = call(
        w.http_port.unwrap(),
        &upstream,
        &tenant,
        &more,
        &body,
        |_| {
            p.gate.add_permits(1);
            true
        },
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&got));
    w.proxy.recorded.push((body, got));
}

#[when(
    regex = r#"^tenant "(\w+)"'s agent calls "(\w+)" through the proxy in session "([\w/-]+)", and the provider holds after (\d+) events$"#
)]
async fn calls_held(w: &mut Mesh, tenant: String, upstream: String, session: String, n: usize) {
    w.proxy.provider.gate.add_permits(n);
    let more = format!("icecore-session: {session}\r\n");
    let port = w.http_port.unwrap();
    w.proxy.recorded.push((request(0), vec![]));
    w.proxy.held = Some(tokio::spawn(async move {
        call(port, &upstream, &tenant, &more, &request(0), |_| true).await;
    }));
}

#[when(
    regex = r#"^tenant "(\w+)"'s agent calls "(\w+)" through the proxy in session "([\w/-]+)", and goes away after (\d+) events$"#
)]
async fn calls_and_goes(w: &mut Mesh, tenant: String, upstream: String, session: String, n: usize) {
    let p = w.proxy.provider.clone();
    p.gate.add_permits(n);
    let more = format!("icecore-session: {session}\r\n");
    let port = w.http_port.unwrap();
    call(port, &upstream, &tenant, &more, &request(0), |seen| {
        seen < n
    })
    .await;
    w.proxy.recorded.push((request(0), vec![]));
    // (the rest of the answer comes once the agent is gone)
    tokio::time::sleep(Duration::from_millis(300)).await;
    p.gate.add_permits(1000);
}

#[when(
    regex = r#"^tenant "(\w+)"'s agent calls "(\w+)" through the proxy in session "([\w/-]+)" (\d+) times, each call longer than the last$"#
)]
async fn calls_times(w: &mut Mesh, tenant: String, upstream: String, session: String, n: usize) {
    w.proxy.provider.gate.add_permits(1000);
    let more = format!("icecore-session: {session}\r\n");
    for i in 0..n {
        let (status, got) = call(
            w.http_port.unwrap(),
            &upstream,
            &tenant,
            &more,
            &request(i),
            |_| true,
        )
        .await;
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&got));
        w.proxy.recorded.push((request(i), got));
    }
}

#[when(
    regex = r#"^tenant "(\w+)"'s agent makes the same (\d+) calls replaying session "([\w/-]+)" as session "([\w/-]+)"$"#
)]
async fn replays(w: &mut Mesh, tenant: String, n: usize, recorded: String, session: String) {
    let more = format!("icecore-replay: {recorded}\r\nicecore-session: {session}\r\n");
    let upstream = w.proxy.upstream.clone().unwrap().0;
    for i in 0..n {
        let (status, got) = call(
            w.http_port.unwrap(),
            &upstream,
            &tenant,
            &more,
            &request(i),
            |_| true,
        )
        .await;
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&got));
        w.proxy.replayed.push(got);
    }
}

#[then(regex = r#"^the agent got the provider's answer byte for byte$"#)]
async fn got_answer(w: &mut Mesh) {
    let (name, _) = w.proxy.upstream.clone().unwrap();
    let want = answer(&name, 0, w.proxy.provider.events).concat();
    assert_eq!(String::from_utf8_lossy(&w.proxy.recorded[0].1), want);
}

#[then(regex = r#"^the provider was sent the agent's own headers, and none of Icecore's$"#)]
async fn provider_sent(w: &mut Mesh) {
    let (head, body) = w.proxy.provider.calls.lock().unwrap()[0].clone();
    assert!(head.starts_with("post /v1/messages http/1.1"), "{head}");
    for h in [
        "x-api-key: sk-agent",
        "anthropic-version: 2023-06-01",
        "content-type: application/json",
    ] {
        assert!(head.contains(h), "{h} in {head}");
    }
    assert!(!head.contains("icecore-"), "{head}");
    assert_eq!(body, w.proxy.recorded[0].0);
}

/// The recording in `stream`, as JSON events, read with the tenant's token.
fn recording(w: &Mesh, stream: &str) -> Vec<serde_json::Value> {
    let path = format!("/v1/streams/{stream}/events?max_bytes=8388608");
    let (status, said) = curl(w, "acme", &[], &path);
    assert_eq!(status, 200, "{said}");
    let page: serde_json::Value = serde_json::from_str(&said).unwrap();
    (page["events"].as_array().unwrap().iter())
        .map(|e| serde_json::from_str(e["text"].as_str().unwrap()).unwrap())
        .collect()
}

/// The answer's bytes in a recording.
fn recorded_text(events: &[serde_json::Value]) -> String {
    (events.iter().filter(|e| e["type"] == "body"))
        .map(|e| e["text"].as_str().unwrap())
        .collect()
}

#[then(
    regex = r#"^stream "([\w/-]+)" holds the request and the whole answer, with its request id$"#
)]
async fn holds_whole(w: &mut Mesh, stream: String) {
    let deadline = Instant::now() + Duration::from_secs(20);
    let events = loop {
        let events = recording(w, &stream);
        if events.last().is_some_and(|e| e["type"] == "end") {
            break events;
        }
        assert!(Instant::now() < deadline, "{events:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let (name, _) = w.proxy.upstream.clone().unwrap();
    let req = &events[0];
    assert_eq!(
        (req["type"].as_str(), req["upstream"].as_str()),
        (Some("request"), Some(name.as_str()))
    );
    assert_eq!(
        (req["method"].as_str(), req["path"].as_str()),
        (Some("POST"), Some("/v1/messages"))
    );
    assert_eq!(
        req["body"].as_str().unwrap().as_bytes(),
        w.proxy.recorded[0].0
    );
    assert_eq!(events[1]["type"], "response");
    assert_eq!(events[1]["status"], 200);
    assert_eq!(events[1]["headers"]["request-id"], "req_1");
    assert_eq!(events[1]["headers"]["x-ratelimit-remaining-requests"], "99");
    assert_eq!(
        recorded_text(&events),
        answer(&name, 0, w.proxy.provider.events).concat()
    );
    assert_eq!(events.last().unwrap()["done"], true);
}

#[when(regex = r#"^stream "([\w/-]+)" holds (\d+) calls, each answered whole$"#)]
#[then(regex = r#"^stream "([\w/-]+)" holds (\d+) calls, each answered whole$"#)]
async fn holds_calls(w: &mut Mesh, stream: String, n: usize) {
    let deadline = Instant::now() + Duration::from_secs(20);
    // (a call answered and ended, or one a time travel copied whole)
    let done =
        |e: &serde_json::Value| (e["type"] == "end" || e["type"] == "call") && e["done"] == true;
    while recording(w, &stream).iter().filter(|e| done(e)).count() < n {
        assert!(Instant::now() < deadline, "{:?}", recording(w, &stream));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[when(
    regex = r#"^stream "([\w/-]+)" holds the request and the answer's first (\d+) events(, unfinished)?$"#
)]
#[then(
    regex = r#"^stream "([\w/-]+)" holds the request and the answer's first (\d+) events(, unfinished)?$"#
)]
async fn holds_first(w: &mut Mesh, stream: String, n: usize, unfinished: String) {
    let (name, _) = w.proxy.upstream.clone().unwrap();
    let want = answer(&name, 0, w.proxy.provider.events)[..n].concat();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let events = recording(w, &stream);
        let text = recorded_text(&events);
        if text == want {
            assert_eq!(events[0]["type"], "request");
            assert!(events.iter().all(|e| e["type"] != "end"), "{events:?}");
            break;
        }
        assert!(unfinished.is_empty() && want.starts_with(&text), "{text:?}");
        assert!(Instant::now() < deadline, "{text:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if !unfinished.is_empty()
        && let Some(h) = w.proxy.held.take()
    {
        h.abort();
    }
}

#[then(
    regex = r#"^the agent got each recorded answer byte for byte, and the provider was called (\d+) times in all$"#
)]
async fn replayed_all(w: &mut Mesh, n: usize) {
    let recorded: Vec<_> = w.proxy.recorded.iter().map(|r| r.1.clone()).collect();
    assert_eq!(w.proxy.replayed, recorded);
    assert_eq!(w.proxy.provider.calls.lock().unwrap().len(), n);
}

#[then(
    regex = r#"^a call replaying session "([\w/-]+)" as session "([\w/-]+)" that is not the first call recorded is answered (\d+), saying code "(\w+)"$"#
)]
async fn replay_differs(
    w: &mut Mesh,
    recorded: String,
    session: String,
    status: u16,
    code: String,
) {
    let more = format!("icecore-replay: {recorded}\r\nicecore-session: {session}\r\n");
    let upstream = w.proxy.upstream.clone().unwrap().0;
    let (got, said) = call(
        w.http_port.unwrap(),
        &upstream,
        "acme",
        &more,
        &request(1),
        |_| true,
    )
    .await;
    let said: serde_json::Value = serde_json::from_slice(&said).unwrap();
    assert_eq!(
        (got, said["code"].as_str()),
        (status, Some(code.as_str())),
        "{said}"
    );
}

/// The body of a call the recording does not hold: the agent takes another course.
fn new_request() -> Vec<u8> {
    b"{\"model\":\"m\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"another course\"}]}".to_vec()
}

#[when(
    regex = r#"^tenant "(\w+)"'s agent replays session "([\w/-]+)" up to call (\d+) as session "([\w/-]+)" with the provider down$"#
)]
async fn time_travels(
    w: &mut Mesh,
    tenant: String,
    recorded: String,
    until: usize,
    session: String,
) {
    let more = format!(
        "icecore-replay: {recorded}\r\nicecore-session: {session}\r\nicecore-replay-until: {until}\r\n"
    );
    let upstream = w.proxy.upstream.clone().unwrap().0;
    w.proxy.provider.down.store(true, Ordering::Relaxed);
    for i in 0..until {
        let (status, got) = call(
            w.http_port.unwrap(),
            &upstream,
            &tenant,
            &more,
            &request(i),
            |_| true,
        )
        .await;
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&got));
        w.proxy.replayed.push(got);
    }
    w.proxy.travel = Some((tenant, more));
}

#[when(
    regex = r#"^tenant "(\w+)"'s agent makes a new call in that time travel with the provider up$"#
)]
async fn travels_on(w: &mut Mesh, _tenant: String) {
    let (tenant, more) = w.proxy.travel.clone().unwrap();
    let upstream = w.proxy.upstream.clone().unwrap().0;
    w.proxy.provider.down.store(false, Ordering::Relaxed);
    let (status, got) = call(
        w.http_port.unwrap(),
        &upstream,
        &tenant,
        &more,
        &new_request(),
        |_| true,
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&got));
    w.proxy.replayed.push(got);
}

#[then(
    regex = r#"^a second run of that time travel is answered (\d+), saying code "(\w+)", and records nothing$"#
)]
async fn travels_again(w: &mut Mesh, want: u16, code: String) {
    let (tenant, more) = w.proxy.travel.clone().unwrap();
    let upstream = w.proxy.upstream.clone().unwrap().0;
    let asked = w.proxy.provider.calls.lock().unwrap().len();
    let (status, said) = call(
        w.http_port.unwrap(),
        &upstream,
        &tenant,
        &more,
        &request(0),
        |_| true,
    )
    .await;
    let said: serde_json::Value = serde_json::from_slice(&said).unwrap();
    assert_eq!(
        (status, said["code"].as_str()),
        (want, Some(code.as_str())),
        "{said}"
    );
    assert_eq!(w.proxy.provider.calls.lock().unwrap().len(), asked);
}

#[then(
    regex = r#"^the agent got the first (\d+) recorded answers, and the provider's answer to the new call$"#
)]
async fn time_travelled(w: &mut Mesh, n: usize) {
    let recorded: Vec<_> = w.proxy.recorded[..n].iter().map(|r| r.1.clone()).collect();
    assert_eq!(w.proxy.replayed[..n], recorded[..]);
    // (the provider's next answer: the call after those it was sent while recording)
    let calls = w.proxy.provider.calls.lock().unwrap().clone();
    let (name, _) = w.proxy.upstream.clone().unwrap();
    assert_eq!(calls.last().unwrap().1, new_request());
    let want = answer(&name, calls.len() - 1, w.proxy.provider.events).concat();
    assert_eq!(String::from_utf8_lossy(&w.proxy.replayed[n]), want);
    assert_eq!(
        calls.len(),
        w.proxy.recorded.len() + 1,
        "the provider was asked for a replayed call"
    );
}

#[then(
    regex = r#"^replaying session "([\w/-]+)" with the provider down answers the (\d+) recorded calls and the new one$"#
)]
async fn replays_fork(w: &mut Mesh, fork: String, n: usize) {
    let more = format!("icecore-replay: {fork}\r\nicecore-session: {fork}-again\r\n");
    let upstream = w.proxy.upstream.clone().unwrap().0;
    w.proxy.provider.down.store(true, Ordering::Relaxed);
    let bodies = (0..n).map(request).chain([new_request()]);
    for (i, body) in bodies.enumerate() {
        let (status, got) = call(
            w.http_port.unwrap(),
            &upstream,
            "acme",
            &more,
            &body,
            |_| true,
        )
        .await;
        assert_eq!(status, 200, "call {i}: {}", String::from_utf8_lossy(&got));
        assert_eq!(got, w.proxy.replayed[i], "call {i}");
    }
}
