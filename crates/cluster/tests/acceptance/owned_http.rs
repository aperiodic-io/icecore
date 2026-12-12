//! Owned streams over HTTP (features/owned-http.feature): a client with no SDK claims a
//! stream through the service's gateway and appends under its claim's epoch, with `curl`.

use super::*;
use std::collections::HashMap;

/// The claims a scenario's clients hold, by client: the tenant and the epoch; the events
/// acknowledged of each stream, and the bodies of those the append step sent.
#[derive(Debug, Default)]
pub struct HttpOwned {
    claims: HashMap<String, (String, u64)>,
    acked: HashMap<String, u64>,
    sent: HashMap<String, Vec<String>>,
    /// Each client's last claim's answer, and each stream's latest checkpoint (F1-4).
    answers: HashMap<String, serde_json::Value>,
    ckpts: HashMap<String, serde_json::Value>,
}

/// Posts `body` to `stream`'s events as `client`'s claim, with more headers: the status and
/// the answer as JSON.
fn post(
    w: &Mesh,
    client: &str,
    stream: &str,
    more: &[&str],
    body: &[u8],
) -> (u16, serde_json::Value) {
    post_to(w, client, stream, "events", more, body)
}

/// As `post`, to the stream's route `route` (`events`, `checkpoint`, `handoff`).
fn post_to(
    w: &Mesh,
    client: &str,
    stream: &str,
    route: &str,
    more: &[&str],
    body: &[u8],
) -> (u16, serde_json::Value) {
    let (tenant, epoch) = w.http_owned.claims[client].clone();
    let file = w.root().join("owned.bin");
    std::fs::write(&file, body).unwrap();
    let (data, epoch) = (
        format!("@{}", file.display()),
        format!("Icecore-Owner-Epoch: {epoch}"),
    );
    let mut args = vec!["-X", "POST", "-H", &epoch, "--data-binary", &data];
    for h in more {
        args.extend(["-H", h]);
    }
    let (status, said) = curl(w, &tenant, &args, &format!("/v1/streams/{stream}/{route}"));
    (
        status,
        serde_json::from_str(&said).unwrap_or(serde_json::Value::String(said)),
    )
}

#[when(
    regex = r#"^client "(\w+)" claims stream "([\w/-]+)" over HTTP as tenant "(\w+)", holding every event acknowledged$"#
)]
async fn claims(w: &mut Mesh, client: String, stream: String, tenant: String) {
    let (status, said) = curl(
        w,
        &tenant,
        &["-X", "POST"],
        &format!("/v1/streams/{stream}/claim"),
    );
    assert_eq!(status, 200, "{said}");
    let at: serde_json::Value = serde_json::from_str(&said).unwrap();
    let acked = w.http_owned.acked.get(&stream).copied().unwrap_or(0);
    assert_eq!(at["next_seq"].as_u64(), Some(acked), "{said}");
    let epoch = at["epoch"].as_u64().expect("an epoch");
    w.http_owned.answers.insert(client.clone(), at);
    w.http_owned.claims.insert(client, (tenant, epoch));
}

#[when(
    regex = r#"^client "(\w+)" (writes a checkpoint to|hands) stream "([\w/-]+)"(?: off to "([\w-]+)")? over HTTP(?:, noting "([^"]*)")?$"#
)]
async fn control_event(
    w: &mut Mesh,
    client: String,
    what: String,
    stream: String,
    to: String,
    note: String,
) {
    let seq = w.http_owned.acked.get(&stream).copied().unwrap_or(0);
    let (route, body) = match what.as_str() {
        "hands" => ("handoff", serde_json::json!({ "to": to, "note": note })),
        _ => (
            "checkpoint",
            serde_json::json!({ "client": client, "at": seq }),
        ),
    };
    let ct = ["Content-Type: application/json"];
    let (status, at) = post_to(w, &client, &stream, route, &ct, body.to_string().as_bytes());
    assert_eq!((status, at["seq"].as_u64()), (200, Some(seq)), "{at}");
    w.http_owned.acked.insert(stream.clone(), seq + 1);
    let epoch = w.http_owned.claims[&client].1;
    let event = match route {
        "handoff" => {
            serde_json::json!({ "type": "handoff", "from": epoch, "to": to, "note": note })
        }
        _ => {
            w.http_owned.ckpts.insert(
                stream.clone(),
                serde_json::json!({ "seq": seq, "state": body }),
            );
            serde_json::json!({ "type": "checkpoint", "state": body })
        }
    };
    w.http_owned
        .sent
        .entry(stream)
        .or_default()
        .push(event.to_string());
}

#[then(
    regex = r#"^client "(\w+)"'s claim of stream "([\w/-]+)" was told its checkpoint and client "(\w+)"'s handoff to "([\w-]+)", noting "([^"]*)"$"#
)]
async fn claim_told(
    w: &mut Mesh,
    client: String,
    stream: String,
    from: String,
    to: String,
    note: String,
) {
    let at = &w.http_owned.answers[&client];
    assert_eq!(at["checkpoint"], w.http_owned.ckpts[&stream], "{at}");
    let seq = w.http_owned.acked[&stream] - 1;
    let from = w.http_owned.claims[&from].1;
    let want = serde_json::json!({ "seq": seq, "from": from, "to": to, "note": note });
    assert_eq!(at["last_handoff"], want, "{at}");
}

#[when(
    regex = r#"^client "(\w+)" appends (\d+) (events?|encoded events) to stream "([\w/-]+)" over HTTP$"#
)]
async fn appends(w: &mut Mesh, client: String, n: u64, how: String, stream: String) {
    // (an encoded event is of the claim's own log: its arena starts in it, at the claim)
    let start = w.http_owned.acked.get(&stream).copied().unwrap_or(0);
    let mut enc = icecore_cluster::extents::Encoder::new(Default::default());
    for _ in 0..n {
        let seq = w.http_owned.acked.get(&stream).copied().unwrap_or(0);
        let event = format!("{{\"client\":\"{client}\",\"event\":{seq}}}").into_bytes();
        let (status, at) = match how.as_str() {
            "events" | "event" => post(
                w,
                &client,
                &stream,
                &["Content-Type: application/json"],
                &event,
            ),
            _ => {
                let body = enc.encode(seq - start, &event).unwrap();
                let ct = "Content-Type: application/x-icecore-extents";
                post(w, &client, &stream, &[ct], &body)
            }
        };
        assert_eq!(status, 200, "{at}");
        assert_eq!(
            at["seq"].as_u64(),
            Some(seq),
            "{client}'s event numbered past a gap: {at}"
        );
        w.http_owned.acked.insert(stream.clone(), seq + 1);
        let sent = w.http_owned.sent.entry(stream.clone()).or_default();
        sent.push(String::from_utf8(event).unwrap());
    }
}

/// The bodies of a page's events (`/events`' answer, or a tail's message), in order.
fn texts(page: &serde_json::Value) -> Vec<String> {
    let events = page["events"].as_array().cloned().unwrap_or_default();
    events
        .iter()
        .map(|e| e["text"].as_str().unwrap_or("<not text>").to_string())
        .collect()
}

/// One request to the gateway over a connection of its own, as a client's HTTP library sends
/// it (no process started between an answer and the next request, as `curl` is): the status
/// and the body.
async fn ask(
    w: &Mesh,
    tenant: &str,
    method: &str,
    path: &str,
    head: &str,
    body: &[u8],
) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let token = w.keys.get(tenant).cloned();
    let token = token.unwrap_or(format!("tok-{tenant}"));
    let at = ("127.0.0.1", w.http_port.unwrap());
    let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer {token}\r\nconnection: close\r\n{head}content-length: {}\r\n\r\n",
        body.len()
    );
    s.write_all(&[req.as_bytes(), body].concat()).await.unwrap();
    let mut got = vec![];
    s.read_to_end(&mut got).await.unwrap();
    let got = String::from_utf8_lossy(&got).to_string();
    let (head, body) = got.split_once("\r\n\r\n").unwrap();
    (
        head.split(' ').nth(1).unwrap().parse().unwrap(),
        body.to_string(),
    )
}

#[then(
    regex = r#"^each of client "(\w+)"'s next (\d+) events to stream "([\w/-]+)" over HTTP is read at once by (\d+) readers as tenant "(\w+)"$"#
)]
async fn read_at_once(
    w: &mut Mesh,
    client: String,
    n: u64,
    stream: String,
    readers: usize,
    tenant: String,
) {
    let (owner, epoch) = w.http_owned.claims[&client].clone();
    let head = format!("icecore-owner-epoch: {epoch}\r\ncontent-type: application/json\r\n");
    let path = format!("/v1/streams/{stream}/events");
    for _ in 0..n {
        let seq = w.http_owned.acked.get(&stream).copied().unwrap_or(0);
        let event = format!("{{\"client\":\"{client}\",\"event\":{seq}}}");
        let (status, at) = ask(w, &owner, "POST", &path, &head, event.as_bytes()).await;
        assert_eq!(status, 200, "{at}");
        w.http_owned.acked.insert(stream.clone(), seq + 1);
        w.http_owned
            .sent
            .entry(stream.clone())
            .or_default()
            .push(event);
        // each reader a connection of its own, all asking as soon as the append is answered
        let asks = (0..readers).map(|_| ask(w, &tenant, "GET", &path, "", b""));
        for (status, said) in futures::future::join_all(asks).await {
            assert_eq!(status, 200, "{said}");
            let page = serde_json::from_str(&said).unwrap();
            assert_eq!(
                texts(&page),
                w.http_owned.sent[&stream],
                "after event {seq}"
            );
        }
    }
}

#[then(
    regex = r#"^a read of stream "([\w/-]+)" over HTTP as tenant "(\w+)" gives back every event the clients appended, whole and in order$"#
)]
async fn read_back(w: &mut Mesh, stream: String, tenant: String) {
    // (an owner's events are read once its owner told the nodes they are acknowledged,
    // which it does after the append: within 10 s)
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (mut got, mut cursor) = (vec![], String::new());
        loop {
            let path = format!("/v1/streams/{stream}/events?cursor={cursor}");
            let (status, said) = curl(w, &tenant, &[], &path);
            assert_eq!(status, 200, "{said}");
            let page: serde_json::Value = serde_json::from_str(&said).unwrap();
            let more = texts(&page);
            if more.is_empty() {
                break;
            }
            got.extend(more);
            cursor = page["cursor"].as_str().unwrap().to_string();
        }
        let sent = &w.http_owned.sent[&stream];
        if got.len() >= sent.len() || Instant::now() > deadline {
            assert_eq!(&got, sent);
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(
    regex = r#"^a tail of stream "([\w/-]+)" over HTTP as tenant "(\w+)" gives back every event the clients appended, whole and in order$"#
)]
async fn tail_back(w: &mut Mesh, stream: String, tenant: String) {
    // (a tail runs until it is cut: 3 s, then what it said is read)
    let path = format!("/v1/streams/{stream}/tail");
    let (status, said) = curl(w, &tenant, &["-N", "--max-time", "3"], &path);
    assert_eq!(status, 200, "{said}");
    let got: Vec<String> = (said.lines())
        .filter_map(|l| l.strip_prefix("data: "))
        .flat_map(|d| texts(&serde_json::from_str(d).unwrap()))
        .collect();
    assert_eq!(got, w.http_owned.sent[&stream]);
}

#[then(
    regex = r#"^client "(\w+)"'s next append to stream "([\w/-]+)" over HTTP is answered (\d+), saying code "(\w+)"(?: and client "(\w+)"'s epoch)?$"#
)]
async fn answered(
    w: &mut Mesh,
    client: String,
    stream: String,
    status: u16,
    code: String,
    newer: String,
) {
    let (got, at) = post(w, &client, &stream, &[], b"late");
    assert_eq!(
        (got, at["code"].as_str()),
        (status, Some(code.as_str())),
        "{at}"
    );
    if !newer.is_empty() {
        assert_eq!(
            at["epoch"].as_u64(),
            Some(w.http_owned.claims[&newer].1),
            "{at}"
        );
    }
    if code == "deleted" {
        w.http_owned.acked.remove(&stream);
    }
}

#[then(
    regex = r#"^client "(\w+)"'s append to stream "([\w/-]+)" over HTTP expecting sequence number (\d+) is answered (\d+)(?:, saying code "(\w+)" and next sequence number (\d+))?$"#
)]
async fn expecting(
    w: &mut Mesh,
    client: String,
    stream: String,
    expect: u64,
    status: u16,
    code: String,
    next: String,
) {
    let x = format!("Icecore-Expect-Seq: {expect}");
    let (got, at) = post(w, &client, &stream, &[&x], b"expected");
    assert_eq!(got, status, "{at}");
    if code.is_empty() {
        assert_eq!(at["seq"].as_u64(), Some(expect), "{at}");
        w.http_owned.acked.insert(stream, expect + 1);
    } else {
        assert_eq!(at["code"].as_str(), Some(code.as_str()), "{at}");
        assert_eq!(at["next_seq"].as_u64(), next.parse().ok(), "{at}");
    }
}

#[then(
    regex = r#"^client "(\w+)"'s next event to stream "([\w/-]+)" takes sequence number (\d+)$"#
)]
async fn next_takes(w: &mut Mesh, client: String, stream: String, seq: u64) {
    assert_eq!(w.http_owned.acked.get(&stream).copied().unwrap_or(0), seq);
    let (status, at) = post(w, &client, &stream, &[], b"next");
    assert_eq!((status, at["seq"].as_u64()), (200, Some(seq)), "{at}");
    w.http_owned.acked.insert(stream, seq + 1);
}

#[when(regex = r#"^stream "([\w/-]+)" is deleted over HTTP as tenant "(\w+)"$"#)]
async fn deleted(w: &mut Mesh, stream: String, tenant: String) {
    let (status, said) = curl(
        w,
        &tenant,
        &["-X", "DELETE"],
        &format!("/v1/streams/{stream}"),
    );
    assert_eq!(status, 200, "{said}");
}

/// Posts a fork of `from` at `at` to `to` as `tenant`: the status and the answer as JSON.
fn fork(w: &Mesh, tenant: &str, from: &str, at: u64, to: &str) -> (u16, serde_json::Value) {
    let body = serde_json::json!({ "at": at, "to": to }).to_string();
    let (status, said) = curl(
        w,
        tenant,
        &["-X", "POST", "--data-binary", &body],
        &format!("/v1/streams/{from}/fork"),
    );
    (
        status,
        serde_json::from_str(&said).unwrap_or(serde_json::Value::String(said)),
    )
}

#[when(
    regex = r#"^client "(\w+)" forks stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" over HTTP as tenant "(\w+)"$"#
)]
async fn forks(w: &mut Mesh, client: String, from: String, at: u64, to: String, tenant: String) {
    let (status, said) = fork(w, &tenant, &from, at, &to);
    assert_eq!(status, 200, "{said}");
    // (B's own events after the fork's, if it wrote some before)
    let acked = w.http_owned.acked.get(&to).copied().unwrap_or(at + 1);
    assert_eq!(said["next_seq"].as_u64(), Some(acked), "{said}");
    let epoch = said["epoch"].as_u64().expect("an epoch");
    w.http_owned.claims.insert(client, (tenant, epoch));
    w.http_owned.acked.insert(to, acked);
}

/// (the copy runs on a node, which may have finished it after the gateway that asked died:
/// asked again, the fork is whole, and the client claims it to write)
#[when(
    regex = r#"^client "(\w+)" forks stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" over HTTP as tenant "(\w+)", and claims it if the node finished it$"#
)]
async fn forks_or_claims(
    w: &mut Mesh,
    client: String,
    from: String,
    at: u64,
    to: String,
    tenant: String,
) {
    let (status, said) = fork(w, &tenant, &from, at, &to);
    assert_eq!(status, 200, "{said}");
    w.http_owned.acked.insert(to.clone(), at + 1);
    match said["whole"].as_bool() {
        Some(true) => claims(w, client, to, tenant).await,
        _ => {
            assert_eq!(said["next_seq"].as_u64(), Some(at + 1), "{said}");
            let epoch = said["epoch"].as_u64().expect("an epoch");
            w.http_owned.claims.insert(client, (tenant, epoch));
        }
    }
}

/// What a reader of the nodes reads of owned stream `stream` (the SDK's, over TCP), by
/// sequence number, once it reads `want` events (or 20 s went by).
pub(crate) async fn read_owned(w: &Mesh, stream: &str, want: usize) -> Vec<Vec<u8>> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut c = sdk(w).consumer_at(stream, icecore_client::Cursor::new());
        let mut got = std::collections::BTreeMap::new();
        loop {
            let evs = c.poll(4 << 20).await.unwrap();
            if evs.is_empty() {
                break;
            }
            got.extend(evs.into_iter().map(|e| (e.seq, e.payload.to_vec())));
        }
        if got.len() >= want || Instant::now() > deadline {
            assert!(
                got.keys().copied().eq(0..got.len() as u64),
                "{stream} read past a gap"
            );
            return got.into_values().collect();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[when(
    regex = r#"^client "(\w+)" forks stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" over HTTP as tenant "(\w+)", and the gateway is killed and restarted while it copies$"#
)]
async fn forks_killed(
    w: &mut Mesh,
    _client: String,
    from: String,
    at: u64,
    to: String,
    tenant: String,
) {
    let body = serde_json::json!({ "at": at, "to": to }).to_string();
    let url = format!(
        "http://127.0.0.1:{}/v1/streams/{from}/fork",
        w.http_port.unwrap()
    );
    let mut req = Command::new("curl")
        .args(["-sS", "-X", "POST", "--data-binary", &body])
        .args(["-H", &format!("Authorization: Bearer tok-{tenant}"), &url])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("curl");
    // killed once B holds a third of A's events: the fork asked again goes on from there
    let deadline = Instant::now() + Duration::from_secs(20);
    let nodes = sdk(w);
    loop {
        let mut c = nodes.consumer_at(&to, icecore_client::Cursor::new());
        let mut copied = 0;
        loop {
            let n = c.poll(4 << 20).await.unwrap().len();
            copied += n;
            if n == 0 {
                break;
            }
        }
        if copied as u64 >= at / 3 {
            break;
        }
        assert!(Instant::now() < deadline, "the fork copied {copied} events");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    if let Some(mut c) = w.gateway.lock().unwrap().take() {
        let _ = c.kill(); // SIGKILL
        let _ = c.wait();
    }
    let _ = req.wait();
    w.start_gateway().await;
}

/// (the copy runs on a node, which goes on once the gateway that asked is killed: B holds a
/// prefix of A's first `at`, or all of them and the fork event)
#[then(
    regex = r#"^a reader of stream "([\w/-]+)" reads a prefix of the fork of the first (\d+) events of stream "([\w/-]+)", as far as the node that copies it got$"#
)]
async fn reads_part(w: &mut Mesh, to: String, at: usize, from: String) {
    let a = read_owned(w, &from, at).await;
    let b = read_owned(w, &to, 1).await;
    assert!(
        !b.is_empty() && b.len() <= at + 1,
        "B holds {} events",
        b.len()
    );
    let copied = b.len().min(at);
    assert_eq!(b[..copied], a[..copied], "B is not a prefix of A");
    if b.len() > at {
        let event: serde_json::Value = serde_json::from_slice(&b[at]).unwrap();
        assert_eq!(
            event,
            serde_json::json!({"type": "fork", "from": from, "at": at})
        );
    }
}

#[then(
    regex = r#"^a reader of stream "([\w/-]+)" reads the first (\d+) events of stream "([\w/-]+)", the fork event, and (\d+) more$"#
)]
async fn reads_fork(w: &mut Mesh, to: String, at: usize, from: String, more: usize) {
    let a = read_owned(w, &from, at).await;
    let b = read_owned(w, &to, at + 1 + more).await;
    assert_eq!(b.len(), at + 1 + more, "B's events");
    assert!(b[..at] == a[..at], "B's first {at} are not A's");
    let event: serde_json::Value = serde_json::from_slice(&b[at]).unwrap();
    assert_eq!(
        event,
        serde_json::json!({"type": "fork", "from": from, "at": at})
    );
    // and a client with no SDK reads the same over HTTP, page by page
    let tenant = to.split('/').next().unwrap();
    let (mut got, mut cursor) = (vec![], String::new());
    while got.len() < b.len() {
        let path = format!("/v1/streams/{to}/events?cursor={cursor}");
        let (status, said) = curl(w, tenant, &[], &path);
        assert_eq!(status, 200, "{said}");
        let page: serde_json::Value = serde_json::from_str(&said).unwrap();
        let events = page["events"].as_array().unwrap();
        assert!(!events.is_empty(), "{to} over HTTP ends at {}", got.len());
        for e in events {
            assert_eq!(e["seq"].as_u64(), Some(got.len() as u64), "{e}");
            got.push(icecore_gateway::http::event_body(e).unwrap());
        }
        cursor = page["cursor"].as_str().unwrap().to_string();
    }
    assert!(
        got == b,
        "{to} over HTTP is not what the nodes' reader reads"
    );
}

#[then(
    regex = r#"^forking stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" over HTTP as tenant "(\w+)" is answered (\d+), saying code "(\w+)"$"#
)]
async fn fork_refused(
    w: &mut Mesh,
    from: String,
    at: u64,
    to: String,
    tenant: String,
    status: u16,
    code: String,
) {
    let (got, said) = fork(w, &tenant, &from, at, &to);
    assert_eq!(
        (got, said["code"].as_str()),
        (status, Some(code.as_str())),
        "{said}"
    );
}

#[then(regex = r#"^no node holds a stream under "([\w/-]+)"$"#)]
async fn holds_none(w: &mut Mesh, prefix: String) {
    let got = sdk(w).streams(&prefix).await.unwrap();
    assert!(got.is_empty(), "{got:?}");
}

#[then(
    regex = r#"^forking stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" over HTTP as tenant "(\w+)" finds it whole$"#
)]
async fn fork_whole(w: &mut Mesh, from: String, at: u64, to: String, tenant: String) {
    let (status, said) = fork(w, &tenant, &from, at, &to);
    assert_eq!(
        (status, said["whole"].as_bool()),
        (200, Some(true)),
        "{said}"
    );
}

/// The CLI (`icecore fork <from> --at <n> <to>`) run as `tenant`: whether it succeeded, and
/// what it printed and said.
fn cli_fork(w: &mut Mesh, tenant: &str, from: &str, at: u64, to: &str) -> (bool, String, String) {
    w.keys
        .entry(tenant.into())
        .or_insert_with(|| format!("tok-{tenant}"));
    let at = at.to_string();
    let args = ["fork", from, "--at", &at, to];
    clients::ran(clients::client(w, "the CLI", tenant, &args))
}

#[when(
    regex = r#"^the CLI forks stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" as tenant "(\w+)", told the fork's epoch and its next sequence number (\d+)$"#
)]
async fn cli_forks(w: &mut Mesh, from: String, at: u64, to: String, tenant: String, next: u64) {
    let (ok, out, err) = cli_fork(w, &tenant, &from, at, &to);
    assert!(ok, "{err}");
    let said: serde_json::Value = serde_json::from_str(out.trim()).expect(&out);
    assert_eq!(said["next_seq"].as_u64(), Some(next), "{said}");
    let epoch = said["epoch"].as_u64().expect("an epoch");
    w.http_owned
        .claims
        .insert("the CLI".into(), (tenant, epoch));
    w.http_owned.acked.insert(to, next);
}

#[then(
    regex = r#"^the CLI forking stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" as tenant "(\w+)" is told it is whole$"#
)]
async fn cli_fork_whole(w: &mut Mesh, from: String, at: u64, to: String, tenant: String) {
    let (ok, out, err) = cli_fork(w, &tenant, &from, at, &to);
    assert!(ok, "{err}");
    assert_eq!(out.trim(), r#"{"whole":true}"#);
}

#[then(
    regex = r#"^the CLI forking stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" as tenant "(\w+)" is refused, saying "([^"]+)"$"#
)]
async fn cli_fork_refused(
    w: &mut Mesh,
    from: String,
    at: u64,
    to: String,
    tenant: String,
    says: String,
) {
    let (ok, out, err) = cli_fork(w, &tenant, &from, at, &to);
    assert!(!ok && out.is_empty(), "{out}");
    assert!(err.contains(&says), "{err}");
}
