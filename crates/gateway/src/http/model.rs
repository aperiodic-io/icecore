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
    let door = Http::open_with(&cfg, share, crate::PRODUCTS).unwrap();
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
    Ok((Http::open_with(cfg, shared, crate::PRODUCTS)?, counted))
}

/// `open_counted`'s door.
pub(crate) fn open(cfg: &Config) -> Result<Arc<Http>> {
    Ok(open_counted(cfg)?.0)
}

/// A door no node can say anything of a key to (`Counted::unsaid`): as with no node up.
fn open_unsaid(cfg: &Config) -> Arc<Http> {
    let admit = |_: &Client| Counted::unsaid() as Arc<dyn admit::Admit>;
    Http::open_with(cfg, Shared::open(cfg, admit).unwrap(), crate::PRODUCTS).unwrap()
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
        let (status, a) = ask_with(at, "POST", "/v1/streams/acme/o/events", "acme", &head, e).await;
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
    let code = |r: (u16, serde_json::Value)| (r.0, r.1["code"].as_str().unwrap_or("").to_string());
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
                let (status, r) = ask_with(at, "POST", path, "acme", &a_epoch, p.as_bytes()).await;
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
                    let _ = ask_with(at, "POST", path, "acme", p, format!("o{e}").as_bytes()).await;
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
    let bytes = |name: &str| {
        door.writers
            .lock()
            .peek(name)
            .unwrap()
            .try_lock()
            .unwrap()
            .bytes
    };
    holds("acme/a", 4);
    tokio::time::sleep(idle - Duration::from_millis(1)).await;
    assert_eq!(bytes("acme/a"), 4, "in use");
    tokio::time::sleep(idle / 2).await;
    assert_eq!(bytes("acme/a"), 0, "idle");
    // at `open_streams` both stay; one more puts the one idle longest out
    holds("acme/b", 0);
    assert_eq!(door.writers.lock().len(), 2);
    holds("acme/c", 0);
    assert!(!door.writers.lock().contains("acme/a"));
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
async fn an_agent_s_stream_takes_raw_events_in_one_record_and_refuses_what_was_encoded_before() {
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
    let a: serde_json::Value = serde_json::from_str(got.split_once("\r\n\r\n").unwrap().1).unwrap();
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

/// Why (the Resume model's rule A): a client with no SDK commits through the door, and a
/// commit behind its group's (a late or retried one) moves nothing; it takes its group back on
/// purpose with `?rewind=true`, the next generation, which the position says.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_commit_through_the_door_moves_nothing_and_a_rewind_takes_the_group_back() {
    let dir = tempfile::tempdir().unwrap();
    let (_held, node_at) = icecore_node::test_util::reserve();
    let mut node = one_node(dir.path());
    node.listen_tcp = Some(node_at);
    let node = Node::open(node).await.unwrap();
    node.spawn_listeners().await.unwrap();
    let (_door, at) = door_to(node_at, |_| {}).await;
    let s = "/v1/streams/acme/s";
    for i in 0..2 {
        let (status, a) = ask(
            at,
            "POST",
            &format!("{s}/events"),
            "acme",
            format!("{i}\n").as_bytes(),
        )
        .await;
        assert_eq!(status, 200, "{a}");
    }
    let mut after = vec![];
    for max in [1, 1 << 20] {
        let (_, r) = ask(
            at,
            "GET",
            &format!("{s}/events?max_bytes={max}"),
            "acme",
            b"",
        )
        .await;
        after.push(r["cursor"].as_str().unwrap().to_string());
    }
    let commit = async |q: &str, body: &str| {
        let (status, c) = ask(
            at,
            "POST",
            &format!("{s}/cursor?group=g{q}"),
            "acme",
            body.as_bytes(),
        )
        .await;
        assert_eq!(status, 200, "{c}");
    };
    let position = async || {
        ask(at, "GET", &format!("{s}/cursor?group=g"), "acme", b"")
            .await
            .1
    };
    commit("", &after[1]).await;
    commit("", &after[0]).await;
    let c = position().await;
    assert_eq!(
        (c["cursor"].as_str(), c["generation"].as_u64()),
        (Some(after[1].as_str()), Some(0)),
        "{c}"
    );
    let (status, _) = ask(
        at,
        "POST",
        &format!("{s}/cursor?group=g&rewind=yes"),
        "acme",
        b"",
    )
    .await;
    assert_eq!(status, 400, "a rewind flag other than true");
    commit("&rewind=true", "").await;
    commit("", &after[0]).await;
    let c = position().await;
    assert_eq!(
        (c["cursor"].as_str(), c["generation"].as_u64()),
        (Some(after[0].as_str()), Some(1)),
        "{c}"
    );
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
        let (status, _) = ask(at, "GET", &format!("{s}/cursor?group={group}"), "acme", b"").await;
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
            Err(Refusal(status, body)) => (status.as_u16(), body["code"].as_str().unwrap().into()),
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
    let head =
        format!("{method} {path} HTTP/1.1\r\nconnection: close\r\n{more}content-length: 0\r\n\r\n");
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
        ok.contains("access-control-allow-headers: authorization,") && ok.contains("vary: origin"),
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
async fn tail_of(at: SocketAddr, stream: &str, until: &str, times: usize) -> (TcpStream, String) {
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
        let mut c =
            serde_json::json!({"nodes": ["tcp://127.0.0.1:1"], "node_token": "t", "tokens": []});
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

/// Why: a tenant is billed a request for each one it makes, whichever product it reaches
/// (the streams, Durable Streams, MCP, A2A, the LLM proxy), and one alone: metered where
/// the request's tenant is found. A request no tenant makes is metered to none.
#[tokio::test]
async fn each_request_is_metered_once_to_its_tenant_whatever_it_reaches() {
    let (_door, at, counted) = door_counted("127.0.0.1:1".parse().unwrap(), |_| {}).await;
    let requests = || counted.used("acme/", Use::Requests);
    let mcp = br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    let asks: [(&str, &str, &str, &[u8]); 5] = [
        ("GET", "/v1/streams/acme%2Fs/events", "", b""),
        ("GET", "/v1/stream/acme/d", "", b""),
        ("POST", "/mcp", "content-type: application/json\r\n", mcp),
        ("POST", "/a2a/acme/agent", "", b"{}"),
        (
            "POST",
            "/v1/proxy/none/v1/messages",
            "icecore-key: acme\r\n",
            b"{}",
        ),
    ];
    for (method, path, more, body) in asks {
        let before = requests();
        ask_with(at, method, path, "acme", more, body).await;
        assert_eq!(requests(), before + 1, "{method} {path}");
    }
    let before = requests();
    ask_with(at, "GET", "/v1/stream/acme/d", "nobody", "", b"").await;
    assert_eq!(requests(), before, "no tenant's");
}

/// Why: the door asks its products in one order (`crate::PRODUCTS`, `Http::serve`), and each
/// keeps the checks it makes before a token's: `/health`, `/ui` and a preflight need none;
/// MCP refuses a foreign `Origin` (a page's, DNS rebinding) and a method other than POST
/// before it looks at one; the proxy's token is `Icecore-Key`; a path no product takes is the
/// door's own, and one the door has no route for is 404 whoever asks.
#[tokio::test]
async fn the_door_asks_its_products_in_order_each_with_its_own_checks_first() {
    let (_door, at) = door_to("127.0.0.1:1".parse().unwrap(), |_| {}).await;
    let mcp = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    let asks = [
        ("GET", "/health", "", "", 200, ""),
        ("GET", "/ui", "", "", 200, ""),
        (
            "POST",
            "/mcp",
            "origin: https://evil.example\r\n",
            mcp,
            403,
            "origin",
        ),
        ("GET", "/mcp", "", "", 405, "POST only"),
        ("POST", "/mcp", "", mcp, 401, "token"),
        ("GET", "/v1/stream/acme/d", "", "", 401, "token"),
        (
            "POST",
            "/v1/proxy/none/v1/messages",
            "",
            "{}",
            401,
            "Icecore-Key",
        ),
        ("POST", "/a2a/acme/agent", "", "{}", 401, "token"),
        ("POST", "/v1/traces", "", "", 401, "token"),
        ("GET", "/v1/traces", "", "", 404, "no such request"),
    ];
    for (method, path, more, body, status, why) in asks {
        let (got, r) = ask_with(at, method, path, "nobody", more, body.as_bytes()).await;
        assert_eq!(got, status, "{method} {path}: {r}");
        let said = r["error"].as_str().unwrap_or_default();
        assert!(said.contains(why), "{method} {path}: {r}");
    }
    // a path of the door's own, past every product: its token asked for
    let (got, _) = ask_with(at, "GET", "/v1/streams/acme%2Fs/events", "nobody", "", b"").await;
    assert_eq!(got, 401);
}
