use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn config(dir: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    c.write_timeout_ms = 300;
    c
}

fn hello() -> Bytes {
    let hello = Hello {
        token: "tok".into(),
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    serde_json::to_vec(&hello).unwrap().into()
}

fn frame(kind: Kind, id: u64, body: Bytes) -> BytesMut {
    let mut out = BytesMut::new();
    Frame::new(kind, id, body).encode_into(&mut out);
    out
}

fn status(id: u64) -> BytesMut {
    frame(
        Kind::Control,
        id,
        serde_json::to_vec(&Control::Status).unwrap().into(),
    )
}

/// Why: a client that sends requests and reads none of their answers held its connection,
/// its task and up to `CONN_OUT_BYTES` of answers for as long as it liked (failed first:
/// the connection was still served after ten times its timeout). It is dropped once its
/// answers made no progress for `write_timeout_ms`; one that reads them all and then
/// waits, with nothing to write, is kept past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_takes_nothing_is_dropped_and_an_idle_one_is_kept() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let (timeout, mut buf) = (Duration::from_millis(300), BytesMut::new());
    // (room for the hello's answer and no more: the answers back up at once)
    let (client, server) = tokio::io::duplex(64);
    let (sr, sw) = tokio::io::split(server);
    let served = tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw), None));
    let (mut cr, mut cw) = tokio::io::split(client);
    cw.write_all(&frame(Kind::Hello, 1, hello())).await.unwrap();
    crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap();
    // (before the requests: the first answer may stall while they are still being sent)
    let t = crate::clock::now();
    for id in 2..10 {
        cw.write_all(&status(id)).await.unwrap();
    }
    let ended = tokio::time::timeout(timeout * 10, served).await;
    assert!(ended.is_ok(), "the connection is still served");
    assert!(
        crate::clock::elapsed(t) >= timeout,
        "dropped before its time"
    );
    // a client that reads its answers, then sends nothing: nothing to write, nothing stalls
    let (client, server) = tokio::io::duplex(1 << 20);
    let (sr, sw) = tokio::io::split(server);
    let served = tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw), None));
    let (mut cr, mut cw) = tokio::io::split(client);
    cw.write_all(&frame(Kind::Hello, 1, hello())).await.unwrap();
    cw.write_all(&status(2)).await.unwrap();
    for _ in 0..2 {
        crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap();
    }
    tokio::time::sleep(timeout * 3).await;
    assert!(!served.is_finished(), "an idle connection was dropped");
    cw.write_all(&status(3)).await.unwrap();
    let f = crate::rpc::read_frame(&mut cr, &mut buf)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((f.kind, f.req_id), (Kind::ControlResp, 3));
}

/// Why: the native port took every connection it was offered, each a task and its
/// buffers, until the process ran out of descriptors (failed first: the third of two was
/// served). Past `max_conns` a new connection is closed at once; one let go makes room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn past_the_cap_a_connection_is_closed_and_one_let_go_makes_room() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    let (held, addr) = crate::test_util::reserve();
    (c.listen_tcp, c.max_conns) = (Some(addr), 2);
    let node = Node::open(c).await.unwrap();
    drop(held);
    node.spawn_listeners().await.unwrap();
    let connect = async || {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(&frame(Kind::Hello, 1, hello())).await.unwrap();
        let mut buf = BytesMut::new();
        let ack = tokio::time::timeout(Duration::from_secs(5), async {
            crate::rpc::read_frame(&mut s, &mut buf).await
        });
        let served = matches!(ack.await, Ok(Ok(Some(f))) if f.kind == Kind::Ack);
        (s, served)
    };
    let (first, a) = connect().await;
    let (_second, b) = connect().await;
    assert!(a && b, "served under the cap");
    let (mut third, served) = connect().await;
    assert!(!served, "served past the cap");
    assert_eq!(third.read(&mut [0u8; 1]).await.unwrap_or(0), 0, "closed");
    drop(first);
    let deadline = crate::clock::now() + Duration::from_secs(10);
    loop {
        if connect().await.1 {
            break;
        }
        assert!(crate::clock::now() < deadline, "no room was made");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Why: a peer's connections (replication, raft, the feeds it relays) are as many as its
/// work, and a client flood that took every place kept a peer that redialed out (failed
/// first: the third peer was refused). A peer gives its place back once its hello says
/// it is one: with a cap of 2, three peers are served, and the clients still have both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_gives_its_place_back_and_clients_keep_the_cap() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    let (held, addr) = crate::test_util::reserve();
    (c.listen_tcp, c.max_conns) = (Some(addr), 2);
    c.peer_token = Some("peers".into());
    let node = Node::open(c).await.unwrap();
    drop(held);
    node.spawn_listeners().await.unwrap();
    let connect = async |peer: bool| {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let hello = Hello {
            token: if peer { "peers" } else { "tok" }.into(),
            node_id: peer.then_some(1),
            incarnation: peer.then_some(7),
            protocol: None,
        };
        let hello = serde_json::to_vec(&hello).unwrap().into();
        s.write_all(&frame(Kind::Hello, 1, hello)).await.unwrap();
        let mut buf = BytesMut::new();
        let ack = tokio::time::timeout(Duration::from_secs(5), async {
            crate::rpc::read_frame(&mut s, &mut buf).await
        });
        let served = matches!(ack.await, Ok(Ok(Some(f))) if f.kind == Kind::Ack);
        (s, served)
    };
    let mut held = vec![];
    for _ in 0..3 {
        let (s, served) = connect(true).await;
        assert!(served, "a peer refused");
        held.push(s);
        // (its place is given back once its hello is read)
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for _ in 0..2 {
        let (s, served) = connect(false).await;
        assert!(served, "a client refused under the cap");
        held.push(s);
    }
    assert!(!connect(false).await.1, "a client served past the cap");
}

/// Why: a scrape cut short at `METRICS_WAIT` gave its admin place back while its walk
/// went on, on a blocking thread: scrapes of a slow node piled up walks without bound
/// (failed first: the place was free with the walk still under way). The walk holds the
/// place until it ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scrape_cut_short_holds_its_place_until_its_walk_ends() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    let (held, addr) = crate::test_util::reserve();
    c.listen_metrics = Some(addr);
    let node = Node::open(c).await.unwrap();
    drop(held);
    node.spawn_listeners().await.unwrap();
    // (the walk waits for the dedup window's lock, held here)
    let (locked, unlock) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
    let n = node.clone();
    let holder = std::thread::spawn(move || {
        let _g = n.dedup.lock();
        locked.0.send(()).unwrap();
        let _ = unlock.1.recv();
    });
    locked.1.recv().unwrap();
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").await.unwrap();
    let mut out = vec![];
    let cut = tokio::time::timeout(METRICS_WAIT * 2, s.read_to_end(&mut out));
    assert!(cut.await.is_ok(), "the scrape was not cut short");
    assert_eq!(
        node.admin.available_permits(),
        ADMIN_READS - 1,
        "its place was freed"
    );
    unlock.0.send(()).unwrap();
    holder.join().unwrap();
    let deadline = crate::clock::now() + Duration::from_secs(10);
    while node.admin.available_permits() < ADMIN_READS {
        assert!(crate::clock::now() < deadline, "the place never came back");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Why: `Control::Status` and `/metrics` walk every stream under the store's lock, on the
/// workers that answer reads: a client that sent them by the thousand held the workers
/// and the lock (failed first: a status was answered with every admin read taken). They
/// take an admin read's place (`ADMIN_READS`), and wait for one; data reads and the
/// probes do not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_admin_reads_wait_for_their_own_places_and_data_reads_and_probes_do_not() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    let (held, addr) = crate::test_util::reserve();
    c.listen_metrics = Some(addr);
    let node = Node::open(c).await.unwrap();
    drop(held);
    node.spawn_listeners().await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let get = async |path: &str| {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.map(|_| out)
    };
    let wait = Duration::from_millis(300);
    let all = node.admin.acquire_many(ADMIN_READS as u32).await.unwrap();
    let status = node.control(Control::Status, Ident::Client);
    assert!(
        tokio::time::timeout(wait, status).await.is_err(),
        "answered"
    );
    let scrape = tokio::time::timeout(wait, get("/metrics"));
    assert!(scrape.await.is_err(), "scraped");
    let live = get("/live").await.unwrap();
    assert!(live.starts_with("HTTP/1.1 200"), "{live}");
    let read = Control::Read {
        stream: "s".into(),
        from_time_us: 0,
        limit: 10,
    };
    let read = tokio::time::timeout(wait, node.control(read, Ident::Client));
    assert!(matches!(read.await, Ok(Ok(ControlResp::Read { events, .. })) if events.len() == 1));
    drop(all);
    let status = node.control(Control::Status, Ident::Client).await.unwrap();
    assert!(matches!(status, ControlResp::Status(s) if s.logs.len() == 1));
    let scrape = get("/metrics").await.unwrap();
    assert!(scrape.contains("icecore_batches"), "{scrape}");
}
