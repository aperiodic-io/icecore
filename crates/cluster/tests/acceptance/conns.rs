//! The native port's connections (features/connections.feature): a client that takes none of
//! its answers, and one past the node's cap.

use super::*;

/// Node `i` restarted with `field` set to `value` in its config.
async fn reconfigured(w: &mut Mesh, i: usize, field: &str, value: u64) {
    w.kill(i);
    let (p, mut v) = node_config(w, i);
    v[field] = value.into();
    std::fs::write(p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    w.start(i);
    w.wait_ready(i).await;
}

#[given(regex = r"^node (\d+)'s config gives a client (\d+) ms to take an answer$")]
async fn write_timeout(w: &mut Mesh, i: usize, ms: u64) {
    reconfigured(w, i, "write_timeout_ms", ms).await;
}

#[given(regex = r"^node (\d+)'s config serves at most (\d+) connections$")]
async fn max_conns(w: &mut Mesh, i: usize, n: u64) {
    reconfigured(w, i, "max_conns", n).await;
}

/// The client held unread (`w.idle`'s last) is let go: `secs` later, reading nothing
/// meanwhile (a read is progress, which keeps it), what was sent before its connection ended
/// is read out, and then its end.
#[then(regex = r"^(\d+) seconds later node \d+ has dropped that client$")]
async fn dropped_client(w: &mut Mesh, secs: u64) {
    use std::io::Read;
    let mut s = w.idle.pop().expect("a client held unread");
    tokio::time::sleep(Duration::from_secs(secs)).await;
    s.set_nonblocking(false).unwrap();
    // (an answer still sent now would come in a second's time: the node writes as it is read)
    s.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    let mut buf = vec![0u8; 1 << 20];
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(Instant::now() < deadline, "the client is still served");
        match s.read(&mut buf) {
            Ok(0) => return,
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return,
            Err(e) => panic!("the client is still served: {e}"),
        }
    }
}

/// A connection to node `i` and its hello: whether the node acknowledged it, and the socket.
async fn connect(w: &Mesh, i: usize) -> (bool, std::net::TcpStream) {
    use tokio::io::AsyncWriteExt;
    let (at, token) = drain::addr_of(w, i);
    let mut s = tokio::net::TcpStream::connect(&at).await.unwrap();
    let hello = Hello {
        token,
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    let mut out = bytes::BytesMut::new();
    Frame::new(Kind::Hello, 0, serde_json::to_vec(&hello).unwrap().into()).encode_into(&mut out);
    let _ = s.write_all(&out).await;
    let mut buf = bytes::BytesMut::new();
    let ack = icecore_cluster::rpc::read_frame(&mut s, &mut buf);
    let ack = tokio::time::timeout(Duration::from_secs(5), ack).await;
    let served = matches!(ack, Ok(Ok(Some(f))) if f.kind == Kind::Ack);
    (served, s.into_std().unwrap())
}

/// Clients connect, each held open, until the node closes one at once: as many as its cap
/// lets in beside the connections it serves already (the scenario's own client's).
#[when(regex = r"^clients connect to node (\d+) until one is refused, at most (\d+) served$")]
async fn connect_until_refused(w: &mut Mesh, i: usize, cap: usize) {
    for _ in 0..=cap {
        let (served, s) = connect(w, i).await;
        if !served {
            assert!(!w.idle.is_empty(), "the first was refused");
            return;
        }
        w.idle.push(s);
    }
    panic!("{} served past the cap of {cap}", w.idle.len());
}

#[then(regex = r"^a scrape of node (\d+)'s metrics is answered$")]
async fn scraped(w: &mut Mesh, i: usize) {
    assert!(scrape(w, i).await.contains("icecore_build_info"));
}

#[when(regex = r"^one of those clients leaves$")]
async fn one_leaves(w: &mut Mesh) {
    drop(w.idle.pop().expect("a client"));
}

#[then(regex = r"^a new client is served by node (\d+)$")]
async fn new_client_served(w: &mut Mesh, i: usize) {
    // (the node sees the one that left close when its read of it ends)
    let deadline = Instant::now() + Duration::from_secs(10);
    while !connect(w, i).await.0 {
        assert!(Instant::now() < deadline, "no room was made");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
