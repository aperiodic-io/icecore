//! A node's drain on SIGTERM (features/drain.feature): what a client sees of the requests in
//! flight, the archive handed on, the deadline and a second SIGTERM.

use super::*;

/// What a client that sent appends back to back saw of a node's drain.
#[derive(Default)]
pub struct Drain {
    /// The writer of the appends (`WriterState::acked` unused), and the sequences acknowledged.
    writer: Option<WriterState>,
    acked: Vec<u64>,
    sent: u64,
    /// Answers that were not an acknowledgement, and how the connection ended.
    other: Vec<String>,
    ended: String,
    /// The node that led the control plane when a step looked.
    leader: Option<usize>,
}

/// Node `i`'s address and token, from its config.
pub(crate) fn addr_of(w: &Mesh, i: usize) -> (String, String) {
    let v = node_config(w, i).1;
    let at = v["listen_tcp"].as_str().expect("listen_tcp").to_string();
    (at, v["token"].as_str().expect("token").to_string())
}

/// A connection to node `i` past its hello: its halves, and what was read of it.
pub(crate) async fn hello(
    w: &Mesh,
    i: usize,
) -> (
    tokio::net::tcp::OwnedReadHalf,
    tokio::net::tcp::OwnedWriteHalf,
    bytes::BytesMut,
) {
    let (at, token) = addr_of(w, i);
    let s = tokio::net::TcpStream::connect(&at).await.unwrap();
    s.set_nodelay(true).unwrap();
    let (mut r, mut wr) = s.into_split();
    let hello = Hello {
        token,
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    send(
        &mut wr,
        Frame::new(Kind::Hello, 0, serde_json::to_vec(&hello).unwrap().into()),
    )
    .await
    .unwrap();
    let mut buf = bytes::BytesMut::new();
    let f = icecore_cluster::rpc::read_frame(&mut r, &mut buf).await;
    assert_eq!(
        f.unwrap().map(|f| f.kind),
        Some(Kind::Ack),
        "hello answered"
    );
    (r, wr, buf)
}

async fn send(wr: &mut tokio::net::tcp::OwnedWriteHalf, f: Frame) -> std::io::Result<()> {
    let mut out = bytes::BytesMut::new();
    f.encode_into(&mut out);
    tokio::io::AsyncWriteExt::write_all(wr, &out).await
}

#[when(
    regex = r"^a client sends node (\d+) (\d+) appends of (\d+) bytes with (\d+) copies back to back, and node \d+ is sent SIGTERM once (\d+) are acknowledged$"
)]
async fn appends_through_sigterm(
    w: &mut Mesh,
    i: usize,
    n: u64,
    size: usize,
    copies: u8,
    after: usize,
) {
    let (mut r, mut wr, mut buf) = hello(w, i).await;
    let ws = WriterState {
        stream: "drained".into(),
        name: "w".into(),
        epoch: 1,
        acked: 0,
        size,
        copies,
        format_2: false,
    };
    let log = LogId {
        stream: ws.stream.clone(),
        writer: ws.name.clone(),
        epoch: ws.epoch,
    };
    // (sent on a task of its own, while the answers are read: until the node closes. Twice
    // `after` go first; the rest wait for the SIGTERM, sent once `after` are acknowledged: the
    // node cannot have acknowledged what it was not sent when the signal came, and once it
    // drains it takes no more. All sent at once, a fast node acknowledged all 3000 before the
    // signal landed: none in flight, CI's and 2 local runs of 6)
    let (go, held) = tokio::sync::oneshot::channel::<()>();
    let first = (2 * after as u64).min(n);
    let sender = tokio::spawn(async move {
        let mut held = Some(held);
        for seq in 0..n {
            if seq == first
                && let Some(h) = held.take()
            {
                let _ = h.await;
            }
            let b = Batch::encode(&log, seq, &[(seq, &payload("w", seq, size)[..])]).unwrap();
            let f = Frame::new(Kind::Append, seq + 1, encode_append(copies, &b));
            if send(&mut wr, f).await.is_err() {
                return;
            }
        }
    });
    let mut go = Some(go);
    let (mut acked, mut other, mut termed) = (vec![], vec![], false);
    let ended = loop {
        let f = match icecore_cluster::rpc::read_frame(&mut r, &mut buf).await {
            Ok(Some(f)) => f,
            Ok(None) => break "closed at the end of a frame".to_string(),
            Err(e) => break format!("cut: {e}"),
        };
        match (f.kind, Ack::decode(f.body.clone())) {
            (Kind::Ack, Ok(a)) if a.is_success() => acked.push(f.req_id - 1),
            _ => other.push(format!("{:?} {}", f.kind, String::from_utf8_lossy(&f.body))),
        }
        if !termed && acked.len() >= after {
            signal(w, i, "TERM");
            termed = true;
            if let Some(go) = go.take() {
                let _ = go.send(());
            }
        }
    };
    sender.abort();
    assert!(
        termed,
        "the node closed before SIGTERM ({ended}): {other:?}"
    );
    assert!(
        acked.len() < n as usize,
        "every append was acknowledged before the drain: none was in flight"
    );
    println!("      ({} of {n} acknowledged)", acked.len());
    acked.sort();
    w.drain = Drain {
        writer: Some(ws),
        acked,
        sent: n,
        leader: None,
        other,
        ended,
    };
}

#[then(
    regex = r"^every answer the client read was an acknowledgement, and the node closed the connection after its last answer$"
)]
async fn answered_then_closed(w: &mut Mesh) {
    let d = &w.drain;
    assert!(d.other.is_empty(), "{:?}", d.other);
    assert_eq!(d.ended, "closed at the end of a frame");
}

#[then(regex = r"^nodes (\d+) and (\d+) together hold exactly the appends node \d+ acknowledged$")]
async fn held_exactly(w: &mut Mesh, a: usize, b: usize) {
    let d = &w.drain;
    let ws = d.writer.as_ref().expect("the client's appends");
    // (every sequence the client may have sent: those past the last acknowledged too)
    let seqs: Vec<u64> = (0..d.sent).collect();
    let mut held = std::collections::BTreeSet::new();
    for i in [a, b] {
        held.extend(w.fetch(i, ws, &seqs).await.iter().map(|b| b.id.first_seq));
    }
    let acked: std::collections::BTreeSet<u64> = d.acked.iter().copied().collect();
    let lost: Vec<_> = acked.difference(&held).collect();
    let unanswered: Vec<_> = held.difference(&acked).collect();
    assert!(lost.is_empty(), "acknowledged and not held: {lost:?}");
    assert!(
        unanswered.is_empty(),
        "held, and its client's connection closed before an answer: {unanswered:?}"
    );
}

#[when(
    regex = r#"^a client asks (?:node (\d+)|the node that leads the control plane) for stream "([\w/-]+)" (\d+) times, and reads none of the answers$"#
)]
async fn stalled_reader(w: &mut Mesh, i: String, stream: String, n: u64) {
    let i = match i.parse() {
        Ok(i) => i,
        Err(_) => leader(w).await,
    };
    // (some answered, by the node's count, before the step ends: a request still unread when
    // the node is told to drain is not taken, and holds nothing up; four answers of the stream
    // are more than the sockets' buffers hold, and the rest wait for room behind them)
    let answered = async |w: &Mesh| {
        let mut n = 0;
        for kind in ["read", "control"] {
            for outcome in ["ok", "error"] {
                let name =
                    format!("icecore_requests_total{{kind=\"{kind}\",outcome=\"{outcome}\"}}");
                n += metric(w, i, &name).await;
            }
        }
        n
    };
    let before = answered(w).await;
    let (r, mut wr, _) = hello(w, i).await;
    for id in 1..=n {
        let read = Control::ReadCursor {
            stream: stream.clone(),
            cursor: vec![],
            max_bytes: 4 << 20,
            times: false,
        };
        let body = serde_json::to_vec(&read).unwrap().into();
        send(&mut wr, Frame::new(Kind::Control, id, body))
            .await
            .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    while answered(w).await < before + n.min(4) {
        let got = answered(w).await - before;
        assert!(
            Instant::now() < deadline,
            "node {i} took {got} of {n} requests"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // (held open, unread, for the rest of the scenario)
    let s = r.reunite(wr).unwrap().into_std().unwrap();
    w.idle.push(s);
}

/// (a retention pass writes the store's checkpoint, which syncs the log first: one between a
/// scenario's last write and its fault syncs what the fault was for, drain.feature)
#[given(regex = r"^node (\d+)'s config runs retention every (\d+) ms$")]
async fn retention_every(w: &mut Mesh, i: usize, ms: u64) {
    w.kill(i);
    let (p, mut v) = node_config(w, i);
    v["retention_interval_ms"] = ms.into();
    std::fs::write(p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    w.start(i);
    w.wait_ready(i).await;
}

#[given(regex = r"^node (\d+)'s config gives a drain at most (\d+) ms$")]
async fn drain_timeout(w: &mut Mesh, i: usize, ms: u64) {
    w.kill(i);
    let (p, mut v) = node_config(w, i);
    v["drain_timeout_ms"] = ms.into();
    std::fs::write(p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    w.start(i);
    w.wait_ready(i).await;
}

#[given(
    regex = r"^the nodes take an archiving node for gone (\d+) seconds after its last heartbeat$"
)]
async fn takeover_bound(w: &mut Mesh, secs: u64) {
    archive::reconfigure(w, |v| {
        v["object_store"]["takeover_ms"] = (secs * 1000).into()
    })
    .await;
    archive::start_all(w).await;
}

#[then(
    regex = r"^node (\d+) sent SIGTERM exits with status 0 no sooner than (\d+) seconds and within (\d+) seconds$"
)]
async fn exits_at_deadline(w: &mut Mesh, i: usize, after: u64, within: u64) {
    let child = w.procs.lock().unwrap()[i].take().expect("it is running");
    let began = Instant::now();
    let status = terminate(child, within);
    let took = began.elapsed();
    assert_eq!(status.code(), Some(0), "{status:?}: {}", w.node_log(i));
    assert!(took >= Duration::from_secs(after), "exited after {took:?}");
    println!("      (after {:.1} s)", took.as_secs_f64());
}

#[then(regex = r"^node (\d+) sent SIGTERM still runs (\d+) seconds later$")]
async fn still_draining(w: &mut Mesh, i: usize, secs: u64) {
    signal(w, i, "TERM");
    tokio::time::sleep(Duration::from_secs(secs)).await;
    let st = w.procs.lock().unwrap()[i]
        .as_mut()
        .unwrap()
        .try_wait()
        .unwrap();
    assert!(st.is_none(), "exited: {st:?}: {}", w.node_log(i));
}

#[then(regex = r"^node (\d+) sent SIGTERM again exits with status 0 within (\d+) seconds?$")]
async fn second_sigterm(w: &mut Mesh, i: usize, secs: u64) {
    let child = w.procs.lock().unwrap()[i].take().expect("it is running");
    let status = terminate(child, secs);
    assert_eq!(status.code(), Some(0), "{status:?}: {}", w.node_log(i));
}

#[when(
    regex = r"^the node that archives the writer's stream is sent SIGTERM, and exits with status 0 within (\d+) seconds$"
)]
async fn drain_archiver(w: &mut Mesh, secs: u64) {
    let mut put = vec![];
    for i in 0..w.n {
        put.push(archive::gauge(w, i, "icecore_archive_chunks_total").await);
    }
    let archiver = (0..w.n).find(|i| put[*i] > 0.0).expect("a node put chunks");
    assert_eq!(put.iter().filter(|p| **p > 0.0).count(), 1, "{put:?}");
    let child = w.procs.lock().unwrap()[archiver]
        .take()
        .expect("it is running");
    let status = terminate(child, secs);
    assert_eq!(status.code(), Some(0), "{status:?}");
    println!("      (node {archiver})");
}

/// The node that leads the control plane now, noted (`Drain::leader`).
async fn leader(w: &mut Mesh) -> usize {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for i in 0..w.n {
            if archive::gauge(w, i, "icecore_control_leader").await == 1.0 {
                w.drain.leader = Some(i);
                return i;
            }
        }
        assert!(Instant::now() < deadline, "no node leads the control plane");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[given(regex = r"^every node's config gives a drain at most (\d+) ms$")]
async fn every_drain_timeout(w: &mut Mesh, ms: u64) {
    archive::reconfigure(w, |v| v["drain_timeout_ms"] = ms.into()).await;
    archive::start_all(w).await;
}

#[then(
    regex = r"^the node that leads the control plane sent SIGTERM still runs (\d+) seconds later$"
)]
async fn leader_still_draining(w: &mut Mesh, secs: u64) {
    let i = w.drain.leader.expect("the leader, noted");
    still_draining(w, i, secs).await;
}

#[then(
    regex = r#"^key "(\w+)" appends a batch to stream "([\w/-]+)" through each other node, and reads it there$"#
)]
async fn key_through_others(w: &mut Mesh, key: String, stream: String) {
    let leader = w.drain.leader.expect("the leader, noted");
    let mc = key_client(w, &key);
    for (seq, node) in (0..w.n).filter(|&i| i != leader).enumerate() {
        let b = tenant_batch(&stream, seq as u64, 500);
        let took = mc.append(node, &b, 2).await;
        assert!(took.is_ok(), "node {node} refused the key: {took:?}");
        let read = tenant_read(&mc, node, &stream).await;
        let got = read.as_ref().map(|r| r.len());
        assert_eq!(got.ok(), Some(seq + 1), "node {node}: {read:?}");
    }
}

#[when(regex = r"^node (\d+) is sent SIGTERM$")]
async fn send_sigterm(w: &mut Mesh, i: usize) {
    signal(w, i, "TERM");
}
