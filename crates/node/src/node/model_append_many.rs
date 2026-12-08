use super::*;
use proptest::prelude::*;

/// An append's body: `0`, `1` a tenant's streams, `2` another tenant's, `3` the node's own;
/// `other`: other bytes under the same identity; `junk`: no batch at all.
fn append(stream: u8, seq: u8, other: bool, junk: bool) -> Bytes {
    if junk {
        return Bytes::from_static(&[1]);
    }
    let stream = ["t/0", "t/1", "u/0", "__x"][stream as usize];
    let log = LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let payload: &[u8] = if other { b"y" } else { b"x" };
    encode_append(
        1,
        &Batch::encode(&log, seq as u64, &[(0, payload)]).unwrap(),
    )
}

async fn node(d: &std::path::Path) -> Arc<Node> {
    let mut c = NodeConfig::single(0, "a", d.into(), "tok".into());
    (c.segment_size, c.peer_token) = (1 << 20, Some("peers".into()));
    // (a tenant's scoped token is the Enterprise edition's)
    if cfg!(feature = "enterprise") {
        c.tokens = vec![TokenConfig {
            token: "acme".into(),
            prefixes: vec!["t/".into()],
            read: true,
            write: true,
            append_bytes_per_s: None,
        }];
    }
    Node::open(c).await.unwrap()
}

fn appends(m: &str) -> Vec<&str> {
    m.lines()
        .filter(|l| l.starts_with("icecore_requests_total{kind=\"append\""))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_s_hello_is_answered_with_the_protocol_and_a_frame_of_appends_with_its_acks() {
    // Why: a client takes only a node whose hello answer says this protocol (a node of a
    // version before it closes the connection on `AppendMany`, failing every request on
    // it), and a frame on a connection is answered on its req_id, one ack per append.
    let d = tempfile::tempdir().unwrap();
    let node = node(d.path()).await;
    let (client, server) = tokio::io::duplex(1 << 20);
    let (sr, sw) = tokio::io::split(server);
    tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw), None));
    let (mut cr, mut cw) = tokio::io::split(client);
    let mut buf = BytesMut::new();
    let mut ask = async |f: Frame| {
        let mut out = BytesMut::new();
        f.encode_into(&mut out);
        tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
            .await
            .unwrap();
        crate::rpc::read_frame(&mut cr, &mut buf)
            .await
            .unwrap()
            .unwrap()
    };
    let hello = Hello {
        token: "tok".into(),
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    let hello = Bytes::from(serde_json::to_vec(&hello).unwrap());
    let answer = ask(Frame::new(Kind::Hello, 1, hello)).await;
    assert_eq!(peer_protocol(&answer.body).unwrap(), PEER_PROTOCOL);
    let parts = [append(0, 0, false, false), append(3, 0, false, false)];
    let answer = ask(Frame::new(Kind::AppendMany, 7, encode_append_many(&parts))).await;
    assert_eq!((answer.kind, answer.req_id), (Kind::Ack, 7));
    let acks = decode_acks(answer.body, 2).unwrap();
    let status: Vec<_> = acks.iter().map(|a| a.status).collect();
    assert_eq!(status, [AckStatus::Ok, AckStatus::Rejected]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_node_answers_nothing_on_a_connection_it_took_before() {
    // Why: `stop` aborts the listeners, and their connections' tasks go when the runtime
    // gets to them, after `shutdown` has returned: a reader that asked a node it had shut
    // down was answered by it (sdk.rs `model_poll`, CI on an earlier change). A request read on a
    // connection once the node stopped is not answered: the connection closes.
    let d = tempfile::tempdir().unwrap();
    let node = node(d.path()).await;
    let (client, server) = tokio::io::duplex(1 << 20);
    let (sr, sw) = tokio::io::split(server);
    tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw), None));
    let (mut cr, mut cw) = tokio::io::split(client);
    let mut buf = BytesMut::new();
    let mut send = async |f: Frame| {
        let mut out = BytesMut::new();
        f.encode_into(&mut out);
        tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
            .await
            .unwrap();
    };
    let hello = Hello {
        token: "tok".into(),
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    send(Frame::new(
        Kind::Hello,
        1,
        serde_json::to_vec(&hello).unwrap().into(),
    ))
    .await;
    let answer = crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap();
    assert_eq!(answer.map(|f| f.req_id), Some(1));
    node.stop();
    let read = Control::ReadCursor {
        stream: "raw.x".into(),
        cursor: vec![],
        max_bytes: 1 << 10,
        times: false,
    };
    send(Frame::new(
        Kind::Control,
        2,
        serde_json::to_vec(&read).unwrap().into(),
    ))
    .await;
    let answer = crate::rpc::read_frame(&mut cr, &mut buf).await;
    assert!(
        answer.is_err() || answer.as_ref().is_ok_and(|f| f.is_none()),
        "{answer:?}"
    );
}

#[cfg(feature = "enterprise")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tenant_s_audit_stream_in_a_frame_is_written_by_peers_alone() {
    // Why: a tenant's audit stream (`<tenant>/_audit`) is the cluster's record of what its
    // keys did, written by the control plane's leader through its peers; a client's append to
    // it, in a frame as alone, would forge that record. In one frame from a client, the audit
    // stream's append is refused and an ordinary stream's taken; from a peer, both are taken.
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    (c.segment_size, c.control, c.audit) = (1 << 20, true, true);
    let node = Node::open(c).await.unwrap();
    let log = |stream: &str| LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let frame = |seq| {
        let parts: Vec<Bytes> = ["acme/_audit", "acme/s"]
            .iter()
            .map(|s| encode_append(1, &Batch::encode(&log(s), seq, &[(0, &b"x"[..])]).unwrap()))
            .collect();
        Frame::new(Kind::AppendMany, 1, encode_append_many(&parts))
    };
    let status = |f: Frame| -> Vec<AckStatus> {
        decode_acks(f.body, 2)
            .unwrap()
            .iter()
            .map(|a| a.status)
            .collect()
    };
    let client = node.handle(frame(0), Ident::Client).await.unwrap();
    assert_eq!(status(client), [AckStatus::Rejected, AckStatus::Ok]);
    let peer = node.handle(frame(1), Ident::Peer(1, 0)).await.unwrap();
    let peer = status(peer);
    assert!(peer.iter().all(|s| *s != AckStatus::Rejected), "{peer:?}");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// Why: one frame carries many streams' appends, and the client settles append i from
    /// ack i alone; each must meet every check an `Append` meets (the node's own streams, a
    /// scoped token's prefix, dedup) and be stored as one. A node that answered an append
    /// with another's outcome, left an erring one out, let a frame past a check its appends
    /// would not pass alone, or took a byte-identical copy in the same frame for a conflict,
    /// would lose an acknowledged append or let a tenant write where it may not. Each ack's
    /// status is the reference's (an append the reference errs on: `Unknown`, in its place),
    /// the node holds what the reference does, counts each append as the reference counts
    /// it, and the frames; a frame that does not parse is refused whole.
    #[test]
    fn each_append_of_a_frame_is_answered_as_its_own_append_in_order(
        scoped: bool,
        frames in prop::collection::vec(
            prop::collection::vec(
                (0u8..4, 0u8..3, prop::bool::weighted(0.15), prop::bool::weighted(0.1)),
                1..6,
            ),
            1..5,
        ),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async {
            let (d, e) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (many, one) = (node(d.path()).await, node(e.path()).await);
            let who = match scoped && cfg!(feature = "enterprise") {
                true => Ident::Scoped(0),
                false => Ident::Client,
            };
            for f in &frames {
                let parts: Vec<Bytes> = f.iter().map(|&(s, q, o, j)| append(s, q, o, j)).collect();
                let body = encode_append_many(&parts);
                let cut = Frame::new(Kind::AppendMany, 1, body.slice(..body.len() - 1));
                prop_assert!(many.handle(cut, who).await.is_err());
                // (refused whole, it counts once, as an `Append` that does not parse)
                let empty = Frame::new(Kind::Append, 1, Bytes::new());
                prop_assert!(one.handle(empty, who).await.is_err());
                let answer = many.handle(Frame::new(Kind::AppendMany, 1, body), who).await.unwrap();
                prop_assert_eq!(answer.kind, Kind::Ack);
                let acks = decode_acks(answer.body, parts.len()).unwrap();
                for (p, a) in parts.iter().zip(&acks) {
                    let alone = one.handle(Frame::new(Kind::Append, 1, p.clone()), who).await;
                    let want = alone.map_or(AckStatus::Unknown, |f| parse_frame_ack(&f).unwrap().status);
                    prop_assert_eq!(a.status, want, "{:?}", p);
                }
            }
            let (m, r) = (many.metrics(), one.metrics());
            prop_assert_eq!(appends(&m), appends(&r));
            // (each append counted once as one, and each frame refused whole once)
            let counted: u64 = appends(&m).iter().map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap()).sum();
            let sent: usize = frames.iter().map(|f| f.len() + 1).sum();
            prop_assert_eq!(counted, sent as u64);
            // (and no append, alone or in a frame, as a token's control request)
            let control = m.lines().filter(|l| l.starts_with("icecore_token_requests_total"));
            for l in control {
                prop_assert!(l.ends_with(" 0"), "{}", l);
            }
            let line = format!("icecore_append_frames_total {}\n", frames.len());
            prop_assert!(m.contains(&line), "{}", line);
            for s in ["t/0", "t/1", "u/0", "__x"] {
                let held = |n: &Node| {
                    let (bs, _) = n.store.read_cursor(s, &Cursor::new(), 1 << 20).unwrap();
                    bs
                };
                prop_assert_eq!(held(&many), held(&one), "{}", s);
            }
            Ok(())
        })?;
    }
}
