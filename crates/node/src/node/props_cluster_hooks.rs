use super::fake_ext::Fake;
use super::*;
use icecore_wire::proto::encode_append;

fn config(dir: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    c.peer_token = Some("peers".into());
    c
}

/// `config` with a scoped token of a rate (the Enterprise edition's).
#[cfg(feature = "enterprise")]
fn with_token(dir: &std::path::Path) -> NodeConfig {
    let mut c = config(dir);
    c.tokens = vec![TokenConfig {
        token: "acme".into(),
        prefixes: vec!["acme/".into()],
        read: true,
        write: true,
        append_bytes_per_s: Some(1_000),
    }];
    c
}

fn batch(stream: &str, seq: u64) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
}

async fn control(node: &Arc<Node>, ident: Ident, c: &Control) -> Result<Frame> {
    let body = Bytes::from(serde_json::to_vec(c).unwrap());
    node.handle(Frame::new(Kind::Control, 1, body), ident).await
}

async fn append(node: &Arc<Node>, ident: Ident, b: Bytes) -> AckStatus {
    let f = Frame::new(Kind::Append, 1, encode_append(1, &b));
    parse_frame_ack(&node.handle(f, ident).await.unwrap())
        .unwrap()
        .status
}

fn read(stream: &str) -> Control {
    Control::ReadCursor {
        stream: stream.into(),
        cursor: vec![],
        max_bytes: 1 << 10,
        times: false,
    }
}

/// Why: a cursor read that finds nothing past its cursor asks the peers' lists first (Placement
/// rule `restart_looks`): its "nothing more" counts toward a reader's end. One that finds
/// batches answers with them and asks nobody. And what each read sends is counted, read after
/// read, in its stream's `read_bytes` (`/metrics`), its encoding done off the runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cursor_read_that_finds_nothing_looks_first_and_each_read_counts_what_it_sent() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    for seq in 0..2 {
        assert_eq!(
            append(&node, Ident::Client, batch("s", seq)).await,
            AckStatus::Ok
        );
    }
    let x = Fake::default().attach(&node);
    let at = |next| Control::ReadCursor {
        stream: "s".into(),
        cursor: vec![("w".into(), 1, next)],
        max_bytes: 1 << 10,
        times: false,
    };
    let mut sent = 0;
    for _ in 0..2 {
        let f = control(&node, Ident::Client, &at(0)).await.unwrap();
        // (both batches, each after its length)
        let both = (0..2).map(|seq| 4 + batch("s", seq).len()).sum::<usize>();
        assert_eq!(f.body.len(), both);
        sent += f.body.len() as u64;
    }
    assert_eq!(x.looks.load(Ordering::Relaxed), 0, "it found batches");
    assert_eq!(node.per_stream.lock()["*"].read_bytes, sent);
    let f = control(&node, Ident::Client, &at(2)).await.unwrap();
    assert!(f.body.is_empty());
    assert_eq!(x.looks.load(Ordering::Relaxed), 1, "it found nothing");
}

/// Why: a tenant's key opens what its scope says at every request, as a token of its
/// prefix does: reads under its prefix, and no write if the scope takes none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_does_what_its_scope_says_at_each_request() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let scope = Scope {
        prefix: "acme/".into(),
        read: true,
        write: false,
        class: Default::default(),
    };
    let _x = Fake {
        scope: Some(scope),
        ..Default::default()
    }
    .attach(&node);
    let key = Ident::Key(Presented::of("acme", "k1", [7; 32]).unwrap());
    assert!(control(&node, key, &read("acme/s")).await.is_ok());
    let e = control(&node, key, &read("beta/s")).await.unwrap_err();
    assert!(e.to_string().starts_with("forbidden"), "{e:#}");
    assert_eq!(
        append(&node, key, batch("acme/s", 0)).await,
        AckStatus::Rejected
    );
}

/// Why: a token's append rate is the cluster's to count (`Ext::admit_rate`): an append
/// waits the turn it is given, counted in microseconds, or is refused with the answer a
/// client retries, counted as over its rate.
#[cfg(feature = "enterprise")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_waits_the_turn_its_token_s_rate_gives_or_is_refused() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(with_token(d.path())).await.unwrap();
    let _x = Fake {
        wait: Some(3_000_000),
        ..Default::default()
    }
    .attach(&node);
    let acme = Ident::Scoped(0);
    assert_eq!(append(&node, acme, batch("acme/s", 0)).await, AckStatus::Ok);
    let t = node.traffic(acme).unwrap();
    assert_eq!(t.rate_wait_us.load(Ordering::Relaxed), 3_000);
    assert_eq!(t.over_rate.load(Ordering::Relaxed), 0);
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(with_token(d.path())).await.unwrap();
    let _x = Fake::default().attach(&node);
    let status = append(&node, acme, batch("acme/s", 0)).await;
    assert_eq!(status, AckStatus::Unknown, "refused, to be retried");
    assert_eq!(
        node.traffic(acme)
            .unwrap()
            .over_rate
            .load(Ordering::Relaxed),
        1
    );
}

/// Why: a replicate is taken only from the peer it says it is from (`origin`), and a
/// hand-off's copy (its origin's `HANDOFF` bit) is not fenced by the stream's epoch as a
/// copy of an append is. A frame of replicates is each one's, from that peer, and counted
/// as a frame; one without times (a peer's of protocol 6) is refused, naming its kind.
#[cfg(feature = "enterprise")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replicate_is_a_peer_s_own_and_a_hand_off_s_copy_is_not_fenced() {
    use icecore_wire::proto::{encode_replicate, encode_replicate_timed};
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let x = Fake::default().attach(&node);
    let peer = Ident::Peer(1, 7);
    let b = batch("s", 0);
    let replicate = |origin| Frame::new(Kind::Replicate, 1, encode_replicate(origin, &b));
    assert!(node.handle(replicate(1), peer).await.is_ok());
    assert!(node.handle(replicate(1 | HANDOFF), peer).await.is_ok());
    assert!(node.handle(replicate(2), peer).await.is_err(), "another's");
    assert!(node.handle(replicate(1), Ident::Client).await.is_err());
    assert_eq!(*x.replicated.lock(), [(true, (1, 7)), (false, (1, 7))]);
    x.replicated.lock().clear();
    let timed = encode_replicate_timed(1, [(&b, 5), (&batch("s", 1), 6)]);
    let f = node.handle(Frame::new(Kind::ReplicateTimed, 1, timed), peer);
    assert!(f.await.is_ok());
    assert_eq!(*x.replicated.lock(), [(true, (1, 7)), (true, (1, 7))]);
    assert_eq!(node.replicate_frames.load(Ordering::Relaxed), 1);
    // (a frame of replicates without times is a peer's of protocol 6 alone, refused by name)
    let old = Frame::new(Kind::ReplicateMany, 1, Bytes::from_static(&[0; 8]));
    let e = node.handle(old, peer).await.unwrap_err().to_string();
    assert!(
        e.contains("frame kind 13") && e.contains("peer protocol"),
        "{e}"
    );
    assert_eq!(x.replicated.lock().len(), 2);
}

/// Why: while a node has not confirmed its copy of the tenants' classes, a client's request
/// of a stream waits; a peer's repair is answered with what is here whatever it knows of
/// them, or the copies of a tenant's streams would wait for the control plane's leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_s_repair_does_not_wait_for_the_tenants_classes() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let _x = Fake {
        unknown: true,
        ..Default::default()
    }
    .attach(&node);
    let fetch = Control::FetchLog {
        log: Batch::parse(batch("s", 0)).unwrap().id.log,
        from_seq: 0,
        max_bytes: 1 << 10,
        times: false,
        end: None,
    };
    assert!(control(&node, Ident::Peer(1, 7), &fetch).await.is_ok());
    let e = control(&node, Ident::Client, &fetch).await.unwrap_err();
    assert!(e.to_string().contains("waits"), "{e:#}");
}

/// Why: a list names the streams every node holds (`Ext::streams`), unless it asks for
/// this node's alone (`local`, what a node asks its peers).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_is_every_node_s_unless_it_asks_for_this_one_s() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    assert_eq!(
        append(&node, Ident::Client, batch("acme/1", 0)).await,
        AckStatus::Ok
    );
    let _x = Fake {
        elsewhere: vec!["acme/2".into()],
        ..Default::default()
    }
    .attach(&node);
    let all = node.streams("acme/", "", 10, false).await.unwrap();
    assert_eq!(all, (vec!["acme/1".to_string(), "acme/2".into()], false));
    let here = node.streams("acme/", "", 10, true).await.unwrap();
    assert_eq!(here, (vec!["acme/1".to_string()], false));
}

fn change(add: &[&str]) -> Frame {
    let c = SubscribeMany {
        add: add.iter().map(|s| s.to_string()).collect(),
        remove: vec![],
    };
    Frame::new(
        Kind::SubscribeMany,
        7,
        serde_json::to_vec(&c).unwrap().into(),
    )
}

async fn next(rx: &mut mpsc::Receiver<Frame>) -> Frame {
    let f = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
    f.expect("a frame within 10 s").expect("the feed's frames")
}

/// Why: the members of a feed of several streams another node carries go to one relay
/// (`Ext::relay_many`), opened once for the feed, not once a change; a change of carried
/// members alone is the relay's to answer, one with a member here is answered here too;
/// and a relay that ends its part ends the feed, saying why.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_s_carried_members_go_to_one_relay_which_can_end_it() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let x = Fake {
        carried: vec!["far/1".into(), "far/2".into()],
        ..Default::default()
    }
    .attach(&node);
    let (tx, mut rx) = mpsc::channel(64);
    let (changes, changes_rx) = mpsc::channel(16);
    let feed = tokio::spawn(node.clone().many_feed(
        change(&["far/1"]),
        Ident::Client,
        tx.into(),
        changes_rx,
    ));
    changes.send(change(&["far/2", "near"])).await.unwrap();
    let f = next(&mut rx).await;
    assert_eq!(f.kind, Kind::ControlResp, "{:?}", f.body);
    let done: FeedChanged = serde_json::from_slice(&f.body).unwrap();
    assert_eq!(done.added, ["near"], "the member here, answered here");
    let until = crate::clock::now() + Duration::from_secs(10);
    while x.relays.lock().iter().map(Vec::len).sum::<usize>() < 2 {
        assert!(crate::clock::now() < until, "{:?}", x.relays.lock());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let relays = x.relays.lock().clone();
    let added: Vec<Vec<String>> = relays[0].iter().map(|c| c.add.clone()).collect();
    assert_eq!(
        (relays.len(), added),
        (1, vec![vec!["far/1".to_string()], vec!["far/2".into()]])
    );
    drop(changes);
    feed.await.unwrap();
    // a relay that ends its part: the feed ends, saying why
    let x2 = tempfile::tempdir().unwrap();
    let node = Node::open(config(x2.path())).await.unwrap();
    let _x = Fake {
        carried: vec!["far/1".into()],
        relay_ends: Some("its node went".into()),
        ..Default::default()
    }
    .attach(&node);
    let (tx, mut rx) = mpsc::channel(64);
    let (_changes, changes_rx) = mpsc::channel(16);
    let feed = tokio::spawn(node.clone().many_feed(
        change(&["far/1"]),
        Ident::Client,
        tx.into(),
        changes_rx,
    ));
    let f = next(&mut rx).await;
    assert_eq!((f.kind, &f.body[..]), (Kind::Error, &b"its node went"[..]));
    tokio::time::timeout(Duration::from_secs(10), feed)
        .await
        .expect("the feed ended")
        .unwrap();
}

/// Why: a peer presents the peer token, or the node's own where none is set; the fence a
/// cluster sets stops the node's writes until it restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_s_peer_token_and_its_fence() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    assert_eq!(node.peer_token(), "peers");
    assert!(!node.is_fatal());
    node.fence().store(true, Ordering::Release);
    assert!(node.is_fatal());
    drop(node);
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.peer_token = None;
    assert_eq!(Node::open(c).await.unwrap().peer_token(), "tok");
}

/// Why: the bytes of requests held in memory are counted apart for clients and peers
/// (`admitted_bytes`), from when a frame's length is read until it is answered: a frame
/// whose body is on its way holds its room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_bytes_a_frame_on_its_way_holds_are_counted_by_whose_it_is() {
    use tokio::io::AsyncWriteExt;
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let mut held = vec![];
    for (token, node_id, len) in [("tok", None, 1_000u32), ("peers", Some(1), 2_000)] {
        let (client, server) = tokio::io::duplex(1 << 20);
        let (sr, sw) = tokio::io::split(server);
        tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw), None));
        let (mut cr, mut cw) = tokio::io::split(client);
        let hello = Hello {
            token: token.into(),
            node_id,
            incarnation: node_id.map(|_| 7),
            protocol: None,
        };
        let mut out = BytesMut::new();
        Frame::new(Kind::Hello, 1, serde_json::to_vec(&hello).unwrap().into())
            .encode_into(&mut out);
        cw.write_all(&out).await.unwrap();
        let mut buf = BytesMut::new();
        crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap();
        // a frame's length, and a little of its body
        cw.write_all(&len.to_le_bytes()).await.unwrap();
        cw.write_all(&[0; 10]).await.unwrap();
        held.push((cr, cw));
    }
    let until = crate::clock::now() + Duration::from_secs(10);
    while node.admitted_bytes() != (1_004, 2_004) && crate::clock::now() < until {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(node.admitted_bytes(), (1_004, 2_004));
}
