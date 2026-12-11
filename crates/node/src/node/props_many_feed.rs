use super::*;
use proptest::prelude::*;

const NAMES: [&str; 3] = ["a", "b", "c"];

#[derive(Clone, Debug)]
enum Op {
    Write(usize),
    Add(usize),
    Remove(usize),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            5 => (0..NAMES.len()).prop_map(Op::Write),
            2 => (0..NAMES.len()).prop_map(Op::Add),
            1 => (0..NAMES.len()).prop_map(Op::Remove),
        ],
        1..30,
    )
}

fn log(stream: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    }
}

/// What the reader has seen of one stream: the periods it was a member (each the sequences
/// written then, and those delivered then), and whether it is one now.
#[derive(Default)]
struct Seen {
    periods: Vec<(Vec<u64>, Vec<u64>)>,
    member: bool,
}

/// Takes the feed's frames until the answer to a change: pushes into the periods open.
async fn until_answer(
    rx: &mut mpsc::Receiver<Frame>,
    seen: &mut [Seen; 3],
) -> Result<FeedChanged, TestCaseError> {
    loop {
        let f = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        let f = f
            .map_err(|_| TestCaseError::fail("no answer"))?
            .expect("the feed");
        match f.kind {
            Kind::ControlResp => return Ok(serde_json::from_slice(&f.body).unwrap()),
            Kind::Push => push(f, seen)?,
            k => return Err(TestCaseError::fail(format!("{k:?}: {:?}", f.body))),
        }
    }
}

fn push(f: Frame, seen: &mut [Seen; 3]) -> Result<(), TestCaseError> {
    let b = Batch::parse(f.body).unwrap();
    let i = NAMES.iter().position(|n| *n == b.id.log.stream).unwrap();
    prop_assert!(seen[i].member, "{} pushed while no member", NAMES[i]);
    seen[i].periods.last_mut().unwrap().1.push(b.id.first_seq);
    Ok(())
}

fn change(add: &[&str], remove: &[&str]) -> Frame {
    let c = SubscribeMany {
        add: add.iter().map(|s| s.to_string()).collect(),
        remove: remove.iter().map(|s| s.to_string()).collect(),
    };
    Frame::new(
        Kind::SubscribeMany,
        7,
        Bytes::from(serde_json::to_vec(&c).unwrap()),
    )
}

async fn next(rx: &mut mpsc::Receiver<Frame>) -> Frame {
    let f = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
    f.expect("a frame within 10 s").expect("the feed's frames")
}

fn answer(f: Frame) -> FeedChanged {
    assert_eq!(f.kind, Kind::ControlResp, "{:?}", f.body);
    serde_json::from_slice(&f.body).unwrap()
}

/// Why: a member's owner log goes out a read's worth at a time (`owner_due`); a feed of
/// several streams that took a member's read as all it had left the rest of a backlog the
/// mark freed at once until the next wake-up (an earlier change's review, finding 1, for `many_feed`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_of_several_sends_an_owner_log_s_backlog_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
    c.target_copies = 1;
    let node = Node::open(c).await.unwrap();
    let owner = LogId {
        stream: "o".into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let own = |batch: Option<Bytes>, acked| Control::Own {
        stream: "o".into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: batch.map(|b| b.to_vec()),
        gone: 0,
        acked,
        ckpt: None,
    };
    node.owned_control(Control::Promise {
        stream: "o".into(),
        epoch: 1,
    })
    .await
    .unwrap();
    for seq in 0..10 {
        let b = Batch::encode(&owner, seq, &[(seq, &vec![1u8; 200_000][..])]).unwrap();
        node.owned_control(own(Some(b), 0)).await.unwrap();
    }
    let (tx, mut rx) = mpsc::channel(64);
    let (changes, changes_rx) = mpsc::channel(16);
    let feed = tokio::spawn(node.clone().many_feed(
        change(&["o"], &[]),
        Ident::Client,
        tx.into(),
        changes_rx,
    ));
    assert_eq!(answer(next(&mut rx).await).added, ["o"]);
    node.owned_control(own(None, 10)).await.unwrap();
    let mut got = vec![];
    for _ in 0..10 {
        got.push(Batch::parse(next(&mut rx).await.body).unwrap().id.first_seq);
    }
    assert_eq!(got, (0..10).collect::<Vec<_>>());
    drop(changes);
    feed.await.unwrap();
}

/// An owned stream `o` on a fresh node, its owner's batches 0..3 written and none
/// acknowledged yet.
async fn owned_backlog(dir: &std::path::Path) -> Arc<Node> {
    let mut c = NodeConfig::single(0, "a", dir.into(), "t".into());
    c.target_copies = 1;
    let node = Node::open(c).await.unwrap();
    let promise = Control::Promise {
        stream: "o".into(),
        epoch: 1,
    };
    node.owned_control(promise).await.unwrap();
    for seq in 0..3 {
        let b = Batch::encode(&owner_log(), seq, &[(seq, b"x")]).unwrap();
        node.owned_control(own(Some(b), 0)).await.unwrap();
    }
    node
}

fn owner_log() -> LogId {
    LogId {
        stream: "o".into(),
        writer: OWNER.into(),
        epoch: 1,
    }
}

fn own(batch: Option<Bytes>, acked: u64) -> Control {
    Control::Own {
        stream: "o".into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: batch.map(|b| b.to_vec()),
        gone: 0,
        acked,
        ckpt: None,
    }
}

/// Opens a live feed with `open` on a channel the test has filled, so its first frame (the
/// feed's answer or start) waits for room after the feed has joined and before its first
/// read; then the owner acknowledges the backlog, and the test takes its frame and the
/// feed's: the feed's first frame, then the batches it sent.
async fn joined_then_acked<F: std::future::Future<Output = ()> + Send + 'static>(
    node: &Arc<Node>,
    open: impl FnOnce(Out) -> F,
) -> (Frame, Vec<u64>) {
    let (tx, mut rx) = mpsc::channel(1);
    tx.send(Frame::new(Kind::Push, 0, Bytes::new()))
        .await
        .unwrap();
    let joined = node.requests[SUBSCRIBE][0].load(Ordering::Relaxed);
    let feed = tokio::spawn(open(tx.into()));
    while node.requests[SUBSCRIBE][0].load(Ordering::Relaxed) == joined {
        tokio::task::yield_now().await;
    }
    node.owned_control(own(None, 3)).await.unwrap();
    assert_eq!(rx.recv().await.unwrap().req_id, 0, "the test's frame");
    let first = next(&mut rx).await;
    let mut got = vec![];
    for _ in 0..3 {
        got.push(Batch::parse(next(&mut rx).await.body).unwrap().id.first_seq);
    }
    feed.abort();
    (first, got)
}

/// Why: a live feed sends what an owner's mark frees after it joined, however late its
/// first read: it took where it stands in an owner log at that read, so a mark moved
/// between the add and the read (an owner that acknowledges once the add is answered, on
/// a loaded runner: CI's "a frame within 10 s" in
/// `a_feed_of_several_sends_an_owner_log_s_backlog_at_once`) was taken as where it joined,
/// and the backlog it freed was never sent. Here the answer waits for room, so the owner
/// acknowledges after the add and before the first read, every run.
#[tokio::test]
async fn a_feed_of_several_sends_what_a_mark_moved_before_its_first_read_frees() {
    let dir = tempfile::tempdir().unwrap();
    let node = owned_backlog(dir.path()).await;
    let (_changes, changes_rx) = mpsc::channel(16);
    let (first, got) = joined_then_acked(&node, |tx| {
        node.clone()
            .many_feed(change(&["o"], &[]), Ident::Client, tx, changes_rx)
    })
    .await;
    assert_eq!(answer(first).added, ["o"]);
    assert_eq!(got, [0, 1, 2]);
}

/// Why: a feed of many streams with one batch each now and then is woken once a batch and
/// reads, and writes, a member at a time: per batch, a wake, a read and a send of its own
/// (at 50,000 streams with 2 subscribers, a 3 ms linger gave 8% more appends/s and
/// a tenth off node CPU). With `feed_wake_batch_ms` a feed woken from idle waits that long
/// before it reads, so the members that wake meanwhile go in the same pass: here `a`
/// wakes it, and nothing is pushed before `b` comes 100 ms later, within its 300 ms. `a` is
/// written once the feed is idle: the add wakes it, and a batch that lands during the read
/// the add starts goes out with it (CI: a push within the linger, on a loaded runner). The
/// linger is the runtime's clock, paused once the feed is idle: a runner that stalls the
/// test between the wake and the look within the linger moves none of it (CI on an earlier change: an
/// append that took the linger to return to the test, which then saw the push).
#[tokio::test(flavor = "current_thread")]
async fn a_feed_woken_from_idle_waits_its_linger_and_reads_what_woke_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
    c.feed_wake_batch_ms = 300;
    let node = Node::open(c).await.unwrap();
    let write = |stream: &'static str| {
        let node = node.clone();
        async move {
            let b = Batch::encode(&log(stream), 0, &[(0, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
    };
    let (tx, mut rx) = mpsc::channel(64);
    let (changes, changes_rx) = mpsc::channel(16);
    let feed = tokio::spawn(node.clone().many_feed(
        change(&["a", "b"], &[]),
        Ident::Client,
        tx.into(),
        changes_rx,
    ));
    assert_eq!(answer(next(&mut rx).await).added, ["a", "b"]);
    // (once it is parked: the add wakes it, and a batch that lands during the read that
    // follows goes out with that read, no linger. Its first idle is not parked yet: the
    // add's wake is still pending and lingers once more (CI: a write that landed in that
    // linger went out with it), so it is parked once no idle comes for longer than one)
    let deadline = crate::clock::tokio_now() + Duration::from_secs(30);
    let mut idles = 0;
    loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let now = node.feed_idles.load(Ordering::Relaxed);
        if now > 0 && now == idles {
            break;
        }
        idles = now;
        assert!(
            crate::clock::tokio_now() < deadline,
            "the feed never parked"
        );
    }
    tokio::time::pause();
    write("a").await;
    let early = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
    assert!(early.is_err(), "pushed within the linger: {early:?}");
    write("b").await;
    let mut got = vec![];
    for _ in 0..2 {
        let f = next(&mut rx).await;
        assert_eq!(f.kind, Kind::Push);
        got.push(Batch::parse(f.body).unwrap().id.log.stream);
    }
    got.sort();
    assert_eq!(got, ["a", "b"]);
    drop(changes);
    feed.await.unwrap();
}

/// Why: what a feed of several streams does at its edges, each as a feed of one stream
/// does: a member added twice is one member and a stream removed that was none is answered
/// all the same; a reader whose key the node cannot check is refused the member, not the
/// feed; a change that is no change ends the feed with why; a wake-up with nothing of a
/// member to read (the node's log moved past other streams' batches) reads on and waits; and
/// the feed ends when its reader goes, or its changes do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_edges_of_a_feed_of_several_streams() {
    let dir = tempfile::tempdir().unwrap();
    let node = Node::open(NodeConfig::single(0, "a", dir.path().into(), "t".into()))
        .await
        .unwrap();
    let write = |stream: &'static str, seq: u64| {
        let node = node.clone();
        async move {
            let b = Batch::encode(&log(stream), seq, &[(seq, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
    };
    let open = |ident: Ident| {
        let (tx, rx) = mpsc::channel(64);
        let (changes, changes_rx) = mpsc::channel(16);
        let feed =
            tokio::spawn(
                node.clone()
                    .many_feed(change(&[], &[]), ident, tx.into(), changes_rx),
            );
        (feed, rx, changes)
    };
    let (feed, mut rx, changes) = open(Ident::Client);
    assert_eq!(answer(next(&mut rx).await), FeedChanged::default());
    changes.send(change(&["a", "a"], &["b"])).await.unwrap();
    let done = answer(next(&mut rx).await);
    assert_eq!(done.added, ["a", "a"]);
    assert_eq!(done.removed, ["b"]);
    // a member's wake-up past another stream's batch only: it reads on, and sends nothing
    write("b", 0).await;
    node.store.wake_watchers();
    write("a", 0).await;
    let f = next(&mut rx).await;
    assert_eq!(f.kind, Kind::Push);
    assert_eq!(Batch::parse(f.body).unwrap().id.log.stream, "a");
    // no change at all: the feed ends with why
    changes
        .send(Frame::new(Kind::SubscribeMany, 7, Bytes::from_static(b"{")))
        .await
        .unwrap();
    let f = next(&mut rx).await;
    assert_eq!(f.kind, Kind::Error);
    feed.await.unwrap();
    // a key this node cannot check (it keeps no control plane) opens no member
    let key = Presented {
        tenant: ([0; 32], 0),
        key: ([0; 32], 0),
        digest: [0; 32],
    };
    let (feed, mut rx, changes) = open(Ident::Key(key));
    answer(next(&mut rx).await);
    changes.send(change(&["a"], &[])).await.unwrap();
    let done = answer(next(&mut rx).await);
    assert!(done.added.is_empty(), "{done:?}");
    assert_eq!(done.refused.len(), 1, "{done:?}");
    // its changes gone (its connection's reader), the feed ends
    drop(changes);
    feed.await.unwrap();
    // its reader gone, the feed ends at its next send (or as it waits: it may have gone
    // before the change came)
    let (feed, rx, changes) = open(Ident::Client);
    drop(rx);
    let _ = changes.send(change(&["a"], &[])).await;
    feed.await.unwrap();
    // and so it does when it goes while the feed waits to send a member's batches (more
    // than its connection holds)
    let (feed, mut rx, changes) = open(Ident::Client);
    answer(next(&mut rx).await);
    changes.send(change(&["c"], &[])).await.unwrap();
    answer(next(&mut rx).await);
    for seq in 0..100 {
        write("c", seq).await;
    }
    let f = next(&mut rx).await;
    assert_eq!(f.kind, Kind::Push);
    tokio::time::sleep(Duration::from_millis(200)).await; // (the feed waits on the full wire)
    drop(rx);
    feed.await.unwrap();
    drop(changes);
    // a connection takes as many feeds of several streams as of one, and refuses more
    let (client, server) = tokio::io::duplex(1 << 20);
    let (sr, sw) = tokio::io::split(server);
    let serving = tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw), None));
    let (mut cr, mut cw) = tokio::io::split(client);
    use tokio::io::AsyncWriteExt;
    let mut out = BytesMut::new();
    let hello = Hello {
        token: "t".into(),
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    Frame::new(
        Kind::Hello,
        1,
        Bytes::from(serde_json::to_vec(&hello).unwrap()),
    )
    .encode_into(&mut out);
    for id in 0..=MAX_FEEDS_PER_CONN as u64 {
        let mut f = change(&[], &[]);
        f.req_id = 100 + id;
        f.encode_into(&mut out);
    }
    cw.write_all(&out).await.unwrap();
    let mut buf = BytesMut::new();
    let refused = loop {
        let f = crate::rpc::read_frame(&mut cr, &mut buf)
            .await
            .unwrap()
            .unwrap();
        if f.kind == Kind::Error {
            break f;
        }
    };
    assert_eq!(refused.req_id, 100 + MAX_FEEDS_PER_CONN as u64);
    drop((cr, cw));
    serving.await.unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// Why: a feed of several streams (`MultiFeed` in `crates/models`) must give each
    /// member what a live feed of it alone would: what is written while it is a member,
    /// each batch once and in sequence (`InOrder`), from its live start at the add, nothing
    /// of it once its remove is answered (`NoneAfterRemove`), and, waited for, all of it
    /// (`NothingMissed`). Members are added and removed while their batches arrive.
    ///
    /// With `feed_wake_batch_ms` too: a feed woken from idle waits before it reads, so one
    /// pass takes every member that woke meanwhile; it must lose no wake.
    #[test]
    fn a_feed_of_several_streams_gives_each_member_what_a_feed_of_it_would(
        ops in ops(),
        wake_ms in prop::option::of(1u64..20),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
            c.feed_wake_batch_ms = wake_ms.unwrap_or(0);
            let node = Node::open(c).await.unwrap();
            // a client's connection: its hello, then the feed's frames on one req_id
            let (client, server) = tokio::io::duplex(1 << 20);
            let (sr, sw) = tokio::io::split(server);
            let serving = tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw), None));
            let (mut cr, mut cw) = tokio::io::split(client);
            let send = |f: Frame| {
                let mut out = BytesMut::new();
                f.encode_into(&mut out);
                out.freeze()
            };
            let hello = Hello { token: "t".into(), node_id: None, incarnation: None, protocol: None };
            let hello = Frame::new(Kind::Hello, 1, Bytes::from(serde_json::to_vec(&hello).unwrap()));
            use tokio::io::AsyncWriteExt;
            cw.write_all(&send(hello)).await.unwrap();
            let (tx, mut rx) = mpsc::channel(64);
            let reading = tokio::spawn(async move {
                let mut buf = BytesMut::new();
                while let Ok(Some(f)) = crate::rpc::read_frame(&mut cr, &mut buf).await {
                    if tx.send(f).await.is_err() {
                        break;
                    }
                }
            });
            let ack = rx.recv().await.unwrap();
            prop_assert_eq!(ack.kind, Kind::Ack);
            let change = |add: &[usize], remove: &[usize]| {
                let c = SubscribeMany {
                    add: add.iter().map(|&i| NAMES[i].into()).collect(),
                    remove: remove.iter().map(|&i| NAMES[i].into()).collect(),
                };
                Frame::new(Kind::SubscribeMany, 7, Bytes::from(serde_json::to_vec(&c).unwrap()))
            };
            cw.write_all(&send(change(&[], &[]))).await.unwrap();
            let mut seen: [Seen; 3] = Default::default();
            until_answer(&mut rx, &mut seen).await?;
            let mut next = [0u64; 3];
            for op in ops {
                match op {
                    Op::Write(i) => {
                        let b = Batch::encode(&log(NAMES[i]), next[i], &[(next[i], b"x")]).unwrap();
                        prop_assert!(node.append(1, b).await.is_success());
                        if seen[i].member {
                            seen[i].periods.last_mut().unwrap().0.push(next[i]);
                        }
                        next[i] += 1;
                    }
                    Op::Add(i) | Op::Remove(i) => {
                        let add = matches!(op, Op::Add(_));
                        let f = if add { change(&[i], &[]) } else { change(&[], &[i]) };
                        cw.write_all(&send(f)).await.unwrap();
                        let done = until_answer(&mut rx, &mut seen).await?;
                        if add {
                            prop_assert_eq!(&done.added, &vec![NAMES[i].to_string()]);
                            if !seen[i].member {
                                seen[i].periods.push(Default::default());
                            }
                        } else {
                            prop_assert_eq!(&done.removed, &vec![NAMES[i].to_string()]);
                        }
                        seen[i].member = add;
                    }
                }
            }
            // what is still owed, waited for: every open period delivered whole
            let owed = |seen: &[Seen; 3]| {
                seen.iter().any(|s| s.member && s.periods.last().is_some_and(|p| p.1.len() < p.0.len()))
            };
            while owed(&seen) {
                let f = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
                let f = f.map_err(|_| TestCaseError::fail("NothingMissed: a member's batch never came"))?;
                push(f.unwrap(), &mut seen)?;
            }
            for (i, s) in seen.iter().enumerate() {
                for (written, delivered) in &s.periods {
                    prop_assert!(
                        written.starts_with(delivered),
                        "{}: delivered {delivered:?} of {written:?}",
                        NAMES[i]
                    );
                }
            }
            // (the connection closes once both of its halves are gone)
            reading.abort();
            let _ = reading.await;
            drop(cw);
            serving.await.unwrap();
            Ok(())
        })?;
    }
}

/// Why: a writer that leaves a gap and writes on makes a feed of its stream hold what lands
/// behind it, as other writers' batches wake it (docs/MEMORY.md finding 9). A feed holds at
/// most `max_held_batches_per_feed` and past it ends, saying why, rather than grow; nothing
/// of the gapped log is sent out of order before it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_ends_past_its_held_batches_and_sends_none_out_of_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
    (c.target_copies, c.max_held_batches_per_feed) = (1, 4);
    let node = Node::open(c).await.unwrap();
    let append = |w: &'static str, seq: u64| {
        let node = node.clone();
        async move {
            let log = LogId {
                stream: "s".into(),
                writer: w.into(),
                epoch: 1,
            };
            let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
    };
    let (tx, mut rx) = mpsc::channel(64);
    let (_changes, changes_rx) = mpsc::channel(16);
    let feed = tokio::spawn(node.clone().many_feed(
        change(&["s"], &[]),
        Ident::Client,
        tx.into(),
        changes_rx,
    ));
    assert_eq!(answer(next(&mut rx).await).added, ["s"]);
    append("w", 0).await;
    let b = Batch::parse(next(&mut rx).await.body).unwrap();
    assert_eq!((b.id.log.writer.as_str(), b.id.first_seq), ("w", 0));
    // a gap at 1 in w: 2..=5 are held, up to the cap, as v's batches wake the feed
    for seq in 2..=5 {
        append("w", seq).await;
        append("v", seq - 2).await;
        let b = Batch::parse(next(&mut rx).await.body).unwrap();
        assert_eq!((b.id.log.writer.as_str(), b.id.first_seq), ("v", seq - 2));
    }
    // one more held is past the cap: the feed ends, saying why, with nothing of w's sent
    append("w", 6).await;
    append("v", 4).await;
    let f = next(&mut rx).await;
    assert_eq!(f.kind, Kind::Error, "{:?}", f.body);
    assert!(String::from_utf8_lossy(&f.body).contains("max_held_batches_per_feed"));
    feed.await.unwrap();
    // opened again while the gap stays: it holds afresh from none, so it ends again only after
    // the cap's worth more behind the gap (no loop of opens), and the rest goes on meanwhile
    let (tx, mut rx) = mpsc::channel(64);
    let (_changes, changes_rx) = mpsc::channel(16);
    let again = tokio::spawn(node.clone().many_feed(
        change(&["s"], &[]),
        Ident::Client,
        tx.into(),
        changes_rx,
    ));
    assert_eq!(answer(next(&mut rx).await).added, ["s"]);
    for seq in 7..=10 {
        append("w", seq).await;
        append("v", seq - 2).await;
        let f = next(&mut rx).await;
        assert_eq!(f.kind, Kind::Push, "{:?}", f.body);
        let b = Batch::parse(f.body).unwrap();
        assert_eq!((b.id.log.writer.as_str(), b.id.first_seq), ("v", seq - 2));
    }
    drop(rx);
    let _ = again.await;
}
