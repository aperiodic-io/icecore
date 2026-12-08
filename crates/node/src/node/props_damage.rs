use super::*;
use std::os::unix::fs::FileExt;

fn payload(seq: u64) -> Vec<u8> {
    format!("the payload of batch {seq:04}, and of no other batch of the log").into_bytes()
}

fn batch(seq: u64) -> Bytes {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::encode(&log, seq, &[(seq, &payload(seq)[..])]).unwrap()
}

/// A node of one, with no tail cache: every read reads its disk.
async fn node(d: &tempfile::TempDir) -> Arc<Node> {
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    (c.target_copies, c.tail_cache_bytes) = (1, 0);
    Node::open(c).await.unwrap()
}

/// A live feed of stream "s" from now (`many_feed`, of the one stream), past the answer to
/// its add: its task, its frames, and the sender of its changes, which keeps it open.
async fn live(
    node: &Arc<Node>,
    room: usize,
) -> (
    tokio::task::JoinHandle<()>,
    mpsc::Receiver<Frame>,
    mpsc::Sender<Frame>,
) {
    let (tx, mut rx) = mpsc::channel(room);
    let (changes, changes_rx) = mpsc::channel(16);
    let add = SubscribeMany {
        add: vec!["s".into()],
        remove: vec![],
    };
    let f = Frame::new(
        Kind::SubscribeMany,
        7,
        serde_json::to_vec(&add).unwrap().into(),
    );
    let feed = node
        .clone()
        .many_feed(f, Ident::Client, tx.into(), changes_rx);
    let feed = tokio::spawn(feed);
    let answer = rx.recv().await.unwrap();
    assert_eq!(answer.kind, Kind::ControlResp, "the add's answer first");
    (feed, rx, changes)
}

/// Why: an owned stream's owner logs go to a feed by the log by sequence (`owner_due`), as
/// a writer's go by the log: a batch of one that does not read ends the feed with the
/// error, and nothing past it is sent; and a feed whose reader has gone ends at its next
/// send, the backlog of an owner log too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_ends_at_an_owner_batch_that_does_not_read_or_a_reader_gone() {
    let d = tempfile::tempdir().unwrap();
    let node = node(&d).await;
    let s = || "s".to_string();
    let log = LogId {
        stream: s(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let own = |seq, acked| Control::Own {
        stream: s(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: Some(
            Batch::encode(&log, seq, &[(seq, &payload(seq)[..])])
                .unwrap()
                .to_vec(),
        ),
        acked,
        gone: 0,
        ckpt: None,
    };
    node.owned_control(Control::Promise {
        stream: s(),
        epoch: 1,
    })
    .await
    .unwrap();
    for seq in 0..3 {
        node.owned_control(own(seq, 0)).await.unwrap();
    }
    let feed = async |rx_room| live(&node, rx_room).await;
    let tell = |acked| {
        let mut t = own(2, acked);
        if let Control::Own { batch, .. } = &mut t {
            *batch = None;
        }
        t
    };
    let (done, mut rx, _changes) = feed(8).await;
    // (the feed reads the node's log past the three, none of them readable yet)
    tokio::time::sleep(Duration::from_millis(300)).await;
    // the mark at 1: batch 0, and not batch 1, past it
    node.owned_control(tell(1)).await.unwrap();
    let f = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
    assert_eq!(
        Batch::parse(f.unwrap().unwrap().body).unwrap().id.first_seq,
        0
    );
    // batch 1 goes bad on the disk, and the mark at 3 frees it: the error, and nothing of
    // batch 2
    damage(&d, 1);
    node.owned_control(tell(3)).await.unwrap();
    let mut kinds = vec![];
    while let Some(f) = rx.recv().await {
        kinds.push(f.kind);
    }
    done.await.unwrap();
    assert_eq!(
        kinds,
        [Kind::Error],
        "nothing past the batch that does not read"
    );
    // a reader gone: the feed ends at its next send
    let (done, rx, _changes) = feed(1).await;
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), done)
        .await
        .unwrap()
        .unwrap();
}

/// Flips a byte of batch `seq`'s payload in the node's segment, in place.
fn damage(d: &tempfile::TempDir, seq: u64) {
    let want = payload(seq);
    for e in std::fs::read_dir(d.path().join("log")).unwrap() {
        let p = e.unwrap().path();
        let n = p.file_name().unwrap().to_string_lossy().to_string();
        if !(n.starts_with("seg-") && n.ends_with(".log")) {
            continue;
        }
        let b = std::fs::read(&p).unwrap();
        if let Some(at) = b.windows(want.len()).position(|w| w == &want[..]) {
            let f = std::fs::File::options().write(true).open(&p).unwrap();
            f.write_all_at(&[b[at + 4] ^ 0x20], (at + 4) as u64)
                .unwrap();
            return;
        }
    }
    panic!("batch {seq} not found");
}

/// A feed's frames until it ends (an error frame, or its sender gone).
async fn frames(mut rx: mpsc::Receiver<Frame>) -> Vec<Frame> {
    let mut v = vec![];
    while let Ok(Some(f)) = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await {
        let end = f.kind == Kind::Error;
        v.push(f);
        if end {
            break;
        }
    }
    v
}

/// Why: a feed with no position to resume from (log mode: every stream on the node, or one
/// stream from its start or from now) walks the node's whole log, and of every stream it is
/// every tenant's. It is refused, loudly, with what a feed needs, never served or closed
/// silently, an old client's request (`from_start`) too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_without_a_stream_and_a_cursor_is_refused() {
    let d = tempfile::tempdir().unwrap();
    let node = node(&d).await;
    assert!(node.append(1, batch(0)).await.is_success());
    for body in [
        r#"{"stream":null,"from_start":true}"#,
        r#"{"stream":null,"from_start":false}"#,
        r#"{"stream":"s","from_start":true}"#,
        r#"{"stream":"s","from_start":false,"cursor":null}"#,
        r#"{"cursor":[]}"#,
        r#"{"stream":null,"from_start":false,"cursor":[]}"#,
    ] {
        let (tx, rx) = mpsc::channel(8);
        let f = Frame::new(Kind::Subscribe, 7, Bytes::from_static(body.as_bytes()));
        node.clone().push_loop(f, Ident::Client, tx).await;
        let got = frames(rx).await;
        assert_eq!(got.len(), 1, "{body}: nothing but the refusal");
        assert_eq!(got[0].kind, Kind::Error, "{body}");
        let e = String::from_utf8_lossy(&got[0].body);
        assert!(
            e.contains("a feed is of one stream from a cursor"),
            "{body}: {e}"
        );
    }
}

/// A node of one whose batches 0 and 1 are in a sealed segment and 2 in the active one,
/// closed: its config, to open it again. (Sealed: the active segment's recovery fails
/// closed on damage before a later group.)
async fn sealed(d: &tempfile::TempDir) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.dedup_window_ms = Some(300_000); // (off unless configured: its window is rebuilt)
    (c.target_copies, c.tail_cache_bytes, c.segment_size) = (1, 0, 1 << 20);
    let node = Node::open(c.clone()).await.unwrap();
    for seq in 0..2 {
        assert!(node.append(1, batch(seq)).await.is_success());
    }
    node.wal.seal_when_ready().await.unwrap();
    assert!(node.append(1, batch(2)).await.is_success());
    c
}

/// Why: only damage is skipped (a record that fails validation). Any other error of the
/// read, a disk's I/O error here (the sealed segment cut short), still refuses the start:
/// a dying disk would otherwise leave the window nearly empty and retries stored twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_refuses_a_dedup_window_it_cannot_read_for_an_io_error() {
    let d = tempfile::tempdir().unwrap();
    let c = sealed(&d).await;
    let want = payload(0);
    let mut segs: Vec<_> = (std::fs::read_dir(d.path().join("log")).unwrap())
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .collect();
    segs.sort();
    let b = std::fs::read(&segs[0]).unwrap();
    let at = b.windows(want.len()).position(|w| w == &want[..]).unwrap();
    let f = std::fs::File::options().write(true).open(&segs[0]).unwrap();
    f.set_len(at as u64).unwrap();
    let e = Node::open(c)
        .await
        .err()
        .expect("a start that cannot read its window");
    assert!(
        matches!(e.downcast_ref(), Some(icecore_storage::Error::Io(_))),
        "{e:#}"
    );
}

/// Why: a restart rebuilds the dedup window by reading every record logged within it. One
/// that does not read (a byte flipped on disk) made the node refuse to start, down until an
/// operator wiped it. The rebuild skips and counts it; the node starts, and its reads of the
/// batch still fail (Scrub model, `rebuild_skips_unread`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_skips_a_batch_of_its_dedup_window_that_does_not_read() {
    let d = tempfile::tempdir().unwrap();
    let c = sealed(&d).await;
    damage(&d, 0);
    let node = Node::open(c).await.unwrap();
    assert!(
        node.metrics()
            .contains("\nicecore_dedup_rebuild_unread_total 1\n"),
        "{}",
        node.metrics()
    );
    let id = |seq| Batch::parse(batch(seq)).unwrap().id;
    assert!(node.store.try_get(&id(0)).is_err(), "never served");
    for seq in 1..3 {
        assert!(node.store.try_get(&id(seq)).unwrap().is_some());
    }
}

/// Why: a node alone has no peer to restore a damaged batch from. Its scrub counts the
/// batch and says why it is not restored, rather than fail or say nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scrub_alone_says_why_it_restores_no_damaged_batch() {
    let d = tempfile::tempdir().unwrap();
    let node = node(&d).await;
    for seq in 0..2 {
        assert!(node.append(1, batch(seq)).await.is_success());
    }
    damage(&d, 0);
    let (checked, damaged, restored, errors) = node.scrub().await.unwrap();
    assert_eq!((checked, damaged, restored), (2, 1, 0));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("no peer holds the bytes"), "{errors:?}");
}

/// Why: a damaged batch a peer gives back is counted restored, and is no error of the
/// scrub's (`Ext::restore`, here `fake_ext::Fake`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scrub_counts_a_damaged_batch_a_peer_restores() {
    let d = tempfile::tempdir().unwrap();
    let node = node(&d).await;
    for seq in 0..2 {
        assert!(node.append(1, batch(seq)).await.is_success());
    }
    damage(&d, 0);
    let _x = crate::node::fake_ext::Fake {
        restores: true,
        ..Default::default()
    }
    .attach(&node);
    let (checked, damaged, restored, errors) = node.scrub().await.unwrap();
    assert_eq!((checked, damaged, restored), (2, 1, 1));
    assert!(errors.is_empty(), "{errors:?}");
}

/// Why: a damaged batch is replaced only by the bytes this node acknowledged (Scrub.tla,
/// Restore: `same_ident`), logged anew; then it reads, here and after a restart. The
/// damaged record in the active segment is sealed first, or the next start's recovery of
/// the log would stop at it. Other bytes under its identity restore nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_batch_is_restored_only_with_the_bytes_this_node_acknowledged() {
    let d = tempfile::tempdir().unwrap();
    let node = node(&d).await;
    // (a sealed segment before the one the damaged batch begins: the active segment is
    // told from it by where the batch is, not by there being none)
    let other = LogId {
        stream: "other".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let filler = Batch::encode(&other, 0, &[(0, b"filler")]).unwrap();
    assert!(node.append(1, filler).await.is_success());
    node.wal.seal_when_ready().await.unwrap();
    for seq in 0..2 {
        assert!(node.append(1, batch(seq)).await.is_success());
    }
    damage(&d, 0);
    let (_, damaged) = node.damaged().unwrap();
    let [(id, lsn)] = &damaged[..] else {
        panic!("{damaged:?}")
    };
    let at = |r: &icecore_storage::Reader| {
        (r.sealed().iter()).any(|&(base, end)| base <= *lsn && *lsn < end)
    };
    assert!(!at(&node.wal.reader), "in the active segment");
    let log = Batch::parse(batch(0)).unwrap().id.log;
    let other = Batch::encode(&log, 0, &[(0, b"other bytes")]).unwrap();
    let other = Batch::parse(other).unwrap();
    assert!(!node.restore_with(*lsn, other).await.unwrap());
    assert!(node.store.try_get(id).is_err(), "still damaged");
    // (a seal takes a spare segment, made in the background: `Wal::seal_when_ready`)
    while !node.wal.spare_ready() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let ours = Batch::parse(batch(0)).unwrap();
    assert!(node.restore_with(*lsn, ours).await.unwrap());
    assert!(at(&node.wal.reader), "sealed first");
    assert!(node.store.try_get(id).unwrap().is_some());
    drop(node);
    let node = self::node(&d).await;
    for seq in 0..2 {
        let id = Batch::parse(batch(seq)).unwrap().id;
        assert!(
            node.store.try_get(&id).unwrap().is_some(),
            "{seq} after a restart"
        );
    }
}

/// Why: a feed that met a batch whose record does not read went past it (the codebase
/// audit of 2026-11-27, finding 1). A feed from a cursor at the start ends with the
/// error and sends nothing past it: its reader asks again from where it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_ends_with_the_error_at_a_batch_that_does_not_read() {
    {
        let d = tempfile::tempdir().unwrap();
        let node = node(&d).await;
        for seq in 0..2 {
            assert!(node.append(1, batch(seq)).await.is_success());
        }
        damage(&d, 0);
        let (tx, rx) = mpsc::channel(8);
        let sub = Subscribe {
            stream: "s".into(),
            cursor: vec![],
        };
        let body = Bytes::from(serde_json::to_vec(&sub).unwrap());
        let f = Frame::new(Kind::Subscribe, 7, body);
        let feed = tokio::spawn(node.clone().push_loop(f, Ident::Client, tx));
        let got = frames(rx).await;
        let kinds: Vec<_> = got.iter().map(|f| (f.kind, f.body.is_empty())).collect();
        // (a feed confirms itself with an empty push first)
        let want = [(Kind::Push, true), (Kind::Error, false)];
        assert_eq!(kinds, want);
        feed.await.unwrap();
    }
}

/// Why: a live feed's read (`feed_read`, `Store::tail_raw` of its stream) that passes over
/// another stream's LSNs and stops at a batch of its own that does not read returns
/// nothing but a position further on. The feed must read again at once and end with the
/// error, not wait for a wake-up that never comes (`TailWatch`, rule `retry_on_advance`).
/// The linger holds the read until both batches are in and the feed's is damaged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_feed_does_not_park_when_a_read_moves_past_another_stream_to_damage() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    (c.target_copies, c.tail_cache_bytes, c.feed_wake_batch_ms) = (1, 0, 1_000);
    // (1 MiB segments: `damage` reads its segment whole, and at the default 1 GiB that took
    // ~0.8 s of the 1 s linger, so under load the feed read batch 0 intact first)
    c.segment_size = 1 << 20;
    let node = Node::open(c).await.unwrap();
    let (feed, rx, _changes) = live(&node, 8).await;
    let other = LogId {
        stream: "other".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let other = Batch::encode(&other, 0, &[(0, b"other-stream".as_slice())]).unwrap();
    assert!(node.append(1, other).await.is_success());
    assert!(node.append(1, batch(0)).await.is_success());
    damage(&d, 0);
    let got = tokio::time::timeout(Duration::from_secs(5), frames(rx))
        .await
        .expect("the feed parked at a read that moved to a batch that does not read");
    assert_eq!(got.last().map(|f| f.kind), Some(Kind::Error), "{got:?}");
    feed.await.unwrap();
}

/// Why: a live feed (`many_feed`) holds a batch that came before its log's earlier one,
/// and sends it once that one is there. Held, it may stop reading meanwhile: the feed ends
/// with the error, not past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_ends_with_the_error_at_a_held_batch_that_stopped_reading() {
    let d = tempfile::tempdir().unwrap();
    let node = node(&d).await;
    let (feed, rx, _changes) = live(&node, 8).await;
    // (the feed from now: the first batch it sees starts its logs' order)
    tokio::time::sleep(Duration::from_millis(200)).await;
    for seq in [0, 2] {
        assert!(node.append(1, batch(seq)).await.is_success());
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    damage(&d, 2);
    assert!(node.append(1, batch(1)).await.is_success());
    let got = frames(rx).await;
    let pushed = |f: &&Frame| f.kind == Kind::Push && !f.body.is_empty();
    let seqs: Vec<_> = (got.iter().filter(pushed))
        .map(|f| Batch::parse(f.body.clone()).unwrap().id.first_seq)
        .collect();
    assert_eq!(seqs, [0, 1], "nothing past the batch that does not read");
    assert_eq!(got.last().map(|f| f.kind), Some(Kind::Error));
    feed.await.unwrap();
}

/// Why: an event read of a batch whose record does not read is an error, not an event
/// retention took (`gone`): a reader told it is gone passes over it.
#[cfg(feature = "agents")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_read_of_a_batch_that_does_not_read_fails() {
    let d = tempfile::tempdir().unwrap();
    let node = node(&d).await;
    for seq in 0..2 {
        assert!(node.append(1, batch(seq)).await.is_success());
    }
    let log = Batch::parse(batch(0)).unwrap().id.log;
    damage(&d, 0);
    // (the record's error, not what the event is: an event of no extents arena)
    let e = node.read_event(&log, 0, None).unwrap_err();
    assert!(format!("{e:#}").contains("reading lsn"), "{e:#}");
}
