use super::*;

fn community(d: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", d.join("n"), "tok".into());
    c.target_copies = 1;
    c
}

#[tokio::test]
async fn a_node_on_its_own_refuses_what_only_a_cluster_keeps() {
    // Why: a tenant's destination is icecore-cluster's (`Archive`), so a node on its own
    // (the Community binary, `LocalNode::start`) would take one and put nothing there: an
    // operator would believe the tenant's log is kept where its record says. It is refused
    // before anything is written, whatever the build's edition.
    let d = tempfile::tempdir().unwrap();
    let mut c = community(d.path());
    let o = r#"{"url":"file:///a","destinations":{"eu":{"url":"file:///b"}}}"#;
    c.object_store = Some(serde_json::from_str(o).unwrap());
    let e = LocalNode::start(c.clone()).await.err().expect("refused");
    let e = e.to_string();
    assert!(e.contains("object_store.destinations"), "{e}");
    assert!(!c.data_dir.exists());
    c.object_store = None;
    // Why: a workspace build unifies icecore-cluster's `enterprise` into this crate, and the
    // Community binary with it; a node alone must still refuse write caching on one copy
    // (an ack before fsync, lost to a power cut: lostwrites.feature), whatever the build
    c.flush_delay_ms = 5;
    let e = LocalNode::start(c.clone()).await.err().expect("refused");
    assert!(e.to_string().contains("flush_delay_ms"), "{e}");
    assert!(!c.data_dir.exists());
    c.flush_delay_ms = 0;
    assert!(LocalNode::start(c).await.is_ok());
}

#[tokio::test]
async fn a_node_on_its_own_serves_as_the_community_edition_whatever_the_build() {
    // Why: the binary picks the edition, not the build's features. A workspace build
    // unifies icecore-cluster's `enterprise` into this crate, and the Community binary
    // with it; its node must still answer an Enterprise-only request by saying so.
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let f = Frame::new(Kind::Replicate, 1, Bytes::new());
    let e = node.handle(f, Ident::Client).await.unwrap_err().to_string();
    assert!(
        e.contains("this binary runs one node; for a cluster run icecore-node (Core)"),
        "{e}"
    );
}

#[tokio::test]
async fn a_node_keeps_an_owned_stream_s_checkpoint_through_retention() {
    // Why: a claim is handed the stream's checkpoint and reads its body (F1-4): retention
    // keeps the log from the checkpoint its owner told (model rule `keep_checkpoint`),
    // across a restart, and a takeover is handed it; a checkpoint retention took before
    // the tell came is not the node's (rule `ckpt_held`, the model's
    // `MC_owned_checkpoint_trimmed_first`), nor one past the mark (rule `ckpt_acked`).
    let d = tempfile::tempdir().unwrap();
    let ask = async |node: &Arc<LocalNode>, c: Control| match node.owned_control(c).await {
        Ok(ControlResp::Copy {
            held,
            refused: None,
            ckpt,
            ..
        }) => (held, ckpt),
        r => panic!("{r:?}"),
    };
    let owner = |s: &str| LogId {
        stream: s.into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let own = |s: &str, seq: Option<u64>, acked, ckpt| Control::Own {
        stream: s.into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: seq.map(|q| {
            let b = Batch::encode(&owner(s), q, &[(q, &b"e"[..])]).unwrap();
            b.to_vec()
        }),
        gone: 0,
        acked,
        ckpt,
    };
    let first = |node: &Arc<LocalNode>, s: &str| node.store.ids(&owner(s), 0, 1).unwrap()[0].0;
    let node = LocalNode::start(community(d.path())).await.unwrap();
    for s in ["s", "t"] {
        let promise = Control::Promise {
            stream: s.into(),
            epoch: 1,
        };
        ask(&node, promise).await;
        for q in 0..4 {
            ask(&node, own(s, Some(q), q, None)).await;
        }
    }
    // the checkpoint at 2 told with the mark, then retention: 0 and 1 go, 2 on stay
    assert_eq!(ask(&node, own("s", None, 4, Some(2))).await, (4, Some(2)));
    assert_eq!(node.store.trim_stream("s", Some(0), None, 0), 2);
    assert_eq!(first(&node, "s"), 2);
    // `t`'s retention takes all before its owner's tell names 1: not the node's; and one at
    // the mark is not taken
    assert_eq!(node.store.trim_stream("t", Some(0), None, 0), 4);
    assert_eq!(ask(&node, own("t", None, 4, Some(1))).await.1, None);
    assert_eq!(ask(&node, own("t", None, 4, Some(4))).await.1, None);
    node.shutdown().await;
    drop(node);
    // (what the trim took is written with the next checkpoint: the restart may take it
    // again, never past the checkpoint)
    let node = LocalNode::start(community(d.path())).await.unwrap();
    node.store.trim_stream("s", Some(0), None, 0);
    assert_eq!(first(&node, "s"), 2);
    let promise = Control::Promise {
        stream: "s".into(),
        epoch: 2,
    };
    assert_eq!(ask(&node, promise).await, (4, Some(2)));
}

#[tokio::test]
async fn a_hand_off_hands_the_copy_with_how_far_the_node_holds_it() {
    // Why: a node that got an owned stream by hand-off alone had no copy and said it
    // held none of it, and a takeover from such nodes started at 0. The copy a hand-off hands
    // over is the log the node took, at its epoch, with its mark as the owner last told it
    // (the newer one in RAM) and how far it holds the log as gone, retention's holes
    // included (OwnedLists rules `handoff_copy`, `handoff_gone`); a node that took no log
    // hands none. The node it is handed to says it holds the log that far.
    let d = tempfile::tempdir().unwrap();
    let ask = async |node: &Arc<LocalNode>, c: Control| match node.owned_control(c).await {
        Ok(ControlResp::Copy {
            held,
            refused: None,
            ..
        }) => held,
        r => panic!("{r:?}"),
    };
    let owner = LogId {
        stream: "s".into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let own = |q: u64| Control::Own {
        stream: "s".into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: Some(
            Batch::encode(&owner, q, &[(q, &b"e"[..])])
                .unwrap()
                .to_vec(),
        ),
        gone: 0,
        acked: q,
        ckpt: None,
    };
    let promise = Control::Promise {
        stream: "s".into(),
        epoch: 1,
    };
    let node = LocalNode::start(community(d.path())).await.unwrap();
    assert!(node.handed_copy("s").unwrap().is_none(), "no log taken");
    ask(&node, promise.clone()).await;
    for q in 0..4 {
        ask(&node, own(q)).await;
    }
    // retention takes all four (no checkpoint keeps any): held as gone, the log still held
    // to 4, with none of its batches here
    assert_eq!(node.store.trim_stream("s", Some(0), None, 0), 4);
    let handed = node.handed_copy("s").unwrap().expect("the log it took");
    let want = Control::Own {
        stream: "s".into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: None,
        // (held to 4, no further than the mark: `Copy::go` takes no more of an owner's word)
        gone: 3,
        acked: 3,
        ckpt: None,
    };
    let json = |c: &Control| serde_json::to_value(c).unwrap();
    assert_eq!(json(&handed), json(&want));
    // (a peer's look hands the same mark: `Node::pull_copies`)
    let look = node
        .owned_control(Control::Owned { stream: "s".into() })
        .await;
    assert!(
        matches!(look, Ok(ControlResp::Copy { acked: 3, .. })),
        "{look:?}"
    );
    let to = tempfile::tempdir().unwrap();
    let other = LocalNode::start(community(to.path())).await.unwrap();
    ask(&other, promise).await;
    assert_eq!(
        ask(&other, handed).await,
        3,
        "the node handed to holds it as far"
    );
}

#[tokio::test]
async fn a_promise_hands_the_runs_the_node_holds_to() {
    // Why (model rule `rank_held`): a node that took owner 2's runs and holds less than
    // their inherited prefix (owner 2's catch-up lost its source) ranks by the run it
    // holds to; a promise hands the runs cut there, so that an owner of any release,
    // which ranks a copy by its last run, ranks it as `best` does, below an older copy
    // holding what this one lacks. So does the read of a copy (`Owned`: a fork's look,
    // the owner command); an owner's request (`Own`, whose catch-up goes by what it
    // holds) is answered the runs whole.
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let s = || "session".to_string();
    let log1 = LogId {
        stream: s(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let own = |epoch, log: Vec<(u64, u64)>, batch: Option<Bytes>| Control::Own {
        stream: s(),
        epoch,
        log,
        batch: batch.map(|b| b.to_vec()),
        acked: 0,
        gone: 0,
        ckpt: None,
    };
    let copy = async |c| match node.owned_control(c).await.unwrap() {
        ControlResp::Copy { log, held, .. } => (log, held),
        r => panic!("{r:?}"),
    };
    let promise = |epoch| Control::Promise { stream: s(), epoch };
    copy(promise(1)).await;
    let b = Batch::encode(&log1, 0, &[(1, &b"a"[..])]).unwrap();
    assert_eq!(copy(own(1, vec![(1, 0)], Some(b))).await.1, 1);
    copy(promise(2)).await;
    let runs = vec![(1, 0), (2, 2)];
    assert_eq!(copy(own(2, runs.clone(), None)).await, (runs.clone(), 1));
    assert_eq!(copy(promise(3)).await, (vec![(1, 0)], 1));
    let owned = Control::Owned { stream: s() };
    assert_eq!(copy(owned).await, (vec![(1, 0)], 1));
    assert_eq!(copy(own(2, runs.clone(), None)).await, (runs, 1));
}

#[tokio::test]
async fn an_owner_s_write_holds_no_worker_while_the_disk_is_slow() {
    // Why: a copy's write ends in an fsync, and on the current-thread runtime one
    // that waits on the disk in the worker stops every request of the node. Here another
    // write holds the copies (`Copies::writes`) for half a second: a promise waits on it
    // off the runtime's one thread, which keeps ticking meanwhile.
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let (owned, (tx, rx)) = (node.owned.clone(), std::sync::mpsc::channel());
    let slow = std::thread::spawn(move || {
        let _w = owned.writes.lock();
        tx.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(500));
    });
    rx.recv().unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);
    let promise = async {
        let promise = Control::Promise {
            stream: "s".into(),
            epoch: 1,
        };
        let r = node.owned_control(promise).await;
        done.store(true, Ordering::Relaxed);
        r
    };
    let ticks = async {
        let mut n = 0;
        while !done.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(10)).await;
            n += 1;
        }
        n
    };
    let (r, n) = tokio::join!(promise, ticks);
    r.unwrap();
    slow.join().unwrap();
    assert!(n >= 10, "the worker ticked {n} times in the write's wait");
}

#[tokio::test]
async fn an_owner_is_refused_a_stream_whose_class_retention_cuts_another_way() {
    // Why: a pack, extents or compacted class trims by its own path (`Packs::trim`,
    // `trim_arenas`, compaction), none of which keeps an owned stream's checkpoint or its
    // numbering (F1-2, F1-4): an owner there would be told a checkpoint retention then took.
    // Such a stream is refused an owner, saying so; a plain class's is not.
    let d = tempfile::tempdir().unwrap();
    let mut c = community(d.path());
    let class = |f: fn(&mut StreamConfig)| {
        let mut s = StreamConfig {
            retention_ms: Some(60_000),
            ..Default::default()
        };
        f(&mut s);
        s
    };
    // (extents only in a build with agents: Leader0's has none)
    #[cfg(feature = "agents")]
    c.streams
        .insert("ext/*".into(), class(|s| s.extents = true));
    c.streams.insert(
        "kv".into(),
        StreamConfig {
            compacted: true,
            ..Default::default()
        },
    );
    c.streams.insert("plain/*".into(), class(|_| {}));
    let node = LocalNode::start(c).await.unwrap();
    // (a statement, not `cfg!`: the Leader0 export strips gated items, never a macro's body)
    #[allow(unused_mut)]
    let mut refused = vec!["kv"];
    #[cfg(feature = "agents")]
    refused.push("ext/s");
    for s in refused {
        let promise = Control::Promise {
            stream: s.into(),
            epoch: 1,
        };
        let e = node.owned_control(promise).await.unwrap_err().to_string();
        assert!(e.contains("forbidden") && e.contains("owned"), "{s}: {e}");
        let own = Control::Own {
            stream: s.into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
        };
        assert!(node.owned_control(own).await.is_err(), "{s}");
        assert_eq!(node.owned.get(s).unwrap(), crate::owned::Copy::default());
    }
    let promise = Control::Promise {
        stream: "plain/s".into(),
        epoch: 1,
    };
    assert!(node.owned_control(promise).await.is_ok());
}

#[tokio::test]
async fn a_rebuild_that_finds_owner_batches_and_no_copies_is_refused() {
    // Why: from streams.redb 11 the owners' fences are in the streams database. One removed
    // (or lost) and rebuilt from the log would come back with no fence, and take a
    // superseded owner's batch again: the node must stop, saying why, not forget.
    let d = tempfile::tempdir().unwrap();
    let ask = async |node: &Arc<LocalNode>, c: Control| {
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        node.handle(Frame::new(Kind::Control, 1, body), who(&c))
            .await
            .unwrap();
    };
    let log = LogId {
        stream: "session".into(),
        writer: OWNER.into(),
        epoch: 3,
    };
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let stream = || "session".to_string();
    ask(
        &node,
        Control::Promise {
            stream: stream(),
            epoch: 3,
        },
    )
    .await;
    let b = Batch::encode(&log, 0, &[(1, &b"a"[..])]).unwrap();
    let own = Control::Own {
        stream: stream(),
        epoch: 3,
        log: vec![(3, 0)],
        batch: Some(b.to_vec()),
        gone: 0,
        acked: 0,
        ckpt: None,
    };
    ask(&node, own).await;
    node.shutdown().await;
    drop(node);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let rows: Vec<(String, Vec<u8>)> = {
        let db = crate::summary::Db::open(&d.path().join("n/streams.redb"), 1 << 20).unwrap();
        use redb::{ReadableDatabase, ReadableTable};
        let tx = db.redb().begin_read().unwrap();
        let t = tx.open_table(crate::owned::TABLE).unwrap();
        let rows = t.iter().unwrap().map(|r| r.unwrap());
        rows.map(|(k, v)| (k.value().to_string(), v.value().to_vec()))
            .collect()
    };
    assert!(!rows.is_empty());
    std::fs::remove_file(d.path().join("n/streams.redb")).unwrap();
    let e = format!(
        "{:#}",
        LocalNode::start(community(d.path())).await.err().unwrap()
    );
    assert!(e.contains("owned") && e.contains("streams.redb"), "{e}");
    // (a rebuild beside an owned.redb, the fences of a node before streams.redb 11: refused
    // too, naming it, and kept; this release carries none)
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = std::fs::remove_file(d.path().join("n/streams.redb"));
    let old = redb::Database::create(d.path().join("n/owned.redb")).unwrap();
    let tx = old.begin_write().unwrap();
    {
        let mut t = tx.open_table(crate::owned::TABLE).unwrap();
        for (k, v) in &rows {
            t.insert(k.as_str(), v.as_slice()).unwrap();
        }
    }
    tx.commit().unwrap();
    drop(old);
    let e = format!(
        "{:#}",
        LocalNode::start(community(d.path())).await.err().unwrap()
    );
    assert!(
        e.contains("owned.redb") && e.contains("release before this one"),
        "{e}"
    );
    assert!(d.path().join("n/owned.redb").exists());
}

#[tokio::test]
async fn a_node_on_its_own_serves_an_owner() {
    // Why: owned streams are in both editions (the design notes, decision 4), so
    // one node is a majority of 1: it promises, takes an owner's log and its batches,
    // fences a superseded owner, keeps the fence across a restart, and takes no plain
    // append to an owner log (only `Control::Own` writes one).
    let d = tempfile::tempdir().unwrap();
    let ask = async |node: &Arc<LocalNode>, c: Control| {
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        let f = node.handle(Frame::new(Kind::Control, 1, body), who(&c));
        match serde_json::from_slice(&f.await.unwrap().body).unwrap() {
            ControlResp::Copy {
                fence,
                log,
                held,
                refused,
                ..
            } => (fence, log, held, refused),
            r => panic!("{r:?}"),
        }
    };
    let s = || "session".to_string();
    let owner = |epoch| LogId {
        stream: s(),
        writer: OWNER.into(),
        epoch,
    };
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let promise = |epoch| Control::Promise { stream: s(), epoch };
    assert_eq!(ask(&node, promise(3)).await, (3, vec![], 0, None));
    let b = Batch::encode(&owner(3), 0, &[(1, &b"a"[..]), (2, b"b")]).unwrap();
    let own = |epoch, batch: Option<&Bytes>| Control::Own {
        stream: s(),
        epoch,
        log: vec![(epoch, 0)],
        batch: batch.map(|b| b.to_vec()),
        gone: 0,
        acked: 0,
        ckpt: None,
    };
    assert_eq!(
        ask(&node, own(3, Some(&b))).await,
        (3, vec![(3, 0)], 2, None)
    );
    assert_eq!(node.append(1, b.clone()).await.status, AckStatus::Rejected);
    // the next batch of the run, past its first number (the run's end bounds it, not its
    // start: a mutant of `own_batch`'s run end the diff's mutants found missed)
    let next = Batch::encode(&owner(3), 2, &[(3, &b"c"[..])]).unwrap();
    assert_eq!(
        ask(&node, own(3, Some(&next))).await,
        (3, vec![(3, 0)], 3, None)
    );
    // what is not a batch of the log at its numbers, or other bytes where it holds one
    let other = Batch::encode(&owner(3), 0, &[(1, &b"x"[..])]).unwrap();
    let foreign = Batch::encode(&owner(2), 2, &[(1, &b"y"[..])]).unwrap();
    for bad in [Bytes::from_static(b"not a batch"), foreign, other] {
        let r = ask(&node, own(3, Some(&bad))).await;
        assert_eq!(r, (3, vec![(3, 0)], 3, Some(Refused::Malformed)));
    }
    assert!(node.owned_control(Control::Status).await.is_err());
    assert_eq!(ask(&node, promise(5)).await.3, None);
    let late = Batch::encode(&owner(3), 2, &[(3, &b"c"[..])]).unwrap();
    assert_eq!(
        ask(&node, own(3, Some(&late))).await.3,
        Some(Refused::Fenced(5))
    );
    node.shutdown().await;
    drop(node);
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let owned = Control::Owned { stream: s() };
    assert_eq!(ask(&node, owned).await, (5, vec![(3, 0)], 3, None));
    assert_eq!(ask(&node, promise(4)).await.3, Some(Refused::Fenced(5)));
    // a delete of a stream an owner took over and wrote nothing to deletes it for that
    // owner: the floor is above the epoch it promised (a node's own fence counts, as in a
    // cluster: owned::Copy, rule delete_refuses; a mutant that dropped it was missed)
    let other = || "other".to_string();
    ask(
        &node,
        Control::Promise {
            stream: other(),
            epoch: 7,
        },
    )
    .await;
    assert!(node.delete_stream(&other()).await.unwrap() > 7);
    let own7 = Control::Own {
        stream: other(),
        epoch: 7,
        log: vec![(7, 0)],
        batch: None,
        gone: 0,
        acked: 0,
        ckpt: None,
    };
    assert!(matches!(
        ask(&node, own7).await.3,
        Some(Refused::Deleted(_))
    ));
}

// An owned stream's reads, as the tests below drive them.
fn session() -> String {
    "session".into()
}
fn owner(epoch: u64) -> LogId {
    LogId {
        stream: session(),
        writer: OWNER.into(),
        epoch,
    }
}
/// A batch of one event of `size` bytes, at `seq` of owner log `epoch`.
fn obatch(epoch: u64, seq: u64, size: usize) -> Bytes {
    Batch::encode(
        &owner(epoch),
        seq,
        &[(seq + 1, &vec![epoch as u8; size][..])],
    )
    .unwrap()
}
fn own(epoch: u64, log: &[(u64, u64)], b: Option<&Bytes>, acked: u64) -> Control {
    Control::Own {
        stream: session(),
        epoch,
        log: log.to_vec(),
        batch: b.map(|b| b.to_vec()),
        gone: 0,
        acked,
        ckpt: None,
    }
}
async fn ask_as(node: &Arc<LocalNode>, c: &Control, ident: Ident) -> Result<Frame> {
    let body = Bytes::from(serde_json::to_vec(c).unwrap());
    node.handle(Frame::new(Kind::Control, 1, body), ident).await
}
async fn ask(node: &Arc<LocalNode>, c: Control) -> Frame {
    ask_as(node, &c, who(&c)).await.unwrap()
}
/// Who asks `c`: an owner's `Promise` and `Own` come from a peer, the node that runs the owner
/// (`owner`; a client's are refused, `OWNER_MOVED`), anything else from a client.
fn who(c: &Control) -> Ident {
    match c {
        Control::Promise { .. } | Control::Own { .. } => Ident::Peer(9, 0),
        _ => Ident::Client,
    }
}
/// (epoch, seq) of each batch of a frame of batches.
fn ids(mut b: Bytes) -> Vec<(u64, u64)> {
    let mut out = vec![];
    while !b.is_empty() {
        let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
        let x = Batch::parse(b.slice(4..4 + n)).unwrap();
        out.push((x.id.log.epoch, x.id.first_seq));
        b = b.slice(4 + n..);
    }
    out
}
/// What one cursor read from `cursor` reads, at most about `max` bytes.
async fn read_from(node: &Arc<LocalNode>, cursor: WireCursor, max: u32) -> Vec<(u64, u64)> {
    let c = Control::ReadCursor {
        stream: session(),
        cursor,
        max_bytes: max,
        times: false,
    };
    ids(ask(node, c).await.body)
}
/// A feed of the stream from `cursor` (empty: its start).
async fn feed(node: &Arc<LocalNode>, cursor: WireCursor) -> mpsc::Receiver<Frame> {
    let (tx, mut rx) = mpsc::channel(64);
    let sub = Subscribe {
        stream: session(),
        cursor,
    };
    let f = Frame::new(
        Kind::Subscribe,
        7,
        Bytes::from(serde_json::to_vec(&sub).unwrap()),
    );
    tokio::spawn(node.clone().push_loop(f, Ident::Client, tx));
    assert!(rx.recv().await.unwrap().body.is_empty(), "the feed's start");
    rx
}
/// The (epoch, seq) of the next `n` batches a feed pushes, each within a few seconds.
async fn pushed(rx: &mut mpsc::Receiver<Frame>, n: usize) -> Vec<(u64, u64)> {
    let mut out = vec![];
    for _ in 0..n {
        let f = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
        let f = f
            .unwrap_or_else(|_| panic!("pushed {out:?}, then nothing"))
            .unwrap();
        let x = Batch::parse(f.body).unwrap();
        out.push((x.id.log.epoch, x.id.first_seq));
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_sends_a_backlog_the_owner_says_is_acknowledged_at_once() {
    // Why: after a restart or a takeover the mark jumps, and more than one read's worth
    // becomes readable with no batch landing: a feed that read a part of it and then
    // waited for the next wake-up stalled with the rest (an earlier change's review, finding 1).
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let mut rx = feed(&node, vec![]).await;
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 1,
        },
    )
    .await;
    for seq in 0..10 {
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 200_000)), 0)).await;
    }
    ask(&node, own(1, &[(1, 0)], None, 10)).await;
    let want: Vec<_> = (0..10).map(|s| (1, s)).collect();
    assert_eq!(pushed(&mut rx, 10).await, want);
    // (and counted as read, as a writer's batches are, under the streams no config names:
    // `/metrics`)
    let read = node.per_stream.lock()["*"].read_bytes;
    assert!(read >= 10 * 200_000, "{read}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_reads_on_past_a_superseded_batch_larger_than_its_read() {
    // Why: a superseded owner's batch past its run's end is never read, so it must not
    // take a read's room: a cursor read, or a feed, whose room it filled read nothing for
    // good (an earlier change's review, finding 2).
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 1,
        },
    )
    .await;
    for seq in 0..2 {
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq)).await;
    }
    ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 2, 50_000)), 2)).await;
    let two = [(1, 0), (2, 2)];
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 2,
        },
    )
    .await;
    ask(&node, own(2, &two, Some(&obatch(2, 2, 10)), 2)).await;
    ask(&node, own(2, &two, None, 3)).await;
    let past = vec![(OWNER.to_string(), 1, 2)];
    assert_eq!(read_from(&node, past.clone(), 10_000).await, [(2, 2)]);
    assert_eq!(
        read_from(&node, vec![], 10_000).await,
        [(1, 0), (1, 1), (2, 2)]
    );
    let mut rx = feed(&node, past).await;
    assert_eq!(pushed(&mut rx, 1).await, [(2, 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_fenced_at_an_owner_s_epoch_deletes_nothing_once_a_newer_owner_is_promised() {
    // Why: a Durable Streams gateway deletes an expired stream as the owner it took over
    // as. Another gateway that took the stream over since, and was acknowledged a write,
    // must keep it: the delete is refused past a newer owner, and deletes nothing
    // (`Control::DeleteOwned`; the review of an earlier change).
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let promise = |epoch| Control::Promise {
        stream: session(),
        epoch,
    };
    let delete = |epoch| Control::DeleteOwned {
        stream: session(),
        epoch,
    };
    ask(&node, promise(1)).await;
    ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 0, 10)), 1)).await;
    ask(&node, promise(2)).await;
    ask(&node, own(2, &[(1, 0), (2, 1)], Some(&obatch(2, 1, 10)), 2)).await;
    let e = ask_as(&node, &delete(1), Ident::Client).await.unwrap_err();
    assert!(format!("{e:#}").contains("fenced"), "{e:#}");
    assert_eq!(node.store.floor(&session()), 0);
    assert_eq!(read_from(&node, vec![], 1 << 20).await, [(1, 0), (2, 1)]);
    let f = ask(&node, delete(2)).await;
    let r: ControlResp = serde_json::from_slice(&f.body).unwrap();
    assert!(r.deleted().unwrap() > 2, "{r:?}");
    assert_eq!(read_from(&node, vec![], 1 << 20).await, []);
    assert_eq!(fenced(None, &[9]).ok(), Some(()));
    assert!(fenced(Some(9), &[9, 3]).is_ok() && fenced(Some(8), &[9]).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_takeover_hides_nothing_acknowledged_and_a_restart_keeps_the_mark() {
    // Why: an owner taking over says nothing is acknowledged of its log until a majority
    // holds it, and may never get there; a node that took its log and forgot the old mark
    // hid the whole stream, for good if the takeover failed, and a restart did the same to
    // a stream whose owner had gone (an earlier change's review, finding 5). The mark carries over to a
    // log that holds what it covered (every later owner holds an acknowledged entry at its
    // number), and is on disk; it does not carry over to a new stream of the name after a
    // delete.
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 1,
        },
    )
    .await;
    for seq in 0..3 {
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq)).await;
    }
    ask(&node, own(1, &[(1, 0)], None, 3)).await;
    let all = [(1, 0), (1, 1), (1, 2)];
    assert_eq!(read_from(&node, vec![], 1 << 20).await, all);
    // owner 2 takes over at 3, and says nothing yet
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 2,
        },
    )
    .await;
    ask(&node, own(2, &[(1, 0), (2, 3)], None, 0)).await;
    assert_eq!(read_from(&node, vec![], 1 << 20).await, all);
    node.shutdown().await;
    drop(node);
    let node = LocalNode::start(community(d.path())).await.unwrap();
    assert_eq!(
        read_from(&node, vec![], 1 << 20).await,
        all,
        "after a restart"
    );
    // a delete, and a new stream of the name: none of the old mark
    let floor = node.delete_stream(&session()).await.unwrap();
    let e = floor + 1;
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: e,
        },
    )
    .await;
    ask(&node, own(e, &[(e, 0)], Some(&obatch(e, 0, 10)), 0)).await;
    assert_eq!(read_from(&node, vec![], 1 << 20).await, []);
    ask(&node, own(e, &[(e, 0)], None, 1)).await;
    assert_eq!(read_from(&node, vec![], 1 << 20).await, [(e, 0)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_fetches_what_readers_do_not_read_yet() {
    // Why: a peer fetches a batch to yield to a majority, to restore and to scrub: what
    // readers do not read yet is no less its to copy (an earlier change's review, finding 6). Reading an
    // owner log by its sequence (`FetchLog`) is an owner's or a peer's, never a reader's
    // (finding 3).
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 1,
        },
    )
    .await;
    ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 0, 10)), 0)).await;
    let fetch = Control::Fetch {
        ids: vec![BatchId {
            log: owner(1),
            first_seq: 0,
        }],
    };
    assert_eq!(ids(ask(&node, fetch.clone()).await.body), []);
    let peer = ask_as(&node, &fetch, Ident::Peer(1, 0)).await.unwrap();
    assert_eq!(ids(peer.body), [(1, 0)]);
    // once the owner says it is acknowledged, a reader fetches it
    ask(&node, own(1, &[(1, 0)], None, 1)).await;
    assert_eq!(ids(ask(&node, fetch.clone()).await.body), [(1, 0)]);
    let by_seq = Control::FetchLog {
        log: owner(1),
        from_seq: 0,
        max_bytes: 1 << 20,
        times: false,
        end: None,
    };
    assert!(matches!(need(&by_seq), Need::Write("session")));
    let plain = Control::FetchLog {
        log: LogId {
            writer: "w".into(),
            ..owner(1)
        },
        from_seq: 0,
        max_bytes: 1 << 20,
        times: false,
        end: None,
    };
    assert!(matches!(need(&plain), Need::Read("session")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_after_a_restart_sends_what_the_owner_last_told() {
    // Why: a node restarted with its owner gone has the mark on disk, and a read reads by
    // it; a feed that knew only the marks told since the start sent nothing of the stream,
    // for good (an earlier change's second review, finding 1).
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 1,
        },
    )
    .await;
    for seq in 0..3 {
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq)).await;
    }
    ask(&node, own(1, &[(1, 0)], None, 3)).await;
    node.shutdown().await;
    drop(node);
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let mut rx = feed(&node, vec![]).await;
    assert_eq!(pushed(&mut rx, 3).await, [(1, 0), (1, 1), (1, 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_feed_joined_past_the_mark_sends_what_the_mark_then_frees() {
    // Why: a feed joins each log where it ends now, and an owner log holds batches past its
    // mark; a feed that joined past them never sent them once the mark freed them (an earlier change's
    // second review, finding 2). It joins an owner log no further than its mark.
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 1,
        },
    )
    .await;
    for seq in 0..3 {
        ask(
            &node,
            own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq.min(2)),
        )
        .await;
    }
    // (the mark at 2: batch 2 held past it; a live feed from now, `many_feed`)
    let (tx, mut rx) = mpsc::channel(64);
    let (_changes, changes_rx) = mpsc::channel(16);
    let add = SubscribeMany {
        add: vec![session()],
        remove: vec![],
    };
    let f = Frame::new(
        Kind::SubscribeMany,
        7,
        serde_json::to_vec(&add).unwrap().into(),
    );
    tokio::spawn(
        node.clone()
            .many_feed(f, Ident::Client, tx.into(), changes_rx),
    );
    assert_eq!(
        rx.recv().await.unwrap().kind,
        Kind::ControlResp,
        "the add's answer"
    );
    ask(&node, own(1, &[(1, 0)], None, 3)).await;
    ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 3, 10)), 3)).await;
    ask(&node, own(1, &[(1, 0)], None, 4)).await;
    assert_eq!(pushed(&mut rx, 2).await, [(1, 2), (1, 3)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_by_time_reads_on_past_a_superseded_event() {
    // Why: a read by time takes the first `limit` events; one superseded or not yet
    // acknowledged that took the room hid every event past it from every page (an earlier change's
    // second review, finding 3). What readers do not read takes no room.
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 1,
        },
    )
    .await;
    for seq in 0..3 {
        ask(
            &node,
            own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq.min(2)),
        )
        .await;
    }
    let two = [(1, 0), (2, 2)];
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 2,
        },
    )
    .await;
    ask(&node, own(2, &two, Some(&obatch(2, 2, 10)), 2)).await;
    ask(&node, own(2, &two, None, 3)).await;
    // (owner 1's seq 2 and owner 2's are both at time 3)
    let read = Control::Read {
        stream: session(),
        from_time_us: 3,
        limit: 1,
    };
    match serde_json::from_slice(&ask(&node, read).await.body).unwrap() {
        ControlResp::Read { events, .. } => {
            let got: Vec<_> = events.iter().map(|e| (e.epoch, e.seq)).collect();
            assert_eq!(got, [(2, 2)]);
        }
        r => panic!("{r:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_by_the_log_waits_at_a_gap_in_an_owner_log() {
    // Why: a node behind holds an owner log's batch past a gap (the append that found it
    // behind sent it, `own_batch`); a feed that sent it before what lies in the gap would
    // give its reader the log out of order, or skip numbers for good. Only what retention
    // took is passed over; any other gap waits.
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let mut rx = feed(&node, vec![]).await;
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 1,
        },
    )
    .await;
    for seq in [0, 2] {
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), 0)).await;
    }
    ask(&node, own(1, &[(1, 0)], None, 3)).await;
    assert_eq!(pushed(&mut rx, 1).await, [(1, 0)]);
    let early = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await;
    assert!(early.is_err(), "seq 2 sent past the gap at 1");
    ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 1, 10)), 3)).await;
    assert_eq!(pushed(&mut rx, 2).await, [(1, 1), (1, 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_by_the_log_reads_an_owner_log_past_what_retention_took() {
    // Why: retention takes an owned stream's oldest batches (F1-2); a feed that waited
    // for the first of them at the gap sent nothing of the log again (an earlier change's review,
    // finding 7).
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    ask(
        &node,
        Control::Promise {
            stream: session(),
            epoch: 1,
        },
    )
    .await;
    for seq in 0..4 {
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 1000)), seq)).await;
    }
    ask(&node, own(1, &[(1, 0)], None, 4)).await;
    let one = obatch(1, 0, 1000).len() as u64;
    assert_eq!(
        node.store.trim_stream(&session(), Some(2 * one), None, 0),
        2
    );
    let mut rx = feed(&node, vec![]).await;
    assert_eq!(pushed(&mut rx, 2).await, [(1, 2), (1, 3)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readers_read_an_owned_stream_only_as_far_as_its_owner_said() {
    // Why: a reader of a node must read only what a majority holds and every later owner
    // keeps (F1-1, the model's `ReadsOnlyLog` with `reads_committed`): never a superseded
    // owner's batch past where a newer owner's run starts, nor one a majority may not hold
    // yet. Each read path (a cursor read, a feed from a cursor and one by the log, a read
    // by time, a fetch of a batch, of an event) reads an owner log only as far as its
    // owner last said was acknowledged, on its runs, and a restart keeps what it last told.
    let d = tempfile::tempdir().unwrap();
    let s = || "session".to_string();
    let owner = |epoch| LogId {
        stream: s(),
        writer: OWNER.into(),
        epoch,
    };
    let ask = async |node: &Arc<LocalNode>, c: Control| {
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        let f = node.handle(Frame::new(Kind::Control, 1, body), who(&c));
        f.await.unwrap()
    };
    let own = |epoch, log: &[(u64, u64)], b: Option<&Bytes>, acked| Control::Own {
        stream: s(),
        epoch,
        log: log.to_vec(),
        batch: b.map(|b| b.to_vec()),
        gone: 0,
        acked,
        ckpt: None,
    };
    let batch =
        |epoch, seq| Batch::encode(&owner(epoch), seq, &[(seq + 1, &[epoch as u8][..])]).unwrap();
    // what a cursor read from the start reads, as (epoch, seq)
    let read = async |node: &Arc<LocalNode>| {
        let c = Control::ReadCursor {
            stream: s(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let (mut b, mut out) = (ask(node, c).await.body, vec![]);
        while !b.is_empty() {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let x = Batch::parse(b.slice(4..4 + n)).unwrap();
            out.push((x.id.log.epoch, x.id.first_seq));
            b = b.slice(4 + n..);
        }
        out
    };
    let pushed = |f: Frame| {
        let x = Batch::parse(f.body).unwrap();
        (x.id.log.epoch, x.id.first_seq)
    };
    let node = LocalNode::start(community(d.path())).await.unwrap();
    // a feed of the stream from a cursor
    let mut feeds = vec![];
    {
        let (tx, mut rx) = mpsc::channel(16);
        let sub = Subscribe {
            stream: s(),
            cursor: vec![],
        };
        let body = Bytes::from(serde_json::to_vec(&sub).unwrap());
        let f = Frame::new(Kind::Subscribe, 7, body);
        tokio::spawn(node.clone().push_loop(f, Ident::Client, tx));
        assert!(rx.recv().await.unwrap().body.is_empty(), "the feed's start");
        feeds.push(rx);
    }
    let one = [(1, 0)];
    ask(
        &node,
        Control::Promise {
            stream: s(),
            epoch: 1,
        },
    )
    .await;
    ask(&node, own(1, &one, Some(&batch(1, 0)), 0)).await;
    assert_eq!(read(&node).await, []);
    ask(&node, own(1, &one, Some(&batch(1, 1)), 1)).await;
    assert_eq!(read(&node).await, [(1, 0)]);
    // (a request with no batch tells it too)
    ask(&node, own(1, &one, None, 2)).await;
    assert_eq!(read(&node).await, [(1, 0), (1, 1)]);
    for rx in &mut feeds {
        assert_eq!(pushed(rx.recv().await.unwrap()), (1, 0));
        assert_eq!(pushed(rx.recv().await.unwrap()), (1, 1));
    }
    // owner 1 writes seq 2, which a majority never takes: owner 2 takes over at 2
    ask(&node, own(1, &one, Some(&batch(1, 2)), 2)).await;
    let two = [(1, 0), (2, 2)];
    ask(
        &node,
        Control::Promise {
            stream: s(),
            epoch: 2,
        },
    )
    .await;
    ask(&node, own(2, &two, Some(&batch(2, 2)), 2)).await;
    assert_eq!(read(&node).await, [(1, 0), (1, 1)]);
    ask(&node, own(2, &two, None, 3)).await;
    assert_eq!(read(&node).await, [(1, 0), (1, 1), (2, 2)]);
    for rx in &mut feeds {
        assert_eq!(
            pushed(rx.recv().await.unwrap()),
            (2, 2),
            "owner 2's, not owner 1's"
        );
    }
    let by_time = Control::Read {
        stream: s(),
        from_time_us: 0,
        limit: 10,
    };
    let events = match serde_json::from_slice(&ask(&node, by_time.clone()).await.body).unwrap() {
        ControlResp::Read { events, coverage } => {
            let c: Vec<_> = coverage.iter().map(|f| (f.log.epoch, f.high)).collect();
            assert!(c.iter().all(|&(e, h)| h <= 2 || e == 2), "{c:?}");
            events.iter().map(|e| (e.epoch, e.seq)).collect::<Vec<_>>()
        }
        r => panic!("{r:?}"),
    };
    assert_eq!(events, [(1, 0), (1, 1), (2, 2)]);
    let loser = BatchId {
        log: owner(1),
        first_seq: 2,
    };
    let fetch = Control::Fetch {
        ids: vec![loser.clone()],
    };
    assert!(ask(&node, fetch).await.body.is_empty(), "owner 1's seq 2");
    #[cfg(feature = "agents")]
    {
        let event = Control::ReadEvent {
            log: owner(1),
            seq: 2,
        };
        let body = Bytes::from(serde_json::to_vec(&event).unwrap());
        let f = node
            .handle(Frame::new(Kind::Control, 1, body), Ident::Client)
            .await;
        assert!(f.is_err(), "owner 1's seq 2");
    }
    // a restart keeps what the owner last told (a tell's mark is on disk)
    drop(feeds);
    node.shutdown().await;
    drop(node);
    let node = LocalNode::start(community(d.path())).await.unwrap();
    assert_eq!(read(&node).await, [(1, 0), (1, 1), (2, 2)]);
}

#[tokio::test]
async fn an_owned_stream_numbers_on_past_what_retention_took() {
    // Why: retention takes an owned stream's oldest batches like any stream's (F1-2), but
    // a node that then counted its log held from 0 would hand a takeover a copy of length
    // 0, and the next owner would number from 0 again: every acknowledged number reused.
    // What retention took is held, as far as it took each run's log.
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let ask = async |c: Control| {
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        let f = node.handle(Frame::new(Kind::Control, 1, body), who(&c));
        match serde_json::from_slice(&f.await.unwrap().body).unwrap() {
            ControlResp::Copy { held, refused, .. } => (held, refused),
            r => panic!("{r:?}"),
        }
    };
    let s = || "session".to_string();
    let owner = |epoch| LogId {
        stream: s(),
        writer: OWNER.into(),
        epoch,
    };
    let own = |epoch, log: Vec<(u64, u64)>, b: &Bytes| Control::Own {
        stream: s(),
        epoch,
        log,
        batch: Some(b.to_vec()),
        acked: 0,
        gone: 0,
        ckpt: None,
    };
    ask(Control::Promise {
        stream: s(),
        epoch: 1,
    })
    .await;
    for seq in 0..3 {
        let b = Batch::encode(&owner(1), seq, &[(seq + 1, &b"a"[..])]).unwrap();
        assert_eq!(ask(own(1, vec![(1, 0)], &b)).await, (seq + 1, None));
    }
    // owner 2 takes over at 3 and writes 3 and 4
    ask(Control::Promise {
        stream: s(),
        epoch: 2,
    })
    .await;
    for seq in 3..5 {
        let b = Batch::encode(&owner(2), seq, &[(seq + 1, &b"b"[..])]).unwrap();
        assert_eq!(ask(own(2, vec![(1, 0), (2, 3)], &b)).await, (seq + 1, None));
    }
    let gone = node.store.trim_stream(&s(), None, Some(0), u64::MAX / 2);
    assert_eq!(gone, 5);
    node.held.lock().clear();
    assert_eq!(ask(Control::Owned { stream: s() }).await, (5, None));
    // and numbers on from there
    let b = Batch::encode(&owner(2), 5, &[(6, &b"c"[..])]).unwrap();
    assert_eq!(ask(own(2, vec![(1, 0), (2, 3)], &b)).await, (6, None));
}

#[tokio::test]
async fn a_node_counts_a_new_log_held_afresh_not_from_where_it_held_the_last() {
    // Why: a node remembers how far it held its log to count on from there (`held_copy`),
    // and a new owner's log cuts the old run short of that; counted on from the old place,
    // the node said it held batches the new log does not (a loser's), and an owner would
    // take its numbers as acknowledged (a mutant of the diff that only the cluster's tests
    // caught).
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let s = || "session".to_string();
    let ask = async |c: Control| {
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        let f = node.handle(Frame::new(Kind::Control, 1, body), who(&c));
        match serde_json::from_slice(&f.await.unwrap().body).unwrap() {
            ControlResp::Copy { held, refused, .. } => (held, refused),
            r => panic!("{r:?}"),
        }
    };
    let owner = LogId {
        stream: s(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let own = |epoch, log: Vec<(u64, u64)>, batch: Option<Vec<u8>>| Control::Own {
        stream: s(),
        epoch,
        log,
        batch,
        acked: 0,
        gone: 0,
        ckpt: None,
    };
    ask(Control::Promise {
        stream: s(),
        epoch: 1,
    })
    .await;
    for seq in 0..3 {
        let b = Batch::encode(&owner, seq, &[(seq + 1, &b"a"[..])]).unwrap();
        assert_eq!(
            ask(own(1, vec![(1, 0)], Some(b.to_vec()))).await,
            (seq + 1, None)
        );
    }
    // owner 2 took over from a copy that held seq 0 alone: owner 1's 1 and 2 are losers
    ask(Control::Promise {
        stream: s(),
        epoch: 2,
    })
    .await;
    assert_eq!(ask(own(2, vec![(1, 0), (2, 1)], None)).await, (1, None));
}

/// The node, an `ask` of a control that answers a copy, and owner 1's batch at `seq`.
async fn owned_node(
    d: &std::path::Path,
) -> (
    Arc<LocalNode>,
    impl Fn(u64) -> Bytes,
    impl Fn(Option<&Bytes>, u64) -> Control,
) {
    let node = LocalNode::start(community(d)).await.unwrap();
    let owner = LogId {
        stream: "session".into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let batch = move |seq| Batch::encode(&owner, seq, &[(seq + 1, &b"a"[..])]).unwrap();
    let own = |b: Option<&Bytes>, gone| Control::Own {
        stream: "session".into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: b.map(|b| b.to_vec()),
        // (an owner says gone only what it knows acknowledged, or inherited)
        acked: gone,
        gone,
        ckpt: None,
    };
    (node, batch, own)
}

async fn ask_copy(node: &Arc<LocalNode>, c: Control) -> (u64, Option<Refused>) {
    let body = Bytes::from(serde_json::to_vec(&c).unwrap());
    let f = node.handle(Frame::new(Kind::Control, 1, body), who(&c));
    match serde_json::from_slice(&f.await.unwrap().body).unwrap() {
        ControlResp::Copy { held, refused, .. } => (held, refused),
        r => panic!("{r:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_node_answers_it_holds_survives_a_crash_during_a_catch_up() {
    // Why: a takeover's promise answered while a catch-up's gap was seen and not yet on disk
    // counted the gap as held; a crash then forgot it, and the next takeover ranked this
    // copy of the newest owner's log, holding less, above older ones (the review of an earlier change,
    // the model's `MC_owned_retention_gone_unpersisted`). Whatever the node answered it
    // holds, it still holds after a crash, here one while its checkpoints are held up.
    let d = tempfile::tempdir().unwrap();
    let hold = Arc::new(std::sync::Mutex::new(()));
    let mut c = community(d.path());
    c.hold_checkpoint = Some(hold.clone());
    let node = LocalNode::start(c).await.unwrap();
    let owner = LogId {
        stream: "session".into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let batch = |seq| Batch::encode(&owner, seq, &[(seq + 1, &b"a"[..])]).unwrap();
    let own = |b: Option<&Bytes>, gone| Control::Own {
        stream: "session".into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: b.map(|b| b.to_vec()),
        acked: gone,
        gone,
        ckpt: None,
    };
    let owned = || Control::Owned {
        stream: "session".into(),
    };
    let promise = Control::Promise {
        stream: "session".into(),
        epoch: 1,
    };
    ask_copy(&node, promise).await;
    ask_copy(&node, own(Some(&batch(0)), 0)).await;
    ask_copy(&node, own(Some(&batch(3)), 0)).await;
    // (held on a thread of its own until the end: the node's checkpoints wait for it)
    let (locked, release) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
    std::thread::spawn(move || {
        let _held = hold.lock().unwrap();
        locked.0.send(()).unwrap();
        let _ = release.1.recv();
    });
    locked.1.recv().unwrap();
    let catch_up = {
        let (node, c) = (node.clone(), own(None, 3));
        tokio::spawn(async move { ask_copy(&node, c).await })
    };
    // (until the node answers it holds the gap: the catch-up's copy is written and synced
    // on a blocking thread first, which a loaded disk took past the 300 ms this waited, and
    // the node rightly answered 1, CI on an earlier change)
    let until = crate::clock::now() + Duration::from_secs(60);
    let mut seen = ask_copy(&node, owned()).await.0;
    while seen < 4 && crate::clock::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
        seen = ask_copy(&node, owned()).await.0;
    }
    // the crash: the node dropped, its checkpoints still held up
    catch_up.abort();
    drop(node);
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let after = ask_copy(&node, owned()).await.0;
    release.0.send(()).unwrap();
    assert!(
        after >= seen,
        "answered {seen} held, {after} after the crash"
    );
    assert_eq!(seen, 4, "the catch-up's gap, and the batch past it");
}

#[tokio::test]
async fn a_node_behind_holds_what_the_source_s_retention_took_as_gone() {
    // Why: a node down while the others' retention took what it lacks can be brought up
    // from no node (the model's `CatchUp`), and a takeover that needs it never finishes.
    // The owner says where retention left the log at its source (`gone`): what the node
    // lacks below is gone here too, held as retention's, and it takes the next batch.
    let d = tempfile::tempdir().unwrap();
    let (node, batch, own) = owned_node(d.path()).await;
    let promise = Control::Promise {
        stream: "session".into(),
        epoch: 1,
    };
    ask_copy(&node, promise).await;
    assert_eq!(ask_copy(&node, own(Some(&batch(0)), 0)).await, (1, None));
    // 1 and 2 went at the source; the node holds 3, which an append sent it past its gap
    assert_eq!(ask_copy(&node, own(Some(&batch(3)), 0)).await, (1, None));
    assert_eq!(ask_copy(&node, own(None, 3)).await, (4, None));
    assert_eq!(ask_copy(&node, own(Some(&batch(4)), 0)).await, (5, None));
    // and counted so again from the store, not from what the node remembered
    node.held.lock().clear();
    assert_eq!(
        ask_copy(
            &node,
            Control::Owned {
                stream: "session".into()
            }
        )
        .await,
        (5, None)
    );
    // and a reader of the node reads past the gap (the store holds it as retention's)
    let read = |node: &Arc<LocalNode>| {
        let (bs, _) = (node.store)
            .read_cursor("session", &Cursor::new(), 1 << 20)
            .unwrap();
        (bs.into_iter())
            .map(|b| Batch::parse(b).unwrap().id.first_seq)
            .collect::<Vec<_>>()
    };
    assert_eq!(read(&node), [0, 3, 4]);
    // what the node then took as gone is on disk before it answered, and read again after
    // a restart with no checkpoint of its own since (CI's case of `model_owner`, the model's
    // `MC_owned_retention_gone_forgotten`: forgotten, the node's copy of the newest owner's
    // log held less than the older ones, and a takeover that ranked it first numbered below
    // what was acknowledged): a crash, the node dropped with no shutdown and no checkpoint
    // (`MC_owned_retention_gone_unpersisted`: nothing it answered with is lost to one)
    drop(node);
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let owned = Control::Owned {
        stream: "session".into(),
    };
    assert_eq!(ask_copy(&node, owned).await, (5, None));
    // and after it, from the copy's record
    assert_eq!(read(&node), [0, 3, 4]);
}

#[tokio::test]
async fn a_gone_past_what_the_owner_inherited_or_knows_acknowledged_is_refused() {
    // Why (review of F1-2): a node takes what it lacks below `gone` as gone on the owner's
    // word, and an owner may say gone only what it inherited at its takeover (below its
    // own run) or knows acknowledged. Past that, a buggy or dishonest owner's `gone` (up
    // to u64::MAX) made the node say it held numbers no node had, refuse every later
    // batch below it, and hand the next takeover that length for good; or skip committed
    // batches it lacked, which repair then never fetched.
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let s = || "session".to_string();
    let own = |log: Vec<(u64, u64)>, acked, gone| Control::Own {
        stream: s(),
        epoch: 2,
        log,
        batch: None,
        acked,
        gone,
        ckpt: None,
    };
    let promise = Control::Promise {
        stream: s(),
        epoch: 2,
    };
    ask_copy(&node, promise).await;
    let log = vec![(1, 0), (2, 3)];
    let malformed = Some(Refused::Malformed);
    assert_eq!(
        ask_copy(&node, own(log.clone(), 0, u64::MAX)).await,
        (0, malformed)
    );
    assert_eq!(
        ask_copy(&node, own(log.clone(), 4, 5)).await,
        (0, malformed)
    );
    // and a refused one changes nothing: not even the log the request named is taken
    // (`Copy::go` refuses in the update that would have stored it)
    let promised = crate::owned::Copy {
        fence: 2,
        ..Default::default()
    };
    assert_eq!(node.owned.get(&s()).unwrap(), promised);
    // what the owner inherited (below its run at 3), or knows acknowledged
    assert_eq!(ask_copy(&node, own(log.clone(), 0, 3)).await, (3, None));
    assert_eq!(ask_copy(&node, own(log, 5, 5)).await, (5, None));
}

#[tokio::test]
async fn a_batch_a_node_never_held_below_what_retention_took_is_not_held() {
    // Why (review of F1-2): retention takes batches oldest by when the node took them,
    // not by number, so a node that took 2 past its gap before 0 can lose 2 and keep 0:
    // its log's trim is then 3 with 1 never held. Counted held from the trim, the node
    // said it held 1, and an owner would take it as acknowledged there.
    let d = tempfile::tempdir().unwrap();
    let (node, batch, own) = owned_node(d.path()).await;
    let promise = Control::Promise {
        stream: "session".into(),
        epoch: 1,
    };
    ask_copy(&node, promise).await;
    assert_eq!(ask_copy(&node, own(Some(&batch(2)), 0)).await, (0, None));
    assert_eq!(ask_copy(&node, own(Some(&batch(0)), 0)).await, (1, None));
    let one = batch(0).len() as u64;
    assert_eq!(node.store.trim_stream("session", Some(one), None, 0), 1);
    node.held.lock().clear();
    assert_eq!(
        ask_copy(
            &node,
            Control::Owned {
                stream: "session".into()
            }
        )
        .await,
        (1, None)
    );
}

proptest::proptest! {
    /// Why: a config that does not say how many copies takes one rule in both editions, the
    /// lesser of three and the nodes it names (itself and its peers): a lone node could never
    /// meet three, a cluster of two never five. One that says takes what it says, and the
    /// rest of the file reads as it would.
    #[test]
    fn a_config_without_copies_takes_the_lesser_of_three_and_its_nodes(
        peers in 0usize..=5,
        copies in proptest::option::of(1u8..=5),
    ) {
        let mut v = serde_json::json!({"id": 0, "domain": "a", "data_dir": "/x",
            "token": "t", "listen_tcp": null, "segment_size": 4096,
            "peers": (1..=peers).map(|i| serde_json::json!({"id": i, "domain": "b",
                "addr": format!("tcp://127.0.0.1:{}", 9000 + i)})).collect::<Vec<_>>()});
        if let Some(n) = copies {
            v["target_copies"] = n.into();
        }
        let c = NodeConfig::parse(&serde_json::to_vec(&v).unwrap()).unwrap();
        let want = copies.unwrap_or((peers + 1).min(3) as u8);
        proptest::prop_assert_eq!((c.target_copies, c.segment_size), (want, 4096));
        let damaged = NodeConfig::parse(b"{not json");
        proptest::prop_assert!(damaged.is_err());
    }
}

#[test]
fn a_community_command_line_refuses_more_nodes_and_a_tenant_s_restore() {
    // Why: `init --nodes 3` would write configs a Community node then refuses to serve, and
    // `restore --tenant` gives back one tenant's streams, a tenants' feature (step G).
    for enterprise in [false, true] {
        assert!(edition_command(1, false, enterprise).is_ok());
        let more = edition_command(3, false, enterprise);
        let tenant = edition_command(1, true, enterprise);
        assert_eq!(more.is_ok(), enterprise);
        assert_eq!(tenant.is_ok(), enterprise);
        if !enterprise {
            let said = format!("{:#} {:#}", more.unwrap_err(), tenant.unwrap_err());
            assert!(
                said.contains(
                    "--nodes 3: this binary runs one node; for a cluster run icecore-node (Core)"
                ),
                "{said}"
            );
            assert!(
                said.contains("--tenant needs the Enterprise edition"),
                "{said}"
            );
        }
    }
}

#[test]
fn a_community_build_refuses_each_enterprise_setting_by_name() {
    // Why: Community is one node, one copy and no control plane (the design notes,
    // step G). A config that asks for more would otherwise run without it, and write caching
    // with one copy loses acknowledged batches to a power cut (lostwrites.feature).
    let d = tempfile::tempdir().unwrap();
    let base = community(d.path());
    assert!(edition(&base, false).is_ok());
    // a stream that asks for one copy is the Community's own
    let mut one = community(d.path());
    let s = StreamConfig {
        copies: Some(1),
        ..Default::default()
    };
    one.streams.insert("s".into(), s);
    assert!(edition(&one, false).is_ok());
    let store = |o: &str| Some(serde_json::from_str(o).unwrap());
    type Change = Box<dyn Fn(&mut NodeConfig)>;
    let cases: Vec<(&str, Change)> = vec![
        (
            "peers",
            Box::new(|c| {
                c.peers.push(PeerConfig {
                    id: 1,
                    domain: "b".into(),
                    addr: "tcp://127.0.0.1:1".into(),
                })
            }),
        ),
        ("target_copies", Box::new(|c| c.target_copies = 2)),
        (
            "copies",
            Box::new(|c| {
                let s = StreamConfig {
                    copies: Some(2),
                    ..Default::default()
                };
                c.streams.insert("s".into(), s);
            }),
        ),
        ("control", Box::new(|c| c.control = true)),
        (
            "object_store.destinations",
            Box::new(move |c| {
                c.object_store =
                    store(r#"{"url":"file:///a","destinations":{"t":{"url":"file:///b"}}}"#)
            }),
        ),
        (
            "object_store.takeover_ms",
            Box::new(move |c| c.object_store = store(r#"{"url":"file:///a","takeover_ms":9000}"#)),
        ),
        ("flush_delay_ms", Box::new(|c| c.flush_delay_ms = 5)),
    ];
    for (name, set) in cases {
        let mut c = base.clone();
        set(&mut c);
        let e = edition(&c, false).expect_err(name).to_string();
        assert!(
            e.contains(name)
                && e.contains("this binary runs one node; for a cluster run icecore-node (Core)"),
            "{e}"
        );
        assert!(edition(&c, true).is_ok(), "{name}: a cluster takes it");
    }
    // static scoped tokens are Core's, one node's too (`peer_token` is asked at the start)
    let mut c = base.clone();
    c.tokens.push(TokenConfig {
        token: "t".into(),
        prefixes: vec!["p/".into()],
        read: true,
        write: true,
        append_bytes_per_s: None,
    });
    assert!(edition(&c, false).is_ok());
}

#[test]
fn a_community_build_refuses_a_directory_with_enterprise_state() {
    // Why: a multi-node or multi-tenant directory is never opened in place as a standalone
    // node (the design notes): its Raft state and placement would be ignored.
    for f in ["control", "placement.json"] {
        let d = tempfile::tempdir().unwrap();
        let c = community(d.path());
        std::fs::create_dir_all(c.data_dir.join(f)).unwrap();
        let e = edition(&c, false).unwrap_err().to_string();
        assert!(
            e.contains(f)
                && e.contains("this binary runs one node; for a cluster run icecore-node (Core)"),
            "{e}"
        );
        assert!(edition(&c, true).is_ok());
    }
}

#[tokio::test]
async fn a_community_node_refuses_a_directory_whose_streams_database_holds_a_placement() {
    // Why: since streams.redb 11 a cluster's adopted list is in the streams database, not
    // in placement.json: a Community node opened on it would ignore it as it would the file.
    let d = tempfile::tempdir().unwrap();
    let c = community(d.path());
    std::fs::create_dir_all(&c.data_dir).unwrap();
    let db = crate::summary::Db::open(&c.data_dir.join("streams.redb"), 1 << 20).unwrap();
    db.set_placement(br#"{"format":2}"#).unwrap();
    drop(db);
    // (the Community edition asked for: a workspace build unifies `enterprise` on)
    let opened = LocalNode::open_with(c, Default::default(), false).await;
    let e = format!("{:#}", opened.err().unwrap());
    assert!(
        e.contains("placement")
            && e.contains("this binary runs one node; for a cluster run icecore-node (Core)"),
        "{e}"
    );
}

#[test]
fn a_community_node_answers_a_request_that_needs_the_enterprise_edition_by_saying_so() {
    // Why: a Community node has no peers, no control plane and no tenants. A request for
    // them (an operator's tenant command, a peer's replicate, repair, placement) is told
    // why it is refused, not "no control plane" or a hang (the design notes, step G).
    let log = r#"{"stream":"s","writer":"w","epoch":0}"#;
    let control = |j: String| serde_json::from_str::<Control>(&j).unwrap();
    let refused = [
        r#"{"op":"tenant","command":{"op":"create_tenant","id":"acme"}}"#.to_string(),
        r#"{"op":"tenants"}"#.into(),
        r#"{"op":"repair"}"#.into(),
        r#"{"op":"placement"}"#.into(),
        r#"{"op":"place","version":1,"nodes":[],"scheme":1,"target_copies":1}"#.into(),
        format!(r#"{{"op":"lacks","log":{log},"batches":[]}}"#),
        r#"{"op":"inventory","from":0,"max":1,"incarnation":0}"#.into(),
    ];
    let served = [
        r#"{"op":"status"}"#.to_string(),
        r#"{"op":"scope","token":"k"}"#.into(),
        r#"{"op":"nodes","stream":"s"}"#.into(),
        r#"{"op":"ends","stream":"s"}"#.into(),
        r#"{"op":"fetch","ids":[]}"#.into(),
        format!(r#"{{"op":"fetch_log","log":{log},"from_seq":0,"max_bytes":1}}"#),
    ];
    for c in refused.map(control) {
        let e = edition_serves(Kind::Control, Some(&c), false).unwrap_err();
        let say = if matches!(c, Control::Tenant { .. } | Control::Tenants) {
            "needs the Enterprise edition"
        } else {
            "this binary runs one node; for a cluster run icecore-node (Core)"
        };
        assert!(e.to_string().contains(say), "{c:?}: {e}");
        assert!(edition_serves(Kind::Control, Some(&c), true).is_ok());
    }
    for c in served.map(control) {
        assert!(
            edition_serves(Kind::Control, Some(&c), false).is_ok(),
            "{c:?}"
        );
    }
    for k in [
        Kind::Replicate,
        Kind::ReplicateMany,
        Kind::ReplicateTimed,
        Kind::Raft,
    ] {
        let e = edition_serves(k, None, false).unwrap_err();
        assert!(
            e.to_string()
                .contains("this binary runs one node; for a cluster run icecore-node (Core)"),
            "{k:?}: {e}"
        );
        assert!(edition_serves(k, None, true).is_ok());
    }
    assert!(edition_serves(Kind::Append, None, false).is_ok());
}

#[test]
fn the_default_copies_are_the_editions() {
    // Why: a Community node has no peers, so a default of three copies could never be met.
    let want = if cfg!(feature = "enterprise") { 3 } else { 1 };
    let d = tempfile::tempdir().unwrap();
    assert_eq!(
        NodeConfig::single(0, "a", d.path().into(), "t".into()).target_copies,
        want
    );
    let json = r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#;
    assert_eq!(
        serde_json::from_str::<NodeConfig>(json)
            .unwrap()
            .target_copies,
        want
    );
}

#[cfg(not(feature = "enterprise"))]
#[tokio::test]
async fn a_community_node_refuses_before_it_writes_anything() {
    // Why: a refused start leaves the directory as it found it, so an Enterprise build can
    // still open it, and a mistyped config creates nothing.
    let d = tempfile::tempdir().unwrap();
    let mut c = community(d.path());
    c.target_copies = 3;
    let e = Node::open(c.clone()).await.err().unwrap().to_string();
    assert!(e.contains("this binary runs one node"), "{e}");
    assert!(!c.data_dir.exists());
    std::fs::create_dir_all(c.data_dir.join("control")).unwrap();
    c.target_copies = 1;
    assert!(Node::open(c.clone()).await.is_err());
    let left: Vec<_> = std::fs::read_dir(&c.data_dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name())
        .collect();
    assert_eq!(left, ["control"]);
    std::fs::remove_dir(c.data_dir.join("control")).unwrap();
    Node::open(c).await.unwrap();
}

#[test]
fn every_control_command_and_frame_kind_names_the_edition_it_needs() {
    // Why: a command added without its edition would be served by a Community node that
    // cannot answer it. The descriptor names each, and this table is today's behaviour.
    use Edition::*;
    let log = r#"{"stream":"s","writer":"w","epoch":0}"#;
    let (tenants, repair, placement) = (
        Enterprise("the tenants' control plane"),
        Cluster("repair between nodes"),
        Cluster("the cluster's placement"),
    );
    let table = [
        (r#"{"op":"status"}"#.to_string(), Community),
        (
            r#"{"op":"read","stream":"s","from_time_us":0,"limit":1}"#.into(),
            Community,
        ),
        (
            format!(r#"{{"op":"fetch_log","log":{log},"from_seq":0,"max_bytes":1}}"#),
            Community,
        ),
        (r#"{"op":"fetch","ids":[]}"#.into(), Community),
        (r#"{"op":"repair"}"#.into(), repair),
        (r#"{"op":"scrub"}"#.into(), Community),
        (
            r#"{"op":"read_cursor","stream":"s","cursor":[],"max_bytes":1}"#.into(),
            Community,
        ),
        (r#"{"op":"ends","stream":"s"}"#.into(), Community),
        (
            r#"{"op":"cursor_at","stream":"s","time_ms":0}"#.into(),
            Community,
        ),
        (
            r#"{"op":"commit","group":"g","stream":"s","cursor":[]}"#.into(),
            Community,
        ),
        (
            r#"{"op":"position","group":"g","stream":"s"}"#.into(),
            Community,
        ),
        (r#"{"op":"latest","stream":"s"}"#.into(), Community),
        (
            format!(r#"{{"op":"read_event","log":{log},"seq":0}}"#),
            Community,
        ),
        (r#"{"op":"delete","stream":"s"}"#.into(), Community),
        (
            r#"{"op":"streams","prefix":"","limit":1}"#.into(),
            Community,
        ),
        (r#"{"op":"stored","prefix":""}"#.into(), Community),
        (
            r#"{"op":"tenant","command":{"op":"create_tenant","id":"a"}}"#.into(),
            tenants,
        ),
        (r#"{"op":"tenants"}"#.into(), tenants),
        (r#"{"op":"scope","token":"k"}"#.into(), Community),
        (r#"{"op":"nodes","stream":"s"}"#.into(), Community),
        (r#"{"op":"placement"}"#.into(), placement),
        (
            r#"{"op":"place","version":1,"nodes":[],"scheme":1,"target_copies":1}"#.into(),
            placement,
        ),
        (
            format!(r#"{{"op":"lacks","log":{log},"batches":[]}}"#),
            repair,
        ),
        (
            r#"{"op":"inventory","from":0,"max":1,"incarnation":0}"#.into(),
            repair,
        ),
        (
            r#"{"op":"admit","key":"k","rate":1,"bytes":1}"#.into(),
            Enterprise("a tenant's rate across the cluster"),
        ),
    ];
    for (j, want) in table {
        let Ok(c) = serde_json::from_str::<Control>(&j) else {
            // (without `agents` such a request is an unknown one)
            #[cfg(not(feature = "agents"))]
            if j.contains("read_event") {
                continue;
            }
            panic!("{j}");
        };
        assert_eq!(control_edition(&c), want, "{c:?}");
        let served = edition_serves(Kind::Control, Some(&c), false);
        match want {
            Community => assert!(served.is_ok(), "{c:?}"),
            Enterprise(what) => assert_eq!(
                served.unwrap_err().to_string(),
                format!("{what} needs the Enterprise edition (tenants)")
            ),
            Cluster(what) => assert_eq!(
                served.unwrap_err().to_string(),
                format!(
                    "{what}: this binary runs one node; for a cluster run icecore-node (Core), see /editions/ in the docs"
                )
            ),
        }
    }
    let kinds = [
        (Kind::Hello, Community),
        (Kind::Append, Community),
        (Kind::Replicate, Cluster("a peer's replicate")),
        (Kind::Ack, Community),
        (Kind::Control, Community),
        (Kind::ControlResp, Community),
        (Kind::Error, Community),
        (Kind::Batches, Community),
        (Kind::Subscribe, Community),
        (Kind::Push, Community),
        (Kind::Raft, Cluster("a message of the control plane")),
        (Kind::SubscribeMany, Community),
        (Kind::ReplicateMany, Cluster("a peer's replicate")),
        (Kind::ReplicateTimed, Cluster("a peer's replicate")),
        (Kind::TimedBatches, Community),
    ];
    for (k, want) in kinds {
        assert_eq!(kind_edition(k), want, "{k:?}");
    }
    // a refused kind is said before a refused command it carries
    let t = serde_json::from_str::<Control>(r#"{"op":"tenants"}"#).unwrap();
    let said = edition_serves(Kind::Replicate, Some(&t), false).unwrap_err();
    assert!(said.to_string().starts_with("a peer's replicate"), "{said}");
}
