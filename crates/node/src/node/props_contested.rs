//! A contested batch (`LocalNode::contest`) on every path that hands a node's batches out:
//! readers by cursor, by time and of the newest values, a live feed of several streams, a
//! reader by log (`log_batches_shared`), and the archive (`next_run`); a peer's repair takes
//! it. The export to Delta is `export::model_export`'s.

use super::*;

fn log(stream: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    }
}

/// A node with stream `s` and compacted stream `kv`, each written with batches 0, 1 and 2 of
/// one event each (`kv`'s of keys `k`, `k` and `j`), and batch 1 of each contested.
async fn contested_node(dir: &std::path::Path) -> (Arc<Node>, [Batch; 3], [Batch; 3]) {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    c.target_copies = 1;
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    c.streams.insert("kv".into(), compacted);
    let node = Node::open(c).await.unwrap();
    let mut s = vec![];
    let mut kv = vec![];
    for seq in 0..3u64 {
        let b = Batch::encode(&log("s"), seq, &[(seq + 1, format!("s{seq}").as_bytes())]).unwrap();
        assert!(node.append(1, b.clone()).await.is_success());
        s.push(Batch::parse(b).unwrap());
        let v = format!("v{seq}");
        let key: &[u8] = if seq == 2 { b"j" } else { b"k" };
        let b = Batch::encode_keyed(&log("kv"), seq, &[(seq + 1, key, v.as_bytes())]).unwrap();
        assert!(node.append(1, b.clone()).await.is_success());
        kv.push(Batch::parse(b).unwrap());
    }
    node.contest(&s[1]);
    node.contest(&kv[1]);
    (node, s.try_into().unwrap(), kv.try_into().unwrap())
}

fn seqs(batches: &[Bytes]) -> Vec<u64> {
    (batches.iter())
        .map(|b| Batch::parse(b.clone()).unwrap().id.first_seq)
        .collect()
}

async fn latest(node: &Arc<Node>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let r = node.control(
        Control::Latest {
            stream: "kv".into(),
        },
        Ident::Client,
    );
    let ControlResp::Latest { entries, .. } = r.await.unwrap() else {
        panic!("not latest");
    };
    entries
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_contested_batch_and_what_follows_it_in_its_log_go_to_no_one_until_settled() {
    // Why: a node that learned a peer holds other bytes under a batch's identity serves it to
    // no reader (the Replication model's `contested_hidden`): the review of an earlier change found paths
    // that still did (M2), from which the bytes a majority does not hold reached a reader, the
    // archive or the export. A peer's repair takes it (mesh/MC_contested_stalls: a log with
    // two contents hidden, neither acknowledged, stalled where a hidden batch went to no peer).
    let d = tempfile::tempdir().unwrap();
    let (node, s, kv) = contested_node(d.path()).await;
    let cursor = |n: &Node| {
        let end = n.owner_ends("s");
        let read = n
            .store
            .read_logs("s", &Default::default(), 1 << 20, None, &end);
        seqs(&read.unwrap().0)
    };
    assert_eq!(cursor(&node), [0], "a cursor");
    let by_log = |ident| {
        let c = Control::FetchLog {
            log: log("s"),
            from_seq: 0,
            max_bytes: 1 << 20,
            times: false,
            end: None,
        };
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        let node = node.clone();
        async move {
            let mut b = node
                .handle(Frame::new(Kind::Control, 1, body), ident)
                .await
                .unwrap()
                .body;
            let mut out = vec![];
            while !b.is_empty() {
                let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                out.push(b.slice(4..4 + n));
                b = b.slice(4 + n..);
            }
            seqs(&out)
        }
    };
    assert_eq!(by_log(Ident::Client).await, [0], "a reader by log");
    assert_eq!(
        by_log(Ident::Peer(1, 0)).await,
        [0, 1, 2],
        "a peer's repair"
    );
    let contig = node.store.frontier(&log("s")).contiguous;
    let run = crate::tier::next_run(&node, &log("s"), (0, 0, contig), icecore_storage::Lsn::MAX);
    let run = run.unwrap().expect("a run");
    assert_eq!((run.0, run.1), (0, 1), "the archive's run");
    // (k's put before it is gone from the newest values: k reads as none meanwhile)
    let newest = latest(&node).await;
    assert!(
        !newest.iter().any(|e| e.1 == b"v1" || e.1 == b"v2"),
        "the newest values: {newest:?}"
    );
    // a live feed of several streams joined before stream `f` is written: batch 0, then
    // nothing of `f` while batch 1 is contested
    let (tx, mut rx) = mpsc::channel(64);
    let (changes, changes_rx) = mpsc::channel(16);
    let sub = SubscribeMany {
        add: vec!["f".into()],
        remove: vec![],
    };
    let first = Frame::new(
        Kind::SubscribeMany,
        7,
        Bytes::from(serde_json::to_vec(&sub).unwrap()),
    );
    let feed = tokio::spawn(
        node.clone()
            .many_feed(first, Ident::Client, tx.into(), changes_rx),
    );
    let f: Vec<Bytes> = (0..3u64)
        .map(|seq| Batch::encode(&log("f"), seq, &[(seq + 1, b"f")]).unwrap())
        .collect();
    let mut pushed = vec![];
    let take = |pushed: &mut Vec<u64>, fr: Frame| {
        if fr.kind == Kind::Push {
            pushed.push(Batch::parse(fr.body).unwrap().id.first_seq);
        }
    };
    let joined = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
    take(&mut pushed, joined.expect("the feed's answer").unwrap());
    assert!(node.append(1, f[0].clone()).await.is_success());
    while pushed.is_empty() {
        let fr = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        take(&mut pushed, fr.expect("batch 0 pushed").unwrap());
    }
    let f1 = Batch::parse(f[1].clone()).unwrap();
    node.contest(&f1);
    for b in &f[1..] {
        assert!(node.append(1, b.clone()).await.is_success());
    }
    // (until a second passes with nothing)
    while let Ok(Some(fr)) = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
        take(&mut pushed, fr);
    }
    assert_eq!(pushed, [0], "a live feed of several streams");
    // settled (its bytes kept: the majority's), it and what follows go to all of them
    node.settle(&s[1].id);
    node.settle(&kv[1].id);
    node.settle(&f1.id);
    while pushed.len() < 3 {
        let fr = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        take(
            &mut pushed,
            fr.expect("the settled batches pushed").unwrap(),
        );
    }
    assert_eq!(pushed, [0, 1, 2]);
    assert_eq!(cursor(&node), [0, 1, 2]);
    let mut newest = latest(&node).await;
    newest.sort();
    assert_eq!(
        newest,
        [
            (b"j".to_vec(), b"v2".to_vec()),
            (b"k".to_vec(), b"v1".to_vec())
        ]
    );
    let _ = kv;
    drop(changes);
    feed.await.unwrap();
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]
    /// Why: a read skips the contested set's lock while its count of hidden entries is 0
    /// (`any_hidden`), the normal state; a count out of step with the set would serve a
    /// hidden batch for good (0 with one hidden), or lock every read for good. After each of
    /// `contest`, `settle_due` and `settle` (a repair pass settles by `settle`), in any order
    /// on any batches, the count is the set's hidden entries, and where readers stop is the
    /// set's.
    #[test]
    fn the_count_of_hidden_batches_is_the_set_s_after_every_step(
        steps in proptest::collection::vec((0..3u8, 0..2u8, 0..3u64, 0..2u8), 1..40),
    ) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let d = tempfile::tempdir().unwrap();
            let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
            c.segment_size = 1 << 20;
            let node = Node::open(c).await.unwrap();
            for (op, writer, seq, content) in steps {
                let log = LogId {
                    stream: "s".into(),
                    writer: format!("w{writer}"),
                    epoch: 1,
                };
                let b = Batch::encode(&log, seq, &[(1, &[content][..])]).unwrap();
                let b = Batch::parse(b).unwrap();
                match op {
                    0 => node.contest(&b),
                    1 => node.settle_due(&b),
                    _ => node.settle(&b.id),
                }
                let set = node.contested.lock().clone();
                let hidden = set.values().flat_map(|m| m.values()).filter(|x| x.1).count();
                proptest::prop_assert_eq!(node.hidden.load(Ordering::Relaxed), hidden);
                for w in 0..2 {
                    let log = LogId { writer: format!("w{w}"), ..log.clone() };
                    let first = set.get(&log).and_then(LocalNode::first_hidden).unwrap_or(u64::MAX);
                    proptest::prop_assert_eq!(node.hidden_end(&log), first);
                    proptest::prop_assert_eq!(node.owner_end(&log), first);
                    proptest::prop_assert_eq!(node.owner_ends("s")(&log), first);
                }
            }
            Ok(())
        })?;
    }
}
