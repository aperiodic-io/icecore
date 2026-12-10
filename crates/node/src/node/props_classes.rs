use super::*;
use proptest::prelude::*;

proptest! {
    /// Why (an earlier change's review): a connection before times cannot read a `TimedBatches` answer,
    /// and an error on it would close the connection with every request on it. Such a
    /// connection is sent a timed answer's batches alone, byte for byte as a plain read's,
    /// on its request; one whose times do not read is an error on that request, never the
    /// bytes as they were; any other answer, and any answer to a connection with times, is
    /// sent as it is.
    #[test]
    fn a_connection_before_times_is_sent_a_timed_answer_s_batches_alone(
        times in prop::collection::vec(any::<u64>(), 0..4),
        junk in prop::collection::vec(any::<u8>(), 0..16),
        req in any::<u64>(),
    ) {
        let batches: Vec<u8> = times.iter().flat_map(|_| [1, 0, 0, 0, 7]).collect();
        let timed = Frame::new(Kind::TimedBatches, req, encode_timed_batches(&times, &batches));
        let f = untimed_answer(timed.clone(), false);
        prop_assert_eq!((f.kind, f.req_id, &f.body[..]), (Kind::Batches, req, &batches[..]));
        let f = untimed_answer(timed.clone(), true);
        prop_assert_eq!((f.kind, &f.body), (Kind::TimedBatches, &timed.body));
        let plain = Frame::new(Kind::Batches, req, Bytes::from(junk.clone()));
        prop_assert_eq!(&untimed_answer(plain.clone(), false).body, &plain.body);
        if decode_timed_batches(Bytes::from(junk.clone())).is_err() {
            let f = untimed_answer(Frame::new(Kind::TimedBatches, req, junk.into()), false);
            prop_assert_eq!((f.kind, f.req_id), (Kind::Error, req));
        }
    }
}

/// Why: the bound is a half, and a node at it is not warned: the sizing rule an operator
/// is given (twice what the streams may retain) must not itself draw the warning.
#[test]
fn a_node_at_twice_what_its_streams_retain_is_not_warned() {
    let with = |stream: u64| {
        let mut c = NodeConfig::single(0, "a", "/tmp/x".into(), "t".into());
        c.retention_bytes = Some(1_000);
        let s = StreamConfig {
            retention_bytes: Some(stream),
            ..Default::default()
        };
        c.streams.insert("s".into(), s);
        c.retained_share_warning()
    };
    assert_eq!(with(500), None);
    assert!(with(501).is_some_and(|w| w.contains("50% of the node's cap")));
}

proptest! {
    /// Why: what streams retain of a dropped segment is written again, so the share of
    /// the node's cap they may retain says how much a node at its cap rewrites (issue
    /// an earlier change: 8 GB copied for a 1 GB log at a share of 0.9). The share an operator is
    /// warned by must be that of the streams the cleaner copies for: those with a byte
    /// cap of their own, not compacted ones, and none without a node cap.
    #[test]
    fn the_share_of_the_cap_streams_may_retain_counts_the_streams_copied_forward(
        caps in prop::collection::vec((prop::option::of(0u64..2_000), any::<bool>()), 0..6),
        node in prop::option::of(1u64..4_000),
    ) {
        let mut c = NodeConfig::single(0, "a", "/tmp/x".into(), "t".into());
        c.retention_bytes = node;
        let mut sum = 0;
        for (i, &(retention_bytes, compacted)) in caps.iter().enumerate() {
            let s = StreamConfig { retention_bytes, compacted, ..Default::default() };
            c.streams.insert(format!("s{i}"), s);
            sum += retention_bytes.filter(|_| !compacted).unwrap_or(0);
        }
        let share = node.map(|n| sum as f64 / n as f64);
        prop_assert_eq!(c.retained_share(), share);
        let warned = c.retained_share_warning();
        prop_assert_eq!(warned.is_some(), share.is_some_and(|s| s > 0.5), "{:?}", warned);
        if let (Some(w), Some(s)) = (warned, share) {
            let pct = format!("{}% of the node's cap", (s * 100.0).round());
            prop_assert!(w.contains(&pct), "{}", w);
        }
    }
}

proptest! {
    /// Why: every part of the node (the passes, the cleaner, the reads) asks one function
    /// which retention a stream has. Against the rule spelled out: its own entry, else the
    /// class with the longest prefix it starts with, else none.
    #[test]
    fn a_stream_s_config_is_its_own_entry_else_its_longest_class(
        keys in prop::collection::btree_set("[a_/]{0,3}\\*?", 0..8),
        name in "[a_/]{0,5}\\*?",
    ) {
        let mut c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
        for (i, k) in keys.iter().enumerate() {
            let own = StreamConfig { retention_bytes: Some(i as u64), ..Default::default() };
            c.streams.insert(k.clone(), own);
        }
        let class = keys
            .iter()
            .filter(|k| k.ends_with('*') && name.starts_with(&k[..k.len() - 1]))
            .filter(|_| !name.starts_with("__"))
            .max_by_key(|k| k.len());
        let want = keys.get(&name).or(class);
        let got = c.stream(&name).map(|(k, s)| (k.to_string(), s.retention_bytes));
        let at = |k: &String| keys.iter().position(|x| x == k).map(|i| i as u64);
        prop_assert_eq!(got, want.map(|k| (k.clone(), at(k))));
    }
}

proptest! {
    /// Why: what keeps a stream (its retention, its copies, the series its readers' lag is
    /// counted under) is decided once (`classed`), so the appends, the passes, the
    /// listing and the scrape cannot disagree: the config's own entry, else its longest
    /// class, else its tenant's class in the control plane, under `<tenant>/*`. A stream's
    /// own entry is no class: its readers keep series of their own; every class, the
    /// config's or a tenant's, is one series however many streams it covers.
    #[test]
    fn a_stream_is_kept_by_the_config_first_then_its_tenant_s_class(
        keys in prop::collection::btree_set("[a_/]{0,3}\\*?", 0..8),
        name in "[a_/]{0,5}",
        tenant in prop::option::of(0u64..100),
    ) {
        let mut c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
        for (i, k) in keys.iter().enumerate() {
            let own = StreamConfig { retention_bytes: Some(i as u64), ..Default::default() };
            c.streams.insert(k.clone(), own);
        }
        let of_tenant = || tenant.map(|t| StreamConfig { retention_ms: Some(t), ..Default::default() });
        let got = classed(&c, &name, of_tenant);
        match c.stream(&name) {
            Some((k, own)) => {
                let (key, kept) = got.clone().unwrap();
                prop_assert_eq!((key, kept.retention_bytes), (ClassKey::Config(k), own.retention_bytes));
                prop_assert_eq!(key.label(&name), Some(k.to_string()));
                prop_assert_eq!(key.is_class(), k.ends_with('*'));
            }
            None => {
                let (key, kept) = got.clone().unzip();
                prop_assert_eq!(kept.and_then(|k| k.retention_ms), tenant);
                prop_assert_eq!(key, tenant.map(|_| ClassKey::Tenant));
                if let Some(key) = key {
                    let want = name.find('/').map(|at| format!("{}*", &name[..=at]));
                    prop_assert_eq!(key.label(&name), want);
                    prop_assert!(key.is_class());
                }
            }
        }
    }
}

#[test]
fn a_class_of_every_stream_leaves_the_node_s_own_alone() {
    // Why: reader groups' positions are a stream of the node's own (`__positions`). A
    // catch-all class with a short age limit would trim their batches before repair has
    // spread them; only an entry that names such a stream configures it.
    let mut c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
    c.streams.insert("*".into(), Default::default());
    assert_eq!(c.stream("any").map(|x| x.0), Some("*"));
    assert_eq!(c.stream("_one").map(|x| x.0), Some("*"));
    assert!(c.stream(POSITIONS).is_none());
    c.streams.insert(POSITIONS.into(), Default::default());
    assert_eq!(c.stream(POSITIONS).map(|x| x.0), Some(POSITIONS));
}

/// Why: a node whose storage is fenced (a fatal error; a plane without `agents` stopped at a
/// class it cannot keep) changes nothing on its disk until it restarts: a retention pass
/// would trim and drop by what it can no longer tell is kept, and a fsync it cannot trust.
#[tokio::test]
async fn a_fenced_node_runs_no_retention_pass() {
    let d = tempfile::tempdir().unwrap();
    let class = StreamConfig {
        retention_ms: Some(1),
        ..Default::default()
    };
    let node = Node::open(config(&d, &[("s", class)])).await.unwrap();
    for seq in 0..3 {
        write(&node, "s", seq, 64).await;
    }
    let held = node.store.stream_bytes("s");
    assert!(held > 0);
    node.wal.fatal.store(true, Ordering::Release);
    node.apply_retention_at(u64::MAX / 2).await.unwrap();
    assert_eq!(node.store.stream_bytes("s"), held);
}

/// Why: a fence set while a pass runs (a plane without `agents` stops from another task) holds
/// the pass's drop: the segments it would have dropped stay on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_fenced_while_its_retention_pass_runs_drops_no_segment() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(&d, &[]);
    c.retention_ms = Some(1);
    let disk = Arc::new(std::sync::Mutex::new(()));
    c.storage_failpoints.hold_checkpoint = Some(disk.clone());
    let node = Node::open(c).await.unwrap();
    for seq in 0..40 {
        write(&node, "s", seq, 2000).await;
    }
    let before = node.status().segments;
    assert!(before > 2, "{before} segments");
    // (the disk held on a thread of its own, as a stalled one holds it)
    let ((held, holding), (go, release)) =
        (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
    let hold = std::thread::spawn(move || {
        let _g = disk.lock().unwrap();
        held.send(()).unwrap();
        let _ = release.recv();
    });
    holding.recv().unwrap();
    let n = node.clone();
    let pass = tokio::spawn(async move { n.apply_retention_at(u64::MAX / 2).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    node.wal.fatal.store(true, Ordering::Release);
    go.send(()).unwrap();
    hold.join().unwrap();
    let _ = pass.await.unwrap();
    assert_eq!(node.status().segments, before);
}

/// Why: a pass's drop is queued and runs later on the WAL thread, past the pass's own look
/// at the fence: a fence set while the drop waits there holds it too (an earlier change's review: 8
/// segments to 1 on a fenced node). Every slow step (copy, drop, seal, scrub) reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_fenced_while_its_drop_waits_on_the_wal_drops_no_segment() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(&d, &[]);
    c.retention_ms = Some(1);
    let node = Node::open(c).await.unwrap();
    for seq in 0..40 {
        write(&node, "s", seq, 2000).await;
    }
    let before = node.status().segments;
    assert!(before > 2, "{before} segments");
    // (the WAL thread's slow steps held on a thread of its own)
    let ((held, holding), (go, release)) =
        (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
    let n = node.clone();
    let hold = std::thread::spawn(move || {
        let _g = n.wal.stats.step.lock();
        held.send(()).unwrap();
        let _ = release.recv();
    });
    holding.recv().unwrap();
    let n = node.clone();
    let pass = tokio::spawn(async move { n.apply_retention_at(u64::MAX / 2).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    node.wal.fatal.store(true, Ordering::Release);
    go.send(()).unwrap();
    hold.join().unwrap();
    let _ = pass.await.unwrap();
    assert_eq!(node.status().segments, before);
}

/// Why: an extents event is answered as batches, by `serve_control`; `control` answers
/// what fits a `ControlResp`, and one sent there is a caller's bug, never an answer
/// taken for another.
#[cfg(feature = "agents")]
#[tokio::test]
#[should_panic(expected = "unreachable")]
async fn an_event_read_is_never_answered_as_a_control_response() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(&d, &[])).await.unwrap();
    let read = Control::ReadEvent {
        log: log("s"),
        seq: 0,
    };
    let _ = node.control(read, Ident::Client).await;
}

/// Why: without `agents` no extents class reaches retention (`open_with` and the control
/// plane refuse one); were one to, its stream is kept whole, never trimmed as a plain
/// stream's mid-arena.
#[cfg(not(feature = "agents"))]
#[tokio::test]
async fn a_node_without_agents_trims_nothing_of_an_extents_class() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(&d, &[])).await.unwrap();
    write(&node, "s", 0, 64).await;
    let class = StreamConfig {
        retention_ms: Some(1),
        extents: true,
        ..Default::default()
    };
    assert_eq!(trim(&node.store, "s", &class, u64::MAX / 2), 0);
}

/// Why: a node built without `agents` (the design notes §4.3) has no extents
/// class. Run as a plain class, its streams would be trimmed mid-arena and their events
/// never rebuilt: the setting is refused by name at startup, before the data directory
/// is touched.
#[tokio::test]
async fn a_node_without_agents_refuses_an_extents_class_before_touching_its_data() {
    let d = tempfile::tempdir().unwrap();
    let class = StreamConfig {
        retention_ms: Some(60_000),
        extents: true,
        ..Default::default()
    };
    let opened = Node::open(config(&d, &[("acme/*", class)])).await;
    #[cfg(feature = "agents")]
    opened.unwrap();
    #[cfg(not(feature = "agents"))]
    {
        let e = opened.err().unwrap().to_string();
        assert!(e.contains("\"acme/*\"") && e.contains("extents"), "{e}");
        assert_eq!(std::fs::read_dir(d.path()).unwrap().count(), 0);
    }
}

pub(super) fn config(dir: &tempfile::TempDir, streams: &[(&str, StreamConfig)]) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
    c.segment_size = 16 << 10;
    for (k, s) in streams {
        c.streams.insert(k.to_string(), s.clone());
    }
    c
}

pub(super) fn log(stream: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    }
}

pub(super) async fn write(node: &Arc<Node>, stream: &str, seq: u64, size: usize) {
    let b = Batch::encode(&log(stream), seq, &[(seq, &vec![seq as u8; size][..])]).unwrap();
    assert!(node.append(1, b).await.is_success());
}

/// The first sequences of the batches a control request is answered with.
async fn batches(node: &Arc<Node>, c: &Control) -> Vec<u64> {
    let body = Bytes::from(serde_json::to_vec(c).unwrap());
    let f = node
        .handle(Frame::new(Kind::Control, 1, body), Ident::Client)
        .await
        .unwrap();
    assert_eq!(f.kind, Kind::Batches);
    let (mut b, mut out) = (f.body, vec![]);
    while !b.is_empty() {
        let len = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
        out.push(Batch::parse(b.slice(4..4 + len)).unwrap().id.first_seq);
        b = b.slice(4 + len..);
    }
    out
}

/// Why (an earlier change's review): a reader's dedup window goes by when the node took each batch,
/// not by its own clock: a read that asks for times gets each batch's, in the node's order,
/// beside the batches as a plain read gives them. One taken later reads later. A read that
/// does not ask is answered as ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_that_asks_for_times_gets_when_the_node_took_each_batch() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(&d, &[])).await.unwrap();
    let before = crate::store::now_ms();
    write(&node, "s", 0, 10).await;
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    write(&node, "s", 1, 10).await;
    let after = crate::store::now_ms();
    let read = |times| Control::ReadCursor {
        stream: "s".into(),
        cursor: Default::default(),
        max_bytes: 1 << 20,
        times,
    };
    let body = Bytes::from(serde_json::to_vec(&read(true)).unwrap());
    let f = node
        .handle(Frame::new(Kind::Control, 1, body), Ident::Client)
        .await
        .unwrap();
    assert_eq!(f.kind, Kind::TimedBatches);
    let (times, rest) = decode_timed_batches(f.body).unwrap();
    assert_eq!(times.len(), 2);
    assert!(
        before <= times[0] && times[0] + 30 <= times[1] && times[1] <= after,
        "{times:?}"
    );
    let plain = Bytes::from(serde_json::to_vec(&read(false)).unwrap());
    let f = node
        .handle(Frame::new(Kind::Control, 2, plain), Ident::Client)
        .await
        .unwrap();
    assert_eq!((f.kind, f.body), (Kind::Batches, rest));
}

/// Why (an earlier change's review): a node or a gateway of a version before times relays a client's
/// read to the stream's holder as it came, and cannot read a `TimedBatches` answer: the
/// error would close its connection to the holder, and every request on it. A node answers
/// with times only on a connection whose hello says a protocol that has them; on any other
/// it answers the read's batches as a plain read gives them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_with_times_is_answered_without_them_to_a_connection_before_them() {
    use tokio::io::AsyncWriteExt;
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(&d, &[])).await.unwrap();
    write(&node, "s", 0, 10).await;
    let read = Control::ReadCursor {
        stream: "s".into(),
        cursor: Default::default(),
        max_bytes: 1 << 20,
        times: true,
    };
    let ask = |protocol: Option<u32>| {
        let (node, read) = (node.clone(), read.clone());
        async move {
            let (client, server) = tokio::io::duplex(1 << 20);
            let (sr, sw) = tokio::io::split(server);
            tokio::spawn(node.serve_conn(Box::new(sr), Box::new(sw), None));
            let (mut cr, mut cw) = tokio::io::split(client);
            let hello = Hello {
                token: "tok".into(),
                node_id: None,
                incarnation: None,
                protocol,
            };
            let mut out = BytesMut::new();
            Frame::new(Kind::Hello, 1, serde_json::to_vec(&hello).unwrap().into())
                .encode_into(&mut out);
            Frame::new(Kind::Control, 2, serde_json::to_vec(&read).unwrap().into())
                .encode_into(&mut out);
            cw.write_all(&out).await.unwrap();
            let mut buf = BytesMut::new();
            loop {
                let f = crate::rpc::read_frame(&mut cr, &mut buf)
                    .await
                    .unwrap()
                    .unwrap();
                if f.req_id == 2 {
                    return f;
                }
            }
        }
    };
    let timed = ask(Some(PEER_PROTOCOL)).await;
    assert_eq!(timed.kind, Kind::TimedBatches);
    let (_, batches) = decode_timed_batches(timed.body).unwrap();
    for protocol in [None, Some(6)] {
        let f = ask(protocol).await;
        assert_eq!((f.kind, &f.body), (Kind::Batches, &batches), "{protocol:?}");
    }
}

/// Why: what streams retain in the segments the cap drops is written again at the head,
/// and comes round to be written again. A stream that may retain most of the cap had the
/// node rewrite its log many times over (an earlier change: 8 GB copied for a 1 GB log, the
/// volume doubling every few minutes), with appends waiting behind the copies. The node
/// copies no more than it takes in and cuts the rest, with `copy_ratio` unset too (a
/// ratio of 1: staging left it unset at 0.9 of the cap, issues an earlier change and an earlier change); a stream
/// that retains a quarter of the cap is cut nothing; and with a ratio past any stretch's
/// copies the copies pass what was taken in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_at_its_cap_copies_no_more_than_it_takes_in() {
    let (segment, cap) = (16u64 << 10, 128u64 << 10);
    let cases = [
        (Some(1.0), 0.9),
        (Some(0.5), 0.9),
        (None, 0.9),
        (Some(1e300), 0.9),
        (Some(1.0), 0.25),
    ];
    for (ratio, share) in cases {
        let d = tempfile::tempdir().unwrap();
        let low = StreamConfig {
            retention_bytes: Some((share * cap as f64) as u64),
            ..Default::default()
        };
        let mut c = config(&d, &[("low", low)]);
        (c.retention_bytes, c.copy_ratio) = (Some(cap), ratio);
        let node = Node::open(c).await.unwrap();
        // two bytes in three to a stream with no retention of its own; a pass every 8 KiB
        for i in 0..1_200u64 {
            write(&node, "high", 2 * i, 1_000).await;
            write(&node, "high", 2 * i + 1, 1_000).await;
            write(&node, "low", i, 1_000).await;
            if i % 3 == 2 {
                node.apply_retention().await.unwrap();
            }
        }
        let copied = node.copied_bytes.load(Ordering::Relaxed);
        let taken = node.wal.stats.bytes.load(Ordering::Relaxed) - copied;
        let forced = node.forced.lock().get("low").copied().unwrap_or(0);
        let said = format!(
            "ratio {ratio:?}, share {share}: copied {copied}, taken {taken}, forced {forced}"
        );
        match (ratio.unwrap_or(1.0), share < 0.5) {
            (r, _) if r > 1e9 => assert!(copied > 2 * taken, "{said}"),
            (r, false) => {
                // (a cap's worth in hand, and a group's headers)
                let most = r * taken as f64 + (cap + segment) as f64;
                assert!(copied as f64 <= most, "{said}");
                assert!(forced > 0, "{said}");
            }
            (_, true) => {
                assert_eq!(forced, 0, "{said}");
                assert!(copied > 0, "{said}");
                let kept = node.store.stream_bytes("low");
                assert!(
                    kept as f64 >= 0.8 * share * cap as f64,
                    "kept {kept}, {said}"
                );
            }
        }
    }
}

/// Why: a delete's rewrite copies what every stream holds in the segments it dooms, past
/// the cap's rule (none of it is the cap's to drop: the Followed model in crates/models/src/deletes.rs). Counted as
/// copies the bound spent, a large one left the node no credit, and the passes after it
/// cut a stream that fits. The rewrite spends none of the credit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_s_rewrite_spends_none_of_the_copy_credit() {
    let cap = 128u64 << 10;
    let d = tempfile::tempdir().unwrap();
    let low = StreamConfig {
        retention_bytes: Some(cap * 2 / 5),
        ..Default::default()
    };
    let mut c = config(&d, &[("low", low)]);
    (c.retention_bytes, c.copy_ratio, c.delete_within_ms) = (Some(cap), Some(1.0), 0);
    let node = Node::open(c).await.unwrap();
    // (room on the volume for the rewrite, whatever the machine has)
    node.free_seen.store(u64::MAX - 1, Ordering::Relaxed);
    for i in 0..30 {
        write(&node, "low", i, 1_000).await;
    }
    for i in 0..20 {
        write(&node, "high", i, 1_000).await;
    }
    for i in 0..10 {
        write(&node, "gone", i, 1_000).await;
    }
    node.delete_stream("gone").await.unwrap();
    // (the first pass seals the segment the delete's bytes are in, the next rewrites)
    node.apply_retention().await.unwrap();
    node.apply_retention().await.unwrap();
    let copied = node.copied_bytes.load(Ordering::Relaxed);
    assert!(copied > 45_000, "the rewrite copied the others: {copied}");
    assert_eq!(node.copy_room(), cap, "the rewrite spent credit");
    for i in 20..400 {
        write(&node, "high", i, 1_000).await;
        if i % 4 == 0 {
            node.apply_retention().await.unwrap();
        }
    }
    let forced = node.forced.lock().get("low").copied().unwrap_or(0);
    assert_eq!(forced, 0, "a stream that fits was cut");
    let read = Control::ReadCursor {
        stream: "low".into(),
        cursor: Default::default(),
        max_bytes: 1 << 20,
        times: false,
    };
    assert_eq!(batches(&node, &read).await.len(), 30, "the stream is whole");
}

/// Why: the bound must take nothing of a stream that fits, whatever the node has been
/// through. A stream of a quarter of the cap that was written and went quiet lies
/// together at the log's old end; the cap reaches it just after a restart, and its copies
/// need more than the node has taken in since. A credit counted since the start cut it
/// there, on every replica an upgrade restarts (`store/MC_copybound_restart`): a
/// node starts with the whole credit instead. And a ratio that is no ratio is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_costs_a_stream_that_fits_nothing_under_the_bound() {
    let cap = 128u64 << 10;
    let d = tempfile::tempdir().unwrap();
    let quiet = StreamConfig {
        retention_bytes: Some(cap / 4),
        ..Default::default()
    };
    let mut c = config(&d, &[("quiet", quiet)]);
    (c.retention_bytes, c.copy_ratio) = (Some(cap), Some(1.0));
    let node = Node::open(c.clone()).await.unwrap();
    // the stream's quarter of the cap, then others' appends to just short of the cap
    for i in 0..25 {
        write(&node, "quiet", i, 1_000).await;
    }
    for i in 0..40 {
        write(&node, "high", i, 1_000).await;
    }
    node.apply_retention().await.unwrap();
    assert_eq!(
        node.copied_bytes.load(Ordering::Relaxed),
        0,
        "not at the cap yet"
    );
    while Arc::strong_count(&node) > 1 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    drop(node);
    let node = Node::open(c.clone()).await.unwrap();
    // the cap comes round to the stream's run while the node has taken in little
    for i in 40..400 {
        write(&node, "high", i, 1_000).await;
        if i % 4 == 0 {
            node.apply_retention().await.unwrap();
        }
    }
    let forced = node.forced.lock().get("quiet").copied().unwrap_or(0);
    assert_eq!(forced, 0, "cut after the restart");
    assert!(
        node.copied_bytes.load(Ordering::Relaxed) >= 25_000,
        "it was copied"
    );
    let read = Control::ReadCursor {
        stream: "quiet".into(),
        cursor: Default::default(),
        max_bytes: 1 << 20,
        times: false,
    };
    assert_eq!(batches(&node, &read).await.len(), 25, "the stream is whole");
}

/// Why: `copy_ratio` is an operator's number. One that is no ratio must stop the node,
/// not be read as some bound; 0 is one (copy a cap's worth, then nothing); and the
/// warning about what streams may retain must go by the ratio set, or a node told to
/// copy a quarter of what it takes in is warned of nothing until its streams are cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_ratio_is_a_number_of_zero_or_more_and_moves_the_warning() {
    for bad in [-1.0, -0.001, f64::NAN, f64::INFINITY] {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(&d, &[]);
        c.copy_ratio = Some(bad);
        let e = Node::open(c).await.err().expect("refused");
        assert!(e.to_string().contains("copy_ratio"), "{e}");
    }
    for ok in [0.0, 0.25, 1e300] {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(&d, &[]);
        (c.copy_ratio, c.retention_bytes) = (Some(ok), Some(1 << 20));
        let node = Node::open(c).await.unwrap();
        // (a ratio past any stretch's copies is no bound: not even a cap's worth a pass)
        let room = node.copy_room();
        assert_eq!(room == u64::MAX, ok == 1e300, "{ok}: {room}");
    }
    let d = tempfile::tempdir().unwrap();
    let third = StreamConfig {
        retention_bytes: Some(300),
        ..Default::default()
    };
    let mut c = config(&d, &[("s", third)]);
    c.retention_bytes = Some(1_000);
    assert_eq!(
        (c.retained_share_fits(), c.retained_share_warning()),
        (0.5, None)
    );
    c.copy_ratio = Some(1.0);
    assert_eq!(
        (c.retained_share_fits(), c.retained_share_warning()),
        (0.5, None)
    );
    // a quarter of what it takes in: a fifth of the cap fits, and 30% does not
    c.copy_ratio = Some(0.25);
    assert_eq!(c.retained_share_fits(), 0.2);
    let w = c.retained_share_warning().expect("warned");
    assert!(
        w.contains("30% of the node's cap") && w.contains("under 20%"),
        "{w}"
    );
    c.copy_ratio = Some(0.0);
    assert_eq!(c.retained_share_fits(), 0.0);
    // no bound: past half of the cap it rewrites more than it takes in, and is told so
    c.copy_ratio = Some(1e300);
    c.streams.get_mut("s").unwrap().retention_bytes = Some(600);
    assert_eq!(c.retained_share_fits(), 0.5);
    let w = c.retained_share_warning().expect("warned");
    assert!(
        w.contains("60% of the node's cap") && w.contains("rewrites"),
        "{w}"
    );
}

/// Why: the bound is on a stretch, not on the node's life. A node that takes in for long
/// with nothing to copy must not bank the right to rewrite its log many times over once
/// a stream comes to retain most of the cap: its credit is never more than a cap's worth
/// (`store/MC_copybound_hoard`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_quiet_stretch_banks_no_more_credit_than_a_cap_s_worth() {
    let (segment, cap) = (16u64 << 10, 128u64 << 10);
    let d = tempfile::tempdir().unwrap();
    let low = StreamConfig {
        retention_bytes: Some(cap * 9 / 10),
        ..Default::default()
    };
    let mut c = config(&d, &[("low", low)]);
    (c.retention_bytes, c.copy_ratio) = (Some(cap), Some(1.0));
    let node = Node::open(c).await.unwrap();
    // eight caps' worth taken in with nothing to copy
    for i in 0..1_000u64 {
        write(&node, "high", i, 1_000).await;
        if i % 8 == 7 {
            node.apply_retention().await.unwrap();
        }
    }
    let counted = |n: &Node| {
        let copied = n.copied_bytes.load(Ordering::Relaxed);
        (copied, n.wal.stats.bytes.load(Ordering::Relaxed) - copied)
    };
    let (copied0, taken0) = counted(&node);
    assert_eq!(copied0, 0);
    // then a stream that may retain most of the cap
    for i in 0..600u64 {
        write(&node, "high", 1_000 + 2 * i, 1_000).await;
        write(&node, "high", 1_001 + 2 * i, 1_000).await;
        write(&node, "low", i, 1_000).await;
        if i % 3 == 2 {
            node.apply_retention().await.unwrap();
        }
    }
    let (copied, taken) = counted(&node);
    let (copied, taken) = (copied - copied0, taken - taken0);
    assert!(
        copied <= taken + cap + segment,
        "copied {copied} in a stretch that took in {taken}"
    );
    assert!(
        copied > taken / 2,
        "the bound was reached: {copied} of {taken}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_class_cannot_be_compacted() {
    // Why: a compacted stream's newest values live in RAM per configured name; a class of
    // them would be accepted and then compact nothing.
    let d = tempfile::tempdir().unwrap();
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    let e = Node::open(config(&d, &[("state/*", compacted.clone())])).await;
    assert!(e.err().unwrap().to_string().contains("state/*"));
    // a stream named so, and a class that is not compacted beside a compacted stream
    let ok = [("state", compacted), ("s/*", Default::default())];
    Node::open(config(&d, &ok)).await.unwrap();
}

/// Why: a list names the streams with its prefix after `after`, in order, at most `limit`
/// and whether there are more; a stream in RAM whose every batch is past its age is
/// trimmed then, as a read of it would be, and not named. A list trims only the streams it
/// could name: another stream is left to its own reads and the passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_names_the_streams_it_asks_for_and_none_past_its_age() {
    let d = tempfile::tempdir().unwrap();
    let old = StreamConfig {
        retention_ms: Some(50),
        ..Default::default()
    };
    let node = Node::open(config(&d, &[("old/*", old)])).await.unwrap();
    for s in ["new/1", "new/2", "new/3", "old/1", "other"] {
        write(&node, s, 0, 100).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let names = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let held = node.store.totals();
    let page = node.streams_here("new/", "", 2).unwrap();
    assert_eq!(page, (names(&["new/1", "new/2"]), true));
    assert_eq!(node.store.totals(), held, "old/1 trimmed by a list of new/");
    let page = node.streams_here("new/", "new/1", 10).unwrap();
    assert_eq!(page, (names(&["new/2", "new/3"]), false));
    assert_eq!(node.streams_here("old/", "", 10).unwrap(), (vec![], false));
    assert_ne!(node.store.totals(), held, "old/1 trimmed by a list of old/");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_read_serves_what_is_past_a_stream_s_age_limit_though_no_pass_ran() {
    // Why: the passes trim the streams in RAM. A stream idle on disk is not walked by them
    // (there may be millions), so every read of a stream applies its retention first:
    // nothing past its age limit is served, whether its retention is its own or a class's.
    let d = tempfile::tempdir().unwrap();
    // (the limit is on the wall clock: long enough that writing the streams and a pass
    // fit well within it on a busy machine)
    let limit = Duration::from_secs(4);
    let old = StreamConfig {
        retention_ms: Some(limit.as_millis() as u64),
        ..Default::default()
    };
    let mut c = config(&d, &[("s/*", old.clone()), ("named", old)]);
    (c.dormant_after_ms, c.hot_streams_bytes) = (0, 0);
    let node = Node::open(c).await.unwrap();
    let streams = ["s/1", "s/2", "s/3", "s/4", "s/5", "s/6", "named", "free"];
    let started = crate::clock::now();
    for s in streams {
        write(&node, s, 0, 100).await;
    }
    // (the limit runs from each batch's own append: the wait below is from the last one)
    let written = crate::clock::now();
    // sealed, absorbed and out of RAM, as a session stream is a while after its last event
    for seq in 0..8 {
        write(&node, "filler", seq, 5_000).await;
    }
    node.apply_retention().await.unwrap();
    assert_eq!(
        node.store.streams_in_ram(),
        ["filler"],
        "the others idle on disk"
    );
    // the pass forgot nothing, and nothing does while they are idle: what follows is the
    // reads' doing. (Unless the machine took most of the limit to get here: then the pass
    // may have trimmed, and the reads below are still held to serving nothing.)
    let in_time = crate::clock::elapsed(started) < limit / 2;
    if in_time {
        assert_eq!(
            node.store.totals().0,
            streams.len() as u64 + 8,
            "all retained"
        );
    }
    tokio::time::sleep(
        (limit + Duration::from_millis(100)).saturating_sub(crate::clock::elapsed(written)),
    )
    .await;
    if in_time {
        assert_eq!(
            node.store.totals().0,
            streams.len() as u64 + 8,
            "idle: nothing trims them"
        );
    }
    let by_id = Control::Fetch {
        ids: vec![BatchId {
            log: log("s/6"),
            first_seq: 0,
        }],
    };
    assert_eq!(batches(&node, &by_id).await, [0u64; 0]);
    let cursor = |stream: &str| Control::ReadCursor {
        stream: stream.into(),
        cursor: vec![],
        max_bytes: 1 << 20,
        times: false,
    };
    let fetch = |stream: &str| Control::FetchLog {
        log: log(stream),
        from_seq: 0,
        max_bytes: 1 << 20,
        times: false,
        end: None,
    };
    assert_eq!(batches(&node, &cursor("s/1")).await, [0u64; 0]);
    assert_eq!(batches(&node, &fetch("s/2")).await, [0u64; 0]);
    let read = Control::Read {
        stream: "s/3".into(),
        from_time_us: 0,
        limit: 10,
    };
    match node.control(read, Ident::Client).await.unwrap() {
        ControlResp::Read { events, .. } => assert!(events.is_empty()),
        r => panic!("{r:?}"),
    }
    // a seek to the stream's oldest finds its log already past the batch
    let at = Control::CursorAt {
        stream: "s/4".into(),
        time_ms: 0,
    };
    match node.control(at, Ident::Client).await.unwrap() {
        ControlResp::Cursor { cursor, .. } => assert_eq!(cursor.unwrap(), [("w".into(), 1, 1)]),
        r => panic!("{r:?}"),
    }
    // a live feed of the stream from its start
    let (tx, mut rx) = mpsc::channel(8);
    let sub = Subscribe {
        stream: "s/5".into(),
        cursor: vec![],
    };
    let body = Bytes::from(serde_json::to_vec(&sub).unwrap());
    let feed = tokio::spawn(node.clone().push_loop(
        Frame::new(Kind::Subscribe, 7, body),
        Ident::Client,
        tx,
    ));
    assert!(rx.recv().await.unwrap().body.is_empty(), "the feed's start");
    write(&node, "s/5", 1, 100).await;
    let pushed = Batch::parse(rx.recv().await.unwrap().body).unwrap();
    assert_eq!(pushed.id.first_seq, 1, "not the batch past its age limit");
    drop(rx);
    feed.await.unwrap();
    // a stream's own retention holds for a read just the same, and none means all is kept
    assert_eq!(batches(&node, &cursor("named")).await, [0u64; 0]);
    assert_eq!(batches(&node, &cursor("free")).await, [0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_trims_a_class_s_streams_in_ram_and_loads_no_idle_one() {
    // Why: a class may have millions of streams, most of them idle on disk. A pass must
    // cost nothing per idle stream, and still hold every stream being written to its
    // class's bytes.
    let d = tempfile::tempdir().unwrap();
    let small = StreamConfig {
        retention_bytes: Some(1_000),
        ..Default::default()
    };
    let mut c = config(&d, &[("s/*", small)]);
    (c.dormant_after_ms, c.hot_streams_bytes) = (0, 0);
    let node = Node::open(c).await.unwrap();
    write(&node, "s/idle", 0, 100).await;
    for seq in 0..8 {
        write(&node, "filler", seq, 5_000).await;
    }
    node.apply_retention().await.unwrap();
    let loads = node.store.hot_stats().loads;
    for seq in 0..4 {
        write(&node, "s/busy", seq, 400).await;
    }
    node.apply_retention().await.unwrap();
    assert_eq!(
        node.store.hot_stats().loads,
        loads,
        "the idle stream stayed on disk"
    );
    let held = node.store.stream_bytes("s/busy");
    assert!(
        held <= 1_000 && held > 400,
        "within its class's bytes: {held}"
    );
    let idle = Batch::encode(&log("s/idle"), 0, &[(0, &[0u8; 100][..])]).unwrap();
    assert_eq!(node.store.stream_bytes("s/idle"), idle.len() as u64, "kept");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segment_whose_index_does_not_read_goes_with_the_cap_as_before_classes() {
    // Why: the cap protects the disk. The cleaner reads a segment's index for the class
    // streams in it; an index that does not read must not fail the pass (every later pass
    // would fail at it too): what that segment holds is not copied and goes with it.
    let d = tempfile::tempdir().unwrap();
    let all = StreamConfig {
        retention_bytes: Some(1 << 30),
        ..Default::default()
    };
    let mut c = config(&d, &[("s/*", all)]);
    let cap = 3 * (16 << 10);
    (c.retention_bytes, c.tail_cache_bytes) = (Some(cap), 0);
    let node = Node::open(c).await.unwrap();
    for seq in 0..40 {
        write(&node, "s/1", seq, 3_000).await;
    }
    node.wal.wait_index();
    for e in std::fs::read_dir(d.path().join("log")).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "idx") {
            std::fs::File::options()
                .write(true)
                .open(p)
                .unwrap()
                .set_len(0)
                .unwrap();
        }
    }
    for _ in 0..2 {
        node.apply_retention().await.unwrap();
    }
    let bytes = node.wal.stats.log_bytes.load(Ordering::Relaxed);
    assert!(bytes <= cap, "log {bytes} over the cap {cap}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_cap_cuts_no_owned_stream_past_its_checkpoint_and_goes_on_to_others() {
    // Why: a checkpoint suspends its stream's own retention, so an owned stream grows until
    // it is the node's biggest; the cap's cut that then took its checkpoint would leave the
    // node's copy advertising one it no longer holds (F1-4, model rule `keep_checkpoint`).
    // The cut stops at the checkpoint and goes on to the other streams.
    let d = tempfile::tempdir().unwrap();
    let all = StreamConfig {
        retention_bytes: Some(1 << 30),
        ..Default::default()
    };
    let mut c = config(&d, &[("own", all.clone()), ("other", all)]);
    c.retention_bytes = Some(4 * (16 << 10));
    let node = Node::open(c).await.unwrap();
    node.store.keep("own", Some(10));
    for seq in 0..40 {
        for s in ["own", "other"] {
            write(&node, s, seq, 3_000).await;
        }
        node.apply_retention().await.unwrap();
    }
    // (u64::MAX: none left, the other stream cut to its end)
    let first = |s| (node.store.ids(&log(s), 0, 1).unwrap().first()).map_or(u64::MAX, |x| x.0);
    assert_eq!(first("own"), 10, "the cut stopped at the checkpoint");
    assert!(
        first("other") > 10,
        "and cut the other stream: from {}",
        first("other")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_one_pass_the_cap_goes_on_past_an_owned_stream_it_cannot_cut() {
    // Why: an owned stream whose checkpoint keeps all it holds stays the node's biggest
    // after the cap has cut what it may; the pass goes on to the next stream then, not
    // stop (a mutant of the fall-through that broke off the pass was missed: the test above
    // spreads its cuts over 40 passes).
    let d = tempfile::tempdir().unwrap();
    let all = StreamConfig {
        retention_bytes: Some(1 << 30),
        ..Default::default()
    };
    let mut c = config(&d, &[("own", all.clone()), ("other", all)]);
    c.retention_bytes = Some(4 * (16 << 10));
    let node = Node::open(c).await.unwrap();
    node.store.keep("own", Some(0));
    for seq in 0..40 {
        write(&node, "own", seq, 3_000).await;
    }
    for seq in 0..16 {
        write(&node, "other", seq, 3_000).await;
    }
    node.apply_retention().await.unwrap();
    let first = |s| node.store.ids(&log(s), 0, 1).unwrap().first().map(|x| x.0);
    assert_eq!(first("own"), Some(0), "the checkpoint keeps it whole");
    assert_ne!(
        first("other"),
        Some(0),
        "the same pass cut the other stream"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_cap_s_forced_cuts_of_a_class_are_one_series() {
    // Why: a metric labelled by stream grows without bound with a stream per session. What
    // the node cap cuts from streams that still retained it is counted under their class.
    let d = tempfile::tempdir().unwrap();
    let all = StreamConfig {
        retention_bytes: Some(1 << 30),
        ..Default::default()
    };
    let mut c = config(&d, &[("s/*", all.clone()), ("named", all)]);
    c.retention_bytes = Some(4 * (16 << 10));
    let node = Node::open(c).await.unwrap();
    for seq in 0..40 {
        for s in ["s/1", "s/2", "named"] {
            write(&node, s, seq, 3_000).await;
        }
        node.apply_retention().await.unwrap();
    }
    let forced: Vec<String> = node.forced.lock().keys().cloned().collect();
    assert_eq!(forced, ["named", "s/*"]);
    assert!(node.forced.lock().values().all(|&n| n > 0 && n < 120));
    assert!(
        node.metrics()
            .contains("icecore_retention_forced_total{stream=\"s/*\"}")
    );
}

proptest! {
    /// Why (Placement rule `own_end`, `MC_move_end_passed_on`): a node that passes a read on
    /// must not take the other node's "nothing more" for its reader's end, and must pass on
    /// every answer that holds a batch. An answer holds none exactly when it is a plain read
    /// of no bytes or a timed read of no times; any other kind is no read's answer.
    #[test]
    fn a_read_s_answer_holds_no_batch_exactly_when_it_carries_none(
        times in prop::collection::vec(any::<u64>(), 0..4),
        req in any::<u64>(),
    ) {
        let batches: Vec<u8> = times.iter().flat_map(|_| [1, 0, 0, 0, 7]).collect();
        let none = times.is_empty();
        let timed = Frame::new(Kind::TimedBatches, req, encode_timed_batches(&times, &batches));
        prop_assert_eq!(rpc::no_batches(&timed), none);
        let plain = Frame::new(Kind::Batches, req, Bytes::from(batches));
        prop_assert_eq!(rpc::no_batches(&plain), none);
        prop_assert!(!rpc::no_batches(&Frame::new(Kind::Control, req, Bytes::new())));
    }
}
