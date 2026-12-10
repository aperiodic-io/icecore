use super::*;
use proptest::prelude::*;

fn batch(log: &LogId, seq: u64) -> Bytes {
    Batch::encode(log, seq, &[(seq, &[seq as u8; 30][..])]).unwrap()
}

/// Why: a live feed sends each writer log in sequence, so a batch that lands before its
/// predecessor waits. It used to wait as the batch itself, in every feed of its stream; now
/// a feed holds its sequences and names what is due. Whatever order a log's batches land
/// in, before the feed began or after, the feed must name each batch from where it joined
/// exactly once, in sequence, as soon as its predecessors are here, and nothing below
/// where it joined: a batch named twice is a duplicate on the client, one never named
/// stalls its log there for good.
fn run(order: Vec<usize>, before: usize, again: Vec<usize>) -> Result<(), TestCaseError> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
        c.segment_size = 1 << 20;
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let n = order.len();
        let before = before.min(n);
        for &seq in &order[..before] {
            prop_assert!(node.append(1, batch(&log, seq as u64)).await.is_success());
        }
        // the feed begins: it joins the log at the end of what is here in sequence
        let (start, mut next) = node.store.live_start(Some("s"));
        let joined = next.get(&log).copied().unwrap_or(0);
        let mut held = HashMap::new();
        let (mut here, mut sent) = (vec![false; n], vec![]);
        for &seq in &order[..before] {
            here[seq] = true;
        }
        let mut offer = |seq: usize, sent: &mut Vec<u64>| {
            let b = Batch::parse(batch(&log, seq as u64)).unwrap();
            let end = b.end_seq();
            let (b, then) = node.in_log_order(
                start,
                &mut next,
                &mut held,
                b.id.log,
                b.id.first_seq,
                end,
                b.bytes,
            );
            sent.extend(b.iter().map(|_| seq as u64));
            sent.extend(then.iter().map(|id| id.first_seq));
            // what it names is in the log to be read
            for id in then {
                assert!(node.store.get(&id).is_some(), "{id:?}");
            }
        };
        for (i, &seq) in order[before..].iter().enumerate() {
            prop_assert!(node.append(1, batch(&log, seq as u64)).await.is_success());
            here[seq] = true;
            offer(seq, &mut sent);
            // (a batch the log holds twice, or copied forward, comes by again)
            if let Some(&old) = again.get(i).filter(|&&old| here[old % n]) {
                offer(old % n, &mut sent);
            }
            // the reference: from where it joined, as far as the log is in sequence
            let upto = (joined as usize..n).find(|&s| !here[s]).unwrap_or(n) as u64;
            // (a batch that landed again while held is named once it is due, once)
            let want: Vec<u64> = (joined..upto.max(joined)).collect();
            prop_assert_eq!(&sent, &want, "after {} landed", seq);
        }
        // nothing is held once the log is whole
        prop_assert!(held.is_empty(), "{:?}", held);
        Ok(())
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn a_live_feed_names_each_batch_once_in_sequence_whatever_order_they_land_in(
        order in Just((0..7usize).collect::<Vec<_>>()).prop_shuffle(),
        before in 0usize..7,
        again in prop::collection::vec(0usize..7, 0..7),
    ) {
        run(order, before, again)?;
    }
}

/// The paths the shuffles reach now and then: nothing before the feed, a gap before it, a
/// batch below where it joined, and the whole log in reverse.
#[test]
fn the_feed_s_rare_orders() {
    run(vec![0, 1, 2, 3], 0, vec![]).unwrap();
    run(vec![2, 0, 1, 3], 1, vec![]).unwrap();
    run(vec![0, 1, 2, 3], 2, vec![0, 1, 0]).unwrap();
    run(vec![6, 5, 4, 3, 2, 1, 0], 3, vec![6, 5]).unwrap();
}

/// Why: a connection's room is what a reader that stops reading costs, and what its
/// requests share while it reads. Two of the largest answers and a feed's read-ahead fit in
/// it at once (a smaller one would serve a connection's reads one by one), and a hello is
/// far below a frame.
#[test]
fn a_connection_s_room_fits_two_of_the_largest_answers_and_a_feed_s_read() {
    let largest = [
        Control::Status,
        Control::Fetch { ids: vec![] },
        Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: u32::MAX,
            times: false,
        },
    ];
    let largest = largest.iter().map(answer_bound).max().unwrap();
    assert_eq!(largest, MAX_FRAME_BYTES);
    assert!(CONN_OUT_BYTES >= 2 * largest + FEED_READ);
    assert!(CONN_OUT_BYTES >= 2 * largest + CURSOR_FEED_READ);
    assert_eq!(CONN_OUT_BYTES, 64 << 20, "what a stalled reader costs");
    assert_eq!(FEED_READ, (1 << 20) + MAX_BATCH_BYTES);
    assert_eq!(CURSOR_FEED_CHUNK, 4 << 20);
    assert_eq!(CURSOR_FEED_READ, CURSOR_FEED_CHUNK + MAX_BATCH_BYTES);
    assert_eq!(MAX_HELLO_BYTES, 64 << 10);
    // a small read reserves what it asks for and the one batch that may pass it
    let small = Control::ReadCursor {
        stream: "s".into(),
        cursor: vec![],
        max_bytes: 1000,
        times: false,
    };
    assert_eq!(answer_bound(&small), 1000 + MAX_BATCH_BYTES);
    let commit = Control::Commit {
        group: "g".into(),
        stream: "s".into(),
        cursor: vec![],
        generation: 0,
    };
    assert_eq!(answer_bound(&commit), 0);
    // within a pass: an eighth over the budget, or over what could not leave last time
    assert_eq!(relief_due(80, 0), 90);
    assert_eq!(relief_due(80, 200), 210);
    assert_eq!(relief_due(0, 0), 0);
    // between passes: every 100 ms, every second once none could leave
    assert_eq!([None, Some(0), Some(3)].map(relief_wait), [100, 1000, 100]);
}

/// Why: `relieve` writes a checkpoint, and so does a retention pass: two at once could
/// write the older one last. While a pass is under way `relieve` leaves it alone (the pass
/// ends with an eviction of its own), and looks once it is over.
#[tokio::test]
async fn relief_leaves_a_pass_under_way_alone() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
    c.hot_streams_bytes = 0;
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    assert!(node.append(1, batch(&log, 0)).await.is_success());
    let pass = node.pass.lock().await;
    assert_eq!(node.relieve().await.unwrap(), None);
    drop(pass);
    // over the budget, and its one stream cannot leave: its batch is in the active
    // segment, which holds too little to be worth sealing
    assert_eq!(node.relieve().await.unwrap(), Some(0));
    assert_eq!(node.store.hot_stats().hot, 1);
}

/// Why: a stream stays in RAM while a batch of it is in the active segment, and the
/// segment fills only with appends. A node that takes one small batch for each of many
/// new streams held them all, whatever its budget said, until the segment was full
/// (docs/MEMORY.md, finding 5): a tenant could run a node out of memory with a few
/// megabytes. Over the budget, the node seals the segment early, so the streams leave;
/// every batch is still served, and a segment that holds little is left alone.
/// Why: relief writes the store's checkpoint and moves streams out of RAM by it; a fenced
/// node changes nothing on its disk until it restarts (an earlier change's review), its streams stay.
#[tokio::test]
async fn a_fenced_node_s_relief_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
    (c.segment_size, c.hot_streams_bytes) = (1 << 20, 64 << 10);
    let node = Node::open(c).await.unwrap();
    for i in 0..400 {
        let log = LogId {
            stream: format!("tenant/session-{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        assert!(node.append(1, batch(&log, 0)).await.is_success());
    }
    let hot = node.store.hot_bytes();
    node.wal.fatal.store(true, Ordering::Release);
    assert_eq!(node.relieve().await.unwrap(), None);
    assert_eq!(node.store.hot_bytes(), hot);
}

#[tokio::test]
async fn relief_seals_the_active_segment_so_that_its_streams_can_leave() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
    (c.segment_size, c.hot_streams_bytes) = (1 << 20, 64 << 10);
    let node = Node::open(c).await.unwrap();
    let log = |i: usize| LogId {
        stream: format!("tenant/session-{i}"),
        writer: "w".into(),
        epoch: 1,
    };
    // one batch each: 400 streams cost about ten times the budget
    for i in 0..400 {
        assert!(node.append(1, batch(&log(i), 0)).await.is_success());
    }
    let segments = node.wal.stats.segments.load(Ordering::Relaxed);
    assert!(
        node.store.over(8 * (64 << 10)),
        "{}",
        node.store.hot_bytes()
    );
    let left = node.relieve().await.unwrap();
    assert!(left.is_some_and(|n| n > 300), "{left:?}");
    assert!(!node.store.over(64 << 10), "{}", node.store.hot_bytes());
    assert_eq!(
        node.wal.stats.segments.load(Ordering::Relaxed),
        segments + 1
    );
    assert_eq!(node.relieve().await.unwrap(), None, "under the budget");
    for i in 0..400 {
        assert_eq!(
            node.store.ids(&log(i), 0, 10).unwrap().len(),
            1,
            "stream {i}"
        );
    }
    // the next streams go into the new segment, and leave the same way
    for i in 400..800 {
        assert!(node.append(1, batch(&log(i), 0)).await.is_success());
    }
    assert!(node.relieve().await.unwrap().is_some_and(|n| n > 300));
    assert_eq!(
        node.wal.stats.segments.load(Ordering::Relaxed),
        segments + 2
    );
}

/// Why: an early seal makes a segment, and a log holds a bounded number of them (its
/// manifest). A seal for every few batches would run a node to that bound on a trickle of
/// new streams: the active segment is sealed early only once it holds a 64th of a segment
/// (at most 16 MiB).
#[tokio::test]
async fn relief_leaves_an_active_segment_that_holds_little_alone() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
    (c.segment_size, c.hot_streams_bytes) = (1 << 20, 0);
    let node = Node::open(c).await.unwrap();
    let log = |i: usize| LogId {
        stream: format!("tenant/session-{i}"),
        writer: "w".into(),
        epoch: 1,
    };
    for i in 0..10 {
        assert!(node.append(1, batch(&log(i), 0)).await.is_success());
    }
    assert!(node.wal.active_bytes() < (1 << 20) / 64);
    // (a seal waits for a spare segment: one is ready, so only the size keeps it unsealed.
    // It is made in the background, and waited for without a bound: a loaded runner's disk
    // took over 5 s, `sealed`)
    while !node.wal.spare_ready() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let segments = node.wal.stats.segments.load(Ordering::Relaxed);
    assert_eq!(node.relieve().await.unwrap(), Some(0));
    let now = node.wal.stats.segments.load(Ordering::Relaxed);
    assert_eq!(now, segments, "not sealed");
}

/// Why: early seals make segments, and a log holds a bounded number of them (its
/// manifest). At that bound the node cannot make room by sealing, so it stops taking
/// streams it would have to bring into RAM, with the answer a client retries, and goes
/// on taking appends to the streams it has in RAM: nothing acknowledged is at risk, and
/// the node is not killed for a tenant's new streams.
#[tokio::test]
async fn at_the_bound_of_early_seals_new_streams_wait_and_streams_in_ram_are_served() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
    (c.segment_size, c.hot_streams_bytes) = (1 << 20, 64 << 10);
    let node = Node::open(c).await.unwrap();
    node.early_seals.store(0, Ordering::Relaxed);
    let log = |i: usize| LogId {
        stream: format!("tenant/session-{i}"),
        writer: "w".into(),
        epoch: 1,
    };
    for i in 0..400 {
        assert!(node.append(1, batch(&log(i), 0)).await.is_success());
    }
    let segments = node.wal.stats.segments.load(Ordering::Relaxed);
    assert_eq!(node.relieve().await.unwrap(), Some(0));
    assert_eq!(
        node.wal.stats.segments.load(Ordering::Relaxed),
        segments,
        "not sealed"
    );
    let append = |l: LogId, seq| {
        let body = encode_append(1, &batch(&l, seq));
        let node = node.clone();
        async move {
            let f = Frame::new(Kind::Append, 1, body);
            let r = node.handle(f, Ident::Client).await;
            parse_frame_ack(&r.unwrap()).unwrap().status
        }
    };
    assert_eq!(
        append(log(1000), 0).await,
        AckStatus::Unknown,
        "a new stream"
    );
    assert!(node.store.ids(&log(1000), 0, 10).unwrap().is_empty());
    assert_eq!(append(log(7), 1).await, AckStatus::Ok, "a stream in RAM");
    // once there is room again, new streams are taken
    node.early_seals.store(1000, Ordering::Relaxed);
    assert!(node.relieve().await.unwrap().is_some_and(|n| n > 300));
    assert_eq!(append(log(1000), 0).await, AckStatus::Ok);
}

/// Why: the node stops taking new streams only while it is over its budget with no room
/// to make. Once it is under the budget again, by a retention pass or anything else, a
/// relief that finds nothing to do must say so, or new streams wait for ever.
#[tokio::test]
async fn new_streams_are_taken_again_once_the_node_is_under_its_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
    (c.segment_size, c.hot_streams_bytes) = (1 << 20, 64 << 10);
    let node = Node::open(c).await.unwrap();
    node.early_seals.store(0, Ordering::Relaxed);
    let log = |i: usize| LogId {
        stream: format!("tenant/session-{i}"),
        writer: "w".into(),
        epoch: 1,
    };
    for i in 0..400 {
        assert!(node.append(1, batch(&log(i), 0)).await.is_success());
    }
    assert_eq!(node.relieve().await.unwrap(), Some(0));
    assert!(node.metrics().contains("icecore_streams_crowded 1\n"));
    // room made without a relief: the segment sealed, then a retention pass
    node.wal.seal_when_ready().await.unwrap();
    node.retention_pass(crate::store::now_ms()).await.unwrap();
    assert_eq!(node.relieve().await.unwrap(), None, "under the budget");
    assert!(node.metrics().contains("icecore_streams_crowded 0\n"));
    let body = encode_append(1, &batch(&log(1001), 0));
    let r = node
        .handle(Frame::new(Kind::Append, 1, body), Ident::Client)
        .await;
    assert_eq!(parse_frame_ack(&r.unwrap()).unwrap().status, AckStatus::Ok);
}
