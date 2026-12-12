use super::*;
use proptest::prelude::*;

async fn open_node(
    dir: &tempfile::TempDir,
    dedup: bool,
    streams: &[(&str, StreamConfig)],
) -> Arc<LocalNode> {
    let mut cfg = NodeConfig::single(0, "a", dir.path().to_path_buf(), "tok".into());
    cfg.flush_delay_ms = 60_000;
    cfg.flush_bytes = 1 << 30;
    // (write caching fallocates its spare segments: small ones, or a CI runner's disk fills)
    cfg.segment_size = 1 << 20;
    cfg.dedup_window_ms = dedup.then_some(300_000);
    for (name, sc) in streams {
        cfg.streams.insert((*name).into(), sc.clone());
    }
    LocalNode::open_with(cfg, Arc::default(), true)
        .await
        .unwrap()
}

fn sub_frame(stream: &str, cursor: WireCursor, req_id: u64) -> Frame {
    let sub = Subscribe {
        stream: stream.into(),
        cursor,
    };
    Frame::new(
        Kind::Subscribe,
        req_id,
        serde_json::to_vec(&sub).unwrap().into(),
    )
}

fn make_batch(stream: &str, writer: &str, epoch: u64, seq: u64, payload: &[u8]) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch,
    };
    Batch::encode(&log, seq, &[(seq * 1000, payload)]).unwrap()
}

fn make_keyed_batch(
    stream: &str,
    writer: &str,
    epoch: u64,
    seq: u64,
    key: &[u8],
    payload: &[u8],
) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch,
    };
    Batch::encode_keyed(&log, seq, &[(seq * 1000, key, payload)]).unwrap()
}

async fn recv_confirm(rx: &mut mpsc::Receiver<Frame>) {
    let f = rx.recv().await.expect("confirm frame");
    assert_eq!(f.kind, Kind::Push);
    assert!(f.body.is_empty(), "confirm frame must be empty");
}

/// Waits until a feed has parked more often than `since` (`feed_idles`): caught up, its reads
/// done, and on the direct-multicast ring.
async fn parked(node: &LocalNode, since: u64) {
    let deadline = crate::clock::tokio_now() + Duration::from_secs(30);
    while node.feed_idles.load(Ordering::Relaxed) <= since {
        assert!(
            crate::clock::tokio_now() < deadline,
            "the feed never parked"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn recv_batch(rx: &mut mpsc::Receiver<Frame>) -> Batch {
    let f = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for push")
        .expect("feed closed unexpectedly");
    assert_eq!(
        f.kind,
        Kind::Push,
        "expected Push, got {:?}: {:?}",
        f.kind,
        f.body
    );
    Batch::parse(f.body).unwrap()
}

/// Why: caught-up `cursor_feed` subscribers must receive newly contiguous batches via direct
/// multicast identically with dedup OFF and dedup ON (receiving rewritten tombstone batches when
/// dedup drops duplicates), while a slow subscriber that lags past `LIVE_BROADCAST_CAP` must
/// fall back to `Store` and receive every batch in order with zero loss and zero duplicates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_multicast_delivers_identically_with_dedup_off_and_on_and_recovers_lag() {
    for dedup in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let node = open_node(&dir, dedup, &[]).await;

        // Two fast subscribers and one slow subscriber (tiny channel, not drained until later).
        let (tx1, mut rx1) = mpsc::channel(64);
        let (tx2, mut rx2) = mpsc::channel(64);
        let (tx_slow, mut rx_slow) = mpsc::channel(2);

        let f1 = tokio::spawn(node.clone().push_loop(
            sub_frame("s", vec![], 1),
            Ident::Client,
            tx1,
        ));
        let f2 = tokio::spawn(node.clone().push_loop(
            sub_frame("s", vec![], 2),
            Ident::Client,
            tx2,
        ));
        let fs = tokio::spawn(node.clone().push_loop(
            sub_frame("s", vec![], 3),
            Ident::Client,
            tx_slow,
        ));

        recv_confirm(&mut rx1).await;
        recv_confirm(&mut rx2).await;
        recv_confirm(&mut rx_slow).await;

        let total = (crate::store::LIVE_BROADCAST_CAP + 20) as u64;
        let mut expected_kept = Vec::new();
        for seq in 0..total {
            // With dedup ON, every 3rd event reuses the previous key so it becomes a tombstone.
            let raw = if dedup {
                let key = format!("k{}", seq - (seq % 3 == 2) as u64);
                make_keyed_batch("s", "w1", 1, seq, key.as_bytes(), b"payload")
            } else {
                make_batch("s", "w1", 1, seq, b"payload")
            };
            let ack = node.append(1, raw).await;
            assert_eq!(ack.status, AckStatus::Ok);

            let b1 = recv_batch(&mut rx1).await;
            let b2 = recv_batch(&mut rx2).await;
            assert_eq!(b1.id.first_seq, seq);
            assert_eq!(
                b1.bytes, b2.bytes,
                "dedup={dedup}: subscribers diverged at seq {seq}"
            );
            let kept = b1.kept();
            if dedup && seq % 3 == 2 {
                assert_eq!(kept, 0, "duplicate event must be multicast as tombstone");
            } else {
                assert_eq!(kept, 1);
            }
            expected_kept.push((seq, b1.bytes));
        }

        // Now drain the slow subscriber: it lagged past LIVE_BROADCAST_CAP and must catch up
        // from Store with every single batch intact and byte-for-byte identical.
        for (seq, want_bytes) in expected_kept {
            let bs = recv_batch(&mut rx_slow).await;
            assert_eq!(
                bs.id.first_seq, seq,
                "slow subscriber seq mismatch (dedup={dedup})"
            );
            assert_eq!(
                bs.bytes, want_bytes,
                "slow subscriber bytes mismatch (dedup={dedup})"
            );
        }

        drop((rx1, rx2, rx_slow));
        let _ = tokio::join!(f1, f2, fs);
    }
}

/// Why: edge cases on the direct-multicast path must fall back to `Store` or terminate cleanly:
/// - sequence gap (`first_seq != expected`) falls back to `Store` and delivers in order once closed;
/// - already-sent batches (`end_seq <= expected`) and folded epochs are skipped without duplication;
/// - owner logs (`OWNER`) fall back to `Store` and respect `owner_end`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_multicast_handles_gaps_folded_epochs_and_owner_logs() {
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(&dir, false, &[]).await;

    // 1. Sequence gap, folded epoch, and OWNER log on stream "s".
    // Start feed with epoch 2 folded (FOLDED = u64::MAX), so epoch 1 is skipped.
    let init_cursor = vec![("w1".into(), 2, icecore_wire::cursor::FOLDED)];
    let (tx, mut rx) = mpsc::channel(16);
    let feed = tokio::spawn(node.clone().push_loop(
        sub_frame("s", init_cursor, 1),
        Ident::Client,
        tx,
    ));
    recv_confirm(&mut rx).await;

    // Append out-of-order: seq 1 before seq 0 on writer "w2".
    let b1 = make_batch("s", "w2", 1, 1, b"second");
    assert_eq!(node.append(1, b1.clone()).await.status, AckStatus::Ok);
    // Feed must NOT deliver seq 1 yet (gap at 0).
    assert!(
        tokio::time::timeout(Duration::from_millis(50), rx.recv())
            .await
            .is_err()
    );
    // Now append seq 0: feed must deliver 0 then 1 in order.
    let b0 = make_batch("s", "w2", 1, 0, b"first");
    assert_eq!(node.append(1, b0.clone()).await.status, AckStatus::Ok);
    assert_eq!(recv_batch(&mut rx).await.id.first_seq, 0);
    assert_eq!(recv_batch(&mut rx).await.id.first_seq, 1);

    // Late batch on folded epoch 1 of w1 (stored via store_local/repair, bypassing fence):
    // must be skipped by direct multicast (position == FOLDED).
    let old = Batch::parse(make_batch("s", "w1", 1, 0, b"old")).unwrap();
    assert!(matches!(
        node.store_local(&old, false).await,
        Ok(Local::Stored)
    ));
    let b2 = make_batch("s", "w2", 1, 2, b"third");
    assert_eq!(node.append(1, b2).await.status, AckStatus::Ok);
    let got = recv_batch(&mut rx).await;
    assert_eq!(got.id.log.writer, "w2");
    assert_eq!(got.id.first_seq, 2);

    // Owner log batch (`OWNER`) on stream "s": must fall back to Store (respecting owner_end).
    let owner_batch = Batch::parse(make_batch("s", OWNER, 1, 0, b"owned")).unwrap();
    assert!(matches!(
        node.store_local(&owner_batch, true).await,
        Ok(Local::Stored)
    ));
    let b3 = make_batch("s", "w2", 1, 3, b"fourth");
    assert_eq!(node.append(1, b3).await.status, AckStatus::Ok);
    let got = recv_batch(&mut rx).await;
    assert_eq!(got.id.log.writer, "w2");
    assert_eq!(got.id.first_seq, 3);

    drop(rx);
    let _ = feed.await;
}

/// Custom `Ext` whose `holds` and `scope` can be flipped dynamically while a feed is parked on
/// the direct-multicast path.
struct ToggleExt {
    held: AtomicBool,
    allowed: AtomicBool,
}

impl ext::Ext for ToggleExt {
    fn domain(&self) -> String {
        "a".into()
    }
    fn members(&self) -> Vec<u32> {
        vec![0]
    }
    fn peer_owner(self: Arc<Self>, _: u32, _: Control) -> BoxFuture<'static, Result<Frame>> {
        Box::pin(async { anyhow::bail!("no peers") })
    }
    fn holds(&self, _: &str) -> bool {
        self.held.load(Ordering::Acquire)
    }
    fn majority(&self) -> u8 {
        1
    }
    fn append(self: Arc<Self>, _: u8, _: Bytes) -> BoxFuture<'static, Ack> {
        Box::pin(async {
            Ack {
                status: AckStatus::Ok,
                copies: 1,
                nodes: 1,
                crc: 0,
            }
        })
    }
    fn streams(
        self: Arc<Self>,
        _: (String, String, u32),
        here: (Vec<String>, bool),
    ) -> BoxFuture<'static, Result<(Vec<String>, bool)>> {
        Box::pin(async move { Ok(here) })
    }
    fn durable(&self, _: &Batch) {}
    fn retained(&self) {}
    fn class(&self, _: &str) -> Option<StreamConfig> {
        None
    }
    fn class_unknown(&self, _: &str) -> bool {
        false
    }
    fn passes_on(&self, _: Ident, _: &str) -> bool {
        false
    }
    fn peer_holds(&self, _: u32, _: &str) -> bool {
        true
    }
    fn forward(
        self: Arc<Self>,
        _: String,
        _: Kind,
        _: Bytes,
        _: bool,
    ) -> BoxFuture<'static, Result<Frame>> {
        Box::pin(async { bail!("unused") })
    }
    fn relay_feed(
        self: Arc<Self>,
        _: String,
        _: Frame,
        _: Ident,
        _: Out,
    ) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
    fn relay_many(
        self: Arc<Self>,
        _: u64,
        _: Ident,
        _: Out,
        _: mpsc::Receiver<SubscribeMany>,
    ) -> BoxFuture<'static, Option<String>> {
        Box::pin(async { None })
    }
    fn key(&self, _: &str) -> Option<Ident> {
        None
    }
    fn scope(&self, _: &Presented) -> Option<Scope> {
        self.allowed.load(Ordering::Acquire).then(|| Scope {
            prefix: "s".into(),
            read: true,
            write: true,
            class: Default::default(),
        })
    }
    fn admit_rate(self: Arc<Self>, _: String, _: u64, _: u64) -> BoxFuture<'static, Option<u64>> {
        Box::pin(async { Some(0) })
    }
    fn replicate(
        self: Arc<Self>,
        _: Bytes,
        _: bool,
        _: (u32, u64),
        _: Option<u64>,
    ) -> BoxFuture<'static, Ack> {
        Box::pin(async {
            Ack {
                status: AckStatus::Ok,
                copies: 1,
                nodes: 1,
                crc: 0,
            }
        })
    }
    fn raft(self: Arc<Self>, _: u32, _: Bytes) -> BoxFuture<'static, Result<Bytes>> {
        Box::pin(async { Ok(Bytes::new()) })
    }
    fn control(self: Arc<Self>, _: Control, _: Ident) -> BoxFuture<'static, Result<ControlResp>> {
        Box::pin(async { bail!("unused") })
    }
    fn restore(self: Arc<Self>, _: BatchId, _: u64) -> BoxFuture<'static, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn replaced(&self, _: &LogId, _: u64) {}
    fn metrics(&self, _: &mut String) {}
    fn peer_metrics(&self, _: &mut String) {}
    fn oldest_deleted(&self) -> Option<u64> {
        None
    }
}

/// Why: a feed on the direct-multicast path must still enforce `holds(stream)` and key
/// revocation (`feed_goes_on`) before sending a multicast batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_multicast_enforces_holds_and_key_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(&dir, false, &[]).await;
    let ext: Arc<ToggleExt> = Arc::new(ToggleExt {
        held: AtomicBool::new(true),
        allowed: AtomicBool::new(true),
    });
    let ext_dyn: Arc<dyn ext::Ext> = ext.clone();
    node.ext.set(Arc::downgrade(&ext_dyn)).unwrap();

    // 1. Key revoked while parked on direct multicast.
    let key = Ident::Key(Presented {
        tenant: ([0; 32], 0),
        key: ([0; 32], 0),
        digest: [0; 32],
    });
    let (tx1, mut rx1) = mpsc::channel(16);
    let f1 = tokio::spawn(node.clone().push_loop(sub_frame("s", vec![], 1), key, tx1));
    recv_confirm(&mut rx1).await;
    // (parked, past its first read: a batch that lands before it reads goes out with that read,
    // read before the key was refused, `feed_goes_on`; CI: a Push, not the Error)
    parked(&node, 0).await;

    ext.allowed.store(false, Ordering::Release);
    let b0 = Batch::parse(make_batch("s", "w1", 1, 0, b"a")).unwrap();
    assert!(matches!(
        node.store_local(&b0, true).await,
        Ok(Local::Stored)
    ));
    let err1 = rx1.recv().await.expect("error frame on revoked key");
    assert_eq!(err1.kind, Kind::Error);
    let _ = f1.await;

    // 2. Stream no longer held while parked on direct multicast.
    ext.allowed.store(true, Ordering::Release);
    // (counted before it opens: it can park on its own before the test reads b0)
    let idles = node.feed_idles.load(Ordering::Relaxed);
    let (tx2, mut rx2) = mpsc::channel(16);
    let f2 = tokio::spawn(
        node.clone()
            .push_loop(sub_frame("s", vec![], 2), Ident::Client, tx2),
    );
    recv_confirm(&mut rx2).await;
    // Drain b0 so feed is caught up and parked in direct-multicast loop.
    assert_eq!(recv_batch(&mut rx2).await.id.first_seq, 0);
    parked(&node, idles).await;

    ext.held.store(false, Ordering::Release);
    let b1 = Batch::parse(make_batch("s", "w1", 1, 1, b"b")).unwrap();
    assert!(matches!(
        node.store_local(&b1, true).await,
        Ok(Local::Stored)
    ));
    let err2 = rx2.recv().await.expect("error frame when stream not held");
    assert_eq!(err2.kind, Kind::Error);
    let _ = f2.await;
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// Why: under any interleaving of multi-writer appends (including out-of-order sequences and
    /// dedup on/off), a caught-up live feed using direct multicast must deliver the exact same
    /// per-writer sequence of batches as a fresh `Store::read_cursor` read.
    #[test]
    fn direct_multicast_matches_store_read_cursor_across_writers(
        dedup in any::<bool>(),
        ops in prop::collection::vec((0usize..2, 0u64..4), 1..20),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let node = open_node(&dir, dedup, &[]).await;
            let (tx, mut rx) = mpsc::channel(64);
            let feed = tokio::spawn(node.clone().push_loop(
                sub_frame("s", vec![], 1),
                Ident::Client,
                tx,
            ));
            recv_confirm(&mut rx).await;

            let mut seen_seq = [std::collections::BTreeSet::new(), std::collections::BTreeSet::new()];
            for (w, seq) in ops {
                if !seen_seq[w].insert(seq) {
                    continue;
                }
                let writer = if w == 0 { "w0" } else { "w1" };
                let raw = if dedup {
                    let key = format!("k{}", seq % 2);
                    make_keyed_batch("s", writer, 1, seq, key.as_bytes(), b"v")
                } else {
                    make_batch("s", writer, 1, seq, b"v")
                };
                assert_eq!(node.append(1, raw).await.status, AckStatus::Ok);
            }
            // Close any gaps so every written sequence is readable.
            for (w, set) in seen_seq.iter().enumerate() {
                let max = set.iter().next_back().copied();
                if let Some(m) = max {
                    let writer = if w == 0 { "w0" } else { "w1" };
                    for seq in 0..=m {
                        if !set.contains(&seq) {
                            let raw = make_batch("s", writer, 1, seq, b"fill");
                            assert_eq!(node.append(1, raw).await.status, AckStatus::Ok);
                        }
                    }
                }
            }

            let mut ref_cursor = Cursor::new();
            let mut want_batches = Vec::new();
            loop {
                let (chunk, next) = node.store.read_cursor("s", &ref_cursor, 1 << 20).unwrap();
                if chunk.is_empty() {
                    break;
                }
                want_batches.extend(chunk);
                ref_cursor = next;
            }
            let mut got_by_writer: HashMap<String, Vec<(u64, Bytes)>> = HashMap::new();
            for _ in 0..want_batches.len() {
                let b = recv_batch(&mut rx).await;
                got_by_writer
                    .entry(b.id.log.writer.clone())
                    .or_default()
                    .push((b.id.first_seq, b.bytes));
            }
            let mut want_by_writer: HashMap<String, Vec<(u64, Bytes)>> = HashMap::new();
            for raw in want_batches {
                let b = Batch::parse(raw).unwrap();
                want_by_writer
                    .entry(b.id.log.writer.clone())
                    .or_default()
                    .push((b.id.first_seq, b.bytes));
            }
            assert_eq!(got_by_writer, want_by_writer);
            drop(rx);
            let _ = feed.await;
        });
    }
}

/// Why: a feed serves the bytes the node holds, never ones it gave up: a batch replaced by a
/// majority's bytes (`replace_with`) after it was multicast, while a slow feed had it waiting in
/// its ring, reaches the feed as replaced, as a read of the store gives it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_feed_sends_a_batch_replaced_since_its_multicast_as_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(&dir, false, &[]).await;
    // (one frame queued: seq 1 fills it, seq 2 waits to be sent, 3 waits in the ring)
    let (tx, mut rx) = mpsc::channel(1);
    let feed = tokio::spawn(
        node.clone()
            .push_loop(sub_frame("s", vec![], 1), Ident::Client, tx),
    );
    recv_confirm(&mut rx).await;
    let append = |seq| node.append(1, make_batch("s", "w1", 1, seq, b"ours"));
    assert_eq!(append(0).await.status, AckStatus::Ok);
    let first = recv_batch(&mut rx).await;
    assert_eq!(first.id.first_seq, 0);
    let mut sent = first.bytes.len() as u64;
    // (caught up, on its ring: a read of the store ahead of its sends is the store's own window)
    tokio::time::sleep(Duration::from_millis(300)).await;
    for seq in 1..4 {
        assert_eq!(append(seq).await.status, AckStatus::Ok);
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let theirs = Batch::parse(make_batch("s", "w1", 1, 3, b"them")).unwrap();
    node.replace_with(&theirs).await.unwrap();
    let mut last = None;
    for seq in 1..4 {
        let b = recv_batch(&mut rx).await;
        assert_eq!(b.id.first_seq, seq);
        sent += b.bytes.len() as u64;
        last = Some(b.bytes);
    }
    assert_eq!(last, Some(theirs.bytes), "the bytes the node gave up");
    // (each counted as read once, from the ring or the store: `/metrics`)
    assert_eq!(node.per_stream.lock()["*"].read_bytes, sent);
    drop(rx);
    let _ = feed.await;
}

/// Why (an earlier change with an earlier change, the LivePush model's `CapEach`): a caught-up feed takes a writer log's
/// next batch from the ring when it starts where the feed is, but a batch contested since
/// (`contest`, which wakes nothing) caps its log for readers: what follows it is read by no
/// one until it is settled. Without `owner_end`'s check on a batch from the ring, the feed
/// pushed batch 2 past the contested batch 1 (which it had before the conflict was known: the
/// one-round-trip window).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caught_up_feed_holds_a_batch_past_a_contested_one_until_it_is_settled() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = NodeConfig::single(0, "a", dir.path().to_path_buf(), "tok".into());
    cfg.segment_size = 1 << 20;
    let node = LocalNode::open_with(cfg, Arc::default(), true)
        .await
        .unwrap();
    let (tx, mut rx) = mpsc::channel(64);
    let feed = tokio::spawn(
        node.clone()
            .push_loop(sub_frame("s", vec![], 1), Ident::Client, tx),
    );
    recv_confirm(&mut rx).await;
    let mut batches = vec![];
    for seq in 0..3 {
        batches.push(make_batch("s", "w1", 1, seq, b"payload"));
    }
    for (seq, b) in batches[..2].iter().enumerate() {
        assert_eq!(node.append(1, b.clone()).await.status, AckStatus::Ok);
        assert_eq!(recv_batch(&mut rx).await.id.first_seq, seq as u64);
    }
    let contested = Batch::parse(batches[1].clone()).unwrap();
    node.contest(&contested);
    assert_eq!(
        node.append(1, batches[2].clone()).await.status,
        AckStatus::Ok
    );
    let early = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(
        early.is_err(),
        "pushed past the contested batch: {:?}",
        early.map(|f| f.map(|f| Batch::parse(f.body).map(|b| b.id.first_seq)))
    );
    node.settle(&contested.id);
    assert_eq!(recv_batch(&mut rx).await.id.first_seq, 2);
    let again = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(again.is_err(), "pushed twice");
    feed.abort();
}
