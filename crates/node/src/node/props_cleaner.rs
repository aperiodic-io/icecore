// Most of these tests are of the Enterprise edition; its helpers go unused without it.
#![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]

use super::*;

use proptest::prelude::*;

proptest! {
    /// Why: the node never exceeds its cap because of copying, so what it reserves for a
    /// copy must cover what the copy adds: its records and a segment header for each group
    /// (each may roll the log). Records of just over half a group are the worst case.
    #[test]
    fn what_a_copy_reserves_covers_its_records_and_a_header_per_group(
        costs in prop::collection::vec(1u64..3000, 0..40), limit in 1000u64..4000,
    ) {
        let kept: Vec<Kept> = costs.iter().zip(0..).map(|(&cost, lsn)| Kept { lsn, time: 0, cost }).collect();
        let gs = groups(&kept, limit);
        prop_assert_eq!(gs.concat(), (0..kept.len() as u64).collect::<Vec<_>>(), "all, in order");
        let size = |g: &Vec<u64>| g.iter().map(|&l| costs[l as usize]).sum::<u64>();
        for g in &gs {
            prop_assert!(g.len() == 1 || size(g) <= limit, "a group holds at most `limit`");
        }
        for w in gs.windows(2) {
            let next = costs[w[1][0] as usize];
            prop_assert!(size(&w[0]) + next > limit, "as few groups as fit: the next did not");
        }
        let cost: u64 = costs.iter().sum();
        prop_assert!(copy_bytes(cost, limit) >= cost + icecore_storage::SEG_HEADER * gs.len() as u64);
    }
}

/// Why: before the cap drops segments the pass checkpoints (a restart never needs what they
/// held), and every pass checkpoints at its end. At 50,000 streams each is ~1.1 s of a
/// node's CPU, and a pass that dropped took both. The second covers only what the drop and
/// the moments since changed, which the next pass's checkpoint covers too: a crash before
/// it restarts from the first, as a crash between the drop and the second did
/// (`store::model_dormant`, `Retain` then `Crash`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_checkpoints_once_whether_or_not_the_cap_drops() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    c.retention_bytes = Some(4 * (64 << 10));
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let segments = |node: &Node| {
        let m = node.metrics();
        let l = m
            .lines()
            .find(|l| l.starts_with("icecore_segments "))
            .unwrap();
        l.split(' ').nth(1).unwrap().parse::<u64>().unwrap()
    };
    let mut seq = 0..;
    for (n, drops) in [(50, false), (400, true)] {
        for _ in 0..n {
            let q = seq.next().unwrap();
            let b = Batch::encode(&log, q, &[(q, &[1u8; 1000][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let (was, before) = (segments(&node), node.checkpoints.load(Ordering::Relaxed));
        node.apply_retention().await.unwrap();
        assert_eq!(segments(&node) < was, drops, "the cap drops: {drops}");
        let took = node.checkpoints.load(Ordering::Relaxed) - before;
        assert_eq!(took, 1, "checkpoints of a pass that drops: {drops}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_does_not_bring_back_what_a_stream_s_retention_forgot() {
    // Why: a copy forward puts a stream's older batches in a newer segment than its next
    // ones. When its own retention then forgets both and the cap drops the older segment,
    // only the copies are left on disk. Unless the stream's retention floor survives a
    // restart, they come back below a hole, and a reader from the stream's start stops there.
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    c.retention_bytes = Some(4 * (64 << 10));
    let at = |stream: &str, seq: u64| {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &[1u8; 1000][..])]).unwrap()
    };
    let one = at("low", 0).len() as u64;
    c.streams.insert(
        "low".into(),
        StreamConfig {
            retention_bytes: Some(10 * one),
            ..Default::default()
        },
    );
    let node = Node::open(c.clone()).await.unwrap();
    let mut hs = 0..;
    let mut low = 0..;
    let mut write = async |stream: &str, n: usize| {
        for _ in 0..n {
            let seq = if stream == "low" {
                low.next()
            } else {
                hs.next()
            }
            .unwrap();
            assert!(node.append(1, at(stream, seq)).await.is_success());
        }
    };
    write("low", 5).await;
    write("high", 70).await; // low 0..5 in the oldest segment
    write("low", 5).await;
    write("high", 150).await;
    node.apply_retention().await.unwrap(); // copies low 0..5 forward, past low 5..10
    write("low", 8).await;
    for _ in 0..2 {
        write("high", 60).await;
        // low forgets 0..8; the cap drops the segment of 5..10 (copying 8 and 9)
        node.apply_retention().await.unwrap();
    }
    let read = |node: &Node| {
        let (mut c, mut seqs) = (node.store.cursor_at("low", 0), vec![]);
        loop {
            let (bs, next) = node.store.read_cursor("low", &c, 1 << 20).unwrap();
            if bs.is_empty() {
                return seqs;
            }
            seqs.extend(
                bs.into_iter()
                    .map(|b| Batch::parse(b).unwrap().id.first_seq),
            );
            c = next;
        }
    };
    assert_eq!(read(&node), (8..18).collect::<Vec<_>>());
    drop(node);
    let node = Node::open(c).await.unwrap();
    assert_eq!(read(&node), (8..18).collect::<Vec<_>>(), "after a restart");
}

/// A node whose stream "low" (5 batches) a pass copied forward and never vacated (an
/// error after some copies, a crash after a checkpoint inside them), behind 100 batches
/// of "high"; and the batch of "high" to append next.
async fn copied_and_not_vacated(c: &NodeConfig) -> Arc<Node> {
    let node = Node::open(c.clone()).await.unwrap();
    for seq in 0..5 {
        assert!(
            node.append(1, unvacated_batch("low", seq))
                .await
                .is_success()
        );
    }
    for seq in 0..100 {
        assert!(
            node.append(1, unvacated_batch("high", seq))
                .await
                .is_success()
        );
    }
    node.store.absorb();
    let base = node.wal.retirable(None, None).0[0].base;
    let keep = node.store.retained(&[base], &["low"], 0);
    assert_eq!(keep["low"].len(), 5);
    node.copy_forward(keep, false).await.unwrap();
    node
}

fn unvacated_batch(stream: &str, seq: u64) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::encode(&log, seq, &[(seq, &[1u8; 1000][..])]).unwrap()
}

fn unvacated_config(d: &tempfile::TempDir) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    c.retention_bytes = Some(4 * (64 << 10));
    c.hot_streams_bytes = 0; // every stream that can leaves RAM, in a pass too
    c.streams.insert(
        "low".into(),
        StreamConfig {
            retention_bytes: Some(1 << 20),
            ..Default::default()
        },
    );
    c
}

/// The next pass, past the cap by less than a segment: it drops the old segment only, not
/// the copies' (at 105..110). Then what a cursor from the start reads of "low".
async fn drop_and_read_low(node: &Arc<Node>) -> Vec<u64> {
    for seq in 100..270 {
        assert!(
            node.append(1, unvacated_batch("high", seq))
                .await
                .is_success()
        );
    }
    node.store.absorb();
    node.checkpoint().await.unwrap();
    node.store.evict(
        crate::store::Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(!node.store.in_ram("low"));
    node.apply_retention().await.unwrap();
    let first = node.wal.reader.first_lsn();
    assert!(
        first > 0 && first <= 105,
        "the old segment dropped, not the copies': {first}"
    );
    let (mut cursor, mut seqs) = (Cursor::new(), vec![]);
    loop {
        let (bs, next) = node.store.read_cursor("low", &cursor, 1 << 20).unwrap();
        if bs.is_empty() {
            return seqs;
        }
        seqs.extend(
            bs.into_iter()
                .map(|b| Batch::parse(b).unwrap().id.first_seq),
        );
        cursor = next;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_that_vacates_the_cleaner_s_copies_keeps_their_streams_out_of_ram() {
    // Why: the cleaner copies forward what a class's streams retain, and each stream
    // it copied is woken to vacate the segment it leaves (`Store::vacate`). Woken all in
    // one call, a node with 200,000 such streams held every one in RAM until the pass
    // ended (+250 MiB a peer). The pass relieves them as it goes, as the copies do.
    let d = tempfile::tempdir().unwrap();
    let mut c = unvacated_config(&d);
    // (the copies small beside the cap: no stream is cut to fit them, `fit`)
    c.retention_bytes = Some(4 << 20);
    c.streams.insert(
        "m/*".into(),
        StreamConfig {
            retention_bytes: Some(1 << 20),
            ..Default::default()
        },
    );
    let node = Node::open(c).await.unwrap();
    let n = 3000;
    let small = |i: u64| {
        let log = LogId {
            stream: format!("m/{i:05}"),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(0, &[1u8; 100][..])]).unwrap()
    };
    for i in 0..n {
        assert!(node.append(1, small(i)).await.is_success());
    }
    for seq in 0..4800 {
        assert!(
            node.append(1, unvacated_batch("high", seq))
                .await
                .is_success()
        );
    }
    node.store.absorb();
    node.checkpoint().await.unwrap();
    let none = crate::store::Dormancy {
        idle_ms: 0,
        budget: 0,
    };
    node.store.evict(none, 0);
    // the most streams in RAM at once while the pass runs
    let (peak, done) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let watch = {
        let (node, peak, done) = (node.clone(), peak.clone(), done.clone());
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                peak.fetch_max(node.store.hot_stats().hot, Ordering::Relaxed);
                std::thread::sleep(Duration::from_micros(200));
            }
        })
    };
    node.apply_retention().await.unwrap();
    done.store(true, Ordering::Relaxed);
    watch.join().unwrap();
    assert!(node.wal.reader.first_lsn() > 0, "the cap dropped segments");
    let peak = peak.load(Ordering::Relaxed);
    assert!(peak < n / 2, "{peak} of {n} streams in RAM at once");
    // and each still holds its batch
    let first = |i: u64| node.store.cursor_at(&format!("m/{i:05}"), 0);
    for i in [0, n / 2, n - 1] {
        let (bs, _) = (node
            .store
            .read_cursor(&format!("m/{i:05}"), &first(i), 1 << 20))
        .unwrap();
        assert_eq!(bs.len(), 1, "m/{i:05}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copies_an_earlier_pass_left_unvacated_keep_their_place_when_their_stream_sleeps() {
    // Why: the next pass finds nothing of that stream to copy (its old records are dead),
    // and the stream is out of RAM when the segment drops: if `vacate` did not look at it,
    // its log's floor would rise past the copies, and no cursor would read them.
    let d = tempfile::tempdir().unwrap();
    let node = copied_and_not_vacated(&unvacated_config(&d)).await;
    assert_eq!(drop_and_read_low(&node).await, (0..5).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_summary_that_does_not_read_holds_the_cap_a_few_passes_and_no_more() {
    // Why: `vacate` must read the summary of a stream out of RAM with copies in the segment
    // to drop. One that does not read (a transient error) waits a pass rather than raise the
    // stream's floor past its copies; one that never reads again (damage) must not stop the
    // cap for good, or the disk fills: after a few passes the cap drops all the same, and
    // the rest of each pass (checkpoint, eviction) goes on. An operator sees it counted.
    let d = tempfile::tempdir().unwrap();
    let node = copied_and_not_vacated(&unvacated_config(&d)).await;
    for seq in 100..270 {
        assert!(
            node.append(1, unvacated_batch("high", seq))
                .await
                .is_success()
        );
    }
    node.store.absorb();
    node.checkpoint().await.unwrap();
    node.store.evict(
        crate::store::Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    node.store.set_failpoint(Some("summary:read"));
    let errors = |n: &Node| {
        let m = n.metrics();
        let name = "icecore_retention_vacate_errors_total ";
        m.lines()
            .find_map(|l| l.strip_prefix(name)?.parse::<f64>().ok())
    };
    for pass in 1..VACATE_TRIES {
        node.apply_retention().await.unwrap();
        assert_eq!(
            node.wal.reader.first_lsn(),
            0,
            "pass {pass}: nothing dropped"
        );
        assert_eq!(errors(&node), Some(pass as f64));
    }
    node.apply_retention().await.unwrap();
    assert!(
        node.wal.reader.first_lsn() > 0,
        "the cap drops all the same"
    );
    assert_eq!(errors(&node), Some(VACATE_TRIES as f64));
    node.store.set_failpoint(None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copies_keep_their_place_after_the_streams_retention_is_removed() {
    // Why: as above, with the node restarted without the stream's retention in between (or
    // its class changed, or not known yet): the pass asks the stream nothing, and its
    // copies must stay readable all the same.
    let d = tempfile::tempdir().unwrap();
    let mut c = unvacated_config(&d);
    let node = copied_and_not_vacated(&c).await;
    node.checkpoint().await.unwrap();
    drop(node);
    c.streams.clear();
    let node = Node::open(c).await.unwrap();
    assert_eq!(drop_and_read_low(&node).await, (0..5).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_replaced_after_the_cleaner_picked_it_is_not_copied() {
    // Why: a replacement can land between the cleaner picking a batch and copying it. A copy
    // of the superseded bytes logged after the replacement would conflict with it on disk:
    // the next start refuses the log. The copy must take only what is still retained.
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    c.retention_bytes = Some(4 * (64 << 10));
    c.streams.insert(
        "low".into(),
        StreamConfig {
            retention_bytes: Some(1 << 20),
            ..Default::default()
        },
    );
    let node = Node::open(c.clone()).await.unwrap();
    let log = |stream: &str| LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let at = |stream: &str, seq: u64, v: u8| {
        Batch::encode(&log(stream), seq, &[(seq, &[v; 1000][..])]).unwrap()
    };
    for seq in 0..5 {
        assert!(node.append(1, at("low", seq, 1)).await.is_success());
    }
    for seq in 0..300 {
        assert!(node.append(1, at("high", seq, 1)).await.is_success());
    }
    node.store.absorb();
    let base = node.wal.retirable(None, None).0[0].base;
    let own: Vec<&str> = (node.cfg.streams.keys())
        .filter(|s| node.retains(s))
        .map(|s| s.as_str())
        .collect();
    let keep = node.store.retained(&[base], &own, 0);
    assert!(!keep.is_empty());
    let theirs = Batch::parse(at("low", 0, 2)).unwrap();
    node.replace_with(&theirs).await.unwrap();
    node.copy_forward(keep, false).await.unwrap();
    let id = BatchId {
        log: log("low"),
        first_seq: 0,
    };
    assert_eq!(
        node.store.get(&id).map(|b| b.bytes),
        Some(theirs.bytes.clone())
    );
    drop(node);
    let node = Node::open(c).await.expect("the log reopens");
    assert_eq!(node.store.get(&id).map(|b| b.bytes), Some(theirs.bytes));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segment_waiting_to_be_absorbed_does_not_force_a_cut() {
    // Why: the cleaner drops only absorbed segments; a sealed one holding a batch not marked
    // durable yet waits a pass. Its bytes are not what streams retain: counting them against
    // the copies' room cut a stream within its retention, the loss the cleaner prevents.
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    let cap = 4 * (64 << 10);
    c.retention_bytes = Some(cap);
    c.streams.insert(
        "low".into(),
        StreamConfig {
            retention_bytes: Some(1 << 20),
            ..Default::default()
        },
    );
    let node = Node::open(c).await.unwrap();
    let at = |stream: &str, seq: u64| {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &[1u8; 1000][..])]).unwrap()
    };
    for seq in 0..20 {
        assert!(node.append(1, at("low", seq)).await.is_success());
    }
    for seq in 0..150 {
        assert!(node.append(1, at("high", seq)).await.is_success());
    }
    // written to the log, not marked durable yet: absorption waits for it
    let slow = Batch::parse(at("slow", 0)).unwrap();
    assert!(matches!(node.store.reserve(&slow), Reserve::New));
    let lsn = node.wal.append(slow.clone()).await.unwrap();
    for seq in 150..450 {
        assert!(node.append(1, at("high", seq)).await.is_success());
    }
    node.apply_retention().await.unwrap();
    assert!(node.forced.lock().is_empty(), "{:?}", node.forced.lock());
    node.store.mark_durable(&slow, lsn);
    node.apply_retention().await.unwrap();
    assert!(node.forced.lock().is_empty(), "{:?}", node.forced.lock());
    assert!(node.wal.stats.log_bytes.load(Ordering::Relaxed) <= cap);
    for seq in 0..20 {
        let id = BatchId {
            log: LogId {
                stream: "low".into(),
                writer: "w".into(),
                epoch: 1,
            },
            first_seq: seq,
        };
        assert!(node.store.get(&id).is_some(), "low {seq}");
    }
}

#[test]
fn copies_of_just_over_half_a_group_each_take_a_group_and_the_reserve_holds() {
    let kept: Vec<Kept> = (0..10)
        .map(|lsn| Kept {
            lsn,
            time: 0,
            cost: 501,
        })
        .collect();
    assert_eq!(groups(&kept, 1000).len(), 10);
    assert_eq!(
        copy_bytes(5010, 1000),
        5010 + icecore_storage::SEG_HEADER * 11
    );
    assert_eq!(copy_bytes(0, 1000), 0, "nothing to copy reserves nothing");
    assert_eq!(copy_bytes(1, 1000), 1 + icecore_storage::SEG_HEADER);
    // a copy fits exactly when the room is what it reserves
    assert!(fits(1, 1000, 1 + icecore_storage::SEG_HEADER));
    assert!(!fits(1, 1000, icecore_storage::SEG_HEADER));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[cfg(feature = "enterprise")]
    #[test]
    fn the_cleaner_keeps_each_stream_s_retention_within_the_cap(caching: bool, doze: bool, classes: bool, ops in ops()) {
        run(caching, doze, classes, ops)?;
    }

    #[test]
    fn the_cap_holds_whatever_damage_sealed_segments_take(ops in prop::collection::vec(
        prop_oneof![
            // mostly streams the cleaner copies: damage then hits what it reads
            3 => (0usize..2, 1usize..40).prop_map(|(s, n)| Hurt::Write(s, n)),
            1 => (1usize..40).prop_map(|n| Hurt::Write(2, n)),
            2 => (any::<bool>(), any::<prop::sample::Index>(), any::<prop::sample::Index>())
                .prop_map(|(i, f, a)| Hurt::Damage(i, f, a)),
            3 => Just(Hurt::Retain),
        ],
        1..24,
    )) {
        hurt(ops)?;
    }
}

#[derive(Clone, Debug)]
enum Hurt {
    /// batches of 1000 bytes appended to a stream
    Write(usize, usize),
    /// a sealed segment's index file cut short, or one byte of its records flipped
    Damage(bool, prop::sample::Index, prop::sample::Index),
    Retain,
}

/// Why: the cap protects the disk. Damage to sealed segments (a bad sector, a stray write)
/// makes reads of them fail; that must not stop the cap: every pass succeeds, the log stays
/// within the cap, and readers get errors or less, never a panic.
fn hurt(ops: Vec<Hurt>) -> Result<(), TestCaseError> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 16 << 10;
    c.tail_cache_bytes = 0; // reads go to the disk
    let cap = 6 * (16 << 10);
    c.retention_bytes = Some(cap);
    // (the second has its retention from a class: the cleaner then reads each segment's
    // index for the class's streams too)
    for (key, m) in [("low", 20_000u64), ("mi*", 50_000)] {
        c.streams.insert(
            key.into(),
            StreamConfig {
                retention_bytes: Some(m),
                ..Default::default()
            },
        );
    }
    rt.block_on(async {
        let node = Node::open(c.clone()).await.unwrap();
        let mut next = [0u64; 4];
        let mut damaged: Vec<PathBuf> = vec![];
        for op in ops {
            match op {
                Hurt::Write(s, n) => {
                    for _ in 0..n {
                        let seq = next[s];
                        next[s] += 1;
                        let b = Batch::encode(&log(s, 0), seq, &[(seq, &[7u8; 1000][..])]).unwrap();
                        let ack = node.append(1, b).await;
                        prop_assert!(ack.is_success(), "{:?} fatal {}", ack, node.is_fatal());
                    }
                }
                Hurt::Damage(index, file, at) => {
                    let ext = if index { "idx" } else { "log" };
                    let mut fs: Vec<_> = std::fs::read_dir(d.path().join("log"))
                        .unwrap()
                        .map(|e| e.unwrap().path())
                        .filter(|p| p.extension().is_some_and(|x| x == ext))
                        .collect();
                    fs.sort();
                    if !index {
                        fs.pop(); // the active segment's: appends go on there
                    }
                    if fs.is_empty() {
                        continue;
                    }
                    let p = &fs[file.index(fs.len())];
                    damaged.push(p.clone());
                    let f = std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(p)
                        .unwrap();
                    let len = f.metadata().unwrap().len();
                    if len == 0 {
                        continue;
                    }
                    let off = at.index(len as usize) as u64;
                    if index {
                        // cut short: its reads fail (Limitation: an index file has no checksum
                        // of its entries, so a flipped byte there reads as wrong entries)
                        f.set_len(off).unwrap();
                    } else {
                        use std::os::unix::fs::FileExt;
                        let mut b = [0u8];
                        f.read_exact_at(&mut b, off).unwrap();
                        f.write_all_at(&[!b[0]], off).unwrap();
                    }
                }
                Hurt::Retain => {
                    let r = node.apply_retention().await;
                    prop_assert!(r.is_ok(), "a pass fails: {:?}", r);
                    // a damaged segment can keep the cap from cutting what it holds until it
                    // goes itself (the oldest go first): then the next pass is within it
                    damaged.retain(|p| p.exists());
                    if damaged.is_empty() {
                        prop_assert!(node.apply_retention().await.is_ok());
                        let bytes = node.wal.stats.log_bytes.load(Ordering::Relaxed);
                        prop_assert!(bytes <= cap, "log {} over the cap {}", bytes, cap);
                    }
                }
            }
            for s in STREAMS {
                let mut cur = node.store.cursor_at(s, 0);
                // (a read stops at what does not read, and says so: `Store::read_batch`)
                for _ in 0..64 {
                    let Ok((bs, n)) = node.store.read_cursor(s, &cur, 16 << 10) else {
                        break;
                    };
                    if bs.is_empty() {
                        break;
                    }
                    cur = n;
                }
                let _ = node.store.tail(0, Some(s), 1 << 20);
                let _ = node.store.read(s, 0, 1 << 20);
                node.store.lsns(s);
                let _ = node.store.inventory(0, 1 << 16, 1 << 16, |_, _| false);
            }
        }
        Ok(())
    })
}

#[derive(Clone, Debug)]
enum Op {
    /// batches of (stream, writer, payload bytes) appended in this order
    Write(Vec<(usize, usize, usize)>),
    /// a batch logged but not marked durable until the next `Retain`: absorption waits
    Slow,
    /// a held batch of (stream, writer, which) replaced by other bytes (a majority's)
    Replace(usize, usize, prop::sample::Index),
    Retain,
    Reopen,
    /// a pass that crashes at a step (a failpoint), then a restart without it
    Crash(prop::sample::Index),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            6 => prop::collection::vec((0usize..4, 0usize..2, 200usize..3000), 1..40)
                .prop_map(Op::Write),
            1 => Just(Op::Slow),
            1 => (0usize..4, 0usize..2, any::<prop::sample::Index>())
                .prop_map(|(s, w, i)| Op::Replace(s, w, i)),
            3 => Just(Op::Retain),
            1 => Just(Op::Reopen),
            1 => any::<prop::sample::Index>().prop_map(Op::Crash),
        ],
        1..16,
    )
}

const STREAMS: [&str; 4] = ["low", "mid", "high", "bare"];

/// The same four streams where the first two get their retention from a class.
const IN_CLASSES: [&str; 4] = ["low/a", "mid/b", "high", "bare"];

fn log(stream: usize, writer: usize) -> LogId {
    log_of(STREAMS, stream, writer)
}

fn log_of(names: [&str; 4], stream: usize, writer: usize) -> LogId {
    LogId {
        stream: names[stream].into(),
        writer: ["w1", "w2"][writer].into(),
        epoch: 1,
    }
}

/// The stream's batches a cursor from its oldest (a seek to time 0) reads, per log, by
/// sequence. Not from an empty cursor: after a restart a log whose first batches went with
/// dropped segments starts at sequence 0 and reads as a gap there (as on main: the store's
/// trimmed floors are not kept on disk).
fn cursor(node: &Node, stream: &str) -> BTreeMap<LogId, Vec<u64>> {
    let (mut c, mut out) = (
        node.store.cursor_at(stream, 0),
        BTreeMap::<LogId, Vec<u64>>::new(),
    );
    loop {
        let (bs, next) = node.store.read_cursor(stream, &c, 16 << 10).unwrap();
        if bs.is_empty() {
            return out;
        }
        for b in bs {
            let b = Batch::parse(b).unwrap();
            out.entry(b.id.log).or_default().push(b.id.first_seq);
        }
        c = next;
    }
}

/// Why: the cleaner is what keeps each stream's own retention under the node cap. Whatever
/// the writes, passes, batches slow to be marked and restarts: after a pass the log is within
/// the cap, every stream holds the newest suffix of what was written to each of its logs
/// (no holes, each batch once and byte for byte), and a stream with a retention of its own
/// that the cap did not cut holds all of its retention. `classes`: the streams with a
/// retention of their own have it from a class (`low/*`, `mid/*`) instead of by name.
fn run(caching: bool, doze: bool, classes: bool, ops: Vec<Op>) -> Result<(), TestCaseError> {
    let names = if classes { IN_CLASSES } else { STREAMS };
    let keys = if classes {
        ["low/*", "mid/*"]
    } else {
        ["low", "mid"]
    };
    let log = |s, w| log_of(names, s, w);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 16 << 10;
    let cap = 6 * (16 << 10);
    c.retention_bytes = Some(cap);
    if caching {
        c.flush_delay_ms = 60_000;
    }
    if doze {
        // every stream with no batch in RAM leaves it at each pass: what follows reads them
        // back from their summaries
        c.dormant_after_ms = 0;
        c.hot_streams_bytes = 0;
    }
    let own = [20_000u64, 50_000];
    for (s, m) in own.iter().enumerate() {
        c.streams.insert(
            keys[s].into(),
            StreamConfig {
                retention_bytes: Some(*m),
                ..Default::default()
            },
        );
    }
    c.streams.insert("bare".into(), Default::default());
    rt.block_on(async {
        let mut node = Node::open(c.clone()).await.unwrap();
        // per stream, what was written in order: (log, seq, bytes)
        let mut written: Vec<Vec<(LogId, u64, Bytes)>> = vec![vec![]; 4];
        let mut next: BTreeMap<LogId, u64> = BTreeMap::new();
        let mut slow: Option<(Batch, u64)> = None;
        let mut slow_seq = 0;
        let mut cut = std::collections::BTreeSet::new();
        // logs with a replacement: its record is later than its neighbours' and so is its
        // append time, so it may outlive them (Limitation: a replacement does not keep the
        // batch's age); for those, only that what is served is what was written last
        let mut replaced = std::collections::BTreeSet::new();
        for op in ops {
            let pass = match op {
                Op::Write(bs) => {
                    for (s, w, size) in bs {
                        let l = log(s, w);
                        let seq = next.get(&l).copied().unwrap_or(0);
                        next.insert(l.clone(), seq + 1);
                        let b =
                            Batch::encode(&l, seq, &[(seq, &vec![seq as u8; size][..])]).unwrap();
                        let ack = node.append(1, b.clone()).await;
                        prop_assert!(ack.is_success(), "{:?} {:?} {}", ack, l, seq);
                        written[s].push((l, seq, b));
                    }
                    false
                }
                Op::Slow => {
                    if slow.is_none() {
                        let l = LogId {
                            stream: "slow".into(),
                            writer: "w".into(),
                            epoch: 1,
                        };
                        let b =
                            Batch::parse(Batch::encode(&l, slow_seq, &[(slow_seq, b"x")]).unwrap())
                                .unwrap();
                        slow_seq += 1;
                        prop_assert!(matches!(node.store.reserve(&b), Reserve::New));
                        let lsn = node.wal.append(b.clone()).await.unwrap();
                        slow = Some((b, lsn));
                    }
                    false
                }
                Op::Replace(s, w, i) => {
                    let l = log(s, w);
                    let of: Vec<usize> = (0..written[s].len())
                        .filter(|&j| written[s][j].0 == l)
                        .collect();
                    if !of.is_empty() {
                        let j = of[i.index(of.len())];
                        let (seq, old) = (written[s][j].1, written[s][j].2.len());
                        // other bytes, as many of them
                        let size = old - Batch::encode(&l, seq, &[(seq, &[][..])]).unwrap().len();
                        let theirs =
                            Batch::encode(&l, seq, &[(seq, &vec![!(seq as u8); size][..])])
                                .unwrap();
                        if node
                            .replace_with(&Batch::parse(theirs.clone()).unwrap())
                            .await
                            .is_ok()
                        {
                            written[s][j].2 = theirs;
                            replaced.insert(l);
                        }
                    }
                    false
                }
                Op::Retain => true,
                Op::Reopen => {
                    slow = None; // logged: recovery finds it
                    drop(node);
                    node = Node::open(c.clone()).await.unwrap();
                    true
                }
                Op::Crash(i) => {
                    slow = None;
                    drop(node);
                    let at = [
                        "summary:before_commit",
                        "summary:after_commit",
                        "retain:before_manifest",
                        "retain:after_manifest",
                    ];
                    let mut f = c.clone();
                    f.storage_failpoints.fail_at = Some(at[i.index(at.len())]);
                    let faulty = Node::open(f).await.unwrap();
                    let _ = faulty.apply_retention().await; // fails, if it gets there
                    // what the cap cut before the fault stays cut
                    cut.extend(faulty.forced.lock().keys().cloned());
                    drop(faulty);
                    node = Node::open(c.clone()).await.unwrap();
                    true
                }
            };
            if !pass {
                continue;
            }
            let waiting = slow.is_some();
            node.apply_retention().await.unwrap();
            if let Some((b, lsn)) = slow.take() {
                node.store.mark_durable(&b, lsn);
                node.apply_retention().await.unwrap();
            }
            let bytes = node.wal.stats.log_bytes.load(Ordering::Relaxed);
            // a segment waiting to be absorbed may keep the log over the cap for a pass
            prop_assert!(waiting || bytes <= cap, "log {bytes} over the cap {cap}");
            let metrics = node.metrics();
            prop_assert!(metrics.contains("icecore_retention_copied_batches_total"));
            prop_assert_eq!(node.status().logs, node.store.frontiers(None));
            // (the metric starts again with the process)
            cut.extend(node.forced.lock().keys().cloned());
            for (s, w) in written.iter().enumerate() {
                let got = cursor(&node, names[s]);
                let (mut held, mut held_bytes) = (0, 0u64);
                let whole = !replaced.iter().any(|l: &LogId| l.stream == names[s]);
                for (l, seqs) in &got {
                    if replaced.contains(l) {
                        for &seq in seqs {
                            let id = BatchId {
                                log: l.clone(),
                                first_seq: seq,
                            };
                            let x = w
                                .iter()
                                .find(|x| &x.0 == l && x.1 == seq)
                                .map(|x| x.2.clone());
                            prop_assert_eq!(node.store.get(&id).map(|x| x.bytes), x);
                        }
                        continue;
                    }
                    let all = next[l];
                    let first = all - seqs.len() as u64;
                    prop_assert_eq!(
                        seqs,
                        &(first..all).collect::<Vec<_>>(),
                        "{:?}: the newest, no hole",
                        l
                    );
                    for (wl, seq, b) in w.iter().filter(|x| &x.0 == l && x.1 >= first) {
                        let id = BatchId {
                            log: wl.clone(),
                            first_seq: *seq,
                        };
                        prop_assert_eq!(node.store.get(&id).map(|x| x.bytes), Some(b.clone()));
                    }
                    held += seqs.len();
                    held_bytes += w
                        .iter()
                        .filter(|x| &x.0 == l && x.1 >= first)
                        .map(|x| x.2.len() as u64)
                        .sum::<u64>();
                }
                if !whole {
                    continue;
                }
                prop_assert_eq!(
                    node.store.read(names[s], 0, 1 << 20).unwrap().0.len(),
                    held,
                    "once each"
                );
                if s < 2 {
                    // within the stream's own retention, and (unless the cap ever cut it)
                    // within one batch of it: it forgets oldest first only while over
                    let total: u64 = w.iter().map(|x| x.2.len() as u64).sum();
                    let most = w.iter().map(|x| x.2.len() as u64).max().unwrap_or(0);
                    prop_assert!(
                        held_bytes <= own[s].max(total.min(own[s])),
                        "{} over its own",
                        names[s]
                    );
                    if !cut.contains(keys[s]) {
                        if total <= own[s] {
                            prop_assert_eq!(held, w.len(), "{} keeps all", names[s]);
                        } else {
                            prop_assert!(
                                held_bytes + most > own[s],
                                "{} keeps its own retention",
                                names[s]
                            );
                        }
                    }
                }
            }
            for (s, w) in written.iter().enumerate() {
                // a live feed from the start: what it is served is what was written
                let (bs, _) = node.store.tail(0, Some(names[s]), 1 << 20).unwrap();
                for b in bs {
                    let x = w.iter().find(|x| x.0 == b.id.log && x.1 == b.id.first_seq);
                    prop_assert_eq!(x.map(|x| &x.2), Some(&b.bytes), "{:?}", b.id);
                }
            }
            let (_, live) = node.store.live_start(None);
            // (a log reading as a gap at its start after a restart joins at the gap, as above)
            let whole: Vec<LogId> = node
                .store
                .frontiers(None)
                .into_iter()
                .filter(|f| f.contiguous == f.high)
                .map(|f| f.log)
                .collect();
            for (l, n) in &next {
                if live.contains_key(l) && whole.contains(l) {
                    prop_assert_eq!(live[l], *n, "a feed joins {:?} after its last batch", l);
                }
            }
        }
        Ok(())
    })
}
