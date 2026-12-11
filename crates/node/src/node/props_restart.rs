use super::*;

use proptest::prelude::*;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn config(dir: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    c.segment_size = 8 << 10;
    c.target_copies = 1;
    c.dormant_after_ms = 0;
    c
}

/// Why: dedup is the operator's choice. A config that does not set `dedup_window_ms`
/// stores a keyed duplicate, holds no ids, and so has no window to rebuild at a restart
/// (the rebuild of an earlier change).
#[test]
fn a_config_without_a_dedup_window_stores_a_keyed_duplicate() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let node = Node::open(config(d.path())).await.unwrap();
        for w in ["a", "b"] {
            let log = LogId {
                stream: "raw".into(),
                writer: w.into(),
                epoch: 1,
            };
            let b = Batch::encode_keyed(&log, 0, &[(0, &b"t1"[..], &b"x"[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        assert!(node.dedup.lock().is_none());
        assert_eq!(node.store.totals().1, 2, "both events stored");
    });
}

/// Why: ack means durable covers the node's database as well as its log. redb latches a failed
/// fsync (every later commit and read of the file fails), so a node that went on would
/// acknowledge writes it can never checkpoint, drop no segment again, and fail its dormant
/// streams' reads. A failed commit of streams.redb fences the node as a failed fsync of its log
/// does: nothing is acknowledged after, and it exits (70) to restart and recover from its log.
#[test]
fn a_failed_commit_of_the_streams_database_fences_the_node() {
    let d = tempfile::tempdir().unwrap();
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let db = crate::summary::Db::open_failing(&d.path().join("streams.redb"), fail.clone());
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = |seq| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
    rt().block_on(async {
        let node = Node::open(config(d.path())).await.unwrap();
        assert!(node.append(1, b(0)).await.is_success());
        fail.store(true, std::sync::atomic::Ordering::Release);
        assert!(node.checkpoint().await.is_err(), "the commit's fsync fails");
        assert!(node.is_fatal(), "the node is fenced");
        assert!(
            !node.append(1, b(1)).await.is_success(),
            "nothing acknowledged after"
        );
    });
    drop(db);
}

/// Why: redb latches any failed I/O of the file, a read's too, and the next write of it then
/// fails at its start: that fences the node as a failed commit does, whatever failed first.
#[test]
fn a_write_of_the_streams_database_after_a_failed_one_fences_the_node() {
    use std::sync::atomic::{AtomicBool, Ordering::*};
    let d = tempfile::tempdir().unwrap();
    let fail = Arc::new(AtomicBool::new(false));
    let db = crate::summary::Db::open_failing(&d.path().join("streams.redb"), fail.clone());
    fail.store(true, Release);
    assert!(db.set_adopted().is_err(), "the fsync fails, and latches");
    fail.store(false, Release);
    let fatal = Arc::new(AtomicBool::new(false));
    db.fence_with(fatal.clone());
    assert!(
        db.set_placement(b"[]").is_err(),
        "the next write fails at its start"
    );
    assert!(fatal.load(Acquire), "and fences the node");
}

/// Why: a node fenced by its checkpoint on a full disk (a failed commit of its streams
/// database) has no roll of its log to seal, so it may start again while the disk is
/// still full, writing into space its files have. It does not stay up: the first write that
/// needs room (the log's roll into a new segment) fences it again, and that write is not
/// acknowledged (diskfull.feature's second path; a node fenced at its roll does not start).
#[test]
fn a_node_fenced_by_its_checkpoint_on_a_full_disk_is_fenced_again_at_its_first_roll() {
    use std::sync::atomic::{AtomicBool, Ordering::*};
    let d = tempfile::tempdir().unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // (a batch of 3 KiB: an 8 KiB segment rolls at the third)
    let b = |seq| Batch::encode(&log, seq, &[(seq, &[7u8; 3 << 10][..])]).unwrap();
    rt().block_on(async {
        let fail = Arc::new(AtomicBool::new(false));
        let db = crate::summary::Db::open_failing(&d.path().join("streams.redb"), fail.clone());
        let node = Node::open(config(d.path())).await.unwrap();
        assert!(node.append(1, b(0)).await.is_success());
        fail.store(true, Release);
        assert!(node.checkpoint().await.is_err());
        assert!(node.is_fatal(), "fenced by its checkpoint");
        node.shutdown().await;
        drop((node, db));
        // the disk still full: the log's next growth fails (`spare:full`), the rest has room
        // (its segments' space reserved by `fallocate`, which the failpoint fails as a full
        // disk does: `Spares::fault`)
        let mut c = config(d.path());
        (c.storage_failpoints.fail_at, c.fallocate_spares) = (Some("spare:full"), Some(true));
        let node = Node::open(c).await.unwrap();
        assert!(!node.is_fatal(), "started: no roll to seal");
        let mut acked = 0;
        for seq in 1..20 {
            if !node.append(1, b(seq)).await.is_success() {
                break;
            }
            acked += 1;
        }
        assert!(node.is_fatal(), "fenced again at its first roll");
        assert!(acked < 19, "every append acknowledged on a full disk");
        // what it acknowledged is held, and nothing past it
        assert_eq!(node.store.totals().1, acked + 1);
    });
}

/// Why: a node shut down for a restart in the process is still held by its listeners'
/// tasks: `shutdown` frees its log's directory and its port whoever holds it (`stop`, then
/// `Wal::close`), and it takes no write after.
#[test]
fn a_node_shut_down_lets_its_log_and_port_go_while_it_is_still_held() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    c.listen_tcp = Some(free.local_addr().unwrap());
    drop(free);
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = |seq| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
    rt().block_on(async {
        let node = Node::start(c.clone()).await.unwrap();
        assert!(node.append(1, b(0)).await.is_success());
        assert!(Arc::strong_count(&node) > 1, "its listener holds it");
        node.shutdown().await;
        let wal = open_wal(c.storage(), c.commit_delay(), Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(wal.reader.next_lsn(), 1);
        assert!(!node.append(1, b(1)).await.is_success());
        let addr = c.listen_tcp.unwrap();
        let mut bound = std::net::TcpListener::bind(addr);
        for _ in 0..50 {
            if bound.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            bound = std::net::TcpListener::bind(addr);
        }
        assert!(bound.is_ok(), "{addr} is still bound");
    });
}

/// Why: two nodes on one data directory would both write its log (the codebase audit of
/// 2026-11-27, finding 2). A second node's start refuses while the first holds it, saying
/// so, and the first goes on taking appends; a node opened again in one process waits for
/// the one before to let go.
#[test]
fn a_second_node_on_a_data_directory_waits_for_the_first_or_refuses() {
    let d = tempfile::tempdir().unwrap();
    let c = config(d.path());
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = |seq| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
    rt().block_on(async {
        let node = Node::open(c.clone()).await.unwrap();
        assert!(node.append(1, b(0)).await.is_success());
        let e = open_wal(c.storage(), c.commit_delay(), Duration::ZERO)
            .await
            .err()
            .unwrap();
        assert!(format!("{e:#}").contains("another node holds"), "{e:#}");
        // (and only that: a log that does not open for another reason says so)
        let other = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(other.path().join("log")).unwrap();
        std::fs::write(other.path().join("log/MANIFEST"), b"not a manifest").unwrap();
        let e = open_wal(
            config(other.path()).storage(),
            Default::default(),
            Duration::ZERO,
        )
        .await;
        let e = format!("{:#}", e.err().unwrap());
        assert!(
            e.contains("corrupt") && !e.contains("another node holds"),
            "{e}"
        );
        assert!(node.append(1, b(1)).await.is_success());
        // let go a little later: the next waits for it
        let gone = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            drop(node);
        });
        // (the first lets go once its WAL thread has flushed and closed its log, an fsync:
        // on a loaded runner that took longer than the 10 s a node's start waits,
        // `WAL_PATIENCE`, "another node holds this data directory"; the test asks that the
        // next waits for it, not how soon it goes)
        let wal = open_wal(c.storage(), c.commit_delay(), Duration::from_secs(120))
            .await
            .unwrap();
        gone.await.unwrap();
        assert_eq!(wal.reader.next_lsn(), 2);
    });
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// Why: a compacted stream keeps its newest value per key through restarts: its snapshot,
    /// then what the log holds of it, read back through the store even while it is dormant.
    #[test]
    fn a_compacted_stream_keeps_its_newest_values_through_restarts(
        writes in prop::collection::vec((0u8..4, any::<u8>(), any::<bool>()), 1..24),
    ) {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.streams.insert("c".into(), StreamConfig { compacted: true, ..Default::default() });
        let log = LogId { stream: "c".into(), writer: "w".into(), epoch: 1 };
        rt().block_on(async {
            let mut node = Node::open(c.clone()).await.unwrap();
            let mut newest = BTreeMap::new();
            for (seq, (k, v, pass)) in writes.into_iter().enumerate() {
                let seq = seq as u64;
                let b = Batch::encode_keyed(&log, seq, &[(seq, &[k][..], &[v; 300][..])]).unwrap();
                prop_assert!(node.append(1, b).await.is_success());
                newest.insert(vec![k], vec![v; 300]);
                if pass {
                    node.apply_retention().await.unwrap();
                    drop(node);
                    node = Node::open(c.clone()).await.unwrap();
                }
            }
            drop(node);
            let node = Node::open(c.clone()).await.unwrap();
            let got: BTreeMap<Vec<u8>, Vec<u8>> =
                node.latest("c").into_iter().map(|(k, v)| (k, v.to_vec())).collect();
            prop_assert_eq!(got, newest);
            Ok(())
        })?;
    }

    /// Why: a restart looked up a dormant stream's floor in its summary for every batch of
    /// the dedup window, each read decoding every writer log of it: a stream of 300,000
    /// writer logs kept the node from answering for minutes (the `@stress` scenario "One
    /// stream of very many writer logs").
    #[test]
    fn a_restart_reads_a_dormant_stream_s_summary_once_for_the_dedup_window(n in 8u64..40) {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.segment_size = 16 << 10;
        rt().block_on(async {
            let node = Node::open(c.clone()).await.unwrap();
            for w in 0..n {
                let log = LogId { stream: "one".into(), writer: format!("w{w}"), epoch: 1 };
                let b = Batch::encode(&log, 0, &[(0, &[1u8; 100][..])]).unwrap();
                prop_assert!(node.append(1, b).await.is_success());
            }
            // another stream seals the segment, and the pass takes "one" out of RAM
            let filler = LogId { stream: "filler".into(), writer: "f".into(), epoch: 1 };
            for seq in 0..3 {
                let b = Batch::encode(&filler, seq, &[(seq, &[0u8; 9000][..])]).unwrap();
                prop_assert!(node.append(1, b).await.is_success());
            }
            node.apply_retention().await.unwrap();
            prop_assert!(!node.store.in_ram("one"), "the stream is dormant");
            while Arc::strong_count(&node) > 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(node);
            // (a handle of its own: the node's shares it)
            let db = crate::summary::Db::open(&d.path().join("streams.redb"), 1 << 20).unwrap();
            let before = db.reads();
            let node = Node::open(c.clone()).await.unwrap();
            // (a few for the node's own state, whatever the stream holds: not one a batch)
            let reads = db.reads() - before;
            prop_assert!((1..n).contains(&reads), "{} summaries read by the restart", reads);
            prop_assert_eq!(node.store.floor("one"), 0);
            Ok(())
        })?;
    }

    /// Why: a restart rebuilds the dedup window from every record logged within it, and
    /// looking at a record wakes its stream. A node of a million streams written within the
    /// window woke all of them and kept them, and gave each an index even with no id to
    /// hold: it ran in 262 MiB and was killed restarting under 1 GiB. The streams it
    /// wakes leave RAM as a pass's do, only a stream with ids gets an index, and those ids
    /// still drop their duplicates after it.
    #[test]
    fn a_restart_within_the_dedup_window_holds_the_budget_and_indexes_only_ids(
        keyed in prop::collection::vec(any::<bool>(), 40..120),
    ) {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.segment_size = 16 << 10;
        c.hot_streams_bytes = 8 << 10;
        c.dedup_window_ms = Some(300_000); // (off unless configured: its window is rebuilt)
        let log = |i: usize| LogId { stream: format!("s{i:04}"), writer: "w".into(), epoch: 1 };
        let batch = |i: usize, seq: u64| match keyed[i] {
            true => Batch::encode_keyed(&log(i), seq, &[(seq, &b"k"[..], &[1u8; 100][..])]),
            false => Batch::encode(&log(i), seq, &[(seq, &[1u8; 100][..])]),
        };
        rt().block_on(async {
            let node = Node::open(c.clone()).await.unwrap();
            for i in 0..keyed.len() {
                prop_assert!(node.append(1, batch(i, 0).unwrap()).await.is_success());
            }
            // another stream seals the segment, and the pass takes them out of RAM
            let filler = LogId { stream: "filler".into(), writer: "f".into(), epoch: 1 };
            for seq in 0..3 {
                let b = Batch::encode(&filler, seq, &[(seq, &[0u8; 9000][..])]).unwrap();
                prop_assert!(node.append(1, b).await.is_success());
            }
            node.apply_retention().await.unwrap();
            while Arc::strong_count(&node) > 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(node);
            let node = Node::open(c.clone()).await.unwrap();
            let budget = c.hot_streams_bytes as usize;
            let hot = node.store.hot_bytes();
            prop_assert!(hot <= relief_due(budget, 0), "{} B of streams in RAM", hot);
            let ids = keyed.iter().filter(|&&k| k).count();
            let indexed = node.dedup.lock().as_ref().map(Streams::streams);
            prop_assert_eq!(indexed, Some(ids));
            // the same id again, in a batch of its own: dropped
            for i in (0..keyed.len()).filter(|&i| keyed[i]) {
                prop_assert!(node.append(1, batch(i, 1).unwrap()).await.is_success());
            }
            prop_assert_eq!(node.dedup_dropped.load(Ordering::Relaxed), ids as u64);
            Ok(())
        })?;
    }

    /// Why: the dedup window's rebuild wakes each record's stream and relieves RAM after it
    ///. One stream of more writer logs than the budget holds was woken by each of its
    /// records and evicted straight after, its whole summary decoded each time: a restart
    /// of 300k logs did not finish in an hour. It is woken once.
    #[test]
    fn a_restart_wakes_a_stream_over_the_budget_once(writers in 40usize..120) {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.segment_size = 16 << 10;
        c.hot_streams_bytes = 8 << 10; // 16 logs: each writer is one
        c.dedup_window_ms = Some(300_000); // (off unless configured: its window is rebuilt)
        rt().block_on(async {
            let node = Node::open(c.clone()).await.unwrap();
            for w in 0..writers {
                let log = LogId { stream: "big".into(), writer: format!("w{w}"), epoch: 1 };
                let b = Batch::encode_keyed(&log, 0, &[(0, &b"k"[..], &[1u8; 100][..])]).unwrap();
                prop_assert!(node.append(1, b).await.is_success());
            }
            // another stream seals the segment, and the pass takes "big" out of RAM
            let filler = LogId { stream: "filler".into(), writer: "f".into(), epoch: 1 };
            for seq in 0..3 {
                let b = Batch::encode(&filler, seq, &[(seq, &[0u8; 9000][..])]).unwrap();
                prop_assert!(node.append(1, b).await.is_success());
            }
            node.apply_retention().await.unwrap();
            while Arc::strong_count(&node) > 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(node);
            let node = Node::open(c.clone()).await.unwrap();
            // (a few for the node's own streams and the filler, whatever "big" holds)
            let loads = node.store.hot_stats().loads;
            prop_assert!(loads <= 4, "{} summaries loaded by the restart", loads);
            prop_assert_eq!(node.dedup.lock().as_ref().map(Streams::streams), Some(1));
            Ok(())
        })?;
    }
}

/// Why: a data directory of a node before the streams database has only
/// `<data_dir>/floors` (PCF1) for what its streams' retention forgot, which no release kept
/// since writes (features/upgrade.feature). A rebuild from the log next to one is refused,
/// naming it, not started as if retention had forgotten nothing; without it, it starts.
#[test]
fn a_rebuild_beside_a_floors_file_is_refused_naming_it() {
    let d = tempfile::tempdir().unwrap();
    let c = config(d.path());
    let log = LogId {
        stream: "r".into(),
        writer: "w".into(),
        epoch: 1,
    };
    rt().block_on(async {
        let node = Node::open(c.clone()).await.unwrap();
        let b = Batch::encode(&log, 0, &[(0, &[1u8; 100][..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        // the last reference: the database closes with it (an append's task may hold one)
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(node);
        std::fs::remove_file(d.path().join("streams.redb")).unwrap();
        let floors = BTreeMap::from([("r".to_string(), (0, 0, 0))]);
        std::fs::write(d.path().join("floors"), encode_floors(&floors)).unwrap();
        let e = format!("{:#}", Node::open(c.clone()).await.err().unwrap());
        assert!(e.contains("floors") && e.contains("PCF1"), "{e}");
        std::fs::remove_file(d.path().join("floors")).unwrap();
        let node = Node::open(c.clone()).await.unwrap();
        let c0 = node.store.cursor_at("r", 0);
        assert_eq!(
            node.store.read_cursor("r", &c0, 1 << 20).unwrap().0.len(),
            1
        );
    });
}

/// A restart's work with `n` dormant streams: (summaries it read, streams it loaded,
/// streams in RAM after it).
fn restart_with(n: u64) -> (u64, u64, u64) {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.segment_size = 256 << 10;
    // their batches past the dedup window, as on a node whose streams leave RAM only past
    // it (`dormant_after_ms`): the window's replay reads each of its streams' summaries
    // once (`a_restart_reads_a_dormant_stream_s_summary_once_for_the_dedup_window`)
    c.dedup_window_ms = None;
    rt().block_on(async {
        let node = Node::open(c.clone()).await.unwrap();
        let log = |s: &str| LogId {
            stream: s.into(),
            writer: "w".into(),
            epoch: 1,
        };
        for i in 0..n {
            let b = Batch::encode(&log(&format!("x{i:06}")), 0, &[(0, &[1u8; 500][..])]);
            assert!(node.append(1, b.unwrap()).await.is_success());
        }
        // the same tail for every n: a sealed segment's worth of one stream after them
        for seq in 0..30 {
            let b = Batch::encode(&log("tail"), seq, &[(seq, &[0u8; 9000][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.apply_retention().await.unwrap();
        assert!(
            node.store.hot_stats().dormant >= n,
            "out of RAM before the restart"
        );
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(node);
        // (a handle of its own: the node's shares it)
        let db = crate::summary::Db::open(&d.path().join("streams.redb"), 1 << 20).unwrap();
        let before = db.reads();
        let node = Node::open(c).await.unwrap();
        let (reads, h) = (db.reads() - before, node.store.hot_stats());
        // and every stream is still there
        let last = log(&format!("x{:06}", n - 1));
        assert_eq!(node.store.frontier(&last).contiguous, 1);
        (reads, h.loads, h.hot)
    })
}

/// Why: a node of millions of streams must restart in time independent of their number
/// (the design notes, S5): it reads its checkpoint and replays the log past it, and a
/// dormant stream stays a summary on disk until something uses it. Counted, not timed: a
/// clock beside other builds says more for the same work.
#[test]
fn a_restart_does_not_rebuild_dormant_streams_so_it_costs_the_same_for_more_of_them() {
    let (few, many) = (restart_with(500), restart_with(4000));
    assert_eq!(few, many, "summaries read, streams loaded, streams in RAM");
    assert!(many.2 <= 2, "only the log's tail in RAM: {many:?}");
}

/// Why: a retention pass writes the compacted streams' snapshots durably, every pass and
/// `__positions` on every node, and it fsynced them on the runtime's own thread. A disk
/// slow under load held the worker for as long, and a node of two workers held both
/// answered nothing for seconds: CI saw a deleted tenant's key neither taken nor refused
/// for 15 s, only rpc timeouts. A pass stalled on its disk holds a blocking thread: the
/// node goes on meanwhile. (The disk: a lock the snapshots' commit to the streams database
/// waits for, held until the runtime says it went on, or for 5 s.)
#[test]
fn a_retention_pass_stalled_on_its_disk_holds_no_worker() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    let disk = Arc::new(std::sync::Mutex::new(()));
    c.hold_checkpoint = Some(disk.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let node = Node::open(c).await.unwrap();
        let (went_on, ran) = std::sync::mpsc::channel();
        let (held, holding) = std::sync::mpsc::channel();
        let stalled = std::thread::spawn(move || {
            let _g = disk.lock().unwrap();
            held.send(()).unwrap();
            ran.recv_timeout(Duration::from_secs(5)).is_err()
        });
        holding.recv().unwrap();
        let pass = {
            let node = node.clone();
            tokio::spawn(async move { node.apply_retention().await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = went_on.send(());
        assert!(
            !stalled.join().unwrap(),
            "the runtime stood while the pass waited on its disk"
        );
        pass.await.unwrap().unwrap();
        let written = node.store.db().snapshot(POSITIONS).unwrap();
        assert!(written.is_some(), "the pass wrote its snapshot");
    });
}

/// Why: a checkpoint commits the store's summary database (redb: its fsyncs), after every
/// retention pass that changed a stream and every relief of a node over its RAM budget,
/// and it did so on the runtime's own thread. Under a loaded disk a commit takes seconds:
/// in-process clusters of two workers stopped answering appends (CI's `append outcome
/// unknown after 20 attempts`). A checkpoint stalled on its disk holds a blocking thread:
/// the node goes on meanwhile. (The disk: a lock the commit waits for, held until the
/// runtime says it went on, or for 5 s.)
#[test]
fn a_checkpoint_stalled_on_its_disk_holds_no_worker() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    let disk = Arc::new(std::sync::Mutex::new(()));
    c.hold_checkpoint = Some(disk.clone());
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let node = Node::open(c).await.unwrap();
        let b = Batch::encode(&log, 0, &[(1, b"e")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let (went_on, ran) = std::sync::mpsc::channel();
        let (held, holding) = std::sync::mpsc::channel();
        let stalled = std::thread::spawn(move || {
            let _g = disk.lock().unwrap();
            held.send(()).unwrap();
            ran.recv_timeout(Duration::from_secs(5)).is_err()
        });
        holding.recv().unwrap();
        let checkpoint = tokio::spawn(async move { node.checkpoint().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = went_on.send(());
        assert!(
            !stalled.join().unwrap(),
            "the runtime stood while the checkpoint waited on its disk"
        );
        checkpoint.await.unwrap().unwrap();
    });
}

/// Why: a checkpoint takes every changed stream's summary under the store's lock
/// (`begin_checkpoint`), and it did so on the runtime's own thread: at 50k streams each
/// pass held a node's appends for 80-110 ms every 10 s. It is taken on a blocking thread:
/// while it holds the lock the runtime goes on, and only what needs the lock waits. (The
/// section: the store's lock, held by another thread until the runtime says it went on,
/// or for 5 s.)
#[test]
fn a_checkpoint_waiting_for_the_store_s_lock_holds_no_worker() {
    let d = tempfile::tempdir().unwrap();
    let c = config(d.path());
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let node = Node::open(c).await.unwrap();
        let b = Batch::encode(&log, 0, &[(1, b"e")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let (went_on, ran) = std::sync::mpsc::channel();
        let (held, holding) = std::sync::mpsc::channel();
        let store = node.store.clone();
        let stalled = std::thread::spawn(move || {
            store.locked(|| {
                held.send(()).unwrap();
                ran.recv_timeout(Duration::from_secs(5)).is_err()
            })
        });
        holding.recv().unwrap();
        let n = node.clone();
        let checkpoint = tokio::spawn(async move { n.checkpoint().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = went_on.send(());
        assert!(
            !stalled.join().unwrap(),
            "the runtime stood while the checkpoint waited for the store's lock"
        );
        checkpoint.await.unwrap().unwrap();
        assert_eq!(node.store.frontier(&log).contiguous, 1);
    });
}

/// Why: before the cap drops segments it vacates them (`Store::vacate`: the index runs of
/// the logs there that need it, and the segments' index for streams out of RAM: 0.3 to
/// 0.9 s a pass at 50,000 streams), and after the drop it trims the store (`Store::trim`,
/// a sweep of the streams under the store's lock: 0.2 to 0.4 s). Both ran on the runtime's
/// thread, which serves the node's requests (the default runtime has one): every append
/// stood meanwhile. Waiting for the store's lock, each holds a blocking thread, and the
/// node goes on.
#[test]
fn the_cap_s_vacate_and_trim_hold_no_worker() {
    let d = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let node = Node::open(config(d.path())).await.unwrap();
        for step in ["vacate", "trim"] {
            let (went_on, ran) = std::sync::mpsc::channel();
            let (held, holding) = std::sync::mpsc::channel();
            let store = node.store.clone();
            let stalled = std::thread::spawn(move || {
                store.locked(|| {
                    held.send(()).unwrap();
                    ran.recv_timeout(Duration::from_secs(5)).is_err()
                })
            });
            holding.recv().unwrap();
            let n = node.clone();
            let task = tokio::spawn(async move {
                match step {
                    "vacate" => n.vacate(vec![]).await.map(drop),
                    _ => n.trim(0).await,
                }
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = went_on.send(());
            assert!(
                !stalled.join().unwrap(),
                "the runtime stood while the cap's {step} waited for the store's lock"
            );
            task.await.unwrap().unwrap();
        }
    });
}

/// Why: a retention pass moves the batches of sealed segments out of RAM (`absorb`), a
/// slice at a time so that appends take the store's lock between two; and before that it
/// waits for the last sealed segment's index. It did both on the runtime's own thread,
/// where the appends it let in are served: at 50k streams a pass held a node's appends
/// for 200 ms every 10 s (p999 ack 200 ms). A pass waiting on a segment's index, or
/// absorbing it, holds a blocking thread: the node goes on meanwhile. (The disk: a lock
/// the index write waits for, held until the runtime says it went on, or for 5 s.)
#[test]
fn a_retention_pass_absorbing_a_segment_holds_no_worker() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.segment_size = 64 << 10;
    let disk = Arc::new(std::sync::Mutex::new(()));
    c.storage_failpoints.hold_index = Some(disk.clone());
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let node = Node::open(c).await.unwrap();
        let (went_on, ran) = std::sync::mpsc::channel();
        let (held, holding) = std::sync::mpsc::channel();
        let stalled = std::thread::spawn(move || {
            let _g = disk.lock().unwrap();
            held.send(()).unwrap();
            ran.recv_timeout(Duration::from_secs(5)).is_err()
        });
        holding.recv().unwrap();
        // one sealed segment, its index held (a second roll would wait for it)
        for seq in 0..3 {
            let b = Batch::encode(&log, seq, &[(seq, &[7u8; 24 << 10][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        assert!(node.wal.stats.segments.load(Ordering::Relaxed) > 1);
        let n = node.clone();
        let pass = tokio::spawn(async move { n.apply_retention().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = went_on.send(());
        assert!(
            !stalled.join().unwrap(),
            "the runtime stood while the pass waited on a segment's index"
        );
        pass.await.unwrap().unwrap();
        assert_eq!(node.store.frontier(&log).contiguous, 3);
    });
}
