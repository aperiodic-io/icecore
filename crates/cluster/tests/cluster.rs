//! In-process multi-node tests over real loopback TCP sockets.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use icecore_cluster::client::{MeshClient, Writer};
use icecore_cluster::node::{Node, NodeConfig, PeerConfig};
use icecore_cluster::proto::*;
use icecore_cluster::transport::Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/// The streams database of the node of `cfg` (shared with the node if it is still open).
fn streams_db(cfg: &NodeConfig) -> icecore_cluster::summary::Db {
    icecore_cluster::summary::Db::open(&cfg.data_dir.join("streams.redb"), 1 << 20).unwrap()
}

/// The list the node of `cfg` adopted, as its streams database holds it (`Db::placement`).
fn placement_of(cfg: &NodeConfig) -> String {
    let b = streams_db(cfg).placement().unwrap().unwrap_or_default();
    String::from_utf8(b).unwrap()
}

/// Puts `b` in the node's streams database as the list it adopted (an operator's tool would not).
fn set_placement(cfg: &NodeConfig, b: &[u8]) {
    streams_db(cfg).set_placement(b).unwrap();
}

struct Cluster {
    cfgs: Vec<NodeConfig>,
    addrs: Vec<Addr>,
    /// Each node's port, held for as long as the cluster is, so no other test takes it before
    /// the node listens on it or while it is stopped: bound with SO_REUSEADDR (as the node
    /// binds) but not listening, so a node not started, or stopped, refuses connections.
    _reserved: Vec<tokio::net::TcpSocket>,
    _dir: tempfile::TempDir,
}

/// The longest a test that asks what a step does, not how soon, waits for it: a peer's answer
/// (its fdatasync included, which a loaded runner took longer than the suite's 500 ms), a
/// client's request, an append's attempts. A step that stalls still fails, at this.
const PATIENCE: Duration = Duration::from_secs(120);

fn cluster(n: u32, domains: &[&str]) -> Cluster {
    let dir = tempfile::tempdir().unwrap();
    let mut addrs = Vec::new();
    let mut socks = Vec::new();
    let mut sockets = Vec::new();
    for _ in 0..n {
        let s = tokio::net::TcpSocket::new_v4().unwrap();
        s.set_reuseaddr(true).unwrap();
        s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let port = s.local_addr().unwrap().port();
        sockets.push(s);
        socks.push(format!("127.0.0.1:{port}").parse().unwrap());
        addrs.push(format!("tcp://127.0.0.1:{port}"));
    }
    let cfgs = (0..n)
        .map(|i| {
            let mut c = icecore_node::test_util::single(
                i,
                domains[i as usize],
                dir.path().join(format!("n{i}")),
                "secret-token".into(),
            );
            c.dedup_window_ms = Some(300_000); // (off unless configured: these drop duplicates)
            c.listen_tcp = Some(socks[i as usize]);
            c.peers = (0..n)
                .filter(|&j| j != i)
                .map(|j| PeerConfig {
                    id: j,
                    domain: domains[j as usize].into(),
                    addr: addrs[j as usize].clone(),
                })
                .collect();
            c.rpc_timeout_ms = 500;
            c.repair_interval_ms = 1_000_000; // tests trigger repair explicitly
            c.segment_size = 1 << 20;
            c
        })
        .collect();
    Cluster {
        cfgs,
        addrs: addrs.iter().map(|a| a.parse().unwrap()).collect(),
        _reserved: sockets,
        _dir: dir,
    }
}

async fn start(c: &Cluster, i: usize) -> Arc<Node> {
    let node = Node::open(c.cfgs[i].clone()).await.unwrap();
    node.spawn_listeners().await.unwrap();
    node
}

/// Why: a node a test stops and starts again keeps its port meanwhile. Let go, it was free to
/// another test's bind to port 0, and a node there (the same token, the same ids) took a
/// peer's replicate as the stopped node's: an earlier change's test (1), where a standby's fill was
/// acknowledged on "both" nodes with one of them down.
#[tokio::test]
async fn a_stopped_node_s_port_is_held_until_it_starts_again() {
    let c = cluster(1, &["a"]);
    let at = c.cfgs[0].listen_tcp.unwrap();
    for _ in 0..2 {
        start(&c, 0).await.shutdown().await;
        // (its listener is gone once a connection is refused: `shutdown` aborts it)
        while tokio::net::TcpStream::connect(at).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let other = tokio::net::TcpSocket::new_v4().unwrap();
        assert!(other.bind(at).is_err(), "{at} is free to another test");
    }
}


async fn client(c: &Cluster) -> Arc<MeshClient> {
    let mc = MeshClient::new(c.addrs.clone(), "secret-token".into()).unwrap();
    // keep failing tests fast
    let mc = Arc::into_inner(mc).unwrap();
    let mut mc = mc;
    mc.rpc_timeout = Duration::from_millis(2000);
    mc.append_deadline = Duration::from_secs(3);
    // the tests name the node that answers: no twin sent to the next (`hedge_after`)
    mc.hedge_after = mc.rpc_timeout;
    Arc::new(mc)
}

async fn status(mc: &MeshClient, node: usize) -> Status {
    match mc.control(node, &Control::Status).await.unwrap() {
        ControlResp::Status(s) => s,
        r => panic!("{r:?}"),
    }
}

/// Why: `icecore-node serve` (by default) runs a node's network, replication and
/// group-commit handoff on one thread. Nothing in the node may block that thread: three nodes
/// and their client sharing one current-thread runtime still replicate every append to three.
#[tokio::test(flavor = "current_thread")]
async fn three_nodes_replicate_on_one_current_thread_runtime() {
    let c = cluster(3, &["a", "b", "c"]);
    let _n: Vec<_> = start_all(&c).await;
    let mc = client(&c).await;
    let mut w = Writer::new(mc.clone(), "s", "w1", 1, 0, 3);
    for i in 0..50u64 {
        let r = w.append(&[(i, format!("e{i}").as_bytes())]).await.unwrap();
        assert_eq!(r.ack.copies, 3, "{r:?}");
    }
    for n in 0..3 {
        assert_eq!(status(&mc, n).await.events, 50);
    }
}

async fn start_all(c: &Cluster) -> Vec<Arc<Node>> {
    let mut v = Vec::new();
    for i in 0..3 {
        v.push(start(c, i).await);
    }
    v
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_replication_degraded_and_repair() {
    let c = cluster(3, &["a", "b", "c"]);
    let _n0 = start(&c, 0).await;
    let _n1 = start(&c, 1).await;
    let mc = client(&c).await;

    // Only two of three nodes up: durable-2 succeeds, durable-3 cannot.
    let mut w = Writer::new(mc.clone(), "s", "w1", 1, 0, 2);
    for i in 0..20u64 {
        let r = w
            .append(&[(100 - i, format!("e{i}").as_bytes())])
            .await
            .unwrap();
        assert!(r.ack.copies >= 2, "{r:?}");
        assert_eq!(r.ack.nodes & 0b11, 0b11);
    }
    let mut w3 = Writer::new(mc.clone(), "s", "w3", 1, 0, 3);
    let err = w3.append(&[(1, b"x")]).await.unwrap_err().to_string();
    assert!(err.contains("unknown"), "{err}");

    // Node 2 joins and repairs everything it missed.
    let n2 = start(&c, 2).await;
    let (fetched, errors) = pass(&n2).await;
    assert!(errors.is_empty(), "{errors:?}");
    // w1's 20 batches, plus w3's batch, which nodes 0 and 1 stored
    // even though its durable-3 append returned unknown.
    assert_eq!(fetched, 21);
    let s2 = status(&mc, 2).await;
    assert_eq!(s2.events, 21);
    let f = s2.logs.iter().find(|f| f.log.writer == "w1").unwrap();
    assert_eq!((f.contiguous, f.high), (20, 20));

    // Now durable-3 works and the same-bytes retry is idempotent.
    let r = w3.append(&[(1, b"x")]).await.unwrap();
    assert_eq!(r.ack.copies, 3);

    // Event-time ordered read from any node is identical.
    let read = |n| {
        let mc = mc.clone();
        async move {
            match mc
                .control(
                    n,
                    &Control::Read {
                        stream: "s".into(),
                        from_time_us: 0,
                        limit: 100,
                    },
                )
                .await
                .unwrap()
            {
                ControlResp::Read { events, .. } => events,
                r => panic!("{r:?}"),
            }
        }
    };
    let e0 = read(0).await;
    assert_eq!(e0.len(), 21);
    assert!(
        e0.windows(2)
            .all(|w| w[0].event_time_us <= w[1].event_time_us)
    );
    assert_eq!(e0[0].payload, Bytes::from_static(b"x")); // event time 1
    assert_eq!(read(2).await, e0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_client_fails_over_to_the_next_node_when_its_preferred_one_is_down() {
    let c = cluster(3, &["a", "b", "c"]);
    // node 2 is down: a client preferring it wraps around to node 0
    for i in 0..2 {
        start(&c, i).await;
    }
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
    let r = mc.append(2, &b, 1).await.unwrap();
    assert_eq!((r.node, r.attempts), (0, 2));
}

/// Why: an append through a node that does not hold its stream is passed to one of the
/// stream's nodes, and its answer is the client's. The first that answers it is the answer:
/// the batch is stored, `Ok`, and the stream's other nodes are not asked to append it again
/// (a hop each, for nothing: replication brought it to them).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_passed_on_is_answered_by_the_first_of_its_nodes() {
    let c = cluster(5, &["a", "b", "c", "d", "e"]);
    let mut nodes = vec![];
    for i in 0..5 {
        nodes.push(start(&c, i).await);
    }
    let mc = client(&c).await;
    let ids: Vec<(u32, &str)> = c.cfgs.iter().map(|c| (c.id, c.domain.as_str())).collect();
    let holders = icecore_cluster::placement::nodes_of("s", &ids, 3);
    let via = (0..5u32).find(|i| !holders.contains(i)).unwrap() as usize;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
    let f = mc
        .call(via, Kind::Append, encode_append(2, &b))
        .await
        .unwrap();
    let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
    assert_eq!(ack.status, AckStatus::Ok);
    // (the stream's nodes were asked to append it once over all: the first took it, and
    // replicated it to the others, which a request to append it again would only repeat)
    let appends = |m: String| -> u64 {
        let ok = m
            .lines()
            .filter(|l| l.starts_with("icecore_requests_total{kind=\"append\""));
        ok.map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
            .sum()
    };
    let asked: u64 = holders
        .iter()
        .map(|&i| appends(nodes[i as usize].local.metrics()))
        .sum();
    assert_eq!(asked, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idempotent_retry_and_conflict() {
    let c = cluster(3, &["a", "b", "c"]);
    for i in 0..3 {
        start(&c, i).await;
    }
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 9,
    };
    let b = Batch::encode(&log, 0, &[(5, b"one"), (6, b"two")]).unwrap();
    let r1 = mc.append(0, &b, 2).await.unwrap();
    // Retry of the same bytes through a *different* node: duplicate, no new data.
    let r2 = mc.append(1, &b, 2).await.unwrap();
    assert!(r1.ack.is_success() && r2.ack.is_success());
    tokio::time::sleep(Duration::from_millis(300)).await; // let the third copy land
    for n in 0..3 {
        assert_eq!(status(&mc, n).await.events, 2, "node {n}");
    }
    // Same identity, different content: refused everywhere.
    let bad = Batch::encode(&log, 1, &[(6, b"TWO")]).unwrap();
    for n in 0..3 {
        let e = mc.append(n, &bad, 1).await.unwrap_err().to_string();
        assert!(e.contains("Conflict"), "{e}");
    }
    // Impossible copy count is rejected without side effects.
    let other = Batch::encode(&log, 2, &[(7, b"three")]).unwrap();
    let e = mc.append(0, &other, 4).await.unwrap_err().to_string();
    assert!(e.contains("Rejected"), "{e}");
    assert_eq!(status(&mc, 0).await.events, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_domain_labels_do_not_count_as_copies() {
    // Nodes 0 and 1 share domain "a": only two independent domains exist.
    let c = cluster(3, &["a", "a", "b"]);
    for i in 0..3 {
        start(&c, i).await;
    }
    let mc = client(&c).await;
    let mut w = Writer::new(mc.clone(), "s", "w", 1, 0, 2);
    let r = w.append(&[(1, b"x")]).await.unwrap();
    assert_eq!(r.ack.copies, 2);
    assert_eq!(
        (r.ack.nodes & 0b011).count_ones(),
        1,
        "one node of a domain holds a stream: its copies there would be lost together"
    );
    let mut w3 = Writer::new(mc.clone(), "s", "w3", 1, 0, 3);
    assert!(
        w3.append(&[(1, b"x")])
            .await
            .unwrap_err()
            .to_string()
            .contains("Rejected")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_cannot_replicate_and_bad_tokens_are_refused() {
    let c = cluster(1, &["a"]);
    start(&c, 0).await;
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
    let e = mc
        .call(0, Kind::Replicate, encode_replicate(0, &b))
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("non-peer"), "{e}");
    let bad = MeshClient::new(c.addrs.clone(), "wrong".into()).unwrap();
    assert!(bad.control(0, &Control::Status).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_recovers_from_wal() {
    let c = cluster(1, &["a"]);
    let cfg = c.cfgs[0].clone();
    {
        let node = Node::open(cfg.clone()).await.unwrap();
        for i in 0..5u64 {
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let a = node
                .append(1, Batch::encode(&log, i, &[(i, b"p")]).unwrap())
                .await;
            assert!(a.is_success());
        }
        drop(node);
    }
    tokio::time::sleep(Duration::from_millis(100)).await; // WAL thread releases lock
    let node = Node::open(cfg).await.unwrap();
    assert_eq!(node.local.store.totals().1, 5);
    assert_eq!(node.local.store.frontiers(None)[0].contiguous, 5);
}

/// A live feed starts when `subscribe` returns, not whenever the node gets round to it: the
/// node confirms the feed's starting point, so a batch written right after subscribing is never
/// taken for history and skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_node_confirms_a_feed_before_it_carries_anything() {
    let c = cluster(1, &["a"]);
    start(&c, 0).await;
    let t = Duration::from_secs(2);
    let conn = icecore_cluster::transport::connect(&c.addrs[0], t)
        .await
        .unwrap();
    let hello = Hello {
        token: "secret-token".into(),
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    conn.call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
        .await
        .unwrap();
    for cursor in [vec![], vec![("w".to_string(), 1, 0)]] {
        let sub = Subscribe {
            stream: "s".into(),
            cursor,
        };
        let mut rx = conn
            .subscribe(Kind::Subscribe, serde_json::to_vec(&sub).unwrap().into(), 8)
            .await
            .unwrap();
        let f = tokio::time::timeout(t, rx.recv())
            .await
            .expect("no confirmation with nothing written")
            .unwrap();
        assert!(f.body.is_empty(), "a start marker, not a batch");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_subscribers_receive_everything_in_writer_order() {
    let c = cluster(3, &["a", "b", "c"]);
    let mut nodes = vec![];
    for i in 0..3 {
        nodes.push(start(&c, i).await);
    }
    let mc = client(&c).await;
    // History written before anyone subscribes.
    let mut w1 = Writer::new(mc.clone(), "s", "w1", 1, 0, 2);
    for i in 0..10u64 {
        w1.append(&[(i, b"old")]).await.unwrap();
    }
    // An ack needs 2 copies and the third can land after it: repair (off in these tests, every
    // second in production) brings it in, so the subscribing nodes hold all the history.
    for n in &nodes[1..] {
        assert!(pass(n).await.1.is_empty());
    }
    let mut replay = mc.tail(2, "s", vec![]).await.unwrap();
    let mut live = mc
        .tail(1, "s", mc.end(1, "s").await.unwrap())
        .await
        .unwrap();
    let other = mc.end(1, "other-stream").await.unwrap();
    let mut other = mc.tail(1, "other-stream", other).await.unwrap();
    // Live traffic from two writers through different nodes.
    let mut w2 = Writer::new(mc.clone(), "s", "w2", 1, 1, 2);
    for i in 0..50u64 {
        w1.append(&[(100 + i, b"new")]).await.unwrap();
        w2.append(&[(100 + i, b"new"), (101 + i, b"new2")])
            .await
            .unwrap();
    }
    async fn drain(
        s: &mut icecore_cluster::client::Tail,
        events: u64,
    ) -> std::collections::HashMap<String, Vec<u64>> {
        let mut got: std::collections::HashMap<String, Vec<u64>> = Default::default();
        let mut n = 0;
        while n < events {
            let b = tokio::time::timeout(Duration::from_secs(5), s.next())
                .await
                .expect("feed stalled")
                .unwrap()
                .unwrap();
            n += b.count as u64;
            got.entry(b.id.log.writer.clone())
                .or_default()
                .push(b.id.first_seq);
        }
        got
    }
    let r = drain(&mut replay, 10 + 50 + 100).await;
    assert_eq!(r["w1"], (0..60).collect::<Vec<_>>());
    assert_eq!(r["w2"], (0..50).map(|i| i * 2).collect::<Vec<_>>());
    let l = drain(&mut live, 50 + 100).await;
    assert_eq!(
        l["w1"],
        (10..60).collect::<Vec<_>>(),
        "live feed starts at subscribe time"
    );
    assert_eq!(l["w2"].len(), 50);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), other.next())
            .await
            .is_err(),
        "stream filter"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replicas_dedup_index_is_warm_so_a_failover_still_drops_duplicates() {
    // Producer replica a's events land on node 0 and are replicated; replica b's copies then
    // reach node 1 (as after node 0 fails): node 1 drops them, having recorded a's ids.
    let c = cluster(3, &["a", "b", "c"]);
    let nodes: Vec<_> = futures::future::join_all((0..3).map(|i| start(&c, i))).await;
    let mc = client(&c).await;
    let log = |w: &str| LogId {
        stream: "raw.trades.x".into(),
        writer: w.into(),
        epoch: 1,
    };
    let a = Batch::encode_keyed(&log("a"), 0, &[(1, b"t1", b"x"), (2, b"t2", b"y")]).unwrap();
    mc.append(0, &a, 3).await.unwrap();
    let b = Batch::encode_keyed(&log("b"), 0, &[(1, b"t2", b"y"), (3, b"t3", b"z")]).unwrap();
    let r = mc.append(1, &b, 3).await.unwrap();
    assert_eq!(r.node, 1);
    let (evs, _) = nodes[1].local.store.read("raw.trades.x", 0, 100).unwrap();
    let mut got: Vec<_> = evs
        .iter()
        .map(|e| (e.writer.clone(), e.payload.clone()))
        .collect();
    got.sort();
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(nodes[1].local.status().dedup_dropped >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_committed_through_one_node_is_read_on_another() {
    let c = cluster(3, &["a", "b", "c"]);
    let nodes: Vec<_> = futures::future::join_all((0..3).map(|i| start(&c, i))).await;
    let log = LogId {
        stream: "raw.trades.x".into(),
        writer: "p".into(),
        epoch: 1,
    };
    let pos: icecore_cluster::store::Cursor = [(log, 42)].into_iter().collect();
    nodes[0]
        .commit_position("archiver", "raw.trades.x", &pos)
        .await
        .unwrap();
    // replicated to at least one peer before the commit returns; repair brings the third
    let held = nodes
        .iter()
        .filter(|n| n.local.position("archiver", "raw.trades.x") == Some(pos.clone()))
        .count();
    assert!(held >= 2, "{held}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_is_acknowledged_only_once_the_accepting_node_holds_it() {
    // Two peers holding a batch is not enough: the accepting node's own copy must be durable
    // (reads there right after the ack see it, and a batch whose duplicates were dropped is acked
    // only after the batches that claimed them, which the accepting node's log orders).
    let mut c = cluster(3, &["a", "b", "c"]);
    c.cfgs[0].storage_failpoints.fail_data_sync_after = Some(0);
    let _nodes: Vec<_> = futures::future::join_all((0..3).map(|i| start(&c, i))).await;
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
    let ack = mc
        .call(0, Kind::Append, encode_append(2, &b))
        .await
        .unwrap();
    let ack = icecore_cluster::node::parse_frame_ack(&ack).unwrap();
    assert!(
        !ack.is_success(),
        "acknowledged without the accepting node's copy: {ack:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_read_over_rpc_answers_in_frames_that_fit() {
    // a reader asking for "everything" over a backlog larger than a frame gets it in steps:
    // one oversized answer would be refused by its own transport, and the reader would stall
    let mut c = cluster(1, &["a"]);
    c.cfgs[0].segment_size = 64 << 20;
    let _node = start(&c, 0).await;
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let big = vec![7u8; 1 << 20];
    for seq in 0..20 {
        let b = Batch::encode(&log, seq, &[(seq, &big[..])]).unwrap();
        mc.append(0, &b, 1).await.unwrap();
    }
    let ControlResp::Cursor {
        cursor: Some(start),
        ..
    } = mc
        .control(
            0,
            &Control::CursorAt {
                stream: "s".into(),
                time_ms: 0,
            },
        )
        .await
        .unwrap()
    else {
        panic!("no cursor")
    };
    assert_eq!(start, [("w".to_string(), 1, 0)], "the stream's start");
    let read = Control::ReadCursor {
        stream: "s".into(),
        cursor: start,
        max_bytes: u32::MAX,
        times: false,
    };
    let f = mc
        .call(
            0,
            Kind::Control,
            Bytes::from(serde_json::to_vec(&read).unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(f.kind, Kind::Batches);
    let mut body = &f.body[..];
    let mut n = 0;
    while !body.is_empty() {
        let len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
        body = &body[4 + len..];
        n += 1;
    }
    assert!((1..20).contains(&n), "{n} of 20 batches in one answer");
    assert!(
        f.body.len() <= MAX_FRAME_BYTES / 2 + (1 << 21),
        "{}",
        f.body.len()
    );
    // a reader's cursor is honoured: from seq 19 only the last batch comes back
    let read = Control::ReadCursor {
        stream: "s".into(),
        cursor: vec![("w".to_string(), 1, 19)],
        max_bytes: u32::MAX,
        times: false,
    };
    let f = mc
        .call(
            0,
            Kind::Control,
            Bytes::from(serde_json::to_vec(&read).unwrap()),
        )
        .await
        .unwrap();
    let len = u32::from_le_bytes(f.body[..4].try_into().unwrap()) as usize;
    assert_eq!(f.body.len(), 4 + len, "one batch");
    assert_eq!(Batch::parse(f.body.slice(4..)).unwrap().id.first_seq, 19);
    // repair's FetchLog answers within a frame the same way
    let fetch = Control::FetchLog {
        log,
        from_seq: 0,
        max_bytes: u32::MAX,
        times: false,
        end: None,
    };
    let f = mc
        .call(
            0,
            Kind::Control,
            Bytes::from(serde_json::to_vec(&fetch).unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(f.kind, Kind::Batches);
    assert!(
        (1..=MAX_FRAME_BYTES / 2 + (1 << 21)).contains(&f.body.len()),
        "{}",
        f.body.len()
    );
}

/// Forwards connections to `to`, counting the FetchLog requests that pass through.
async fn counting_proxy(to: std::net::SocketAddr) -> (String, Arc<AtomicU64>) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("tcp://{}", l.local_addr().unwrap());
    let n = Arc::new(AtomicU64::new(0));
    let count = n.clone();
    tokio::spawn(async move {
        while let Ok((inbound, _)) = l.accept().await {
            let out = tokio::net::TcpStream::connect(to).await.unwrap();
            let (mut ir, mut iw) = inbound.into_split();
            let (mut or, mut ow) = out.into_split();
            tokio::spawn(async move { tokio::io::copy(&mut or, &mut iw).await });
            let count = count.clone();
            tokio::spawn(async move {
                let mut buf = bytes::BytesMut::new();
                while let Ok(Some(f)) = icecore_cluster::rpc::read_frame(&mut ir, &mut buf).await {
                    if f.kind == Kind::Control
                        && matches!(
                            serde_json::from_slice(&f.body),
                            Ok(Control::FetchLog { .. })
                        )
                    {
                        count.fetch_add(1, Ordering::Relaxed);
                    }
                    let mut b = bytes::BytesMut::new();
                    f.encode_into(&mut b);
                    if ow.write_all(&b).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (addr, n)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repair_pulls_what_a_node_lacks_in_as_few_requests_as_it_takes() {
    // anti-entropy runs on every node all the time: it pulls a lagging log in 4 MiB steps up to
    // the peer's high, and asks nothing about a log the node already holds
    let mut c = cluster(2, &["a", "b"]);
    for cfg in &mut c.cfgs {
        cfg.segment_size = 64 << 20;
    }
    let n1 = start(&c, 1).await;
    let (proxy, fetches) = counting_proxy(c.cfgs[1].listen_tcp.unwrap()).await;
    c.cfgs[0].peers[0].addr = proxy;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let big = vec![7u8; 1 << 20];
    for seq in 0..6 {
        let b = Batch::encode(&log, seq, &[(seq, &big[..])]).unwrap();
        assert!(n1.append(1, b).await.is_success());
    }
    // node 0 was not there to be handed the batches: it gets the log by repair only
    let n0 = start(&c, 0).await;
    let (fetched, errors) = pass(&n0).await;
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(fetched, 6, "the whole log, not its first 4 MiB");
    assert_eq!(
        fetches.load(Ordering::Relaxed),
        2,
        "4 MiB, then the rest; none past the peer's high"
    );
    let (fetched, _) = pass(&n0).await;
    assert_eq!(fetched, 0);
    assert_eq!(
        fetches.load(Ordering::Relaxed),
        2,
        "nothing asked for a log it holds"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_subscriber_gets_a_logs_batches_that_land_out_of_order() {
    // A replica can store a log's seq 1 before seq 0 (its replicate requests run
    // concurrently). A subscriber that was already listening must still get seq 0: the feed
    // joins a log that is new to it at its start, not at the first batch that happens to land.
    let c = cluster(1, &["a"]);
    let n = start(&c, 0).await;
    let mc = client(&c).await;
    let mut live = live_from_now(&mc, 0, "s").await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in [1, 0, 2] {
        let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
        assert!(n.append(1, b).await.is_success());
    }
    let mut got = vec![];
    for _ in 0..3 {
        got.push(pushed(&mut live, Duration::from_secs(5)).await.id.first_seq);
    }
    assert_eq!(got, [0, 1, 2]);
}

/// A live feed of `stream` from now on node `node` (a feed of several streams, of one): it
/// joins each writer log at its live start (`Node::many_feed`, `in_log_order`).
async fn live_from_now(mc: &MeshClient, node: usize, stream: &str) -> icecore_cluster::client::Many {
    let mut feed = mc.subscribe_many(node, &[stream.into()]).await.unwrap();
    match feed.next().await {
        Some(Ok(icecore_cluster::client::Fed::Changed(c))) => assert_eq!(c.added, [stream]),
        other => panic!("not the feed's answer: {other:?}"),
    }
    feed
}

/// The next batch a live feed pushes, within `t`.
async fn pushed(feed: &mut icecore_cluster::client::Many, t: Duration) -> Batch {
    match tokio::time::timeout(t, feed.next()).await {
        Ok(Some(Ok(icecore_cluster::client::Fed::Batch(b)))) => b,
        other => panic!(
            "the feed stalled or ended: {:?}",
            other.map(|o| o.map(|r| r.is_ok()))
        ),
    }
}

#[test]
fn an_address_prints_as_configured() {
    // errors and logs name peers by the address an operator wrote
    let a: Addr = "tcp://127.0.0.1:7001".parse().unwrap();
    assert_eq!(a.to_string(), "tcp://127.0.0.1:7001");
}

/// A live feed that joins a log behind a gap (a node made its batches durable out of order, as
/// pipelined appends and repair do) must carry the batches past the gap once it fills: the
/// client joins the log at the first batch it sees and waits for each next one in sequence.
/// The feed used to skip batches durable before it started, so the client held everything
/// after them for good. Found by crates/models/src/livefeed.rs (MC_livefeed_skip).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_feed_that_joins_behind_a_gap_delivers_everything_after_it() {
    let c = cluster(1, &["a"]);
    let node = start(&c, 0).await;
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = |seq: u64| Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
    for seq in [0, 1, 3] {
        assert!(node.append(1, b(seq)).await.is_success());
    }
    let mut sub = live_from_now(&mc, 0, "s").await;
    for seq in [2, 4] {
        assert!(node.append(1, b(seq)).await.is_success());
    }
    let mut got = vec![];
    while got.len() < 3 {
        got.push(pushed(&mut sub, Duration::from_secs(2)).await.id.first_seq);
    }
    assert_eq!(got, vec![2, 3, 4]);
}

/// The bytes node `n` holds at batch identity `id`, if any.
async fn held(mc: &MeshClient, n: usize, id: &BatchId) -> Option<Bytes> {
    let c = Control::Fetch {
        ids: vec![id.clone()],
    };
    let f = mc
        .call(
            n,
            Kind::Control,
            Bytes::from(serde_json::to_vec(&c).unwrap()),
        )
        .await
        .unwrap();
    (f.body.len() > 4).then(|| f.body.slice(4..))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_missed_a_batch_gives_up_other_bytes_under_its_identity() {
    // Why: node 2 was down while X was acknowledged on nodes 0 and 1. A writer that reuses X's
    // identity with other bytes Y at node 2 is refused, but node 2 kept Y: repair compares
    // frontiers, which agree, so node 2 never served the acknowledged X, not even after repair.
    let c = cluster(3, &["a", "b", "c"]);
    let (_n0, _n1) = (start(&c, 0).await, start(&c, 1).await);
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 3,
    };
    let x = Batch::encode(&log, 0, &[(1, b"acknowledged")]).unwrap();
    let id = Batch::parse(x.clone()).unwrap().id;
    assert!(mc.append(0, &x, 2).await.unwrap().ack.is_success());
    let n2 = start(&c, 2).await;
    let y = Batch::encode(&log, 0, &[(1, b"other bytes")]).unwrap();
    let e = mc.append(2, &y, 2).await.unwrap_err().to_string();
    assert!(e.contains("Conflict"), "{e}");
    let mut ok = false;
    for _ in 0..50 {
        if held(&mc, 2, &id).await.as_ref() == Some(&x) {
            ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ok, "node 2 holds {:?}", held(&mc, 2, &id).await);
    assert_eq!(status(&mc, 2).await.events, 1, "the other bytes are gone");
    // and it stays that way across a restart (recovery keeps the replacement)
    // (its listeners and connections still hold it: stopped, its log is free)
    n2.shutdown().await;
    drop(n2);
    let n2 = Node::open(c.cfgs[2].clone()).await.unwrap();
    assert_eq!(n2.local.store.get(&id).map(|b| b.bytes), Some(x));
    assert_eq!(n2.local.store.totals().1, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conflict_without_a_majority_changes_nothing() {
    // Why: one node against one is no majority; neither may give up its bytes for the other's
    let c = cluster(2, &["a", "b"]);
    let _n0 = start(&c, 0).await;
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 4,
    };
    let x = Batch::encode(&log, 0, &[(1, b"first")]).unwrap();
    let id = Batch::parse(x.clone()).unwrap().id;
    assert!(mc.append(0, &x, 1).await.unwrap().ack.is_success());
    let n1 = start(&c, 1).await;
    let y = Batch::encode(&log, 0, &[(1, b"second")]).unwrap();
    assert!(mc.append(1, &y, 2).await.is_err());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(held(&mc, 0, &id).await, Some(x));
    // (kept, and served to no reader: `contest`)
    assert_eq!(n1.local.store.get(&id).map(|b| b.bytes), Some(y));
    assert_eq!(held(&mc, 1, &id).await, None);
}

/// The cleaner copies what streams retain forward before the node cap drops old segments. A
/// copy keeps its batch's identity and bytes: a live feed must not push it again, a replay
/// delivers each batch once in order, and repair finds nothing missing or conflicting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_copied_forward_is_not_new_to_feeds_or_peers() {
    let mut c = cluster(2, &["a", "b"]);
    for cfg in &mut c.cfgs {
        cfg.segment_size = 64 << 10;
        cfg.retention_bytes = Some(4 * (64 << 10));
        cfg.streams.insert(
            "low".into(),
            icecore_cluster::node::StreamConfig {
                retention_bytes: Some(1 << 20),
                ..Default::default()
            },
        );
    }
    let n0 = start(&c, 0).await;
    let n1 = start(&c, 1).await;
    let mc = client(&c).await;
    let mut low = Writer::new(mc.clone(), "low", "w", 1, 0, 2);
    for i in 0..20u64 {
        low.append(&[(i, &[1u8; 900][..])]).await.unwrap();
    }
    // a raw live feed on node 0: every push it gets, as the node sends it
    let t = Duration::from_secs(2);
    let conn = icecore_cluster::transport::connect(&c.addrs[0], t)
        .await
        .unwrap();
    let hello = Hello {
        token: "secret-token".into(),
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    conn.call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
        .await
        .unwrap();
    let sub = Subscribe {
        stream: "low".into(),
        cursor: mc.end(0, "low").await.unwrap(),
    };
    let mut raw = conn
        .subscribe(
            Kind::Subscribe,
            serde_json::to_vec(&sub).unwrap().into(),
            1024,
        )
        .await
        .unwrap();
    assert!(
        raw.recv().await.unwrap().body.is_empty(),
        "the start marker"
    );
    let mut high = Writer::new(mc.clone(), "high", "w", 1, 0, 2);
    for round in 0..10u64 {
        for i in 0..100u64 {
            high.append(&[(round * 100 + i, &[2u8; 900][..])])
                .await
                .unwrap();
        }
        for n in [&n0, &n1] {
            n.local.apply_retention().await.unwrap();
        }
    }
    let copied = n0
        .local
        .metrics()
        .lines()
        .find_map(|l| l.strip_prefix("icecore_retention_copied_batches_total "))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap();
    assert!(
        copied >= 40,
        "low was copied forward, again and again: {copied}"
    );
    low.append(&[(20, b"new")]).await.unwrap();
    let f = tokio::time::timeout(t, raw.recv()).await.unwrap().unwrap();
    let b = Batch::parse(f.body).unwrap();
    assert_eq!(
        b.id.first_seq, 20,
        "the first push is the new batch, no copy"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(300), raw.recv())
            .await
            .is_err(),
        "and nothing else"
    );
    // a replay gets each batch once, in order
    let mut replay = mc.tail(0, "low", vec![]).await.unwrap();
    for seq in 0..21 {
        let b = tokio::time::timeout(t, replay.next())
            .await
            .expect("replay stalled")
            .unwrap()
            .unwrap();
        assert_eq!(b.id.first_seq, seq);
    }
    // repair: the same identities and bytes on both nodes, nothing to fetch
    for n in [&n0, &n1] {
        assert_eq!(pass(n).await, (0, vec![]));
    }
    let log = LogId {
        stream: "low".into(),
        writer: "w".into(),
        epoch: 1,
    };
    assert_eq!(
        n0.local.store.log_batches(&log, 0, 1 << 20).unwrap(),
        n1.local.store.log_batches(&log, 0, 1 << 20).unwrap()
    );
    assert_eq!(
        n0.local.store.log_batches(&log, 0, 1 << 20).unwrap().len(),
        21
    );
    assert_eq!(
        n0.local.store.frontiers(Some("low")),
        n1.local.store.frontiers(Some("low"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_got_a_batch_by_repair_drops_a_later_duplicate_of_its_events() {
    // node 2 was down while producer a's event went to nodes 0 and 1; once it has repaired, a
    // producer replica's copy of that event landing on node 2 (its preferred node, back) is a
    // duplicate there too
    let c = cluster(3, &["a", "b", "c"]);
    let _n0 = start(&c, 0).await;
    let _n1 = start(&c, 1).await;
    let mc = client(&c).await;
    let log = |w: &str| LogId {
        stream: "s".into(),
        writer: w.into(),
        epoch: 1,
    };
    let ev: [(u64, &[u8], &[u8]); 1] = [(1, b"k", b"from-a")];
    mc.append(0, &Batch::encode_keyed(&log("a"), 0, &ev).unwrap(), 2)
        .await
        .unwrap();
    let n2 = start(&c, 2).await;
    let (fetched, errors) = pass(&n2).await;
    assert!(errors.is_empty() && fetched == 1, "{fetched} {errors:?}");
    let ev: [(u64, &[u8], &[u8]); 1] = [(2, b"k", b"from-b")];
    assert!(
        n2.append(1, Batch::encode_keyed(&log("b"), 0, &ev).unwrap())
            .await
            .is_success()
    );
    let (evs, _) = n2.local.store.read("s", 0, 1000).unwrap();
    let got: Vec<&[u8]> = evs.iter().map(|e| &e.payload[..]).collect();
    assert_eq!(got, [&b"from-a"[..]], "b's copy of k is a duplicate");
}

mod props_majority {
    use super::*;
    use proptest::prelude::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_acknowledged_batch_is_never_replaced_by_a_conflict_sent_through_a_node_holding_it()
    {
        // Why (the Jepsen run's history): X is acknowledged on nodes 0 and 1 while node 2 is cut
        // off, and its byte-identical resend through node 0 too. Node 2 comes back. Other bytes Y
        // under X's identity, sent through node 0, which holds X, are refused (a Conflict, "nothing
        // stored"). Node 0 sent Y to its peers all the same: node 2, which lacks the identity,
        // stores it. After repair every node must serve the acknowledged X; a reader that reads
        // node 2 gets the refused Y instead.
        let c = cluster(3, &["a", "b", "c"]);
        let (n0, n1) = (start(&c, 0).await, start(&c, 1).await);
        let mc = client(&c).await;
        let log = LogId {
            stream: "dd/2".into(),
            writer: "a10".into(),
            epoch: 7,
        };
        let x = Batch::encode(&log, 0, &[(1, b"P1")]).unwrap();
        let id = Batch::parse(x.clone()).unwrap().id;
        assert!(mc.append(0, &x, 2).await.unwrap().ack.is_success());
        assert!(
            mc.append(0, &x, 2).await.unwrap().ack.is_success(),
            "a duplicate"
        );
        let n2 = start(&c, 2).await;
        // the partition heals: node 0 reaches node 2 again (another writer's batch on all three;
        // a dial that failed marks the peer down for 250 ms, and its replicate fails meanwhile)
        let other = LogId {
            writer: "a11".into(),
            ..log.clone()
        };
        let o = Batch::encode(&other, 0, &[(1, b"other")]).unwrap();
        let mut healed = false;
        for _ in 0..100 {
            if n0.append(3, o.clone()).await.copies == 3 {
                healed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(healed, "node 0 does not reach node 2");
        let y = Batch::encode(&log, 0, &[(1, b"P1|conflict")]).unwrap();
        // (told refused, not an outcome unknown that ends in a Conflict)
        let e = mc.append(0, &y, 2).await.unwrap_err();
        assert!(
            e.downcast_ref::<icecore_wire::client::Refused>().is_some(),
            "{e:#}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await; // (the fan-out's copies land)
        for _ in 0..3 {
            for n in [&n0, &n1, &n2] {
                let (_, errors) = pass(n).await;
                assert!(errors.is_empty(), "{errors:?}");
            }
        }
        let held: Vec<_> = futures::future::join_all((0..3).map(|n| held(&mc, n, &id))).await;
        let names = |b: &Option<Bytes>| match b {
            Some(b) if b == &x => "X (acknowledged)",
            Some(b) if b == &y => "Y (refused)",
            Some(_) => "other bytes",
            None => "nothing",
        };
        assert!(
            held.iter().all(|b| b.as_ref() == Some(&x)),
            "after repair the nodes hold {:?}",
            held.iter().map(names).collect::<Vec<_>>()
        );
    }

    /// What a reader of node `n` reads of `log`'s stream: the batches a cursor at `seq` of
    /// `log` reads, and the payloads of the events a read by time returns.
    async fn reads(mc: &MeshClient, n: usize, log: &LogId, seq: u64) -> (Vec<Bytes>, Vec<Bytes>) {
        let stream = &log.stream;
        let read = Control::ReadCursor {
            stream: stream.clone(),
            cursor: vec![(log.writer.clone(), log.epoch, seq)],
            max_bytes: u32::MAX,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&read).unwrap());
        let f = mc.call(n, Kind::Control, body).await.unwrap();
        let (mut batches, mut at) = (vec![], 0);
        while at + 4 <= f.body.len() {
            let len = u32::from_le_bytes(f.body[at..at + 4].try_into().unwrap()) as usize;
            batches.push(f.body.slice(at + 4..at + 4 + len));
            at += 4 + len;
        }
        let read = Control::Read {
            stream: stream.clone(),
            from_time_us: 0,
            limit: 100,
        };
        let ControlResp::Read { events, .. } = mc.control(n, &read).await.unwrap() else {
            panic!("node {n}");
        };
        (batches, events.into_iter().map(|e| e.payload).collect())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_stored_bytes_a_majority_does_not_hold_serves_them_to_no_reader_and_gives_them_up()
     {
        // Why (the Jepsen suite's `dedup` under a partition, run 48222364570): X is acknowledged
        // on nodes 0 and 1 while node 2 is cut off. Under a partition (node 1 cut off now), a
        // hedged twin of other bytes Y under X's identity reaches node 2, which lacks it, stores
        // Y and sends it on: node 0 answers Conflict, and with node 1 out of reach no majority
        // is found to yield to. Readers of node 2 then read Y in place of the acknowledged X,
        // and after the partition heals and repair runs, for good.
        let c = cluster(3, &["a", "b", "c"]);
        let (n0, n1) = (start(&c, 0).await, start(&c, 1).await);
        let mc = client(&c).await;
        let log = LogId {
            stream: "dd/2".into(),
            writer: "b2".into(),
            epoch: 1796788692204668026,
        };
        let x = Batch::encode(&log, 18, &[(1, b"58966|506414e9")]).unwrap();
        assert!(mc.append(0, &x, 2).await.unwrap().ack.is_success());
        n1.shutdown().await;
        drop(n1);
        let n2 = start(&c, 2).await;
        let y = Batch::encode(&log, 18, &[(1, b"58966|506414e9|conflict")]).unwrap();
        let _ = mc.append(2, &y, 2).await; // (an outcome unknown, or refused)
        tokio::time::sleep(Duration::from_millis(500)).await; // (node 2's yield gives up)
        let (batches, events) = reads(&mc, 2, &log, 18).await;
        assert!(
            !batches.contains(&y) && !events.iter().any(|e| &e[..] == b"58966|506414e9|conflict"),
            "a reader of node 2 reads the contested Y while X is acknowledged: {events:?}"
        );
        // the partition heals: node 1 is back, and repair runs (once node 2's mark of node 1
        // as down lapses: the read above, on a list node 2 had not yet heard agree, dialed it,
        // and a dial that failed marks the peer down for 250 ms)
        let n1 = start(&c, 1).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        for _ in 0..3 {
            for n in [&n0, &n1, &n2] {
                let _ = pass(n).await;
            }
        }
        for n in 0..3 {
            let (batches, events) = reads(&mc, n, &log, 18).await;
            assert_eq!(
                batches,
                std::slice::from_ref(&x),
                "node {n}'s reader: {events:?}"
            );
            assert_eq!(events, [Bytes::from_static(b"58966|506414e9")], "node {n}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_cut_off_from_every_peer_learns_of_their_bytes_by_a_resend_and_gives_its_own_up()
    {
        // Why: the same partition with node 2 cut off from both peers when Y reaches it. Its
        // fan-out reaches no one, so no Conflict comes back: nothing to hide or yield. Once the
        // partition heals, a repair pass resends what its peers have not confirmed (Y), and
        // their Conflict is the only word node 2 gets; heeded as the fan-out's would be, it
        // gives Y up for the majority's X (model rule `resend_learns`).
        // (the nodes' log, shown with a failure only: it failed once on an earlier change's CI, node 2
        // keeping Y, and passed 300 runs here; RUST_LOG for more)
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("icecore_cluster=debug")),
            )
            .with_test_writer()
            .try_init();
        let c = cluster(3, &["a", "b", "c"]);
        let (n0, n1) = (start(&c, 0).await, start(&c, 1).await);
        let mc = client(&c).await;
        let log = LogId {
            stream: "dd/2".into(),
            writer: "b2".into(),
            epoch: 9,
        };
        let x = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        assert!(mc.append(0, &x, 2).await.unwrap().ack.is_success());
        n0.shutdown().await;
        n1.shutdown().await;
        drop((n0, n1));
        let n2 = start(&c, 2).await;
        let y = Batch::encode(&log, 0, &[(1, b"y")]).unwrap();
        let _ = mc.append(2, &y, 2).await; // (an outcome unknown)
        let (n0, n1) = (start(&c, 0).await, start(&c, 1).await);
        for _ in 0..3 {
            for n in [&n0, &n1, &n2] {
                let _ = pass(n).await;
            }
        }
        let id = Batch::parse(x.clone()).unwrap().id;
        // (what each node holds under the identity, and whether node 2 still contests it)
        let holds = |n: &Node| match n.local.store.get(&id).map(|b| b.bytes) {
            Some(b) if b == x => "X",
            Some(b) if b == y => "Y",
            Some(_) => "other bytes",
            None => "nothing",
        };
        assert_eq!(
            n2.local.store.get(&id).map(|b| b.bytes),
            Some(x.clone()),
            "node 2 holds {}, node 0 {}, node 1 {}; node 2 contests {:?}",
            holds(&n2),
            holds(&n0),
            holds(&n1),
            n2.local.contested()
        );
        assert_eq!(reads(&mc, 2, &log, 0).await.0, [x], "node 2's reader");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_never_gives_up_a_batch_it_knows_acknowledged_for_a_majority() {
        // Why (the model's `ack_settles`): X acknowledged at one copy on node 0 while
        // nodes 1 and 2 are down; then Y under its identity through node 1, stored on nodes 1
        // and 2, and node 0 answers Conflict: a majority holds Y, but node 0 knows X
        // acknowledged and keeps it (a head count would destroy an acknowledged batch).
        let c = cluster(3, &["a", "b", "c"]);
        let n0 = start(&c, 0).await;
        let mc = client(&c).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 6,
        };
        let x = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        assert!(mc.append(0, &x, 1).await.unwrap().ack.is_success());
        let (n1, n2) = (start(&c, 1).await, start(&c, 2).await);
        let y = Batch::encode(&log, 0, &[(1, b"y")]).unwrap();
        let _ = mc.append(1, &y, 2).await; // (node 0 answers Conflict)
        // (node 0's passes for a while: a peer dialled while down is left alone for 250 ms, and
        // node 0's yield, if it ran, would find the majority's Y once it reaches both. Node 0's
        // alone: its knowledge of the ack is in RAM and goes once its peers' frontiers confirm
        // X, and a resend of Y after that would find it not knowing: copies at one of three is
        // no majority, where two acknowledged contents are not kept apart)
        for _ in 0..10 {
            let _ = pass(&n0).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        let _ = (&n1, &n2);
        let id = Batch::parse(x.clone()).unwrap().id;
        assert_eq!(n0.local.store.get(&id).map(|b| b.bytes), Some(x), "node 0");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_acknowledged_before_a_peer_s_conflict_stays_readable() {
        // Why (the model's `ack_settles`): two nodes, X on node 0 alone, then Y under its
        // identity acknowledged at its one copy on node 1 before node 0's Conflict comes back:
        // node 1 knows Y acknowledged and keeps serving it (two acknowledged contents of one
        // identity, `copies` not a majority: neither is wrong to read).
        let c = cluster(2, &["a", "b"]);
        let n0 = start(&c, 0).await;
        let mc = client(&c).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 5,
        };
        let x = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        let y = Batch::encode(&log, 0, &[(1, b"y")]).unwrap();
        assert!(mc.append(0, &x, 1).await.unwrap().ack.is_success());
        let n1 = start(&c, 1).await;
        assert!(mc.append(1, &y, 1).await.unwrap().ack.is_success());
        tokio::time::sleep(Duration::from_millis(500)).await; // (node 0's Conflict is in)
        for n in [&n0, &n1] {
            let _ = pass(n).await;
        }
        assert_eq!(reads(&mc, 1, &log, 0).await.0, [y], "node 1");
        assert_eq!(reads(&mc, 0, &log, 0).await.0, [x], "node 0");
        n0.shutdown().await;
        n1.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_of_two_serves_no_reader_bytes_its_peer_holds_others_under() {
        // Why: the same with one peer (a fan-out to other than two): X acknowledged on node 0
        // alone while node 1 is down, then Y under its identity through node 1, which lacks it,
        // not acknowledged. Node 0 answers Conflict, and two nodes make no majority: node 1
        // keeps Y and serves it to no reader. Node 0, which knows X acknowledged, keeps serving
        // it, its own repair passes resending X to node 1 included (the review of an earlier change, M3:
        // node 0 hid X for good on node 1's Conflict).
        let c = cluster(2, &["a", "b"]);
        let n0 = start(&c, 0).await;
        let mc = client(&c).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let x = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        let y = Batch::encode(&log, 0, &[(1, b"y")]).unwrap();
        assert!(mc.append(0, &x, 1).await.unwrap().ack.is_success());
        let n1 = start(&c, 1).await;
        let _ = mc.append(1, &y, 2).await; // (an outcome unknown)
        tokio::time::sleep(Duration::from_millis(500)).await; // (node 0's Conflict is in)
        for _ in 0..2 {
            for n in [&n0, &n1] {
                let _ = pass(n).await;
            }
        }
        assert_eq!(reads(&mc, 1, &log, 0).await, (vec![], vec![]), "node 1");
        let id = Batch::parse(y.clone()).unwrap().id;
        assert_eq!(n1.local.store.get(&id).map(|b| b.bytes), Some(y), "kept");
        // (an operator sees it waiting)
        let m = n1.local.metrics();
        assert!(m.contains("\nicecore_contested_batches 1\n"), "{m}");
        assert_eq!(reads(&mc, 0, &log, 0).await.0, [x], "node 0");
        // a delete takes the contested batch with its stream: settled, nothing held back
        let delete = Control::Delete { stream: "s".into() };
        let mut deleted = false;
        for _ in 0..50 {
            if let Ok(ControlResp::Deleted { .. }) = mc.control(0, &delete).await {
                deleted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(deleted);
        let _ = pass(&n1).await;
        assert_eq!(n1.local.contested(), vec![], "node 1 holds nothing back");
        n0.shutdown().await;
        n1.shutdown().await;
    }

    /// Three nodes, X acknowledged on nodes 0 and 1 while node 2 is down, then node 1 cut off
    /// and Y under X's identity sent through node 2 (which lacks it): node 2 holds Y, hidden.
    async fn y_hidden_on_node_2(
        c: &Cluster,
        mc: &MeshClient,
        log: &LogId,
    ) -> (Bytes, Bytes, [Arc<Node>; 2]) {
        let (n0, n1) = (start(c, 0).await, start(c, 1).await);
        let x = Batch::encode(log, 0, &[(1, b"x")]).unwrap();
        assert!(mc.append(0, &x, 2).await.unwrap().ack.is_success());
        n1.shutdown().await;
        drop(n1);
        let n2 = start(c, 2).await;
        let y = Batch::encode(log, 0, &[(1, b"y")]).unwrap();
        let _ = mc.append(2, &y, 2).await; // (an outcome unknown)
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            reads(mc, 2, log, 0).await.0,
            Vec::<Bytes>::new(),
            "hidden on node 2"
        );
        (x, y, [n0, n2])
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_acknowledged_batch_stays_readable_on_its_node_while_a_peer_holds_other_bytes() {
        // Why (the review of an earlier change, M3): node 0 acknowledged X. Its repair pass resends X to
        // node 2, which holds Y and answers Conflict; with node 1 cut off no majority is in
        // reach. Node 0 hid X, its writer's log stalled there for every reader of node 0, though
        // X is what was acknowledged.
        let c = cluster(3, &["a", "b", "c"]);
        let mc = client(&c).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 2,
        };
        let (x, _, [n0, n2]) = y_hidden_on_node_2(&c, &mc, &log).await;
        for _ in 0..2 {
            for n in [&n0, &n2] {
                let _ = pass(n).await;
            }
        }
        assert_eq!(reads(&mc, 0, &log, 0).await.0, [x], "node 0's reader");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_unacknowledged_contents_settle_once_a_third_node_repairs_from_them() {
        // Why (the Replication model's mesh/MC_contested_stalls, why `hidden_unshared` was
        // dropped): X through node 0 while it is alone, then Y under its identity through node
        // 2, neither acknowledged. Node 0 answers Y's fan-out with Conflict, node 2 answers X's
        // resend alike, and each hides its own; with node 1 empty no majority holds either.
        // Node 1 could repair from neither while a hidden batch went to no peer, and the log
        // stalled on all three with no fault left.
        let c = cluster(3, &["a", "b", "c"]);
        let mc = client(&c).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 3,
        };
        let x = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        let y = Batch::encode(&log, 0, &[(1, b"y")]).unwrap();
        let n0 = start(&c, 0).await;
        let _ = mc.append(0, &x, 2).await; // (an outcome unknown)
        tokio::time::sleep(Duration::from_millis(500)).await; // (its attempts are over)
        let n2 = start(&c, 2).await;
        let _ = mc.append(2, &y, 2).await; // (refused, or an outcome unknown)
        // (passes until both hide their own: a peer just started is dialled again after 250 ms)
        let mut hidden = false;
        for _ in 0..50 {
            for n in [&n0, &n2] {
                let _ = pass(n).await;
            }
            if [&n0, &n2].iter().all(|n| n.local.hidden_end(&log) == 0) {
                hidden = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(hidden, "nodes 0 and 2 do not hide their own");
        let n1 = start(&c, 1).await;
        let mut read = vec![];
        for _ in 0..50 {
            for n in [&n0, &n1, &n2] {
                let _ = pass(n).await;
            }
            read = vec![];
            for n in 0..3 {
                read.push(reads(&mc, n, &log, 0).await.0);
            }
            let one = |r: &Vec<Bytes>| r.len() == 1 && (r[0] == x || r[0] == y);
            if read.iter().all(one) && read.iter().all(|r| r == &read[0]) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the log does not settle: {read:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_contested_batch_past_the_first_a_pass_tries_is_settled_too() {
        // Why (the review of an earlier change, M1): a repair pass tries 16 contested batches at most, taken
        // from the contested set in its own order, the same each pass while the set does not
        // change. With 16 that never settle (no majority holds any one batch there) ahead of
        // one whose majority is in reach, every pass tried the same 16, and that one stayed
        // hidden with the rest of its writer's log until the node restarted.
        let c = cluster(3, &["a", "b", "c"]);
        let (n0, n1, n2) = (start(&c, 0).await, start(&c, 1).await, start(&c, 2).await);
        for i in 0..17 {
            let log = LogId {
                stream: "s".into(),
                writer: format!("w{i}"),
                epoch: 1,
            };
            let b = Batch::parse(Batch::encode(&log, 0, &[(1, b"x")]).unwrap()).unwrap();
            n0.local.store_local(&b, false).await.unwrap();
            n0.local.contest(&b);
        }
        // the one tried last is held by both peers too: a majority, its bytes node 0's own
        let (last, _) = n0.local.contested().pop().unwrap();
        let b = n0.local.store.get(&last).unwrap();
        for n in [&n1, &n2] {
            n.local.store_local(&b, false).await.unwrap();
        }
        for _ in 0..3 {
            let _ = pass(&n0).await;
        }
        let left: Vec<BatchId> = n0.local.contested().into_iter().map(|x| x.0).collect();
        assert!(!left.contains(&last), "{last:?} still contested");
        assert_eq!(left.len(), 16);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_replica_that_answers_conflict_gives_its_bytes_up_for_the_majority_s() {
        // Why (the Replication model's `replica_learns`): node 2 holds Y as no append's origin
        // (a copy taken by repair from a node since gone, here written to it directly), so no
        // `under` entry tracks it and no fan-out tells it. Node 0, which acknowledged X, resends
        // it to node 2 and keeps X (it knows X acknowledged); node 2 answers Conflict and must
        // settle it: the majority holds X.
        let c = cluster(3, &["a", "b", "c"]);
        let (n0, n1) = (start(&c, 0).await, start(&c, 1).await);
        let mc = client(&c).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 4,
        };
        let x = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        assert!(mc.append(0, &x, 2).await.unwrap().ack.is_success());
        let n2 = start(&c, 2).await;
        let y = Batch::parse(Batch::encode(&log, 0, &[(1, b"y")]).unwrap()).unwrap();
        n2.local.store_local(&y, false).await.unwrap();
        // node 0 reaches node 2 again (a dial that failed marks the peer down for 250 ms)
        let other = LogId {
            stream: "h".into(),
            ..log.clone()
        };
        let o = Batch::encode(&other, 0, &[(1, b"o")]).unwrap();
        let mut healed = false;
        for _ in 0..100 {
            if n0.append(3, o.clone()).await.copies == 3 {
                healed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(healed, "node 0 does not reach node 2");
        for _ in 0..3 {
            for n in [&n0, &n1, &n2] {
                let _ = pass(n).await;
            }
        }
        assert_eq!(n2.local.store.get(&y.id).map(|b| b.bytes), Some(x.clone()));
        assert_eq!(reads(&mc, 2, &log, 0).await.0, [x], "node 2's reader");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_peer_s_repair_takes_a_batch_hidden_from_readers() {
        // Why (the Replication model's mesh/MC_contested_stalls; `peer_own`): a contested batch
        // is hidden from readers only. A peer of the stream repairing from its holder takes it
        // and what follows it, and settles it with the others; served the reader's view, it
        // never gets the batch, and the log stalls there on every node that lacks it.
        let c = cluster(3, &["a", "b", "c"]);
        let (n0, n1, _n2) = (start(&c, 0).await, start(&c, 1).await, start(&c, 2).await);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 10,
        };
        let bs: Vec<Batch> = (0..2)
            .map(|seq| Batch::parse(Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap()).unwrap())
            .collect();
        for b in &bs {
            n0.local.store_local(b, false).await.unwrap();
        }
        n0.local.contest(&bs[0]);
        for _ in 0..3 {
            let _ = pass(&n1).await;
        }
        for b in &bs {
            assert_eq!(
                n1.local.store.get(&b.id).map(|b| b.bytes),
                Some(b.bytes.clone())
            );
        }
    }

    /// `n` nodes in their own domains, each holding every stream; node `from`'s link to each
    /// peer `p` goes through a proxy `frozen[p]` freezes (bytes held both ways, the link kept
    /// open): the order the peers' answers to its replicates reach it is the test's. A peer
    /// answers within 5 s, longer than a freeze.
    async fn frozen_links(n: u32, from: usize) -> (Cluster, Vec<Arc<Node>>, Vec<Arc<AtomicBool>>) {
        let mut c = cluster(n, &["a", "b", "c", "d"][..n as usize]);
        let mut frozen = vec![];
        for p in 0..n as usize {
            let (addr, f) =
                super::props_placement::freezing_proxy(c.cfgs[p].listen_tcp.unwrap()).await;
            for peer in c.cfgs[from].peers.iter_mut().filter(|x| x.id as usize == p) {
                peer.addr = addr.clone();
            }
            frozen.push(f);
        }
        for cfg in &mut c.cfgs {
            cfg.target_copies = n as u8;
            cfg.rpc_timeout_ms = 5_000;
        }
        let mut nodes = vec![];
        for i in 0..n as usize {
            nodes.push(start(&c, i).await);
        }
        // (the links up: another stream's batch on every node)
        let warm = LogId {
            stream: "warm".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&warm, 0, &[(1, b"w")]).unwrap();
        assert!(nodes[from].append(n as u8, b).await.is_success());
        (c, nodes, frozen)
    }

    /// Waits until `n` has answered a replicate of other bytes under an identity it holds
    /// (`settle_due`), and its answer has had time to land.
    async fn answered_conflict(n: &Node) {
        let t = std::time::Instant::now();
        while n.local.contested_count() == 0 {
            assert!(
                t.elapsed() < PATIENCE,
                "no Conflict from node {}",
                n.local.cfg.id
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    fn x_and_y(epoch: u64) -> (LogId, Bytes, Batch) {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch,
        };
        let x = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        let y = Batch::parse(Batch::encode(&log, 0, &[(1, b"y")]).unwrap()).unwrap();
        (log, x, y)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_acknowledged_after_a_peer_s_conflict_in_a_fan_out_to_two_stays_readable() {
        // Why (the model's `ack_settles`; the review of an earlier change, M3): node 2 holds Y, and its
        // Conflict reaches node 0 before node 1 confirms X. X is acknowledged at two copies,
        // and node 0 keeps serving it: hidden, the acknowledged X waits for a repair pass.
        let (c, nodes, frozen) = frozen_links(3, 0).await;
        let mc = client(&c).await;
        let (log, x, y) = x_and_y(11);
        nodes[2].local.store_local(&y, false).await.unwrap();
        frozen[1].store(true, Ordering::Relaxed);
        let (n0, b) = (nodes[0].clone(), x.clone());
        let append = tokio::spawn(async move { n0.append(2, b).await });
        answered_conflict(&nodes[2]).await;
        frozen[1].store(false, Ordering::Relaxed);
        assert!(append.await.unwrap().is_success());
        assert_eq!(reads(&mc, 0, &log, 0).await.0, [x], "node 0's reader");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_acknowledged_batch_is_not_contested_by_a_conflict_after_its_ack() {
        // Why (the model's `ack_settles`): X acknowledged at one copy on node 0, then both
        // peers answer Conflict: they hold Y. A majority holds Y, but node 0 knows X
        // acknowledged: it neither hides nor yields it (a yield replaces X with Y).
        let (c, nodes, frozen) = frozen_links(3, 0).await;
        let mc = client(&c).await;
        let (log, x, y) = x_and_y(12);
        for n in &nodes[1..] {
            n.local.store_local(&y, false).await.unwrap();
        }
        frozen[1].store(true, Ordering::Relaxed);
        frozen[2].store(true, Ordering::Relaxed);
        assert!(nodes[0].append(1, x.clone()).await.is_success());
        frozen[1].store(false, Ordering::Relaxed);
        frozen[2].store(false, Ordering::Relaxed);
        for n in &nodes[1..] {
            answered_conflict(n).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await; // (a yield, if one ran)
        assert_eq!(nodes[0].local.contested(), vec![], "node 0");
        assert_eq!(
            nodes[0].local.store.get(&y.id).map(|b| b.bytes),
            Some(x.clone())
        );
        assert_eq!(reads(&mc, 0, &log, 0).await.0, [x], "node 0's reader");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_acknowledged_before_a_peer_s_conflict_in_a_fan_out_to_three_stays_readable() {
        // Why (the model's `ack_settles`): four nodes, X acknowledged at two copies (nodes 0
        // and 1), then node 2's Conflict while node 3 has yet to answer. Node 0 keeps serving
        // X meanwhile.
        let (c, nodes, frozen) = frozen_links(4, 0).await;
        let mc = client(&c).await;
        let (log, x, y) = x_and_y(13);
        nodes[2].local.store_local(&y, false).await.unwrap();
        frozen[2].store(true, Ordering::Relaxed);
        frozen[3].store(true, Ordering::Relaxed);
        assert!(nodes[0].append(2, x.clone()).await.is_success());
        frozen[2].store(false, Ordering::Relaxed);
        answered_conflict(&nodes[2]).await;
        assert_eq!(reads(&mc, 0, &log, 0).await.0, [x], "node 0's reader");
        frozen[3].store(false, Ordering::Relaxed);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_a_peer_s_conflict_hid_is_served_once_acknowledged() {
        // Why (the model's `ack_settles`): four nodes, nodes 2 and 3 hold Y and answer X's
        // replicate Conflict first, and node 0 hides X; then node 1 confirms it, and X is
        // acknowledged at two copies. Node 0 serves it again on the spot, no repair pass run.
        let (c, nodes, frozen) = frozen_links(4, 0).await;
        let mc = client(&c).await;
        let (log, x, y) = x_and_y(14);
        for n in &nodes[2..] {
            n.local.store_local(&y, false).await.unwrap();
        }
        frozen[1].store(true, Ordering::Relaxed);
        let (n0, b) = (nodes[0].clone(), x.clone());
        let append = tokio::spawn(async move { n0.append(2, b).await });
        for n in &nodes[2..] {
            answered_conflict(n).await;
        }
        assert_eq!(
            reads(&mc, 0, &log, 0).await.0,
            Vec::<Bytes>::new(),
            "hidden"
        );
        frozen[1].store(false, Ordering::Relaxed);
        assert!(append.await.unwrap().is_success());
        let t = std::time::Instant::now();
        while reads(&mc, 0, &log, 0).await.0 != [x.clone()] {
            assert!(t.elapsed() < Duration::from_secs(3), "node 0 still hides X");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_replica_whose_own_append_is_unacknowledged_settles_it_on_a_peer_s_conflict() {
        // Why (the model's `replica_learns`): node 2 appends Y with both peers out of reach, so
        // its append is not acknowledged. X under the same identity reaches it from node 0, and
        // node 2 answers Conflict: Y is to be settled with its peers. Only an acknowledged
        // append of its own keeps a replica from settling (`known_acked`).
        let (_c, nodes, frozen) = frozen_links(3, 2).await;
        let (_, x, y) = x_and_y(15);
        frozen[0].store(true, Ordering::Relaxed);
        frozen[1].store(true, Ordering::Relaxed);
        let n2 = nodes[2].clone();
        let yb = y.bytes.clone();
        let _append = tokio::spawn(async move { n2.append(2, yb).await });
        let t = std::time::Instant::now();
        while nodes[2].local.store.get(&y.id).is_none() {
            assert!(t.elapsed() < PATIENCE, "node 2 does not store Y");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = nodes[0].append(2, x).await; // (node 2 answers Conflict)
        let t = std::time::Instant::now();
        loop {
            let m = nodes[2].local.metrics();
            if m.contains("\nicecore_contested_batches 1\n") {
                break;
            }
            assert!(t.elapsed() < Duration::from_secs(3), "{m}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Why: a node that missed an acknowledged batch, then took other bytes under its identity,
    /// gives them up for the majority's (`yield_to_majority`). Whatever the bytes and however
    /// the cleaner then moves the replacement (copied forward, its old segments dropped), the
    /// node keeps serving the majority's bytes and reopens on its log afterwards.
    fn run(x: Vec<u8>, y: Vec<u8>, clean: bool) -> Result<(), TestCaseError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster(3, &["a", "b", "c"]);
            c.cfgs[2].segment_size = 64 << 10;
            c.cfgs[2].retention_bytes = Some(4 * (64 << 10));
            c.cfgs[2].streams.insert(
                "s".into(),
                icecore_cluster::node::StreamConfig {
                    retention_bytes: Some(1 << 20),
                    ..Default::default()
                },
            );
            let (_n0, _n1) = (start(&c, 0).await, start(&c, 1).await);
            let mc = client(&c).await;
            let log = |stream: &str| LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 3,
            };
            let x = Batch::encode(&log("s"), 0, &[(1, &x[..])]).unwrap();
            let id = Batch::parse(x.clone()).unwrap().id;
            prop_assert!(mc.append(0, &x, 2).await.unwrap().ack.is_success());
            let n2 = start(&c, 2).await;
            let y = Batch::encode(&log("s"), 0, &[(1, &y[..])]).unwrap();
            prop_assert!(mc.append(2, &y, 2).await.is_err(), "a conflict");
            let mut yielded = false;
            for _ in 0..50 {
                if n2.local.store.get(&id).map(|b| b.bytes).as_ref() == Some(&x) {
                    yielded = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            prop_assert!(yielded, "node 2 holds the majority's bytes");
            if clean {
                for seq in 0..400 {
                    let b = Batch::encode(&log("t"), seq, &[(seq, &[0u8; 1000][..])]).unwrap();
                    prop_assert!(n2.append(1, b).await.is_success());
                }
                n2.local.apply_retention().await.unwrap();
                prop_assert_eq!(n2.local.store.get(&id).map(|b| b.bytes), Some(x.clone()));
            }
            // (its listeners and connections still hold it: stopped, its log is free)
            n2.shutdown().await;
            drop(n2);
            let n2 = Node::open(c.cfgs[2].clone()).await.unwrap();
            prop_assert_eq!(n2.local.store.get(&id).map(|b| b.bytes), Some(x));
            Ok(())
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(6))]

        #[test]
        fn a_node_gives_up_other_bytes_for_the_majority_s_and_keeps_them_through_the_cleaner(
            x in prop::collection::vec(any::<u8>(), 1..64),
            y in prop::collection::vec(any::<u8>(), 1..64),
            clean: bool,
        ) {
            prop_assume!(x != y);
            run(x, y, clean)?;
        }
    }

    #[test]
    fn unresolved_conflict_without_majority_keeps_local_bytes() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = cluster(3, &["a", "b", "c"]);
            let n0 = start(&c, 0).await;
            let mc = client(&c).await;
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let x = Batch::encode(&log, 0, &[(1, b"from-0".as_slice())]).unwrap();
            let y = Batch::encode(&log, 0, &[(1, b"from-2".as_slice())]).unwrap();
            let id = Batch::parse(y.clone()).unwrap().id;
            // Only n0 holds x (n1 and n2 are down), so no majority exists when n2 sees n0's conflict.
            assert!(n0.append(1, x).await.is_success());
            let n2 = start(&c, 2).await;
            assert!(mc.append(2, &y, 2).await.is_err());
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert_eq!(n2.local.store.get(&id).map(|b| b.bytes), Some(y));
            n0.shutdown().await;
            n2.shutdown().await;
        });
    }
}

mod props_scrub {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;
    use std::os::unix::fs::FileExt;

    const N: u64 = 12;

    // The longest a step here waits for what it means: a scrub reads every batch of its
    // node and asks its peers for the ones that do not read, each ask a node's RPC, and on
    // a loaded runner that took longer than the suite's 2 s a request and 500 ms a peer's
    // answer ("rpc timeout after 2.000003s"). These tests are about what a scrub finds and
    // restores, not how soon. (A peer that is down refuses its connection at once.)

    /// Three nodes that wait `PATIENCE` for a peer, and serve no copy from RAM (a peer's
    /// damaged copy is read from its disk).
    fn patient_cluster() -> Cluster {
        let mut c = cluster(3, &["a", "b", "c"]);
        for cfg in &mut c.cfgs {
            cfg.tail_cache_bytes = 0;
            cfg.rpc_timeout_ms = PATIENCE.as_millis() as u64;
        }
        c
    }

    /// A client that waits `PATIENCE` for an answer, and tries an append for as long.
    fn patient(c: &Cluster) -> Arc<MeshClient> {
        let mut mc =
            Arc::into_inner(MeshClient::new(c.addrs.clone(), "secret-token".into()).unwrap())
                .unwrap();
        (mc.rpc_timeout, mc.append_deadline) = (PATIENCE, PATIENCE);
        Arc::new(mc)
    }

    fn payload(seq: u64) -> Vec<u8> {
        format!("the payload of batch {seq:04}, and of no other batch of the log").into_bytes()
    }

    /// Flips a byte of batch `seq`'s payload wherever node `i`'s log holds it.
    fn damage(c: &Cluster, i: usize, seq: u64) {
        let want = payload(seq);
        let dir = c.cfgs[i].data_dir.join("log");
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            // (a segment: the node renames its spares while it runs, and they hold no batch)
            let n = p.file_name().unwrap().to_string_lossy().to_string();
            if !(n.starts_with("seg-") && n.ends_with(".log")) {
                continue;
            }
            let b = std::fs::read(&p).unwrap();
            if let Some(at) = b.windows(want.len()).position(|w| w == &want[..]) {
                let f = std::fs::File::options().write(true).open(&p).unwrap();
                f.write_all_at(&[b[at + 4] ^ 0x20], (at + 4) as u64)
                    .unwrap();
            }
        }
    }

    /// The reference (the Scrub model): node `n`'s scrub finds the batches whose copy there does
    /// not read, and restores each that a peer that is `up` reads its copy of.
    fn scrubbed(bad: &mut [BTreeSet<u64>], n: usize, up: &[bool]) -> (u64, u64) {
        let found = bad[n].len() as u64;
        let good = |m: usize, seq: &u64| m != n && up[m] && !bad[m].contains(seq);
        let fixed: Vec<u64> = (bad[n].iter().copied())
            .filter(|seq| (0..bad.len()).any(|m| good(m, seq)))
            .collect();
        fixed.iter().for_each(|seq| _ = bad[n].remove(seq));
        (found, fixed.len() as u64)
    }

    /// A scrub of node `n`, asked again while it says to (a damaged batch of the active segment,
    /// whose spare is not yet ready to seal it): what the first found, and what it and those after
    /// it restored.
    async fn scrub(mc: &MeshClient, n: usize) -> (u64, u64, u64, Vec<String>) {
        let once = || async {
            match mc.control(n, &Control::Scrub).await.unwrap() {
                ControlResp::Scrub {
                    checked,
                    damaged,
                    errors,
                    ..
                } => (checked, damaged, errors),
                r => panic!("{r:?}"),
            }
        };
        let (checked, damaged, mut errors) = once().await;
        for _ in 0..50 {
            if !errors.iter().any(|e| e.ends_with("scrub again")) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            errors = once().await.2;
        }
        (checked, damaged, damaged - errors.len() as u64, errors)
    }

    /// Why: a disk takes back or flips bytes a node wrote long ago, and nothing that reads the
    /// node notices until a read of that batch fails. Whatever the damage, on whichever nodes,
    /// a scrub of each node in turn finds exactly the batches whose copy there does not read,
    /// restores exactly those a peer's copy still reads of (a copy restored before counts), and
    /// says why for each other (a batch damaged on every node, a peer down); a second round
    /// finds what the first left, and so does one after a restart: a restore is kept, and the
    /// copy it took the place of is never read again.
    fn run(
        hurt: Vec<(usize, u64)>,
        everywhere: Option<u64>,
        down: bool,
        restart: bool,
    ) -> Result<(), TestCaseError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = patient_cluster();
            let mut nodes: Vec<Option<Arc<Node>>> =
                start_all(&c).await.into_iter().map(Some).collect();
            let mc = patient(&c);
            let mut w = Writer::new(mc.clone(), "s", "w", 1, 0, 3);
            for seq in 0..N {
                prop_assert_eq!(
                    w.append(&[(seq, &payload(seq))]).await.unwrap().ack.copies,
                    3
                );
            }
            let mut bad = vec![BTreeSet::new(); 3];
            let all = everywhere
                .into_iter()
                .flat_map(|seq| (0..3).map(move |i| (i, seq)));
            for (i, seq) in hurt.into_iter().chain(all) {
                damage(&c, i, seq);
                bad[i].insert(seq);
            }
            // (node 2 down for the first round: no restore from it. A node with a copy that does
            // not read may refuse to start, as the Scrub model's Restart: only one whose copies all
            // read stops and starts)
            if down && bad[2].is_empty() {
                nodes[2].take().unwrap().shutdown().await;
            }
            for round in 0..2 {
                if round == 1 {
                    for (i, n) in nodes.iter_mut().enumerate() {
                        if restart
                            && bad[i].is_empty()
                            && let Some(n) = n.take()
                        {
                            n.shutdown().await;
                        }
                        if n.is_none() {
                            *n = Some(start(&c, i).await);
                        }
                    }
                    // (a node that dialled one down in round 0 asks it again only once its
                    // backoff, 250 ms, has lapsed: till then the scrub says it was not asked)
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                let up: Vec<bool> = nodes.iter().map(Option::is_some).collect();
                for n in (0..3).filter(|&n| up[n]) {
                    let (checked, damaged, restored, errors) = scrub(&mc, n).await;
                    let (want_found, want_fixed) = scrubbed(&mut bad, n, &up);
                    prop_assert_eq!(checked, N, "node {}", n);
                    prop_assert_eq!(
                        (damaged, restored),
                        (want_found, want_fixed),
                        "node {}: {:?}",
                        n,
                        errors
                    );
                    prop_assert_eq!(errors.len() as u64, damaged - restored);
                }
            }
            for n in nodes.into_iter().flatten() {
                n.shutdown().await;
            }
            Ok(())
        })
    }

    /// Why: a restore must give a node back the bytes it acknowledged, and none other (the Scrub model,
    /// same_ident). Node 0 holds x, node 2 other bytes under the same identity (a conflict
    /// with no majority), node 1 nothing: node 0's damaged x is not restored, and is said so.
    #[test]
    fn a_scrub_takes_no_bytes_but_those_the_node_acknowledged() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = patient_cluster();
            let n0 = start(&c, 0).await;
            let mc = patient(&c);
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let x = Batch::encode(&log, 0, &[(0, &payload(0)[..])]).unwrap();
            let y = Batch::encode(&log, 0, &[(0, &b"other bytes"[..])]).unwrap();
            assert!(n0.append(1, x).await.is_success());
            let n2 = start(&c, 2).await;
            assert!(mc.append(2, &y, 2).await.is_err(), "a conflict");
            let n1 = start(&c, 1).await;
            // (node 0 marked both down when it sent x to them: it dials them again only once
            // that has lapsed, and then hears what each holds)
            tokio::time::sleep(Duration::from_millis(600)).await;
            damage(&c, 0, 0);
            let (checked, damaged, restored, errors) = scrub(&mc, 0).await;
            assert_eq!((checked, damaged, restored), (1, 1, 0), "{errors:?}");
            assert!(errors[0].contains("no peer holds"), "{errors:?}");
            let id = Batch::parse(y.clone()).unwrap().id;
            assert_eq!(n2.local.store.get(&id).map(|b| b.bytes), Some(y));
            assert!(
                n0.local.store.try_get(&id).is_err(),
                "still the damaged x, not y"
            );
            for n in [n0, n1, n2] {
                n.shutdown().await;
            }
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(12))]

        #[test]
        fn a_scrub_finds_what_does_not_read_and_restores_what_a_peer_holds(
            hurt in prop::collection::vec((0usize..3, 0..N), 0..10),
            everywhere in prop::option::of(0..N),
            down: bool,
            restart: bool,
        ) {
            run(hurt, everywhere, down, restart)?;
        }
    }

    /// CI, an earlier change (test (1)): node 2 was down for round 0, so node 0's restore of seq 3
    /// (damaged on nodes 0 and 1) dialled it and failed; restarted for round 1, node 2 holds
    /// the bytes, and node 0's restore of them must reach it.
    #[test]
    fn ci_2026_11_29_minimal_input() {
        for _ in 0..5 {
            run(vec![(0, 3), (1, 3), (0, 6), (0, 1)], None, true, false).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repair_follows_a_peers_log_and_wakes_only_the_streams_it_wrote_to() {
    // Why: repair must not need every log's frontier in RAM. A node that missed batches gets
    // them from a peer whose streams are all dormant, waking there only the streams it fetches;
    // once caught up, a pass reads only what the peer logged since and wakes nothing.
    let mut c = cluster(2, &["a", "b"]);
    for cfg in &mut c.cfgs {
        cfg.dormant_after_ms = 0;
        cfg.segment_size = 16 << 10;
    }
    let n0 = start(&c, 0).await;
    let log = |i: u64| LogId {
        stream: format!("d{i}"),
        writer: "w".into(),
        epoch: 1,
    };
    let mut written = vec![];
    for i in 0..40 {
        let b = Batch::encode(&log(i), 0, &[(i, &[i as u8; 600][..])]).unwrap();
        assert!(n0.append(1, b.clone()).await.is_success(), "node 1 is down");
        written.push(b);
    }
    // the streams leave node 0's RAM: their segments sealed, a pass
    for seq in 0..4 {
        let f = LogId {
            stream: "filler".into(),
            writer: "f".into(),
            epoch: 1,
        };
        let b = Batch::encode(&f, seq, &[(seq, &[0u8; 9000][..])]).unwrap();
        assert!(n0.append(1, b).await.is_success());
    }
    n0.local.apply_retention().await.unwrap();
    assert!(n0.local.store.hot_stats().dormant >= 40);
    let n1 = Node::open(c.cfgs[1].clone()).await.unwrap();
    let (fetched, errors) = pass(&n1).await;
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(fetched, 44, "every batch it lacked");
    for b in &written {
        let id = Batch::parse(b.clone()).unwrap().id;
        assert_eq!(n1.local.store.get(&id).map(|x| x.bytes), Some(b.clone()));
    }
    // caught up: a pass asks for nothing, and node 0 wakes nothing for it
    n0.local.apply_retention().await.unwrap();
    let loads = n0.local.store.hot_stats().loads;
    let (fetched, errors) = pass(&n1).await;
    assert_eq!((fetched, errors.len()), (0, 0));
    assert_eq!(
        n0.local.store.hot_stats().loads,
        loads,
        "no dormant stream read"
    );
    // a batch node 0 logs later is the only one the next pass compares and fetches
    let late = Batch::encode(&log(7), 1, &[(1, &b"late"[..])]).unwrap();
    let r = n0.local.store.reserve(&Batch::parse(late.clone()).unwrap());
    assert!(matches!(r, icecore_cluster::store::Reserve::New));
    assert_eq!(pass(&n1).await.0, 0, "reserved, not durable: not offered");
    n0.local.store.mark_failed(&Batch::parse(late).unwrap().id);
    // and its position in node 0's log outlives a restart of node 1 (its checkpoint)
    n1.local.apply_retention().await.unwrap();
    let pos = n1.local.store.peer(0);
    drop(n1);
    let n1 = Node::open(c.cfgs[1].clone()).await.unwrap();
    assert_eq!(n1.local.store.peer(0), pos);
    assert!(pos.is_some_and(|p| p.1 > 0));
}

/// Repair against a peer that holds other bytes (a property-test module by name: the
/// formal-coverage gate counts what it runs).
mod props_repair {
    use super::*;

    /// Why: `run`'s repair loop takes one step at a time (`Node::repair_step`): a node that
    /// lacks a batch a peer holds pulls it in a step, and says how many it pulled.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_repair_step_pulls_what_a_peer_holds_and_the_node_lacks() {
        let c = cluster(2, &["a", "b"]);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
        let n1 = start(&c, 1).await;
        assert!(n1.append(1, b.clone()).await.is_success());
        let n0 = Node::open(c.cfgs[0].clone()).await.unwrap();
        let mut fetched = 0;
        for _ in 0..50 {
            fetched = tokio::time::timeout(Duration::from_secs(60), n0.repair_step())
                .await
                .expect("a repair step ends");
            if fetched > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(fetched, 1);
        let id = Batch::parse(b.clone()).unwrap().id;
        assert_eq!(n0.local.store.get(&id).map(|x| x.bytes), Some(b));
    }

    /// Why: a node whose storage is fenced (a fatal error; a Leader0 node's plane stopped at a
    /// class it cannot keep) takes nothing more until it restarts, a peer's copy neither: a
    /// repair step pulls nothing. (`Wal::submit_as` refuses the copies too: the step's own
    /// look at the fence is defence in depth; its hand-off's is
    /// `a_fenced_node_hands_off_nothing_and_keeps_what_it_holds`.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fenced_node_s_repair_step_pulls_nothing() {
        let c = cluster(2, &["a", "b"]);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
        let n1 = start(&c, 1).await;
        assert!(n1.append(1, b.clone()).await.is_success());
        let n0 = Node::open(c.cfgs[0].clone()).await.unwrap();
        n0.local
            .fence()
            .store(true, std::sync::atomic::Ordering::Release);
        for _ in 0..5 {
            let step = tokio::time::timeout(Duration::from_secs(60), n0.repair_step());
            assert_eq!(step.await.expect("a repair step ends"), 0);
        }
        let id = Batch::parse(b).unwrap().id;
        assert!(n0.local.store.get(&id).is_none());
    }

    /// Why: repair copies what a node lacks from where its log is contiguous, and a peer's batch
    /// from there can overlap one this node holds with other bytes. It must not replace them, nor
    /// loop on them: the pass ends, and the node serves its own bytes and not the peer's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn repair_keeps_what_a_node_holds_against_a_peer_s_other_bytes() {
        let c = cluster(2, &["a", "b"]);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        // node 1 holds sequence 1 alone, before node 0 listens (nothing reaches it)
        let n1 = Node::open(c.cfgs[1].clone()).await.unwrap();
        let mine = Batch::encode(&log, 1, &[(1, &b"mine"[..])]).unwrap();
        assert!(n1.append(1, mine.clone()).await.is_success());
        // node 0 holds 0..2 as one batch, and node 1 does not listen
        let n0 = start(&c, 0).await;
        let theirs = Batch::encode(&log, 0, &[(0, &b"a"[..]), (1, &b"theirs"[..])]).unwrap();
        assert!(n0.append(1, theirs.clone()).await.is_success());
        // (node 0 was down to node 1's replication: it is dialled again after a moment)
        let mut errors = pass(&n1).await.1;
        for _ in 0..50 {
            if errors.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            errors = pass(&n1).await.1;
        }
        assert!(errors.is_empty(), "{errors:?}");
        let held = |b: &Bytes| {
            n1.local
                .store
                .get(&Batch::parse(b.clone()).unwrap().id)
                .map(|x| x.bytes)
        };
        assert_eq!(held(&mine), Some(mine.clone()));
        assert_eq!(
            held(&theirs),
            None,
            "the peer's overlapping batch is not taken"
        );
    }
}

/// One repair pass, failed if it hangs (a cursor that never moves, a page that never fills).
async fn pass(n: &Node) -> (u64, Vec<String>) {
    tokio::time::timeout(std::time::Duration::from_secs(60), n.repair_pass())
        .await
        .expect("a repair pass ends")
}

/// Scoped tokens on a cluster (a property-test module by name: the formal-coverage gate counts
/// what it runs, the connection's identity reaching a live feed among it).
mod props_tokens {
    use super::*;

    /// Why: tenants share a cluster. A tenant's token must work on every node for its own streams
    /// (appends durable on a majority, reads, a live feed), reach nothing else, and never pass for
    /// a peer, while the nodes go on replicating among themselves with their own token.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tenant_s_token_reaches_its_streams_on_every_node_and_only_peers_replicate() {
        let mut c = cluster(3, &["a", "b", "c"]);
        for cfg in &mut c.cfgs {
            cfg.peer_token = Some("peers".into());
            cfg.tokens = vec![icecore_cluster::node::TokenConfig {
                token: "acme".into(),
                prefixes: vec!["acme/".into()],
                read: true,
                write: true,
                append_bytes_per_s: None,
            }];
        }
        for i in 0..3 {
            start(&c, i).await;
        }
        let with = |token: &str| {
            let mc = MeshClient::new(c.addrs.clone(), token.into()).unwrap();
            let mut mc = Arc::into_inner(mc).unwrap();
            mc.rpc_timeout = Duration::from_millis(2000);
            mc.append_deadline = Duration::from_secs(3);
            Arc::new(mc)
        };
        let (tenant, admin) = (with("acme"), with("secret-token"));
        let batch = |stream: &str| {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            Batch::encode(&log, 0, &[(1, b"x")]).unwrap()
        };
        let cursor = |stream: &str| Control::ReadCursor {
            stream: stream.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let read = |mc: Arc<MeshClient>, node: usize, stream: &str| {
            let body = Bytes::from(serde_json::to_vec(&cursor(stream)).unwrap());
            async move { mc.call(node, Kind::Control, body).await }
        };
        // its own stream, through any node: durable on two, so the nodes replicated it
        for node in 0..3 {
            let mut feed = tenant.tail(node, "acme/s", vec![]).await.unwrap();
            if node == 0 {
                let r = tenant.append(node, &batch("acme/s"), 2).await.unwrap();
                assert!(r.ack.copies >= 2, "{:?}", r.ack);
                admin.control(0, &Control::Repair).await.unwrap();
                admin.control(1, &Control::Repair).await.unwrap();
                admin.control(2, &Control::Repair).await.unwrap();
            }
            let got = read(tenant.clone(), node, "acme/s").await.unwrap();
            assert_eq!(got.kind, Kind::Batches);
            assert!(!got.body.is_empty(), "node {node}");
            let pushed = tokio::time::timeout(Duration::from_secs(2), feed.next()).await;
            assert_eq!(pushed.unwrap().unwrap().unwrap().id.log.stream, "acme/s");
        }
        // another's stream: refused at once, not retried until the deadline, and not stored
        let t = std::time::Instant::now();
        assert!(tenant.append(0, &batch("other/s"), 2).await.is_err());
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        assert!(
            admin.append(0, &batch("other/s"), 2).await.is_ok(),
            "new to the node"
        );
        assert!(read(tenant.clone(), 0, "other/s").await.is_err());
        // a feed refused is told so at once, with the node's reason (not by a timeout)
        let t = std::time::Instant::now();
        let e = tenant.tail(0, "other/s", vec![]).await.err().unwrap();
        assert!(e.to_string().contains("forbidden"), "{e}");
        assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
        assert!(tenant.control(0, &Control::Status).await.is_err());
        assert!(status(&admin, 0).await.batches >= 2);
        // no client token makes a peer, and no token at all gets in
        let t = Duration::from_secs(2);
        for (token, node_id, ok) in [
            ("peers", Some(1), true),
            ("acme", Some(1), false),
            ("secret-token", Some(1), false),
            ("peers", None, false),
            ("nobody", None, false),
        ] {
            let conn = icecore_cluster::transport::connect(&c.addrs[0], t)
                .await
                .unwrap();
            let hello = Hello {
                token: token.into(),
                node_id,
                incarnation: None,
                protocol: None,
            };
            let r = conn
                .call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
                .await;
            assert_eq!(r.is_ok(), ok, "{token} as {node_id:?}");
        }
    }

    /// Why: a live feed is not a request that ends: it is a task that walks the node's log for
    /// as long as its connection lives. A connection that could open them without bound could
    /// take a node's CPU for one tenant's streams; it carries a bounded number, and the next is
    /// refused, not queued.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_connection_carries_a_bounded_number_of_live_feeds() {
        let c = cluster(1, &["a"]);
        start(&c, 0).await;
        let t = Duration::from_secs(5);
        let conn = icecore_cluster::transport::connect(&c.addrs[0], t)
            .await
            .unwrap();
        let hello = Hello {
            token: "secret-token".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        conn.call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
            .await
            .unwrap();
        let sub = serde_json::to_vec(&Subscribe {
            stream: "s".into(),
            cursor: vec![],
        })
        .unwrap();
        let mut feeds = vec![];
        for i in 0..=icecore_cluster::node::MAX_FEEDS_PER_CONN {
            let mut rx = conn
                .subscribe(Kind::Subscribe, sub.clone().into(), 8)
                .await
                .unwrap();
            let first = tokio::time::timeout(t, rx.recv()).await;
            let first = first
                .unwrap_or_else(|_| panic!("feed {i} got no answer"))
                .unwrap();
            let want = if i < icecore_cluster::node::MAX_FEEDS_PER_CONN {
                Kind::Push
            } else {
                Kind::Error
            };
            assert_eq!(first.kind, want, "feed {i}");
            feeds.push(rx);
        }
    }
}

/// Deleting a stream on a cluster (the Delete model in crates/models/src/mesh_a.rs).
mod props_delete {
    use super::*;

    fn batch(stream: &str, epoch: u64, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    fn held(n: &Node, stream: &str) -> usize {
        n.local
            .store
            .read_cursor(stream, &Default::default(), 1 << 20)
            .unwrap()
            .0
            .len()
    }

    /// A repair pass against every peer (a peer just started is dialled again after a moment).
    async fn repair(n: &Node) {
        let mut errors = n.repair_pass().await.1;
        for _ in 0..50 {
            if errors.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            errors = n.repair_pass().await.1;
        }
        panic!("{errors:?}");
    }

    async fn delete(mc: &MeshClient, node: usize, stream: &str) -> anyhow::Result<u64> {
        let c = Control::Delete {
            stream: stream.into(),
        };
        match mc.control(node, &c).await? {
            ControlResp::Deleted { epoch } => Ok(epoch),
            r => anyhow::bail!("{r:?}"),
        }
    }

    /// A delete, asked again until it is acknowledged, as a caller does (a peer just started is
    /// dialled again after a moment; a slow disk can take a replica past the RPC timeout).
    async fn deleted(mc: &MeshClient, node: usize, stream: &str) -> u64 {
        let mut done = delete(mc, node, stream).await;
        for _ in 0..50 {
            if done.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            done = delete(mc, node, stream).await;
        }
        done.unwrap()
    }

    /// Why: a peer takes a replicate for a batch its sender holds (RepairSkip's `send_held`):
    /// its repair is not told of what it sent. A batch the origin refuses, here under a writer's
    /// older epoch, is refused before any peer is sent it: a peer that missed the newer epoch
    /// (down when it was written) would take it, and the origin's repair would never fetch it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_its_origin_refuses_is_sent_to_no_peer() {
        let c = cluster(3, &["a", "b", "c"]);
        let n0 = start(&c, 0).await;
        let _n2 = start(&c, 2).await;
        let mc = client(&c).await;
        mc.append(0, &batch("s", 2, 0), 2).await.unwrap();
        let n1 = start(&c, 1).await;
        // (past the mark of the dial that failed while it was down: it is sent to again)
        tokio::time::sleep(Duration::from_millis(400)).await;
        // (to the origin itself: a client hedges an append to the stream's other nodes)
        assert_eq!(
            n0.append(2, batch("s", 1, 0)).await.status,
            AckStatus::Rejected
        );
        // (an append's copies go on after its answer)
        tokio::time::sleep(Duration::from_millis(500)).await;
        let old = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        assert_eq!(
            n0.local.store.frontier(&old).high,
            0,
            "the origin refused it"
        );
        // (the newer epoch's batch may reach it: an origin sends a batch below target again)
        assert_eq!(
            n1.local.store.frontier(&old).high,
            0,
            "the peer that missed it was not sent it"
        );
    }

    /// Why: a node that was down during a delete comes back holding the stream. It must not
    /// hand it back to the nodes that deleted it (repair copies what a peer lacks), and it
    /// must learn of the delete itself; and the name must work again for new writers, on
    /// every node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stream_deleted_while_a_node_was_down_is_deleted_there_too_and_never_comes_back() {
        let c = cluster(3, &["a", "b", "c"]);
        let (n0, n1) = (start(&c, 0).await, start(&c, 1).await);
        let mc = client(&c).await;
        for seq in 0..4 {
            let r = mc.append(0, &batch("s", 5, seq), 2).await.unwrap();
            assert!(r.ack.is_success());
            assert!(
                mc.append(0, &batch("kept", 5, seq), 2)
                    .await
                    .unwrap()
                    .ack
                    .is_success()
            );
        }
        // node 2 holds the stream too, and is down (it listens nowhere) while it is deleted
        let n2 = Node::open(c.cfgs[2].clone()).await.unwrap();
        for seq in 0..4 {
            assert!(n2.append(1, batch("s", 5, seq)).await.is_success());
        }
        drop(n2);
        tokio::time::sleep(Duration::from_millis(300)).await; // the WAL thread releases its lock
        let floor = deleted(&mc, 0, "s").await;
        assert!(floor > 5);
        assert_eq!(
            (held(&n0, "s"), held(&n1, "s")),
            (0, 0),
            "deleted on a majority"
        );
        assert_eq!(
            n1.local.store.floor("s"),
            floor,
            "node 1 got the delete's record"
        );
        // node 2 is back, with the stream and without the delete
        let n2 = start(&c, 2).await;
        assert_eq!((held(&n2, "s"), n2.local.store.floor("s")), (4, 0));
        // the nodes that deleted it take nothing back: not from repair, not from a client's retry
        for n in [&n0, &n1] {
            repair(n).await;
            assert_eq!(held(n, "s"), 0);
        }
        assert!(mc.append(0, &batch("s", 5, 0), 1).await.is_err());
        assert!(mc.append(1, &batch("s", 5, 9), 1).await.is_err());
        // node 2 learns of the delete from its peers
        repair(&n2).await;
        assert_eq!((held(&n2, "s"), n2.local.store.floor("s")), (0, floor));
        // a writer that starts after the delete: a new stream of the name, on every node
        let r = mc.append(2, &batch("s", floor, 0), 2).await.unwrap();
        assert!(r.ack.is_success());
        for n in [&n0, &n1, &n2] {
            repair(n).await;
            assert_eq!((held(n, "s"), held(n, "kept")), (1, 4));
        }
    }

    /// Why: a reader asks any node, and the SDK's asks them all before it calls a stream read
    /// to its end. A delete acknowledged while one reachable node had not applied it yet would
    /// leave the stream readable there for a moment: with every node up, a delete returns
    /// only once every node has it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn with_every_node_up_a_delete_returns_once_every_node_has_applied_it() {
        let c = cluster(3, &["a", "b", "c"]);
        let nodes = [start(&c, 0).await, start(&c, 1).await, start(&c, 2).await];
        let mc = client(&c).await;
        for round in 0..20u64 {
            let stream = format!("s{round}");
            let r = mc.append(0, &batch(&stream, 5, 0), 3).await.unwrap();
            assert!(r.ack.is_success());
            let floor = deleted(&mc, (round % 3) as usize, &stream).await;
            for (i, n) in nodes.iter().enumerate() {
                assert_eq!(
                    (n.local.store.floor(&stream), held(n, &stream)),
                    (floor, 0),
                    "node {i}"
                );
            }
        }
    }

    /// Why: a delete's floor must be above every acknowledged batch's writer log, so the node
    /// asks enough nodes that one of them holds any batch acknowledged on two. Alone, it
    /// cannot know, and must refuse rather than delete less than was asked.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_alone_does_not_delete() {
        let c = cluster(3, &["a", "b", "c"]);
        let n0 = start(&c, 0).await;
        let mc = client(&c).await;
        assert!(n0.append(1, batch("s", 5, 0)).await.is_success());
        let e = delete(&mc, 0, "s").await.err().unwrap().to_string();
        assert!(e.contains("asks 2 nodes"), "{e}");
        assert_eq!((held(&n0, "s"), n0.local.store.floor("s")), (1, 0));
        // with a second node it does (once node 0 dials it again)
        let _n1 = start(&c, 1).await;
        deleted(&mc, 0, "s").await;
        assert_eq!(held(&n0, "s"), 0);
    }
}

/// TLS on the client and peer transports (docs/ARCHITECTURE.md, "TLS").
mod props_tls {
    use super::*;
    use icecore_cluster::node::TlsConfig;
    use tokio_rustls::rustls;

    /// A CA and a way to issue a node certificate for 127.0.0.1 and localhost under it: PEMs.
    struct Pki {
        ca: rcgen::Certificate,
        key: rcgen::KeyPair,
    }

    impl Pki {
        fn new(name: &str) -> Pki {
            let mut p = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            p.distinguished_name.push(rcgen::DnType::CommonName, name);
            let key = rcgen::KeyPair::generate().unwrap();
            Pki {
                ca: p.self_signed(&key).unwrap(),
                key,
            }
        }

        /// (certificate, key), as PEM.
        fn issue(&self) -> (String, String) {
            let names = vec!["localhost".to_string(), "127.0.0.1".to_string()];
            let p = rcgen::CertificateParams::new(names).unwrap();
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = p.signed_by(&key, &self.ca, &self.key).unwrap();
            (cert.pem(), key.serialize_pem())
        }
    }

    /// The one CA of these tests: a process trusts one set of CAs (`transport::trust`), and
    /// under `cargo test` the tests share a process.
    static PKI: std::sync::LazyLock<Pki> = std::sync::LazyLock::new(|| Pki::new("the cluster's"));

    type Change = Box<dyn Fn(&mut NodeConfig)>;

    /// A cluster of `n` nodes that serve and dial TLS, its certificates in its directory.
    fn tls_cluster(n: u32, pki: &Pki) -> (Cluster, TlsConfig) {
        let mut c = cluster(n, &["a", "b", "c"][..n as usize]);
        let dir = c._dir.path().to_path_buf();
        let (cert, key) = pki.issue();
        std::fs::write(dir.join("ca.pem"), pki.ca.pem()).unwrap();
        std::fs::write(dir.join("node.pem"), cert).unwrap();
        std::fs::write(dir.join("node.key"), key).unwrap();
        let tls = TlsConfig {
            cert: dir.join("node.pem"),
            key: dir.join("node.key"),
            ca: Some(dir.join("ca.pem")),
        };
        let secure = |a: &str| a.replace("tcp://", "tls://");
        for cfg in &mut c.cfgs {
            cfg.tls = Some(tls.clone());
            for p in &mut cfg.peers {
                p.addr = secure(&p.addr);
            }
        }
        c.addrs = (c.addrs.iter())
            .map(|a| secure(&a.to_string()).parse().unwrap())
            .collect();
        (c, tls)
    }

    /// A TLS handshake with the node at `addr` as `name`, trusting `ca` (PEM): the certificate
    /// it served (DER), or why the handshake failed.
    async fn handshake(addr: &Addr, name: &str, ca: &str) -> Result<Vec<u8>, String> {
        use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
        let mut roots = rustls::RootCertStore::empty();
        for c in CertificateDer::pem_slice_iter(ca.as_bytes()) {
            roots.add(c.unwrap()).unwrap();
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let cfg = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let port = addr.to_string().rsplit_once(':').unwrap().1.to_string();
        let s = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
        let name = ServerName::try_from(name.to_string()).unwrap();
        let c = tokio_rustls::TlsConnector::from(Arc::new(cfg));
        let s = c.connect(name, s).await.map_err(|e| e.to_string())?;
        Ok(s.get_ref().1.peer_certificates().unwrap()[0].to_vec())
    }

    fn der(pem: &str) -> Vec<u8> {
        use rustls::pki_types::{CertificateDer, pem::PemObject};
        CertificateDer::from_pem_slice(pem.as_bytes())
            .unwrap()
            .to_vec()
    }

    /// Why: tokens and every event cross the network between clients and nodes and between
    /// nodes. With TLS on, a client that speaks it and trusts the cluster's CA appends on
    /// every node and reads what the nodes replicated to each other over TLS; a plain client
    /// gets nothing, and neither does a client that trusts another CA or asks for another
    /// name: it must not send its token to whoever answers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cluster_over_tls_serves_those_who_trust_it_and_no_plain_client() {
        let pki = &*PKI;
        let (c, tls) = tls_cluster(3, pki);
        let plain: Vec<Addr> = (c.addrs.iter())
            .map(|a| a.to_string().replace("tls://", "tcp://").parse().unwrap())
            .collect();
        let _n = start_all(&c).await;
        icecore_cluster::transport::trust(tls.ca.as_ref().unwrap()).unwrap();
        let mc = client(&c).await;
        let mut w = Writer::new(mc.clone(), "s", "w", 1, 0, 3);
        for i in 0..5u64 {
            let r = w.append(&[(i, format!("e{i}").as_bytes())]).await.unwrap();
            assert_eq!(r.ack.copies, 3, "replicated over TLS: {:?}", r.ack);
        }
        for node in 0..3 {
            let q = Control::Read {
                stream: "s".into(),
                from_time_us: 0,
                limit: 100,
            };
            let ControlResp::Read { events, .. } = mc.control(node, &q).await.unwrap() else {
                panic!("node {node}");
            };
            assert_eq!(events.len(), 5, "node {node}");
        }
        // a plain client: no answer to its hello, on any node
        let mut clear = Arc::into_inner(MeshClient::new(plain, "secret-token".into()).unwrap());
        let clear = clear.as_mut().unwrap();
        (clear.rpc_timeout, clear.append_deadline) =
            (Duration::from_millis(500), Duration::from_millis(500));
        assert!(clear.control(0, &Control::Status).await.is_err());
        // who the client trusts, and whom it asked for
        let ca = pki.ca.pem();
        handshake(&c.addrs[0], "localhost", &ca).await.unwrap();
        handshake(&c.addrs[0], "127.0.0.1", &ca).await.unwrap();
        let other = Pki::new("another").ca.pem();
        let e = handshake(&c.addrs[0], "localhost", &other)
            .await
            .unwrap_err();
        assert!(
            e.contains("UnknownIssuer") || e.contains("certificate"),
            "{e}"
        );
        let e = handshake(&c.addrs[0], "elsewhere.example", &ca)
            .await
            .unwrap_err();
        assert!(
            e.contains("NotValidForName") || e.contains("certificate"),
            "{e}"
        );
    }

    /// Why: certificates expire, and a node restart to take a new one is an outage of that
    /// node. A certificate and key replaced on disk are served to the next connection; one
    /// half-replaced or damaged leaves the node serving the pair it has, not refusing everyone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_certificate_replaced_on_disk_is_served_and_a_broken_one_is_not() {
        let pki = &*PKI;
        let (c, tls) = tls_cluster(1, pki);
        let _n = start(&c, 0).await;
        let ca = pki.ca.pem();
        let served = || handshake(&c.addrs[0], "localhost", &ca);
        let first = std::fs::read_to_string(&tls.cert).unwrap();
        assert_eq!(served().await.unwrap(), der(&first));
        // the next one: its certificate first (the key on disk is still the old one's)
        let (cert, key) = pki.issue();
        tokio::time::sleep(Duration::from_millis(20)).await; // (a later modification time)
        std::fs::write(&tls.cert, &cert).unwrap();
        assert_eq!(served().await.unwrap(), der(&first), "not half a pair");
        std::fs::write(&tls.key, &key).unwrap();
        assert_eq!(served().await.unwrap(), der(&cert));
        // damaged: the pair it has goes on serving
        tokio::time::sleep(Duration::from_millis(20)).await;
        std::fs::write(&tls.cert, "not a certificate").unwrap();
        assert_eq!(served().await.unwrap(), der(&cert));
        std::fs::remove_file(&tls.key).unwrap();
        assert_eq!(served().await.unwrap(), der(&cert));
    }

    /// Why: a config that would send a token or events in the clear, or that cannot work,
    /// must not start: a node that serves TLS dials its peers with TLS, a `tls://` peer needs
    /// a CA to check it against, and a certificate that does not read is said at the start.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tls_config_that_cannot_hold_is_refused_at_the_open() {
        let pki = &*PKI;
        let (c, _) = tls_cluster(2, pki);
        let cases: Vec<(&str, Change)> = vec![
            (
                "a peer in the clear",
                Box::new(|c| c.peers[0].addr = c.peers[0].addr.replace("tls://", "tcp://")),
            ),
            (
                "a tls peer and no tls of its own",
                Box::new(|c| c.tls = None),
            ),
            (
                "no CA for its peers",
                Box::new(|c| c.tls.as_mut().unwrap().ca = None),
            ),
            (
                "a certificate that is not there",
                Box::new(|c| c.tls.as_mut().unwrap().cert = "/nowhere/node.pem".into()),
            ),
            (
                "a key that is the certificate",
                Box::new(|c| {
                    let t = c.tls.as_mut().unwrap();
                    t.key = t.cert.clone();
                }),
            ),
        ];
        for (why, change) in cases {
            let mut cfg = c.cfgs[0].clone();
            change(&mut cfg);
            let r = async {
                let node = Node::open(cfg).await?;
                node.spawn_listeners().await
            };
            assert!(r.await.is_err(), "{why}");
        }
        // (a node alone, with no CA: it serves TLS and dials no one)
        let (one, _) = tls_cluster(1, pki);
        let mut cfg = one.cfgs[0].clone();
        cfg.tls.as_mut().unwrap().ca = None;
        let node = Node::open(cfg).await.unwrap();
        node.spawn_listeners().await.unwrap();
    }
}

mod props_placement {
    use super::*;
    use icecore_cluster::client::Tail;
    use icecore_cluster::node::{StreamConfig, TokenConfig};
    use icecore_cluster::placement::nodes_of;
    use proptest::prelude::*;

    const DOMAINS: [&str; 5] = ["a", "b", "c", "d", "e"];

    /// The nodes of `stream` at `copies`, in the order requests try them, in a cluster of five.
    fn placed(stream: &str, copies: usize) -> Vec<usize> {
        placed_in(stream, 5, copies)
    }

    /// `placed` in a cluster of `n` nodes.
    fn placed_in(stream: &str, n: u32, copies: usize) -> Vec<usize> {
        let nodes: Vec<(u32, &str)> = (0..n).map(|i| (i, DOMAINS[i as usize])).collect();
        (nodes_of(stream, &nodes, copies).into_iter())
            .map(|id| id as usize)
            .collect()
    }

    fn mask(nodes: &[usize]) -> u32 {
        nodes.iter().fold(0, |m, n| m | 1 << n)
    }

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    /// The batches of `stream` in the node's own store, read to the end.
    fn held(n: &Node, stream: &str) -> usize {
        let (mut cursor, mut total) = (Default::default(), 0);
        loop {
            let (batches, next) = n.local.store.read_cursor(stream, &cursor, 1 << 20).unwrap();
            if batches.is_empty() {
                return total;
            }
            (cursor, total) = (next, total + batches.len());
        }
    }

    /// The batches of `stream` a cursor reads through `node`, to the end: a writer's batches
    /// come in its order, whatever order they reached the node in, so over several reads. A
    /// node that passes the read on says nothing more for itself (`own_end`): its refusal of an
    /// empty answer is the end here.
    async fn read(mc: &MeshClient, node: usize, stream: &str) -> usize {
        let (mut cursor, mut total): (WireCursor, usize) = (vec![], 0);
        loop {
            let c = Control::ReadCursor {
                stream: stream.into(),
                cursor: cursor.clone(),
                max_bytes: 1 << 20,
                times: false,
            };
            let body = Bytes::from(serde_json::to_vec(&c).unwrap());
            let f = match mc.call(node, Kind::Control, body).await {
                Err(e) if format!("{e:#}").contains("says nothing") => return total,
                f => f.unwrap(),
            };
            assert_eq!(f.kind, Kind::Batches);
            if f.body.is_empty() {
                return total;
            }
            let mut body = &f.body[..];
            while body.len() >= 4 {
                let len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
                let b = Batch::parse(f.body.slice_ref(&body[4..4 + len])).unwrap();
                cursor = vec![(b.id.log.writer.clone(), b.id.log.epoch, b.end_seq())];
                body = &body[4 + len..];
                total += 1;
            }
        }
    }

    async fn end(mc: &MeshClient, node: usize, stream: &str) -> WireCursor {
        let c = Control::CursorAt {
            stream: stream.into(),
            time_ms: u64::MAX,
        };
        match mc.control(node, &c).await.unwrap() {
            ControlResp::Cursor {
                cursor: Some(c), ..
            } => c,
            r => panic!("{r:?}"),
        }
    }

    async fn repair(n: &Node) {
        let mut errors = n.repair_pass().await.1;
        for _ in 0..50 {
            if errors.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            errors = n.repair_pass().await.1;
        }
        panic!("{errors:?}");
    }

    fn forwarded(n: &Node) -> u64 {
        let m = n.local.metrics();
        let line = (m.lines())
            .find(|l| l.starts_with("icecore_forwarded_total "))
            .unwrap_or_else(|| panic!("no icecore_forwarded_total in {m}"));
        line.rsplit(' ').next().unwrap().parse().unwrap()
    }

    /// Why: a cluster grows past three nodes for capacity, which it only gains if a stream is
    /// stored on three of them and not on all. Then a client must still be able to ask any
    /// node for any stream: the node that does not hold it passes the request to one that
    /// does, and repair must not copy the stream to it afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stream_is_stored_on_its_nodes_only_and_served_through_every_node() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let streams: Vec<String> = (0..8).map(|s| format!("session-{s}")).collect();
        for stream in &streams {
            let its = placed(stream, 3);
            let mut w = Writer::new(mc.clone(), stream, "w", 1, 0, 3);
            for node in 0..5 {
                w.preferred = node;
                let r = w.append(&[(node as u64, b"x")]).await.unwrap();
                assert_eq!(
                    r.node, node,
                    "the node asked answers, whoever holds {stream}"
                );
                assert_eq!((r.ack.copies, r.ack.nodes), (3, mask(&its)), "{stream}");
            }
        }
        for round in ["acknowledged", "repaired"] {
            for stream in &streams {
                let its = placed(stream, 3);
                for (i, n) in nodes.iter().enumerate() {
                    let want = if its.contains(&i) { 5 } else { 0 };
                    assert_eq!(held(n, stream), want, "{stream} on node {i}, {round}");
                    assert_eq!(read(&mc, i, stream).await, 5, "{stream} through node {i}");
                    assert_eq!(end(&mc, i, stream).await, vec![("w".to_string(), 1, 5)]);
                    let q = Control::Read {
                        stream: stream.clone(),
                        from_time_us: 0,
                        limit: 100,
                    };
                    match mc.control(i, &q).await.unwrap() {
                        ControlResp::Read { events, .. } => assert_eq!(events.len(), 5),
                        r => panic!("{r:?}"),
                    }
                }
            }
            for n in &nodes {
                repair(n).await;
            }
        }
        // an operator sees which nodes pass requests on: every node lacks some of the streams
        for (i, n) in nodes.iter().enumerate() {
            assert!(forwarded(n) > 0, "node {i} holds every stream?");
        }
    }

    /// Why (the review of an earlier change, the hole M1's removal opened): a peer's `FetchLog` takes a
    /// contested batch (its repair), and a node that does not hold a stream passes a client's
    /// `FetchLog` on over its peer link as it came. Its holder took the client's read for a
    /// peer's and served the contested batch, and what follows it, to a reader: the read an earlier change
    /// closes. (`Fetch` is answered by the node asked, never passed on.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_passed_on_by_a_node_without_the_stream_stops_where_its_nodes_readers_do() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let stream = "session-0";
        let its = placed(stream, 3);
        let out = (0..5).find(|i| !its.contains(i)).unwrap();
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut batches = vec![];
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(mc.append(its[0], &b, 3).await.unwrap().ack.is_success());
            batches.push(Batch::parse(b).unwrap());
        }
        for &i in &its {
            nodes[i].local.contest(&batches[1]);
        }
        let seqs = |f: Frame| {
            let (mut b, mut out) = (f.body, vec![]);
            while !b.is_empty() {
                let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                out.push(Batch::parse(b.slice(4..4 + n)).unwrap().id.first_seq);
                b = b.slice(4 + n..);
            }
            out
        };
        let ask = |c: &Control| Bytes::from(serde_json::to_vec(c).unwrap());
        let by_log = Control::FetchLog {
            log: log.clone(),
            from_seq: 0,
            max_bytes: 1 << 20,
            times: false,
            end: None,
        };
        let by_id = Control::Fetch {
            ids: batches.iter().map(|b| b.id.clone()).collect(),
        };
        for n in [its[0], out] {
            let f = mc.call(n, Kind::Control, ask(&by_log)).await.unwrap();
            assert_eq!(seqs(f), [0], "a client's FetchLog through node {n}");
        }
        let f = mc.call(its[0], Kind::Control, ask(&by_id)).await.unwrap();
        assert_eq!(seqs(f), [0], "a client's Fetch");
        let f = mc.call(out, Kind::Control, ask(&by_id)).await.unwrap();
        assert!(seqs(f).is_empty(), "a client's Fetch through node {out}");
    }

    /// Why (the review of an earlier change, L3): a node settles a contested batch by a majority of the
    /// stream's nodes. One the list does not name for the stream (moved off it, its batches
    /// not handed off yet) counted itself among them: of three nodes, the two that hold other
    /// bytes were no majority of four, and its bytes stayed, hidden.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_off_a_stream_s_list_settles_by_a_majority_of_its_nodes() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let stream = "session-0";
        let its = placed(stream, 3);
        let out = (0..5).find(|i| !its.contains(i)).unwrap();
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let x = Batch::parse(Batch::encode(&log, 0, &[(1, b"x")]).unwrap()).unwrap();
        let y = Batch::parse(Batch::encode(&log, 0, &[(1, b"y")]).unwrap()).unwrap();
        for &i in &its[..2] {
            nodes[i].local.store_local(&y, false).await.unwrap();
        }
        nodes[out].local.store_local(&x, false).await.unwrap();
        nodes[out].local.contest(&x);
        for _ in 0..3 {
            let _ = pass(&nodes[out]).await;
        }
        assert_eq!(nodes[out].local.contested_count(), 0, "still contested");
        let held = nodes[out].local.store.get(&x.id).map(|b| b.bytes);
        assert_eq!(held, Some(y.bytes), "node {out} keeps its own bytes");
    }

    /// Forwards connections to `to` until `frozen` is set; then passes no more bytes either
    /// way and keeps the connections open (a node stopped with SIGSTOP, or cut off).
    pub(super) async fn freezing_proxy(
        to: std::net::SocketAddr,
    ) -> (String, Arc<std::sync::atomic::AtomicBool>) {
        let (addr, frozen, _) = proxy(to, false).await;
        (addr, frozen)
    }

    /// Forwards connections to `to` until `frozen` is set; then passes no more bytes from the
    /// node, or (`deaf`: false) none either way, and keeps the connections open: with `deaf`,
    /// the node takes requests and its answers are lost. `heard`: the reads from the client it
    /// held while frozen.
    async fn proxy(
        to: std::net::SocketAddr,
        deaf: bool,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicBool>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let frozen = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let heard = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (f, h) = (frozen.clone(), heard.clone());
        tokio::spawn(async move {
            while let Ok((inbound, _)) = l.accept().await {
                // (a node not listening yet: refused, as it would be without the proxy)
                let Ok(out) = tokio::net::TcpStream::connect(to).await else {
                    continue;
                };
                let (ir, iw) = inbound.into_split();
                let (or, ow) = out.into_split();
                for (mut r, mut w, from_node) in [
                    (
                        Box::new(ir) as Box<dyn tokio::io::AsyncRead + Send + Unpin>,
                        Box::new(ow) as Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
                        false,
                    ),
                    (Box::new(or), Box::new(iw), true),
                ] {
                    let (f, h) = (f.clone(), h.clone());
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 64 << 10];
                        while let Ok(n @ 1..) = r.read(&mut buf).await {
                            if !from_node && f.load(Ordering::Relaxed) {
                                h.fetch_add(1, Ordering::Relaxed);
                            }
                            while f.load(Ordering::Relaxed) && (from_node || !deaf) {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            if w.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            }
        });
        (addr, frozen, heard)
    }

    /// Why: a node passes a read of a stream it does not hold to the stream's nodes, one after
    /// another. Its wait on each grew with the most a read's answer may hold (8 MiB: 2.6 s more),
    /// so one frozen holder outlasted the client's own deadline, and the read failed while two
    /// holders were well (review of an earlier change). A node waits on a peer for what the request sends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_through_another_node_passes_a_frozen_holder_within_the_client_s_time() {
        let mut c = cluster(5, &DOMAINS);
        let stream = "session-0";
        let its = placed(stream, 3);
        let asked = (0..5).find(|n| !its.contains(n)).unwrap();
        let first = its[0];
        let (addr, frozen) = freezing_proxy(c.cfgs[first].listen_tcp.unwrap()).await;
        for p in c.cfgs[asked]
            .peers
            .iter_mut()
            .filter(|p| p.id as usize == first)
        {
            p.addr = addr.clone();
        }
        for cfg in &mut c.cfgs {
            cfg.rpc_timeout_ms = 500;
        }
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await; // (2 s a request)
        let mut w = Writer::new(mc.clone(), stream, "w", 1, 0, 3);
        w.preferred = its[1];
        w.append(&[(0, b"x")]).await.unwrap();
        assert_eq!(read(&mc, asked, stream).await, 1, "through node {asked}");
        frozen.store(true, Ordering::Relaxed);
        let q = Control::ReadCursor {
            stream: stream.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&q).unwrap());
        let t = std::time::Instant::now();
        let f = mc.call(asked, Kind::Control, body).await;
        let took = t.elapsed();
        assert!(
            f.is_ok_and(|f| f.kind == Kind::Batches && !f.body.is_empty()),
            "after {took:?}"
        );
    }

    /// Two producers' copies of one dedup id, both stored: the stream's second node was
    /// away while its first took one, and the other was sent to the second, as a producer whose
    /// append timed out at the first sends it to the next. Write-path dedup is each node's.
    async fn stored_twice(c: &Cluster, stream: &str) -> Vec<Arc<Node>> {
        let its = placed_in(stream, 3, 3);
        let (first, late) = (its[0], its[1]);
        let mut nodes: Vec<Option<Arc<Node>>> = vec![];
        for i in 0..3 {
            nodes.push(Some(start(c, i).await));
        }
        let keyed = |writer: &str| {
            let log = LogId {
                stream: stream.into(),
                writer: writer.into(),
                epoch: 1,
            };
            Batch::encode_keyed(&log, 0, &[(1, &b"x"[..], &b"x"[..])]).unwrap()
        };
        let mc = client(c).await;
        // (sent again until acknowledged, as a producer does: the same bytes are one batch; a
        // peer's link may not be up yet)
        let append = |node: usize, writer: &'static str| {
            let (mc, b) = (mc.clone(), keyed(writer));
            async move {
                for _ in 0..50 {
                    let f = mc.call(node, Kind::Append, encode_append(2, &b)).await;
                    let ack = f
                        .ok()
                        .and_then(|f| icecore_cluster::node::parse_frame_ack(&f).ok());
                    if ack.is_some_and(|a| a.status == AckStatus::Ok) {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                panic!("never acknowledged");
            }
        };
        nodes[late].take().unwrap().shutdown().await;
        append(first, "a").await;
        nodes[late] = Some(start(c, late).await);
        append(late, "b").await;
        let nodes: Vec<Arc<Node>> = nodes.into_iter().flatten().collect();
        for n in &nodes {
            n.repair_step().await;
        }
        for i in 0..3 {
            assert_eq!(events(&mc, i, stream).await, 2, "stored twice, on node {i}");
        }
        nodes
    }

    /// What a consumer from `cursor` delivers of the stream, through the cluster, in polls of
    /// at most `max_bytes`, until it is caught up.
    async fn consumed(
        c: &Cluster,
        stream: &str,
        cursor: icecore_client::Cursor,
        max_bytes: u32,
    ) -> (usize, icecore_client::Cursor) {
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let sdk = icecore_client::Client::connect(&addrs, "secret-token").unwrap();
        let mut r = sdk.consumer_at(stream, cursor);
        let mut n = 0;
        loop {
            let evs = r.poll(max_bytes).await.unwrap();
            if evs.is_empty() {
                return (n, r.cursor().clone());
            }
            n += evs.len();
            if max_bytes < 64 {
                return (n, r.cursor().clone());
            }
        }
    }

    /// Why (crates/models/src/dedup_read.rs, rule `window`): the log may hold a dedup
    /// id twice, and a consumer delivers it once, whichever of the stream's nodes it reads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_consumer_delivers_a_dedup_id_once_though_the_log_holds_it_twice() {
        let c = cluster(3, &DOMAINS[..3]);
        let _nodes = stored_twice(&c, "feed").await;
        let (n, _) = consumed(&c, "feed", icecore_client::Cursor::new(), 1 << 20).await;
        assert_eq!(n, 1);
    }

    /// Why (rule `known`, the Jepsen suite's `dedup` under a pause of every node): a consumer
    /// that no node told its stream's window yet waits for one; read without it, it delivers
    /// both copies. Every node is frozen while it asks where the stream is, and thawed once it
    /// reads (after it asked the last node).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_consumer_no_node_told_its_window_waits_rather_than_deliver_both_copies() {
        let c = cluster(3, &DOMAINS[..3]);
        let _nodes = stored_twice(&c, "feed").await;
        let mut proxies = vec![];
        for cfg in &c.cfgs {
            proxies.push(proxy(cfg.listen_tcp.unwrap(), false).await);
        }
        for p in &proxies {
            p.1.store(true, Ordering::Relaxed);
        }
        let thaw = {
            let proxies: Vec<_> = proxies.iter().map(|p| (p.1.clone(), p.2.clone())).collect();
            tokio::spawn(async move {
                let heard = || proxies.iter().map(|p| p.1.load(Ordering::Relaxed));
                // (asked of every node, then a read: the lookup is over)
                while heard().any(|h| h == 0) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let asked: usize = heard().sum();
                while heard().sum::<usize>() == asked {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                for p in &proxies {
                    p.0.store(false, Ordering::Relaxed);
                }
            })
        };
        let addrs: Vec<String> = proxies.iter().map(|p| p.0.clone()).collect();
        let sdk = icecore_client::Client::connect(&addrs, "secret-token").unwrap();
        let mut r = sdk.consumer_at("feed", icecore_client::Cursor::new());
        let mut n = 0;
        for _ in 0..10 {
            match r.poll(1 << 20).await {
                Ok(evs) if evs.is_empty() && thaw.is_finished() => break,
                Ok(evs) => n += evs.len(),
                Err(e) => assert!(format!("{e:#}").contains("waits"), "{e:#}"),
            }
        }
        assert!(thaw.is_finished());
        assert_eq!(n, 1, "the later copy skipped");
    }

    /// Why (rule `rebuild`): a consumer resumed from a cursor past the first copy has delivered
    /// it (another process may have): it first indexes what its cursor is past, and skips the
    /// later copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_consumer_resumed_past_a_dedup_id_skips_its_later_copy() {
        let c = cluster(3, &DOMAINS[..3]);
        let _nodes = stored_twice(&c, "feed").await;
        // (one batch a poll: the first copy, then the cursor past it)
        let (n, cursor) = consumed(&c, "feed", icecore_client::Cursor::new(), 1).await;
        assert_eq!(n, 1);
        let (n, _) = consumed(&c, "feed", cursor, 1 << 20).await;
        assert_eq!(n, 0, "the later copy skipped");
    }

    /// Why (rule `whole`, an earlier change's review): a consumer resumed past a copy indexes what its
    /// cursor is past from a node that holds it. One that rebuilt from a node lacking it would
    /// find nothing and deliver the other copy: it reads another of the stream's nodes, or,
    /// with none that holds it up, waits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_consumer_resumed_where_its_copy_is_missing_waits_rather_than_deliver_the_other() {
        let c = cluster(2, &DOMAINS[..2]);
        let mut nodes: Vec<Option<Arc<Node>>> = vec![];
        for i in 0..2 {
            nodes.push(Some(start(&c, i).await));
        }
        let keyed = |writer: &str| {
            let log = LogId {
                stream: "feed".into(),
                writer: writer.into(),
                epoch: 1,
            };
            Batch::encode_keyed(&log, 0, &[(1, &b"x"[..], &b"x"[..])]).unwrap()
        };
        let mc = client(&c).await;
        // each copy on one node alone: the other was down, and no repair runs
        for (at, writer) in [(0usize, "a"), (1, "b")] {
            nodes[1 - at].take().unwrap().shutdown().await;
            let f = mc
                .call(at, Kind::Append, encode_append(1, &keyed(writer)))
                .await;
            let ack = icecore_cluster::node::parse_frame_ack(&f.unwrap()).unwrap();
            assert_eq!(ack.status, AckStatus::Ok);
            nodes[1 - at] = Some(start(&c, 1 - at).await);
        }
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let sdk = icecore_client::Client::connect(&addrs, "secret-token").unwrap();
        let mut r = sdk.consumer_at("feed", icecore_client::Cursor::new());
        let evs = r.poll(1).await.unwrap();
        assert_eq!(evs.len(), 1);
        let held = if evs[0].writer == "a" { 0 } else { 1 };
        let cursor = r.cursor().clone();
        // the node that holds the copy it delivered is down: the other lacks it
        nodes[held].take().unwrap().shutdown().await;
        let mut r = sdk.consumer_at("feed", cursor.clone());
        for _ in 0..3 {
            // (not an empty poll, which would say it is caught up)
            let e = r.poll(1 << 20).await.unwrap_err();
            assert!(format!("{e:#}").contains("waits"), "{e:#}");
        }
        nodes[held] = Some(start(&c, held).await);
        let mut r = sdk.consumer_at("feed", cursor);
        assert!(
            r.poll(1 << 20).await.unwrap().is_empty(),
            "the other copy skipped"
        );
    }

    /// The events of the stream a node serves from the start (a dropped one is not one).
    async fn events(mc: &MeshClient, node: usize, stream: &str) -> usize {
        let (mut cursor, mut total): (WireCursor, usize) = (vec![], 0);
        loop {
            let c = Control::ReadCursor {
                stream: stream.into(),
                cursor: cursor.clone(),
                max_bytes: 1 << 20,
                times: false,
            };
            let body = Bytes::from(serde_json::to_vec(&c).unwrap());
            let f = mc.call(node, Kind::Control, body).await.unwrap();
            if f.body.is_empty() {
                return total;
            }
            let mut body = &f.body[..];
            while body.len() >= 4 {
                let len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
                let b = Batch::parse(f.body.slice_ref(&body[4..4 + len])).unwrap();
                cursor.retain(|(w, ..)| *w != b.id.log.writer);
                cursor.push((b.id.log.writer.clone(), b.id.log.epoch, b.end_seq()));
                body = &body[4 + len..];
                total += b.keys().filter(|k| k.is_some()).count();
            }
        }
    }

    /// Why: a delete forgets the writers there are when it is applied, so one applied again
    /// also forgets a writer that started in between. A node that does not hold
    /// the stream passes a delete on to one of its nodes at most: one that took it and whose
    /// answer was lost may have applied it, and the outcome is unknown, not asked of the next
    /// (icecore-models `deletes/Asked`, rule Once).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delete_passed_on_goes_to_one_of_the_stream_s_nodes_at_most() {
        let mut c = cluster(5, &DOMAINS);
        let stream = "session-0";
        let its = placed(stream, 3);
        let asked = (0..5).find(|n| !its.contains(n)).unwrap();
        let first = its[0];
        let (addr, deaf, _) = proxy(c.cfgs[first].listen_tcp.unwrap(), true).await;
        for p in c.cfgs[asked]
            .peers
            .iter_mut()
            .filter(|p| p.id as usize == first)
        {
            p.addr = addr.clone();
        }
        for cfg in &mut c.cfgs {
            cfg.rpc_timeout_ms = 500;
        }
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await; // (2 s a request)
        let mut w = Writer::new(mc.clone(), stream, "w", 1, 0, 3);
        w.preferred = its[1];
        w.append(&[(0, b"x")]).await.unwrap();
        assert_eq!(read(&mc, asked, stream).await, 1, "through node {asked}");
        deaf.store(true, Ordering::Relaxed);
        let delete = Control::Delete {
            stream: stream.into(),
        };
        let e = mc.control(asked, &delete).await.unwrap_err();
        assert!(format!("{e:#}").contains("outcome unknown"), "{e:#}");
        // the node that took it applied it, its answer lost (a node asked next would have
        // answered: the error is that none other was)
        assert_eq!(
            nodes[first].local.store.floor(stream),
            2,
            "node {first} applied it"
        );
    }

    /// Why: a delete sent to one of a stream's nodes at most is still sent: a node that does
    /// not take the dial was sent nothing, and the next is asked (rule Once, Send).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delete_passed_on_skips_a_node_that_takes_no_dial() {
        let mut c = cluster(5, &DOMAINS);
        for cfg in &mut c.cfgs {
            cfg.rpc_timeout_ms = 500;
        }
        let stream = "session-0";
        let its = placed(stream, 3);
        let asked = (0..5).find(|n| !its.contains(n)).unwrap();
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(Some(start(&c, i).await));
        }
        let mc = client(&c).await;
        let mut w = Writer::new(mc.clone(), stream, "w", 1, 0, 3);
        w.preferred = its[1];
        w.append(&[(0, b"x")]).await.unwrap();
        nodes[its[0]].take().unwrap().shutdown().await;
        let delete = Control::Delete {
            stream: stream.into(),
        };
        let r = mc.control(asked, &delete).await.unwrap();
        assert_eq!(r.deleted(), Some(2));
        assert_eq!(nodes[its[1]].as_ref().unwrap().local.store.floor(stream), 2);
    }

    /// Why: a delete whose answer was lost is of unknown outcome (above), and a caller must be
    /// able to tell whether it took effect: the stream's floor, as its nodes have it. The
    /// SDK asks it of another node when its delete's node does not answer, and a floor risen
    /// since before the delete was sent is the delete's answer.
    // (the gateway picks the node: `icecore_gateway::frames::preferred`)
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_sdk_tells_a_delete_whose_answer_was_lost_took_effect_by_the_stream_s_floor() {
        let c = cluster(5, &DOMAINS);
        let stream = "session-0";
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let mut w = Writer::new(mc.clone(), stream, "w", 1, 0, 3);
        w.append(&[(0, b"x")]).await.unwrap();
        let first = icecore_gateway::frames::preferred(stream, 5);
        let (addr, deaf, _) = proxy(c.cfgs[first].listen_tcp.unwrap(), true).await;
        let mut addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        addrs[first] = addr;
        let sdk = icecore_client::Client::connect_with_timeout(
            &addrs,
            "secret-token",
            Duration::from_millis(1500),
        )
        .unwrap();
        assert_eq!(sdk.deleted_below(stream).await.unwrap(), 0, "never deleted");
        deaf.store(true, Ordering::Relaxed);
        // the node takes the delete and its answer is lost: the floor says it took effect
        assert_eq!(sdk.delete(stream).await.unwrap(), 2);
        assert_eq!(nodes[first].local.store.floor(stream), 2);
        // a stream it does not reach: the outcome stays unknown, and says what to ask
        deaf.store(false, Ordering::Relaxed);
        let other = (0..)
            .map(|i| format!("other-{i}"))
            .find(|s| icecore_gateway::frames::preferred(s, 5) == first)
            .unwrap();
        sdk.deleted_below(&other).await.unwrap(); // (its connection, through the proxy)
        deaf.store(true, Ordering::Relaxed);
        let e = sdk.delete(&other).await.unwrap_err();
        let e = format!("{e:#}");
        assert!(
            e.contains("outcome unknown") && e.contains("deleted_below"),
            "{e}"
        );
    }

    /// Why: a client that asks a stream's nodes itself pays no hop, and can tell two nodes'
    /// answers from one node's passed on twice. It can only if every node names the same
    /// nodes, in the order requests try them, each with an address to reach it at; a tenant's
    /// token learns where its own streams are and no others.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_node_says_where_a_stream_is_to_a_token_that_reaches_it() {
        let mut c = cluster(5, &DOMAINS);
        for cfg in &mut c.cfgs {
            cfg.streams.insert(
                "scratch/*".into(),
                StreamConfig {
                    copies: Some(2),
                    ..Default::default()
                },
            );
            cfg.peer_token = Some("peers".into());
            cfg.tokens = vec![TokenConfig {
                token: "acme-writes".into(),
                prefixes: vec!["acme/".into()],
                read: false,
                write: true,
                append_bytes_per_s: None,
            }];
        }
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        for (stream, copies) in [("acme/session-1", 3), ("scratch/tmp", 2), ("s", 3)] {
            let its = placed(stream, copies);
            for asked in 0..5 {
                let q = Control::Nodes {
                    stream: stream.into(),
                };
                let ControlResp::Nodes { nodes, .. } = mc.control(asked, &q).await.unwrap() else {
                    panic!("not the stream's nodes");
                };
                let ids: Vec<usize> = nodes.iter().map(|n| n.id as usize).collect();
                assert_eq!(ids, its, "{stream} as node {asked} has it");
                for n in &nodes {
                    // (a node's config does not say its own address: it is where it was asked)
                    let own = n.id as usize == asked;
                    let addr = if own {
                        String::new()
                    } else {
                        c.addrs[n.id as usize].to_string()
                    };
                    assert_eq!(
                        (&n.addr, n.domain.as_str()),
                        (&addr, DOMAINS[n.id as usize])
                    );
                }
                // the client's own view: indexes into the nodes it was given
                let got = mc.nodes_of(stream, asked).await.unwrap();
                let want: Vec<(usize, u32)> = its.iter().map(|&i| (i, i as u32)).collect();
                assert_eq!(got, want, "{stream} asked at {asked}");
            }
        }
        // a client given one node learns of the others from it
        let one = MeshClient::new(vec![c.addrs[4].clone()], "secret-token".into()).unwrap();
        let its = placed("s", 3);
        let got = one.nodes_of("s", 0).await.unwrap();
        assert_eq!(got.iter().map(|n| n.1 as usize).collect::<Vec<_>>(), its);
        for &(at, id) in &got {
            let s = status(&one, at).await;
            assert_eq!(s.node_id, id, "the node at index {at}");
        }
        assert_eq!(
            one.nodes_of("s", 0).await.unwrap(),
            got,
            "a node keeps its index"
        );
        // a token that only writes acme/ streams asks where they are, and nothing else
        let acme = MeshClient::new(c.addrs.clone(), "acme-writes".into()).unwrap();
        assert_eq!(acme.nodes_of("acme/session-1", 0).await.unwrap().len(), 3);
        let e = acme.nodes_of("other/session-1", 0).await.unwrap_err();
        assert!(format!("{e:#}").contains("forbidden"), "{e:#}");
        // no node up: an error, not an empty answer
        drop(nodes);
        let dead = cluster(1, &DOMAINS);
        let none = MeshClient::new(dead.addrs.clone(), "secret-token".into()).unwrap();
        assert!(none.nodes_of("s", 0).await.is_err());
    }

    /// Why: a stream on three nodes must lose nothing when one of them is down: a majority of
    /// its nodes still acknowledges, through any node of the cluster, and the node that was
    /// down is brought up to date by repair as in a cluster of three.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn with_one_of_its_nodes_down_a_stream_is_written_and_read_and_the_node_catches_up() {
        let c = cluster(5, &DOMAINS);
        let stream = "session-1";
        let its = placed(stream, 3);
        let other: Vec<usize> = (0..5).filter(|i| !its.contains(i)).collect();
        let mut nodes: Vec<Option<Arc<Node>>> = vec![];
        for i in 0..5 {
            // (the node requests for the stream try first is the one that is down)
            nodes.push(if i == its[0] {
                None
            } else {
                Some(start(&c, i).await)
            });
        }
        let mc = client(&c).await;
        for seq in 0..10 {
            let r = mc.append(other[0], &batch(stream, seq), 2).await.unwrap();
            assert_eq!((r.ack.copies, r.ack.nodes), (2, mask(&its[1..])));
        }
        let e = mc
            .append(other[1], &batch(stream, 10), 3)
            .await
            .unwrap_err();
        assert!(e.to_string().contains("unknown"), "{e}");
        for i in (0..5).filter(|&i| i != its[0]) {
            assert_eq!(read(&mc, i, stream).await, 11, "through node {i}");
        }
        let back = start(&c, its[0]).await;
        repair(&back).await;
        assert_eq!(held(&back, stream), 11);
        for i in other {
            assert_eq!(held(nodes[i].as_ref().unwrap(), stream), 0);
        }
    }

    /// Why: not every stream is worth three copies, and some are worth more: a class of
    /// streams names its own number, and its streams are on that many nodes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_class_s_streams_are_on_as_many_nodes_as_its_config_names() {
        let mut c = cluster(5, &DOMAINS);
        for cfg in &mut c.cfgs {
            let copies = |n| StreamConfig {
                copies: Some(n),
                ..Default::default()
            };
            cfg.streams.insert("scratch/*".into(), copies(2));
            cfg.streams.insert("ledger".into(), copies(5));
        }
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        for (stream, copies) in [("scratch/1", 2), ("ledger", 5), ("session-1", 3)] {
            let its = placed(stream, copies);
            let r = mc.append(0, &batch(stream, 0), copies as u8).await.unwrap();
            assert_eq!((r.ack.copies, r.ack.nodes), (copies as u8, mask(&its)));
            let on: Vec<usize> = (0..5).filter(|&i| held(&nodes[i], stream) == 1).collect();
            assert_eq!(mask(&on), mask(&its), "{stream}");
            // more copies than the stream has nodes cannot be had, and nothing is stored
            if copies < 5 {
                let e = mc.append(0, &batch(stream, 1), copies as u8 + 1).await;
                assert!(e.unwrap_err().to_string().contains("Rejected"));
            }
        }
        let mut bad = c.cfgs[0].clone();
        bad.data_dir = bad.data_dir.join("bad");
        let none = StreamConfig {
            copies: Some(0),
            ..Default::default()
        };
        bad.streams.insert("scratch/*".into(), none);
        let e = Node::open(bad).await.err().unwrap().to_string();
        assert!(e.contains("copies"), "{e}");
    }

    /// Why: a node stores a stream only if it is one of the stream's nodes, whoever hands it
    /// the batch: a peer whose list of nodes differs must not leave copies where no reader is
    /// served from and nothing would ever collect them (the Placement model in crates/models/src/mesh_b.rs, Confine).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_takes_nothing_of_a_stream_it_does_not_hold() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let stream = "session-1";
        let its = placed(stream, 3);
        let out = (0..5).find(|i| !its.contains(i)).unwrap();
        // a peer hands it a batch of the stream
        let conn = icecore_cluster::transport::connect(&c.addrs[out], Duration::from_secs(2))
            .await
            .unwrap();
        let hello = Hello {
            token: "secret-token".into(),
            node_id: Some(its[0] as u32),
            incarnation: None,
            protocol: None,
        };
        let t = Duration::from_secs(2);
        conn.call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
            .await
            .unwrap();
        let b = batch(stream, 0);
        let body = encode_replicate(its[0] as u32, &b);
        let f = conn.call(Kind::Replicate, body, t).await.unwrap();
        let ack = Ack::decode(f.body).unwrap();
        assert_eq!(
            (ack.status, ack.copies, ack.nodes),
            (AckStatus::Unknown, 0, 0)
        );
        // a peer passes it a client's append (it never passes one on again), and so does a
        // caller in its own process
        let f = conn
            .call(Kind::Append, encode_append(1, &b), t)
            .await
            .unwrap();
        assert_eq!(Ack::decode(f.body).unwrap().status, AckStatus::Unknown);
        assert_eq!(
            nodes[out].append(1, b.clone()).await.status,
            AckStatus::Unknown
        );
        // a peer asks it where the stream ends (a delete counts its writers): it answers
        // with what it holds, which is nothing
        let q = Control::CursorAt {
            stream: stream.into(),
            time_ms: u64::MAX,
        };
        let f = conn.call(Kind::Control, serde_json::to_vec(&q).unwrap().into(), t);
        let r: ControlResp = serde_json::from_slice(&f.await.unwrap().body).unwrap();
        assert!(matches!(r, ControlResp::Cursor { cursor: Some(c), .. } if c.is_empty()));
        // a peer passes it a client's read, a delete or a feed of the stream (the peer's
        // list of nodes says it holds the stream; its own does not): it says so, and does
        // not answer as if the stream were empty or deleted
        let read = Control::ReadCursor {
            stream: stream.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let by_time = Control::Read {
            stream: stream.into(),
            from_time_us: 0,
            limit: 10,
        };
        let (latest, delete) = (
            Control::Latest {
                stream: stream.into(),
            },
            Control::Delete {
                stream: stream.into(),
            },
        );
        for q in [read, by_time, latest, delete] {
            let f = conn.call(Kind::Control, serde_json::to_vec(&q).unwrap().into(), t);
            let e = f.await.unwrap_err().to_string();
            assert!(e.contains("is not this node's"), "{q:?}: {e}");
        }
        let feed = Subscribe {
            stream: stream.into(),
            cursor: vec![],
        };
        let feed = Bytes::from(serde_json::to_vec(&feed).unwrap());
        let mut rx = conn.subscribe(Kind::Subscribe, feed, 8).await.unwrap();
        let first = rx.recv().await.unwrap();
        assert_eq!(first.kind, Kind::Error, "{first:?}");
        assert_eq!(held(&nodes[out], stream), 0);
        for n in &nodes {
            assert_eq!(forwarded(n), 0);
        }
    }

    /// Why: a delete and a reader's position are asked of any node too. The delete must reach
    /// the stream's nodes, and a tenant's commit must still be checked against the stream's
    /// writers (a read-only token may store a position, and only one the stream can have).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delete_and_a_commit_through_a_node_that_does_not_hold_the_stream() {
        let mut c = cluster(5, &DOMAINS);
        for cfg in &mut c.cfgs {
            cfg.peer_token = Some("peers".into());
            cfg.tokens = vec![TokenConfig {
                token: "acme".into(),
                prefixes: vec!["acme/".into()],
                read: true,
                write: true,
                append_bytes_per_s: None,
            }];
        }
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = MeshClient::new(c.addrs.clone(), "acme".into()).unwrap();
        let stream = "acme/session-1";
        let its = placed(stream, 3);
        let out = (0..5).find(|i| !its.contains(i)).unwrap();
        for seq in 0..4 {
            mc.append(out, &batch(stream, seq), 3).await.unwrap();
        }
        let commit = |writer: &str, seq| Control::Commit {
            group: "g".into(),
            stream: stream.into(),
            cursor: vec![(writer.into(), 1, seq)],
            generation: 0,
        };
        let e = mc.control(out, &commit("nobody", 2)).await.unwrap_err();
        assert!(e.to_string().contains("names only writer logs"), "{e}");
        let ok = mc.control(out, &commit("w", 2)).await.unwrap();
        assert!(matches!(ok, ControlResp::Committed), "{ok:?}");
        let q = Control::Position {
            group: "g".into(),
            stream: stream.into(),
        };
        for (i, n) in nodes.iter().enumerate() {
            let mut got = mc.control(i, &q).await.unwrap();
            for _ in 0..50 {
                // (a commit is on a majority when it returns; repair takes it to the rest)
                if matches!(
                    &got,
                    ControlResp::Cursor {
                        cursor: Some(_),
                        ..
                    }
                ) {
                    break;
                }
                repair(n).await;
                got = mc.control(i, &q).await.unwrap();
            }
            let want = Some(vec![("w".to_string(), 1, 2)]);
            assert!(
                matches!(&got, ControlResp::Cursor { cursor, .. } if *cursor == want),
                "{got:?}"
            );
        }
        let d = Control::Delete {
            stream: stream.into(),
        };
        let epoch = mc.control(out, &d).await.unwrap().deleted().unwrap();
        assert_eq!(
            epoch, 2,
            "above the writer's epoch, which only its nodes know"
        );
        for n in &nodes {
            assert_eq!(held(n, stream), 0);
        }
        assert!(forwarded(&nodes[out]) >= 6, "{}", forwarded(&nodes[out]));
    }

    /// Why: a live tail is opened on whichever node the reader's client reaches. A node that
    /// does not hold the stream carries the feed of one that does, and says so when that
    /// node goes away, as a client is told by its connection closing when its own node does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_live_feed_of_a_stream_is_carried_by_a_node_that_does_not_hold_it() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let stream = "session-1";
        let its = placed(stream, 3);
        let out = (0..5).find(|i| !its.contains(i)).unwrap();
        for seq in 0..3 {
            mc.append(its[1], &batch(stream, seq), 3).await.unwrap();
        }
        async fn next(sub: &mut Tail) -> u64 {
            let next = tokio::time::timeout(Duration::from_secs(5), sub.next());
            let b = next.await.expect("the feed is late").unwrap().unwrap();
            b.id.first_seq
        }
        let mut replay = mc.tail(out, stream, vec![]).await.unwrap();
        let end = mc.end(its[1], stream).await.unwrap();
        let mut live = mc.tail(out, stream, end).await.unwrap();
        for seq in 0..3 {
            assert_eq!(next(&mut replay).await, seq);
        }
        mc.append(its[2], &batch(stream, 3), 3).await.unwrap();
        assert_eq!(next(&mut replay).await, 3);
        assert_eq!(next(&mut live).await, 3);
        assert_eq!(forwarded(&nodes[out]), 2);
    }

    /// Why: a feed of several streams is opened on whichever node the reader reaches,
    /// which holds only some of them. The others are carried for it by one of their nodes
    /// (crates/models/src/multirelay.rs): each from its live start, nothing of one after its
    /// remove is answered, the same again when it is added again, and when the node carrying
    /// it goes away the feed ends and says so, and its reader asks again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_feed_of_several_streams_carries_the_members_its_node_does_not_hold() {
        use icecore_node::node::Ident;
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let held = "session-1";
        let at = placed(held, 3)[0];
        let not = (0..64)
            .map(|i| format!("session-x{i}"))
            .find(|s| !placed(s, 3).contains(&at))
            .unwrap();
        let theirs = placed(&not, 3);
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let (changes, changes_rx) = tokio::sync::mpsc::channel(4);
        let change = |add: &[&str], remove: &[&str]| {
            let c = SubscribeMany {
                add: add.iter().map(|s| s.to_string()).collect(),
                remove: remove.iter().map(|s| s.to_string()).collect(),
            };
            Frame::new(
                Kind::SubscribeMany,
                7,
                serde_json::to_vec(&c).unwrap().into(),
            )
        };
        let local = nodes[at].local.clone();
        let first = change(&[held, &not], &[]);
        let feed = tokio::spawn(local.many_feed(first, Ident::Client, tx.into(), changes_rx));
        enum Got {
            Changed(FeedChanged),
            Push(String, u64),
            Error(String),
        }
        let mut next = async || {
            let f = tokio::time::timeout(Duration::from_secs(5), rx.recv());
            let f = f
                .await
                .expect("the feed is late")
                .expect("the feed is open");
            assert_eq!(f.req_id, 7);
            match f.kind {
                Kind::ControlResp => Got::Changed(serde_json::from_slice(&f.body).unwrap()),
                Kind::Push => {
                    let b = Batch::parse(f.body).unwrap();
                    Got::Push(b.id.log.stream.clone(), b.id.first_seq)
                }
                Kind::Error => Got::Error(String::from_utf8_lossy(&f.body).into()),
                k => panic!("{k:?}"),
            }
        };
        // (answered in parts: this node's members, then each node's that carries some)
        let mut added = vec![];
        while added.len() < 2 {
            let Got::Changed(done) = next().await else {
                panic!("a push before its member's answer")
            };
            assert_eq!(done.refused, [], "{done:?}");
            added.extend(done.added);
        }
        added.sort();
        assert_eq!(added, [held.to_string(), not.clone()]);
        mc.append(theirs[1], &batch(&not, 0), 3).await.unwrap();
        mc.append(at, &batch(held, 0), 3).await.unwrap();
        let mut got = vec![];
        for _ in 0..2 {
            let Got::Push(stream, seq) = next().await else {
                panic!("not a push")
            };
            got.push((stream, seq));
        }
        got.sort();
        assert_eq!(got, [(held.to_string(), 0), (not.clone(), 0)]);
        // removed: nothing of it after the answer
        changes.send(change(&[], &[&not])).await.unwrap();
        let Got::Changed(done) = next().await else {
            panic!("not an answer")
        };
        assert_eq!(done.removed, std::slice::from_ref(&not));
        mc.append(theirs[1], &batch(&not, 1), 3).await.unwrap();
        mc.append(at, &batch(held, 1), 3).await.unwrap();
        let Got::Push(stream, 1) = next().await else {
            panic!("not the next push")
        };
        assert_eq!(
            stream, held,
            "nothing of a member after its remove's answer"
        );
        // added again: from its live start then
        changes.send(change(&[&not], &[])).await.unwrap();
        let Got::Changed(done) = next().await else {
            panic!("not an answer")
        };
        assert_eq!(done.added, std::slice::from_ref(&not));
        mc.append(theirs[2], &batch(&not, 2), 3).await.unwrap();
        let Got::Push(stream, 2) = next().await else {
            panic!("not the next push")
        };
        assert_eq!(stream, not);
        // the node carrying it goes away: the feed ends, and says so
        nodes[theirs[0]].shutdown().await;
        let Got::Error(e) = next().await else {
            panic!("the feed went on")
        };
        assert!(e.contains("ended the feed"), "{e}");
        feed.await.unwrap();
    }

    /// Why: a reader follows a set of streams with one feed (`MeshClient::subscribe_many`,
    /// an earlier change): it is told what its feed's set is as each part of a change is answered, gets its
    /// members' batches, and when the feed ends (the node carrying a member gone) opens it
    /// again with that set on another node, and goes on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_follows_a_set_of_streams_and_opens_it_again_when_it_ends() {
        use icecore_cluster::client::Fed;
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let held = "session-1";
        let at = placed(held, 3)[0];
        let not = (0..64)
            .map(|i| format!("session-x{i}"))
            .find(|s| !placed(s, 3).contains(&at))
            .unwrap();
        let theirs = placed(&not, 3);
        let set = |s: &[&str]| {
            (s.iter().map(|s| s.to_string())).collect::<std::collections::BTreeSet<_>>()
        };
        let mut many = mc
            .subscribe_many(at, &[held.into(), not.clone()])
            .await
            .unwrap();
        async fn next(many: &mut icecore_cluster::client::Many) -> Fed {
            let f = tokio::time::timeout(Duration::from_secs(5), many.next());
            f.await
                .expect("the feed is late")
                .expect("the feed is open")
                .unwrap()
        }
        while many.members() != &set(&[held, &not]) {
            assert!(matches!(next(&mut many).await, Fed::Changed(_)));
        }
        mc.append(theirs[1], &batch(&not, 0), 3).await.unwrap();
        let Fed::Batch(b) = next(&mut many).await else {
            panic!("not a batch")
        };
        assert_eq!(b.id.log.stream, not);
        many.change(&[], &[held.into()]).await.unwrap();
        while many.members() != &set(&[&not]) {
            assert!(matches!(next(&mut many).await, Fed::Changed(_)));
        }
        // the node carrying a member gone: the feed ends, and says why
        nodes[theirs[0]].shutdown().await;
        let f = tokio::time::timeout(Duration::from_secs(5), many.next());
        let ended = f.await.unwrap().expect("its end").unwrap_err();
        assert!(ended.to_string().contains("ended the feed"), "{ended}");
        // opened again with its set, elsewhere: it goes on
        let members: Vec<String> = many.members().iter().cloned().collect();
        let mut many = mc.subscribe_many(theirs[1], &members).await.unwrap();
        while many.members() != &set(&[&not]) {
            assert!(matches!(next(&mut many).await, Fed::Changed(_)));
        }
        mc.append(theirs[1], &batch(&not, 1), 2).await.unwrap();
        let Fed::Batch(b) = next(&mut many).await else {
            panic!("not a batch")
        };
        assert_eq!(
            (b.id.log.stream.as_str(), b.id.first_seq),
            (not.as_str(), 1)
        );
    }

    /// Why: the SDK opens a feed of several streams (`Client::subscribe_many`) as it opens
    /// a tail: on the first stream's preferred node, the next when that one is down, and none
    /// with every node down, which it says.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_sdk_follows_a_set_of_streams_past_a_node_that_is_down() {
        use icecore_cluster::client::Fed;
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let sdk = icecore_client::Client::connect(&addrs, "secret-token").unwrap();
        let stream = "session-1";
        let preferred = (xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % 5) as usize;
        nodes[preferred].shutdown().await;
        let mut many = sdk.subscribe_many(&[stream.into()]).await.unwrap();
        let next = async |many: &mut icecore_cluster::client::Many| {
            let f = tokio::time::timeout(Duration::from_secs(5), many.next());
            f.await
                .expect("the feed is late")
                .expect("the feed is open")
                .unwrap()
        };
        while many.members().is_empty() {
            assert!(matches!(next(&mut many).await, Fed::Changed(_)));
        }
        let up = placed(stream, 3)
            .into_iter()
            .find(|n| *n != preferred)
            .unwrap();
        mc.append(up, &batch(stream, 0), 2).await.unwrap();
        let Fed::Batch(b) = next(&mut many).await else {
            panic!("not a batch")
        };
        assert_eq!(b.id.log.stream, stream);
        // every node down: no node takes it, and it says so
        for n in &nodes {
            n.shutdown().await;
        }
        let e = sdk
            .subscribe_many(&[stream.into()])
            .await
            .err()
            .expect("refused");
        assert!(e.to_string().contains("no node took the feed"), "{e}");
    }

    /// Why: the edges of a feed of several streams carried by other nodes: a member none
    /// of whose nodes is up is refused with why, not waited on; a remove of a stream it never
    /// carried is answered at once; and a reader gone, or its changes closed, end the feed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_edges_of_a_feed_of_several_streams_carried_by_other_nodes() {
        use icecore_node::node::Ident;
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let at = 0;
        let not_here = |prefix: &'static str| {
            (0..64)
                .map(move |i| format!("{prefix}{i}"))
                .filter(|s| !placed(s, 3).contains(&at))
        };
        let down = not_here("session-x").next().unwrap();
        let left = (1..5).find(|n| !placed(&down, 3).contains(n)).unwrap();
        let up = not_here("session-y")
            .find(|s| placed(s, 3).contains(&left))
            .unwrap();
        for n in placed(&down, 3) {
            nodes[n].shutdown().await;
        }
        let local = nodes[at].local.clone();
        let change = |add: &[&str], remove: &[&str]| {
            let c = SubscribeMany {
                add: add.iter().map(|s| s.to_string()).collect(),
                remove: remove.iter().map(|s| s.to_string()).collect(),
            };
            Frame::new(
                Kind::SubscribeMany,
                7,
                serde_json::to_vec(&c).unwrap().into(),
            )
        };
        let answer = async |rx: &mut tokio::sync::mpsc::Receiver<Frame>| {
            let f = tokio::time::timeout(Duration::from_secs(10), rx.recv());
            let f = f
                .await
                .expect("the feed is late")
                .expect("the feed is open");
            assert_eq!(f.kind, Kind::ControlResp, "{f:?}");
            serde_json::from_slice::<FeedChanged>(&f.body).unwrap()
        };
        // every node of a member down: refused, with why
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let (changes, changes_rx) = tokio::sync::mpsc::channel(4);
        let first = change(&[&down], &[]);
        let feed = tokio::spawn(local.clone().many_feed(
            first,
            Ident::Client,
            tx.into(),
            changes_rx,
        ));
        let done = answer(&mut rx).await;
        assert_eq!(done.refused.len(), 1, "{done:?}");
        assert!(done.refused[0].1.contains("none of"), "{done:?}");
        // a remove of a stream it never carried: answered at once
        changes.send(change(&[], &[&up])).await.unwrap();
        assert_eq!(answer(&mut rx).await.removed, std::slice::from_ref(&up));
        // the changes closed: the feed ends
        drop(changes);
        tokio::time::timeout(Duration::from_secs(5), feed)
            .await
            .unwrap()
            .unwrap();
        // the reader gone while the relay passes a push on (it reads nothing: room for one):
        // the feed ends, and the relay with it
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (_changes, changes_rx) = tokio::sync::mpsc::channel(4);
        let first = change(&[&up], &[]);
        let feed = tokio::spawn(local.many_feed(first, Ident::Client, tx.into(), changes_rx));
        assert_eq!(answer(&mut rx).await.added, std::slice::from_ref(&up));
        let mc = client(&c).await;
        for seq in 0..3 {
            mc.append(left, &batch(&up, seq), 1).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(rx);
        tokio::time::timeout(Duration::from_secs(5), feed)
            .await
            .unwrap()
            .unwrap();
    }

    /// Why: the stream's first node may be up and unable to store (its disk failed: it
    /// answers that the outcome is unknown). A node that passes an append on must then try
    /// the stream's next node, as a client that asked the stream's nodes itself would.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_append_passed_on_goes_to_the_stream_s_next_node_when_its_first_cannot_store() {
        let mut c = cluster(5, &DOMAINS);
        let stream = "session-1";
        let its = placed(stream, 3);
        let out = (0..5).find(|i| !its.contains(i)).unwrap();
        c.cfgs[its[0]].storage_failpoints.fail_data_sync_after = Some(0);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        // (asked of one node only: the client's own failover is not what is tested)
        let f = mc
            .call(out, Kind::Append, encode_append(2, &batch(stream, 0)))
            .await;
        let ack = Ack::decode(f.unwrap().body).unwrap();
        assert_eq!(
            (ack.status, ack.nodes),
            (AckStatus::Ok, mask(&its[1..])),
            "{ack:?}"
        );
    }

    /// Why: a tenant's token is checked by the node the tenant asks, and a request passed on
    /// arrives at the stream's node as a peer's, which may do anything. So everything a
    /// token is refused must be refused before the request is passed on: another tenant's
    /// streams, a batch that does not parse (its stream cannot be checked), and appends over
    /// the token's rate.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tenant_s_token_is_checked_before_its_request_is_passed_on() {
        let mut c = cluster(5, &DOMAINS);
        for cfg in &mut c.cfgs {
            cfg.peer_token = Some("peers".into());
            cfg.tokens = vec![TokenConfig {
                token: "acme".into(),
                prefixes: vec!["acme/".into()],
                read: true,
                write: true,
                append_bytes_per_s: Some(10),
            }];
        }
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = MeshClient::new(c.addrs.clone(), "acme".into()).unwrap();
        let other = "other/session-1";
        let out = (0..5).find(|i| !placed(other, 3).contains(i)).unwrap();
        let ack = |f: anyhow::Result<Frame>| Ack::decode(f.unwrap().body).unwrap();
        let refused = ack(mc
            .call(out, Kind::Append, encode_append(1, &batch(other, 0)))
            .await);
        assert_eq!(refused.status, AckStatus::Rejected);
        let read = Control::ReadCursor {
            stream: other.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let e = mc.control(out, &read).await.unwrap_err().to_string();
        assert!(e.contains("forbidden"), "{e}");
        let e = mc.tail(out, other, vec![]).await.err().unwrap();
        assert!(e.to_string().contains("forbidden"), "{e}");
        // a batch that names a stream of the tenant's and does not parse
        let own = "acme/session-1";
        let out = (0..5).find(|i| !placed(own, 3).contains(i)).unwrap();
        let mut broken = batch(own, 0).to_vec();
        let last = broken.len() - 1;
        broken[last] ^= 1;
        let broken = ack(mc
            .call(out, Kind::Append, encode_append(1, &broken.into()))
            .await);
        assert_eq!(broken.status, AckStatus::Rejected);
        // the rate: 10 bytes a second, and two batches of a kilobyte at once. The first goes on
        // the second of rate an idle token saves up, and leaves the next owing a hundred: over
        // the rate however far apart the two arrive (at 1100 a second, a loaded runner's
        // arrivals 0.4 s apart put the second within it)
        let big = |writer: &str| {
            let log = LogId {
                stream: own.into(),
                writer: writer.into(),
                epoch: 1,
            };
            encode_append(
                1,
                &Batch::encode(&log, 0, &[(0, &[7u8; 1000][..])]).unwrap(),
            )
        };
        let (a, b) = tokio::join!(
            mc.call(out, Kind::Append, big("w1")),
            mc.call(out, Kind::Append, big("w2"))
        );
        let (a, b) = (ack(a), ack(b));
        assert!(a.is_success() != b.is_success(), "{a:?} {b:?}");
        let over = if a.is_success() { b } else { a };
        assert_eq!(
            (over.status, over.copies),
            (AckStatus::Unknown, 0),
            "over its rate"
        );
        assert_eq!(
            forwarded(&nodes[out]),
            1,
            "only what the token may do is passed on"
        );
    }

    /// A TCP proxy to a node that counts the connections through it and cuts them on demand.
    struct Gate {
        addr: String,
        live: Arc<AtomicU64>,
        cut: Arc<tokio::sync::Notify>,
    }

    async fn gate(to: std::net::SocketAddr) -> Gate {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let g = Gate {
            addr: format!("tcp://{}", l.local_addr().unwrap()),
            live: Default::default(),
            cut: Default::default(),
        };
        let (live, cut) = (g.live.clone(), g.cut.clone());
        tokio::spawn(async move {
            while let Ok((mut a, _)) = l.accept().await {
                let (live, cut) = (live.clone(), cut.clone());
                tokio::spawn(async move {
                    let Ok(mut b) = tokio::net::TcpStream::connect(to).await else {
                        return;
                    };
                    live.fetch_add(1, Ordering::Relaxed);
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut a, &mut b) => {}
                        _ = cut.notified() => {}
                    }
                    live.fetch_sub(1, Ordering::Relaxed);
                });
            }
        });
        g
    }

    /// Why: a node that carries a feed for a client holds a connection, and a task on the
    /// stream's node, for it. Both must go when the client does, or readers that come and go
    /// leave them behind for good; and when the stream's node ends the feed, the client must
    /// be told, as its connection closing tells it when its own node does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_feed_carried_for_a_client_ends_with_the_client_and_with_the_stream_s_node() {
        let mut c = cluster(5, &DOMAINS);
        let stream = "session-1";
        let its = placed(stream, 3);
        let out = (0..5).find(|i| !its.contains(i)).unwrap();
        // the node's connections to the stream's first node go through the gate
        let gate = gate(c.cfgs[its[0]].listen_tcp.unwrap()).await;
        let peer = |p: &&mut PeerConfig| p.id as usize == its[0];
        c.cfgs[out].peers.iter_mut().find(peer).unwrap().addr = gate.addr.clone();
        for i in 0..5 {
            start(&c, i).await;
        }
        let live = || gate.live.load(Ordering::Relaxed);
        let mc = client(&c).await;
        mc.append(its[1], &batch(stream, 0), 3).await.unwrap();
        let mut sub = mc.tail(out, stream, vec![]).await.unwrap();
        assert_eq!(sub.next().await.unwrap().unwrap().id.first_seq, 0);
        assert_eq!(live(), 1, "the feed's own connection");
        drop((sub, mc));
        for _ in 0..100 {
            if live() > 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        assert_eq!(
            live(),
            0,
            "the client is gone and its feed is still carried"
        );
        let mc = client(&c).await;
        let mut sub = mc.tail(out, stream, vec![]).await.unwrap();
        assert_eq!(sub.next().await.unwrap().unwrap().id.first_seq, 0);
        gate.cut.notify_waiters();
        let end = tokio::time::timeout(Duration::from_secs(5), sub.next()).await;
        let e = end.expect("the client is not told").unwrap().unwrap_err();
        assert!(e.to_string().contains("ended the feed"), "{e}");
        assert!(sub.next().await.is_none(), "told once");
    }

    /// Why: with none of a stream's nodes reachable, a node that does not hold the stream has
    /// nothing to answer with. It must say so (an append's outcome is then unknown, and the
    /// client asks again), not answer as if the stream were empty.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn with_none_of_a_stream_s_nodes_up_another_node_says_so() {
        let c = cluster(5, &DOMAINS);
        let stream = "session-1";
        let its = placed(stream, 3);
        let other: Vec<usize> = (0..5).filter(|i| !its.contains(i)).collect();
        for &i in &other {
            start(&c, i).await;
        }
        let mc = client(&c).await;
        let q = Control::ReadCursor {
            stream: stream.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let e = mc.control(other[0], &q).await.unwrap_err().to_string();
        assert!(
            e.contains("none of stream \"session-1\"'s nodes answered"),
            "{e}"
        );
        let e = mc.tail(other[1], stream, vec![]).await.err().unwrap();
        assert!(e.to_string().contains("took the feed"), "{e}");
        let e = mc.append(other[0], &batch(stream, 0), 1).await.unwrap_err();
        assert!(e.to_string().contains("unknown"), "{e}");
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// A client appends the stream's next batch through a node, asking for copies.
        Append(usize, usize, u8),
        Repair(usize),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let op = prop_oneof![
            4 => (0usize..4, 0usize..5, 1u8..4).prop_map(|(s, n, c)| Op::Append(s, n, c)),
            1 => (0usize..5).prop_map(Op::Repair),
        ];
        proptest::collection::vec(op, 1..40)
    }

    fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = cluster(5, &DOMAINS);
            let mut nodes = vec![];
            for i in 0..5 {
                nodes.push(start(&c, i).await);
            }
            let mc = client(&c).await;
            let streams = ["s0", "s1", "tenant/s2", "tenant/s3"];
            // the reference (the Placement model in crates/models/src/mesh_b.rs): what was acknowledged of each stream
            let mut acked = [0u64; 4];
            for op in ops {
                match op {
                    Op::Append(s, node, copies) => {
                        let its = placed(streams[s], 3);
                        let r = mc.append(node, &batch(streams[s], acked[s]), copies).await;
                        let r = r.map_err(|e| TestCaseError::fail(e.to_string()))?;
                        prop_assert!(r.ack.copies >= copies, "{:?}", r);
                        // (its copies are on the stream's nodes: AckedOnItsNodes)
                        prop_assert_eq!(r.ack.nodes & !mask(&its), 0, "{:?}", r);
                        prop_assert!(r.ack.nodes.count_ones() >= copies as u32, "{:?}", r);
                        // the node that accepted it holds it when the append returns: the one
                        // asked, or the stream's first if that one does not hold the stream
                        let by = if its.contains(&node) { node } else { its[0] };
                        let id = Batch::parse(batch(streams[s], acked[s])).unwrap().id;
                        prop_assert!(nodes[by].local.store.get(&id).is_some(), "node {}", by);
                        acked[s] += 1;
                    }
                    Op::Repair(node) => repair(&nodes[node]).await,
                }
                for stream in streams {
                    let its = placed(stream, 3);
                    for (i, n) in nodes.iter().enumerate() {
                        // (no other node stores anything of it: Confined)
                        prop_assert!(its.contains(&i) || held(n, stream) == 0);
                    }
                }
            }
            for n in &nodes {
                repair(n).await;
            }
            for (s, stream) in streams.iter().enumerate() {
                for (i, n) in nodes.iter().enumerate() {
                    let want = if placed(stream, 3).contains(&i) {
                        acked[s]
                    } else {
                        0
                    };
                    prop_assert_eq!(held(n, stream) as u64, want);
                    prop_assert_eq!(read(&mc, i, stream).await as u64, acked[s]);
                }
            }
            Ok(())
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 12, ..ProptestConfig::default() })]
        /// Why: whatever clients append through whichever nodes, and whenever repair runs, a
        /// stream's batches are on its nodes and nowhere else, and every node serves them all
        /// (the invariants of the Placement model in crates/models/src/mesh_b.rs, over its appends and repairs; its
        /// crashes and lost disks are the model's alone).
        #[test]
        fn streams_stay_on_their_nodes_whatever_is_appended_where(ops in ops()) {
            run(ops)?;
        }
    }
}

mod props_move {
    use super::*;
    use icecore_cluster::node::StreamConfig;
    use icecore_cluster::placement::nodes_of;
    use icecore_cluster::proto::{PLACEMENT_SCHEME, Rules};

    const DOMAINS: [&str; 5] = ["a", "b", "c", "d", "e"];

    /// Five nodes; `first` of them have only each other in their configs (the cluster before
    /// it grew), the others have all five.
    fn grown(first: u32) -> Cluster {
        let mut c = cluster(5, &DOMAINS);
        for cfg in c.cfgs.iter_mut().filter(|cfg| cfg.id < first) {
            cfg.peers.retain(|p| p.id < first);
        }
        c
    }

    /// A list of the cluster's nodes with these ids.
    fn list(c: &Cluster, ids: &[u32]) -> Vec<Member> {
        let member = |&id: &u32| Member {
            id,
            domain: DOMAINS[id as usize].into(),
            addr: c.addrs[id as usize].to_string(),
        };
        ids.iter().map(member).collect()
    }

    /// How a list places streams: `target` nodes each, but for the classes named.
    fn rules(target: u8, classes: &[(&str, u8)]) -> Rules {
        Rules {
            scheme: PLACEMENT_SCHEME,
            target_copies: target,
            copies: classes.iter().map(|(k, c)| (k.to_string(), *c)).collect(),
        }
    }

    /// The ids of the nodes `stream` is on, as node `asked` has it.
    async fn where_is(mc: &MeshClient, asked: usize, stream: &str) -> Vec<u32> {
        let its = mc.nodes_of(stream, asked).await.unwrap();
        its.into_iter().map(|n| n.1).collect()
    }

    /// Why: how many nodes a stream is on came from each node's own config, and nothing
    /// checked the configs against each other: nodes that differed stored a stream in
    /// different places, and appends through them were not acknowledged. The list says it
    /// now, so the nodes agree once they go by one list. A list of a placement scheme a node
    /// does not know must be refused whole: a node that went by its nodes and placed streams
    /// its own way would store them where no reader looks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_list_says_how_many_nodes_a_stream_is_on_whatever_each_node_s_config_says() {
        let mut c = cluster(5, &DOMAINS);
        // node 4's config gives scratch/ streams two nodes, and every stream else four
        c.cfgs[4].target_copies = 4;
        let two = StreamConfig {
            copies: Some(2),
            ..Default::default()
        };
        c.cfgs[4].streams.insert("scratch/*".into(), two);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let all = [0, 1, 2, 3, 4];
        let on = |stream: &str, copies: usize| -> Vec<u32> {
            let nodes: Vec<(u32, &str)> = all.iter().map(|&i| (i, DOMAINS[i as usize])).collect();
            nodes_of(stream, &nodes, copies)
        };
        // by their configs they disagree
        assert_eq!(where_is(&mc, 0, "scratch/a").await, on("scratch/a", 3));
        assert_eq!(where_is(&mc, 4, "scratch/a").await, on("scratch/a", 2));
        assert_eq!(where_is(&mc, 4, "s").await, on("s", 4));
        // a list every node goes by: three nodes, two for scratch/, one for a stream named
        let by = rules(3, &[("scratch/*", 2), ("scratch/one", 1)]);
        for n in &nodes {
            assert!(n.adopt_list(1, list(&c, &all), by.clone()).await.unwrap());
        }
        for asked in 0..5 {
            let q = mc.control(asked, &Control::Placement).await.unwrap();
            let want = list(&c, &all);
            assert!(
                matches!(&q, ControlResp::Placement { version: 1, nodes, rules, .. } if *nodes == want && *rules == by),
                "{q:?}"
            );
            for (stream, copies) in [("scratch/a", 2), ("scratch/one", 1), ("s", 3), ("__x", 5)] {
                let want = match stream.starts_with("__") {
                    true => vec![], // (the nodes' own streams are on every node, whatever a class says)
                    false => on(stream, copies),
                };
                let mut got = where_is(&mc, asked, stream).await;
                if want.is_empty() {
                    got.sort();
                    assert_eq!(got, all, "{stream} as node {asked} has it");
                } else {
                    assert_eq!(got, want, "{stream} as node {asked} has it");
                }
            }
        }
        // a list that keeps the nodes and changes the copies is a newer list like any other
        for n in &nodes {
            assert!(
                n.adopt_list(2, list(&c, &all), rules(4, &[]))
                    .await
                    .unwrap()
            );
            assert!(
                !n.adopt_list(2, list(&c, &all), rules(4, &[]))
                    .await
                    .unwrap(),
                "again"
            );
        }
        assert_eq!(where_is(&mc, 2, "scratch/a").await, on("scratch/a", 4));
        // the nodes' own records go by the list too: a reader's position is handed to as
        // many nodes as a stream has (repair takes it to the rest, and none ran here)
        let cursor: icecore_cluster::store::Cursor = Default::default();
        nodes[0]
            .commit_position("readers", "s", &cursor)
            .await
            .unwrap();
        let has = || (nodes.iter()).filter(|n| n.local.position("readers", "s").is_some());
        for _ in 0..100 {
            if has().count() >= 4 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(has().count(), 4, "target_copies of the list");
        // lists a node cannot go by change nothing: a scheme it does not know, no copies
        let n = &nodes[0];
        let mut unknown = rules(3, &[]);
        unknown.scheme = PLACEMENT_SCHEME + 1;
        let e = n
            .adopt_list(3, list(&c, &all), unknown.clone())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("placement scheme 2"), "{e}");
        let place = Control::Place {
            version: 3,
            nodes: list(&c, &all),
            rules: unknown,
        };
        let e = mc.control(0, &place).await.unwrap_err().to_string();
        assert!(
            e.contains("placement scheme 2"),
            "the operator is told: {e}"
        );
        for none in [rules(0, &[]), rules(3, &[("scratch/*", 0)])] {
            let e = n.adopt_list(3, list(&c, &all), none).await.unwrap_err();
            assert!(e.to_string().contains("0 copies"), "{e}");
        }
        assert_eq!(n.placement().0, 2);
        assert_eq!(where_is(&mc, 0, "scratch/a").await, on("scratch/a", 4));
        // `adopt` keeps how the node's list places streams
        assert!(n.adopt(3, list(&c, &all[..4])).await.unwrap());
        assert_eq!(where_is(&mc, 0, "s").await.len(), 4);
        // two lists of one version that differ only in the copies: every node ends on the
        // same one, whichever it saw first
        let (a, b) = (rules(3, &[("x/*", 1)]), rules(3, &[("x/*", 2)]));
        let mut ends = vec![];
        for (n, order) in nodes[1..3].iter().zip([[&a, &b], [&b, &a]]) {
            for by in order {
                let _ = n.adopt_list(9, list(&c, &all), by.clone()).await.unwrap();
            }
            ends.push(
                where_is(&mc, n.local.status().node_id as usize, "x/1")
                    .await
                    .len(),
            );
        }
        assert_eq!(ends[0], ends[1], "the same list on both");
        // the list a node went by is the one it starts with, copies and all
        let mut cfg = c.cfgs[0].clone();
        cfg.data_dir = cfg.data_dir.join("restarted");
        {
            let n = Node::open(cfg.clone()).await.unwrap();
            assert_eq!(n.rules(), rules(3, &[]), "its config's");
            assert!(n.adopt_list(1, list(&c, &all), a.clone()).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(100)).await; // WAL thread releases lock
        let n = Node::open(cfg).await.unwrap();
        assert_eq!((n.placement().0, n.rules()), (1, a), "from placement.json");
    }

    /// Why: a node that takes a stream, or comes back after a restart, gets what it lacks by
    /// repair. It stored each fetched batch and waited for its fsync before the next: a move
    /// of 40,000 small batches took 7 s that takes 1.6 s when a page goes to the log together
    /// (bench/mesh-options). Each batch is still durable before the pass counts it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn repair_stores_a_fetched_page_in_a_few_fsyncs_not_one_for_each_batch() {
        let c = cluster(2, &["a", "b"]);
        let n1 = start(&c, 1).await;
        for seq in 0..300 {
            assert!(n1.append(1, batch("s", seq)).await.is_success());
        }
        let n0 = start(&c, 0).await;
        let before = n0.local.status().fsyncs;
        let (fetched, errors) = n0.repair_pass().await;
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(fetched, 300);
        let fsyncs = n0.local.status().fsyncs - before;
        // (how many share an fsync is timing: far fewer than one each is the claim)
        assert!(fsyncs < 100, "{fsyncs} fsyncs for 300 batches of one page");
        // all of it is there, in order, and durable: a second pass finds nothing to fetch
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let f = n0.local.store.frontier(&log);
        assert_eq!((f.contiguous, f.high), (300, 300));
        assert_eq!(n0.repair_pass().await, (0, vec![]));
    }

    /// Why: a node that leaves a stream handed each batch over and waited for its node to
    /// fsync it before the next. Whether a move took 1.6 s or 7 s then depended on whether
    /// the stream's new node had pulled the stream before the leaving node pushed it. The
    /// push sends what a node lacks several batches at a time, which that node's log commits
    /// together.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_hand_off_sends_what_a_node_lacks_in_a_few_fsyncs_not_one_for_each_batch() {
        let mut c = grown(3);
        let all = [0, 1, 2, 3, 4];
        // a stream that one of the three leaves and one of the two takes
        let stream = (0..)
            .map(|s| format!("session-{s}"))
            .find(|s| placed(s, &all).iter().filter(|&&n| n > 2).count() == 1)
            .unwrap();
        let its = placed(&stream, &all);
        let (leaver, taker) = (
            (0..3).find(|n| !its.contains(n)).unwrap(),
            *its.iter().find(|&&n| n > 2).unwrap(),
        );
        // the taker's syncs can be held where they are; the leaver waits for its answers
        // for as long as the test holds them
        let hold = std::sync::Arc::new(std::sync::Mutex::new(()));
        c.cfgs[taker].storage_failpoints.hold_data_sync = Some(hold.clone());
        c.cfgs[leaver].rpc_timeout_ms = 30_000;
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        for seq in 0..300 {
            mc.append(leaver, &batch(&stream, seq), 3).await.unwrap();
        }
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &all)).await.unwrap());
        }
        // (no repair pass ran on the node that takes the stream: all of it is pushed)
        let before = nodes[taker].local.status().fsyncs;
        // with the taker's first sync held, the batches the leaver sends meanwhile wait in the
        // taker's memory: several at once, not one that waits for its fsync before the next
        // (how many share an fsync once it is let go is timing: that they are sent together
        // is not)
        let held_syncs = hold.lock().unwrap();
        let (leaver_node, taker_node) = (nodes[leaver].clone(), nodes[taker].clone());
        let handed = tokio::spawn(async move { leaver_node.hand_off().await });
        let one = batch(&stream, 0).len();
        let t = std::time::Instant::now();
        while taker_node.local.admitted_bytes().1 < 16 * one {
            assert!(
                t.elapsed() < Duration::from_secs(20),
                "{} bytes of batches waiting at the taker: one at a time",
                taker_node.local.admitted_bytes().1
            );
            std::thread::sleep(Duration::from_millis(5)); // (the guard stays: no await)
        }
        drop(held_syncs);
        let (_, errors) = handed.await.unwrap();
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(held(&nodes[taker], &stream), 300);
        let fsyncs = nodes[taker].local.status().fsyncs - before;
        // (the batches that waited were committed together)
        assert!(fsyncs < 300, "{fsyncs} fsyncs for 300 batches handed over");
    }

    /// Why: every node followed every peer's log again from its start after every change of
    /// the list: the cluster's whole log read once more per node, to find what the list gave
    /// the node. Nodes added to a cluster give the nodes already there nothing, so those
    /// keep their place in their peers' logs; a node the list does give streams to (a node
    /// taken out leaves its streams to the others) still starts over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_added_do_not_make_the_others_follow_their_peers_from_the_start_again() {
        let c = grown(3);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let streams: Vec<String> = (0..8).map(|s| format!("session-{s}")).collect();
        for stream in &streams {
            for seq in 0..4 {
                mc.append(seq as usize % 3, &batch(stream, seq), 3)
                    .await
                    .unwrap();
            }
        }
        for n in &nodes[..3] {
            assert_eq!(n.repair_pass().await.1, Vec::<String>::new());
        }
        let at = |n: &Node| [0, 1, 2].map(|p| n.local.store.peer(p));
        let before: Vec<_> = nodes[..3].iter().map(|n| at(n)).collect();
        assert!(
            before[0][1].is_some_and(|p| p.1 > 0),
            "node 0 follows node 1: {before:?}"
        );
        // two nodes added: the three keep their places, and the streams still move whole
        let all = [0, 1, 2, 3, 4];
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &all)).await.unwrap());
        }
        let after: Vec<_> = nodes[..3].iter().map(|n| at(n)).collect();
        assert_eq!(
            after, before,
            "the nodes that were there start nowhere again"
        );
        settle(&nodes).await;
        for stream in &streams {
            for (i, n) in nodes.iter().enumerate() {
                let want = if placed(stream, &all).contains(&i) {
                    4
                } else {
                    0
                };
                assert_eq!(held(n, stream), want, "{stream} on node {i}");
            }
        }
        // a node taken out: its streams go to the others, which look for them from the start
        // of every peer's log, the one taken out too (it may be back in the next list)
        let rest = [0, 1, 2, 3];
        let before: Vec<_> = nodes[..3].iter().map(|n| at(n)).collect();
        for n in &nodes {
            assert!(n.adopt(2, list(&c, &rest)).await.unwrap());
        }
        for (n, before) in nodes[..3].iter().zip(&before) {
            let me = n.local.status().node_id as usize;
            for p in (0..5).filter(|&p| p != me) {
                assert_eq!(
                    n.local.store.peer(p as u32),
                    None,
                    "was {:?}",
                    before.get(p)
                );
            }
        }
        settle(&nodes).await;
        for stream in &streams {
            for (i, n) in nodes.iter().enumerate() {
                let want = if placed(stream, &rest).contains(&i) {
                    4
                } else {
                    0
                };
                assert_eq!(held(n, stream), want, "{stream} on node {i} of four");
            }
        }
    }

    /// The nodes of `stream` under a list of these ids, three copies.
    fn placed(stream: &str, ids: &[u32]) -> Vec<usize> {
        let nodes: Vec<(u32, &str)> = ids.iter().map(|&i| (i, DOMAINS[i as usize])).collect();
        (nodes_of(stream, &nodes, 3).into_iter())
            .map(|id| id as usize)
            .collect()
    }

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    /// The batches of `stream` in the node's own store: read to the end (a writer's batches
    /// come in its order, whatever order they reached the node in, so over several reads).
    fn held(n: &Node, stream: &str) -> usize {
        let (mut cursor, mut total) = (Default::default(), 0);
        loop {
            let (batches, next) = n.local.store.read_cursor(stream, &cursor, 1 << 20).unwrap();
            if batches.is_empty() {
                return total;
            }
            (cursor, total) = (next, total + batches.len());
        }
    }

    /// The batches of `stream` a cursor reads through `node`, to the end: an empty answer, or
    /// one refused as saying nothing more for a node new to the stream or one that passed it on
    /// (`gained_unheard`, `own_end`), which a reader takes for "not caught up yet".
    async fn read(mc: &MeshClient, node: usize, stream: &str) -> usize {
        let (mut cursor, mut total) = (std::collections::BTreeMap::new(), 0);
        loop {
            let c = Control::ReadCursor {
                stream: stream.into(),
                cursor: (cursor.iter())
                    .map(|((w, e), s): (&(String, u64), &u64)| (w.clone(), *e, *s))
                    .collect(),
                max_bytes: 1 << 20,
                times: false,
            };
            let body = Bytes::from(serde_json::to_vec(&c).unwrap());
            let f = match mc.call(node, Kind::Control, body).await {
                Err(e) if format!("{e:#}").contains("says nothing") => return total,
                f => f.unwrap(),
            };
            if f.body.is_empty() {
                return total;
            }
            let mut body = &f.body[..];
            while body.len() >= 4 {
                let len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
                let b = Batch::parse(f.body.slice_ref(&body[4..4 + len])).unwrap();
                cursor.insert((b.id.log.writer.clone(), b.id.log.epoch), b.end_seq());
                body = &body[4 + len..];
                total += 1;
            }
        }
    }

    fn metric(n: &Node, name: &str) -> u64 {
        let m = n.local.metrics();
        let line = m.lines().find(|l| l.split(' ').next() == Some(name));
        let line = line.unwrap_or_else(|| panic!("no {name} in {m}"));
        line.rsplit(' ').next().unwrap().parse().unwrap()
    }

    /// Repair and hand-off on every node, until a round moves nothing.
    async fn settle(nodes: &[Arc<Node>]) {
        for _ in 0..40 {
            let mut moved = 0;
            for n in nodes {
                let (fetched, errors) = n.repair_pass().await;
                let (gave, late) = n.hand_off().await;
                moved += fetched + gave + (errors.len() + late.len()) as u64;
            }
            if moved == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the cluster does not settle");
    }

    /// Why: a cluster gains room only if the nodes added to it take streams from the others,
    /// and those then give them up. Nothing acknowledged may be lost or become unreadable on
    /// the way, through any node, while clients go on writing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cluster_grown_from_three_nodes_to_five_moves_its_streams_and_loses_none() {
        let c = grown(3);
        let mut nodes = vec![];
        for i in 0..3 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let streams: Vec<String> = (0..8).map(|s| format!("session-{s}")).collect();
        for stream in &streams {
            for seq in 0..6 {
                let r = mc
                    .append(seq as usize % 3, &batch(stream, seq), 3)
                    .await
                    .unwrap();
                assert_eq!(r.ack.nodes, 0b111);
            }
        }
        for i in 3..5 {
            nodes.push(start(&c, i).await);
        }
        let all = [0, 1, 2, 3, 4];
        assert!(
            streams
                .iter()
                .any(|s| placed(s, &all).iter().any(|&n| n > 2)),
            "no stream moves"
        );
        // the operator gives every node the list; a node takes it once
        let place = Control::Place {
            version: 1,
            nodes: list(&c, &all),
            rules: rules(3, &[]),
        };
        for i in 0..5 {
            let took = mc.control(i, &place).await.unwrap();
            assert!(
                matches!(took, ControlResp::Placed { adopted: true }),
                "{took:?}"
            );
            let again = mc.control(i, &place).await.unwrap();
            assert!(matches!(again, ControlResp::Placed { adopted: false }));
            let q = mc.control(i, &Control::Placement).await.unwrap();
            let want = list(&c, &all);
            assert!(matches!(q, ControlResp::Placement { version: 1, nodes, .. } if nodes == want));
        }
        // clients go on writing while the streams move: to the streams' new nodes, and to the
        // old ones they leave, which take them till they hand them off (rule `joint_fanout`)
        let was = [0, 1, 2];
        for stream in &streams {
            for seq in 6..8 {
                let r = mc
                    .append(seq as usize % 5, &batch(stream, seq), 2)
                    .await
                    .unwrap();
                let its = mask(&placed(stream, &all)) | mask(&placed(stream, &was));
                assert_eq!(r.ack.nodes & !its, 0, "{stream}");
            }
        }
        settle(&nodes).await;
        for stream in &streams {
            let its = placed(stream, &all);
            for (i, n) in nodes.iter().enumerate() {
                let want = if its.contains(&i) { 8 } else { 0 };
                assert_eq!(held(n, stream), want, "{stream} on node {i}");
                assert_eq!(read(&mc, i, stream).await, 8, "{stream} through node {i}");
            }
        }
        let gave: u64 = nodes
            .iter()
            .map(|n| metric(n, "icecore_streams_released_total"))
            .sum();
        let moved = streams
            .iter()
            .map(|s| placed(s, &all).iter().filter(|&&n| n > 2).count());
        assert_eq!(
            gave,
            moved.sum::<usize>() as u64,
            "one node gave each up per node that took it"
        );
        for n in &nodes {
            assert_eq!(metric(n, "icecore_placement_version"), 1);
            assert_eq!(metric(n, "icecore_streams_leaving"), 0);
        }
    }

    /// Why (Placement rule `joint_ack`, `MC_move_end_single_ack`): while a stream moves, a
    /// reader may go by the list before (its nodes have not taken the new one yet) and asks
    /// the stream's nodes by it. A batch acknowledged on the new list's nodes alone is on too
    /// few of the old list's for every such reader to find it: a node that has not settled
    /// acknowledges at `copies` of the stream's nodes by each list since it last settled too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_has_not_settled_acknowledges_on_the_nodes_of_each_list_since() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let (was, now) = ([0u32, 1, 2], [2u32, 3, 4]);
        let stream = (0..1000)
            .map(|i| format!("session-{i}"))
            .find(|s| placed(s, &now) == [2, 3, 4])
            .unwrap();
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &was)).await.unwrap());
        }
        settle(&nodes).await;
        // nodes 2, 3, 4 take the next list; 0 and 1 still go by the one before
        for n in &nodes[2..] {
            assert!(n.adopt(2, list(&c, &now)).await.unwrap());
        }
        let mc = client(&c).await;
        let ack = (mc.append(3, &batch(&stream, 0), 2).await)
            .map(|r| r.ack)
            .unwrap_or_else(|e| panic!("{e:#}"));
        assert!(
            ack.status != AckStatus::Ok || (ack.nodes & 0b011).count_ones() + 1 >= 2,
            "acknowledged on {:#b}: {{0, 1, 2}} hold one copy",
            ack.nodes
        );
    }

    /// Why (Placement rule `joint_fanout`, `MC_move_fanout`): a stream moved wholly to new
    /// nodes ({0, 1} to {2, 3}) shares none of its copies with its old nodes, and `joint_ack`
    /// asks for `copies` of them by each list since the taking node settled. The taking node
    /// sends the batch to the old nodes too, and they take it: the append is acknowledged on
    /// both lists' nodes at once, with no wait for a settle. A batch the old nodes alone
    /// confirm does not count toward `copies` by the new list (`Confine`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stream_moved_wholly_to_new_nodes_is_acknowledged_on_both_lists_before_any_settle() {
        let c = cluster(4, &DOMAINS[..4]);
        let mut nodes = vec![];
        for i in 0..4 {
            nodes.push(start(&c, i).await);
        }
        let (was, now) = ([0u32, 1], [2u32, 3]);
        let stream = "session-0";
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &was)).await.unwrap());
        }
        settle(&nodes).await;
        for n in &nodes {
            assert!(n.adopt(2, list(&c, &now)).await.unwrap());
        }
        let mc = client(&c).await;
        let ack = (mc.append(2, &batch(stream, 0), 2).await)
            .map(|r| r.ack)
            .unwrap_or_else(|e| panic!("{e:#}"));
        assert_eq!(ack.status, AckStatus::Ok, "{ack:?}");
        assert_eq!(ack.copies, 2, "{ack:?}");
        assert_eq!(ack.nodes & 0b1111, 0b1111, "on {:#b}", ack.nodes);
    }

    /// Why (Placement rule `settle_waits`, `MC_move_end_settle_early`): a node that settled
    /// acknowledges by its list alone. If it settled while a peer still went by the list before,
    /// a reader going by that peer's list asks nodes of which too few hold what it acknowledged:
    /// a node settles only once every peer goes by its list or a newer one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_settles_only_once_every_peer_goes_by_its_list() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let (was, now) = ([0u32, 1, 2], [2u32, 3, 4]);
        let stream = (0..1000)
            .map(|i| format!("session-{i}"))
            .find(|s| placed(s, &now) == [2, 3, 4])
            .unwrap();
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &was)).await.unwrap());
        }
        settle(&nodes).await;
        for n in &nodes[2..] {
            assert!(n.adopt(2, list(&c, &now)).await.unwrap());
        }
        // 2, 3 and 4 repair and hand off all they can; 0 and 1 still go by list 1
        settle(&nodes[2..]).await;
        let mc = client(&c).await;
        let ack = (mc.append(3, &batch(&stream, 0), 2).await)
            .map(|r| r.ack)
            .unwrap_or_else(|e| panic!("{e:#}"));
        assert!(
            ack.status != AckStatus::Ok || (ack.nodes & 0b111).count_ones() >= 2,
            "acknowledged on {:#b} while 0 and 1 go by list 1",
            ack.nodes
        );
        // once they take the list, the nodes settle and acknowledge by it
        for n in &nodes[..2] {
            assert!(n.adopt(2, list(&c, &now)).await.unwrap());
        }
        settle(&nodes).await;
        let r = mc.append(3, &batch(&stream, 1), 2).await.unwrap();
        assert_eq!(r.ack.status, AckStatus::Ok);
    }

    /// Why (Placement rule `forget_dropped`, `MC_move_end_forget_any`): a node taken out of
    /// the cluster for good is down, and a settle that waited for it would wait for ever. One a
    /// list drops while it is down holds no settle up; one still on the list does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_dropped_while_down_holds_no_settle_up_and_one_still_listed_does() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let all = [0u32, 1, 2, 3, 4];
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &all)).await.unwrap());
        }
        settle(&nodes).await;
        nodes.pop().unwrap().shutdown().await;
        // node 4 is down and still on list 2: the others do not settle under it
        for n in &nodes {
            assert!(n.adopt(2, list(&c, &all)).await.unwrap());
        }
        for _ in 0..3 {
            for n in &nodes {
                n.repair_pass().await;
                n.hand_off().await;
            }
        }
        assert!(
            nodes
                .iter()
                .all(|n| metric(n, "icecore_settle_waits_for{node=\"4\"}") == 1)
        );
        // list 3 drops it, down: forgotten, and they settle
        for n in &nodes {
            assert!(n.adopt(3, list(&c, &[0, 1, 2, 3])).await.unwrap());
        }
        settle(&nodes).await;
        for n in &nodes {
            assert!(
                !n.local.metrics().contains("icecore_settle_waits_for{"),
                "{}",
                n.local.metrics()
            );
        }
    }

    /// Why (Placement rule `restart_looks`, `MC_move_end_no_look`): a node restarted with what
    /// it held goes by the list it held, which a newer one may have dropped it from: till it has
    /// heard a peer since it started, it says nothing more of a stream, and acknowledges nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_restarted_alone_says_nothing_more_till_it_hears_a_peer() {
        let c = cluster(3, &DOMAINS[..3]);
        let mut nodes = vec![];
        for i in 0..3 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        mc.append(0, &batch("session-0", 0), 2).await.unwrap();
        for n in nodes.drain(..) {
            n.shutdown().await;
        }
        let n0 = start(&c, 0).await;
        assert_eq!(
            read(&mc, 0, "session-0").await,
            1,
            "what it holds it serves"
        );
        assert_eq!(metric(&n0, "icecore_looked"), 0);
        assert_eq!(
            n0.append(1, batch("session-0", 1)).await.status,
            AckStatus::Unknown,
            "an outcome the client sends again, not a refusal"
        );
        let _n1 = start(&c, 1).await;
        // (its link to the peer may wait out a moment's backoff first)
        let mut ok = false;
        for _ in 0..50 {
            if n0.append(1, batch("session-0", 1)).await.is_success() {
                ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(ok, "it heard a peer and acknowledges");
        assert_eq!(metric(&n0, "icecore_looked"), 1);
    }

    /// Why (Placement rule `own_end`, `MC_move_end_passed_on`): a node that does not hold a
    /// stream by its list passes a read of it on, and another node answers. That node's
    /// "nothing more" is not the passing node's: a reader that counted it would count one
    /// node's answer twice (one still on the list before a move passes to one not yet
    /// repaired). Passed on, an answer with nothing past the cursor is an error.
    /// Why (Placement rule `config_agree`, `MC_move_join`): a node added with a config list
    /// naming the cluster holds nothing yet, and the old nodes' config lists do not name it: it
    /// would tell a reader of its own list "nothing more". A node on its config's list says
    /// nothing more of a read unless its list's nodes it hears go by the very same list, a
    /// majority of them, itself among them: the joiner, which hears the old nodes go by another,
    /// refuses; the old nodes, which agree, answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_whose_config_list_its_peers_do_not_go_by_says_nothing_more() {
        let mut c = cluster(4, &DOMAINS[..4]);
        for cfg in &mut c.cfgs[..3] {
            cfg.peers.retain(|p| p.id != 3);
        }
        let mut nodes = vec![];
        for i in 0..3 {
            nodes.push(start(&c, i).await);
        }
        let stream = (0..)
            .map(|k| format!("session-{k}"))
            .find(|s| placed(s, &[0, 1, 2, 3]).contains(&3))
            .unwrap();
        let mc = client(&c).await;
        mc.append(0, &batch(&stream, 0), 2).await.unwrap();
        let joiner = start(&c, 3).await;
        let read = || {
            let r = Control::ReadCursor {
                stream: stream.clone(),
                cursor: vec![("w".to_string(), 1, 1)],
                max_bytes: 1 << 20,
                times: false,
            };
            Bytes::from(serde_json::to_vec(&r).unwrap())
        };
        pass(&joiner).await;
        let e = mc.call(3, Kind::Control, read()).await.unwrap_err();
        assert!(format!("{e:#}").contains("says nothing more"), "{e:#}");
        assert_eq!(joiner.placement().0, 0, "still on its config's list");
        for (i, n) in nodes.iter().enumerate() {
            pass(n).await;
            let f = mc.call(i, Kind::Control, read()).await.unwrap();
            assert!(f.kind == Kind::Batches && f.body.is_empty(), "node {i}");
        }
    }

    /// Why (the Go client's `TestACommittedPositionResumesOnAnotherNode`): a node whose repair
    /// pass found both its peers down marks them down for 250 ms. A peer back within that time
    /// goes by the same list: the read with nothing more asks it all the same, and is answered
    /// "nothing more", not refused for a list no peer it skipped disagrees with.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_peer_back_within_its_down_mark_is_asked_by_a_read_and_agrees() {
        // (what node 2 logs, on this thread: its pass that hears no peer says so once)
        #[derive(Clone, Default)]
        struct Log(Arc<parking_lot::Mutex<Vec<u8>>>);
        impl std::io::Write for Log {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let log = Log::default();
        let w = log.clone();
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || w.clone())
            .finish();
        let _sub = tracing::subscriber::set_default(sub);
        let said = || String::from_utf8_lossy(&log.0.lock()).into_owned();
        let alone = "config's list of 3 nodes and hears none of the others";
        // (a node of one says nothing: there are no others to hear)
        let one = cluster(1, &DOMAINS[..1]);
        pass(&*start(&one, 0).await).await;
        assert!(!said().contains("hears none of the others"), "{}", said());
        let c = cluster(3, &DOMAINS[..3]);
        let (n1, n2) = (start(&c, 1).await, start(&c, 2).await);
        pass(&n2).await; // (node 1 heard: nothing said)
        assert!(!said().contains(alone), "{}", said());
        n1.shutdown().await;
        drop(n1);
        pass(&n2).await; // (nodes 0 and 1 down: both marked down)
        pass(&n2).await;
        let said = said();
        assert_eq!(said.matches(alone).count(), 1, "{said}");
        let _n0 = start(&c, 0).await;
        let mc = client(&c).await;
        let read = Control::ReadCursor {
            stream: "session-0".into(),
            cursor: vec![("w".to_string(), 1, 1)],
            max_bytes: 1 << 20,
            times: false,
        };
        let f = mc
            .call(
                2,
                Kind::Control,
                Bytes::from(serde_json::to_vec(&read).unwrap()),
            )
            .await
            .unwrap();
        assert!(f.kind == Kind::Batches && f.body.is_empty());
    }

    /// Why (Placement rule `config_agree`, its `agreed`; an earlier change's review): a cluster never given
    /// a list goes by its config's, version 0. A node of it that heard a majority of that list
    /// go by it is no joiner (a joiner never does): with its peer down it answers a read with
    /// nothing more, as before an earlier change, where it once refused every such read. Till it heard them,
    /// it refuses.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_heard_its_config_list_agree_answers_with_its_peer_down() {
        let c = cluster(2, &DOMAINS[..2]);
        let n0 = start(&c, 0).await;
        let mc = client(&c).await;
        let read = || {
            let r = Control::ReadCursor {
                stream: "session-0".into(),
                cursor: vec![("w".to_string(), 1, 1)],
                max_bytes: 1 << 20,
                times: false,
            };
            Bytes::from(serde_json::to_vec(&r).unwrap())
        };
        pass(&n0).await; // (node 1 not started: node 0 never heard its list agree)
        let e = mc.call(0, Kind::Control, read()).await.unwrap_err();
        assert!(
            format!("{e:#}").contains("a majority of that list"),
            "{e:#}"
        );
        let n1 = start(&c, 1).await;
        tokio::time::sleep(Duration::from_millis(300)).await; // (node 1's down mark lapses)
        pass(&n0).await; // (it hears node 1 go by its list)
        n1.shutdown().await;
        drop(n1);
        pass(&n0).await; // (node 1 down now)
        let f = mc.call(0, Kind::Control, read()).await.unwrap();
        assert!(f.kind == Kind::Batches && f.body.is_empty(), "{:?}", f.kind);
    }

    /// Why (Placement rule `config_agree`; an earlier change's CI): reads that come together to a node that
    /// has not yet heard its config's list agree are each answered. One asks the peers, the
    /// others wait for its answer and go by it; none is refused for coming while it asked (the
    /// gateway's tails, each a read: a refused one freed its slot).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reads_that_come_together_before_the_list_is_heard_are_each_answered() {
        let c = cluster(2, &DOMAINS[..2]);
        let (_n0, _n1) = (start(&c, 0).await, start(&c, 1).await);
        // (a client each: one connection's requests are answered one after another)
        let mut mcs = vec![];
        for _ in 0..16 {
            mcs.push(client(&c).await);
        }
        let read = || {
            let r = Control::ReadCursor {
                stream: "session-0".into(),
                cursor: vec![("w".to_string(), 1, 1)],
                max_bytes: 1 << 20,
                times: false,
            };
            Bytes::from(serde_json::to_vec(&r).unwrap())
        };
        let reads = mcs.iter().map(|mc| mc.call(0, Kind::Control, read()));
        for r in futures::future::join_all(reads).await {
            let f = r.unwrap_or_else(|e| panic!("{e:#}"));
            assert!(f.kind == Kind::Batches && f.body.is_empty(), "{:?}", f.kind);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_passed_on_says_nothing_more_for_the_node_that_passed_it() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let all = [0, 1, 2, 3, 4];
        let stream = "session-0";
        let its = placed(stream, &all);
        let off = (0..5).find(|n| !its.contains(n)).unwrap();
        let mc = client(&c).await;
        mc.append(its[0], &batch(stream, 0), 2).await.unwrap();
        let read = |cursor: WireCursor| {
            Bytes::from(
                serde_json::to_vec(&Control::ReadCursor {
                    stream: stream.into(),
                    cursor,
                    max_bytes: 1 << 20,
                    times: false,
                })
                .unwrap(),
            )
        };
        // (passed on, a batch is a batch)
        let f = mc.call(off, Kind::Control, read(vec![])).await.unwrap();
        assert!(f.kind == Kind::Batches && !f.body.is_empty());
        // past it: one of its nodes says nothing more for itself, the node that passes does not
        let past = vec![("w".to_string(), 1, 1)];
        let f = mc
            .call(its[0], Kind::Control, read(past.clone()))
            .await
            .unwrap();
        assert!(f.kind == Kind::Batches && f.body.is_empty());
        let f = mc.call(off, Kind::Control, read(past.clone())).await;
        assert!(
            f.as_ref().map_or(true, |f| f.kind != Kind::Batches),
            "passed on, nothing more: {:?}",
            f.map(|f| f.kind)
        );
        // (a read that asks for times alike: its answer of no batch, times of none)
        let timed = Bytes::from(
            serde_json::to_vec(&Control::ReadCursor {
                stream: stream.into(),
                cursor: past,
                max_bytes: 1 << 20,
                times: true,
            })
            .unwrap(),
        );
        let f = mc.call(off, Kind::Control, timed).await;
        assert!(
            f.as_ref().map_or(true, |f| f.kind != Kind::TimedBatches),
            "passed on, timed, nothing more: {:?}",
            f.map(|f| f.kind)
        );
    }

    /// Why (Placement `EndCoversAckedMoved`, `MC_move_end`; the Jepsen suite's `dedup`, :lost
    /// during a move): a consumer is caught up only when `n - copies + 1` of the stream's nodes
    /// say they hold nothing more. A node new to the stream, and one not repaired yet, are not
    /// two that hold every acknowledged batch: a consumer reading while the stream moves to
    /// them delivers the batch, or waits; it never says it is caught up without it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_consumer_reading_while_its_stream_moves_to_new_nodes_misses_no_acknowledged_batch() {
        let c = grown(3);
        let all = [0, 1, 2, 3, 4];
        let stream = (0..1000)
            .map(|i| format!("session-{i}"))
            .find(|s| placed(s, &all) == [2, 3, 4])
            .expect("a stream that moves to {2, 3, 4}");
        let mut nodes: Vec<Arc<Node>> = vec![];
        for i in 0..3 {
            nodes.push(start(&c, i).await);
        }
        // acknowledged on {0, 1}: node 2 is down
        nodes[2].shutdown().await;
        let mc = client(&c).await;
        let r = mc.append(0, &batch(&stream, 0), 2).await.unwrap();
        assert_eq!(r.ack.nodes, 0b011);
        nodes[2] = start(&c, 2).await;
        for i in 3..5 {
            nodes.push(start(&c, i).await);
        }
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &all)).await.unwrap());
        }
        // {2, 3, 4} hold nothing of it yet; {0, 1} do, and are no longer its nodes
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let sdk = icecore_client::Client::connect(&addrs, "secret-token").unwrap();
        let mut r = sdk.consumer_at(&stream, icecore_client::Cursor::new());
        let mut got = 0;
        for _ in 0..5 {
            match r.poll(1 << 20).await {
                Ok(evs) if evs.is_empty() => break,
                Ok(evs) => got += evs.len(),
                Err(_) => {} // (waits: no node that holds it counts yet)
            }
            if got > 0 {
                break;
            }
        }
        if got == 0 {
            assert!(
                r.poll(1 << 20).await.is_err(),
                "caught up without the acknowledged batch"
            );
        }
        settle(&nodes).await;
        assert_eq!(read(&mc, 2, &stream).await, 1);
    }

    fn mask(nodes: &[usize]) -> u32 {
        nodes.iter().fold(0, |m, n| m | 1 << n)
    }

    /// Why: a hand-off releases what the node held (`Store::release`), checkpoints and writes
    /// placement.json: a fenced node changes nothing on its disk until it restarts (an earlier change's
    /// review), by its repair step or the operator's `Repair` alike. What it holds stays.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fenced_node_hands_off_nothing_and_keeps_what_it_holds() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let all = [0, 1, 2, 3, 4];
        let streams: Vec<String> = (0..8).map(|s| format!("session-{s}")).collect();
        for stream in &streams {
            for seq in 0..5 {
                mc.append(0, &batch(stream, seq), 3).await.unwrap();
            }
        }
        let out = 4usize;
        let its: Vec<&String> =
            (streams.iter().filter(|s| placed(s, &all).contains(&out))).collect();
        assert!(!its.is_empty(), "node {out} holds none of the streams");
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &[0, 1, 2, 3])).await.unwrap());
        }
        nodes[out]
            .local
            .fence()
            .store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(nodes[out].repair_step().await, 0);
        assert_eq!(nodes[out].hand_off().await.0, 0);
        for stream in its {
            assert_eq!(held(&nodes[out], stream), 5, "{stream}");
        }
    }

    /// Why: a node is taken out of a cluster by leaving it out of the list. It must hand off
    /// everything it holds before it gives it up, by itself: the other nodes no longer list
    /// it, so none of them would fetch what only it has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_left_out_of_the_list_hands_off_what_it_holds_and_keeps_nothing() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let all = [0, 1, 2, 3, 4];
        let streams: Vec<String> = (0..8).map(|s| format!("session-{s}")).collect();
        for stream in &streams {
            for seq in 0..5 {
                mc.append(0, &batch(stream, seq), 3).await.unwrap();
            }
        }
        let out = 4usize;
        let rest = [0, 1, 2, 3];
        let its: Vec<&String> =
            (streams.iter().filter(|s| placed(s, &all).contains(&out))).collect();
        assert!(!its.is_empty(), "node {out} holds none of the streams");
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &rest)).await.unwrap());
        }
        // before any other node's repair: it hands everything over itself
        let (gave, errors) = nodes[out].hand_off().await;
        assert_eq!((gave, errors), (its.len() as u64, vec![]));
        assert_eq!(nodes[out].hand_off().await, (0, vec![]), "once");
        for stream in &streams {
            assert_eq!(held(&nodes[out], stream), 0, "{stream}");
            let now = placed(stream, &rest);
            for &i in &now {
                assert_eq!(held(&nodes[i], stream), 5, "{stream} on node {i}");
            }
            // (it still answers for the streams, by passing the request on)
            assert_eq!(read(&mc, out, stream).await, 5);
        }
        settle(&nodes).await;
        for stream in &streams {
            let now = placed(stream, &rest);
            let on: Vec<usize> = (0..5).filter(|&i| held(&nodes[i], stream) == 5).collect();
            assert_eq!(mask(&on), mask(&now), "{stream}");
        }
    }

    /// Why (found by the Jepsen suite, `owned` under `membership`, run 48222364570): the
    /// entries an owner was acknowledged before the list of nodes changed (seq 0 to 11 of
    /// `own/0`) were in no read after the list shrank and grew back, though every later entry
    /// was. An owned stream's acknowledged entries survive its nodes changing under it:
    /// shrinks that each leave out two of the stream's nodes, grows back, an owner taking over
    /// between them, and a new owner at the end reads every entry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_owned_stream_keeps_its_entries_through_shrinks_and_grows() {
        owned_through_lists(false).await;
    }

    /// Why: as above, with one of the stream's nodes down when a list that leaves it out is
    /// given (it is told nothing, so it hands nothing off), back after the others settled
    /// under that list, and told the lists after it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_owned_stream_keeps_its_entries_when_a_node_left_out_was_down() {
        owned_through_lists(true).await;
    }

    async fn owned_through_lists(down: bool) {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(Some(start(&c, i).await));
        }
        let all = [0u32, 1, 2, 3, 4];
        for n in nodes.iter().flatten() {
            assert!(n.adopt(1, list(&c, &all)).await.unwrap());
        }
        // (a fresh cluster's first list: each node settles under it before it promises,
        // `config_unsettled`)
        settle(&nodes.iter().flatten().cloned().collect::<Vec<_>>()).await;
        let stream = "own/0";
        let on: Vec<u32> = placed(stream, &all).into_iter().map(|i| i as u32).collect();
        let off: Vec<u32> = all.iter().copied().filter(|i| !on.contains(i)).collect();
        let without = |out: [u32; 2]| -> Vec<u32> {
            all.iter().copied().filter(|i| !out.contains(i)).collect()
        };
        let lists = [
            without([on[0], on[1]]),
            all.to_vec(),
            without([on[2], off[0]]),
            all.to_vec(),
            without([on[1], on[2]]),
            all.to_vec(),
        ];
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let sdk = icecore_client::Client::connect(&addrs, "secret-token").unwrap();
        let mut acked = 0u64;
        for (v, l) in lists.iter().enumerate() {
            let mut o = sdk.own(stream).await.unwrap();
            for _ in 0..3 {
                o.append(&[(acked, format!("{acked}").as_bytes())])
                    .await
                    .unwrap();
                acked += 1;
            }
            let gone = on[0] as usize;
            if down && v == 0 {
                nodes[gone].take().unwrap().shutdown().await;
            }
            for n in nodes.iter().flatten() {
                n.adopt(v as u64 + 2, list(&c, l)).await.unwrap();
            }
            let up: Vec<Arc<Node>> = nodes.iter().flatten().cloned().collect();
            settle(&up).await;
            if down && v == 0 {
                nodes[gone] = Some(start(&c, gone).await);
            }
        }
        let o = sdk.own(stream).await.unwrap();
        assert_eq!(o.len(), acked, "the new owner's log");
        let got = o.read(0, 1 << 20).await.unwrap();
        let seqs: Vec<u64> = got.iter().map(|(s, _)| *s).collect();
        assert_eq!(
            seqs,
            (0..acked).collect::<Vec<_>>(),
            "the log a new owner reads"
        );
        // and each of the stream's nodes holds every entry (a node behind is caught up by the
        // owner's node in the background, its tries a second apart at most: `TELL_TRIES`, which
        // a loaded runner's timeouts can stretch), and a reader through any node reads them all
        // (the Jepsen suite's reads were a consumer's, through one node)
        let held = |n: &Node| {
            let store = &n.local.store;
            (store.frontiers(Some(stream)).iter())
                .map(|f| store.ids(&f.log, 0, usize::MAX).unwrap().len() as u64)
                .sum::<u64>()
        };
        let t = std::time::Instant::now();
        while (nodes.iter().enumerate()).any(|(i, n)| {
            placed(stream, &all).contains(&i) && n.as_ref().is_some_and(|n| held(n) < acked)
        }) && t.elapsed() < Duration::from_secs(60)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mc = client(&c).await;
        let mut seen = vec![];
        for (i, n) in nodes.iter().flatten().enumerate() {
            // (the batches of every owner log: each one's run starts where its owner took
            // over, which a cursor read from 0 takes for a gap)
            let store = &n.local.store;
            let h: u64 = (store.frontiers(Some(stream)).iter())
                .map(|f| store.ids(&f.log, 0, usize::MAX).unwrap().len() as u64)
                .sum();
            let r = read(&mc, i, stream).await as u64;
            seen.push((i, placed(stream, &all).contains(&i), h, r));
        }
        for (i, on, h, r) in seen {
            assert!(!on || h == acked, "node {i} holds {h} of {acked}");
            assert_eq!(r, acked, "through node {i}");
        }
    }

    /// The copy node `i` answers an owner's look with (`Control::Owned`): its runs and how
    /// far it says it holds them.
    async fn owned_copy(mc: &MeshClient, i: usize, stream: &str) -> (Vec<(u64, u64)>, u64) {
        let c = Control::Owned {
            stream: stream.into(),
        };
        match mc.control(i, &c).await.unwrap() {
            ControlResp::Copy { log, held, .. } => (log, held),
            r => panic!("node {i}: {r:?}"),
        }
    }

    /// Why (Jepsen `owned` under `membership`, run 48233758237): `own/0`'s seq 189 to 191,
    /// acknowledged and read, were on no node once the list had shrunk and grown some more,
    /// though the owners' log went on past them. A node that gave an owned stream up (a list
    /// left it out, it handed the stream off, `Store::release`) holds none of it: back on a
    /// later list, it says so to an owner, and an owner that takes over from it, or catches
    /// a node up from it, loses nothing acknowledged.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_gave_an_owned_stream_up_says_it_holds_none_of_it() {
        let mut c = cluster(5, &DOMAINS);
        // (5 nodes' hand-offs and takeovers on a loaded runner: 500 ms timed a hand-off's
        // fetch out, and an owner's ask of its nodes, 4 runs in 40 on 4 busy cores)
        for cfg in &mut c.cfgs {
            cfg.rpc_timeout_ms = 5_000;
        }
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let all = [0u32, 1, 2, 3, 4];
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &all)).await.unwrap());
        }
        // (a fresh cluster's first list: each node settles under it before it promises,
        // `config_unsettled`)
        settle(&nodes).await;
        let stream = "own/0";
        let on = placed(stream, &all);
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let sdk = icecore_client::Client::connect_with_timeout(
            &addrs,
            "secret-token",
            Duration::from_secs(5),
        )
        .unwrap();
        {
            let mut o = sdk.own(stream).await.unwrap();
            for seq in 0..3u64 {
                o.append(&[(seq, format!("{seq}").as_bytes())])
                    .await
                    .unwrap();
            }
            o.told().await;
        }
        // two of the stream's nodes are left out: they hand it to the two that take it, and
        // give it up
        let out = [on[1], on[2]];
        let without = |out: &[usize]| -> Vec<u32> {
            all.iter()
                .copied()
                .filter(|&i| !out.contains(&(i as usize)))
                .collect()
        };
        for n in &nodes {
            assert!(n.adopt(2, list(&c, &without(&out))).await.unwrap());
        }
        for &i in &out {
            let (gave, late) = nodes[i].hand_off().await;
            assert_eq!((gave, late), (1, vec![]), "node {i} hands {stream} off");
        }
        // an owner's fetch at one of them is its own to answer, not passed on to a node that
        // holds the stream (whose answer the owner would take for this node's): refused
        // (OwnedLists, `CatchUp` from the node that answers)
        let mc = client(&c).await;
        let (runs, _) = owned_copy(&mc, on[0], stream).await;
        let fetch = Control::FetchLog {
            log: LogId {
                stream: stream.into(),
                writer: OWNER.into(),
                epoch: runs[0].0,
            },
            from_seq: 0,
            max_bytes: 1 << 20,
            times: false,
            end: Some(3),
        };
        let body = Bytes::from(serde_json::to_vec(&fetch).unwrap());
        let passed = mc.call(out[0], Kind::Control, body).await;
        assert!(passed.is_err(), "node {} answered {passed:?}", out[0]);
        // and are its nodes again, before any repair brought them anything of it
        for n in &nodes {
            assert!(n.adopt(3, list(&c, &all)).await.unwrap());
        }
        let mut said = vec![];
        for &i in &out {
            said.push((i, owned_copy(&mc, i, stream).await));
        }
        // they settle under it (a node new to the stream promises nothing before: an earlier change)
        settle(&nodes).await;
        // an owner takes over and writes; then the list leaves out the one node that held
        // the stream throughout, and every node settles
        {
            let mut o = sdk.own(stream).await.unwrap();
            assert_eq!(o.len(), 3, "the log the second owner took over");
            o.append(&[(3, b"3")]).await.unwrap();
            o.told().await;
        }
        let off: Vec<usize> = (0..5).filter(|i| !on.contains(i)).collect();
        for n in &nodes {
            assert!(
                n.adopt(4, list(&c, &without(&[on[0], off[0]])))
                    .await
                    .unwrap()
            );
        }
        settle(&nodes).await;
        let o = sdk.own(stream).await.unwrap();
        let got = o.read(0, 1 << 20).await.unwrap();
        let seqs: Vec<u64> = got.iter().map(|(s, _)| *s).collect();
        assert_eq!(
            seqs,
            (0..4).collect::<Vec<_>>(),
            "the log a new owner reads"
        );
        for (i, (log, held)) in said {
            assert_eq!(
                held, 0,
                "node {i} gave {stream} up, and said it held {log:?} to {held}"
            );
        }
    }

    /// Why: a takeover while the stream moved started at 0. The list moved the stream
    /// to two nodes that held none of it yet, and with the one node the list kept down before
    /// the others handed it off, a takeover from the two numbered over every acknowledged
    /// entry. A node new to an owned stream refuses a promise until it has settled under the
    /// list, and when it settles it takes the copies of the stream's earlier nodes: the takeover
    /// waits, and then keeps every entry (OwnedLists rules `gained_refuses`, `settle_pulls`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_takeover_while_the_stream_moves_waits_for_the_new_nodes_and_keeps_every_entry() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(Some(start(&c, i).await));
        }
        let all = [0u32, 1, 2, 3, 4];
        for n in nodes.iter().flatten() {
            assert!(n.adopt(1, list(&c, &all)).await.unwrap());
        }
        // (a fresh cluster's first list: each node settles under it before it promises,
        // `config_unsettled`)
        settle(&nodes.iter().flatten().cloned().collect::<Vec<_>>()).await;
        let stream = "own/0";
        let on = placed(stream, &all);
        let off: Vec<usize> = (0..5).filter(|i| !on.contains(i)).collect();
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let sdk = icecore_client::Client::connect(&addrs, "secret-token").unwrap();
        {
            let mut o = sdk.own(stream).await.unwrap();
            for seq in 0..3u64 {
                o.append(&[(seq, format!("{seq}").as_bytes())])
                    .await
                    .unwrap();
            }
            o.told().await;
        }
        // the list keeps on[0] and moves the rest of the stream to the two nodes it was not
        // on; on[0] goes down before the others hand it off, and before the two settle
        let kept: Vec<u32> = all
            .iter()
            .copied()
            .filter(|&i| i as usize != on[1] && i as usize != on[2])
            .collect();
        for n in nodes.iter().flatten() {
            assert!(n.adopt(2, list(&c, &kept)).await.unwrap());
        }
        nodes[on[0]].take().unwrap().shutdown().await;
        let early = sdk.own(stream).await;
        assert!(
            early.is_err(),
            "a takeover from the two new nodes started at {:?}",
            early.map(|o| o.len())
        );
        // (and across a restart: the lists since they last settled are on disk)
        for &i in &off {
            nodes[i].take().unwrap().shutdown().await;
            nodes[i] = Some(start(&c, i).await);
        }
        assert!(sdk.own(stream).await.is_err(), "a takeover after a restart");
        // they settle: repair from every peer up (on[0] is down: the pass fails, and they
        // still refuse), then with on[0] back, and the copies of the stream's earlier nodes
        for &i in &off {
            let (_, errors) = nodes[i].as_ref().unwrap().repair_pass().await;
            assert!(!errors.is_empty(), "node {i} followed a peer that is down");
        }
        assert!(
            sdk.own(stream).await.is_err(),
            "a takeover before they settled"
        );
        nodes[on[0]] = Some(start(&c, on[0]).await);
        // with the stream's two earlier nodes the list left out down, every peer of the list
        // is followed, but of its earlier nodes one answers, of three: no settle
        for &i in &on[1..] {
            nodes[i].take().unwrap().shutdown().await;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let (_, errors) = nodes[off[0]].as_ref().unwrap().repair_pass().await;
            if errors
                .iter()
                .any(|e| e.contains("1 of \"own/0\"'s 3 earlier nodes answered"))
            {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "{errors:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            sdk.own(stream).await.is_err(),
            "a takeover without the earlier copies"
        );
        for &i in &on[1..] {
            nodes[i] = Some(start(&c, i).await);
        }
        for &i in &off {
            let n = nodes[i].as_ref().unwrap();
            // (a peer a failed dial marked down is dialled again after a moment)
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let (_, errors) = n.repair_pass().await;
                if errors.is_empty() {
                    break;
                }
                assert!(std::time::Instant::now() < deadline, "node {i}: {errors:?}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            n.hand_off().await;
        }
        nodes[on[0]].take().unwrap().shutdown().await;
        let o = sdk.own(stream).await.unwrap();
        assert_eq!(o.len(), 3, "the log a takeover from the two starts at");
        let got = o.read(0, 1 << 20).await.unwrap();
        let seqs: Vec<u64> = got.iter().map(|(s, _)| *s).collect();
        assert_eq!(seqs, [0, 1, 2], "the log the new owner reads");
    }

    /// Why: a node that got an owned stream by hand-off alone had no copy and said it
    /// held none of it; with the one node the list kept down before any owner reached the
    /// two that took the stream, a takeover from them started at 0 and numbered over every
    /// acknowledged entry. A hand-off hands the copy over with the batches: the nodes it
    /// hands to say they hold what they took, and the takeover keeps every entry
    /// (OwnedLists rule `handoff_copy`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_takeover_from_the_nodes_a_hand_off_reached_keeps_every_entry() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(Some(start(&c, i).await));
        }
        let all = [0u32, 1, 2, 3, 4];
        for n in nodes.iter().flatten() {
            assert!(n.adopt(1, list(&c, &all)).await.unwrap());
        }
        // (a fresh cluster's first list: each node settles under it before it promises,
        // `config_unsettled`)
        settle(&nodes.iter().flatten().cloned().collect::<Vec<_>>()).await;
        let stream = "own/0";
        let on = placed(stream, &all);
        let off: Vec<usize> = (0..5).filter(|i| !on.contains(i)).collect();
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let sdk = icecore_client::Client::connect(&addrs, "secret-token").unwrap();
        {
            let mut o = sdk.own(stream).await.unwrap();
            for seq in 0..3u64 {
                o.append(&[(seq, format!("{seq}").as_bytes())])
                    .await
                    .unwrap();
            }
            o.told().await;
        }
        // the list keeps on[0] and moves the rest of the stream to the two nodes it was not on
        let kept: Vec<u32> = all
            .iter()
            .copied()
            .filter(|&i| i as usize != on[1] && i as usize != on[2])
            .collect();
        for n in nodes.iter().flatten() {
            assert!(n.adopt(2, list(&c, &kept)).await.unwrap());
        }
        for &i in &on[1..] {
            let (gave, late) = nodes[i].as_ref().unwrap().hand_off().await;
            assert_eq!((gave, late), (1, vec![]), "node {i} hands {stream} off");
        }
        let mc = client(&c).await;
        for &i in &off {
            let (log, held) = owned_copy(&mc, i, stream).await;
            assert_eq!(
                held, 3,
                "node {i}, handed {stream}, says it holds {log:?} to {held}"
            );
        }
        // the two settle under the list (a node new to the stream promises nothing before:
        // `a_takeover_while_the_stream_moves_waits_for_the_new_nodes_and_keeps_every_entry`),
        // and the node the list kept goes down before any owner reaches them
        let up: Vec<Arc<Node>> = nodes.iter().flatten().cloned().collect();
        settle(&up).await;
        nodes[on[0]].take().unwrap().shutdown().await;
        let o = sdk.own(stream).await.unwrap();
        assert_eq!(o.len(), 3, "the log a takeover from the two starts at");
        let got = o.read(0, 1 << 20).await.unwrap();
        let seqs: Vec<u64> = got.iter().map(|(s, _)| *s).collect();
        assert_eq!(seqs, [0, 1, 2], "the log the new owner reads");
    }

    /// Why: a peer's inventory leaves out a log the asker holds (by its acknowledgements, and
    /// the replicas it sent: RepairSkip). A node that gives its streams up and gets them back,
    /// in the same process, holds none of them, and its repair must be told of every log
    /// again: what its peers recorded of it before the release says nothing of it after
    /// (`release_renews`). Four nodes and four copies, then three, then four: the three left
    /// hold every stream already and keep it, so no hand-off names the logs anew.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_gives_its_streams_up_and_gets_them_back_is_repaired_whole() {
        let c = cluster(4, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..4 {
            nodes.push(start(&c, i).await);
        }
        let all = [0, 1, 2, 3];
        let out = 3usize;
        // every stream on every node: the node's leaving and coming back copy nothing
        for n in &nodes {
            assert!(
                n.adopt_list(1, list(&c, &all), rules(4, &[]))
                    .await
                    .unwrap()
            );
        }
        let mc = client(&c).await;
        let streams: Vec<String> = (0..8).map(|s| format!("session-{s}")).collect();
        for (i, stream) in streams.iter().enumerate() {
            // (half through the node itself: it sends the replicas, and acknowledges the rest)
            let via = if i % 2 == 0 { out } else { 0 };
            for seq in 0..5 {
                mc.append(via, &batch(stream, seq), 4).await.unwrap();
            }
        }
        settle(&nodes).await;
        for n in &nodes {
            assert!(
                n.adopt_list(2, list(&c, &[0, 1, 2]), rules(3, &[]))
                    .await
                    .unwrap()
            );
        }
        settle(&nodes).await;
        for stream in &streams {
            assert_eq!(held(&nodes[out], stream), 0, "{stream}: given up");
        }
        for n in &nodes {
            assert!(
                n.adopt_list(3, list(&c, &all), rules(4, &[]))
                    .await
                    .unwrap()
            );
        }
        settle(&nodes).await;
        for stream in &streams {
            assert_eq!(held(&nodes[out], stream), 5, "{stream}: held whole");
        }
    }

    /// Why: a node may give a stream up only on the word of nodes that will keep it. A node
    /// that is ahead, and by its own newer list no longer a node of the stream, is about to
    /// give it up itself: if it vouched, two nodes could each give the stream up because the
    /// other held it (the Placement model in crates/models/src/mesh_b.rs, MC_move_notown).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_vouches_only_for_a_stream_that_is_its_own_by_its_own_list() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let all = [0, 1, 2, 3, 4];
        let stream = "session-1";
        let its = placed(stream, &all);
        for seq in 0..4 {
            mc.append(its[0], &batch(stream, seq), 3).await.unwrap();
        }
        // one of its nodes leaves under list 1; another of them is ahead, on list 2, which
        // leaves that one out too
        let (leaver, ahead) = (its[0], its[1]);
        let without = |out: &[usize]| -> Vec<u32> {
            (0..5u32)
                .filter(|i| !out.contains(&(*i as usize)))
                .collect()
        };
        let one = without(&[leaver]);
        assert!(placed(stream, &one).contains(&ahead));
        assert!(nodes[leaver].adopt(1, list(&c, &one)).await.unwrap());
        assert!(
            nodes[ahead]
                .adopt(2, list(&c, &without(&[leaver, ahead])))
                .await
                .unwrap()
        );
        let (gave, errors) = nodes[leaver].hand_off().await;
        assert_eq!(gave, 0);
        assert!(
            errors.len() == 1 && errors[0].contains("is not this node's"),
            "{errors:?}"
        );
        assert_eq!(
            held(&nodes[leaver], stream),
            4,
            "it keeps what no one vouched for"
        );
        // a node that does hold the stream says what it lacks of it, by identity
        let log = Batch::parse(batch(stream, 0)).unwrap().id.log;
        let ident = |seq| Batch::parse(batch(stream, seq)).unwrap().ident();
        let ask = Control::Lacks {
            log,
            batches: vec![
                (0, ident(0)),
                (3, ident(3)),
                (4, ident(4)),
                (2, ident(2) ^ 1),
            ],
        };
        let answer = mc.control(its[2], &ask).await.unwrap();
        assert!(
            matches!(&answer, ControlResp::Lacks { seqs } if *seqs == [4, 2]),
            "{answer:?}"
        );
        // once every node goes by the newest list, the stream settles on its nodes
        for n in &nodes {
            let _ = n
                .adopt(2, list(&c, &without(&[leaver, ahead])))
                .await
                .unwrap();
        }
        settle(&nodes).await;
        let now = placed(stream, &without(&[leaver, ahead]));
        let on: Vec<usize> = (0..5).filter(|&i| held(&nodes[i], stream) == 4).collect();
        assert_eq!(mask(&on), mask(&now));
        assert_eq!(
            held(&nodes[leaver], stream) + held(&nodes[ahead], stream),
            0
        );
    }

    /// Why: a node of a release before streams.redb 11 kept its adopted list in
    /// `placement.json`, which the release before this one carried into streams.redb. A node
    /// that still finds the file was never started by it: starting on its config's list would
    /// place streams where they are not, so it is refused, loudly, naming the file and what to
    /// do, and the file stays where it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_placement_file_of_a_release_before_streams_redb_11_is_refused_naming_it_and_kept() {
        let c = cluster(5, &DOMAINS);
        let cfg = c.cfgs[0].clone();
        let a = list(&c, &[0, 1, 2, 3]);
        let file = cfg.data_dir.join("placement.json");
        let text = {
            let n = Node::open(cfg.clone()).await.unwrap();
            assert!(n.adopt(2, a.clone()).await.unwrap() || n.placement().0 == 2);
            placement_of(&cfg)
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::fs::write(&file, &text).unwrap();
        let e = format!("{:#}", Node::open(cfg.clone()).await.err().unwrap());
        assert!(e.contains("placement.json"), "{e}");
        assert!(e.contains("release before this one"), "{e}");
        assert_eq!(std::fs::read_to_string(&file).unwrap(), text);
    }

    /// Why: the list a node goes by decides what it stores and whom it asks, so it must be
    /// the same after a restart, change only to a newer one, and never to one the node could
    /// not run with.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_list_a_node_adopted_survives_a_restart_and_only_a_newer_one_replaces_it() {
        let c = cluster(5, &DOMAINS);
        let cfg = c.cfgs[0].clone();
        let (a, b) = (list(&c, &[0, 1, 2, 3]), list(&c, &[0, 1, 2, 4]));
        {
            let n = Node::open(cfg.clone()).await.unwrap();
            assert_eq!(n.placement().0, 0, "its config's list");
            assert_eq!(n.placement().1.len(), 5);
            // (version 0 is a node's own config, never another list, whichever of the two
            // would win among lists of one version: tried with many)
            for i in 0..32 {
                let mut other = a.clone();
                other[1].domain = format!("x{i}");
                assert!(
                    !n.adopt(0, other).await.unwrap(),
                    "version 0 is its config's"
                );
            }
            assert!(n.adopt(2, a.clone()).await.unwrap());
            assert!(!n.adopt(2, a.clone()).await.unwrap(), "the same list again");
            assert!(!n.adopt(1, b.clone()).await.unwrap(), "an older one");
            assert_eq!(n.placement(), (2, a.clone()));
            // lists it could not run with change nothing
            let mut twice = a.clone();
            twice[1].id = 0;
            let mut far = a.clone();
            far[1].id = 32;
            let mut nowhere = a.clone();
            nowhere[1].addr = "not an address".into();
            let mut tls = a.clone();
            tls[1].addr = tls[1].addr.replace("tcp://", "tls://");
            for (bad, why) in [(twice, "twice"), (far, "bad node id"), (tls, "TLS")] {
                let e = n.adopt(3, bad).await.unwrap_err().to_string();
                assert!(e.contains(why), "{e}");
            }
            assert!(n.adopt(3, nowhere).await.is_err());
            assert!(
                n.adopt(3, vec![])
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("no nodes")
            );
            assert_eq!(n.placement(), (2, a.clone()));
            // a place in the log of a peer the list leaves out, from before it
            n.local.store.set_peer(4, 1, 7);
            n.local.store.checkpoint().unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await; // WAL thread releases lock
        {
            let n = Node::open(cfg.clone()).await.unwrap();
            assert_eq!(n.placement(), (2, a.clone()), "from placement.json");
            assert_eq!(n.local.status().domain, "a");
            // not yet followed and handed off under the list: every peer's log from its start
            assert_eq!(n.local.store.peer(4), None, "a peer of no list it goes by");
        }
        // two lists an operator gave one version: every node ends on the same one, whichever
        // it saw first
        let mut ends = vec![];
        for (i, order) in [[&a, &b], [&b, &a]].into_iter().enumerate() {
            let mut cfg = c.cfgs[1].clone();
            cfg.data_dir = cfg.data_dir.join(format!("order-{i}"));
            let n = Node::open(cfg).await.unwrap();
            let mut took = vec![];
            for l in order {
                took.push(n.adopt(7, l.clone()).await.unwrap());
            }
            assert!(took[0]);
            ends.push((took[1], n.placement().1));
        }
        assert_eq!(ends[0].1, ends[1].1, "the same list on both");
        assert_ne!(ends[0].0, ends[1].0, "one order replaced its first list");
        // a list of a format this version does not read is refused, not read as another, in
        // streams.redb; a placement.json of a node before it is refused whatever it holds (the
        // node must not start on its config's list)
        let file = cfg.data_dir.join("placement.json");
        let text = placement_of(&cfg);
        assert!(text.contains("\"format\": 4"), "{text}");
        for other in [1, 5] {
            let other_text = text.replace("\"format\": 4", &format!("\"format\": {other}"));
            set_placement(&cfg, other_text.as_bytes());
            tokio::time::sleep(Duration::from_millis(100)).await;
            let e = format!("{:#}", Node::open(cfg.clone()).await.err().unwrap());
            assert!(e.contains(&format!("format {other}")), "{e}");
            // (a placement.json is refused whatever it holds: this release carries none)
            std::fs::write(&file, &other_text).unwrap();
            let e = format!("{:#}", Node::open(cfg.clone()).await.err().unwrap());
            assert!(e.contains("placement.json"), "{e}");
            assert!(file.exists(), "a file refused is kept");
            std::fs::remove_file(&file).unwrap();
        }
        // (a list of format 1, as it was written: it does not say how streams are placed)
        let old = r#"{"format": 1, "version": 2, "nodes": [], "handed_off": true}"#;
        set_placement(&cfg, old.as_bytes());
        tokio::time::sleep(Duration::from_millis(100)).await;
        let e = format!("{:#}", Node::open(cfg.clone()).await.err().unwrap());
        assert!(e.contains("format 1"), "{e}");
        std::fs::create_dir(&file).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(Node::open(cfg).await.is_err());
    }

    /// Why: a node that started by `Node::run` (as `icecore-node serve` does) must move its
    /// streams by itself, after its repair passes: no one calls its hand-off for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_running_node_hands_its_streams_off_by_itself() {
        let mut c = cluster(5, &DOMAINS);
        for cfg in &mut c.cfgs {
            cfg.repair_interval_ms = 50;
        }
        let stream = "session-1";
        let all = [0, 1, 2, 3, 4];
        let out = placed(stream, &all)[0];
        let mut nodes = vec![];
        for i in (0..5).filter(|&i| i != out) {
            nodes.push(start(&c, i).await);
        }
        // the node that will leave runs as a served node does
        let run = tokio::spawn(Node::run(c.cfgs[out].clone(), |_| std::future::pending()));
        let mc = client(&c).await;
        for seq in 0..4 {
            mc.append(out, &batch(stream, seq), 3).await.unwrap();
        }
        let rest: Vec<u32> = (0..5u32).filter(|&i| i as usize != out).collect();
        let place = Control::Place {
            version: 1,
            nodes: list(&c, &rest),
            rules: rules(3, &[]),
        };
        for i in 0..5 {
            mc.control(i, &place).await.unwrap();
        }
        // the stream's new node gets it from the node that leaves, with no repair of its own
        let new: Vec<usize> = placed(stream, &rest);
        let node = |i: usize| &nodes[rest.iter().position(|&r| r as usize == i).unwrap()];
        for _ in 0..200 {
            if new.iter().any(|&i| held(node(i), stream) < 4) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        for &i in &new {
            assert_eq!(held(node(i), stream), 4, "node {i}");
        }
        run.abort();
    }

    /// Why: a node gives a stream up only whole and at rest (the Placement model in crates/models/src/mesh_b.rs,
    /// Quiesce): with a write of the stream in flight it waits, and with the write over it
    /// hands off what the write left as well.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stream_with_a_write_in_flight_is_not_given_up_until_the_write_is_over() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let all = [0, 1, 2, 3, 4];
        let stream = "session-1";
        let out = placed(stream, &all)[0];
        for seq in 0..3 {
            mc.append(out, &batch(stream, seq), 3).await.unwrap();
        }
        // a write reaches the node's store and is not durable yet
        let late = Batch::parse(batch(stream, 3)).unwrap();
        assert!(matches!(
            nodes[out].local.store.reserve(&late),
            icecore_cluster::store::Reserve::New
        ));
        let rest: Vec<u32> = (0..5u32).filter(|&i| i as usize != out).collect();
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &rest)).await.unwrap());
        }
        assert_eq!(nodes[out].hand_off().await, (0, vec![]), "it waits");
        assert_eq!(held(&nodes[out], stream), 3);
        nodes[out].local.store.mark_failed(&late.id);
        assert_eq!(nodes[out].hand_off().await, (1, vec![]));
        assert_eq!(held(&nodes[out], stream), 0);
    }

    /// Why: a node gives a stream up only once each of the stream's nodes holds every batch
    /// it holds. A node that will not take one (here: it applied a delete of the stream that
    /// the leaving node has not seen yet) has not vouched, and the stream stays where it is
    /// until that is settled.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stream_is_kept_while_one_of_its_nodes_does_not_take_a_batch_of_it() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let all = [0, 1, 2, 3, 4];
        let stream = "session-1";
        let out = placed(stream, &all)[0];
        let rest: Vec<u32> = (0..5u32).filter(|&i| i as usize != out).collect();
        let new = (placed(stream, &rest).into_iter())
            .find(|i| !placed(stream, &all).contains(i))
            .expect("a node takes the stream");
        mc.append(out, &batch(stream, 0), 3).await.unwrap();
        for n in &nodes {
            assert!(n.adopt(1, list(&c, &rest)).await.unwrap());
        }
        nodes[new].local.store.set_floor(stream, 2);
        let (gave, errors) = nodes[out].hand_off().await;
        assert_eq!(gave, 0);
        assert!(
            errors.len() == 1 && errors[0].contains("did not take"),
            "{errors:?}"
        );
        assert_eq!(held(&nodes[out], stream), 1);
        // once the node that leaves has the delete too, nothing is left to hand off
        nodes[out].local.store.set_floor(stream, 2);
        assert_eq!(nodes[out].hand_off().await, (1, vec![]));
    }

    /// Why: lists follow one another. A stream a node was handing off may be the node's own
    /// again by a newer list before it was given up: the node must keep it, and stop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stream_that_is_the_node_s_again_by_a_newer_list_is_kept() {
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let all = [0, 1, 2, 3, 4];
        let stream = "session-1";
        let out = placed(stream, &all)[0];
        for seq in 0..3 {
            mc.append(out, &batch(stream, seq), 3).await.unwrap();
        }
        // it leaves the stream, and cannot hand it off yet (a write of it is in flight)
        let late = Batch::parse(batch(stream, 3)).unwrap();
        assert!(matches!(
            nodes[out].local.store.reserve(&late),
            icecore_cluster::store::Reserve::New
        ));
        let rest: Vec<u32> = (0..5u32).filter(|&i| i as usize != out).collect();
        assert!(nodes[out].adopt(1, list(&c, &rest)).await.unwrap());
        assert_eq!(nodes[out].hand_off().await, (0, vec![]));
        assert_eq!(metric(&nodes[out], "icecore_streams_leaving"), 1);
        // the next list has the node again
        assert!(
            nodes[out]
                .adopt(2, list(&c, &[0, 1, 2, 3, 4]))
                .await
                .unwrap()
        );
        nodes[out].local.store.mark_failed(&late.id);
        assert_eq!(nodes[out].hand_off().await, (0, vec![]), "none given up");
        assert_eq!(metric(&nodes[out], "icecore_streams_leaving"), 0);
        assert_eq!(metric(&nodes[out], "icecore_streams_released_total"), 0);
        assert_eq!(held(&nodes[out], stream), 3);
    }

    /// Why: a node that gave its streams up and recorded that it is done must not have them
    /// back after a crash: the record is written only once the store's checkpoint has what
    /// was given up, and where the node stands in its peers' logs. And a node that stopped
    /// before it was done looks again and follows its peers again when it starts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn what_a_node_gave_up_stays_given_up_across_a_restart() {
        let c = cluster(5, &DOMAINS);
        let stream = "session-1";
        let all = [0, 1, 2, 3, 4];
        let out = placed(stream, &all)[0];
        let rest: Vec<u32> = (0..5u32).filter(|&i| i as usize != out).collect();
        let mut others = vec![];
        for i in (0..5).filter(|&i| i != out) {
            others.push(start(&c, i).await);
        }
        let cfg = c.cfgs[out].clone();
        let file = || placement_of(&cfg);
        {
            // (no listener: its peers' own repair gets nothing from it, it hands off itself)
            let n = Node::open(cfg.clone()).await.unwrap();
            for seq in 0..3 {
                assert!(n.append(3, batch(stream, seq)).await.is_success());
            }
            for o in &others {
                o.adopt(1, list(&c, &rest)).await.unwrap();
            }
            n.adopt(1, list(&c, &rest)).await.unwrap();
            assert!(file().contains("\"handed_off\": false"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        {
            // it stopped before it handed anything off: it looks again
            let n = Node::open(cfg.clone()).await.unwrap();
            assert_eq!(held(&n, stream), 3);
            assert_eq!(n.repair_pass().await.1, Vec::<String>::new());
            assert_eq!(n.hand_off().await, (1, vec![]));
            assert!(file().contains("\"handed_off\": true"), "{}", file());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let n = Node::open(cfg).await.unwrap();
        assert_eq!(held(&n, stream), 0, "back after a restart");
        assert_eq!(n.hand_off().await, (0, vec![]));
        for &i in &placed(stream, &rest) {
            let o = &others[rest.iter().position(|&r| r as usize == i).unwrap()];
            assert_eq!(held(o, stream), 3, "node {i}");
        }
    }

    /// Why: the placement saying a list is handed off lets a restart skip following its
    /// peers from the start. A node that could not reach a peer has not seen what that peer
    /// holds for it under the list: it must not say so until a pass reached every peer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_did_not_reach_every_peer_does_not_record_the_list_as_handed_off() {
        let c = cluster(3, &DOMAINS[..3]);
        let cfg = c.cfgs[0].clone();
        let file = || placement_of(&cfg);
        let n = Node::open(cfg.clone()).await.unwrap();
        // a list that gives the node streams (node 2 is taken out, and leaves it some): one
        // that can have given it nothing leaves it nothing to look for (`gains_none`)
        n.adopt(1, list(&c, &[0, 1])).await.unwrap();
        assert_eq!(n.repair_pass().await.1.len(), 1, "its peer is not up");
        assert_eq!(n.hand_off().await, (0, vec![]));
        assert!(file().contains("\"handed_off\": false"), "{}", file());
        let peers = [start(&c, 1).await, start(&c, 2).await];
        for _ in 0..40 {
            if n.repair_pass().await.1.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // (nor while a peer goes by the list before, `settle_waits`)
        assert_eq!(n.hand_off().await, (0, vec![]));
        assert!(file().contains("\"handed_off\": false"), "{}", file());
        // (this node serves no peer here: they take the list from the operator)
        for p in &peers {
            assert!(p.adopt(1, list(&c, &[0, 1])).await.unwrap());
        }
        assert_eq!(n.hand_off().await, (0, vec![]));
        assert!(file().contains("\"handed_off\": true"), "{}", file());
    }

    /// Why: `icecore_under_replicated_batches` is what an operator alerts on. A batch counted
    /// for a node that was down, and has since been taken out of the list, would be counted
    /// until retention took it: that node is asked for nothing any more, and confirms nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_is_not_counted_below_target_for_a_node_taken_out_of_the_list() {
        let c = cluster(5, &DOMAINS);
        let all = [0, 1, 2, 3, 4];
        let stream = "session-1";
        let its = placed(stream, &all);
        let (first, down) = (its[0], its[2]);
        let mut nodes = vec![];
        for i in (0..5).filter(|&i| i != down) {
            nodes.push((i, start(&c, i).await));
        }
        let node = |i: usize| &nodes.iter().find(|(n, _)| *n == i).unwrap().1;
        let mc = client(&c).await;
        mc.append(first, &batch(stream, 0), 2).await.unwrap();
        let under = |want: u64| async move {
            for _ in 0..200 {
                if metric(node(first), "icecore_under_replicated_batches") == want {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("not {want}:\n{}", node(first).local.metrics());
        };
        under(1).await;
        // a node that is not the stream's leaves: the one that is down is still waited for
        let other = (0..5).find(|i| !its.contains(i)).unwrap();
        let rest: Vec<u32> = (0..5u32).filter(|&i| i as usize != other).collect();
        assert_eq!(placed(stream, &rest), its);
        for (_, n) in &nodes {
            assert!(n.adopt(1, list(&c, &rest)).await.unwrap());
        }
        under(1).await;
        let rest: Vec<u32> = rest.into_iter().filter(|&i| i as usize != down).collect();
        assert!(placed(stream, &rest).contains(&first));
        for (_, n) in &nodes {
            assert!(n.adopt(2, list(&c, &rest)).await.unwrap());
        }
        under(0).await;
    }

    /// Why: a compacted stream's newest values are kept outside the log. A node that gave
    /// the stream up must not go on holding them: if the stream came back, values from
    /// before would stand beside what its nodes hold now.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_compacted_stream_given_up_leaves_no_values_behind() {
        let mut c = cluster(5, &DOMAINS);
        let stream = "state";
        for cfg in &mut c.cfgs {
            let compacted = icecore_cluster::node::StreamConfig {
                compacted: true,
                ..Default::default()
            };
            cfg.streams.insert(stream.into(), compacted);
        }
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let all = [0, 1, 2, 3, 4];
        let out = placed(stream, &all)[0];
        let log = Batch::parse(batch(stream, 0)).unwrap().id.log;
        let put = Batch::encode_keyed(&log, 0, &[(1, b"key", b"value")]).unwrap();
        assert!(nodes[out].append(3, put).await.is_success());
        assert_eq!(nodes[out].local.latest(stream).len(), 1);
        let rest: Vec<u32> = (0..5u32).filter(|&i| i as usize != out).collect();
        for n in &nodes {
            n.adopt(1, list(&c, &rest)).await.unwrap();
        }
        assert_eq!(nodes[out].hand_off().await, (1, vec![]));
        assert_eq!(nodes[out].local.latest(stream).len(), 0);
        for &i in &placed(stream, &rest) {
            assert_eq!(nodes[i].local.latest(stream).len(), 1, "node {i}");
        }
    }

    /// Why: a delete takes its floor from what enough of the stream's nodes hold. While a
    /// stream may be moving it asks every node, and must still count only the stream's own:
    /// nodes that do not hold the stream answer with nothing, and with their answers counted
    /// a delete would go ahead knowing none of the writers its absent nodes hold.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delete_counts_the_answers_of_the_stream_s_nodes_only() {
        let c = cluster(5, &DOMAINS);
        let stream = "session-1";
        let all = [0, 1, 2, 3, 4];
        let its = placed(stream, &all);
        // one of the stream's nodes and the two that do not hold it are up
        let mut up = vec![];
        for i in (0..5).filter(|i| *i == its[0] || !its.contains(i)) {
            up.push((i, start(&c, i).await));
        }
        let holder = &up.iter().find(|(i, _)| *i == its[0]).unwrap().1;
        assert!(holder.append(1, batch(stream, 0)).await.is_success());
        let e = holder.delete_stream(stream).await.unwrap_err().to_string();
        assert!(
            e.contains("asks 2 nodes for its writers: 1 answered"),
            "{e}"
        );
        assert_eq!(held(holder, stream), 1);
    }

    /// Why: the placement records that a node has handed off every stream a list took
    /// from it, so a restart need not look through its streams again. If that cannot be
    /// written the node says so and tries again; it must not record what is not on disk.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_cannot_write_its_placement_file_says_so_and_tries_again() {
        let c = cluster(5, &DOMAINS);
        let cfg = c.cfgs[0].clone();
        let n = Node::open(cfg.clone()).await.unwrap();
        // (a failpoint fails the placement's writes)
        let db = n.local.store.db();
        db.set_failpoint(Some("placement:write"));
        let e = n.adopt(1, list(&c, &[0])).await.unwrap_err().to_string();
        assert!(!e.is_empty());
        assert_eq!(
            n.placement().0,
            0,
            "a list that is not on disk is not gone by"
        );
        db.set_failpoint(None);
        assert!(n.adopt(1, list(&c, &[0])).await.unwrap());
        let file = || placement_of(&cfg);
        // not before a repair pass has followed its peers under the list (it has none here)
        assert_eq!(n.hand_off().await, (0, vec![]));
        assert!(file().contains("\"handed_off\": false"), "{}", file());
        assert_eq!(n.repair_pass().await, (0, vec![]));
        db.set_failpoint(Some("placement:write"));
        let (gave, errors) = n.hand_off().await;
        assert_eq!(gave, 0);
        assert!(
            errors.len() == 1 && errors[0].contains("placement"),
            "{errors:?}"
        );
        db.set_failpoint(None);
        assert_eq!(n.hand_off().await, (0, vec![]));
        assert!(file().contains("\"handed_off\": true"), "{}", file());
        // and it is written once, not by every pass
        db.set_failpoint(Some("placement:write"));
        assert_eq!(n.hand_off().await, (0, vec![]));
        // two nodes at one address would be one node vouching twice
        let mut twice = list(&c, &[0, 1, 2]);
        twice[2].addr = twice[1].addr.clone();
        let e = n.adopt(2, twice).await.unwrap_err().to_string();
        assert!(e.contains("given twice"), "{e}");
    }
    #[derive(Clone, Debug)]
    enum Op {
        /// A client appends the stream's next batch through a node, asking for copies.
        Append(usize, usize, u8),
        /// The operator's next list (one of `LISTS`) reaches these nodes (a mask).
        Place(usize, u8),
        Repair(usize),
        HandOff(usize),
    }

    /// The lists an operator gives: all five nodes, then with a node taken out, and back.
    const LISTS: [&[u32]; 4] = [&[0, 1, 2, 3, 4], &[0, 1, 3, 4], &[1, 2, 3, 4], &[0, 1, 2]];

    fn ops() -> impl proptest::strategy::Strategy<Value = Vec<Op>> {
        use proptest::prelude::*;
        let op = prop_oneof![
            5 => (0usize..3, 0usize..5, 1u8..3).prop_map(|(s, n, c)| Op::Append(s, n, c)),
            2 => (0usize..4, 1u8..32).prop_map(|(l, to)| Op::Place(l, to)),
            2 => (0usize..5).prop_map(Op::Repair),
            3 => (0usize..5).prop_map(Op::HandOff),
        ];
        proptest::collection::vec(op, 1..30)
    }

    fn run(ops: Vec<Op>) -> Result<(), proptest::test_runner::TestCaseError> {
        use proptest::prelude::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = grown(3);
            let mut nodes = vec![];
            for i in 0..5 {
                nodes.push(start(&c, i).await);
            }
            // (an append that cannot be acknowledged while the nodes disagree gives up soon)
            let mc = MeshClient::new(c.addrs.clone(), "secret-token".into()).unwrap();
            let mut mc = Arc::into_inner(mc).unwrap();
            mc.append_deadline = Duration::from_millis(300);
            let streams = ["s0", "s1", "tenant/s2"];
            // the reference (the Placement model in crates/models/src/mesh_b.rs): the batches acknowledged, each with
            // the copies it was acknowledged at; the newest list issued
            let mut acked: Vec<Vec<u8>> = vec![vec![]; 3];
            let (mut version, mut newest): (u64, &[u32]) = (0, &[0, 1, 2]);
            let id = |s: usize, seq: usize| Batch::parse(batch(streams[s], seq as u64)).unwrap().id;
            for op in ops {
                match op {
                    Op::Append(s, node, copies) => {
                        let b = batch(streams[s], acked[s].len() as u64);
                        // (unknown: the same batch is the stream's next again)
                        if let Ok(r) = mc.append(node, &b, copies).await {
                            prop_assert!(r.ack.nodes.count_ones() >= copies as u32, "{:?}", r);
                            acked[s].push(copies);
                        }
                    }
                    Op::Place(l, to) => {
                        (version, newest) = (version + 1, LISTS[l]);
                        for (i, n) in nodes.iter().enumerate() {
                            if to & (1 << i) != 0 {
                                let took = n.adopt(version, list(&c, newest));
                                prop_assert!(took.await.unwrap(), "node {} at {}", i, version);
                            }
                        }
                    }
                    Op::Repair(node) => drop(nodes[node].repair_pass().await),
                    Op::HandOff(node) => drop(nodes[node].hand_off().await),
                }
                // AckedDurable: whatever lists the nodes go by, an acknowledged batch is on
                // as many nodes as it was acknowledged at
                for (s, of_stream) in acked.iter().enumerate() {
                    for (seq, &copies) in of_stream.iter().enumerate() {
                        let on = |n: &&Arc<Node>| n.local.store.get(&id(s, seq)).is_some();
                        let on = nodes.iter().filter(on).count();
                        prop_assert!(on >= copies as usize, "{:?} is on {}", id(s, seq), on);
                    }
                }
            }
            // Settled: once every node goes by the newest list and has handed off what is no
            // longer its own, each stream is on its nodes, whole, and on no other
            // (a cluster that grew has no list all its nodes agree on until it is given one:
            // the nodes added have all five in their configs, the others have three)
            if version == 0 {
                (version, newest) = (1, LISTS[0]);
            }
            for n in &nodes {
                let _ = n.adopt(version, list(&c, newest)).await.unwrap();
            }
            settle(&nodes).await;
            for (s, stream) in streams.iter().enumerate() {
                let its = placed(stream, newest);
                for (i, n) in nodes.iter().enumerate() {
                    let held = held(n, stream);
                    // (a batch that was not acknowledged may be there too, on every node of it)
                    let whole = held >= acked[s].len() && held <= acked[s].len() + 1;
                    prop_assert!(
                        if its.contains(&i) { whole } else { held == 0 },
                        "{} on node {}: {} (placed on {:?}; every node holds {:?}; acked {:?})",
                        stream,
                        i,
                        held,
                        its,
                        nodes
                            .iter()
                            .map(|n| self::held(n, stream))
                            .collect::<Vec<_>>(),
                        acked[s]
                    );
                    prop_assert!(read(&mc, i, stream).await >= acked[s].len());
                }
                let all: Vec<usize> = its.iter().map(|&i| held(&nodes[i], stream)).collect();
                prop_assert!(
                    all.iter().all(|h| *h == all[0]),
                    "{} differs: {:?}",
                    stream,
                    all
                );
            }
            Ok(())
        })
    }

    /// Why: node 2 followed node 3's log under a list that left node 2 out, then went by a list
    /// that left node 3 out (which put it back at the start of its peers' logs, but only of
    /// those in that list), then by one with both: its place in node 3's log was still the one
    /// from when it held nothing, past the batch it now lacked, and repair never fetched it
    /// (the nightly's minimal input, 2026-11-26).
    #[test]
    fn nightly_2026_11_26_minimal_input() {
        let ops = || {
            vec![
                Op::Place(1, 20),
                Op::Append(2, 3, 1),
                Op::Repair(2),
                Op::Place(3, 20),
                Op::Place(0, 1),
            ]
        };
        let mut fails = vec![];
        for i in 0..20 {
            if let Err(e) = run(ops()) {
                fails.push(format!("run {i}: {e}"));
            }
        }
        assert!(
            fails.is_empty(),
            "{} of 20 failed: {:#?}",
            fails.len(),
            fails
        );
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig { cases: 12, ..Default::default() })]
        /// Why: an operator changes the list of nodes while clients write, and the list
        /// reaches the nodes one by one, so they disagree for a while on where a stream is.
        /// Whatever the order, an acknowledged batch keeps its copies, and once the nodes
        /// agree every stream is whole on its nodes (the model of the Placement model in crates/models/src/mesh_b.rs).
        #[test]
        fn streams_keep_their_copies_while_the_list_of_nodes_changes(ops in ops()) {
            run(ops)?;
        }
    }
}

/// The node's own view of its copies and peers (`/metrics`), against what the test did to the
/// cluster.
mod model_metrics {
    use super::*;
    use std::collections::BTreeMap;

    /// A metric's series, by their labels (or `""` unlabelled).
    fn series(m: &str, name: &str) -> BTreeMap<String, f64> {
        (m.lines())
            .filter_map(|l| {
                let rest = l.strip_prefix(name)?;
                let (labels, v) = match rest.strip_prefix('{') {
                    Some(r) => r.rsplit_once("} ")?,
                    None => ("", rest.strip_prefix(' ')?),
                };
                Some((labels.to_string(), v.parse().ok()?))
            })
            .collect()
    }

    fn one(m: &str, name: &str, labels: &str) -> f64 {
        series(m, name)[labels]
    }

    /// Waits for the node's count of batches below target to reach `want`: an append's
    /// attempts at every peer end after its ack, and the count follows them.
    async fn under_reaches(n: &Node, want: f64) {
        let t = std::time::Instant::now();
        loop {
            let m = n.local.metrics();
            let got = one(&m, "icecore_under_replicated_batches", "");
            if got == want {
                return;
            }
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "{got} != {want}:\n{m}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        // (two events, sequences 2 seq and 2 seq + 1: a count of events is not one of batches)
        let e = format!("event {seq}");
        Batch::encode(
            &log,
            2 * seq,
            &[(seq, e.as_bytes()), (seq, b"and one more")],
        )
        .unwrap()
    }

    /// Why: an ack needs 2 copies and the node tries for 3. A batch left at 2 (a peer down,
    /// repair behind) is one more fault from loss, and nothing showed it: Redpanda's
    /// under-replicated gauge is what a market-data deployment alerts on. It counts what the accepting
    /// node sent and a peer did not confirm, rises while the peer is down, and falls once the
    /// peer has repaired and the node's own repair pass sees the copies in the peer's log. The
    /// peer that was up is up and timed; the one down is not; what repair fetched is counted
    /// under the peer it came from, as copies of the stream.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn copies_below_target_rise_while_a_peer_is_down_and_fall_after_repair() {
        let mut c = cluster(3, &["a", "b", "c"]);
        // every copy is counted by whether the peer answered: the node waits for the answer
        // (a peer down refuses the connection at once), not a second that a loaded
        // machine's fsync can outlast
        for cfg in &mut c.cfgs {
            cfg.rpc_timeout_ms = 60_000;
        }
        let n0 = start(&c, 0).await;
        let n1 = start(&c, 1).await;
        let mut bytes = 0.0;
        for seq in 0..5 {
            let b = batch("s", seq);
            bytes += b.len() as f64;
            assert!(n0.append(2, b).await.is_success());
        }
        under_reaches(&n0, 5.0).await;
        let m = n0.local.metrics();
        assert_eq!(one(&m, "icecore_peer_up", "peer=\"1\""), 1.0, "{m}");
        assert_eq!(one(&m, "icecore_peer_up", "peer=\"2\""), 0.0, "{m}");
        assert_eq!(
            one(&m, "icecore_replicate_seconds_count", "peer=\"1\""),
            5.0,
            "{m}"
        );
        assert_eq!(
            one(&m, "icecore_replicate_seconds_count", "peer=\"2\""),
            0.0,
            "{m}"
        );
        assert_eq!(
            one(&m, "icecore_append_seconds_count", "outcome=\"ok\""),
            5.0,
            "{m}"
        );
        assert_eq!(
            one(&m, "icecore_appended_events_total", "stream=\"*\""),
            10.0,
            "{m}"
        );
        assert_eq!(
            one(&m, "icecore_appended_bytes_total", "stream=\"*\""),
            bytes,
            "{m}"
        );
        let m1 = n1.local.metrics();
        assert_eq!(
            one(&m1, "icecore_replicated_events_total", "stream=\"*\""),
            10.0,
            "{m1}"
        );
        let ok = "kind=\"replicate\",outcome=\"ok\"";
        assert_eq!(one(&m1, "icecore_requests_total", ok), 5.0, "{m1}");
        assert_eq!(
            one(&m1, "icecore_replicated_bytes_total", "stream=\"*\""),
            bytes,
            "{m1}"
        );
        assert_eq!(
            one(&m1, "icecore_under_replicated_batches", ""),
            0.0,
            "a copy is no accept"
        );

        let n2 = start(&c, 2).await;
        assert!(pass(&n2).await.1.is_empty());
        let m2 = n2.local.metrics();
        assert_eq!(
            one(&m2, "icecore_repair_fetched_bytes_total", "peer=\"0\""),
            bytes,
            "{m2}"
        );
        assert_eq!(
            one(&m2, "icecore_repair_fetched_bytes_total", "peer=\"1\""),
            0.0,
            "{m2}"
        );
        assert_eq!(
            one(&m2, "icecore_replicated_events_total", "stream=\"*\""),
            10.0,
            "{m2}"
        );
        assert_eq!(
            one(&m2, "icecore_replicated_bytes_total", "stream=\"*\""),
            bytes,
            "{m2}"
        );
        // the accepting node learns of the copies from its own pass over the peer's log
        assert_eq!(
            one(&n0.local.metrics(), "icecore_under_replicated_batches", ""),
            5.0
        );
        // (its failed replicates marked the peer down for a moment)
        let t = std::time::Instant::now();
        while !pass(&n0).await.1.is_empty() {
            assert!(t.elapsed() < Duration::from_secs(10));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let m = n0.local.metrics();
        assert_eq!(one(&m, "icecore_under_replicated_batches", ""), 0.0, "{m}");
        assert_eq!(one(&m, "icecore_peer_up", "peer=\"2\""), 1.0, "{m}");
        // with every peer up, a batch reaches all three and is never counted
        assert!(n0.append(3, batch("s", 5)).await.is_success());
        under_reaches(&n0, 0.0).await;
        assert_eq!(
            one(
                &n0.local.metrics(),
                "icecore_replicate_seconds_count",
                "peer=\"2\""
            ),
            1.0
        );
    }

    /// Why: a batch no node holds any more (retention or a delete took it) can never get its
    /// third copy: left counted, the gauge would stay up for good after one outage. A
    /// retention pass forgets those, and only those.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_the_node_no_longer_holds_is_not_counted_below_target() {
        let c = cluster(3, &["a", "b", "c"]);
        let n0 = start(&c, 0).await;
        let _n1 = start(&c, 1).await;
        for (stream, n) in [("gone", 3), ("kept", 2)] {
            for seq in 0..n {
                assert!(n0.append(2, batch(stream, seq)).await.is_success());
            }
        }
        under_reaches(&n0, 5.0).await;
        n0.local.apply_retention().await.unwrap();
        under_reaches(&n0, 5.0).await; // all still held
        n0.delete_stream("gone").await.unwrap();
        // (the delete is a record of the node's own, sent to the same peers)
        under_reaches(&n0, 6.0).await;
        n0.local.apply_retention().await.unwrap();
        // the deleted stream's batches go, the delete's record and the rest stay
        under_reaches(&n0, 3.0).await;
    }

    /// Why: who is connected and what they ask, and how it goes: a token that does not
    /// authenticate was invisible (a client misconfigured after a rotation), and what readers
    /// fetch per stream replaces Redpanda's consume bytes once the archivers read Icecore.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn requests_connections_and_what_readers_fetched_are_counted() {
        let c = cluster(1, &["a"]);
        let n0 = start(&c, 0).await;
        let mc = client(&c).await;
        let mut sub = mc.tail(0, "s", vec![]).await.unwrap();
        let mut sent = 0.0;
        for seq in 0..3 {
            let b = batch("s", seq);
            sent += b.len() as f64;
            assert!(mc.append(0, &b, 1).await.unwrap().ack.is_success());
        }
        for _ in 0..3 {
            sub.next().await.unwrap().unwrap();
        }
        let fetched = |n: &Node| {
            one(
                &n.local.metrics(),
                "icecore_read_bytes_total",
                "stream=\"*\"",
            )
        };
        assert_eq!(fetched(&n0), sent, "a feed's batches");
        let cursor = Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let f = mc
            .call(
                0,
                Kind::Control,
                Bytes::from(serde_json::to_vec(&cursor).unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(f.body.len() as f64, sent + 3.0 * 4.0);
        assert_eq!(fetched(&n0), 2.0 * sent + 12.0, "and a cursor read's frame");
        let read = Control::Read {
            stream: "s".into(),
            from_time_us: 0,
            limit: 10,
        };
        let ControlResp::Read { events, .. } = mc.control(0, &read).await.unwrap() else {
            panic!()
        };
        assert_eq!(events.len(), 6);
        assert!(mc.control(0, &Control::Status).await.is_ok());
        let bad = MeshClient::new(c.addrs.clone(), "wrong".into()).unwrap();
        assert!(bad.control(0, &Control::Status).await.is_err());
        let m = n0.local.metrics();
        let req = |kind: &str, outcome: &str| {
            one(
                &m,
                "icecore_requests_total",
                &format!("kind=\"{kind}\",outcome=\"{outcome}\""),
            )
        };
        assert_eq!(req("append", "ok"), 3.0, "{m}");
        assert_eq!(req("subscribe", "ok"), 1.0, "{m}");
        assert_eq!(req("read", "ok"), 2.0, "{m}");
        assert_eq!(req("control", "ok"), 1.0, "{m}");
        assert_eq!(req("hello", "unauthenticated"), 1.0, "{m}");
        assert!(req("hello", "ok") >= 1.0, "{m}");
        // (every kind by every outcome: hello, append, replicate, read, commit, control,
        // subscribe, hash_only)
        assert_eq!(series(&m, "icecore_requests_total").len(), 8 * 4);
        let read = one(&m, "icecore_read_bytes_total", "stream=\"*\"") - 2.0 * sent - 12.0;
        assert!(read > 3.0 * 7.0, "and a read's answer (its events): {m}");
        assert!(
            one(&m, "icecore_connections", "role=\"client\"") >= 1.0,
            "{m}"
        );
        assert_eq!(one(&m, "icecore_connections", "role=\"peer\""), 0.0, "{m}");
        drop((sub, mc, bad));
        let t = std::time::Instant::now();
        while one(&n0.local.metrics(), "icecore_connections", "role=\"client\"") > 0.0 {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "a closed connection is not counted"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Why: a client retries a batch whose ack it lost; once the retry reaches the peer that
    /// was down, nothing is left for repair to confirm, and the gauge falls with no pass.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retry_that_reaches_every_peer_is_not_counted_below_target() {
        let c = cluster(3, &["a", "b", "c"]);
        let n0 = start(&c, 0).await;
        let _n1 = start(&c, 1).await;
        let b = batch("s", 0);
        assert!(n0.append(2, b.clone()).await.is_success());
        let under = |n: &Node| one(&n.local.metrics(), "icecore_under_replicated_batches", "");
        under_reaches(&n0, 1.0).await;
        let _n2 = start(&c, 2).await;
        // (the failed replicate marked the peer down for a moment)
        let t = std::time::Instant::now();
        while under(&n0) > 0.0 {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "the retry never reached peer 2"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(n0.append(2, b.clone()).await.is_success());
        }
        let m = n0.local.metrics();
        assert!(
            one(&m, "icecore_append_seconds_count", "outcome=\"duplicate\"") >= 1.0,
            "{m}"
        );
    }
}
/// What a node holds in memory for its connections (docs/MEMORY.md).
mod props_memory {
    use super::*;
    use icecore_cluster::rpc::RpcClient;

    async fn connect(c: &Cluster, i: usize) -> RpcClient {
        let t = Duration::from_secs(5);
        let conn = icecore_cluster::transport::connect(&c.addrs[i], t)
            .await
            .unwrap();
        let hello = Hello {
            token: "secret-token".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        conn.call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
            .await
            .unwrap();
        conn
    }

    fn batch(stream: &str, writer: &str, seq: u64, size: usize) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &vec![seq as u8; size][..])]).unwrap()
    }

    /// Why: appends in flight are bytes in the node's memory, and before `inflight_bytes` only
    /// their number was bounded (16,384 of up to 8 MiB). Whatever the connections send at
    /// once, the node holds no more than the budget, or one request that is larger than it
    /// (which must still pass: a budget below a batch must not refuse the batch for good),
    /// on the peers' side as on the clients', and every append is still acknowledged on 3.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn requests_in_flight_hold_no_more_than_the_budget_and_all_complete() {
        // (no request here waits on one queued behind it: a node's clients' budget waits on its
        // peers', which wait on their logs alone, and one request over the budget passes once
        // those admitted before it are done. What bounds the test is its work: about five
        // appends at a time through 256 KiB, each synced on three nodes, which a loaded runner
        // under llvm-cov took more than the 60 s a call had. Each connection sends 12, still
        // 13 times the budget at once, and a call and a replicate wait PATIENCE)
        let mut c = cluster(3, &["a", "b", "c"]);
        let (budget, size) = (256 << 10, 48 << 10);
        for cfg in &mut c.cfgs {
            cfg.inflight_bytes = budget;
            // a replicate waits its turn at the peer's budget (as the appends do here): the
            // node waits for the peer's answer as long as the test waits for the node's
            cfg.rpc_timeout_ms = PATIENCE.as_millis() as u64;
        }
        let nodes = start_all(&c).await;
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watch = {
            let (nodes, done) = (nodes.clone(), done.clone());
            tokio::spawn(async move {
                let mut most = (0, 0);
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    for n in &nodes {
                        let (clients, peers) = n.local.admitted_bytes();
                        most = (most.0.max(clients), most.1.max(peers));
                    }
                    tokio::task::yield_now().await;
                }
                most
            })
        };
        let mut tasks = vec![];
        for k in 0..6 {
            let conn = connect(&c, 0).await;
            tasks.push(tokio::spawn(async move {
                let w = format!("w{k}");
                let calls = (0..12u64).map(|seq| {
                    // (one of each connection is larger than the whole budget)
                    let size = if seq == 7 { 300 << 10 } else { size };
                    let body = encode_append(3, &batch("s", &w, seq, size));
                    conn.call(Kind::Append, body, PATIENCE)
                });
                for f in futures::future::join_all(calls).await {
                    let ack = Ack::decode(f.unwrap().body).unwrap();
                    assert!(ack.status == AckStatus::Ok && ack.copies == 3, "{ack:?}");
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        let (clients, peers) = watch.await.unwrap();
        // the budget, or the one request over it alone (its frame's body: the batch and a byte)
        let one = (300 << 10) + 600;
        assert!(
            clients <= budget.max(one),
            "{clients} bytes of clients' requests in flight"
        );
        assert!(
            peers <= budget.max(one),
            "{peers} bytes of peers' requests in flight"
        );
        assert!(
            clients > size,
            "the appends were in flight together: {clients}"
        );
        for n in &nodes {
            assert_eq!(n.local.admitted_bytes(), (0, 0), "all of it is given back");
        }
    }

    /// Why: an answer is one frame. A fetch of more batches than a frame holds answers with
    /// those that fit, and a frame that is no request is an error, not a node that guesses.
    #[tokio::test]
    async fn a_fetch_answers_within_a_frame_and_a_frame_that_is_no_request_is_refused() {
        let mut c = cluster(1, &["a"]);
        (c.cfgs[0].target_copies, c.cfgs[0].segment_size) = (1, 32 << 20);
        start(&c, 0).await;
        let conn = connect(&c, 0).await;
        let t = Duration::from_secs(30);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..3 {
            let body = encode_append(1, &batch("s", "w", seq, 6 << 20));
            let ack = Ack::decode(conn.call(Kind::Append, body, t).await.unwrap().body).unwrap();
            assert!(ack.is_success());
        }
        let ids = (0..3)
            .map(|first_seq| BatchId {
                log: log.clone(),
                first_seq,
            })
            .collect();
        let ask = Bytes::from(serde_json::to_vec(&Control::Fetch { ids }).unwrap());
        let f = conn.call(Kind::Control, ask, t).await.unwrap();
        assert!(
            f.body.len() <= MAX_FRAME_BYTES && f.body.len() > 12 << 20,
            "{}",
            f.body.len()
        );
        // two batches that together are a few hundred bytes under a frame: with the answer's
        // own header they are over it, so the answer is the first
        let big = (8 << 20) - 400;
        let log = LogId {
            stream: "t".into(),
            ..log
        };
        for seq in 0..2 {
            let body = encode_append(1, &batch("t", "w", seq, big));
            let ack = Ack::decode(conn.call(Kind::Append, body, t).await.unwrap().body).unwrap();
            assert!(ack.is_success());
        }
        let ids = (0..2)
            .map(|first_seq| BatchId {
                log: log.clone(),
                first_seq,
            })
            .collect();
        let ask = Bytes::from(serde_json::to_vec(&Control::Fetch { ids }).unwrap());
        let f = conn.call(Kind::Control, ask, t).await.unwrap();
        assert!(
            f.body.len() > big && f.body.len() <= MAX_FRAME_BYTES - 1024,
            "{}",
            f.body.len()
        );
        // and two that with their lengths are exactly what an answer may hold: both
        let over = batch("u", "w", 0, 0).len();
        let first = (8 << 20) - 600;
        let second = MAX_FRAME_BYTES - 1024 - 4 - (first + over) - over;
        let log = LogId {
            stream: "u".into(),
            ..log
        };
        for (seq, size) in [(0, first), (1, second)] {
            let body = encode_append(1, &batch("u", "w", seq, size));
            let ack = Ack::decode(conn.call(Kind::Append, body, t).await.unwrap().body).unwrap();
            assert!(ack.is_success());
        }
        let ids = (0..2)
            .map(|first_seq| BatchId {
                log: log.clone(),
                first_seq,
            })
            .collect();
        let ask = Bytes::from(serde_json::to_vec(&Control::Fetch { ids }).unwrap());
        let f = conn.call(Kind::Control, ask, t).await.unwrap();
        assert_eq!(f.body.len(), MAX_FRAME_BYTES - 1020);
        let e = conn.call(Kind::Ack, Bytes::new(), t).await.unwrap_err();
        assert!(e.to_string().contains("unexpected frame"), "{e}");
    }

    /// Why: until its hello is read a connection is anyone's. A first frame may claim no more
    /// than a hello needs: before, anyone who could reach the port could have the node hold
    /// 16 MiB per connection for as long as a hello may take.
    #[tokio::test]
    async fn a_first_frame_larger_than_a_hello_closes_the_connection() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let c = cluster(1, &["a"]);
        start(&c, 0).await;
        let at = c.addrs[0].to_string();
        let mut s = tokio::net::TcpStream::connect(at.trim_start_matches("tcp://"))
            .await
            .unwrap();
        let claim = (icecore_cluster::node::MAX_HELLO_BYTES + 1) as u32;
        s.write_all(&claim.to_le_bytes()).await.unwrap();
        // closed on the length alone: nothing of the frame was sent
        let mut b = [0u8; 1];
        let end = tokio::time::timeout(Duration::from_secs(2), s.read(&mut b)).await;
        assert!(matches!(end, Ok(Ok(0)) | Ok(Err(_))), "{end:?}");
        // and a hello still gets in
        connect(&c, 0).await;
    }

    /// Why: a reader that stops reading must cost the node what its connection may queue, and
    /// nobody else anything: other connections are served meanwhile, and when the reader
    /// reads again its feeds and answers all arrive (a meter that leaked would stall them).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_that_stops_reading_stalls_only_itself_and_loses_nothing() {
        let mut c = cluster(1, &["a"]);
        c.cfgs[0].target_copies = 1;
        c.cfgs[0].segment_size = 8 << 20;
        start(&c, 0).await;
        let mc = client(&c).await;
        let (n, size) = (40u64, 1 << 20);
        for seq in 0..n {
            let r = mc.append(0, &batch("s", "w", seq, size), 1).await.unwrap();
            assert!(r.ack.is_success());
        }
        // 40 MiB of batches, wanted by 8 feeds and 8 reads at once on a connection that takes
        // none of it: more than a connection may queue (`CONN_OUT_BYTES`), several times over
        let stalled = connect(&c, 0).await;
        let sub = Subscribe {
            stream: "s".into(),
            cursor: vec![],
        };
        let sub = Bytes::from(serde_json::to_vec(&sub).unwrap());
        let mut feeds = vec![];
        for _ in 0..8 {
            feeds.push(
                stalled
                    .subscribe(Kind::Subscribe, sub.clone(), 1)
                    .await
                    .unwrap(),
            );
        }
        let read = Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 8 << 20,
            times: false,
        };
        let read = Bytes::from(serde_json::to_vec(&read).unwrap());
        let reads: Vec<_> = (0..8)
            .map(|_| stalled.call(Kind::Control, read.clone(), Duration::from_secs(60)))
            .collect();
        tokio::time::sleep(Duration::from_millis(300)).await;
        // another connection is served
        let r = mc.append(0, &batch("s", "w", n, 100), 1).await.unwrap();
        assert!(r.ack.is_success());
        assert!(matches!(
            mc.control(0, &Control::Status).await.unwrap(),
            ControlResp::Status(_)
        ));
        // the reader reads again: every feed carries every batch, and every read is answered
        let all = feeds.into_iter().map(|mut rx| async move {
            let mut got = 0;
            while got < n + 1 {
                let f = tokio::time::timeout(Duration::from_secs(30), rx.recv()).await;
                let f = f.expect("a feed stalled").expect("a feed ended");
                got += !f.body.is_empty() as u64;
            }
        });
        let (_, answers) = tokio::join!(
            futures::future::join_all(all),
            futures::future::join_all(reads)
        );
        for a in answers {
            assert_eq!(a.unwrap().kind, Kind::Batches);
        }
    }

    /// Why: `hot_streams_bytes` is what the streams in RAM may cost, and it held only at the
    /// end of a retention pass: between passes every stream written or read stayed. The node
    /// now looks every `RELIEF_MS`: with no pass at all, the streams in RAM come back under
    /// the budget (plus those of the active segment, which cannot leave), and each still reads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn streams_leave_ram_between_passes_once_they_cost_more_than_the_budget() {
        let mut c = cluster(1, &["a"]);
        c.cfgs[0].target_copies = 1;
        // 32 streams' worth; a 1 MiB segment holds 15 batches of 64 KiB
        c.cfgs[0].hot_streams_bytes = 32 * (1024 + 512);
        let node = start(&c, 0).await;
        let mc = client(&c).await;
        let (n, size) = (300u64, 64 << 10);
        let settled = |node: Arc<Node>| async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let hot = node.local.store.hot_stats().hot;
                // the budget, an eighth over it before the node looks, the active segment's
                if hot <= 32 + 4 + 16 {
                    return;
                }
                assert!(std::time::Instant::now() < deadline, "{hot} streams in RAM");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        for j in 0..n {
            let r = mc
                .append(0, &batch(&format!("s{j}"), "w", 0, size), 1)
                .await
                .unwrap();
            assert!(r.ack.is_success());
        }
        settled(node.clone()).await;
        // read back, every one from disk: they do not pile up in RAM either
        for j in 0..n {
            let stream = format!("s{j}");
            let (got, _) = node
                .local
                .store
                .read_cursor(&stream, &Default::default(), 1 << 20)
                .unwrap();
            assert_eq!(got.len(), 1, "{stream}");
        }
        settled(node).await;
    }

    /// Why: a node decompresses a client's lz4 block before it acknowledges it (to refuse
    /// one that does not decompress), and a block of zeros a thousandth of its length
    /// would make each request in flight hold its whole raw length while its frame paid a
    /// kilobyte: 32 MiB a request, whatever `inflight_bytes` says. A compressed append is
    /// charged its raw length too, so the budget bounds what the node decompresses at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compressed_appends_in_flight_are_charged_their_raw_length() {
        let mut c = cluster(1, &["a"]);
        let (budget, raw) = (3 << 20, 1 << 20);
        c.cfgs[0].target_copies = 1;
        c.cfgs[0].inflight_bytes = budget;
        // the appends wait for their fsync while the test holds it: they stay in flight
        let hold = Arc::new(std::sync::Mutex::new(()));
        c.cfgs[0].storage_failpoints.hold_data_sync = Some(hold.clone());
        let nodes = [start(&c, 0).await];
        // (the syncs held on a thread of their own until the test lets go)
        let (go, gone) = std::sync::mpsc::channel::<()>();
        let (held, holding) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _g = hold.lock().unwrap();
            held.send(()).unwrap();
            let _ = gone.recv();
        });
        holding.recv().unwrap();
        let zeros = vec![0u8; raw];
        let mut tasks = vec![];
        for k in 0..8 {
            let conn = connect(&c, 0).await;
            let log = LogId {
                stream: "s".into(),
                writer: format!("w{k}"),
                epoch: 1,
            };
            let z = Batch::encode_compressed(&log, 0, &[(0, b"", &zeros[..])]).unwrap();
            assert!(z.len() < raw / 100, "{} bytes", z.len());
            tasks.push(tokio::spawn(async move {
                conn.call(Kind::Append, encode_append(1, &z), PATIENCE)
                    .await
                    .unwrap()
            }));
        }
        let t = std::time::Instant::now();
        while nodes[0].local.admitted_bytes().0 < 2 * raw {
            assert!(
                t.elapsed() < Duration::from_secs(20),
                "{} bytes charged for the appends in flight",
                nodes[0].local.admitted_bytes().0
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let held = nodes[0].local.admitted_bytes().0;
        assert!(held <= budget, "{held} bytes in flight over {budget}");
        go.send(()).unwrap();
        holder.join().unwrap();
        for t in tasks {
            let ack = Ack::decode(t.await.unwrap().body).unwrap();
            assert!(ack.status == AckStatus::Ok, "{ack:?}");
        }
        assert_eq!(
            nodes[0].local.admitted_bytes(),
            (0, 0),
            "all of it is given back"
        );
    }
}

/// Listing streams (`Control::Streams`): a stream is on some of the nodes, and any node lists
/// them all.
mod props_list {
    use super::*;
    use icecore_cluster::node::{StreamConfig, TokenConfig};

    const DOMAINS: [&str; 5] = ["a", "b", "c", "d", "e"];

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    fn tenants(c: &mut Cluster) {
        for cfg in &mut c.cfgs {
            cfg.peer_token = Some("peers".into());
            cfg.tokens = vec![
                TokenConfig {
                    token: "acme".into(),
                    prefixes: vec!["acme/".into()],
                    read: true,
                    write: true,
                    append_bytes_per_s: None,
                },
                TokenConfig {
                    token: "acme-writes".into(),
                    prefixes: vec!["acme/".into()],
                    read: false,
                    write: true,
                    append_bytes_per_s: None,
                },
            ];
        }
    }

    /// Why: the usage meter samples what a tenant stores from every node, and a tenant may
    /// ask for its own. Each node answers for itself, from the streams it holds: the same on
    /// every node that stores them, nothing of another prefix, nothing for a token that does
    /// not read the prefix, and a node that is down is a gap the meter sees, not a zero.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_node_says_what_a_prefix_stores_on_it_and_only_to_who_reads_it() {
        let mut c = cluster(3, &DOMAINS[..3]);
        tenants(&mut c);
        // (node 2 is never started)
        let nodes = [start(&c, 0).await, start(&c, 1).await];
        let mc = client(&c).await;
        for seq in 0..3 {
            mc.append(0, &batch("acme/1", seq), 2).await.unwrap();
            mc.append(1, &batch("acme/2", seq), 2).await.unwrap();
            mc.append(0, &batch("other/1", seq), 2).await.unwrap();
        }
        let held = |n: &Arc<Node>, s: &str| n.local.store.stream_bytes(s);
        let want: Vec<Option<(u64, u64)>> = (nodes.iter())
            .map(|n| Some((2, held(n, "acme/1") + held(n, "acme/2"))))
            .chain([None])
            .collect();
        assert!(want[0].unwrap().1 > 0 && want[0] == want[1]);
        assert_eq!(mc.stored("acme/").await, want);
        let tenant = MeshClient::new(c.addrs.clone(), "acme".into()).unwrap();
        assert_eq!(tenant.stored("acme/").await, want);
        assert_eq!(tenant.stored("other/").await, [None, None, None]);
        assert_eq!(tenant.stored("").await, [None, None, None]);
        let blind = MeshClient::new(c.addrs.clone(), "acme-writes".into()).unwrap();
        assert_eq!(blind.stored("acme/").await, [None, None, None]);
        let all = mc.stored("").await;
        assert_eq!(
            all[0].unwrap().0,
            3,
            "every stream, for the cluster's token"
        );
    }

    async fn page(
        mc: &MeshClient,
        node: usize,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> anyhow::Result<(Vec<String>, bool)> {
        let q = Control::Streams {
            prefix: prefix.into(),
            after: after.into(),
            limit,
            local: false,
        };
        match mc.control(node, &q).await? {
            ControlResp::Streams { names, more } => Ok((names, more)),
            r => anyhow::bail!("{r:?}"),
        }
    }

    /// Why: a tenant asks one node for its sessions, and each session is on three of five.
    /// Every node must give the same whole list, in pages of any size, with a node down; a
    /// tenant must see its own prefix only; a deleted stream and the nodes' own streams must
    /// not be named; and with as many nodes down as a stream has copies the answer must be an
    /// error, since a short list reads as "that session does not exist".
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn any_node_lists_every_stream_of_a_prefix_and_a_tenant_only_its_own() {
        let mut c = cluster(5, &DOMAINS);
        tenants(&mut c);
        // the delete is answered once its record is on every node of the stream, each an
        // fdatasync, which a loaded runner took longer than 500 ms (CI: "delete not
        // acknowledged: Ack { status: Unknown, copies: 1 }", both peers' copies stored in 0.7
        // to 0.9 s); the list right after asks that every node applied it
        for cfg in &mut c.cfgs {
            cfg.rpc_timeout_ms = PATIENCE.as_millis() as u64;
        }
        let patient = |token: &str| {
            let mc = MeshClient::new(c.addrs.clone(), token.into()).unwrap();
            let mut mc = Arc::into_inner(mc).unwrap();
            (mc.rpc_timeout, mc.append_deadline) = (PATIENCE, PATIENCE);
            Arc::new(mc)
        };
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(Some(start(&c, i).await));
        }
        let all = patient("secret-token");
        let mut acme: Vec<String> = (0..12).map(|s| format!("acme/session-{s:02}")).collect();
        for (i, stream) in acme
            .iter()
            .chain([&"other/session-1".to_string()])
            .enumerate()
        {
            all.append(i % 5, &batch(stream, 0), 3).await.unwrap();
        }
        // a reader's position makes a batch in the nodes' own stream, which is not listed
        let commit = Control::Commit {
            group: "g".into(),
            stream: acme[0].clone(),
            cursor: vec![("w".into(), 1, 1)],
            generation: 0,
        };
        all.control(0, &commit).await.unwrap();
        let tenant = patient("acme");
        for node in 0..5 {
            assert_eq!(
                tenant.streams("acme/", node).await.unwrap(),
                acme,
                "node {node}"
            );
            // in pages of 5: 5, 5 and 2
            let (mut got, mut after, mut calls) = (vec![], String::new(), 0);
            loop {
                let (names, more) = page(&tenant, node, "acme/", &after, 5).await.unwrap();
                assert!(names.len() <= 5);
                after = names.last().cloned().unwrap();
                got.extend(names);
                calls += 1;
                if !more {
                    break;
                }
            }
            assert_eq!((got, calls), (acme.clone(), 3), "node {node}");
            // a narrower prefix; a prefix outside the token's; every stream
            assert_eq!(
                tenant.streams("acme/session-1", node).await.unwrap(),
                acme[10..].to_vec()
            );
            for prefix in ["other/", "", "acme", "__"] {
                let e = page(&tenant, node, prefix, "", 10)
                    .await
                    .unwrap_err()
                    .to_string();
                assert!(e.contains("forbidden"), "{prefix:?}: {e}");
            }
            let mut every = acme.clone();
            every.push("other/session-1".into());
            assert_eq!(all.streams("", node).await.unwrap(), every, "node {node}");
            assert_eq!(
                all.streams("__", node).await.unwrap(),
                ["__positions".to_string()]
            );
        }
        // a token that may only write does not list
        let writes = patient("acme-writes");
        let e = page(&writes, 0, "acme/", "", 10)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("forbidden"), "{e}");
        // a deleted stream is not named, by any node
        let gone = acme.remove(3);
        tenant
            .control(1, &Control::Delete { stream: gone })
            .await
            .unwrap();
        for node in 0..5 {
            assert_eq!(
                tenant.streams("acme/", node).await.unwrap(),
                acme,
                "node {node}"
            );
        }
    }

    /// Why: with a node down the list must still be whole, since each stream has another
    /// node; with as many down as a stream has nodes it must be an error, since a short list
    /// reads as "that session does not exist".
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn with_nodes_down_a_list_is_whole_or_an_error_never_short() {
        // five nodes, three copies, one node never started
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..4 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let streams: Vec<String> = (0..12).map(|s| format!("session-{s:02}")).collect();
        for (i, stream) in streams.iter().enumerate() {
            mc.append(i % 4, &batch(stream, 0), 2).await.unwrap();
        }
        for node in 0..4 {
            assert_eq!(mc.streams("", node).await.unwrap(), streams, "node {node}");
        }
        // three nodes, one down: whole while every stream is on all three, an error once a
        // class's streams are on one node each
        for one_copy in [false, true] {
            let mut c = cluster(3, &["a", "b", "c"]);
            for cfg in c.cfgs.iter_mut().filter(|_| one_copy) {
                let one = StreamConfig {
                    copies: Some(1),
                    ..Default::default()
                };
                cfg.streams.insert("one/*".into(), one);
            }
            let _nodes = (start(&c, 0).await, start(&c, 1).await);
            let mc = client(&c).await;
            mc.append(0, &batch("session-1", 0), 2).await.unwrap();
            let got = page(&mc, 0, "", "", 10).await;
            match one_copy {
                false => assert_eq!(got.unwrap(), (vec!["session-1".to_string()], false)),
                true => {
                    let e = got.unwrap_err().to_string();
                    assert!(e.contains("did not answer"), "{e}");
                    // the client's own call says which list, and why
                    let e = format!("{:#}", mc.streams("", 0).await.unwrap_err());
                    assert!(
                        e.contains("no node lists") && e.contains("did not answer"),
                        "{e}"
                    );
                }
            }
        }
    }

    /// Why: a batch is acknowledged on two nodes, whatever the number its stream is placed
    /// on. A stream created while one of its three nodes was down is on the other two: a
    /// list through the node that came back, with both of those silent, must be an error
    /// (it tolerated as many silent nodes as the stream has places, and answered with a
    /// list that lacked a session a client was told is stored).
    #[test]
    fn a_stream_acknowledged_with_a_node_down_is_listed_or_the_list_is_an_error() {
        let rt = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap()
        };
        let c = cluster(3, &["a", "b", "c"]);
        let mut rts: Vec<_> = (0..3).map(|_| Some(rt())).collect();
        let main = rt();
        let _held = [0, 1].map(|i| rts[i].as_ref().unwrap().block_on(start(&c, i)));
        let mc = main.block_on(async {
            let mc = client(&c).await;
            mc.append(0, &batch("session-1", 0), 2).await.unwrap();
            mc
        });
        // the third node comes back, unrepaired, and one of the stream's two goes silent:
        // whole, by the other
        let _back = rts[2].as_ref().unwrap().block_on(start(&c, 2));
        rts[0].take().unwrap().shutdown_background();
        let got = main.block_on(page(&mc, 2, "", "", 10));
        assert_eq!(got.unwrap(), (vec!["session-1".to_string()], false));
        // both silent: the node asked holds nothing of it, and must not answer for them
        rts[1].take().unwrap().shutdown_background();
        let got = main.block_on(page(&mc, 2, "", "", 10));
        let e = got.expect_err("a list without the stream").to_string();
        assert!(e.contains("did not answer"), "{e}");
    }

    /// Why: a tenant's finished sessions are idle on disk, each a summary, and past their
    /// age limit until something reads them. A list loaded every one of them into RAM to
    /// trim it before it named the next: one request did as many index reads as the tenant
    /// has expired sessions, whatever `hot_streams_bytes`, and its peers' did the same and
    /// timed out. Whether an idle stream is past its limit is in its summary: the list
    /// passes over it there, and loads nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_passes_over_expired_idle_streams_without_loading_them() {
        // The age limit is wall-clock time from each append: the steps up to the first list
        // must take less than it, whatever the machine's load. A run whose steps took longer
        // proves nothing, and starts again with twice the limit.
        let mut age = Duration::from_millis(300);
        let (node, appended, _d) = loop {
            let d = tempfile::tempdir().unwrap();
            let mut c =
                icecore_node::test_util::single(0, "a", d.path().to_path_buf(), "tok".into());
            (c.segment_size, c.target_copies, c.dormant_after_ms) = (16 << 10, 1, 0);
            let short = StreamConfig {
                retention_ms: Some(age.as_millis() as u64),
                ..Default::default()
            };
            c.streams.insert("short/*".into(), short);
            let node = Node::open(c).await.unwrap();
            let first = std::time::Instant::now();
            for i in 0..20 {
                let b = batch(&format!("short/{i:02}"), 0);
                assert!(node.append(1, b).await.is_success());
            }
            let appended = std::time::Instant::now();
            assert!(node.append(1, batch("long/1", 0)).await.is_success());
            // another stream's appends seal their segments, and a pass puts them out of RAM
            for seq in 0..3 {
                let b = Batch::encode(
                    &LogId {
                        stream: "filler".into(),
                        writer: "f".into(),
                        epoch: 1,
                    },
                    seq,
                    &[(seq, &[0u8; 9000][..])],
                );
                assert!(node.append(1, b.unwrap()).await.is_success());
            }
            node.local.apply_retention().await.unwrap();
            assert!(idle(&node), "{:?}", node.local.store.streams_in_ram());
            let listed = node.local.streams("short/", "", 5, true).await.unwrap();
            if first.elapsed() < age {
                assert_eq!(
                    (listed.0.len(), listed.1),
                    (5, true),
                    "within their age limit"
                );
                break (node, appended, d);
            }
            node.shutdown().await;
            age *= 2;
            assert!(
                age < Duration::from_secs(120),
                "the steps never took less than {age:?}"
            );
        };
        let loads = node.local.store.hot_stats().loads;
        // past it, by the node's clock in whole milliseconds
        let past = age + Duration::from_millis(2);
        tokio::time::sleep(past.saturating_sub(appended.elapsed())).await;
        let listed = node.local.streams("short/", "", 10, true).await.unwrap();
        assert_eq!(listed, (vec![], false));
        let listed = node.local.streams("", "", 10, true).await.unwrap();
        assert_eq!(listed, (names_of(&["filler", "long/1"]), false));
        assert_eq!(
            node.local.store.hot_stats().loads,
            loads,
            "streams loaded by a list"
        );
        assert!(idle(&node), "{:?}", node.local.store.streams_in_ram());
    }

    fn idle(n: &Node) -> bool {
        n.local.store.streams_in_ram().iter().all(|s| s == "filler")
    }

    /// Why: a list trims the streams in RAM that it is about to name, as a read of them
    /// would. A stream it is not asked about (another prefix, or at or before the page's
    /// start) is not its to touch: a list of one tenant must not cost every other tenant's
    /// streams a trim.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_trims_only_the_streams_in_ram_it_is_asked_about() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().to_path_buf(), "tok".into());
        c.target_copies = 1;
        let short = StreamConfig {
            retention_ms: Some(300),
            ..Default::default()
        };
        c.streams.insert("short/*".into(), short);
        let node = Node::open(c).await.unwrap();
        for name in ["short/a", "short/b"] {
            assert!(node.append(1, batch(name, 0)).await.is_success());
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
        let trimmed = |n: &Node| {
            let m = n.local.metrics();
            let line = m
                .lines()
                .find(|l| l.starts_with("icecore_retention_trimmed_batches_total{"));
            line.map_or(0, |l| l.rsplit_once(' ').unwrap().1.parse::<u64>().unwrap())
        };
        let listed = node.local.streams("other/", "", 10, true).await.unwrap();
        assert_eq!(
            (listed, trimmed(&node)),
            ((vec![], false), 0),
            "another prefix"
        );
        let listed = node
            .local
            .streams("short/", "short/b", 10, true)
            .await
            .unwrap();
        assert_eq!(
            (listed, trimmed(&node)),
            ((vec![], false), 0),
            "before the page"
        );
        let listed = node
            .local
            .streams("short/", "short/a", 10, true)
            .await
            .unwrap();
        assert_eq!(
            (listed, trimmed(&node)),
            ((vec![], false), 1),
            "the one after"
        );
    }

    fn names_of(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    /// Why: a stream idle on disk is trimmed when it is next read, not by the passes. A list
    /// that named it by its summary would name a session of which nothing can be read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[allow(clippy::disallowed_methods)] // (the test's clock, the nodes' own: one host)
    async fn a_stream_whose_every_batch_is_past_its_age_limit_is_not_listed() {
        // the short stream is listed while young: written last and listed at once, one append
        // and one list inside its age limit (a 300 ms limit after all five appends was gone by
        // the list on a loaded runner); then it is past the limit by the host's clock, which
        // the nodes' append times are
        const AGE: Duration = Duration::from_secs(3);
        let mut c = cluster(3, &["a", "b", "c"]);
        for cfg in &mut c.cfgs {
            let short = StreamConfig {
                retention_ms: Some(AGE.as_millis() as u64),
                ..Default::default()
            };
            cfg.streams.insert("short/*".into(), short);
        }
        let _nodes = start_all(&c).await;
        let mc = client(&c).await;
        for stream in ["long/1", "tall/1", "tall/2", "tall/3"] {
            mc.append(0, &batch(stream, 0), 3).await.unwrap();
        }
        let written = std::time::Instant::now();
        mc.append(0, &batch("short/1", 0), 3).await.unwrap();
        let all = ["long/1", "short/1", "tall/1", "tall/2", "tall/3"];
        let listed = mc.streams("", 0).await.unwrap();
        let young = written.elapsed();
        assert_eq!(listed, all, "an append and a list in {young:?}");
        tokio::time::sleep_until((written + AGE + Duration::from_millis(500)).into()).await;
        for node in 0..3 {
            // a node's own page is as long as it was asked for, with the name it passed over
            // made up for by the next: no longer
            let q = Control::Streams {
                prefix: "".into(),
                after: "".into(),
                limit: 2,
                local: true,
            };
            match mc.control(node, &q).await.unwrap() {
                ControlResp::Streams { names, more } => {
                    assert_eq!((names, more), (names_of(&["long/1", "tall/1"]), true))
                }
                r => panic!("{r:?}"),
            }
            assert_eq!(
                mc.streams("", node).await.unwrap(),
                ["long/1", "tall/1", "tall/2", "tall/3"],
                "node {node}"
            );
        }
    }
}

/// A live feed from a cursor (`MeshClient::tail`, `Node::cursor_feed`;
/// the CursorFeed model in crates/models/src/livefeed.rs).
mod props_tail {
    use super::*;
    use icecore_cluster::client::Tail;
    use icecore_cluster::node::TokenConfig;

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    /// Why: a UI follows a session through one of its nodes. When the list of nodes changes
    /// and the stream is no longer that node's, the stream's batches land elsewhere: a feed
    /// that stayed would wait for ever and tell its reader nothing. It must end, saying so,
    /// and the reader that opens another from its position must miss nothing
    /// (the CursorFeed model in crates/models/src/livefeed.rs, EndOnMove).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tail_on_a_node_its_stream_leaves_ends_and_goes_on_from_its_cursor_elsewhere() {
        const DOMAINS: [&str; 5] = ["a", "b", "c", "d", "e"];
        let c = cluster(5, &DOMAINS);
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let stream = "session-1";
        for seq in 0..3 {
            mc.append(0, &batch(stream, seq), 3).await.unwrap();
        }
        let holds = |n: &Arc<Node>| n.local.store.stream_bytes(stream) > 0;
        let holder = nodes.iter().position(holds).expect("3 of 5 hold it");
        let mut t = mc.tail(holder, stream, vec![]).await.unwrap();
        for seq in 0..3 {
            assert_eq!(next(&mut t).await, (stream.to_string(), seq));
        }
        // the node is taken out of the cluster: the stream is its no longer
        let rest: Vec<Member> = (0..5u32)
            .filter(|id| *id as usize != holder)
            .map(|id| Member {
                id,
                domain: DOMAINS[id as usize].into(),
                addr: c.addrs[id as usize].to_string(),
            })
            .collect();
        for n in &nodes {
            assert!(n.adopt(1, rest.clone()).await.unwrap());
        }
        let end = tokio::time::timeout(Duration::from_secs(5), t.next()).await;
        let e = end.expect("told within 5 s").expect("an end, said").err();
        let e = e.expect("an error").to_string();
        assert!(
            e.contains("feed ended") && e.contains("not this node's"),
            "{e}"
        );
        let (_, errors) = nodes[holder].hand_off().await;
        assert_eq!(errors, Vec::<String>::new());
        let other = (holder + 1) % 5;
        for seq in 3..6 {
            mc.append(other, &batch(stream, seq), 2).await.unwrap();
        }
        // from its position, through the node that gave the stream up (it carries the feed
        // of one of the stream's nodes) and through another
        for through in [holder, other] {
            let mut on = mc.tail(through, stream, t.cursor()).await.unwrap();
            for seq in 3..6 {
                assert_eq!(next(&mut on).await, (stream.to_string(), seq));
            }
        }
    }

    /// Why: a cursor is a client's bytes, and a feed keeps its cursor for as long as it is
    /// open (a connection may hold 1,024 feeds, and a feed is not a request the node's
    /// admission meters): one writer log an entry, with no bound but the frame, let a read
    /// token pin hundreds of megabytes on a node. A cursor of more writer logs than
    /// `MAX_CURSOR_LOGS` is refused, by a feed and by a read; one of that many is taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cursor_of_more_writer_logs_than_the_limit_is_refused_by_a_feed_and_a_read() {
        let c = cluster(3, &["a", "b", "c"]);
        let _nodes = start_all(&c).await;
        let mc = client(&c).await;
        mc.append(0, &batch("session-1", 0), 3).await.unwrap();
        let cursor = |n: usize| -> WireCursor { (0..n).map(|i| (format!("w{i}"), 1, 0)).collect() };
        let read = |n: usize| Control::ReadCursor {
            stream: "session-1".into(),
            cursor: cursor(n),
            max_bytes: 1 << 20,
            times: false,
        };
        let over = MAX_CURSOR_LOGS + 1;
        let e = mc.call(
            0,
            Kind::Control,
            serde_json::to_vec(&read(over)).unwrap().into(),
        );
        let e = e.await.unwrap_err().to_string();
        assert!(e.contains("writer logs"), "{e}");
        let f = mc.call(
            0,
            Kind::Control,
            serde_json::to_vec(&read(over - 1)).unwrap().into(),
        );
        assert_eq!(f.await.unwrap().kind, Kind::Batches);
        let Err(e) = mc.tail(0, "session-1", cursor(over)).await else {
            panic!("a feed from a cursor of {over} writer logs")
        };
        assert!(format!("{e:#}").contains("writer logs"), "{e:#}");
        let mut t = mc.tail(0, "session-1", cursor(over - 1)).await.unwrap();
        assert_eq!(next(&mut t).await, ("session-1".to_string(), 0));
    }

    /// The next batch's stream and first sequence, within five seconds.
    async fn next(t: &mut Tail) -> (String, u64) {
        let b = tokio::time::timeout(Duration::from_secs(5), t.next()).await;
        let b = b
            .expect("a batch within 5 s")
            .expect("the feed is open")
            .unwrap();
        (b.id.log.stream.clone(), b.id.first_seq)
    }

    /// Why: a UI follows a session live, loses its connection (or its node) and comes back.
    /// It must get the session from where it stopped: nothing twice, nothing missed, nothing
    /// of another session, and what was appended while it was away, from whichever node it
    /// asks. And a feed that ended must leave nothing on the node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tail_resumes_from_its_cursor_on_another_node_and_misses_nothing() {
        let c = cluster(3, &["a", "b", "c"]);
        let nodes = start_all(&c).await;
        let mc = client(&c).await;
        let (stream, other) = ("session-1", "session-2");
        for seq in 0..5 {
            mc.append(seq as usize % 3, &batch(stream, seq), 3)
                .await
                .unwrap();
            mc.append(0, &batch(other, seq), 3).await.unwrap();
        }
        let reader = client(&c).await;
        let mut t = reader.tail(0, stream, vec![]).await.unwrap();
        for seq in 0..5 {
            assert_eq!(next(&mut t).await, (stream.to_string(), seq));
        }
        assert_eq!(
            nodes[0].local.store.watched(),
            1,
            "parked: an entry for its stream"
        );
        // what a tail sends is counted as read, as a cursor read's is
        let m = nodes[0].local.metrics();
        let read = m
            .lines()
            .find(|l| l.starts_with("icecore_read_bytes_total{"));
        let read: usize = read
            .and_then(|l| l.rsplit(' ').next()?.parse().ok())
            .unwrap();
        assert_eq!(read, 5 * batch(stream, 0).len(), "{m}");
        // live: the next batch of its stream, and nothing of another
        mc.append(1, &batch(other, 5), 3).await.unwrap();
        mc.append(1, &batch(stream, 5), 3).await.unwrap();
        assert_eq!(next(&mut t).await, (stream.to_string(), 5));
        // the feed ends with its connection, and leaves nothing on the node
        let cursor = t.cursor();
        assert_eq!(cursor, vec![("w".to_string(), 1, 6)]);
        drop(t);
        drop(reader);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while nodes[0].local.store.watched() != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the feed's entry stays"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // what was appended meanwhile, then live again, from another node
        for seq in 6..8 {
            mc.append(2, &batch(stream, seq), 3).await.unwrap();
        }
        let mut t = mc.tail(1, stream, cursor).await.unwrap();
        for seq in 6..8 {
            assert_eq!(next(&mut t).await, (stream.to_string(), seq));
        }
        mc.append(0, &batch(stream, 8), 3).await.unwrap();
        assert_eq!(next(&mut t).await, (stream.to_string(), 8));
        // a position past the stream's end waits for what comes after it
        let mut ahead = mc.tail(2, stream, vec![("w".into(), 1, 10)]).await.unwrap();
        mc.append(0, &batch(stream, 9), 3).await.unwrap();
        mc.append(0, &batch(stream, 10), 3).await.unwrap();
        assert_eq!(next(&mut ahead).await, (stream.to_string(), 10));
    }

    /// Why: a reader that waits for a stream's next batch opens a feed and drops it once it
    /// has one, again and again, on a client that lives for days (the HTTP door's tail: a
    /// feed a wait). A feed its reader dropped must end on the node: left there, each takes
    /// one of its connection's `MAX_FEEDS_PER_CONN` places, and the node then refuses every
    /// feed of that client.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_feed_its_reader_dropped_ends_on_the_node_while_the_client_lives() {
        let c = cluster(3, &["a", "b", "c"]);
        let nodes = start_all(&c).await;
        let mc = client(&c).await;
        mc.append(0, &batch("session-1", 0), 3).await.unwrap();
        for _ in 0..3 {
            let mut t = mc.tail(0, "session-1", vec![]).await.unwrap();
            assert_eq!(next(&mut t).await, ("session-1".to_string(), 0));
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while nodes[0].local.store.watched() != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "a dropped feed's entry stays"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // (and the client is as it was)
        let mut t = mc.tail(0, "session-1", vec![]).await.unwrap();
        assert_eq!(next(&mut t).await, ("session-1".to_string(), 0));
    }

    /// Why: a tail is a read. A tenant's token must not follow another tenant's session,
    /// through a node that holds it or one that passes the feed on; and a feed from a cursor
    /// with no stream named would be a feed of every stream from positions that name none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tail_is_refused_outside_a_token_s_prefix_and_carried_by_a_node_that_does_not_hold_the_stream()
     {
        const DOMAINS: [&str; 5] = ["a", "b", "c", "d", "e"];
        let mut c = cluster(5, &DOMAINS);
        for cfg in &mut c.cfgs {
            cfg.peer_token = Some("peers".into());
            cfg.tokens = vec![TokenConfig {
                token: "acme".into(),
                prefixes: vec!["acme/".into()],
                read: true,
                write: true,
                append_bytes_per_s: None,
            }];
        }
        let mut nodes = vec![];
        for i in 0..5 {
            nodes.push(start(&c, i).await);
        }
        let mc = client(&c).await;
        let tenant = MeshClient::new(c.addrs.clone(), "acme".into()).unwrap();
        for seq in 0..3 {
            mc.append(0, &batch("acme/session-1", seq), 3)
                .await
                .unwrap();
            mc.append(0, &batch("other/session-1", seq), 3)
                .await
                .unwrap();
        }
        for node in 0..5 {
            let e = tenant
                .tail(node, "other/session-1", vec![])
                .await
                .err()
                .unwrap();
            assert!(e.to_string().contains("forbidden"), "node {node}: {e}");
            // through every node, those that do not hold the stream included
            let mut t = tenant
                .tail(node, "acme/session-1", vec![("w".into(), 1, 1)])
                .await
                .unwrap();
            assert_eq!(
                next(&mut t).await,
                ("acme/session-1".to_string(), 1),
                "node {node}"
            );
            assert_eq!(
                next(&mut t).await,
                ("acme/session-1".to_string(), 2),
                "node {node}"
            );
        }
        // (a cursor and no stream: a feed of every stream, which there is not)
        let every = Bytes::from_static(br#"{"stream":null,"cursor":[]}"#);
        let (_conn, mut rx) = mc.feed(0, every).await.unwrap();
        let f = rx.recv().await.unwrap();
        assert_eq!(f.kind, Kind::Error);
        assert!(String::from_utf8_lossy(&f.body).contains("one stream"));
    }

    /// Why: a tail carried by a node that does not hold its stream ends when the stream's
    /// node goes. The reader must be told, or it waits on a feed nothing will come down
    /// again: it gets an error, with its cursor where it was, and asks again. Each node runs
    /// on a runtime of its own here, so that the stream's nodes can go.
    #[test]
    fn a_tail_carried_by_another_node_is_told_when_the_stream_s_node_goes() {
        let rt = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap()
        };
        let c = cluster(5, &["a", "b", "c", "d", "e"]);
        let rts: Vec<_> = (0..5).map(|_| rt()).collect();
        let nodes: Vec<_> = (0..5).map(|i| rts[i].block_on(start(&c, i))).collect();
        let main = rt();
        let stream = "session-1";
        let (mut t, holders) = main.block_on(async {
            let mc = client(&c).await;
            for seq in 0..3 {
                mc.append(0, &batch(stream, seq), 3).await.unwrap();
            }
            let holders: Vec<bool> = (nodes.iter())
                .map(|n| {
                    !n.local
                        .store
                        .streams(stream, "", 1, |_| None, 0)
                        .unwrap()
                        .0
                        .is_empty()
                })
                .collect();
            let carrier = holders.iter().position(|h| !h).expect("3 of 5 hold it");
            let mut t = mc.tail(carrier, stream, vec![]).await.unwrap();
            for seq in 0..3 {
                assert_eq!(next(&mut t).await, (stream.to_string(), seq));
            }
            (t, holders)
        });
        // (the others stay: a runtime dropped is a node gone too)
        let mut others = vec![];
        for (rt, holds) in rts.into_iter().zip(holders) {
            match holds {
                true => rt.shutdown_background(),
                false => others.push(rt),
            }
        }
        let end =
            main.block_on(async { tokio::time::timeout(Duration::from_secs(10), t.next()).await });
        let e = end.expect("told within 10 s").expect("an end, said").err();
        let e = e.expect("an error").to_string();
        assert!(e.contains("ended the feed"), "{e}");
        assert_eq!(t.cursor(), vec![("w".to_string(), 1, 3)]);
    }
}

/// A stream class of context extents (`StreamConfig::extents`; the ExtentsTrim model in crates/models/src/extents.rs).
#[cfg(feature = "agents")]
mod props_extents_class {
    use super::*;
    use icecore_cluster::node::StreamConfig;

    /// A cluster whose streams under `acme/` are extents streams kept `age_ms`.
    fn class_cluster(n: u32, age_ms: u64) -> Cluster {
        let mut c = cluster(n, &["a", "b", "c"][..n as usize]);
        for cfg in &mut c.cfgs {
            let class = StreamConfig {
                retention_ms: Some(age_ms),
                extents: true,
                ..Default::default()
            };
            cfg.streams.insert("acme/*".into(), class);
            cfg.retention_interval_ms = 100;
        }
        c
    }

    fn log(stream: &str, epoch: u64) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "agent".into(),
            epoch,
        }
    }

    /// One stored event of an extents producer, as far as the node reads it: whole, its
    /// arena `back` events back.
    fn event(back: u8) -> Vec<u8> {
        vec![0, icecore_cluster::extents::VERSION, back, 0, 0]
    }

    fn batch(log: &LogId, seq: u64, back: u8) -> Bytes {
        Batch::encode(log, seq, &[(seq, &event(back)[..])]).unwrap()
    }

    async fn refused(mc: &MeshClient, b: &Bytes) -> bool {
        match mc.append(0, b, 2).await {
            Ok(_) => false,
            Err(e) => {
                assert!(e.to_string().contains("Rejected"), "{e}");
                true
            }
        }
    }

    /// Why: a producer that comes back to its session after the session's events expired
    /// would store an event against an arena some node has already trimmed: an event no
    /// reader can rebuild. A writer log idle to within the margin of its age limit takes no
    /// more; its writer starts a new log, which every node takes. Nothing else is closed: a
    /// log in use, a log the node has not seen, a stream that is not of the class. And an
    /// event with a dedup id is refused on the class, since the broker would drop it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_writer_log_gone_idle_is_closed_and_a_new_log_is_taken() {
        // kept 2 s: closed after 1 s idle (half the limit)
        let c = class_cluster(3, 2000);
        let _nodes = start_all(&c).await;
        let mc = client(&c).await;
        let (session, plain) = (log("acme/session-1", 1), log("plain/session-1", 1));
        for seq in 0..3 {
            assert!(
                !refused(&mc, &batch(&session, seq, seq as u8)).await,
                "in use"
            );
            assert!(!refused(&mc, &batch(&plain, seq, seq as u8)).await);
        }
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            refused(&mc, &batch(&session, 3, 3)).await,
            "idle past the margin"
        );
        assert!(
            !refused(&mc, &batch(&plain, 3, 3)).await,
            "not of the class"
        );
        // a node that lacks the batch before this one cannot call the log idle: what it
        // misses is newer than what it holds
        assert!(!refused(&mc, &batch(&session, 4, 4)).await, "past a gap");
        // the writer's new log, and a log the nodes have not seen that starts anywhere
        assert!(!refused(&mc, &batch(&log("acme/session-1", 2), 0, 0)).await);
        assert!(!refused(&mc, &batch(&log("acme/session-1", 3), 7, 0)).await);
        // a dedup id on the class; an empty one is none
        let keyed = |key: &'static [u8]| {
            let l = log("acme/session-2", 1);
            Batch::encode_keyed(
                &l,
                if key.is_empty() { 0 } else { 1 },
                &[(0, key, &event(0)[..])],
            )
            .unwrap()
        };
        assert!(!refused(&mc, &keyed(b"")).await);
        assert!(refused(&mc, &keyed(b"an id")).await);
    }

    /// Why: a node's RAM holds a log's batches of the active segment only: a session idle
    /// for long is on disk alone. Whether its log has gone idle is then read from its
    /// segments' indexes: an idle log is closed all the same, and one just written is not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_writer_log_whose_batches_left_ram_is_closed_when_idle_and_taken_when_not() {
        // (acme's limit of 2 s is idle past a margin of 1 s; slow's of an hour past one of two
        // passes and 10 s, 130 s at these passes: the seal below, which a loaded runner took
        // over a second for, is well within it. The test runs its passes itself)
        let mut c = class_cluster(3, 2000);
        for cfg in &mut c.cfgs {
            cfg.segment_size = 64 << 10;
            cfg.retention_interval_ms = 60_000;
            let slow = StreamConfig {
                retention_ms: Some(3_600_000),
                extents: true,
                ..Default::default()
            };
            cfg.streams.insert("slow/*".into(), slow);
        }
        let nodes = start_all(&c).await;
        let mc = client(&c).await;
        let (session, fresh) = (log("acme/session-1", 1), log("slow/session-1", 1));
        let filler = log("plain/filler", 1);
        // another stream's appends seal the segment the sessions' batches are in, and a pass
        // takes a sealed segment's batches out of RAM
        mc.append(0, &batch(&session, 0, 0), 3).await.unwrap();
        mc.append(0, &batch(&fresh, 0, 0), 3).await.unwrap();
        for seq in 0..4 {
            let b = Batch::encode(&filler, seq, &[(seq, &[0u8; 30_000][..])]).unwrap();
            mc.append(0, &b, 3).await.unwrap();
        }
        for n in &nodes {
            n.local
                .apply_retention_at(icecore_cluster::store::now_ms())
                .await
                .unwrap();
            for l in [&session, &fresh] {
                assert_eq!(n.local.store.log_newest_ms(l), None, "out of RAM");
            }
        }
        assert!(!refused(&mc, &batch(&fresh, 1, 1)).await, "just written");
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            refused(&mc, &batch(&session, 1, 1)).await,
            "idle past the margin"
        );
    }

    /// Why: retention on a class of sessions runs for as long as the service does. Where the
    /// age limit falls inside an arena, the events after it must still be read whole: a
    /// reader with the SDK passes over none, on every node, and what each node holds of the
    /// log starts where an arena starts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn retention_on_the_class_leaves_every_kept_event_readable_on_every_node() {
        let age = 3_600_000;
        let c = class_cluster(3, age);
        let nodes = start_all(&c).await;
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let client = icecore_client::Client::connect(&addrs, "secret-token").unwrap();
        let mut p = client.producer("acme/session-1", "agent");
        p.set_extents(Some(icecore_wire::extents::Extents {
            reset_events: 5,
            ..Default::default()
        }));
        // 28 requests, a reset every 5; the clock is read after the 13th is acknowledged
        let mut context = b"system prompt and tools. ".repeat(40);
        let (mut sent, mut after_13) = (vec![], 0);
        for turn in 0..28u64 {
            context.extend(
                format!("turn {turn}: what this turn adds to the conversation. ").as_bytes(),
            );
            p.send(turn, &[], &context);
            p.sync().await.unwrap();
            sent.push(context.clone());
            if turn == 12 {
                tokio::time::sleep(Duration::from_millis(5)).await;
                after_13 = icecore_cluster::store::now_ms();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        // a pass on every node as of the moment the first 13 are past the age limit: the
        // limit falls inside the arena of requests 10 to 14
        for n in &nodes {
            n.local
                .apply_retention_at(after_13 + age + 1)
                .await
                .unwrap();
        }
        let mut r = client.consumer_at("acme/session-1", Default::default());
        r.set_extents(true);
        let mut got = vec![];
        loop {
            let evs = r.poll(1 << 20).await.unwrap();
            if evs.is_empty() {
                break;
            }
            got.extend(evs.into_iter().map(|e| e.payload.to_vec()));
        }
        assert_eq!(r.passed_over(), 0, "an event without its arena");
        // the newest requests, whole: those within the limit, and at most an arena more
        let first = sent.len() - got.len();
        assert!(got == sent[first..], "the newest {}, whole", got.len());
        assert_eq!(
            got.len(),
            18,
            "requests 10 to 27: the arena the limit falls in, and on"
        );
        assert!(first > 0, "retention cut nothing: the test tests nothing");
    }

    /// Why: an extents stream is kept by age and never compacted (an event the broker drops
    /// takes with it bytes that later events name). A config that says otherwise must not
    /// start a node.
    /// Why: the idle rule goes by when a node's own copy of a log's newest batch landed,
    /// and repair stamps the copies it brings as they land: a node that was away holds a
    /// log hours younger than its peers, which have trimmed it. A producer that resumes
    /// through that node would have an event acknowledged that the other nodes cannot
    /// rebuild, and that is unreadable everywhere once the node is lost. A node takes no
    /// event whose arena start it has trimmed, from a client, a peer or repair, and does
    /// not count as a copy of it (the ExtentsTrim model in crates/models/src/extents.rs, HoldArena).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_event_whose_arena_a_node_has_trimmed_is_not_taken_there_nor_acknowledged() {
        const HOUR: u64 = 3_600_000;
        let c = class_cluster(3, HOUR);
        let nodes = start_all(&c).await;
        let mc = client(&c).await;
        let session = log("acme/session-1", 1);
        for seq in 0..3 {
            mc.append(0, &batch(&session, seq, seq as u8), 3)
                .await
                .unwrap();
        }
        // nodes 0 and 2 are an age limit ahead of node 1 (its copies landed later: repair)
        let later = icecore_cluster::store::now_ms() + HOUR + 1;
        let held = |i: usize| nodes[i].local.store.ids(&session, 0, 100).unwrap().len();
        for i in [0, 2] {
            nodes[i].local.apply_retention_at(later).await.unwrap();
            assert_eq!(held(i), 0, "node {i} trimmed the arena");
        }
        // the producer goes on in its arena through node 1, where the log is in use
        let on = mc.append(1, &batch(&session, 3, 3), 2).await;
        assert!(on.is_err(), "acknowledged: {on:?}");
        assert_eq!((held(0), held(2)), (0, 0), "an event without its arena");
        // nor does repair bring it from the node that took it
        for i in [0, 2] {
            nodes[i].repair_pass().await;
            assert_eq!(held(i), 0, "node {i} repaired an event without its arena");
        }
        // the writer's new log is a new arena, taken by every node
        let anew = log("acme/session-1", 2);
        mc.append(1, &batch(&anew, 0, 0), 3).await.unwrap();
    }

    /// Why: the same fact where the client's append lands. A log in use (the idle rule
    /// passes) whose older arena retention took: an event that names that arena is
    /// refused there, and one of the arena the node holds is taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_append_to_an_arena_the_node_has_trimmed_is_refused_where_it_lands() {
        // (the nodes' log, shown with a failure only: an append of the second arena timed out
        // on every node for 14 s on CI, an earlier change; RUST_LOG for more)
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("icecore_cluster=debug")),
            )
            .with_test_writer()
            .try_init();
        const HOUR: u64 = 3_600_000;
        let c = class_cluster(3, HOUR);
        let nodes = start_all(&c).await;
        let mc = client(&c).await;
        let session = log("acme/session-1", 1);
        for seq in 0..3 {
            mc.append(0, &batch(&session, seq, seq as u8), 3)
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        let between = icecore_cluster::store::now_ms();
        tokio::time::sleep(Duration::from_millis(60)).await;
        // a second arena, from sequence 3
        for seq in 3..5 {
            mc.append(0, &batch(&session, seq, seq as u8 - 3), 3)
                .await
                .unwrap();
        }
        // the first arena is past the age limit and the second is not
        for n in &nodes {
            n.local.apply_retention_at(between + HOUR).await.unwrap();
            let held = n.local.store.ids(&session, 0, 100).unwrap();
            assert_eq!(held.first().map(|x| x.0), Some(3), "{held:?}");
        }
        assert!(
            refused(&mc, &batch(&session, 5, 5)).await,
            "of the arena that is gone"
        );
        assert!(
            !refused(&mc, &batch(&session, 5, 2)).await,
            "of the arena held"
        );
    }

    /// Why: the class's check of an append looks at the stream it names, which loads an
    /// idle one into RAM. Run before the token's check, a tenant's token that does not
    /// write the stream could load another tenant's idle sessions at will. A token that
    /// may not write a stream is refused before the node looks at the stream.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_a_token_may_not_make_loads_no_stream_of_the_class() {
        let mut cl = cluster(1, &["a"]);
        let c = &mut cl.cfgs[0];
        (c.segment_size, c.target_copies, c.dormant_after_ms) = (16 << 10, 1, 0);
        let class = StreamConfig {
            retention_ms: Some(3_600_000),
            extents: true,
            ..Default::default()
        };
        c.streams.insert("acme/*".into(), class);
        c.tokens.push(icecore_cluster::node::TokenConfig {
            token: "bolt".into(),
            prefixes: vec!["bolt/".into()],
            read: true,
            write: true,
            append_bytes_per_s: None,
        });
        c.peer_token = Some("peers".into());
        let node = start(&cl, 0).await;
        let session = log("acme/session-1", 1);
        assert!(node.append(1, batch(&session, 0, 0)).await.is_success());
        // another stream's appends seal its segment, and a pass puts it out of RAM
        for seq in 0..3 {
            let b = Batch::encode(&log("filler", 1), seq, &[(seq, &[0u8; 9000][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.local.apply_retention().await.unwrap();
        assert!(
            !node
                .local
                .store
                .streams_in_ram()
                .contains(&"acme/session-1".to_string())
        );
        let loads = node.local.store.hot_stats().loads;
        let bolt = MeshClient::new(cl.addrs.clone(), "bolt".into()).unwrap();
        assert!(refused(&bolt, &batch(&session, 1, 1)).await);
        assert_eq!(
            node.local.store.hot_stats().loads,
            loads,
            "the stream was loaded"
        );
    }

    #[tokio::test]
    async fn an_extents_class_that_is_compacted_or_kept_by_bytes_is_refused_at_the_open() {
        for bad in [
            StreamConfig {
                extents: true,
                compacted: true,
                ..Default::default()
            },
            StreamConfig {
                extents: true,
                retention_bytes: Some(1 << 20),
                ..Default::default()
            },
        ] {
            let mut c = cluster(1, &["a"]);
            c.cfgs[0].streams.insert("acme/session".into(), bad);
            let e = Node::open(c.cfgs[0].clone())
                .await
                .err()
                .unwrap()
                .to_string();
            assert!(e.contains("kept by age"), "{e}");
        }
    }
}


/// What `MeshClient::append` says of an append its nodes did not acknowledge.
mod props_refused {
    use super::*;
    use icecore_cluster::client::Refused;

    /// A node that answers every append with `status` (None: with nothing).
    async fn node_that_answers(status: Option<AckStatus>) -> Addr {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                tokio::spawn(async move {
                    let (mut r, mut w) = s.into_split();
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = icecore_cluster::rpc::read_frame(&mut r, &mut buf).await
                    {
                        let ack = |status| Ack {
                            status,
                            copies: 0,
                            nodes: 0,
                            crc: 0,
                        };
                        let body = match (f.kind, status) {
                            (Kind::Hello, _) => Bytes::copy_from_slice(
                                &icecore_cluster::proto::PEER_PROTOCOL.to_le_bytes(),
                            ),
                            (_, Some(status)) => ack(status).encode(),
                            (_, None) => continue,
                        };
                        let mut out = bytes::BytesMut::new();
                        Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                        w.write_all(&out).await.unwrap();
                    }
                });
            }
        });
        at.parse().unwrap()
    }

    /// Why: `Refused` says nothing of the batch is stored, and a writer acts on it: the
    /// HTTP door sends the event again by a new writer. A call that tries the nodes in turn
    /// may have its batch stored by a node that answered `Unknown` or not at all, and then
    /// be rejected by the next: saying `Refused` then stores the event twice. It is
    /// `Refused` only when no earlier attempt of the call could have stored it (a node that
    /// could not be reached could not).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rejection_after_an_attempt_of_unknown_outcome_is_not_a_refusal() {
        let b = Batch::encode(
            &LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            },
            0,
            &[(0, b"x")],
        )
        .unwrap();
        let rejects = node_that_answers(Some(AckStatus::Rejected)).await;
        // (port 1, which nothing listens on: a port bound and let go here may be another
        // test's by the time the call dials it, and a node there answers)
        let gone: Addr = "tcp://127.0.0.1:1".parse().unwrap();
        let client = |first: Addr| {
            let mut mc = MeshClient::new(vec![first, rejects.clone()], "tok".into()).unwrap();
            let m = Arc::get_mut(&mut mc).unwrap();
            (m.rpc_timeout, m.append_deadline) =
                (Duration::from_millis(300), Duration::from_secs(2));
            mc
        };
        for first in [Some(AckStatus::Unknown), None] {
            let mc = client(node_that_answers(first).await);
            let e = mc.append(0, &b, 2).await.unwrap_err();
            assert!(e.downcast_ref::<Refused>().is_none(), "{first:?}: {e:#}");
            assert!(format!("{e:#}").contains("unknown"), "{first:?}: {e:#}");
        }
        // rejected by the first node asked, or after a node that could not be reached
        let e = client(rejects.clone()).append(0, &b, 2).await.unwrap_err();
        assert!(e.downcast_ref::<Refused>().is_some(), "{e:#}");
        let e = client(gone).append(0, &b, 2).await.unwrap_err();
        assert!(e.downcast_ref::<Refused>().is_some(), "{e:#}");
    }
}

mod props_deadline {
    use super::*;

    /// Holds the syncs of the nodes that share `hold` for `ms` on a thread of its own.
    fn held_for(hold: &Arc<std::sync::Mutex<()>>, ms: u64) -> std::thread::JoinHandle<()> {
        let g = hold.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let t = std::thread::spawn(move || {
            let _g = g.lock().unwrap();
            tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(ms));
        });
        rx.recv().unwrap();
        t
    }

    /// Why: a peer had `rpc_timeout_ms` to take a batch whatever its size. A large one, read,
    /// checked and synced on a busy machine, outlasted it, and the append came back `Unknown`
    /// with one copy (the client model test's 17 MiB event on CI, job 139509550392). A peer is
    /// given its transfer time on top; a small batch still gets `rpc_timeout_ms` alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_large_batch_has_the_time_its_bytes_take_to_reach_a_peer_and_a_small_one_does_not() {
        let mut c = cluster(3, &["a", "b", "c"]);
        let hold = Arc::new(std::sync::Mutex::new(()));
        for (i, cfg) in c.cfgs.iter_mut().enumerate() {
            cfg.segment_size = 16 << 20; // (a batch fits in a segment)
            if i > 0 {
                cfg.storage_failpoints.hold_data_sync = Some(hold.clone());
            }
        }
        c.cfgs[0].rpc_timeout_ms = 300;
        let nodes = start_all(&c).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        // the peers' syncs held longer than `rpc_timeout_ms`, shorter than 7 MiB take at 4 MB/s
        let large = Batch::encode(&log, 0, &[(0, &vec![7u8; 7 << 20][..])]).unwrap();
        let t = held_for(&hold, 800);
        let ack = nodes[0].append(3, large).await;
        t.join().unwrap();
        assert_eq!(
            (ack.status, ack.copies),
            (AckStatus::Ok, 3),
            "the large batch"
        );
        let small = Batch::encode(&log, 1, &[(1, &[7u8; 100][..])]).unwrap();
        let t = held_for(&hold, 800);
        let ack = nodes[0].append(3, small).await;
        t.join().unwrap();
        assert_eq!(
            (ack.status, ack.copies),
            (AckStatus::Unknown, 1),
            "the small batch"
        );
    }
}

mod model_accept {
    use super::*;

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    /// Why: a node whose log a version before this segment format started (its empty
    /// active segment of format 2, the one before) keeps every batch through retention and a
    /// restart. Rolled from at the start, that empty segment was sealed with no time of its
    /// own, and retention then forgot a stopped writer's batches.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_log_begun_in_the_format_before_keeps_every_batch_through_retention_and_a_restart() {
        let c = cluster(1, &["a"]);
        start(&c, 0).await.shutdown().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        // (its empty active segment, as a version of format 2 wrote it)
        let dir = c.cfgs[0].data_dir.join("log");
        let seg = dir.join("seg-0000000000000001.log");
        let mut b = std::fs::read(&seg).unwrap();
        b[4..8].copy_from_slice(&2u32.to_le_bytes());
        let crc = crc32c::crc32c(&b[..32]);
        b[32..36].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(&seg, &b).unwrap();
        let n = start(&c, 0).await;
        let p = vec![7u8; 1000];
        let log = |w: &str| LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        };
        for (w, k) in [("writer-0", 40u64), ("writer-1", 1200)] {
            for seq in 0..k {
                let b = Batch::encode(&log(w), seq, &[(seq, &p[..])]).unwrap();
                assert!(n.append(1, b).await.is_success());
            }
        }
        let held = |n: &Node| {
            n.local
                .store
                .log_batches(&log("writer-0"), 0, 1 << 30)
                .unwrap()
                .len()
        };
        n.local.apply_retention().await.unwrap();
        assert_eq!(held(&n), 40, "after retention");
        n.shutdown().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let n = start(&c, 0).await;
        assert_eq!(held(&n), 40, "after a restart");
    }

    /// Why (`dedup_read`'s rule `carried`): a reader's dedup window goes by when each batch
    /// was accepted. A node that gets a batch by repair after an absence logs it with when its
    /// origin accepted it, as a replica of it does: never when it took it. Stamped on arrival,
    /// the repaired copy was that much later there, and a reader's window let a copy through as
    /// past it. Every node holds each batch by the one time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_node_holds_a_batch_by_when_it_was_accepted() {
        let c = cluster(2, &["a", "b"]);
        let n1 = start(&c, 1).await;
        for seq in 0..5 {
            assert!(n1.append(1, batch("s", seq)).await.is_success());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let n0 = start(&c, 0).await;
        let (fetched, errors) = n0.repair_pass().await;
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(fetched, 5);
        // (and those replicated as they are appended, by the node that came back: the other
        // holds it down for a while yet)
        for seq in 5..10 {
            assert!(n0.append(2, batch("s", seq)).await.is_success());
        }
        let id = |first_seq| BatchId {
            log: LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            },
            first_seq,
        };
        for seq in 0..10 {
            let (a, b) = (
                n1.local.store.time_of_batch(&id(seq)),
                n0.local.store.time_of_batch(&id(seq)),
            );
            assert!(
                a.is_some() && a == b,
                "{seq}: {a:?} on node 1, {b:?} on node 0"
            );
        }
    }
}
