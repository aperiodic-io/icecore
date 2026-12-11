//! The Rust SDK end to end against an in-process 3-node cluster over loopback TCP, as
//! A market-data deployment uses Redpanda today: two producer replicas send the same events with a dedup
//! id; readers resume from a committed position (the archiver) or a cursor they keep (a replayer),
//! from a time (a new group's now - 2h), on any node.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use icecore_client::{Client, Event, Start};
use icecore_cluster::node::{Node, PeerConfig, StreamConfig};
use std::collections::BTreeSet;
use std::sync::Arc;

/// A free port, held (bound but not listening, so a node not started refuses connections)
/// until its node binds it, so no test running in parallel takes it first. Bound plainly: one
/// bound with SO_REUSEADDR holds nothing against another socket that sets it (sdk_model.rs,
/// `a_reserved_port_is_the_test_s_alone`).
fn reserve() -> tokio::net::TcpSocket {
    let s = tokio::net::TcpSocket::new_v4().unwrap();
    s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    s
}

struct Cluster {
    addrs: Vec<String>,
    ports: Vec<u16>,
    /// held until each node listens; those of nodes not started stay dead
    reserved: Vec<Option<tokio::net::TcpSocket>>,
    _nodes: Vec<Arc<Node>>,
    _dir: tempfile::TempDir,
}

/// Starts node `i` of the cluster; `repair_ms` is how often it repairs from its peers.
async fn start(c: &mut Cluster, i: u32, repair_ms: u64) {
    let mut cfg = icecore_node::test_util::single(
        i,
        &format!("d{i}"),
        c._dir.path().join(format!("n{i}")),
        "tok".into(),
    );
    cfg.dedup_window_ms = Some(300_000); // (off unless configured: replicas' copies are dropped)
    cfg.listen_tcp = Some(
        format!("127.0.0.1:{}", c.ports[i as usize])
            .parse()
            .unwrap(),
    );
    cfg.peers = (0..c.ports.len() as u32)
        .filter(|&j| j != i)
        .map(|j| PeerConfig {
            id: j,
            domain: format!("d{j}"),
            addr: c.addrs[j as usize].clone(),
        })
        .collect();
    cfg.rpc_timeout_ms = 300;
    cfg.repair_interval_ms = repair_ms;
    cfg.segment_size = 1 << 20;
    cfg.streams.insert(
        "state".into(),
        StreamConfig {
            compacted: true,
            ..Default::default()
        },
    );
    let n = Node::open(cfg).await.unwrap();
    c.reserved[i as usize] = None; // (let go just before the node binds it: `reserve`)
    n.spawn_listeners().await.unwrap();
    c._nodes.push(n);
}

/// Nodes `up` of three are started; the others' addresses stay dead.
async fn cluster(up: &[u32]) -> Cluster {
    cluster_of(3, up).await
}

/// Nodes `up` of `n`, each in its own failure domain.
async fn cluster_of(n: usize, up: &[u32]) -> Cluster {
    let reserved: Vec<_> = (0..n).map(|_| Some(reserve())).collect();
    let ports: Vec<u16> = reserved
        .iter()
        .map(|s| s.as_ref().unwrap().local_addr().unwrap().port())
        .collect();
    let mut c = Cluster {
        reserved,
        addrs: ports
            .iter()
            .map(|p| format!("tcp://127.0.0.1:{p}"))
            .collect(),
        ports,
        _nodes: vec![],
        _dir: tempfile::tempdir().unwrap(),
    };
    for &i in up {
        start(
            &mut c,
            i,
            icecore_node::test_util::single(0, "", "".into(), "".into()).repair_interval_ms,
        )
        .await;
    }
    c
}

fn names(evs: &[Event]) -> Vec<String> {
    evs.iter()
        .map(|e| String::from_utf8(e.payload.to_vec()).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_publish_the_same_events_and_a_reader_sees_each_once_in_writer_order() {
    let c = cluster(&[0, 1, 2]).await;
    let client = Client::connect(&c.addrs, "tok").unwrap();
    let mut a = client.producer("raw.trades.x", "producer-a");
    let mut b = client.producer("raw.trades.x", "producer-b");
    for i in 0..50u64 {
        let id = format!("trade-{i}");
        a.send(i, id.as_bytes(), format!("t{i}").as_bytes());
        b.send(i, id.as_bytes(), format!("t{i}").as_bytes());
        if i % 10 == 9 {
            a.sync().await.unwrap();
            b.sync().await.unwrap();
        }
    }
    let mut r = client
        .consumer("raw.trades.x", "archiver", Start::Beginning)
        .await
        .unwrap();
    let mut got = vec![];
    loop {
        let evs = r.poll(4096).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs);
    }
    let set: BTreeSet<String> = names(&got).into_iter().collect();
    assert_eq!(set.len(), 50, "every event once");
    assert_eq!(got.len(), 50, "no duplicate of a replica's event");
    for w in ["producer-a", "producer-b"] {
        let seqs: Vec<u64> = got
            .iter()
            .filter(|e| e.writer == w)
            .map(|e| e.seq)
            .collect();
        assert!(
            seqs.windows(2).all(|p| p[0] < p[1]),
            "{w} in order: {seqs:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_poll_is_empty_only_when_caught_up_even_past_a_batch_dedup_emptied() {
    // replica b's copy of a's event is a batch with every event dropped by dedup; a reader in
    // small steps reaches it, and an empty poll there would read as "caught up" before b's next
    let c = cluster(&[0, 1, 2]).await;
    let client = Client::connect(&c.addrs, "tok").unwrap();
    let (mut a, mut b) = (client.producer("s", "a"), client.producer("s", "b"));
    a.send(1, b"id0", b"t0");
    a.sync().await.unwrap();
    b.send(2, b"id0", b"t0");
    b.sync().await.unwrap();
    b.send(3, b"id1", b"t1");
    b.sync().await.unwrap();
    let mut r = client.consumer("s", "g", Start::Beginning).await.unwrap();
    let mut got = vec![];
    loop {
        let evs = r.poll(1).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs);
    }
    // (two writers' events in either order: a reader keeps each writer's, not one across them)
    let mut read = names(&got);
    read.sort();
    assert_eq!(read, ["t0", "t1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_position_resumes_on_another_node_losing_and_repeating_nothing() {
    let c = cluster(&[1, 2]).await; // node 0 is down: every client fails over
    let client = Client::connect(&c.addrs, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    for i in 0..40u64 {
        p.send(i, format!("id{i}").as_bytes(), format!("t{i}").as_bytes());
        if i % 5 == 4 {
            p.sync().await.unwrap(); // batches of 5: the read unit
        }
    }
    let mut r = client
        .consumer("raw.trades.x", "archiver", Start::Beginning)
        .await
        .unwrap();
    let first = r.poll(300).await.unwrap();
    assert!(!first.is_empty() && first.len() < 40, "{}", first.len());
    r.commit().await.unwrap();
    // a new archiver pod: resumes at the commit through whichever node answers
    let mut r2 = client
        .consumer(
            "raw.trades.x",
            "archiver",
            Start::Committed {
                or: Box::new(Start::Beginning),
            },
        )
        .await
        .unwrap();
    let mut rest = vec![];
    loop {
        let evs = r2.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        rest.extend(evs);
    }
    let all: Vec<String> = names(&first).into_iter().chain(names(&rest)).collect();
    assert_eq!(all, (0..40).map(|i| format!("t{i}")).collect::<Vec<_>>());
    // a replayer keeps its own cursor in its checkpoint and resumes from it
    let mut r3 = client.consumer_at("raw.trades.x", r.cursor().clone());
    assert_eq!(names(&r3.poll(1 << 20).await.unwrap()), names(&rest));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_commits_the_cursor_it_kept_not_how_far_its_reader_got() {
    // The archiver reads ahead of its uploads: it may commit only what is durable in the object
    // store, so it keeps that cursor itself and commits it, while its consumer is further on.
    let c = cluster(&[0, 1, 2]).await;
    let client = Client::connect(&c.addrs, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    for i in 0..20u64 {
        p.send(i, format!("id{i}").as_bytes(), format!("t{i}").as_bytes());
    }
    p.sync().await.unwrap();
    let mut r = client
        .consumer("raw.trades.x", "archiver", Start::Beginning)
        .await
        .unwrap();
    let read = r.poll(1 << 20).await.unwrap();
    assert_eq!(read.len(), 20);
    let mut uploaded = icecore_client::Cursor::new();
    let log = r.cursor().keys().next().unwrap().clone();
    uploaded.insert(log.clone(), 10); // t0..t9 are durable; t10.. only read
    client
        .commit("archiver", "raw.trades.x", &uploaded)
        .await
        .unwrap();
    let mut resumed = client
        .consumer(
            "raw.trades.x",
            "archiver",
            Start::Committed {
                or: Box::new(Start::End),
            },
        )
        .await
        .unwrap();
    assert_eq!(resumed.cursor().get(&log), Some(&10));
    assert_eq!(
        names(&resumed.poll(1 << 20).await.unwrap()),
        (10..20).map(|i| format!("t{i}")).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_group_can_start_at_a_time_and_compacted_state_is_served() {
    let c = cluster(&[0, 1, 2]).await;
    let client = Client::connect(&c.addrs, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    p.send(1, b"old", b"old");
    p.sync().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    let since = icecore_client::now_ms();
    p.send(2, b"new", b"new");
    p.sync().await.unwrap();
    let mut r = client
        .consumer(
            "raw.trades.x",
            "seeded",
            Start::Committed {
                or: Box::new(Start::Time(since)),
            },
        )
        .await
        .unwrap();
    assert_eq!(names(&r.poll(1 << 20).await.unwrap()), ["new"]);
    let mut s = client.producer("state", "collector");
    s.put(1, b"k1", b"v1");
    s.put(2, b"k1", b"v2");
    s.put(3, b"k2", b"w");
    s.sync().await.unwrap();
    let latest = client.latest("state").await.unwrap();
    assert_eq!(
        latest,
        vec![
            (b"k1".to_vec(), b"v2".to_vec().into()),
            (b"k2".to_vec(), b"w".to_vec().into())
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producer_keeps_several_batches_in_flight_and_sync_waits_for_all() {
    let c = cluster(&[0, 1, 2]).await;
    let client = Client::connect(&c.addrs, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    for i in 0..200u64 {
        p.send(i, format!("id{i}").as_bytes(), format!("t{i}").as_bytes());
        if i % 10 == 9 {
            p.flush().await.unwrap(); // queues the batch; at most the window waits for acks
            assert!(p.in_flight() <= icecore_client::MAX_IN_FLIGHT);
        }
    }
    p.sync().await.unwrap();
    assert_eq!(p.in_flight(), 0);
    let mut r = client.consumer_at("raw.trades.x", Default::default());
    let mut got = vec![];
    loop {
        let evs = r.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs);
    }
    assert_eq!(
        names(&got),
        (0..200).map(|i| format!("t{i}")).collect::<Vec<_>>()
    );
}

/// (an id travels as it is, so the nodes' secrets seed it; one past 1 KiB as its 16-byte
/// xxh3)
#[test]
fn dedup_ids_travel_as_themselves() {
    let id = b"binance-futures-p3-123456";
    assert_eq!(icecore_client::dedup_key(id), id.to_vec());
    assert_eq!(icecore_client::dedup_key(&[7; 2000]).len(), 16);
    assert!(
        icecore_client::dedup_key(b"").is_empty(),
        "no id: never deduplicated"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_compress_by_default_and_readers_decompress() {
    let c = cluster(&[0, 1, 2]).await;
    let client = Client::connect(&c.addrs, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    let mut plain = client.producer("raw.trades.x", "producer-b");
    plain.set_compression(false);
    for i in 0..100u64 {
        let payload =
            format!(r#"{{"exchange":"binance","symbol":"BTCUSDT","trade_id":{i},"side":"buy"}}"#);
        p.send(i, format!("a{i}").as_bytes(), payload.as_bytes());
        plain.send(i, format!("b{i}").as_bytes(), payload.as_bytes());
    }
    p.sync().await.unwrap();
    plain.sync().await.unwrap();
    // (an acknowledged batch is on two nodes of the three, and on the third a moment later:
    // the node a poll reads may be that one, and an empty poll is its end, not the stream's)
    let mut r = client.consumer_at("raw.trades.x", Default::default());
    let mut evs = vec![];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while evs.len() < 200 && std::time::Instant::now() < deadline {
        evs.extend(r.poll(1 << 20).await.unwrap());
        if evs.len() < 200 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
    assert_eq!(evs.len(), 200);
    let bytes = c._nodes[0].local.status().bytes;
    assert_eq!(
        evs.iter()
            .filter(|e| e.payload.starts_with(b"{\"exchange\""))
            .count(),
        200
    );
    // the compressed writer's batch is the smaller of the two
    let a: u64 = evs
        .iter()
        .filter(|e| e.writer == "producer-a")
        .map(|e| e.payload.len() as u64)
        .sum();
    assert!(
        bytes < 2 * a,
        "stored {bytes} bytes for {a} + {a} payload bytes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_end_of_a_stream_is_every_acked_event_even_when_one_node_is_behind() {
    // Why: an acked batch is on 2 of 3 nodes, not on all 3. A reader that takes one node's end
    // as the stream's end (an archiver's replay, a new group at Start::End) would stop short, or skip
    // events, whenever that node is behind: just restarted, or repairing.
    let mut c = cluster(&[1, 2]).await;
    let client = Client::connect(&c.addrs, "tok").unwrap();
    // a stream whose clients ask node 0 first: the node that will be behind
    let stream = (0..)
        .map(|i| format!("raw.trades.{i}"))
        .find(|s| xxhash_rust::xxh3::xxh3_64(s.as_bytes()).is_multiple_of(3))
        .unwrap();
    let mut p = client.producer(&stream, "w");
    for i in 0..40u64 {
        p.send(i, format!("id{i}").as_bytes(), b"x");
        if i % 10 == 9 {
            p.flush().await.unwrap();
        }
    }
    p.sync().await.unwrap();
    start(&mut c, 0, 3_600_000).await; // empty, and no repair within the test

    let end = client.end(&stream).await.unwrap();
    assert_eq!(end.values().sum::<u64>(), 40, "every acked event: {end:?}");
    let at_end = client.consumer(&stream, "g", Start::End).await.unwrap();
    assert_eq!(
        at_end.cursor(),
        &end,
        "a new group at the end skips nothing it should not"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_end_of_a_stream_on_four_nodes_merges_enough_ends_to_meet_every_acked_copy() {
    // Why: an acked batch is on `copies` nodes, so only the ends of nodes - copies + 1 nodes are
    // sure to include one of them. On four nodes with 2 copies, two ends can both miss it, and a
    // reader starting at the end would read acked events as new. Found by crates/models/src/mesh_b.rs (MC_end4).
    let mut c = cluster_of(4, &[0, 1]).await;
    let client = Client::connect(&c.addrs, "tok").unwrap();
    // clients of this stream ask node 2 first, then 3: the two nodes without the batches. The
    // stream is on three of the four nodes, 0 and 1 among them: its third, and the node that
    // does not hold it (it passes the question to one that does), are the two that are empty
    let domains: Vec<String> = (0..4).map(|i| format!("d{i}")).collect();
    let nodes: Vec<(u32, &str)> = (0..4).map(|i| (i, domains[i as usize].as_str())).collect();
    let stream = (0..)
        .map(|i| format!("raw.trades.{i}"))
        .filter(|s| xxhash_rust::xxh3::xxh3_64(s.as_bytes()) % 4 == 2)
        .find(|s| {
            let its = icecore_cluster::placement::nodes_of(s, &nodes, 3);
            its.contains(&0) && its.contains(&1)
        })
        .unwrap();
    let mut p = client.producer(&stream, "w");
    for i in 0..10u64 {
        p.send(i, format!("id{i}").as_bytes(), b"x");
    }
    p.sync().await.unwrap();
    for i in [2, 3] {
        start(&mut c, i, 3_600_000).await; // empty, and no repair within the test
    }
    let end = client.end(&stream).await.unwrap();
    assert_eq!(end.values().sum::<u64>(), 10, "every acked event: {end:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_is_caught_up_only_when_no_node_holds_more_even_when_its_node_is_behind() {
    // Why: an acked batch is on 2 of 3 nodes. A reader whose node is behind (its producer failed
    // over past it, it restarted, it repairs) got an empty poll there and took it for the end:
    // acked events missing from a full read (the client model test found it under load).
    let mut c = cluster(&[1, 2]).await;
    let client = Client::connect(&c.addrs, "tok").unwrap();
    // a stream whose clients ask node 0 first: the node that will be behind
    let stream = (0..)
        .map(|i| format!("raw.trades.{i}"))
        .find(|s| xxhash_rust::xxh3::xxh3_64(s.as_bytes()).is_multiple_of(3))
        .unwrap();
    let mut p = client.producer(&stream, "w");
    for i in 0..40u64 {
        p.send(i, format!("id{i}").as_bytes(), format!("e{i}").as_bytes());
    }
    p.sync().await.unwrap();
    start(&mut c, 0, 3_600_000).await; // empty, and no repair within the test
    let mut r = client
        .consumer(&stream, "all", Start::Beginning)
        .await
        .unwrap();
    let mut got = vec![];
    loop {
        let evs = r.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs);
    }
    assert_eq!(got.len(), 40, "every acked event: {:?}", names(&got));
}

/// A poll's word that the reader is caught up (a formal check: scripts/formal-gate.py counts
/// the lines these run).
mod model_poll {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_poll_is_caught_up_only_when_enough_of_the_stream_s_nodes_answered() {
        // Why: an acked batch is on 2 of 3 nodes. A poll that heard nothing from the node it asked
        // and no answer from the other two took the one empty answer for the end, as `Client::end`
        // would not (it needs any n - copies + 1 nodes: `EndCoversAcked`): an acked event read by no
        // reader, and a fork's look at a stream it would take over, with a writer's events on
        // it, saw nothing there and took it over (the Go SDK's owned_test, CI on an earlier change). It is not
        // caught up: the poll says too few of the stream's nodes answered, until enough do.
        let mut c = cluster(&[1, 2]).await;
        let client = Client::connect(&c.addrs, "tok").unwrap();
        // a stream whose clients ask node 0 first: the node that will be behind
        let stream = (0..)
            .map(|i| format!("raw.alone.{i}"))
            .find(|s| xxhash_rust::xxh3::xxh3_64(s.as_bytes()).is_multiple_of(3))
            .unwrap();
        let mut p = client.producer(&stream, "w");
        p.send(0, b"id0", b"e0");
        p.sync().await.unwrap();
        start(&mut c, 0, 3_600_000).await; // empty, and no repair within the test
        // with all three answering, a reader reads it, then is caught up
        let mut all = client.consumer_at(&stream, Default::default());
        assert_eq!(names(&all.poll(1 << 20).await.unwrap()), ["e0"]);
        assert!(all.poll(1 << 20).await.unwrap().is_empty(), "caught up");
        // the two that hold it go: node 0 alone answers, and has nothing
        for n in c._nodes.drain(..2) {
            n.shutdown().await;
        }
        let mut r = client.consumer_at(&stream, Default::default());
        let e = r
            .poll(1 << 20)
            .await
            .expect_err("caught up with an acked event unread");
        assert!(format!("{e:#}").contains("answered"), "{e:#}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_alone_s_answer_is_enough_to_be_caught_up() {
        // Why: one node holds a copy of every acked batch of its stream (copies = 1 on one
        // node: n - copies + 1 = 1). Its empty answer is the end, as `Client::end` takes it: a
        // reader of a one-node cluster is caught up, not told too few nodes answered.
        let c = cluster_of(1, &[0]).await;
        let client = Client::connect(&c.addrs, "tok").unwrap();
        let mut p = client.producer("raw.one", "w");
        p.send(0, b"id0", b"e0");
        p.sync().await.unwrap();
        let mut r = client.consumer_at("raw.one", Default::default());
        assert_eq!(names(&r.poll(1 << 20).await.unwrap()), ["e0"]);
        assert!(r.poll(1 << 20).await.unwrap().is_empty(), "caught up");
    }
}

/// Clients and a stream's nodes in a cluster of more nodes than copies (a formal check:
/// scripts/formal-gate.py counts the lines these run).
mod props_nodes {
    use super::*;

    /// A stream of a five-node cluster whose nodes are `want`, the first of them first.
    fn stream_on(want: [u32; 3]) -> String {
        let domains: Vec<String> = (0..5).map(|i| format!("d{i}")).collect();
        let nodes: Vec<(u32, &str)> = (0..5).map(|i| (i, domains[i as usize].as_str())).collect();
        (0..)
            .map(|i| format!("raw.trades.{i}"))
            .find(|s| {
                let mut its = icecore_cluster::placement::nodes_of(s, &nodes, 3);
                let first = its[0];
                its.sort();
                first == want[0]
                    && its == {
                        let mut w = want;
                        w.sort();
                        w
                    }
            })
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_end_of_a_stream_is_every_acked_event_through_nodes_that_do_not_hold_it() {
        // Why: a node that does not hold a stream passes a question about it to the stream's first
        // node that answers. A client that counted the ends of two such nodes counted that one
        // node's end twice: on a cluster of five, a client that knew three of the nodes took the
        // end of a node that was behind for the stream's, and a reader starting there read acked
        // events as new. The ends that count are those of the stream's own nodes.
        // a stream on nodes 0, 1 and 2, asked for at node 0 first
        let stream = stream_on([0, 1, 2]);
        let mut c = cluster_of(5, &[1, 2, 3, 4]).await;
        let all = Client::connect(&c.addrs, "tok").unwrap();
        let mut p = all.producer(&stream, "w");
        for i in 0..40u64 {
            p.send(i, format!("id{i}").as_bytes(), b"x");
        }
        p.sync().await.unwrap();
        start(&mut c, 0, 3_600_000).await; // empty, and no repair within the test
        // (its peers dial it again once their back-off from finding it down is over)
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;

        // a client that was given node 0 and the two nodes that do not hold the stream
        let some = [c.addrs[0].clone(), c.addrs[3].clone(), c.addrs[4].clone()];
        let end = Client::connect(&some, "tok").unwrap().end(&stream).await;
        let end = end.unwrap();
        assert_eq!(end.values().sum::<u64>(), 40, "every acked event: {end:?}");
    }

    /// What every node of the cluster passed on to another, in all.
    fn forwarded(c: &Cluster) -> u64 {
        let of = |n: &Arc<Node>| {
            let m = n.local.metrics();
            let line = m.lines().find(|l| l.starts_with("icecore_forwarded_total "));
            line.unwrap()
                .rsplit(' ')
                .next()
                .unwrap()
                .parse::<u64>()
                .unwrap()
        };
        c._nodes.iter().map(of).sum()
    }

    /// The control requests the cluster's nodes took from clients: reads, and where a stream
    /// is. No append, and nothing a peer asks.
    fn asked(c: &Cluster) -> u64 {
        let of = |n: &Arc<Node>| {
            let m = n.local.metrics();
            let head = "icecore_token_requests_total{token=\"*\"} ";
            let line = m.lines().find_map(|l| l.strip_prefix(head));
            line.unwrap().parse::<u64>().unwrap()
        };
        c._nodes.iter().map(of).sum()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_client_asks_where_its_stream_is_once_and_not_with_every_request() {
        // Why: a client asks where its stream is to save the hop of a request passed on. One
        // that asked with every batch it sends or reads would pay a request to save a hop:
        // it asks once, and again only when an answer tells it the stream has moved or what
        // it knows is old.
        let c = cluster_of(5, &[0, 1, 2, 3, 4]).await;
        let client = Client::connect(&c.addrs, "tok").unwrap();
        let stream = stream_on([0, 1, 2]);
        let before = asked(&c);
        let mut p = client.producer(&stream, "w");
        for i in 0..10u64 {
            p.send(i, format!("id{i}").as_bytes(), b"x");
            p.sync().await.unwrap();
        }
        let asks = asked(&c) - before;
        assert!(
            (1..=2).contains(&asks),
            "a producer of 10 batches asked {asks} times"
        );
        // a reader's requests are its reads and the one that asks (a node that is behind by
        // a batch is one read more: far from a request to ask with every read)
        let before = asked(&c);
        let mut r = client.consumer_at(&stream, Default::default());
        let (mut got, mut polls) = (0, 0u64);
        while got < 10 {
            got += r.poll(1).await.unwrap().len();
            polls += 1;
        }
        let requests = asked(&c) - before;
        assert_eq!(polls, 10, "a batch a poll");
        assert!(
            (polls + 1..polls + 5).contains(&requests),
            "{requests} requests for {polls} reads"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_producer_and_a_reader_ask_the_stream_s_nodes_and_no_node_passes_anything_on() {
        // Why: with five nodes and three copies, two in five streams were written and read
        // through a node that does not hold them, at a hop per request. A client that asks
        // where the stream is sends to its nodes, whichever nodes it was given.
        let c = cluster_of(5, &[0, 1, 2, 3, 4]).await;
        for given in [&c.addrs[..], &c.addrs[3..4]] {
            let client = Client::connect(given, "tok").unwrap();
            for s in 0..6 {
                let stream = format!("session-{s}-{}", given.len());
                let mut p = client.producer(&stream, "w");
                for i in 0..30u64 {
                    p.send(i, format!("id{i}").as_bytes(), b"x");
                    if i % 10 == 9 {
                        p.flush().await.unwrap();
                    }
                }
                p.sync().await.unwrap();
                let mut r = client.consumer_at(&stream, Default::default());
                let mut got = 0;
                loop {
                    let evs = r.poll(1 << 20).await.unwrap();
                    if evs.is_empty() {
                        break;
                    }
                    got += evs.len();
                }
                assert_eq!(got, 30, "{stream}");
                assert_eq!(client.end(&stream).await.unwrap().values().sum::<u64>(), 30);
            }
        }
        assert_eq!(forwarded(&c), 0, "requests passed on to a stream's node");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_producer_whose_stream_s_first_node_is_down_writes_on_and_a_reader_reads_it() {
        // Why: the stream's first node is where its producers send; while it is down they
        // must fail over as before, and a reader must read what they wrote from the others.
        let stream = stream_on([0, 1, 2]);
        let mut c = cluster_of(5, &[1, 2, 3, 4]).await;
        let client = Client::connect(&c.addrs, "tok").unwrap();
        let mut p = client.producer(&stream, "w");
        for i in 0..20u64 {
            p.send(i, format!("id{i}").as_bytes(), b"x");
            p.flush().await.unwrap();
        }
        p.sync().await.unwrap();
        let mut r = client.consumer_at(&stream, Default::default());
        let mut got = 0;
        while got < 20 {
            let evs = r.poll(1 << 20).await.unwrap();
            assert!(!evs.is_empty(), "caught up at {got} of 20");
            got += evs.len();
        }
        // the node is back: the producer finds it again, and nothing is passed on from then
        start(&mut c, 0, 3_600_000).await;
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        p.send(20, b"id20", b"x");
        p.sync().await.unwrap();
        let before = forwarded(&c);
        for i in 21..30u64 {
            p.send(i, format!("id{i}").as_bytes(), b"x");
            p.sync().await.unwrap();
        }
        assert_eq!(forwarded(&c), before, "appends to the stream's first node");
        assert_eq!(client.end(&stream).await.unwrap().values().sum::<u64>(), 30);
    }
}

/// Why: a cursor reads a writer log only as far as it goes on without a gap, so a batch
/// that failed (here, every node down: its outcome unknown, nothing stored) and was not sent
/// again left its log a gap no batch fills. The producer went on in that log, and every batch
/// it sent after was acknowledged on its copies and read by no cursor, ever. It sends the
/// failed batch again, as it was, before the next: both are read, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producer_s_batches_after_one_that_failed_are_read() {
    let mut c = cluster_of(3, &[]).await;
    let mut client = Client::connect(&c.addrs, "tok").unwrap();
    client
        .set_append_deadline(std::time::Duration::from_secs(1))
        .unwrap();
    let mut p = client.producer("raw.gap", "w");
    p.send(0, b"lost", b"x");
    assert!(p.sync().await.is_err(), "no node is up");
    for i in 0..3 {
        start(&mut c, i, 3_600_000).await;
    }
    p.send(1, b"after", b"y");
    p.sync().await.unwrap();
    // (a reader is caught up once none of the stream's nodes has more: polled until then)
    let mut r = client.consumer_at("raw.gap", Default::default());
    let mut evs = vec![];
    loop {
        let got = r.poll(1 << 20).await.unwrap();
        if got.is_empty() {
            break;
        }
        evs.extend(got);
    }
    assert_eq!(
        names(&evs),
        ["x", "y"],
        "the failed batch sent again, and the one after"
    );
}

/// The cost of a resumed consumer's rebuild (crates/models/src/dedup_read.rs, rule
/// `rebuild`), for the pull request: it reads back the window its cursor is past, as batches.
/// Run by hand: `ICECORE_REBUILD_IDS=1000000 cargo test --release -p icecore-cluster --test sdk
/// -- --ignored --nocapture a_resumed_consumer_s_rebuild`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn a_resumed_consumer_s_rebuild_reads_back_its_window() {
    let n: u64 = std::env::var("ICECORE_REBUILD_IDS").map_or(100_000, |v| v.parse().unwrap());
    let c = cluster_of(1, &[0]).await;
    let cl = Client::connect(&c.addrs, "tok").unwrap();
    let mut p = cl.producer("raw", "w");
    // (incompressible, as market data near enough: a batch is read back as its bytes)
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut payload = [0u8; 200];
    for i in 0..n {
        for b in payload.iter_mut() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            *b = x as u8;
        }
        p.send(i, &i.to_le_bytes(), &payload);
        // (a batch fits the test's 1 MiB segments)
        if i % 2_000 == 1_999 {
            p.sync().await.unwrap();
        }
    }
    p.sync().await.unwrap();
    let mut r = cl.consumer_at("raw", Default::default());
    let mut got = 0;
    loop {
        let evs = r.poll(4 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got += evs.len() as u64;
    }
    assert_eq!(got, n);
    let t = std::time::Instant::now();
    let mut r = cl.consumer_at("raw", r.cursor().clone());
    // (measured at the node's cap, not the consumer's default)
    r.set_dedup_max_entries(u64::MAX);
    assert!(r.poll(4 << 20).await.unwrap().is_empty());
    let took = t.elapsed();
    eprintln!(
        "rebuild of {n} ids ({} MB of batches): {took:?}, {:.0} ids/s; overflowed {}",
        n * 220 / 1_000_000,
        n as f64 / took.as_secs_f64(),
        r.dedup_overflowed()
    );
}
