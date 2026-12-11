//! The node's Prometheus endpoint and health check (what a market-data deployment's alerts and the
//! StatefulSet probes read in place of Redpanda's and kafka-exporter's metrics).

use icecore_cluster::node::Node;
use icecore_cluster::proto::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A free port, held (bound with SO_REUSEADDR, as the node binds, but not listening) for as
/// long as the socket lives, so no test running in parallel takes it before the node binds it.
fn reserve() -> (tokio::net::TcpSocket, std::net::SocketAddr) {
    let s = tokio::net::TcpSocket::new_v4().unwrap();
    s.set_reuseaddr(true).unwrap();
    s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let a = s.local_addr().unwrap();
    (s, a)
}

async fn get(addr: std::net::SocketAddr, path: &str) -> (u16, String) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    let code = out.split(' ').nth(1).unwrap().parse().unwrap();
    (code, out.split("\r\n\r\n").nth(1).unwrap_or("").to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_report_appends_dedup_and_storage_and_health_follows_the_fence() {
    let d = tempfile::tempdir().unwrap();
    let (_held, addr) = reserve();
    let mut c = icecore_node::test_util::single(0, "a", d.path().to_path_buf(), "tok".into());
    c.segment_size = 1 << 20;
    c.dedup_window_ms = Some(300_000); // (off unless configured: it counts a dropped duplicate)
    c.listen_metrics = Some(addr);
    c.storage_failpoints.fail_data_sync_after = Some(2);
    let node = Node::open(c).await.unwrap();
    node.spawn_listeners().await.unwrap();
    let addr = node.local.cfg.listen_metrics.unwrap();
    let log = |w: &str| LogId {
        stream: "raw.trades.x".into(),
        writer: w.into(),
        epoch: 1,
    };
    for w in ["a", "b"] {
        let b = Batch::encode_keyed(&log(w), 0, &[(1, b"id1", b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    let (code, body) = get(addr, "/metrics").await;
    assert_eq!(code, 200);
    for line in [
        "icecore_batches 2",
        "icecore_dedup_dropped_total{stream=\"*\"} 1",
        "icecore_fatal 0",
    ] {
        assert!(
            body.lines().any(|l| l == line),
            "missing {line:?} in\n{body}"
        );
    }
    assert!(body.contains("icecore_dedup_window_seconds "), "{body}");
    assert!(body.contains("icecore_fsyncs_total "), "{body}");
    assert_eq!(get(addr, "/health").await.0, 200);
    // the third append's fsync fails: the node is fenced and must be restarted
    let b = Batch::encode(&log("c"), 0, &[(1, b"x")]).unwrap();
    assert!(!node.append(1, b).await.is_success());
    assert_eq!(get(addr, "/health").await.0, 503);
    assert!(
        get(addr, "/metrics")
            .await
            .1
            .lines()
            .any(|l| l == "icecore_fatal 1")
    );
    assert_eq!(get(addr, "/nope").await.0, 404);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_report_each_groups_lag_behind_its_stream() {
    // what kafka-exporter gives a market-data deployment's alerts today: per consumer group and topic, lag
    let d = tempfile::tempdir().unwrap();
    let mut c = icecore_node::test_util::single(0, "a", d.path().to_path_buf(), "tok".into());
    c.segment_size = 1 << 20;
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "raw.trades.x".into(),
        writer: "p".into(),
        epoch: 1,
    };
    for seq in (0..10).step_by(2) {
        let b = Batch::encode(&log, seq, &[(1, b"a"), (2, b"b")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    let pos: icecore_cluster::store::Cursor = [(log, 6)].into_iter().collect();
    node.commit_position("raw-archiver-trades-x", "raw.trades.x", &pos)
        .await
        .unwrap();
    let m = node.local.metrics();
    let lag = r#"icecore_group_lag_events{group="raw-archiver-trades-x",stream="raw.trades.x"} 4"#;
    assert!(m.lines().any(|l| l == lag), "missing {lag:?} in\n{m}");
    assert!(m.contains(r#"icecore_group_commit_age_seconds{group="raw-archiver-trades-x",stream="raw.trades.x"} "#), "{m}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_split_across_tcp_writes_is_read_whole() {
    // a probe's request can arrive in pieces: the path is read only once the headers end
    let d = tempfile::tempdir().unwrap();
    let (_held, addr) = reserve();
    let mut c = icecore_node::test_util::single(0, "a", d.path().to_path_buf(), "tok".into());
    c.segment_size = 1 << 20;
    c.listen_metrics = Some(addr);
    let node = Node::open(c).await.unwrap();
    node.spawn_listeners().await.unwrap();
    let mut s = tokio::net::TcpStream::connect(node.local.cfg.listen_metrics.unwrap())
        .await
        .unwrap();
    s.set_nodelay(true).unwrap();
    s.write_all(b"GET /hea").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    s.write_all(b"lth HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.1 200 OK"), "{out}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_groups_commit_age_is_in_seconds() {
    // the alert on a stuck consumer compares this gauge with a threshold in seconds
    let d = tempfile::tempdir().unwrap();
    let mut c = icecore_node::test_util::single(0, "a", d.path().to_path_buf(), "tok".into());
    c.segment_size = 1 << 20;
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "p".into(),
        epoch: 1,
    };
    for seq in 0..2 {
        let b = Batch::encode(&log, seq, &[(1, b"a")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    let pos: icecore_cluster::store::Cursor = [(log, 1)].into_iter().collect();
    // (the age runs from the commit's append, before its fsync: a runner whose disk or CPU
    // stalls adds to it, CI's "10 s after a commit 1.2 s ago". Bounded by the node's own
    // clock around it instead: a gauge in ms would still be a thousand times too large)
    let before = icecore_cluster::store::now_ms();
    node.commit_position("g", "s", &pos).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1_200)).await;
    let m = node.local.metrics();
    let most = (icecore_cluster::store::now_ms() - before) / 1000;
    let age: u64 = m
        .lines()
        .find_map(|l| l.strip_prefix(r#"icecore_group_commit_age_seconds{group="g",stream="s"} "#))
        .unwrap_or_else(|| panic!("no commit age in\n{m}"))
        .parse()
        .unwrap();
    assert!(
        (1..=most).contains(&age),
        "{age} s after a commit 1.2 s ago, at most {most} s"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_say_which_build_and_node_and_what_the_process_uses() {
    // Why: during a roll the image pin and the pods disagree for a while; the cluster's
    // cAdvisor scrape had no RSS series, so memory was read from `memory.stat` in the pod.
    let d = tempfile::tempdir().unwrap();
    let (_held, addr) = reserve();
    let mut c = icecore_node::test_util::single(4, "zone-b", d.path().to_path_buf(), "tok".into());
    c.listen_metrics = Some(addr);
    let node = Node::open(c).await.unwrap();
    node.spawn_listeners().await.unwrap();
    let (_, body) = get(addr, "/metrics").await;
    let commit = option_env!("ICECORE_COMMIT").unwrap_or("unknown");
    for line in [
        format!(
            "icecore_build_info{{version=\"{}\",commit=\"{commit}\"}} 1",
            env!("CARGO_PKG_VERSION")
        ),
        "icecore_node_info{node=\"4\",domain=\"zone-b\"} 1".into(),
    ] {
        assert!(body.lines().any(|l| l == line), "{line:?} in\n{body}");
    }
    let value = |name: &str| -> f64 {
        (body.lines())
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
            .unwrap_or_else(|| panic!("{name} in\n{body}"))
    };
    let rss = value("process_resident_memory_bytes");
    assert!(
        rss > (4 << 20) as f64 && rss < (64u64 << 30) as f64,
        "{rss}"
    );
    let fds = value("process_open_fds");
    assert!((3.0..100_000.0).contains(&fds), "{fds}");
    let cpu = value("process_cpu_seconds_total");
    // what the kernel says the process used, about when it was scraped (other tests run
    // meanwhile)
    // SAFETY: rusage is plain integers: all zeroes is a value of it
    #[allow(unsafe_code)]
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: getrusage writes the struct it is given, and nothing else
    #[allow(unsafe_code)]
    let got = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    assert_eq!(got, 0);
    let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    let used = secs(u.ru_utime) + secs(u.ru_stime);
    assert!((cpu - used).abs() < 0.5, "{cpu} against getrusage's {used}");
    // 300 ms of CPU more show (of CPU, by the kernel's count: on a busy machine a loop of
    // 300 ms by the clock gets less)
    let cpu_now = || {
        // SAFETY: rusage is plain integers: all zeroes is a value of it
        #[allow(unsafe_code)]
        let mut u: libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: getrusage writes the struct it is given, and nothing else
        #[allow(unsafe_code)]
        let got = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
        assert_eq!(got, 0);
        secs(u.ru_utime) + secs(u.ru_stime)
    };
    let start = cpu_now();
    while cpu_now() - start < 0.3 {
        std::hint::black_box(0u64.wrapping_add(1));
    }
    let after: f64 = (get(addr, "/metrics").await.1.lines())
        .find_map(|l| l.strip_prefix("process_cpu_seconds_total ")?.parse().ok())
        .unwrap();
    assert!(after - cpu >= 0.2, "{cpu} -> {after}");
}
