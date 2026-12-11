use super::*;
use crate::test_util::{Buf, field, logged};
use std::io::{Read, Write};

fn config(dir: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    c.segment_size = 8 << 10;
    c.target_copies = 1;
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    c.streams.insert("c".into(), compacted);
    c
}

fn rt() -> tokio::runtime::Runtime {
    // (one thread: what the node logs while it opens is this thread's to capture)
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// A probe's request: the status and the body, or None if nothing answers.
fn get(addr: SocketAddr, path: &str) -> Option<(u16, String)> {
    let mut s = std::net::TcpStream::connect(addr).ok()?;
    // (a port nobody answers on is no answer, not a test that hangs)
    s.set_read_timeout(Some(Duration::from_secs(10))).ok()?;
    s.write_all(format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes())
        .ok()?;
    let mut out = String::new();
    s.read_to_string(&mut out).ok()?;
    let code = out.split(' ').nth(1)?.parse().ok()?;
    Some((code, out.split("\r\n\r\n").nth(1)?.to_string()))
}

/// The (phase, steps, unit) of each phase a start logged as done, in order.
fn phases(said: &str) -> Vec<(String, u64, String)> {
    (said.lines())
        .filter(|l| l.contains(" recovered ") && field(l, "phase").is_some())
        .map(|l| {
            let f = |name| field(l, name).unwrap().to_string();
            assert!(f("ms").parse::<u64>().is_ok(), "{l}");
            (f("phase"), f("steps").parse().unwrap(), f("unit"))
        })
        .collect()
}

/// Why: a start of a large log takes minutes, and an operator (or whoever sizes a
/// startup probe) must be able to tell what it is doing and how much of it is left
/// (an earlier change: 15 minutes at one core without a line). Each phase says how many steps
/// it took: the log's segments, the index records replayed (all of them without a
/// checkpoint, those past it with one), the compacted streams' batches, the records of
/// the dedup window. Once the node is open the recovery is in no phase.
#[test]
fn a_start_logs_each_phase_of_its_recovery_and_how_many_steps_it_took() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.dedup_window_ms = Some(300_000); // (off unless configured: the window is a phase)
    let log = |stream: &str| LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let rt = rt();
    let (records, segments) = rt.block_on(async {
        let node = Node::open(c.clone()).await.unwrap();
        for seq in 0..30u64 {
            let key = [seq as u8 % 7];
            let b = Batch::encode_keyed(&log("c"), seq, &[(seq, &key[..], &[1u8; 300][..])]);
            assert!(node.append(1, b.unwrap()).await.is_success());
        }
        for seq in 0..40u64 {
            let key = seq.to_le_bytes();
            let b = Batch::encode_keyed(&log("s"), seq, &[(seq, &key[..], &[2u8; 300][..])]);
            assert!(node.append(1, b.unwrap()).await.is_success());
        }
        let segments = node.wal.stats.segments.load(Ordering::Relaxed);
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        (node.wal.reader.next_lsn(), segments)
    });
    assert_eq!(records, 70);
    // without a checkpoint: the whole log's index
    std::fs::remove_file(d.path().join("streams.redb")).unwrap();
    let rec = Arc::<Recovery>::default();
    let (node, said) = logged(|| {
        rt.block_on(Node::open_with(
            c.clone(),
            rec.clone(),
            cfg!(feature = "enterprise"),
        ))
    });
    let node = node.unwrap();
    let unit = |phase: &str, steps: u64, unit: &str| (phase.to_string(), steps, unit.to_string());
    assert_eq!(
        phases(&said),
        [
            unit("log segments", segments, "segments"),
            unit("streams database", 0, "databases"),
            unit("index replay", 70, "records"),
            unit("deletes", 0, "records"),
            unit("compacted replay", 30, "batches"),
            unit("dedup window", 70, "records"),
        ],
        "{said}"
    );
    assert!(
        said.lines().last().unwrap().contains("recovered log"),
        "{said}"
    );
    assert_eq!(rec.status(), None, "open: in no phase");
    assert_eq!(node.latest("c").len(), 7);
    // with one: the records past the segments it had absorbed
    let absorbed = node.store.absorbed_end();
    assert!(absorbed > 0 && absorbed < 70, "{absorbed}");
    rt.block_on(async {
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    drop(node);
    let (node, said) = logged(|| rt.block_on(Node::open(c.clone())));
    assert_eq!(
        phases(&said)[2],
        unit("index replay", 70 - absorbed, "records")
    );
    let node = node.unwrap();
    assert_eq!(node.store.totals().0, 70);
    // a dedup window that begins inside the log: its records are counted from there
    // (the window starts on a whole second: what is before must be over a second older)
    let mut short = c.clone();
    short.dedup_window_ms = Some(2000);
    rt.block_on(async {
        tokio::time::sleep(Duration::from_millis(3100)).await;
        for seq in 40..50u64 {
            let key = seq.to_le_bytes();
            let b = Batch::encode_keyed(&log("s"), seq, &[(seq, &key[..], &[2u8; 300][..])]);
            assert!(node.append(1, b.unwrap()).await.is_success());
        }
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    drop(node);
    let rec = Arc::<Recovery>::default();
    let (node, said) = logged(|| {
        rt.block_on(Node::open_with(
            short,
            rec.clone(),
            cfg!(feature = "enterprise"),
        ))
    });
    assert_eq!(node.unwrap().store.totals().0, 80);
    let (far, total) = (
        rec.steps.done.load(Ordering::Relaxed),
        rec.steps.total.load(Ordering::Relaxed),
    );
    // (the window starts after the last segment wholly older than it: how many records
    // that leaves depends on where the segments end and how long the restart took)
    assert!(
        (1..80).contains(&total),
        "{total} records in the window: {said}"
    );
    assert_eq!(far, total, "{said}");
    assert_eq!(phases(&said)[5], unit("dedup window", total, "records"));
}

/// Why: a phase of minutes says how far it is on the way, not only when it is done: a
/// line every `recovery_progress_ms` with the phase, its position, its end and its rate,
/// from a thread of its own (the recovery does not stop to write them), and no more once
/// the recovery is over.
#[test]
fn a_recovery_under_way_is_logged_every_interval_until_it_is_over() {
    static LOG: std::sync::OnceLock<Buf> = std::sync::OnceLock::new();
    let buf = LOG.get_or_init(|| {
        let buf = Buf::default();
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(buf.clone());
        tracing::subscriber::set_global_default(sub.finish()).unwrap();
        buf
    });
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.recovery_progress_ms = 1;
    let rec = Arc::<Recovery>::default();
    rec.phase("a phase of this test", "steps", 9);
    rec.at(4);
    let lines = || {
        let said = buf.text();
        let mine = |l: &&str| field(l, "phase") == Some("a phase of this test");
        said.lines()
            .filter(mine)
            .map(String::from)
            .collect::<Vec<_>>()
    };
    let reporting = c.report(&rec);
    let deadline = crate::clock::now() + Duration::from_secs(20);
    while lines().len() < 3 {
        assert!(crate::clock::now() < deadline, "{:?}", lines());
        std::thread::sleep(Duration::from_millis(1));
    }
    let l = lines()[0].clone();
    assert!(l.contains(" recovering "), "{l}");
    assert_eq!(
        (field(&l, "done"), field(&l, "total")),
        (Some("4"), Some("9")),
        "{l}"
    );
    assert_eq!(field(&l, "unit"), Some("steps"), "{l}");
    assert!(field(&l, "per_s").unwrap().parse::<u64>().is_ok(), "{l}");
    // over: the thread ends, and nothing more is logged
    drop(reporting);
    std::thread::sleep(Duration::from_millis(50));
    let n = lines().len();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(lines().len(), n);
    // and an interval of seconds logs nothing in a start of milliseconds, nor does none
    for ms in [60_000, 0] {
        c.recovery_progress_ms = ms;
        let reporting = c.report(&rec);
        std::thread::sleep(Duration::from_millis(50));
        drop(reporting);
        assert_eq!(lines().len(), n, "every {ms} ms");
    }
    // every 5 s unless the config says otherwise, as an operator writes it
    assert_eq!(config(d.path()).recovery_progress_ms, 5_000);
    let json = serde_json::to_value(&c).unwrap();
    let mut json = json.as_object().unwrap().clone();
    assert_eq!(json.remove("recovery_progress_ms"), Some(0.into()));
    let c: NodeConfig = serde_json::from_value(json.into()).unwrap();
    assert_eq!(c.recovery_progress_ms, 5_000);
}

/// Why: a node that recovers for minutes was killed by its liveness probe, which could
/// not tell it from a dead one: nothing listened until the recovery was over (an earlier change).
/// While it recovers the metrics port answers `/live` with 200 (alive: leave it be) and
/// everything else with 503 (not serving: no traffic, no scrape), both saying how far
/// the recovery is; a client that sends nothing does not keep the port from the next.
#[test]
fn a_recovering_node_answers_that_it_is_alive_and_not_serving_and_how_far_it_is() {
    let rec = Arc::<Recovery>::default();
    let (_held, addr) = crate::test_util::reserve();
    let early = Recovering::listen(addr, rec.clone()).unwrap();
    assert_eq!(
        get(addr, "/live"),
        Some((200, "recovering: starting\n".into()))
    );
    rec.phase("index replay", "records", 500);
    rec.at(120);
    let at = "recovering: index replay: 120 of 500 records\n";
    assert_eq!(get(addr, "/live"), Some((200, at.into())));
    assert_eq!(get(addr, "/health"), Some((503, at.into())));
    assert_eq!(get(addr, "/metrics"), Some((503, at.into())));
    // silent, then closed without a request; too long a request; not a request at all
    let silent = std::net::TcpStream::connect(addr).unwrap();
    drop(std::net::TcpStream::connect(addr).unwrap());
    let mut long = std::net::TcpStream::connect(addr).unwrap();
    let _ = long.write_all(&[b'a'; 4096]);
    let mut odd = std::net::TcpStream::connect(addr).unwrap();
    odd.write_all(&[0xff, 0xfe, b'\r', b'\n', b'\r', b'\n'])
        .unwrap();
    assert_eq!(get(addr, "/live"), Some((200, at.into())));
    let mut none = String::new();
    let _ = long.read_to_string(&mut none);
    let _ = odd.read_to_string(&mut none);
    assert_eq!(none, "", "no answer to what is no request");
    drop(silent);
    // one that sends a byte now and then holds the port no longer than a silent one
    let mut slow = std::net::TcpStream::connect(addr).unwrap();
    let trickle = std::thread::spawn(move || {
        for _ in 0..40 {
            if slow.write_all(b"G").is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    });
    std::thread::sleep(Duration::from_millis(50));
    let asked = crate::clock::now();
    assert_eq!(get(addr, "/live"), Some((200, at.into())));
    assert!(
        crate::clock::elapsed(asked) < Duration::from_millis(2_000),
        "{:?}",
        crate::clock::elapsed(asked)
    );
    trickle.join().unwrap();
    // the node takes the listener over: whoever connects from here on waits for it
    let l = early.stop();
    assert_eq!(l.local_addr().unwrap(), addr);
    let mut waiting = std::net::TcpStream::connect(addr).unwrap();
    waiting
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    waiting.write_all(b"GET /live HTTP/1.1\r\n\r\n").unwrap();
    assert!(
        waiting.read(&mut [0u8; 1]).is_err(),
        "nobody answers meanwhile"
    );
}

/// Why: the metrics port takes no token. A client that connected and sent nothing held a
/// task for as long as it liked, and as many as it opened: it is let go after
/// `METRICS_WAIT`, and the port answers others meanwhile.
#[test]
fn a_metrics_client_that_sends_nothing_is_let_go_and_others_are_answered() {
    use std::io::{Read, Write};
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    let (_held, addr) = crate::test_util::reserve();
    c.listen_metrics = Some(addr);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _node = rt.block_on(Node::start(c)).unwrap();
    let connect = || {
        let s = std::net::TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(METRICS_WAIT + Duration::from_secs(5)))
            .unwrap();
        s
    };
    let mut silent = connect();
    assert_eq!(
        get(addr, "/live"),
        Some((200, "ok\n".into())),
        "answered meanwhile"
    );
    // a request too large to read is let go at once
    let mut large = connect();
    let _ = large.write_all(&[b'x'; 9000]);
    assert_eq!(large.read(&mut [0u8; 1]).unwrap_or(0), 0, "closed");
    // past the bound a connection is closed at once, not held
    let held: Vec<_> = (1..METRICS_CONNS).map(|_| connect()).collect();
    std::thread::sleep(Duration::from_millis(200));
    let t = crate::clock::now();
    let mut over = connect();
    assert_eq!(over.read(&mut [0u8; 1]).unwrap_or(0), 0, "closed");
    assert!(crate::clock::elapsed(t) < METRICS_WAIT, "held, not closed");
    // and the silent one is let go after `METRICS_WAIT`
    let t = crate::clock::now();
    assert_eq!(silent.read(&mut [0u8; 1]).unwrap(), 0, "closed");
    let took = crate::clock::elapsed(t);
    assert!(took < METRICS_WAIT + Duration::from_secs(4), "{took:?}");
    drop(held);
}

/// Why: `icecore-node serve` starts a node this way. Its metrics port answers through the
/// recovery and after it without a gap (the same listener), `/health` and `/live` then say
/// the node serves, and a start that fails gives the port back.
#[test]
fn a_started_node_answers_its_probes_as_serving_and_a_failed_start_frees_the_port() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    let (_held, addr) = crate::test_util::reserve();
    c.listen_metrics = Some(addr);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    // a start that fails: a stream config the node refuses, after the port was open
    let mut bad = c.clone();
    bad.token = String::new();
    assert!(rt.block_on(Node::start(bad)).is_err());
    assert_eq!(get(addr, "/live"), None, "nothing listens");
    let node = rt.block_on(Node::start(c.clone())).unwrap();
    assert_eq!(get(addr, "/live"), Some((200, "ok\n".into())));
    assert_eq!(get(addr, "/health"), Some((200, "ok\n".into())));
    // a cluster's hooks that say nothing of the node's readiness (`Ext::unready`'s default,
    // which only a cluster whose control plane stopped overrides): still serving
    let _x = super::fake_ext::Fake::default().attach(&node);
    assert_eq!(get(addr, "/health"), Some((200, "ok\n".into())));
    assert_eq!(get(addr, "/started").map(|a| a.0), Some(404));
    assert!(
        get(addr, "/metrics")
            .unwrap()
            .1
            .contains("icecore_build_info")
    );
    // fenced: neither alive nor serving (it exits and restarts)
    node.wal.fatal.store(true, Ordering::Release);
    assert_eq!(get(addr, "/live"), Some((503, "storage fenced\n".into())));
    assert_eq!(get(addr, "/health"), Some((503, "storage fenced\n".into())));
    // a node opened and then told to listen (the tests' way) opens the port itself
    drop(node);
    let d2 = tempfile::tempdir().unwrap();
    let mut c2 = config(d2.path());
    let (_held2, addr2) = crate::test_util::reserve();
    c2.listen_metrics = Some(addr2);
    let node = rt.block_on(async {
        let node = Node::open(c2.clone()).await.unwrap();
        node.spawn_listeners().await.unwrap();
        node
    });
    let at = c2.listen_metrics.unwrap();
    assert_eq!(get(at, "/live"), Some((200, "ok\n".into())));
    // without a metrics port a start opens none
    drop(node);
    let d = tempfile::tempdir().unwrap();
    let c = config(d.path());
    let node = rt.block_on(Node::start(c)).unwrap();
    assert_eq!(node.cfg.listen_metrics, None);
}

/// Why: the Community binary serves for as long as `until_fault` runs and exits (70) when
/// it returns. A healthy node must go on serving across its retention passes, and one
/// whose storage is fenced must stop, so that it restarts and recovers.
#[tokio::test]
async fn a_node_serves_until_its_storage_faults_and_no_longer() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.retention_interval_ms = 10;
    let node = Node::open(c).await.unwrap();
    let serving = tokio::spawn({
        let node = node.clone();
        async move { node.until_fault().await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!serving.is_finished(), "a healthy node stopped serving");
    node.wal.fatal.store(true, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(5), serving)
        .await
        .expect("a fenced node went on serving")
        .unwrap();
}
