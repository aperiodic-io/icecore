use super::*;

use proptest::prelude::*;

use std::collections::BTreeSet;

fn config(dir: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    (c.segment_size, c.peer_token) = (16 << 10, Some("peers".into()));
    let age = |ms| StreamConfig {
        retention_ms: ms,
        ..Default::default()
    };
    c.streams.insert("s/*".into(), age(Some(5_000)));
    c.streams.insert("s/long/*".into(), age(None));
    c.streams.insert("named".into(), age(Some(10_000)));
    // Scoped tokens are the Enterprise edition's; the other metrics hold without them.
    #[cfg(feature = "enterprise")]
    {
        let token = |token: &str, prefixes: &[&str]| TokenConfig {
            token: token.into(),
            prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
            read: true,
            write: true,
            append_bytes_per_s: None,
        };
        c.tokens = vec![
            token("t0", &["s/"]),
            token("t1", &["x/", "y/"]),
            token("t2", &["s/"]),
        ];
    }
    c
}

fn log(stream: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    }
}

async fn write(node: &Arc<Node>, stream: &str, n: u64) {
    for seq in 0..n {
        let b = Batch::encode(&log(stream), seq, &[(seq, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
}

async fn commit(node: &Arc<Node>, group: &str, stream: &str, at: u64) {
    let pos: Cursor = [(log(stream), at)].into_iter().collect();
    node.commit_position(group, stream, &pos).await.unwrap();
}

/// The series of a metric, by their labels.
fn series(m: &str, name: &str) -> BTreeMap<String, u64> {
    (m.lines()
        .filter_map(|l| l.strip_prefix(name)?.strip_prefix('{')))
    .map(|l| {
        let (labels, v) = l.rsplit_once("} ").unwrap();
        (labels.to_string(), v.parse().unwrap())
    })
    .collect()
}

const STREAMS: [&str; 6] = ["named", "free", "s/1", "s/2", "s/long/1", "s/long/2"];

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    /// Why: with a stream per session, a series per reader group and stream grows without
    /// bound, and so does every scrape. The series of a scrape are those of the rule
    /// spelled out here: a position on a class's stream is counted under its class (one
    /// series a class, however many streams and groups), with the events its readers lag
    /// by; a stream the config names keeps a series per group, as an operator's alerts on
    /// it expect, and so does a stream no config covers (as before classes).
    #[test]
    fn a_scrape_s_reader_series_are_per_class_except_for_streams_named_or_uncovered(
        commits in prop::collection::vec((0usize..3, 0usize..6, 0u64..4), 0..12),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let d = tempfile::tempdir().unwrap();
        let m = rt.block_on(async {
            let node = Node::open(config(d.path())).await.unwrap();
            for stream in STREAMS {
                write(&node, stream, 4).await;
            }
            for &(g, s, at) in &commits {
                commit(&node, &format!("g{g}"), STREAMS[s], at).await;
            }
            node.metrics()
        });
        // the reference: the furthest commit of each (group, stream), one writer log's (rule A:
        // a commit behind it moves nothing)
        let mut last: BTreeMap<(usize, usize), u64> = BTreeMap::new();
        for &(g, s, at) in &commits {
            let x = last.entry((g, s)).or_default();
            *x = (*x).max(at);
        }
        let (mut own, mut count, mut lag) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
        for (&(g, s), &at) in &last {
            let class = match STREAMS[s] {
                x if x.starts_with("s/long/") => "s/long/*",
                x if x.starts_with("s/") => "s/*",
                _ => {
                    own.insert(format!("group=\"g{g}\",stream=\"{}\"", STREAMS[s]), 4 - at);
                    continue;
                }
            };
            *count.entry(format!("stream=\"{class}\"")).or_insert(0) += 1;
            *lag.entry(format!("stream=\"{class}\"")).or_insert(0) += 4 - at;
        }
        for class in ["s/*", "s/long/*"] {
            // (a class without positions has its series all the same: a count of 0)
            count.entry(format!("stream=\"{class}\"")).or_insert(0);
            lag.entry(format!("stream=\"{class}\"")).or_insert(0);
        }
        prop_assert_eq!(series(&m, "icecore_group_lag_events"), own.clone());
        prop_assert_eq!(series(&m, "icecore_group_commit_age_seconds").len(), own.len());
        prop_assert_eq!(series(&m, "icecore_class_positions"), count);
        prop_assert_eq!(series(&m, "icecore_class_lag_events"), lag);
    }

    /// Why: a reader's position is kept in RAM and in a snapshot, one per group and stream,
    /// and with a stream per session they would pile up for good. A position older than
    /// its stream's age limit points at nothing the stream still holds (everything at or
    /// before it has expired), so a retention pass drops it, and a reader that comes back
    /// later starts where the stream now starts. Others stay: of a stream without an age
    /// limit, and younger ones. After a restart the log may give an expired one back; the
    /// next pass drops it again.
    #[test]
    fn a_position_expires_with_its_stream_s_age_limit_and_no_sooner(
        ops in prop::collection::vec(prop_oneof![
            4 => (0usize..2, 0usize..6).prop_map(|(g, s)| (g, s, 0)),
            // a pass, this many seconds from now (ages are 5 s and 10 s); a restart
            2 => prop_oneof![Just(0u64), Just(2), Just(7), Just(30)].prop_map(|t| (9, 0, t)),
            1 => Just((8, 0, 0)),
        ], 1..14),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let d = tempfile::tempdir().unwrap();
        rt.block_on(async {
            let mut node = Node::open(config(d.path())).await.unwrap();
            for stream in STREAMS {
                write(&node, stream, 1).await;
            }
            // the reference: each position's commit time, as the node recorded it
            let mut held = BTreeMap::new();
            let mut later = 0;
            for (g, s, t) in ops {
                match g {
                    9 => later = later.max(t), // (time does not go back)
                    8 => {
                        drop(node);
                        tokio::time::sleep(Duration::from_millis(300)).await; // the WAL thread releases its lock
                        node = Node::open(config(d.path())).await.unwrap();
                    }
                    _ => {
                        let group = format!("g{g}");
                        commit(&node, &group, STREAMS[s], 1).await;
                        let key = position_key(&group, STREAMS[s]);
                        let at_us = node.compact.lock()[POSITIONS][&key].0.0;
                        held.insert((g, s), at_us / 1000);
                        continue;
                    }
                }
                // (the clock the test runs on moves too: restarts take a while)
                let now = crate::store::now_ms() + later * 1000;
                node.expire_positions(now);
                let limit = |s: usize| match STREAMS[s] {
                    "named" => Some(10_000),
                    "s/1" | "s/2" => Some(5_000),
                    _ => None,
                };
                held.retain(|&(_, s), at| limit(s).is_none_or(|l| now - *at <= l));
                let got: BTreeSet<(usize, usize)> = (0..2)
                    .flat_map(|g| (0..6).map(move |s| (g, s)))
                    .filter(|&(g, s)| node.position(&format!("g{g}"), STREAMS[s]).is_some())
                    .collect();
                let want: BTreeSet<(usize, usize)> = held.keys().copied().collect();
                assert_eq!(got, want, "{later} s later");
            }
        });
    }
}

/// Why: a group reopens from several nodes' positions and keeps the newest by the order each
/// node keeps its record by (the client's `newest_position`, the Resume model's
/// `quorum_read`): a node answers a position with that order, the newest commit's, and a
/// group with none with neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_position_is_answered_with_the_order_its_node_keeps_it_by() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    write(&node, "named", 3).await;
    let ask = |group: &str| Control::Position {
        group: group.into(),
        stream: "named".into(),
    };
    let answer = async |group: &str| match node.control(ask(group), Ident::Client).await {
        Ok(ControlResp::Cursor { cursor, order, .. }) => (cursor, order),
        r => panic!("{r:?}"),
    };
    for at in [1, 2] {
        commit(&node, "g", "named", at).await;
        let kept = node.compact.lock()[POSITIONS][&position_key("g", "named")]
            .0
            .clone();
        let want = (Some(vec![("w".to_string(), 1, at)]), vec![kept]);
        assert_eq!(answer("g").await, want);
    }
    assert_eq!(answer("h").await, (None, vec![]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn as_many_series_at_ten_sessions_as_at_seventy_and_a_scrape_loads_no_idle_stream() {
    // Why: `/metrics` is read every few seconds. Its size must not grow with the sessions,
    // and counting a class's lag must not load its idle streams from disk, or a scrape
    // costs what the node holds: the class's lag is that of its streams in RAM, and its
    // positions are counted without their streams.
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    (c.dormant_after_ms, c.hot_streams_bytes) = (0, 0);
    // (an hour's age, not the class's 5 s: a retention pass expires the positions of an age
    // past it, and 70 streams' writes and commits took longer on a CI runner: 4 of 70 left)
    if let Some(s) = c.streams.get_mut("s/*") {
        s.retention_ms = Some(3_600_000);
    }
    let node = Node::open(c).await.unwrap();
    let mut lines = vec![];
    for round in [10usize, 60] {
        for i in 0..round {
            let stream = format!("s/{round}-{i}");
            write(&node, &stream, 4).await;
            commit(&node, &format!("g{i}"), &stream, 1).await;
            // and a stream no config covers: its ingest is counted under `*`
            write(&node, &format!("free/{round}-{i}"), 1).await;
        }
        lines.push(node.metrics().lines().count());
    }
    assert_eq!(lines[0], lines[1], "as many series at 10 streams as at 70");
    let class = r#"stream="s/*""#.to_string();
    let m = node.metrics();
    assert_eq!(series(&m, "icecore_class_positions")[&class], 70);
    assert_eq!(series(&m, "icecore_class_lag_events")[&class], 70 * 3);
    // sealed, absorbed and out of RAM
    for seq in 0..8 {
        let b = Batch::encode(&log("filler"), seq, &[(seq, &[0u8; 5_000][..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    node.apply_retention().await.unwrap();
    let in_ram = node.store.streams_in_ram();
    assert!(!in_ram.iter().any(|s| s.starts_with("s/")), "{in_ram:?}");
    let loads = node.store.hot_stats().loads;
    let m = node.metrics();
    assert_eq!(node.store.hot_stats().loads, loads, "no stream loaded");
    assert_eq!(series(&m, "icecore_class_positions")[&class], 70);
    assert_eq!(series(&m, "icecore_class_lag_events")[&class], 0);
    // one of them written to again: in RAM, and its readers' lag counted
    let b = Batch::encode(&log("s/10-3"), 4, &[(4, b"x")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    assert_eq!(
        series(&node.metrics(), "icecore_class_lag_events")[&class],
        4
    );
}

#[test]
fn a_path_gone_since_it_was_listed_holds_nothing_and_has_no_volume() {
    let gone = std::path::Path::new("/nonexistent/icecore");
    assert_eq!(du(gone), 0);
    assert_eq!(volume(gone), None);
}

/// Why (found by the Jepsen suite, jepsen/README.md): a filesystem with no statfs (LazyFS
/// 0.3.0, some FUSE ones) reports a volume of 0 blocks; taken as 0 bytes free it closed the
/// write gate for good. A volume of no size is not known (the gate's disk half then open).
#[test]
fn a_volume_of_no_size_is_not_known() {
    assert_eq!(volume_of(0, 0, 4096), None);
    assert_eq!(volume_of(0, 10, 4096), Some((0, 40960)));
    assert_eq!(volume_of(3, 10, 512), Some((1536, 5120)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retention_pass_is_timed() {
    // Why: the first time a node reaches its cap, copy-forward starts (about 4.5 h into a
    // staging run): how often passes run and how long they take shows it.
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let count = |n: &Node| value(&n.metrics(), "icecore_retention_seconds_count").unwrap();
    assert_eq!(count(&node), 0.0);
    node.apply_retention().await.unwrap();
    node.apply_retention().await.unwrap();
    assert_eq!(count(&node), 2.0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trims_and_deletes_are_counted() {
    // Why: retention by class and deletes act without anyone asking. An operator needs to
    // see them happen (or not): batches trimmed, by class or by the stream's own name,
    // and the deletes this node accepted.
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    for stream in ["named", "s/1", "s/2", "free"] {
        write(&node, stream, 3).await;
    }
    let later = crate::store::now_ms() + 7_000;
    for stream in ["named", "s/1", "s/2", "free"] {
        node.expire(stream, later);
    }
    node.delete_stream("free").await.unwrap();
    node.delete_stream("nothing").await.unwrap();
    let m = node.metrics();
    // (a delete is the node's own record: counted under its stream's own name)
    assert_eq!(
        series(&m, "icecore_appended_events_total")[r#"stream="__floors""#],
        1
    );
    let trimmed = series(&m, "icecore_retention_trimmed_batches_total");
    assert_eq!(trimmed, [(r#"stream="s/*""#.to_string(), 6)].into());
    assert!(
        m.lines().any(|l| l == "icecore_stream_deletes_total 1"),
        "{m}"
    );
}

/// The value of an unlabelled series.
fn value(m: &str, name: &str) -> Option<f64> {
    m.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
}

fn keyed(stream: &str, writer: usize, seq: u64, variant: u8, key: u8) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: format!("w{writer}"),
        epoch: 1,
    };
    let payload = vec![variant; 10 + variant as usize];
    Batch::encode_keyed(&log, seq, &[(seq, &[key], &payload)]).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_index_s_entries_are_counted_by_kind() {
    // Why: a node's memory crept at a capped log and nothing said which part of its index
    // grew. Each kind is what the store holds of it now: here two writer logs
    // on each of two streams, with sealed segments absorbed and a batch in RAM.
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    // (two writers, not two epochs of one: a writer's older epoch is closed once a newer
    // one is stored, the CursorBound model in crates/models/src/cursor.rs, Fence)
    for seq in 0..40 {
        for (stream, writer) in [("free", "w"), ("free", "v"), ("named", "w"), ("named", "v")] {
            let b = Batch::encode(
                &LogId {
                    writer: writer.into(),
                    ..log(stream)
                },
                seq,
                &[(seq, &[7; 500])],
            );
            assert!(node.append(1, b.unwrap()).await.is_success());
        }
    }
    node.apply_retention().await.unwrap();
    let x = node.store.index_stats();
    let sealed = node.wal.reader.sealed().len() as u64;
    assert!(sealed > 2, "{sealed} sealed segments");
    // every log and stream has batches in every sealed segment, and in RAM
    assert_eq!(
        (x.logs, x.log_segments, x.stream_segments),
        (4, 4 * sealed, 2 * sealed)
    );
    assert!(x.batches > 0 && x.batches < 160, "{x:?}");
    let want: BTreeMap<String, u64> = [
        ("writer_log", 4),
        ("log_segment", x.log_segments),
        ("stream_segment", x.stream_segments),
        ("batch", x.batches),
        ("pending", 0),
        ("dead", 0),
    ]
    .map(|(k, n)| (format!("kind=\"{k}\""), n))
    .into();
    assert_eq!(series(&node.metrics(), "icecore_index_entries"), want);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_the_node_cannot_take_is_timed_as_rejected_or_an_error() {
    // Why: a client told "unknown" retries elsewhere, one told "rejected" gives up; an
    // operator tells a sick node (errors) from bad requests (rejections).
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let b = keyed("free", 0, 0, 0, 0);
    assert_eq!(node.append(2, b.clone()).await.status, AckStatus::Rejected); // 2 of 1 node
    assert_eq!(
        node.append(1, Bytes::from_static(b"junk")).await.status,
        AckStatus::Rejected
    );
    node.wal.fatal.store(true, Ordering::Release);
    assert_eq!(node.append(1, b).await.status, AckStatus::Unknown);
    let n = series(&node.metrics(), "icecore_append_seconds_count");
    let want: BTreeMap<String, u64> = [("duplicate", 0), ("error", 1), ("ok", 0), ("rejected", 2)]
        .map(|(o, n)| (format!("outcome=\"{o}\""), n))
        .into();
    assert_eq!(n, want);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_group_commit_is_timed_with_its_bytes_with_write_caching_or_without() {
    // Why: a slow disk (contention with Redpanda on a shared local-path volume) shows as slow
    // group commits before it shows anywhere else; their bytes show whether group commit
    // groups at all. Each fsync is one observation, and its bytes are what it made durable.
    // Write caching is the Enterprise edition's; a Community node is timed without it.
    let delays: &[u64] = if cfg!(feature = "enterprise") {
        &[0, 20]
    } else {
        &[0]
    };
    for &delay in delays {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.flush_delay_ms = delay;
        let node = Node::open(c).await.unwrap();
        let m = node.metrics();
        let (syncs0, bytes0) = (
            value(&m, "icecore_fsyncs_total").unwrap(),
            value(&m, "icecore_log_bytes").unwrap(),
        );
        let seconds0 = value(&m, "icecore_fsync_seconds_count").unwrap();
        for seq in 0..5 {
            let b = Batch::encode(&log("free"), seq, &[(seq, &[7u8; 900][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        if delay > 0 {
            node.wal.sync().await.unwrap();
        }
        let m = node.metrics();
        let syncs = value(&m, "icecore_fsyncs_total").unwrap() - syncs0;
        assert!(syncs >= 1.0, "{m}");
        assert_eq!(
            value(&m, "icecore_fsync_seconds_count").unwrap() - seconds0,
            syncs,
            "{m}"
        );
        assert_eq!(
            value(&m, "icecore_fsync_batch_bytes_count").unwrap() - seconds0,
            syncs,
            "{m}"
        );
        if delay == 0 {
            assert_eq!(syncs, 5.0, "one group commit an append: {m}");
        }
        let grew = value(&m, "icecore_log_bytes").unwrap() - bytes0;
        assert!(grew > 5.0 * 900.0, "{m}");
        assert_eq!(
            value(&m, "icecore_fsync_batch_bytes_sum").unwrap(),
            grew,
            "{m}"
        );
        let bucket = |le: &str| {
            m.lines()
                .find_map(|l| {
                    l.strip_prefix(&format!("icecore_fsync_seconds_bucket{{le=\"{le}\"}} "))
                })
                .map(|v| v.parse::<f64>().unwrap())
        };
        assert_eq!(bucket("+Inf"), value(&m, "icecore_fsync_seconds_count"));
    }
}

/// What `du` says the directory holds, in bytes.
fn du_says(dir: &std::path::Path) -> u64 {
    let out = std::process::Command::new("du")
        .args(["-s", "--block-size=1"])
        .arg(dir)
        .output()
        .unwrap();
    String::from_utf8(out.stdout)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_data_directory_s_bytes_are_what_du_counts_and_its_volume_what_statvfs_says() {
    // Why: on local-path, the kubelet's volume stats are the whole node filesystem, shared
    // with Redpanda's volume: Icecore's own growth was a `du` in the pod. The gauge is that
    // `du`, and the volume's free and total bytes are statvfs's, beside the node's cap.
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.retention_bytes = Some(1 << 30);
    let node = Node::open(c).await.unwrap();
    write(&node, "free", 40).await;
    // (the preallocator may be making a spare: wait for a quiet directory)
    let t = crate::clock::now();
    loop {
        let a = value(&node.metrics(), "icecore_data_dir_bytes").unwrap() as u64;
        let want = du_says(d.path());
        let b = value(&node.metrics(), "icecore_data_dir_bytes").unwrap() as u64;
        if a == want && b == want {
            break;
        }
        assert!(
            crate::clock::elapsed(t) < Duration::from_secs(10),
            "{a} {b} != du {want}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let m = node.metrics();
    assert!(
        value(&m, "icecore_data_dir_bytes").unwrap() > 16.0 * 1024.0,
        "{m}"
    );
    let (free, cap) = (
        value(&m, "icecore_data_dir_free_bytes").unwrap(),
        value(&m, "icecore_data_dir_capacity_bytes").unwrap(),
    );
    let df = std::process::Command::new("df")
        .args(["--block-size=1", "--output=size,avail"])
        .arg(d.path())
        .output()
        .unwrap();
    let df = String::from_utf8(df.stdout).unwrap();
    let v: Vec<f64> = df
        .lines()
        .nth(1)
        .unwrap()
        .split_whitespace()
        .map(|x| x.parse().unwrap())
        .collect();
    assert_eq!(cap, v[0], "{df}");
    assert!(
        free > 0.0 && free <= cap && (free - v[1]).abs() < (256 << 20) as f64,
        "{free} {df}"
    );
    assert_eq!(
        value(&m, "icecore_retention_bytes_limit"),
        Some((1u64 << 30) as f64)
    );
}

/// Why: `process_cpu_seconds_total` is user plus system time. With both nonzero (the
/// syscalls make system time), any other combination of the two fields reads far off.
#[test]
fn process_cpu_is_user_plus_system_time() {
    let t = crate::clock::now();
    let mut x = 0u64;
    while crate::clock::elapsed(t) < Duration::from_millis(400) {
        x = x.wrapping_add(std::fs::metadata("/proc/self").map_or(1, |m| m.len()));
    }
    std::hint::black_box(x);
    // SAFETY: rusage is plain integers: all zeroes is a value of it
    #[allow(unsafe_code)]
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: getrusage writes the struct it is given, and nothing else
    #[allow(unsafe_code)]
    let got = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    assert_eq!(got, 0);
    let tv = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    let used = tv(u.ru_utime) + tv(u.ru_stime);
    let (cpu, ..) = process().unwrap();
    assert!(
        (cpu - used).abs() < 0.05,
        "{cpu} against getrusage's {used}"
    );
}

#[cfg(feature = "enterprise")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_is_counted_by_how_it_went() {
    // Why: a feed is a request that never ends, so it is counted when it starts; a token
    // refused a stream, and a body that is no subscription, are the failures an operator
    // looks for (a client misconfigured after a rotation).
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let sub = |ident: Ident, body: Vec<u8>| {
        let (node, (tx, rx)) = (node.clone(), mpsc::channel(8));
        let f = Frame::new(Kind::Subscribe, 7, Bytes::from(body));
        (tokio::spawn(node.push_loop(f, ident, tx)), rx)
    };
    let body = |stream: &str| {
        serde_json::to_vec(&Subscribe {
            stream: stream.into(),
            cursor: vec![],
        })
        .unwrap()
    };
    // refused: outside the token's prefixes; no subscription at all
    let (a, mut ra) = sub(Ident::Scoped(1), body("s/1"));
    let (b, mut rb) = sub(Ident::Client, b"not json".to_vec());
    for (task, rx) in [(a, &mut ra), (b, &mut rb)] {
        assert_eq!(rx.recv().await.unwrap().kind, Kind::Error);
        task.await.unwrap();
    }
    // accepted: confirmed by an empty push, and counted
    let (c, mut rc) = sub(Ident::Scoped(0), body("s/1"));
    assert_eq!(rc.recv().await.unwrap().kind, Kind::Push);
    let (d2, mut rd) = sub(Ident::Client, body("free"));
    assert_eq!(rd.recv().await.unwrap().kind, Kind::Push);
    let m = node.metrics();
    let n = |outcome: &str| {
        series(&m, "icecore_requests_total")[&format!("kind=\"subscribe\",outcome=\"{outcome}\"")]
    };
    assert_eq!((n("ok"), n("forbidden"), n("error")), (2, 1, 1), "{m}");
    c.abort();
    d2.abort();
}
