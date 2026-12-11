//! RAM per warm stream: one writer, a few events, the stream still in RAM (the hot budget and
//! `dormant_after_ms` keep it there, as in a benchmark of many streams written at once). Each
//! round of appends spans more than a segment, so every stream has batches in as many sealed
//! segments as it has events. Counted as the slope of the live heap between two stream counts,
//! so fixed costs and caches bounded by config cancel.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use icecore_cluster::node::{Node, NodeConfig};
use icecore_cluster::proto::{Batch, LogId};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};

struct Counting;
static LIVE: AtomicIsize = AtomicIsize::new(0);
/// The most `LIVE` has been since it was last set.
static PEAK: AtomicIsize = AtomicIsize::new(0);
/// One measurement at a time: the counters are the process's, so `cargo test`'s threads would
/// count each other's heap (nextest runs a process a test).
static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// SAFETY: each call is the system allocator's, with the caller's own arguments; only a
// counter is added
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let n = LIVE.fetch_add(l.size() as isize, Ordering::Relaxed) + l.size() as isize;
        PEAK.fetch_max(n, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        let d = new as isize - l.size() as isize;
        PEAK.fetch_max(LIVE.fetch_add(d, Ordering::Relaxed) + d, Ordering::Relaxed);
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static A: Counting = Counting;

fn env(k: &str, d: usize) -> usize {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn rss_kib() -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    let l = s.lines().find(|l| l.starts_with("VmRSS:")).unwrap();
    l.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// Streams `from..to`, `events` rounds of one append of one event each, 64 at a time.
async fn write(node: &Arc<Node>, from: usize, to: usize, events: u64, size: usize) {
    let mut tasks = tokio::task::JoinSet::new();
    for t in 0..64 {
        let node = node.clone();
        tasks.spawn(async move {
            let payload = vec![7u8; size];
            for seq in 0..events {
                for i in (from + t..to).step_by(64) {
                    let log = LogId {
                        stream: format!("bench/s{i:08}"),
                        writer: "w".into(),
                        epoch: 1,
                    };
                    let b = Batch::encode(&log, seq, &[(seq, &payload[..])]).unwrap();
                    assert!(node.append(1, b).await.is_success());
                }
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}

/// The heap once the log's background threads are done: a roll's index write (hygiene), and
/// the spare segment it starts, zero-filled from a 4 MiB buffer (`Spares::make`) that a fast
/// run read as the streams' own (1,388 B per stream on a CI runner, 1,126 B here).
async fn settled(dir: &std::path::Path, node: &Node) -> isize {
    node.local.wal.wait_index();
    let making = || {
        std::fs::read_dir(dir.join("log"))
            .into_iter()
            .flatten()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with("spare-tmp-"))
    };
    let (mut last, mut steady) = (LIVE.load(Ordering::Relaxed), 0);
    for _ in 0..1000 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let now = LIVE.load(Ordering::Relaxed);
        steady = if now == last && !making() {
            steady + 1
        } else {
            0
        };
        if steady == 4 {
            break;
        }
        last = now;
    }
    last
}

/// Heap bytes per stream between `n` and `5n` streams: once written, and after a retention
/// pass (their batches absorbed into the sealed segments' totals).
async fn per_stream(
    n: usize,
    events: u64,
    size: usize,
    segment: u64,
    caches: [usize; 2],
) -> (f64, f64) {
    let dir = tempfile::tempdir().unwrap();
    let cfg: NodeConfig = serde_json::from_value(serde_json::json!({
        "id": 0,
        "domain": "a",
        "data_dir": dir.path(),
        "token": "tok",
        "listen_tcp": null,
        "peers": [],
        "target_copies": 1,
        "segment_size": segment,
        "dedup_window_ms": null,
        "tail_cache_bytes": caches[0],
        "summary_cache_bytes": caches[1],
    }))
    .unwrap();
    let node = Node::open(cfg).await.unwrap();
    let mut at = vec![];
    for (from, to) in [(0, n), (n, 5 * n)] {
        let t = std::time::Instant::now();
        write(&node, from, to, events, size).await;
        let rate = ((to - from) as f64 * events as f64 / t.elapsed().as_secs_f64()) as u64;
        let warm = settled(dir.path(), &node).await;
        node.local.apply_retention().await.unwrap();
        let pass = LIVE.load(Ordering::Relaxed);
        eprintln!(
            "{to} streams: heap {} KiB warm, {} KiB after a pass, rss {} KiB, {rate} appends/s",
            warm >> 10,
            pass >> 10,
            rss_kib()
        );
        at.push((warm, pass));
    }
    let d = (4 * n) as f64;
    let per = (
        (at[1].0 - at[0].0) as f64 / d,
        (at[1].1 - at[0].1) as f64 / d,
    );
    eprintln!(
        "per stream: {:.0} B warm, {:.0} B after a pass",
        per.0, per.1
    );
    per
}

/// What a warm stream of one writer costs once its batches are absorbed, with batches in 16
/// sealed segments: 4,589 B on main, where its totals per segment were a `BTreeMap` (a leaf
/// of eleven for its first); 3,220 B in a sorted vector; 2,685 B once absorb drops the maps
/// it empties (an emptied `BTreeMap` keeps its nodes).
const BUDGET: f64 = 2_950.0;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ram_per_warm_stream_in_many_segments() {
    let _one = ONE.lock().await;
    // a round of 2,000 streams × 1 KiB is two segments of 1 MiB; no tail cache, and a summary
    // cache full at both counts
    let (_, pass) = per_stream(2_000, 16, 1 << 10, 1 << 20, [0, 1 << 16]).await;
    assert!(
        pass <= BUDGET,
        "{pass:.0} B of heap per warm stream, over the {BUDGET} B budget"
    );
}

/// What a warm stream of one writer and one batch costs before a pass absorbs it: a session
/// just written. Its batch is in RAM, in its writer log's batches and its stream's order:
/// 1,476 B on main, where each was a `BTreeMap` (a leaf of eleven for its one entry); 842 to
/// 1,109 B in a vector as large as its entries (`SmallMap`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ram_per_warm_stream_of_one_batch() {
    let _one = ONE.lock().await;
    let (warm, _) = per_stream(4_000, 1, 1 << 10, 1 << 20, [0, 1 << 16]).await;
    assert!(
        warm <= 1_300.0,
        "{warm:.0} B of heap per warm stream of one batch, over the 1,300 B budget"
    );
}

/// The many-streams benchmark's shape: `WARM_N` to 5 × `WARM_N` streams of `WARM_EVENTS`
/// appends of ~2.6 KB, segments of 64 MiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: WARM_N, WARM_EVENTS"]
async fn ram_per_warm_stream() {
    let _one = ONE.lock().await;
    let (n, events) = (env("WARM_N", 10_000), env("WARM_EVENTS", 16) as u64);
    per_stream(n, events, 2600, 64 << 20, [64 << 20, 64 << 20]).await;
}

/// Why: a checkpoint takes the summary of every changed stream (`Store::begin_checkpoint`).
/// Taking them all before encoding any held every stream's summary at once, besides the
/// encodings: at 50k streams the nodes' steady anonymous memory rose from ~430 to ~510 MiB
/// (a broker benchmark at 8723caa, 369 → 446 MiB). Each is encoded as it is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_holds_one_stream_s_summary_at_a_time() {
    let _one = ONE.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let cfg: NodeConfig = serde_json::from_value(serde_json::json!({
        "id": 0,
        "domain": "a",
        "data_dir": dir.path(),
        "token": "tok",
        "listen_tcp": null,
        "peers": [],
        "target_copies": 1,
        "dedup_window_ms": null,
    }))
    .unwrap();
    let node = Node::open(cfg).await.unwrap();
    let n = 4_000;
    write(&node, 0, n, 4, 64).await;
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    node.local.checkpoint().await.unwrap();
    let per = (PEAK.load(Ordering::Relaxed) - before) as f64 / n as f64;
    eprintln!("a checkpoint's peak: {per:.0} B of heap per changed stream");
    assert!(
        per <= 400.0,
        "{per:.0} B of heap per changed stream at a checkpoint's peak"
    );
}
