//! A restart within the memory the node ran in: a node of many streams of one batch
//! each, written as a client writes them (the budget holds between passes), killed, then
//! reopened. The reopen's peak heap, above what the node held when stopped, against a ceiling
//! per stream (the writes' peak, above the empty node's, beside it).
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use icecore_cluster::node::{Node, NodeConfig};
use icecore_cluster::proto::{Batch, LogId};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering::Relaxed};

struct Counting;
static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

fn grew(by: isize) {
    let now = LIVE.fetch_add(by, Relaxed) + by;
    PEAK.fetch_max(now, Relaxed);
}

// SAFETY: each call is the system allocator's, with the caller's own arguments; only counters
// are added
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        grew(l.size() as isize);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size() as isize, Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        grew(new as isize - l.size() as isize);
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static A: Counting = Counting;

/// The peak since the last call, above the heap at that call.
fn peak_since(base: &mut isize) -> isize {
    let p = PEAK.load(Relaxed) - *base;
    *base = LIVE.load(Relaxed);
    PEAK.store(*base, Relaxed);
    p
}

/// Streams `0..n`, one batch of 100 bytes each, 256 in flight.
async fn write(node: &Arc<Node>, n: usize) {
    let mut tasks = tokio::task::JoinSet::new();
    for t in 0..256 {
        let node = node.clone();
        tasks.spawn(async move {
            for i in (t..n).step_by(256) {
                let log = LogId {
                    stream: format!("m/{i:08}"),
                    writer: "w".into(),
                    epoch: 1,
                };
                let b = Batch::encode(&log, 0, &[(0, &[7u8; 100][..])]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}

/// At 100,000 streams: the writes 22 MiB, the restart 139 MiB before an earlier change (every stream of the
/// dedup window woken and kept, each with an index: ~1,430 B a stream), 14 MiB since. In CI
/// (a coverage build beside other tests) the restart took 16 to 22 MiB and the writes 12 to 17,
/// so the restart is held to a ceiling per stream, not to the writes' peak: `PER_STREAM`, ~2.8×
/// CI's worst and ~2.2× under the bug's cost.
const PER_STREAM: isize = 640;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_peaks_near_what_the_writes_did() {
    let n: usize = std::env::var("ICECORE_RESTART_STREAMS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let dir = tempfile::tempdir().unwrap();
    // the memory scenario's config (memory.feature), at a smaller budget for a smaller n
    let cfg: NodeConfig = serde_json::from_value(serde_json::json!({
        "id": 0,
        "domain": "a",
        "data_dir": dir.path(),
        "token": "tok",
        "listen_tcp": null,
        "peers": [],
        "target_copies": 1,
        "segment_size": 1 << 20,
        "hot_streams_bytes": 4 << 20,
        "summary_cache_bytes": 4 << 20,
        "tail_cache_bytes": 1 << 20,
    }))
    .unwrap();
    let mut base = 0;
    let node = Node::open(cfg.clone()).await.unwrap();
    peak_since(&mut base);
    // the node's timer between passes (`LocalNode::listen`), which a node without listeners
    // does not start
    let timer = tokio::spawn({
        let node = node.clone();
        async move {
            loop {
                node.local.relieve().await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    });
    write(&node, n).await;
    timer.abort();
    let _ = timer.await;
    node.local.relieve().await.unwrap();
    let writes = peak_since(&mut base);
    drop(node); // killed: no pass, no checkpoint of its own
    peak_since(&mut base);
    let node = Node::open(cfg).await.unwrap();
    let restart = peak_since(&mut base);
    eprintln!(
        "{n} streams: the writes peaked {} KiB over the empty node, the restart {} KiB over the stopped one",
        writes >> 10,
        restart >> 10
    );
    // still served
    let last = format!("m/{:08}", n - 1);
    let c = node.local.store.cursor_at(&last, 0);
    assert_eq!(
        node.local
            .store
            .read_cursor(&last, &c, 1 << 20)
            .unwrap()
            .0
            .len(),
        1
    );
    let ceiling = PER_STREAM * n as isize;
    assert!(
        restart <= ceiling,
        "the restart peaked at {} KiB, over {} KiB ({PER_STREAM} B a stream; the writes {} KiB)",
        restart >> 10,
        ceiling >> 10,
        writes >> 10
    );
}
