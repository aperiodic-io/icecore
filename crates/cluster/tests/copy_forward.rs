//! A measurement, not a test (an earlier change): what an append waits while a retention pass copies
//! forward at a capped log. Paced writers (a batch each at its scheduled time, so a stall shows
//! as every batch scheduled during it being late) on streams the cap drops (`fast/*`) and on
//! streams that retain their own (`slow/*`, copied forward by every pass); a pass at a time
//! under that load. Prints a line per pass and one of medians; `results/copy-forward.md` has
//! the numbers.
//!
//!   cargo test --release -p icecore-cluster --test copy_forward -- --ignored --nocapture
//!
//! `SEG_MB` (64), `CAP_SEGS` (6), `SLOW_PCT` (25), `RATE` (batches/s, 4000), `FLUSH_MS` (0: an
//! fsync per group; else write caching), `PASSES` (5, after a first that is not counted), `DIR` (the system's temporary directory).
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use icecore_cluster::node::{Node, StreamConfig};
use icecore_cluster::proto::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

const WRITERS: u64 = 32;
const PAYLOAD: usize = 1300;

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().expect(name))
}

fn batch(writer: u64, slow_pct: u64, seq: u64) -> bytes::Bytes {
    let kind = if writer * 100 < slow_pct * WRITERS {
        "slow"
    } else {
        "fast"
    };
    let log = LogId {
        stream: format!("{kind}/{writer}"),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::encode(&log, seq, &[(seq, &[seq as u8; PAYLOAD][..])]).unwrap()
}

fn counter(node: &Node, name: &str) -> u64 {
    let m = node.local.metrics();
    let line = m.lines().find(|l| l.starts_with(&format!("{name} ")));
    line.and_then(|l| l.rsplit(' ').next()?.parse().ok())
        .unwrap_or_else(|| panic!("no {name}"))
}

/// (p50, p99, max) in ms.
fn quantiles(mut v: Vec<f64>) -> [f64; 3] {
    v.sort_by(f64::total_cmp);
    let at = |q: f64| v.get(((v.len() as f64 * q) as usize).min(v.len().saturating_sub(1)));
    [at(0.5), at(0.99), at(1.0)].map(|x| x.copied().unwrap_or(f64::NAN))
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement (an earlier change): run it by name, in release"]
async fn append_latency_through_a_retention_pass() {
    let seg = env("SEG_MB", 64) << 20;
    let slow_pct = env("SLOW_PCT", 25);
    let rate = env("RATE", 4000);
    let passes = env("PASSES", 5);
    let dir = std::env::var("DIR").map_or_else(|_| std::env::temp_dir(), Into::into);
    let d = tempfile::tempdir_in(dir).unwrap();
    let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = seg;
    c.retention_bytes = Some(env("CAP_SEGS", 6) * seg);
    c.retention_interval_ms = 3_600_000; // the passes are this test's
    c.flush_delay_ms = env("FLUSH_MS", 0);
    // every pass copies all a dropped segment holds of them: they retain more than the log has
    let retention_bytes = Some(2 * seg);
    c.streams.insert(
        "slow/*".into(),
        StreamConfig {
            retention_bytes,
            ..Default::default()
        },
    );
    let node = Node::open(c.clone()).await.unwrap();
    let next: Arc<Vec<AtomicU64>> = Arc::new((0..WRITERS).map(|_| AtomicU64::new(0)).collect());
    let segments = |node: &Node| counter(node, "icecore_segments");

    // unpaced, a round of a batch per writer at a time, until the log has `to` segments;
    // returns the slowest round in ms (the one whose batches waited for a segment's roll)
    let fill = |to: u64| {
        let (node, next) = (node.clone(), next.clone());
        async move {
            let mut slowest = Duration::ZERO;
            while segments(&node) < to {
                let at = Instant::now();
                let acks = (0..WRITERS).map(|w| {
                    let seq = next[w as usize].fetch_add(1, Relaxed);
                    node.append(1, batch(w, slow_pct, seq))
                });
                for a in futures::future::join_all(acks).await {
                    assert!(a.is_success(), "{a:?}");
                }
                slowest = slowest.max(at.elapsed());
            }
            slowest.as_secs_f64() * 1e3
        }
    };
    fill(env("CAP_SEGS", 6) + 2).await;
    let mut rolls = vec![];

    let mut rows = vec![];
    for pass in 0..=passes {
        // paced load: (scheduled at, acked after), by the clock `t0`
        let t0 = Instant::now();
        let stop = Arc::new(AtomicBool::new(false));
        let load: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (node, next, stop) = (node.clone(), next.clone(), stop.clone());
                tokio::spawn(async move {
                    let every = Duration::from_secs_f64(WRITERS as f64 / rate as f64);
                    let mut out = vec![];
                    let mut acks = futures::stream::FuturesUnordered::new();
                    let mut tick =
                        tokio::time::interval_at((t0 + every / 32 * w as u32).into(), every);
                    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
                    loop {
                        tokio::select! {
                            at = tick.tick(), if !stop.load(Relaxed) => {
                                let seq = next[w as usize].fetch_add(1, Relaxed);
                                let node = node.clone();
                                acks.push(async move {
                                    let a = node.append(1, batch(w, slow_pct, seq)).await;
                                    assert!(a.is_success(), "{a:?}");
                                    (at.into_std(), Instant::now())
                                });
                            }
                            Some((at, acked)) = futures::StreamExt::next(&mut acks) => {
                                out.push((at.duration_since(t0), acked.duration_since(at)));
                            }
                            else => return out,
                        }
                    }
                })
            })
            .collect();
        // what an append asks first: the store's lock. The longest wait for it, of a thread
        // that asks every 200 µs (with no pass: what the machine's load makes of that).
        let probe = || {
            let (node, stop) = (node.clone(), Arc::new(AtomicBool::new(false)));
            let s = stop.clone();
            let t = std::thread::spawn(move || {
                let mut most = Duration::ZERO;
                while !s.load(Relaxed) {
                    let at = Instant::now();
                    node.local.store.absorbed_end();
                    most = most.max(at.elapsed());
                    std::thread::sleep(Duration::from_micros(200));
                }
                most
            });
            move || {
                stop.store(true, Relaxed);
                t.join().unwrap()
            }
        };
        let idle = probe();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let unlocked = idle();
        let copied = counter(&node, "icecore_retention_copied_bytes_total");
        let busy = probe();
        let from = t0.elapsed();
        node.local.apply_retention().await.unwrap();
        let to = t0.elapsed();
        let locked = busy();
        tokio::time::sleep(Duration::from_secs(1)).await;
        stop.store(true, Relaxed);
        let mut acks = vec![];
        for l in load {
            acks.extend(l.await.unwrap());
        }
        let copied = counter(&node, "icecore_retention_copied_bytes_total") - copied;
        let ms = |d: &Duration| d.as_secs_f64() * 1e3;
        // in the pass: acknowledged after it began, scheduled before it ended
        let of = |during: bool| {
            let v = (acks.iter()).filter(|(at, took)| (*at + *took > from && *at < to) == during);
            quantiles(v.map(|(_, took)| ms(took)).collect())
        };
        let (idle, busy) = (of(false), of(true));
        let row = [
            copied as f64 / (1 << 20) as f64,
            ms(&(to - from)),
            ms(&unlocked),
            ms(&locked),
            idle[0],
            idle[1],
            idle[2],
            busy[0],
            busy[1],
            busy[2],
        ];
        println!("pass {pass}: {}", line(&row));
        // (the first pass drops what the fill left over the cap: not the steady state)
        if pass > 0 {
            rows.push(row);
        }
        rolls.push(fill(segments(&node) + 1).await);
    }
    println!(
        "a roll (no pass): the batches of the round it was in waited {:.0} ms (median of {}: {rolls:.0?})",
        median(rolls.clone()),
        rolls.len()
    );
    let medians: Vec<f64> = (0..10)
        .map(|i| median(rows.iter().map(|r| r[i]).collect()))
        .collect();
    println!(
        "median of {} passes (seg {} MiB, slow {slow_pct}%, {rate} batches/s, flush_delay_ms {}): {}",
        rows.len(),
        seg >> 20,
        c.flush_delay_ms,
        line(&medians)
    );
}

fn line(r: &[f64]) -> String {
    format!(
        "copied {:.1} MiB in {:.0} ms; longest wait for the store's lock idle {:.1} ms in pass \
         {:.1} ms; ack ms p50/p99/max idle {:.1}/{:.1}/{:.1} in pass {:.1}/{:.1}/{:.1}",
        r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7], r[8], r[9]
    )
}
