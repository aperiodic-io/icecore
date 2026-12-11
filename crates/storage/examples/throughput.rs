//! Wall-clock throughput of the segment log under the group-commit workload icecore runs:
//! P producer threads each append one record and wait until it is durable; one writer thread
//! drains every queued record into one `Log::append`. Prints one JSON line.
//!
//! cargo run --release -p icecore-storage --example throughput -- <dir> [producers] [size] [secs]
//!
//! `<dir> rolls [secs]`: instead, write caching across segment rolls (`rolls`).

// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]
use icecore_storage::record::Meta;
use icecore_storage::{Config, Log};
use std::sync::mpsc;
use std::time::{Duration, Instant};

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let dir = std::path::PathBuf::from(
        a.get(1)
            .expect("usage: throughput <dir> [producers] [size] [secs]"),
    );
    if a.get(2).is_some_and(|m| m == "rolls") {
        return rolls(&dir, a.get(3).map_or(8, |x| x.parse().unwrap()));
    }
    let producers: usize = a.get(2).map_or(4, |x| x.parse().unwrap());
    let size: usize = a.get(3).map_or(27_000, |x| x.parse().unwrap());
    let secs: u64 = a.get(4).map_or(5, |x| x.parse().unwrap());
    let mut cfg = Config::new(&dir);
    cfg.segment_size = 256 << 20;
    let mut log = Log::open(cfg).unwrap();
    let (tx, rx) = mpsc::channel::<(Vec<u8>, mpsc::SyncSender<()>)>();
    let writer = std::thread::spawn(move || {
        let mut groups = 0u64;
        while let Ok(first) = rx.recv() {
            let mut batch = vec![first];
            while let Ok(x) = rx.try_recv() {
                batch.push(x);
            }
            let items: Vec<(Meta, &[u8])> = batch
                .iter()
                .map(|(p, _)| {
                    (
                        Meta {
                            key: b"bench".to_vec(),
                            first_seq: 0,
                            count: 1,
                            tag: 0,
                            time_ms: 0,
                            accept_ms: 0,
                        },
                        &p[..],
                    )
                })
                .collect();
            log.append(&items).unwrap();
            groups += 1;
            for (_, done) in batch {
                let _ = done.send(());
            }
        }
        groups
    });
    let deadline = Instant::now() + Duration::from_secs(secs);
    let start = Instant::now();
    let handles: Vec<_> = (0..producers)
        .map(|_| {
            let tx = tx.clone();
            std::thread::spawn(move || {
                let (dtx, drx) = mpsc::sync_channel(1);
                let mut lat = vec![];
                while Instant::now() < deadline {
                    let t = Instant::now();
                    tx.send((vec![7u8; size], dtx.clone())).unwrap();
                    drx.recv().unwrap();
                    lat.push(t.elapsed().as_micros() as u64);
                }
                lat
            })
        })
        .collect();
    drop(tx);
    let mut lat: Vec<u64> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    let groups = writer.join().unwrap();
    let elapsed = start.elapsed().as_secs_f64();
    lat.sort_unstable();
    let n = lat.len();
    println!(
        "{{\"appends_per_s\":{:.1},\"mb_per_s\":{:.2},\"p50_us\":{},\"p99_us\":{},\"avg_group\":{:.2}}}",
        n as f64 / elapsed,
        (n * size) as f64 / elapsed / 1e6,
        lat[n / 2],
        lat[n * 99 / 100],
        n as f64 / groups as f64
    );
}

/// Write caching (`flush_delay_ms` 100) across segment rolls: one thread appends groups of 64
/// records of 100 bytes at 32 MB/s into 64 MiB segments (a roll every 2 s, each sealing ~38 MB
/// of index: 104 bytes a record) and runs each deferred fsync when it is due, as the node's WAL
/// thread does. Prints the slowest deferred fsync: one the seal's index write held (the
/// index written whole, then fsynced, held one 176-195 ms on a 125 MB/s disk; 31-35 ms paced).
fn rolls(dir: &std::path::Path, secs: u64) {
    let mut cfg = Config::new(dir);
    (cfg.segment_size, cfg.flush_delay_ms, cfg.fallocate_spares) = (64 << 20, 100, true);
    let mut log = Log::open(cfg).unwrap();
    let meta = |i: u64| Meta {
        key: format!("k{}", i % 16).into_bytes(),
        first_seq: i,
        count: 1,
        tag: 0,
        time_ms: 0,
        accept_ms: 0,
    };
    let payload = [7u8; 100];
    let (rate, start) = (32e6, Instant::now());
    let (mut i, mut bytes, mut syncs, mut appends) = (0u64, 0f64, vec![], vec![]);
    while start.elapsed() < Duration::from_secs(secs) {
        let group: Vec<(Meta, &[u8])> = (0..64).map(|k| (meta(i + k), &payload[..])).collect();
        let t = Instant::now();
        log.append(&group).unwrap();
        appends.push(t.elapsed().as_micros() as u64);
        (i, bytes) = (i + 64, bytes + 64.0 * 100.0);
        if log.flush_due().is_some_and(|t| t <= Instant::now()) {
            let t = Instant::now();
            log.flush().unwrap();
            syncs.push(t.elapsed().as_micros() as u64);
        }
        if let Some(w) = Duration::from_secs_f64(bytes / rate).checked_sub(start.elapsed()) {
            std::thread::sleep(w);
        }
    }
    let segments = log.stats().segments;
    drop(log);
    // (0 s: a probe of whether this build has the mode, `bench/perf-gate/gate.py`)
    syncs.push(0);
    appends.push(0);
    syncs.sort_unstable();
    appends.sort_unstable();
    println!(
        "{{\"flush_ms_max\":{:.1},\"flush_ms_p50\":{:.1},\"append_ms_max\":{:.1},\"flushes\":{},\"segments\":{}}}",
        syncs[syncs.len() - 1] as f64 / 1e3,
        syncs[syncs.len() / 2] as f64 / 1e3,
        appends[appends.len() - 1] as f64 / 1e3,
        syncs.len(),
        segments
    );
    eprintln!(
        "slowest flushes ms: {:?}",
        &syncs[syncs.len().saturating_sub(8)..]
    );
}
