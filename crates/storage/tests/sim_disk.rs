//! The segment log on the simulated disk (the `sim` feature, turmoil's `unstable-fs`), crashed
//! or killed at random and opened again, over many seeds: what an append acknowledged is still there, in
//! its order, and past it at most a prefix of the one group whose sync failed (written, not
//! synced: lost or torn at the crash, at 512-byte blocks); what an open served survives the
//! next crash. The deterministic simulation's disk
//! (spec/README.md, "Deterministic simulation") on the log alone, where a failure is small.
//!
//! `cargo test -p icecore-storage --features sim --test sim_disk` (`ICECORE_SIM_SEEDS=<n>`, 64 by
//! default; `ICECORE_SIM_SEED=<s>` replays seed `s` alone).
mod model_crash {
    use icecore_storage::record::Meta;
    use icecore_storage::{Config, Log};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// What the host was told, and what it wrote unacknowledged: the payloads, in LSN order.
    #[derive(Default)]
    struct Told {
        acked: Vec<Vec<u8>>,
        /// The group whose sync failed (its records), if the last start had one.
        unsure: Vec<Vec<u8>>,
        /// A violation the host found at an open.
        failed: Option<String>,
        opens: u32,
        /// Opens that kept part of a group whose sync failed (it tore between its records),
        /// and opens that kept none of one.
        torn: u32,
        lost: u32,
    }

    /// One start of the host: opens the log, checks it against `told`, then appends groups
    /// until the sync the seed fails, or a number of them the seed says.
    fn start(told: &Mutex<Told>, rng: &mut StdRng, dir: &Path) -> Result<(), String> {
        let mut cfg = Config::new(dir);
        cfg.segment_size = 64 << 10;
        cfg.tail_cache_bytes = 0;
        if rng.random_bool(0.7) {
            cfg.failpoints.fail_data_sync_after = Some(rng.random_range(1..40));
        }
        let mut log = Log::open(cfg).map_err(|e| format!("open: {e}"))?;
        let mut t = told.lock().unwrap();
        t.opens += 1;
        let (first, next) = (log.first_lsn(), log.next_lsn());
        let mut have = vec![];
        for lsn in first..next {
            let r = log
                .reader()
                .read(lsn)
                .map_err(|e| format!("read {lsn}: {e}"))?;
            have.push(
                r.ok_or(format!("{lsn} below the end is missing"))?
                    .payload
                    .to_vec(),
            );
        }
        let n = t.acked.len();
        if have.len() < n || have[..n] != t.acked[..] {
            return Err(format!(
                "acknowledged {n} records, the open has {}",
                have.len()
            ));
        }
        // past them only a prefix of the group that was not acknowledged: each record is its
        // own (a batch, to the node), and recovery keeps a torn tail's valid prefix
        let extra = &have[n..];
        if !t.unsure.starts_with(extra) {
            return Err(format!(
                "{} records past the acknowledged ones",
                extra.len()
            ));
        }
        t.torn += u32::from(!extra.is_empty() && extra.len() < t.unsure.len());
        t.lost += u32::from(extra.is_empty() && !t.unsure.is_empty());
        // (what an open serves must survive the next crash as an acknowledged record would)
        t.acked = have;
        t.unsure.clear();
        drop(t);
        // (none at times: a host killed again before it syncs anything, as a node under write
        // caching is before its deferred flush)
        for _ in 0..rng.random_range(0..30) {
            let k = rng.random_range(1..4);
            let group: Vec<Vec<u8>> = (0..k)
                .map(|_| vec![rng.random::<u8>(); rng.random_range(1..3_000)])
                .collect();
            let metas: Vec<(Meta, &[u8])> = (group.iter())
                .map(|p| (Meta::default(), p.as_slice()))
                .collect();
            let mut t = told.lock().unwrap();
            match log.append(&metas) {
                Ok(_) => t.acked.extend(group),
                Err(_) => {
                    t.unsure = group;
                    return Ok(()); // (fenced: the host exits, and the driver crashes it)
                }
            }
        }
        Ok(())
    }

    fn run(seed: u64) -> Result<(u32, u32, u32), String> {
        let mut b = turmoil::Builder::new();
        b.rng_seed(seed)
            .simulation_duration(Duration::from_secs(3_600));
        b.fs().block_size(512);
        let mut sim = b.build();
        let told: Arc<Mutex<Told>> = Arc::default();
        let rng = Arc::new(Mutex::new(StdRng::seed_from_u64(seed)));
        // (the log's files are on the host's simulated disk, its `LOCK` on the kernel's: a
        // directory the test may create)
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("log");
        let (t, r) = (told.clone(), rng.clone());
        sim.host("h", move || {
            let (t, r, dir) = (t.clone(), r.clone(), dir.clone());
            async move {
                if let Err(e) = start(&t, &mut r.lock().unwrap(), &dir) {
                    t.lock().unwrap().failed = Some(e);
                }
                Ok(())
            }
        });
        let mut faults = StdRng::seed_from_u64(seed ^ 0x0063_7261_7368);
        for _ in 0..20 {
            for _ in 0..faults.random_range(1..5) {
                sim.step().map_err(|e| e.to_string())?;
            }
            // a power loss (the unsynced writes lost or torn), or a kill of the process alone
            // (they stay in the page cache, where the next open reads them, and a later power
            // loss can still drop them: the Jepsen run of 2026-12-11, `MC_kill_noopensync`)
            if faults.random_bool(0.5) {
                sim.crash("h");
            }
            sim.bounce("h");
            sim.step().map_err(|e| e.to_string())?;
            if let Some(e) = told.lock().unwrap().failed.take() {
                return Err(e);
            }
        }
        let t = told.lock().unwrap();
        Ok((t.opens, t.torn, t.lost))
    }

    /// Why: an acknowledged append must survive any crash; recovery must keep nothing the log
    /// did not acknowledge but whole records of the group it was syncing, whatever of it the
    /// crash tore, and what it serves must not be lost at the next crash.
    #[test]
    fn what_the_log_acknowledged_survives_its_crashes_and_nothing_torn_is_read() {
        let n = std::env::var("ICECORE_SIM_SEEDS").map_or(64, |n| n.parse().expect("a number"));
        let seeds = match std::env::var("ICECORE_SIM_SEED") {
            Ok(s) => s
                .parse()
                .map(|s| s..s + 1)
                .expect("ICECORE_SIM_SEED is a number"),
            Err(_) => 0..n,
        };
        let (mut torn, mut lost) = (0, 0);
        for seed in seeds.clone() {
            match run(seed) {
                Ok((opens, t, l)) => {
                    assert!(opens > 1, "seed {seed}: no restart");
                    (torn, lost) = (torn + t, lost + l);
                }
                Err(e) => panic!("seed {seed} (replay: ICECORE_SIM_SEED={seed}): {e}"),
            }
        }
        // (the faults reached what they are for, over a sweep)
        let sweep = seeds.end - seeds.start >= 64;
        assert!(
            !sweep || (torn > 0 && lost > 0),
            "{seeds:?}: {torn} torn groups, {lost} lost"
        );
    }
}
