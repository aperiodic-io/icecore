//! Behaviour of the segment log through its public API, including crash and
//! damage scenarios produced by editing the files between runs.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use icecore_storage::record::{self, Meta};
use icecore_storage::{Config, Error, Log};
use std::path::{Path, PathBuf};

const KB: u64 = 1024;

fn cfg(dir: &Path, segment_size: u64) -> Config {
    let mut c = Config::new(dir);
    c.segment_size = segment_size;
    c.spares = 1;
    c
}

fn meta(i: u64) -> Meta {
    Meta {
        key: format!("log-{}", i % 3).into_bytes(),
        first_seq: i,
        count: 1,
        tag: i,
        time_ms: 1_000 + i,
        accept_ms: 1_000 + i,
    }
}

fn payload(i: u64, n: usize) -> Vec<u8> {
    (0..n).map(|j| (i as usize * 31 + j) as u8).collect()
}

/// Appends `groups` groups of `per` records of `size` bytes; returns the number of records.
fn fill(log: &mut Log, start: u64, groups: u64, per: u64, size: usize) -> u64 {
    let mut i = start;
    for _ in 0..groups {
        let items: Vec<(Meta, Vec<u8>)> = (0..per)
            .map(|k| (meta(i + k), payload(i + k, size)))
            .collect();
        let refs: Vec<(Meta, &[u8])> = items.iter().map(|(m, p)| (m.clone(), &p[..])).collect();
        let first = log.append(&refs).unwrap();
        assert_eq!(first, i, "lsns are contiguous");
        i += per;
    }
    i - start
}

fn check_all(log: &Log, from: u64, to: u64, size: usize) {
    let r = log.reader();
    for i in from..to {
        let rec = r
            .read(i)
            .unwrap()
            .unwrap_or_else(|| panic!("lsn {i} missing"));
        assert_eq!(rec.lsn, i);
        assert_eq!(rec.meta, meta(i));
        assert_eq!(
            &rec.payload[..],
            &payload(i, size)[..],
            "payload of lsn {i}"
        );
    }
}

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            let n = p.file_name().unwrap().to_string_lossy();
            n.starts_with("seg-") && n.ends_with(".log")
        })
        .collect();
    v.sort();
    v
}

fn patch(path: &Path, offset: u64, bytes: &[u8]) {
    use std::os::unix::fs::FileExt;
    let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.write_all_at(bytes, offset).unwrap();
    f.sync_all().unwrap();
}

#[test]
fn appends_survive_reopen() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
        assert_eq!(log.next_lsn(), 0);
        assert_eq!(fill(&mut log, 0, 10, 3, 500), 30);
        check_all(&log, 0, 30, 500);
        // no clean shutdown: dropping is like a crash after the last ack
    }
    let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert_eq!(log.next_lsn(), 30);
    check_all(&log, 0, 30, 500);
    fill(&mut log, 30, 2, 2, 500);
    check_all(&log, 0, 34, 500);
    assert!(log.reader().read(34).unwrap().is_none());
}

#[test]
fn rolls_segments_and_restart_scans_only_the_active_one() {
    let d = tempfile::tempdir().unwrap();
    let seg = 64 * KB;
    {
        let mut log = Log::open(cfg(d.path(), seg)).unwrap();
        fill(&mut log, 0, 100, 4, 1000); // ~400 KB across ~7 segments
        assert!(log.stats().segments >= 6, "{:?}", log.stats());
    }
    assert!(segment_files(d.path()).len() >= 6);
    let log = Log::open(cfg(d.path(), seg)).unwrap();
    assert_eq!(log.next_lsn(), 400);
    assert!(
        log.stats().recovery_scanned_bytes <= seg,
        "{:?}",
        log.stats()
    );
    check_all(&log, 0, 400, 1000);
}

#[test]
fn entries_report_each_payload_length_without_reading_it() {
    // lengths that are not multiples of the 8-byte padding, from sealed and active segments,
    // before and after a restart (index files and the recovery scan)
    let d = tempfile::tempdir().unwrap();
    let lens: Vec<usize> = (0..120).map(|i| 1 + i * 13 % 997).collect();
    let mut log = Log::open(cfg(d.path(), 16 * KB)).unwrap();
    for (i, &n) in lens.iter().enumerate() {
        log.append(&[(meta(i as u64), &payload(i as u64, n)[..])])
            .unwrap();
    }
    for pass in 0..2 {
        let got: Vec<usize> = log
            .reader()
            .entries(0, 1000)
            .unwrap()
            .iter()
            .map(|e| e.payload_len as usize)
            .collect();
        assert_eq!(got, lens, "pass {pass}");
        assert!(log.stats().segments > 2);
        drop(log);
        log = Log::open(cfg(d.path(), 16 * KB)).unwrap();
    }
}

#[test]
fn torn_final_group_is_dropped_even_if_later_pages_reached_disk() {
    let d = tempfile::tempdir().unwrap();
    let last_group_offset;
    {
        let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
        fill(&mut log, 0, 5, 3, 700);
        let e = log.reader().entries(12, 3).unwrap();
        last_group_offset = e[0].offset;
        assert_eq!(e.len(), 3);
    }
    // the first record of the last group never made it; the other two did
    let active = segment_files(d.path()).pop().unwrap();
    patch(&active, last_group_offset + 8, &[0xFF; 4]);
    let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert_eq!(
        log.next_lsn(),
        12,
        "the whole unacknowledged group is dropped"
    );
    check_all(&log, 0, 12, 700);
    // A shorter write in its place must not let the old group's tail reappear.
    fill(&mut log, 12, 1, 1, 10);
    drop(log);
    let log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert_eq!(log.next_lsn(), 13);
}

#[test]
fn torn_tail_keeps_the_valid_prefix_of_the_last_group() {
    let d = tempfile::tempdir().unwrap();
    let third;
    {
        let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
        fill(&mut log, 0, 4, 3, 700);
        third = log.reader().entries(11, 1).unwrap()[0].offset;
    }
    // only the first two records of the last group reached disk
    let active = segment_files(d.path()).pop().unwrap();
    patch(&active, third, &vec![0u8; 2000]);
    let log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert_eq!(log.next_lsn(), 11);
    check_all(&log, 0, 11, 700);
}

#[test]
fn damage_followed_by_a_later_group_fails_closed() {
    let d = tempfile::tempdir().unwrap();
    let early;
    {
        let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
        fill(&mut log, 0, 6, 2, 700);
        early = log.reader().entries(4, 1).unwrap()[0].offset;
    }
    let active = segment_files(d.path()).pop().unwrap();
    patch(&active, early + record::HEADER as u64 + 3, &[0x5A]);
    match Log::open(cfg(d.path(), 1 << 20)) {
        Err(Error::Corrupt(msg)) => assert!(msg.contains("later"), "{msg}"),
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened a log with interior damage"),
    }
}

#[test]
fn sealed_segment_damage_is_refused_on_read() {
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    fill(&mut log, 0, 100, 2, 1000);
    let e = log.reader().entries(3, 1).unwrap()[0].clone();
    let first = segment_files(d.path())[0].clone();
    patch(
        &first,
        e.offset + record::HEADER as u64 + e.meta.key.len() as u64 + 10,
        &[0x00, 0x01],
    );
    log.reader().clear_cache();
    assert!(matches!(log.reader().read(3), Err(Error::Corrupt(_))));
    assert!(log.reader().read(150).unwrap().is_some());
}

#[test]
fn missing_index_file_is_rebuilt() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 60, 2, 1000);
    }
    let idx: Vec<_> = std::fs::read_dir(d.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "idx"))
        .collect();
    assert!(idx.len() >= 2);
    std::fs::remove_file(&idx[0]).unwrap();
    std::fs::write(&idx[1], b"garbage").unwrap();
    let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    check_all(&log, 0, 120, 1000);
    assert!(
        idx[0].exists() && std::fs::metadata(&idx[1]).unwrap().len() > 7,
        "indexes rewritten"
    );
}

#[test]
fn corrupt_newest_manifest_slot_loses_nothing() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 60, 2, 1000);
    }
    // Corrupt whichever slot is newer: try both, one at a time.
    let m = d.path().join("MANIFEST");
    let orig = std::fs::read(&m).unwrap();
    let slot = orig.len() / 2;
    for s in [0, slot] {
        let mut v = orig.clone();
        v[s + 20] ^= 0xFF;
        std::fs::write(&m, &v).unwrap();
        let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        assert_eq!(log.next_lsn(), 120);
        check_all(&log, 0, 120, 1000);
        drop(log);
        std::fs::write(&m, &orig).unwrap();
    }
    let mut v = orig.clone();
    v[20] ^= 0xFF;
    v[slot + 20] ^= 0xFF;
    std::fs::write(&m, &v).unwrap();
    assert!(matches!(
        Log::open(cfg(d.path(), 64 * KB)),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn retention_recycles_segments_without_resurrecting_old_records() {
    let d = tempfile::tempdir().unwrap();
    let seg = 64 * KB;
    let floor;
    {
        let mut log = Log::open(cfg(d.path(), seg)).unwrap();
        fill(&mut log, 0, 150, 2, 1000); // ~300 KB
        let before = log.stats().segments;
        floor = log.retain(Some(3 * seg), None).unwrap();
        assert!(
            floor > 0 && log.stats().segments < before,
            "{:?}",
            log.stats()
        );
        assert!(log.reader().read(floor - 1).unwrap().is_none());
        assert!(log.reader().read(floor).unwrap().is_some());
        assert!(log.stats().recycled >= 1, "{:?}", log.stats());
        // recycled files are reused with fewer, smaller records than they held before
        fill(&mut log, 300, 40, 1, 300);
    }
    let log = Log::open(cfg(d.path(), seg)).unwrap();
    assert_eq!(log.first_lsn(), floor);
    assert_eq!(log.next_lsn(), 340);
    check_all(&log, floor, 300, 1000);
    let r = log.reader();
    for i in 300..340 {
        assert_eq!(r.read(i).unwrap().unwrap().payload.len(), 300);
    }
}

#[test]
fn retention_by_age_drops_only_old_sealed_segments() {
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    fill(&mut log, 0, 100, 2, 1000); // time_ms = 1000 + lsn
    let floor = log.retain(None, Some(1_000 + 100)).unwrap();
    assert!(floor > 0 && floor <= 100, "floor {floor}");
    assert!(log.reader().read(floor).unwrap().is_some());
    // the active segment is never dropped, however old
    let floor2 = log.retain(None, Some(u64::MAX)).unwrap();
    assert!(log.reader().read(199).unwrap().is_some());
    assert!(floor2 <= 199);
}

#[test]
fn a_failed_fsync_is_fatal() {
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 1 << 20);
    c.failpoints.fail_data_sync_after = Some(3);
    let mut log = Log::open(c).unwrap();
    fill(&mut log, 0, 3, 1, 100);
    assert!(!log.is_fenced());
    let m = meta(3);
    let p = payload(3, 100);
    assert!(matches!(
        log.append(&[(m.clone(), &p[..])]),
        Err(Error::Fatal(_))
    ));
    assert!(log.is_fenced());
    assert!(matches!(log.retain(Some(0), None), Err(Error::Fatal(_))));
    assert!(
        matches!(log.append(&[(m, &p[..])]), Err(Error::Fatal(_))),
        "stays fatal"
    );
    drop(log);
    let log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert!(log.next_lsn() >= 3, "acknowledged records survive");
    check_all(&log, 0, 3, 100);
}

#[test]
fn a_crash_at_any_step_of_a_segment_roll_recovers() {
    for step in [
        "roll:after_spare_rename",
        "roll:after_header",
        "roll:after_manifest",
        "roll:after_switch",
    ] {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.failpoints.fail_at = Some(step);
        let mut log = Log::open(c).unwrap();
        let mut acked = 0u64;
        for i in 0..200u64 {
            let m = meta(i);
            let p = payload(i, 1000);
            match log.append(&[(m, &p[..])]) {
                Ok(_) => acked += 1,
                Err(_) => break,
            }
        }
        assert!(acked < 200, "{step}: failpoint never fired");
        drop(log);
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap_or_else(|e| panic!("{step}: {e}"));
        assert!(log.next_lsn() >= acked, "{step}");
        check_all(&log, 0, acked, 1000);
        let n = log.next_lsn();
        fill(&mut log, n, 80, 1, 1000);
        drop(log);
        let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        assert_eq!(log.next_lsn(), n + 80, "{step}");
    }
}

#[test]
fn rolls_use_preallocated_spares() {
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    for _ in 0..10 {
        let n = log.next_lsn();
        fill(&mut log, n, 10, 1, 1000);
        std::thread::sleep(std::time::Duration::from_millis(20)); // let the preallocator catch up
    }
    let s = log.stats();
    assert!(s.segments >= 2 && s.spare_hits >= 1, "{s:?}");
}

#[test]
fn invalid_appends_are_refused_without_side_effects() {
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    assert!(matches!(log.append(&[]), Err(Error::Invalid(_))));
    let big = vec![0u8; 70 * 1024];
    assert!(matches!(
        log.append(&[(meta(0), &big[..])]),
        Err(Error::Invalid(_))
    ));
    assert_eq!(log.next_lsn(), 0);
    fill(&mut log, 0, 1, 1, 10);
}

#[test]
fn readers_see_appends_concurrently_and_hit_the_tail_cache() {
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    let r = log.reader();
    let t = std::thread::spawn(move || {
        let mut seen = 0;
        while seen < 200 {
            if let Some(rec) = r.read(seen).unwrap() {
                assert_eq!(&rec.payload[..], &payload(seen, 500)[..]);
                seen += 1;
            } else {
                std::thread::yield_now();
            }
        }
    });
    fill(&mut log, 0, 200, 1, 500);
    t.join().unwrap();
    assert!(log.stats().cache_hits > 0, "{:?}", log.stats());
}

mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

        /// Why: opening a log of many segments reads every sealed segment's index and scans
        /// the active one, which takes a node of a large log a while before it can say
        /// anything else. Whoever waits is told how far it is: as many segments opened as the
        /// log lists once it is open, at each open (a config is used for more than one).
        #[test]
        fn an_open_counts_the_segments_it_opens_of_those_listed(groups in 1u64..40) {
            let d = tempfile::tempdir().unwrap();
            let c = cfg(d.path(), 4 * KB + 2 * KB);
            {
                let mut log = Log::open(c.clone()).unwrap();
                fill(&mut log, 0, groups, 1, 700);
            }
            let at = |c: &Config| {
                use std::sync::atomic::Ordering::Relaxed;
                (c.progress.done.load(Relaxed), c.progress.total.load(Relaxed))
            };
            // (the empty log listed none; its first segment was made after)
            prop_assert_eq!(at(&c), (0, 0));
            for _ in 0..2 {
                let log = Log::open(c.clone()).unwrap();
                let n = log.stats().segments as u64;
                prop_assert!(n == groups.div_ceil(2) || n == groups.div_ceil(2) + 1, "{} segments", n);
                // (an open that found the last segment full made the next one after)
                let listed = at(&c).1;
                prop_assert!(listed == n || listed + 1 == n, "{} listed of {}", listed, n);
                prop_assert_eq!(at(&c).0, listed);
            }
        }

        /// A crash leaves an arbitrary prefix of the last write on disk. Recovery
        /// keeps exactly the records that are complete, never errors, and the log
        /// stays appendable.
        #[test]
        /// With the segment's space reserved by `fallocate` or zero-filled: an unwritten
        /// extent reads as zeros, as a zero-filled one does.
        #[test]
        fn crash_inside_the_last_write_recovers_a_prefix(
            groups in proptest::collection::vec(1usize..5, 1..12),
            size in 1usize..3000,
            cut_frac in 0.0f64..1.0,
            fallocate in any::<bool>(),
        ) {
            crash_inside_the_last_write(groups, size, cut_frac, fallocate)?;
        }
    }

    /// Why (a case CI found on an earlier change): record 4 of 901 bytes ends in a zero byte, and a cut
    /// that zeroes only that byte leaves the record whole on disk: recovery keeps it.
    #[test]
    fn a_cut_that_zeroes_only_zero_bytes_leaves_the_record_whole() {
        crash_inside_the_last_write(vec![4, 1], 901, 0.9991647106465618, false).unwrap();
    }

    fn crash_inside_the_last_write(
        groups: Vec<usize>,
        size: usize,
        cut_frac: f64,
        fallocate: bool,
    ) -> Result<(), TestCaseError> {
        let cfg = |d: &Path, size| Config {
            fallocate_spares: fallocate,
            ..cfg(d, size)
        };
        {
            let d = tempfile::tempdir().unwrap();
            let mut ends = vec![];
            let (last_start, last_end);
            {
                let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
                let mut i = 0u64;
                for g in &groups {
                    fill(&mut log, i, 1, *g as u64, size);
                    i += *g as u64;
                }
                let n = log.next_lsn();
                let e = log.reader().entries(0, n as usize).unwrap();
                // a record is complete once its bytes (not its zero padding) are on disk
                for x in &e {
                    ends.push(x.offset + (record::HEADER + x.meta.key.len() + size) as u64);
                }
                let last_g = *groups.last().unwrap() as u64;
                last_start = e[(n - last_g) as usize].offset;
                last_end = *ends.last().unwrap();
            }
            let cut = last_start + ((last_end - last_start) as f64 * cut_frac) as u64;
            let active = segment_files(d.path()).pop().unwrap();
            // (zeroes over bytes that were zero change nothing: the cut is at the first it does)
            let was = std::fs::read(&active).unwrap();
            let changed = (cut..last_end).find(|&i| was[i as usize] != 0);
            patch(&active, cut, &vec![0u8; (last_end - cut) as usize]);
            let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
            let cut = changed.unwrap_or(last_end);
            let expect = ends.iter().filter(|&&e| e <= cut).count() as u64;
            prop_assert_eq!(log.next_lsn(), expect);
            check_all(&log, 0, expect, size);
            fill(&mut log, expect, 1, 1, 5);
        }
        Ok(())
    }
}

#[test]
fn damaged_sealed_segment_without_index_fails_closed() {
    let d = tempfile::tempdir().unwrap();
    let off;
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 100, 2, 1000);
        off = log.reader().entries(5, 1).unwrap()[0].offset;
    }
    let first = segment_files(d.path())[0].clone();
    std::fs::remove_file(first.with_extension("idx")).unwrap();
    patch(&first, off + record::HEADER as u64 + 20, &[0x77]);
    assert!(matches!(
        Log::open(cfg(d.path(), 64 * KB)),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn a_segment_missing_in_the_middle_is_refused() {
    // (one missing at the head is refused too: `a_damaged_or_missing_head_segment_is_refused`)
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 150, 2, 1000);
    }
    std::fs::remove_file(&segment_files(d.path())[1]).unwrap();
    assert!(matches!(
        Log::open(cfg(d.path(), 64 * KB)),
        Err(Error::Corrupt(_))
    ));
}

mod props_entries {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        /// Why: `Reader::entries` reads only the segments its window covers (a feed reads its
        /// stream's records one at a time, and a look at every segment cost more than the
        /// read). Any window must give what a read of the whole log does from there: across
        /// sealed segments, an empty active one after a seal, past the end, and from below the
        /// floor retention left.
        #[test]
        fn a_window_of_entries_is_that_window_of_the_whole_log(
            groups in 1u64..30,
            seal in any::<bool>(),
            keep in prop::option::of(1u64..4),
            windows in prop::collection::vec((0u64..70, 0usize..80), 1..8),
        ) {
            let d = tempfile::tempdir().unwrap();
            let mut log = Log::open(cfg(d.path(), 4 * KB + 2 * KB)).unwrap();
            fill(&mut log, 0, groups, 2, 700);
            if seal {
                log.seal_active().unwrap();
            }
            if let Some(k) = keep {
                log.retain(Some(k * (4 * KB + 2 * KB)), None).unwrap();
            }
            let r = log.reader();
            let all: Vec<u64> = r.entries(0, usize::MAX).unwrap().iter().map(|e| e.lsn).collect();
            for (from, limit) in windows {
                let got: Vec<u64> = r.entries(from, limit).unwrap().iter().map(|e| e.lsn).collect();
                let want: Vec<u64> = all.iter().copied().filter(|&l| l >= from).take(limit).collect();
                prop_assert_eq!(got, want, "from {} limit {}", from, limit);
            }
        }
    }
}

mod props_flips {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

        /// Arbitrary damage confined to the last write never stops recovery, and what is
        /// recovered is a prefix of what was written, byte for byte.
        #[test]
        fn damage_in_the_last_write_recovers_a_prefix(
            groups in proptest::collection::vec(1usize..4, 1..8),
            flips in proptest::collection::vec((0.0f64..1.0, any::<u8>()), 1..6),
        ) {
            let d = tempfile::tempdir().unwrap();
            let (last_start, last_end, total);
            {
                let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
                let mut i = 0u64;
                for g in &groups {
                    fill(&mut log, i, 1, *g as u64, 400);
                    i += *g as u64;
                }
                total = log.next_lsn();
                let e = log.reader().entries(0, total as usize).unwrap();
                let last_g = *groups.last().unwrap() as u64;
                last_start = e[(total - last_g) as usize].offset;
                let l = e.last().unwrap();
                last_end = l.offset + (record::HEADER + l.meta.key.len() + 400) as u64;
            }
            let active = segment_files(d.path()).pop().unwrap();
            for (f, x) in flips {
                let at = last_start + ((last_end - last_start - 1) as f64 * f) as u64;
                patch(&active, at, &[x ^ 0xA5]);
            }
            let log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
            let n = log.next_lsn();
            prop_assert!(n <= total);
            prop_assert!(n >= total - *groups.last().unwrap() as u64);
            check_all(&log, 0, n, 400);
        }
    }
}

#[test]
fn a_fresh_log_is_ready_to_append_without_a_roll() {
    // The first segment is created while opening, so the first append never waits for a
    // spare to be zero-filled (seconds for a 1 GiB segment).
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert_eq!(log.stats().segments, 1, "{:?}", log.stats());
    let stalls = log.stats().roll_stalls + log.stats().spare_hits;
    fill(&mut log, 0, 1, 1, 10);
    assert_eq!(
        log.stats().roll_stalls + log.stats().spare_hits,
        stalls,
        "first append rolled"
    );
}

#[test]
fn without_spares_every_new_segment_is_a_counted_stall() {
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * KB);
    c.spares = 0;
    let mut log = Log::open(c).unwrap();
    fill(&mut log, 0, 200, 1, 1000);
    let s = log.stats();
    assert!(s.segments >= 3, "{s:?}");
    assert_eq!(
        (s.roll_stalls, s.spare_hits),
        (s.segments as u64, 0),
        "{s:?}"
    );
}

#[test]
fn the_tail_cache_is_bounded_and_older_reads_go_to_disk() {
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 1 << 20);
    c.tail_cache_bytes = 10 * 1024;
    let mut log = Log::open(c).unwrap();
    fill(&mut log, 0, 100, 1, 1000);
    let r = log.reader();
    let before = log.stats().cache_hits;
    r.read(99).unwrap().unwrap();
    assert_eq!(
        log.stats().cache_hits,
        before + 1,
        "recent record served from memory"
    );
    r.read(0).unwrap().unwrap();
    assert_eq!(
        log.stats().cache_hits,
        before + 1,
        "old record read from disk"
    );
    check_all(&log, 0, 100, 1000);
}

#[test]
fn oversized_keys_and_records_are_refused() {
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 << 20)).unwrap();
    let mut m = meta(0);
    m.key = vec![b'k'; record::MAX_KEY + 1];
    assert!(matches!(log.append(&[(m, b"x")]), Err(Error::Invalid(_))));
    let big = vec![0u8; record::MAX_RECORD];
    assert!(matches!(
        log.append(&[(meta(0), &big[..])]),
        Err(Error::Invalid(_))
    ));
    assert_eq!(log.next_lsn(), 0);
}

#[test]
fn segments_without_a_manifest_are_refused() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
        fill(&mut log, 0, 3, 1, 100);
    }
    std::fs::remove_file(d.path().join("MANIFEST")).unwrap();
    assert!(matches!(
        Log::open(cfg(d.path(), 1 << 20)),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn a_segment_header_that_contradicts_the_manifest_is_refused() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 100, 2, 1000);
    }
    let segs = segment_files(d.path());
    patch(&segs[1], 8, &[0xEE]); // id field of the second segment's header
    assert!(matches!(
        Log::open(cfg(d.path(), 64 * KB)),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn damage_before_a_successor_segment_with_records_fails_closed() {
    // The manifest's newest slot is lost, so the older slot makes the previous segment look
    // active. That segment's last record is damaged, but its successor holds records: the
    // damaged record was acknowledged, so this is interior damage, never a torn tail.
    let d = tempfile::tempdir().unwrap();
    let last_of_prev;
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 70, 2, 1000);
        let e = log.reader().entries(0, 1000).unwrap();
        let last_seg = e.last().unwrap().segment;
        last_of_prev = e
            .iter()
            .rev()
            .find(|x| x.segment != last_seg)
            .unwrap()
            .offset;
    }
    let m = d.path().join("MANIFEST");
    let mut mf = std::fs::read(&m).unwrap();
    let slot = mf.len() / 2;
    let seq = |o: usize| u64::from_le_bytes(mf[o + 8..o + 16].try_into().unwrap());
    let newest = if seq(0) > seq(slot) { 0 } else { slot };
    mf[newest + 20] ^= 0xFF;
    std::fs::write(&m, &mf).unwrap();
    let segs = segment_files(d.path());
    patch(&segs[segs.len() - 2], last_of_prev + 8, &[0xFF; 4]);
    assert!(matches!(
        Log::open(cfg(d.path(), 64 * KB)),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn damage_that_cuts_a_segment_short_never_discards_its_successor() {
    // regression: a successor whose base LSN no longer matched was recycled as a leftover
    let d = tempfile::tempdir().unwrap();
    let mid;
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 70, 2, 1000);
        let e = log.reader().entries(0, 1000).unwrap();
        let last_seg = e.last().unwrap().segment;
        mid = e
            .iter()
            .filter(|x| x.segment != last_seg)
            .rev()
            .nth(5)
            .unwrap()
            .offset;
    }
    let m = d.path().join("MANIFEST");
    let mut mf = std::fs::read(&m).unwrap();
    let slot = mf.len() / 2;
    let seq = |o: usize| u64::from_le_bytes(mf[o + 8..o + 16].try_into().unwrap());
    let newest = if seq(0) > seq(slot) { 0 } else { slot };
    mf[newest + 20] ^= 0xFF;
    std::fs::write(&m, &mf).unwrap();
    let segs = segment_files(d.path());
    patch(&segs[segs.len() - 2], mid + 8, &[0xFF; 4]);
    assert!(matches!(
        Log::open(cfg(d.path(), 64 * KB)),
        Err(Error::Corrupt(_))
    ));
    assert_eq!(
        segment_files(d.path()).len(),
        segs.len(),
        "no segment was recycled"
    );
}

#[test]
fn recovery_handles_torn_groups_beyond_the_first_read_chunk() {
    // 12 MiB of data in a 24 MiB segment: the scan crosses its 8 MiB read chunks.
    let d = tempfile::tempdir().unwrap();
    let seg = 24 << 20;
    let last;
    {
        let mut log = Log::open(cfg(d.path(), seg)).unwrap();
        fill(&mut log, 0, 200, 4, 15_000);
        last = log.reader().entries(796, 1).unwrap()[0].offset;
    }
    let active = segment_files(d.path()).pop().unwrap();
    patch(&active, last + 8, &[0xFF; 4]);
    let log = Log::open(cfg(d.path(), seg)).unwrap();
    assert_eq!(log.next_lsn(), 796);
    check_all(&log, 790, 796, 15_000);
}

#[test]
fn opening_and_dropping_never_hangs() {
    // regression: a lost wakeup let the preallocator sleep through shutdown, hanging drop
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let d = tempfile::tempdir().unwrap();
        for i in 0..300u64 {
            let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
            let n = log.next_lsn();
            fill(&mut log, n, 1, 1, 100 + (i as usize % 7) * 100);
        }
        tx.send(()).unwrap();
    });
    rx.recv_timeout(std::time::Duration::from_secs(60))
        .expect("open/drop cycle hung");
}

// ---------------------------------------------------------------------------
// Targeted tests from mutation testing: each pins a check whose mutation survived.

fn seg_header_bytes(id: u64, generation: u64, base: u64) -> Vec<u8> {
    let mut b = vec![];
    b.extend_from_slice(b"PCSG");
    b.extend_from_slice(&(icecore_storage::record::FORMAT as u32).to_le_bytes());
    for v in [id, generation, base] {
        b.extend_from_slice(&v.to_le_bytes());
    }
    let c = crc32c::crc32c(&b);
    b.extend_from_slice(&c.to_le_bytes());
    b
}

fn header_of(seg: &Path) -> (u64, u64, u64) {
    let b = std::fs::read(seg).unwrap();
    let u = |o: usize| u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
    (u(8), u(16), u(24))
}

#[test]
fn a_clean_restart_uses_the_index_files_and_rebuilds_none() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 100, 2, 1000);
    }
    let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    let s = log.stats();
    assert_eq!(s.index_rebuilds, 0, "{s:?}");
    assert!(
        s.recovery_scanned_bytes > 0 && s.recovery_scanned_bytes <= 64 * KB,
        "{s:?}"
    );
    drop(log);
    // drop one index: exactly one rebuild, then the rewritten index is used again
    let segs = segment_files(d.path());
    std::fs::remove_file(segs[1].with_extension("idx")).unwrap();
    let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    assert_eq!(log.stats().index_rebuilds, 1);
    // the rebuild read the whole sealed segment on top of the active one
    assert!(
        log.stats().recovery_scanned_bytes >= s.recovery_scanned_bytes + 32 * KB,
        "{:?}",
        log.stats()
    );
    drop(log);
    let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    assert_eq!(
        log.stats().index_rebuilds,
        0,
        "the rebuilt index was written back"
    );
    check_all(&log, 0, 200, 1000);
}

#[test]
fn reader_entries_and_bounds_across_segments() {
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    fill(&mut log, 0, 100, 2, 1000);
    let r = log.reader();
    assert_eq!((r.first_lsn(), r.next_lsn()), (0, 200));
    let all = r.entries(0, usize::MAX).unwrap();
    assert_eq!(
        all.iter().map(|e| e.lsn).collect::<Vec<_>>(),
        (0..200).collect::<Vec<_>>()
    );
    assert!(
        all.first().unwrap().segment != all.last().unwrap().segment,
        "spans segments"
    );
    for (from, limit) in [(0, 1), (37, 50), (59, 120), (150, 1000), (199, 5)] {
        let e = r.entries(from, limit).unwrap();
        let want: Vec<u64> = (from..(from + limit as u64).min(200)).collect();
        assert_eq!(
            e.iter().map(|x| x.lsn).collect::<Vec<_>>(),
            want,
            "from {from} limit {limit}"
        );
    }
    assert!(r.entries(200, 10).unwrap().is_empty());
    assert!(r.entries(0, 0).unwrap().is_empty());
    let floor = log.retain(Some(2 * 64 * KB), None).unwrap();
    let r = log.reader();
    assert_eq!(r.first_lsn(), floor);
    assert_eq!(
        r.entries(0, 3).unwrap()[0].lsn,
        floor,
        "entries start at the retention floor"
    );
}

#[test]
fn appends_at_the_exact_size_limits() {
    let d = tempfile::tempdir().unwrap();
    let seg = 20 << 20;
    let mut log = Log::open(cfg(d.path(), seg)).unwrap();
    // a key of exactly MAX_KEY and a record of exactly MAX_RECORD bytes are accepted
    let mut m = meta(0);
    m.key = vec![b'k'; record::MAX_KEY];
    log.append(&[(m.clone(), b"x")]).unwrap();
    let big = vec![1u8; record::MAX_RECORD - record::HEADER - 5];
    let mut m5 = meta(1);
    m5.key = b"12345".to_vec();
    log.append(&[(m5, &big[..])]).unwrap();
    assert_eq!(log.next_lsn(), 2);
    let mut c = Config::new(d.path().join("small"));
    c.segment_size = 64 * KB;
    c.tail_cache_bytes = 0; // reads below go to the file, through the in-memory index
    let mut log = Log::open(c.clone()).unwrap();
    let room = 64 * KB as usize - 4096;
    let key = 0usize;
    // one record whose padded size is exactly the room of a segment: fits, no roll
    let exact = vec![2u8; room - record::HEADER - key];
    log.append(&[(Meta::default(), &exact[..])]).unwrap();
    assert_eq!(log.stats().segments, 1, "{:?}", log.stats());
    let too_big = vec![2u8; room - record::HEADER - key + 8];
    assert!(matches!(
        log.append(&[(Meta::default(), &too_big[..])]),
        Err(Error::Invalid(_))
    ));
    // the next append rolls into a new segment
    log.append(&[(Meta::default(), b"next")]).unwrap();
    assert_eq!(log.stats().segments, 2);
    let r = log.reader();
    assert_eq!(r.read(0).unwrap().unwrap().payload.len(), exact.len());
    assert_eq!(&r.read(1).unwrap().unwrap().payload[..], b"next");
    let s = log.stats();
    assert_eq!(s.bytes, (room + record::encoded_len(0, 4)) as u64, "{s:?}");
    assert_eq!(
        s.log_bytes,
        64 * KB + 4096 + record::encoded_len(0, 4) as u64
    );
}

#[test]
fn retention_boundaries_are_exact() {
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * KB);
    c.spares = 0;
    let mut log = Log::open(c).unwrap();
    fill(&mut log, 0, 100, 2, 1000);
    let total = log.stats().log_bytes;
    assert_eq!(
        log.retain(Some(total), None).unwrap(),
        0,
        "at the limit: nothing dropped"
    );
    let segs_before = log.stats().segments;
    let floor = log.retain(Some(total - 1), None).unwrap();
    assert!(floor > 0);
    assert_eq!(
        log.stats().segments,
        segs_before - 1,
        "one byte over: exactly one segment dropped"
    );
    // by age: the next segment's newest record has time 1000 + (its last lsn)
    let e = log.reader().entries(floor, 1000).unwrap();
    let first_seg = e[0].segment;
    let last_lsn = e.iter().rfind(|x| x.segment == first_seg).unwrap().lsn;
    assert_eq!(
        log.retain(None, Some(1000 + last_lsn)).unwrap(),
        floor,
        "not older than the cutoff"
    );
    let f2 = log.retain(None, Some(1000 + last_lsn + 1)).unwrap();
    assert_eq!(f2, last_lsn + 1, "older by one: that segment goes");
}

#[test]
fn retention_recycles_at_most_two_files_per_spare_slot() {
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * KB);
    c.spares = 0; // no preallocator: the pool holds only recycled files
    let mut log = Log::open(c).unwrap();
    fill(&mut log, 0, 200, 2, 1000);
    let segs = log.stats().segments;
    assert!(segs >= 7);
    log.retain(Some(64 * KB), None).unwrap();
    assert_eq!(log.stats().recycled, 2, "{:?}", log.stats());
    let spares = std::fs::read_dir(d.path())
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("spare-")
        })
        .count();
    assert_eq!(spares, 2);
}

#[test]
fn a_segment_a_drop_left_unlisted_is_removed_by_the_next_open() {
    // Why: a drop writes the manifest, then removes the files; a crash between leaves a
    // segment no manifest lists, with every record it held, for good: the next open removes it.
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    fill(&mut log, 0, 100, 2, 1000);
    let segs = log.segments().0;
    let first = std::fs::read_dir(d.path())
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("seg-"))
        .min()
        .unwrap();
    let kept = std::fs::read(&first).unwrap();
    log.drop_until_with(segs[0].end, false).unwrap();
    drop(log);
    std::fs::write(&first, kept).unwrap();
    let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    assert!(!first.exists(), "removed by the open");
    assert_eq!(log.first_lsn(), segs[0].end);
}

#[test]
fn wrong_sized_spares_are_discarded_on_open() {
    let d = tempfile::tempdir().unwrap();
    drop(Log::open(cfg(d.path(), 64 * KB)).unwrap());
    std::fs::write(d.path().join("spare-00000099.log"), b"short").unwrap();
    std::fs::write(d.path().join("spare-tmp-5"), b"partial").unwrap();
    // (an index a seal had not renamed into place)
    std::fs::write(d.path().join("seg-0000000000000007.idx.tmp"), b"partial").unwrap();
    drop(Log::open(cfg(d.path(), 64 * KB)).unwrap());
    assert!(!d.path().join("spare-00000099.log").exists());
    assert!(!d.path().join("spare-tmp-5").exists());
    assert!(!d.path().join("seg-0000000000000007.idx.tmp").exists());
}

#[test]
fn a_header_with_a_valid_checksum_but_the_wrong_identity_is_refused() {
    for field in ["generation", "base"] {
        let d = tempfile::tempdir().unwrap();
        {
            let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
            fill(&mut log, 0, 100, 2, 1000);
        }
        let segs = segment_files(d.path());
        let (id, g, b) = header_of(&segs[1]);
        let h = match field {
            "generation" => seg_header_bytes(id, g + 1, b),
            _ => seg_header_bytes(id, g, b + 1),
        };
        patch(&segs[1], 0, &h);
        assert!(
            matches!(Log::open(cfg(d.path(), 64 * KB)), Err(Error::Corrupt(_))),
            "{field}"
        );
    }
}

#[test]
fn a_damaged_or_missing_head_segment_is_refused() {
    // Why: retention writes the manifest without the dropped segments, durably, before it
    // removes or recycles a file (`Log::begin_drop`, then `DropFiles::finish`), so a head
    // segment the manifest lists is never legitimately gone. One whose header does not read
    // (here: zeros) or whose file is missing is damage followed by later groups: recovery
    // fails closed (Records are self-validating), never moves the floor past it in silence.
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 100, 2, 1000);
    }
    let segs = segment_files(d.path());
    patch(&segs[0], 0, &[0u8; 64]);
    assert!(matches!(
        Log::open(cfg(d.path(), 64 * KB)),
        Err(Error::Corrupt(_))
    ));
    let d2 = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d2.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 100, 2, 1000);
    }
    std::fs::remove_file(&segment_files(d2.path())[0]).unwrap();
    assert!(matches!(
        Log::open(cfg(d2.path(), 64 * KB)),
        Err(Error::Corrupt(_))
    ));
}

/// Writes a well-formed record of the active segment's generation right after its last record.
fn plant(d: &Path, lsn_delta: i64, group_delta: i64) -> u64 {
    let active = segment_files(d).pop().unwrap();
    let (_, generation, base) = header_of(&active);
    let data = std::fs::read(&active).unwrap();
    let mut off = 4096usize;
    let mut n = 0u64;
    while let record::Decoded::Record { next, .. } = record::decode(&data, off, generation) {
        off = next;
        n += 1;
    }
    let mut buf = vec![];
    let lsn = (base + n) as i64 + lsn_delta;
    let group = off as i64 + group_delta;
    record::encode(
        &mut buf,
        generation,
        group as u64,
        lsn as u64,
        &meta(9),
        b"planted",
    );
    patch(&active, off as u64, &buf);
    off as u64
}

#[test]
fn records_out_of_sequence_or_outside_their_group_end_the_log() {
    for (lsn_delta, group_delta) in [(5, 0), (0, 8)] {
        let d = tempfile::tempdir().unwrap();
        {
            let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
            fill(&mut log, 0, 10, 1, 100);
        }
        let at = plant(d.path(), lsn_delta, group_delta);
        let log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
        assert_eq!(log.next_lsn(), 10, "lsn {lsn_delta} group {group_delta}");
        drop(log);
        // it was written (same generation): recovery zeroes it so it can never come back
        let active = segment_files(d.path()).pop().unwrap();
        let b = std::fs::read(&active).unwrap();
        assert!(
            b[at as usize..at as usize + 64].iter().all(|&x| x == 0),
            "planted record left on disk"
        );
    }
}

/// The active segment's end after `fill`: (path, generation, next lsn, offset).
fn active_end(d: &Path) -> (PathBuf, u64, u64, u64) {
    let active = segment_files(d).pop().unwrap();
    let (_, generation, base) = header_of(&active);
    let data = std::fs::read(&active).unwrap();
    let (mut off, mut n) = (4096usize, 0u64);
    while let record::Decoded::Record { next, .. } = record::decode(&data, off, generation) {
        off = next;
        n += 1;
    }
    (active, generation, base + n, off as u64)
}

#[test]
fn a_torn_group_is_zeroed_no_further_than_its_last_record() {
    // A two-record group whose first record is damaged: both records go, and recovery writes
    // nothing past the second record's header (it must not zero-fill the rest of the segment).
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
        fill(&mut log, 0, 10, 1, 100);
    }
    let (active, generation, lsn, x) = active_end(d.path());
    let mut group = vec![];
    record::encode(&mut group, generation, x, lsn, &meta(10), &[1; 200]);
    let second = x + group.len() as u64;
    record::encode(&mut group, generation, x, lsn + 1, &meta(11), &[2; 200]);
    group[100] ^= 0xff; // first record's payload
    patch(&active, x, &group);
    let marker = second + 128 * KB;
    patch(&active, marker, &[0xab; 8]);
    let log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert_eq!(log.next_lsn(), 10);
    drop(log);
    let b = std::fs::read(&active).unwrap();
    let at = |o: u64, n: usize| &b[o as usize..o as usize + n];
    assert!(at(second, 64).iter().all(|&v| v == 0), "torn record left");
    assert_eq!(at(marker, 8), &[0xab; 8], "zeroed past the torn group");
}

#[test]
fn recovery_looks_for_later_groups_within_two_groups_and_a_record_of_a_torn_write() {
    // Past a torn write at x, a valid record of a later group within 2 * 32 MiB + 16 MiB means
    // interior damage; further out it cannot belong to this log's history and is ignored.
    const MIB: u64 = 1 << 20;
    for (distance, corrupt) in [(78 * MIB, true), (82 * MIB, false)] {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 128 * MIB);
        c.spares = 0;
        {
            let mut log = Log::open(c.clone()).unwrap();
            fill(&mut log, 0, 10, 1, 100);
        }
        let (active, generation, lsn, x) = active_end(d.path());
        let mut torn = vec![];
        record::encode(&mut torn, generation, x, lsn, &meta(10), &[1; 200]);
        torn[100] ^= 0xff;
        patch(&active, x, &torn);
        let at = x + distance;
        let mut later = vec![];
        record::encode(&mut later, generation, at, lsn + 5, &meta(15), &[3; 200]);
        patch(&active, at, &later);
        match Log::open(c) {
            Err(Error::Corrupt(_)) => assert!(corrupt, "{distance}: refused"),
            Ok(log) => {
                assert!(!corrupt, "{distance}: opened");
                assert_eq!(log.next_lsn(), 10);
            }
            Err(e) => panic!("{e}"),
        }
    }
}

#[test]
fn stale_records_of_another_generation_are_left_alone() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
        fill(&mut log, 0, 10, 1, 100);
    }
    let active = segment_files(d.path()).pop().unwrap();
    let (_, generation, _) = header_of(&active);
    let data = std::fs::read(&active).unwrap();
    let mut off = 4096usize;
    while let record::Decoded::Record { next, .. } = record::decode(&data, off, generation) {
        off = next;
    }
    let mut buf = vec![];
    record::encode(&mut buf, generation + 7, off as u64, 10, &meta(9), b"stale");
    patch(&active, off as u64, &buf);
    let log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert_eq!(log.next_lsn(), 10);
    drop(log);
    let b = std::fs::read(&active).unwrap();
    assert_eq!(
        &b[off..off + buf.len()],
        &buf[..],
        "a clean end: nothing to zero"
    );
}

#[test]
fn adopted_segments_keep_generations_unique() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 70, 2, 1000);
    }
    let m = d.path().join("MANIFEST");
    let mut mf = std::fs::read(&m).unwrap();
    let slot = mf.len() / 2;
    let seq = |b: &[u8], o: usize| u64::from_le_bytes(b[o + 8..o + 16].try_into().unwrap());
    let newest = if seq(&mf, 0) > seq(&mf, slot) {
        0
    } else {
        slot
    };
    mf[newest + 20] ^= 0xFF;
    std::fs::write(&m, &mf).unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    assert!(
        log.stats().recovery_scanned_bytes > 64 * KB
            && log.stats().recovery_scanned_bytes <= 2 * 64 * KB,
        "two segments scanned, one adopted: {}",
        log.stats().recovery_scanned_bytes
    );
    fill(&mut log, 140, 60, 2, 1000); // more rolls after the adoption
    drop(log);
    let gens: Vec<u64> = segment_files(d.path())
        .iter()
        .map(|p| header_of(p).1)
        .collect();
    let mut u = gens.clone();
    u.sort();
    u.dedup();
    assert_eq!(u.len(), gens.len(), "generations {gens:?}");
    let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    check_all(&log, 0, 260, 1000);
}

#[test]
fn recovery_of_an_active_segment_larger_than_its_read_buffer() {
    // ~26 MiB in the active segment: the scan refills past its first 16 MiB read, and the
    // torn-group search continues past what the scan had buffered
    let d = tempfile::tempdir().unwrap();
    let seg = 48 << 20;
    let last;
    {
        let mut log = Log::open(cfg(d.path(), seg)).unwrap();
        fill(&mut log, 0, 440, 4, 15_000);
        last = log.reader().entries(1756, 4).unwrap();
    }
    let active = segment_files(d.path()).pop().unwrap();
    // the first record of the last group is damaged, the rest of the group reached disk
    patch(&active, last[0].offset + 8, &[0xFF; 4]);
    let log = Log::open(cfg(d.path(), seg)).unwrap();
    assert_eq!(log.next_lsn(), 1756);
    check_all(&log, 1700, 1756, 15_000);
    let s = log.stats();
    assert!(s.recovery_scanned_bytes > 16 << 20, "{s:?}");
}

#[test]
fn interior_damage_far_from_the_end_of_a_large_segment_fails_closed() {
    let d = tempfile::tempdir().unwrap();
    let seg = 48 << 20;
    let early;
    {
        let mut log = Log::open(cfg(d.path(), seg)).unwrap();
        fill(&mut log, 0, 400, 4, 15_000);
        early = log.reader().entries(1200, 1).unwrap()[0].offset; // ~18 MiB in
    }
    let active = segment_files(d.path()).pop().unwrap();
    patch(&active, early + 8, &[0xFF; 4]);
    assert!(matches!(
        Log::open(cfg(d.path(), seg)),
        Err(Error::Corrupt(_))
    ));
}

/// Rewrites an index file's body (header, then its entries by LSN) under a fixed CRC.
fn rewrite_index(path: &Path, f: impl FnOnce(&mut Vec<u8>)) {
    let b = std::fs::read(path).unwrap();
    let mut body = b[..b.len() - 4].to_vec();
    f(&mut body);
    let c = crc32c::crc32c(&body);
    body.extend_from_slice(&c.to_le_bytes());
    std::fs::write(path, body).unwrap();
}

#[test]
fn an_index_pointing_at_the_wrong_record_is_caught_on_read() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 100, 2, 1000);
    }
    let idx = segment_files(d.path())[0].with_extension("idx");
    // swap the offsets of records 0 and 1
    rewrite_index(&idx, |b| {
        // (entries of 52 bytes, an index of version 4's, after its 40-byte header)
        let (x, y) = (b[40..48].to_vec(), b[92..100].to_vec());
        b[40..48].copy_from_slice(&y);
        b[92..100].copy_from_slice(&x);
    });
    let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    assert_eq!(
        log.stats().index_rebuilds,
        0,
        "the index is well-formed, so it is used"
    );
    assert!(
        matches!(log.reader().read(0), Err(Error::Corrupt(_))),
        "record 1 is not served as record 0"
    );
}

#[test]
fn an_index_with_the_wrong_number_of_entries_is_rebuilt() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 100, 2, 1000);
    }
    let idx = segment_files(d.path())[0].with_extension("idx");
    // one entry fewer than the segment holds, consistently
    rewrite_index(&idx, |b| {
        let n = u32::from_le_bytes(b[32..36].try_into().unwrap());
        b[32..36].copy_from_slice(&(n - 1).to_le_bytes());
    });
    let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    assert_eq!(log.stats().index_rebuilds, 1);
    check_all(&log, 0, 200, 1000);
}

#[test]
fn a_crash_right_after_renaming_a_recycled_spare_recovers() {
    // A recycled spare still holds its old segment's valid header. If the roll dies before the
    // new header is written, the renamed file carries another segment's identity: recycle it.
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * KB);
    c.spares = 0; // the pool holds only recycled files
    {
        let mut log = Log::open(c.clone()).unwrap();
        fill(&mut log, 0, 300, 1, 1000);
        log.retain(Some(2 * 64 * KB), None).unwrap();
        assert!(log.stats().recycled >= 1);
    }
    c.failpoints.fail_at = Some("roll:after_spare_rename");
    let mut log = Log::open(c.clone()).unwrap();
    let mut i = log.next_lsn();
    loop {
        let (m, p) = (meta(i), payload(i, 1000));
        if log.append(&[(m, &p[..])]).is_err() {
            break;
        }
        i += 1;
    }
    let acked = i;
    drop(log);
    c.failpoints.fail_at = None;
    let mut log = Log::open(c).unwrap();
    assert_eq!(log.next_lsn(), acked);
    let first = log.first_lsn();
    check_all(&log, first, acked, 1000);
    fill(&mut log, acked, 100, 1, 1000);
}

#[test]
fn both_manifest_slots_are_written_alternately() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 100, 2, 1000);
    }
    let mf = std::fs::read(d.path().join("MANIFEST")).unwrap();
    let slot = mf.len() / 2;
    let seq = |o: usize| u64::from_le_bytes(mf[o + 8..o + 16].try_into().unwrap());
    let (a, b) = (seq(0), seq(slot));
    assert!(
        a > 2 && b > 2 && a.abs_diff(b) == 1,
        "slots at seq {a} and {b}"
    );
}

#[test]
fn a_maximal_record_reads_back_after_a_restart() {
    let d = tempfile::tempdir().unwrap();
    let big = vec![9u8; record::MAX_RECORD - record::HEADER];
    {
        let mut log = Log::open(cfg(d.path(), 20 << 20)).unwrap();
        log.append(&[(Meta::default(), &big[..])]).unwrap();
    }
    let log = Log::open(cfg(d.path(), 20 << 20)).unwrap();
    assert_eq!(log.next_lsn(), 1);
    assert_eq!(
        log.reader().read(0).unwrap().unwrap().payload.len(),
        big.len()
    );
}

#[test]
fn a_damaged_final_record_is_dropped_and_zeroed() {
    let d = tempfile::tempdir().unwrap();
    let off;
    {
        let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
        fill(&mut log, 0, 10, 1, 100);
        off = log.reader().entries(9, 1).unwrap()[0].offset;
    }
    let active = segment_files(d.path()).pop().unwrap();
    patch(&active, off + record::HEADER as u64 + 30, &[0xEE]); // payload: the checksum fails
    let log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert_eq!(log.next_lsn(), 9);
    drop(log);
    let b = std::fs::read(&active).unwrap();
    assert!(
        b[off as usize..off as usize + 64].iter().all(|&x| x == 0),
        "its header was zeroed"
    );
}

/// A spare's space, reserved before a roll needs it, so that a full disk fails the roll (the
/// next segment) and not a group commit within a segment.
mod props_spares {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    /// The spare the preallocator readied, once there is one.
    fn spare(d: &Path) -> PathBuf {
        let t = std::time::Instant::now();
        loop {
            let found = (std::fs::read_dir(d).unwrap())
                .map(|e| e.unwrap().path())
                .find(|p| {
                    p.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with("spare-0")
                });
            if let Some(p) = found {
                return p;
            }
            assert!(t.elapsed() < std::time::Duration::from_secs(10), "no spare");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }

    /// Why: `fallocate` reserves a spare's blocks without writing 64 MiB of zeros, which
    /// doubled a growing log's disk writes and competed with its fsyncs (the many-streams benchmark:
    /// 15-20% of the POC's appends/s). The blocks must be taken all the same, or a full disk
    /// would fail a write within the segment. A filesystem without `fallocate` (the failpoint
    /// here: `EOPNOTSUPP`) gets a zero-filled spare, as does a log that asks for one.
    #[test]
    fn a_spare_s_blocks_are_reserved_by_fallocate_or_zeros() {
        // whether this filesystem tells a fallocated extent from written zeros (ext4 and XFS
        // do: `SEEK_DATA` passes over an unwritten extent; tmpfs does not)
        let data_at_0 = |p: &Path| {
            let f = std::fs::File::open(p).unwrap();
            rustix::fs::seek(&f, rustix::fs::SeekFrom::Data(0)).is_ok_and(|at| at == 0)
        };
        let probe = tempfile::tempdir().unwrap();
        let p = probe.path().join("p");
        let f = std::fs::File::create(&p).unwrap();
        rustix::fs::fallocate(&f, rustix::fs::FallocateFlags::empty(), 0, 1 << 20).unwrap();
        let tells = !data_at_0(&p);
        // 6 MiB: a spare is reserved 4 MiB at a time, and its last part is 2 MiB
        let size = 6 << 20;
        for (fallocate, unsupported) in [(true, false), (true, true), (false, false)] {
            let d = tempfile::tempdir().unwrap();
            let mut c = cfg(d.path(), size);
            c.fallocate_spares = fallocate;
            c.prealloc_bytes_per_s = 0;
            if unsupported {
                c.failpoints.fail_at = Some("spare:fallocate");
            }
            let _log = Log::open(c).unwrap();
            let at = spare(d.path());
            let m = std::fs::metadata(&at).unwrap();
            assert_eq!(m.len(), size, "{fallocate} {unsupported}");
            assert!(
                m.blocks() * 512 >= size,
                "{fallocate} {unsupported}: {} blocks",
                m.blocks()
            );
            // (before the read below: the pages it reads in count as data)
            if tells {
                let zero_filled = !fallocate || unsupported;
                assert_eq!(
                    data_at_0(&at),
                    zero_filled,
                    "{fallocate} {unsupported}: zeros written"
                );
            }
            let zeros = std::fs::read(&at).unwrap();
            assert!(zeros.iter().all(|&b| b == 0));
        }
    }

    /// Why: a group commit over a `fallocate`d extent converts it, which journals metadata: at
    /// high throughput that is most of an fsync (the perf gate's storage group commit fell
    /// from 449.5 to 148.9 MB/s with `fallocate` the default). A log zero-fills its spares
    /// unless asked.
    #[test]
    fn a_log_zero_fills_its_spares_unless_asked() {
        assert!(!Config::new("/x").fallocate_spares);
    }

    /// Why: the space is reserved before the log needs it so that a full disk fails the roll,
    /// the start of a segment, and never a group commit within one. A reservation the disk
    /// refuses (`ENOSPC`, the failpoint `spare:full`) fails the roll: here the open's, which
    /// makes the first segment.
    #[test]
    fn a_full_disk_fails_the_roll_that_needs_a_spare() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 4 << 20);
        (c.fallocate_spares, c.failpoints.fail_at) = (true, Some("spare:full"));
        let e = Log::open(c).err().expect("refused").to_string();
        assert!(
            e.contains("segment roll") && e.contains("No space left"),
            "{e}"
        );
    }
}

#[test]
fn spares_are_filled_at_a_paced_rate_in_the_background() {
    // A spare zero-filled at full speed saturates the disk and the log's own fsyncs queue
    // behind it (p99 acks of 400 ms in bench/compare at each roll); the preallocator paces itself
    // (or reserves it, below).
    for fallocate in [false, true] {
        paced(fallocate);
    }
}

/// Why, with `fallocate`: a spare reserved at once takes its segment of disk at the open,
/// a node of 1 GiB segments 2 GiB from its start: the cluster crate's tests, three nodes each,
/// ran out of disk where the paced zeros never took more than they had written. The space is
/// reserved at the same pace.
fn paced(fallocate: bool) {
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 4 << 20);
    (c.prealloc_bytes_per_s, c.fallocate_spares) = (4 << 20, fallocate);
    let log = Log::open(c).unwrap();
    let spares = || {
        std::fs::read_dir(d.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("spare-0")
            })
            .count()
    };
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert_eq!(
        spares(),
        0,
        "{fallocate}: a 4 MiB spare at 4 MiB/s is not ready after 300 ms"
    );
    let t = std::time::Instant::now();
    while spares() == 0 && t.elapsed() < std::time::Duration::from_secs(5) {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(spares(), 1, "{fallocate}: ready within a few seconds");
    // (the open's first segment, made on its own roll, is not paced: only the background's)
    let s = log.stats();
    assert_eq!(
        (s.spares_made - s.roll_stalls, s.spares_paced),
        (1, 1),
        "{s:?}"
    );
}

fn deferred(dir: &Path, segment_size: u64, bytes: u64) -> Config {
    let mut c = cfg(dir, segment_size);
    c.flush_delay_ms = 100;
    c.flush_bytes = bytes;
    c
}

#[test]
fn deferred_flush_never_fsyncs_in_append_and_falls_due_at_once_past_the_bytes_threshold() {
    // Why: Redpanda's write caching (as market-data ingestion runs it) acks after replication and fsyncs on a
    // 100 ms / 256 KiB cadence; matching it means a group is acknowledged once written, and the
    // fsync cost is paid per threshold, not per group. Under write caching the append runs on the
    // caller's network thread under the log's lock, so the fsync is never in it: past the
    // threshold the flush is due at once and the caller's flusher runs it.
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(deferred(d.path(), 1 << 20, 64 * KB)).unwrap();
    fill(&mut log, 0, 10, 1, 1000); // ~10 KiB: under the threshold
    check_all(&log, 0, 10, 1000); // readable once written
    let due = log.flush_due().expect("unsynced data has a flush deadline");
    assert!(due > std::time::Instant::now(), "not due before the delay");
    fill(&mut log, 10, 60, 1, 1000); // past 64 KiB
    assert_eq!(log.stats().syncs, 0, "no fsync in an append");
    assert!(
        log.flush_due().unwrap() <= std::time::Instant::now(),
        "due at once past the threshold"
    );
    log.flush().unwrap();
    assert_eq!(log.stats().syncs, 1);
    assert!(log.flush_due().is_none(), "nothing left to flush");
    log.flush().unwrap();
    assert_eq!(log.stats().syncs, 1, "flushing a synced log is free");
}

#[test]
fn a_flush_run_outside_the_log_lets_appends_go_on_and_leaves_them_due() {
    // Why: the deferred fsync runs on the flusher thread without the log's lock, so the writers
    // appending meanwhile never wait for the disk; what they write during it is not covered and
    // keeps its own deadline.
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(deferred(d.path(), 1 << 20, 1 << 20)).unwrap();
    assert!(log.begin_flush().unwrap().is_none(), "nothing to flush");
    fill(&mut log, 0, 5, 1, 100);
    let f = log.begin_flush().unwrap().expect("unsynced groups");
    assert!(
        log.flush_due().is_none(),
        "the flush covers what was written"
    );
    let before = std::time::Instant::now();
    fill(&mut log, 5, 5, 1, 100); // while the fsync runs
    let r = f.sync();
    log.end_flush(f, r).unwrap();
    assert_eq!(log.stats().syncs, 1);
    let due = log.flush_due().expect("groups written during the flush");
    assert!(due >= before + std::time::Duration::from_millis(100));
    check_all(&log, 0, 10, 100);
}

#[test]
fn unsynced_bytes_stay_bounded_while_a_flush_is_out() {
    // Why: recovery tells a lost unsynced tail from interior damage by its size (the kernel writes
    // unsynced pages back in any order), so a crash must never leave more than
    // `Log::unsynced_bound` unsynced. Appends go on while the flusher's fsync runs outside the
    // log, so past twice `flush_bytes` (what that fsync covers plus as much again) an append
    // syncs itself.
    let d = tempfile::tempdir().unwrap();
    let c = deferred(d.path(), 1 << 20, 4 * KB);
    assert_eq!(
        Log::unsynced_bound(&c),
        8 * KB + icecore_storage::log::MAX_GROUP as u64
    );
    let mut log = Log::open(c).unwrap();
    fill(&mut log, 0, 5, 1, 1000); // past flush_bytes: the flush is due, the append does not sync
    assert_eq!(log.stats().syncs, 0);
    let f = log.begin_flush().unwrap().unwrap();
    fill(&mut log, 5, 2, 1, 1000); // ~7 KiB not yet synced, the fsync still out
    assert_eq!(log.stats().syncs, 0, "below twice flush_bytes");
    fill(&mut log, 7, 2, 1, 1000); // past twice flush_bytes
    assert_eq!(log.stats().syncs, 1, "the append synced the bound back");
    let r = f.sync();
    log.end_flush(f, r).unwrap();
    check_all(&log, 0, 9, 1000);
}

#[test]
fn a_failed_flush_run_outside_the_log_fences_it() {
    // Why: fsyncgate, as for a flush under the lock: whatever was acknowledged since rests on the
    // replicas, and the log must refuse everything after the failure is known.
    let d = tempfile::tempdir().unwrap();
    let mut c = deferred(d.path(), 1 << 20, 1 << 20);
    c.failpoints.fail_data_sync_after = Some(0);
    let mut log = Log::open(c).unwrap();
    fill(&mut log, 0, 2, 1, 100);
    let f = log.begin_flush().unwrap().unwrap();
    let r = f.sync();
    assert!(r.is_err());
    fill(&mut log, 2, 1, 1, 100); // not known yet
    assert!(matches!(log.end_flush(f, r), Err(Error::Fatal(_))));
    assert!(log.is_fenced());
    let m = meta(3);
    assert!(log.append(&[(m, &payload(3, 100)[..])]).is_err());
    assert!(matches!(log.begin_flush(), Err(Error::Fatal(_))));
}

#[test]
fn a_roll_while_a_flush_is_out_syncs_the_segment_it_seals() {
    // Why: the flush outside the lock may still be running (or fail) when a writer rolls; the
    // roll cannot count on it, and a sealed segment is never written again.
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(deferred(d.path(), 64 * KB, 1 << 30)).unwrap();
    fill(&mut log, 0, 40, 1, 1000);
    let f = log.begin_flush().unwrap().unwrap();
    assert_eq!(log.stats().segments, 1);
    let big = payload(40, 30_000); // does not fit: rolls
    log.append(&[(meta(40), &big[..])]).unwrap();
    assert_eq!(log.stats().segments, 2);
    assert_eq!(
        log.stats().syncs,
        1,
        "the roll synced the segment it sealed"
    );
    let r = f.sync();
    log.end_flush(f, r).unwrap();
    assert_eq!(log.stats().syncs, 2);
}

#[test]
fn deferred_flush_keeps_written_groups_across_a_process_crash() {
    // Why: an unsynced group is in the page cache; a process crash (not a power loss) loses nothing.
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(deferred(d.path(), 1 << 20, 1 << 20)).unwrap();
        fill(&mut log, 0, 20, 2, 300);
        assert_eq!(log.stats().syncs, 0);
    }
    let log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    assert_eq!(log.next_lsn(), 40);
    check_all(&log, 0, 40, 300);
}

#[test]
fn a_roll_syncs_the_segment_it_seals() {
    // Why: a sealed segment is never written again, so nothing would ever flush its unsynced tail.
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(deferred(d.path(), 64 * KB, 1 << 30)).unwrap();
    fill(&mut log, 0, 200, 1, 1000); // ~3 segments
    assert!(log.stats().segments >= 3);
    assert!(
        log.stats().syncs >= log.stats().segments as u64 - 1,
        "each sealed segment synced"
    );
}

#[test]
fn a_failed_deferred_flush_fences_the_log() {
    // Why: fsyncgate: after a failed fsync the page cache may have dropped the data; acking more on
    // top of it would hide the loss.
    let d = tempfile::tempdir().unwrap();
    let mut c = deferred(d.path(), 1 << 20, 1 << 20);
    c.failpoints.fail_data_sync_after = Some(0);
    let mut log = Log::open(c).unwrap();
    fill(&mut log, 0, 2, 1, 100);
    assert!(matches!(log.flush(), Err(Error::Fatal(_))));
    assert!(log.is_fenced());
    let m = meta(2);
    assert!(log.append(&[(m, &payload(2, 100)[..])]).is_err());
}

#[test]
fn at_its_retention_budget_the_log_reuses_recycled_segments_instead_of_zero_filling() {
    // Why: once retention recycles a segment per roll, a zero-filled spare made meanwhile is
    // deleted unused: the preallocator wrote a whole segment of zeros for nothing (11% of a
    // broker's CPU at 100 MB/s). It must wait for the recycle instead.
    let d = tempfile::tempdir().unwrap();
    let seg = 64 * KB;
    let mut c = cfg(d.path(), seg);
    c.prealloc_bytes_per_s = 0;
    let mut log = Log::open(c).unwrap();
    let mut i = 0;
    for _ in 0..10 {
        i += fill(&mut log, i, 30, 2, 1000); // ~1 segment per round
        log.retain(Some(3 * seg), None).unwrap();
    }
    assert!(log.stats().recycled > 0, "{:?}", log.stats());
    let (made, stalls) = (log.stats().spares_made, log.stats().roll_stalls);
    for _ in 0..20 {
        i += fill(&mut log, i, 30, 2, 1000);
        log.retain(Some(3 * seg), None).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let s = log.stats();
    assert_eq!(
        s.spares_made, made,
        "zero-filled spares at steady state: {s:?}"
    );
    assert_eq!(
        s.roll_stalls, stalls,
        "every roll found a recycled segment: {s:?}"
    );
}

#[test]
fn a_log_says_whether_a_roll_would_find_a_spare() {
    // Why: a roll with no spare zero-fills a segment on the write path. A caller that need not
    // roll (the node's early seal) asks first, and must be told the truth: no spare while the
    // preallocator is behind, one once it has caught up, and always for a log that keeps none.
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * KB);
    c.prealloc_bytes_per_s = 1; // a spare takes hours
    let mut log = Log::open(c).unwrap();
    let mut i = 0;
    for _ in 0..3 {
        if !log.spare_ready() {
            break;
        }
        i += fill(&mut log, i, 2, 1, 100);
        assert!(log.seal_active().unwrap());
    }
    assert!(!log.spare_ready(), "{:?}", log.stats());
    drop(log);
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * KB);
    c.prealloc_bytes_per_s = 0;
    let mut log = Log::open(c).unwrap();
    let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !log.spare_ready() {
        assert!(std::time::Instant::now() < end, "no spare was made");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let hits = log.stats().spare_hits;
    fill(&mut log, 0, 2, 1, 100);
    assert!(log.seal_active().unwrap());
    assert_eq!(log.stats().spare_hits, hits + 1, "the roll took the spare");
    drop(log);
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * KB);
    c.spares = 0;
    assert!(Log::open(c).unwrap().spare_ready(), "a log that keeps none");
}

#[test]
fn a_log_closes_at_once_though_its_preallocator_is_pacing_a_spare() {
    // Why: closing a log waits for its preallocator, which sleeps between the chunks of a
    // spare to keep to its rate. At a low rate that sleep is long (a chunk over the rate), and
    // a node's stop, or a test's, waited it out: the sleep must end when the log closes.
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * KB);
    c.prealloc_bytes_per_s = 1; // the first chunk's pause is hours
    let mut log = Log::open(c).unwrap();
    // (use up whatever spare the log opened with, so that the preallocator is making one)
    let mut i = 0;
    let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while log.spare_ready() || log.stats().spares_made == 0 {
        if log.spare_ready() {
            i += fill(&mut log, i, 2, 1, 100);
            assert!(log.seal_active().unwrap());
        }
        assert!(std::time::Instant::now() < end, "{:?}", log.stats());
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    std::thread::sleep(std::time::Duration::from_millis(100));
    let (closed, done) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(log);
        let _ = closed.send(());
    });
    assert!(
        done.recv_timeout(std::time::Duration::from_secs(5)).is_ok(),
        "the log did not close"
    );
}

#[test]
fn a_growing_log_keeps_a_zero_filled_spare_ready() {
    // Why: before retention recycles anything, a roll without a spare fills one on the write path.
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * KB);
    c.prealloc_bytes_per_s = 0;
    let mut log = Log::open(c).unwrap();
    for k in 0..5u64 {
        // the preallocator runs on its own thread: wait for its spare (the first one too), not a
        // fixed time a loaded runner may not give it
        let t = std::time::Instant::now();
        while log.stats().spares_ready == 0 && t.elapsed() < std::time::Duration::from_secs(10) {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        fill(&mut log, k * 60, 30, 2, 1000);
    }
    let s = log.stats();
    assert!(s.spares_made >= 4, "{s:?}");
    // only the first segment, made at open before any spare exists
    assert!(s.roll_stalls <= 1, "{s:?}");
}

#[test]
fn a_spare_gone_since_the_directory_was_listed_is_skipped_but_other_errors_stop_the_open() {
    // A closing log's paced preallocator can rename or remove a spare while the next open lists
    // the directory (a quick restart in one process). A dangling link stands in for a spare
    // listed and then gone; a link loop for a spare that cannot be examined at all.
    let d = tempfile::tempdir().unwrap();
    drop(Log::open(cfg(d.path(), 1 << 20)).unwrap());
    let link = d.path().join("spare-00000099.log");
    std::os::unix::fs::symlink(d.path().join("gone"), &link).unwrap();
    let mut log = Log::open(cfg(d.path(), 1 << 20)).unwrap();
    log.append(&[(meta(0), &b"x"[..])]).unwrap();
    drop(log);
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&link, &link).unwrap();
    assert!(
        Log::open(cfg(d.path(), 1 << 20)).is_err(),
        "not a vanished spare"
    );
}

fn spare_files(dir: &Path) -> Vec<std::fs::Metadata> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.file_name().to_string_lossy().starts_with("spare-0"))
        .map(|e| e.metadata().unwrap())
        .collect()
}

#[test]
fn an_unpaced_spare_is_ready_at_once_and_exactly_a_segment_long() {
    // rate 0 turns pacing off; a spare becomes a segment, so it is a segment's size, also when
    // that is not a whole number of fill chunks
    let d = tempfile::tempdir().unwrap();
    let size = (4 << 20) + (1 << 19);
    let mut c = cfg(d.path(), size);
    c.prealloc_bytes_per_s = 0;
    let _log = Log::open(c).unwrap();
    let t = std::time::Instant::now();
    while spare_files(d.path()).is_empty() && t.elapsed() < std::time::Duration::from_secs(5) {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let s = spare_files(d.path());
    assert_eq!(s.len(), 1, "ready within seconds");
    assert_eq!(s[0].len(), size);
}

#[test]
fn a_roll_that_finds_no_spare_fills_one_at_full_speed() {
    // the append path waits for this spare: pacing it would stall writes for seconds (said by
    // the stats, not a wall-clock bound: 80 group commits took 37 s on a CI runner's disk)
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 4 << 20);
    c.spares = 0; // nothing prepared: every segment is made when it is needed
    c.prealloc_bytes_per_s = 1 << 20; // a paced 4 MiB spare would take 4 s
    let mut log = Log::open(c).unwrap();
    let rec = vec![1u8; 64 << 10];
    for i in 0..80 {
        log.append(&[(meta(i), &rec[..])]).unwrap(); // 5 MiB: one roll
    }
    let s = log.stats();
    assert!(s.segments >= 2 && s.roll_stalls >= 1, "{s:?}");
    assert_eq!(s.spares_paced, 0, "{s:?}");
}

#[test]
fn the_deferred_flush_is_due_its_delay_after_the_first_unsynced_write() {
    // the ack-before-fsync window is bounded by flush_delay_ms: never longer, and not shorter
    // (an earlier flush would pay the fsync per group that write caching exists to avoid)
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(deferred(d.path(), 1 << 20, 1 << 20)).unwrap();
    let before = std::time::Instant::now();
    fill(&mut log, 0, 1, 1, 100);
    let after = std::time::Instant::now();
    let due = log.flush_due().unwrap();
    let delay = std::time::Duration::from_millis(100);
    assert!(due >= before + delay && due <= after + delay);
}

#[test]
fn at_its_retention_budget_the_preallocator_waits_out_recycles_and_still_stops_promptly() {
    // Why: a zero-filled spare made while recycles keep the pool full is deleted unused, also
    // once the preallocator's recycle wait (5 s) has run out; and a closing log must not sit out
    // that wait.
    let d = tempfile::tempdir().unwrap();
    let seg = 64 * KB;
    let mut c = cfg(d.path(), seg);
    c.prealloc_bytes_per_s = 0;
    let mut log = Log::open(c).unwrap();
    let mut i = 0;
    for _ in 0..10 {
        i += fill(&mut log, i, 30, 2, 1000);
        log.retain(Some(3 * seg), None).unwrap();
    }
    // rolls take every spare: the preallocator waits for a recycle
    let drain = |log: &mut Log, i: &mut u64| {
        while !spare_files(d.path()).is_empty() {
            *i += fill(log, *i, 5, 1, 1000);
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    drain(&mut log, &mut i);
    let made = log.stats().spares_made;
    // exactly one recycle fills the pool to its target
    log.retain(Some(log.stats().log_bytes - seg / 2), None)
        .unwrap();
    assert_eq!(spare_files(d.path()).len(), 1);
    std::thread::sleep(std::time::Duration::from_millis(5_500));
    assert_eq!(log.stats().spares_made, made, "{:?}", log.stats());
    drain(&mut log, &mut i);
    let t = std::time::Instant::now();
    drop(log);
    assert!(
        t.elapsed() < std::time::Duration::from_secs(2),
        "{:?}",
        t.elapsed()
    );
}

#[test]
fn a_spare_of_the_right_size_is_reused_after_a_restart() {
    // a restart must not throw away a ready spare and zero-fill another
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 1 << 20);
    c.prealloc_bytes_per_s = 0;
    let names = || -> Vec<String> {
        std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|n| n.starts_with("spare-0"))
            .collect()
    };
    {
        let _log = Log::open(c.clone()).unwrap();
        let t = std::time::Instant::now();
        while names().is_empty() && t.elapsed() < std::time::Duration::from_secs(5) {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
    let before = names();
    assert_eq!(before.len(), 1);
    let _log = Log::open(c).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert_eq!(names(), before, "the same spare, not a new one");
}

#[test]
fn spare_names_keep_counting_up_across_a_restart() {
    // a name below one already on disk could be reused and its rename overwrite a pooled spare
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 64 * 1024);
    c.prealloc_bytes_per_s = 0;
    let numbers = || -> Vec<u64> {
        let mut v: Vec<u64> = std::fs::read_dir(d.path())
            .unwrap()
            .filter_map(|e| {
                let n = e.unwrap().file_name().to_string_lossy().to_string();
                n.strip_prefix("spare-")?.strip_suffix(".log")?.parse().ok()
            })
            .collect();
        v.sort();
        v
    };
    let wait = |want: usize| {
        let t = std::time::Instant::now();
        while numbers().len() < want && t.elapsed() < std::time::Duration::from_secs(5) {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    };
    {
        let _log = Log::open(c.clone()).unwrap();
        wait(1);
    }
    let old = numbers();
    assert_eq!(old.len(), 1);
    let mut log = Log::open(c).unwrap();
    fill(&mut log, 0, 40, 2, 1000); // ~80 KiB: a roll takes the old spare
    std::thread::sleep(std::time::Duration::from_millis(100));
    wait(1);
    let new = numbers();
    assert!(
        !new.is_empty() && new.iter().all(|&n| n > old[0]),
        "{old:?} then {new:?}"
    );
}

#[test]
fn sealed_segments_serve_each_keys_records_from_their_index_file() {
    // Why: the node looks up a writer log's older batches here (one read of that key's run in a
    // segment's index file) instead of holding every record's index entry in RAM. The answer
    // must match the records exactly, survive a restart, and drop with the segment.
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    fill(&mut log, 0, 300, 1, 1000);
    let keys: Vec<Vec<u8>> = (0..3).map(|i| format!("log-{i}").into_bytes()).collect();
    let check = |log: &Log| {
        let r = log.reader();
        let sealed = r.sealed();
        assert!(sealed.len() >= 3, "{sealed:?}");
        assert_eq!(sealed[0].0, log.first_lsn());
        for w in sealed.windows(2) {
            assert_eq!(w[0].1, w[1].0, "contiguous");
        }
        let active = sealed.last().unwrap().1;
        assert!(active < log.next_lsn(), "the active segment is not sealed");
        for &(base, end) in &sealed {
            let all = r.entries(base, (end - base) as usize).unwrap();
            for key in &keys {
                let got = r.by_key(base, key).unwrap();
                let want: Vec<_> = all.iter().filter(|e| &e.meta.key == key).collect();
                assert!(!got.is_empty());
                assert_eq!(got.len(), want.len());
                for (g, w) in got.iter().zip(want) {
                    assert_eq!(
                        (g.lsn, g.segment, g.offset, g.payload_len, &g.meta),
                        (w.lsn, w.segment, w.offset, w.payload_len, &w.meta)
                    );
                }
            }
            assert!(r.by_key(base, b"log-9").unwrap().is_empty(), "no such key");
            assert!(
                r.by_key(base + 1, &keys[0]).unwrap().is_empty(),
                "not a segment"
            );
        }
        assert!(
            r.by_key(active, &keys[0]).unwrap().is_empty(),
            "the active one"
        );
        sealed
    };
    let sealed = check(&log);
    drop(log);
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    assert_eq!(log.stats().index_rebuilds, 0);
    assert_eq!(check(&log), sealed, "after a restart, from the files");
    let floor = log.retain(Some(4 * 64 * KB), None).unwrap();
    assert!(floor > sealed[0].0);
    let r = log.reader();
    assert!(
        r.by_key(sealed[0].0, &keys[0]).unwrap().is_empty(),
        "dropped"
    );
    assert_eq!(r.sealed()[0].0, floor);
}

#[test]
fn an_index_file_of_the_old_format_is_rebuilt() {
    // the index format is versioned: version 1 files (entries held in RAM, no by-key section)
    // are not misread, their segments are rescanned
    let d = tempfile::tempdir().unwrap();
    {
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 100, 2, 1000);
    }
    let idx = segment_files(d.path())[0].with_extension("idx");
    rewrite_index(&idx, |b| b[4..8].copy_from_slice(&1u32.to_le_bytes()));
    let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    assert_eq!(log.stats().index_rebuilds, 1);
    check_all(&log, 0, 200, 1000);
    let base = log.reader().sealed()[0].0;
    assert_eq!(log.reader().by_key(base, b"log-1").unwrap()[0].lsn, 1);
}

#[test]
fn a_record_stays_readable_while_its_segment_is_sealed() {
    // Why: a roll seals the previous segment (its index moves from RAM to its file) while
    // readers read it. A read racing the seal must still find the record: a `None` for a
    // durable record makes a consumer skip it
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path(), 16 * KB);
    c.tail_cache_bytes = 0;
    let mut log = Log::open(c).unwrap();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let (r, done) = (log.reader(), done.clone());
            std::thread::spawn(move || {
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    let n = r.next_lsn();
                    if n > 0 {
                        assert!(r.read(n - 1).unwrap().is_some(), "lsn {} missing", n - 1);
                    }
                }
            })
        })
        .collect();
    fill(&mut log, 0, 5_000, 1, 300);
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    for t in readers {
        t.join().unwrap();
    }
}

/// A power loss under write caching, at the code: `SegmentLog`'s writeback in any order
/// (spec/README.md, "the SegmentLog model"), which `scan`'s unsynced bound keeps.
mod props_caching_crash {
    use super::*;
    use proptest::prelude::*;

    const SECTOR: u64 = 512;

    /// Why: recovery tells a lost unsynced tail (dropped) from damage (refused) by whether
    /// anything of the segment's generation is written past the damage plus the unsynced
    /// bound. With `flush_bytes` of 24 MiB or more that bound passes the 80 MiB a torn group
    /// can span, and the scan stopped there: synced records past it went unseen and the log
    /// opened without them, after an fsync had covered them. Whatever the bound, a record
    /// past it fails closed and one within it is a tail; with a record between or not.
    #[test]
    fn the_unsynced_bound_holds_past_the_window_a_torn_group_spans() {
        for flush_bytes in [4096, 40 << 20] {
            for (between, past, opens) in [(true, 0u64, true), (true, 8, false), (false, 8, false)]
            {
                let d = tempfile::tempdir().unwrap();
                let c = || deferred(d.path(), 256 << 20, flush_bytes);
                {
                    let mut log = Log::open(c()).unwrap();
                    fill(&mut log, 0, 2, 1, 100);
                    log.flush().unwrap();
                }
                let (active, generation, lsn, x) = active_end(d.path());
                let mut torn = vec![];
                record::encode(&mut torn, generation, x, lsn, &meta(lsn), &[1; 100]);
                torn[80] ^= 0xff;
                patch(&active, x, &torn);
                let bound = Log::unsynced_bound(&c());
                let last = x + bound - record::HEADER.next_multiple_of(8) as u64 + past;
                let at = [(x + 1024, lsn + 1), (last, lsn + 2)];
                for &(at, l) in &at[usize::from(!between)..] {
                    let mut r = vec![];
                    record::encode(&mut r, generation, at, l, &meta(l), &[2; 100]);
                    patch(&active, at, &r);
                }
                let case = format!("flush_bytes {flush_bytes}, between {between}, {past} past");
                match Log::open(c()) {
                    Ok(log) => {
                        assert!(opens, "{case}: must fail closed");
                        assert_eq!(log.next_lsn(), 2, "{case}: the unsynced tail is dropped");
                    }
                    Err(Error::Corrupt(msg)) => assert!(!opens, "{case}: within the bound: {msg}"),
                    Err(e) => panic!("{case}: wrong error: {e}"),
                }
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        /// Why: under write caching a group is acknowledged before its fsync, on the replicas'
        /// copies ("ack means durable", its one exception), and the kernel writes the
        /// unsynced groups' sectors back in any order. A power loss then keeps any subset of
        /// them. The node must come back with everything an fsync covered and a prefix of what
        /// followed, each record as written, and not refuse to start (repair brings the rest);
        /// the remains it dropped must not come back after the next, shorter write.
        #[test]
        fn a_power_loss_keeps_what_was_synced_and_a_prefix_of_the_rest(
            groups in proptest::collection::vec((1u64..4, any::<bool>()), 1..40),
            size in 50usize..1500,
            small_segments in any::<bool>(),
            flush_kb in 1u64..8,
            kept in proptest::collection::vec(any::<bool>(), 1..256),
        ) {
            let d = tempfile::tempdir().unwrap();
            let segment = if small_segments { 64 * KB } else { 1 << 20 };
            let c = || deferred(d.path(), segment, flush_kb * KB);
            let (written, synced);
            {
                let mut log = Log::open(c()).unwrap();
                let (mut n, mut s, mut syncs) = (0, 0, log.stats().syncs);
                for (per, flush) in groups {
                    n += fill(&mut log, n, 1, per, size);
                    if flush {
                        log.flush().unwrap();
                    }
                    // (an fsync, ours or the log's own past twice `flush_bytes` or at a roll,
                    // covers every byte of the active segment written before it)
                    if log.stats().syncs != syncs {
                        (s, syncs) = (n, log.stats().syncs);
                    }
                }
                written = n;
                synced = s;
                if synced < written {
                    let r = log.reader();
                    let first = &r.entries(synced, 1).unwrap()[0];
                    let last = &r.entries(written - 1, 1).unwrap()[0];
                    prop_assert_eq!(first.segment, last.segment, "a roll syncs what it seals");
                    let end = last.offset + record::HEADER as u64 + last.meta.key.len() as u64 + size as u64;
                    prop_assert!(end - first.offset <= Log::unsynced_bound(&c()));
                    // each sector holding unsynced bytes reached disk, or kept what it had at
                    // the last fsync: the synced bytes before `first.offset`, zeroes after
                    let active = segment_files(d.path()).pop().unwrap();
                    let mut sector = first.offset / SECTOR * SECTOR;
                    let mut i = 0;
                    while sector < end {
                        let from = sector.max(first.offset);
                        let to = (sector + SECTOR).min(end);
                        if !kept[i % kept.len()] {
                            patch(&active, from, &vec![0u8; (to - from) as usize]);
                        }
                        sector += SECTOR;
                        i += 1;
                    }
                }
            }
            let mut log = Log::open(c()).map_err(|e| TestCaseError::fail(format!("refused to start: {e}")))?;
            let k = log.next_lsn();
            prop_assert!(synced <= k && k <= written, "kept {} of {} written, {} synced", k, written, synced);
            if kept.iter().all(|&b| b) {
                prop_assert_eq!(k, written, "nothing lost: everything is kept");
            }
            check_all(&log, 0, k, size);
            // the next write is shorter than what was dropped: none of it may follow it
            fill(&mut log, k, 1, 1, 10);
            log.flush().unwrap();
            drop(log);
            let log = Log::open(c()).unwrap();
            prop_assert_eq!(log.next_lsn(), k + 1);
            check_all(&log, 0, k, size);
        }
    }
}

/// Appends `groups` groups of `per` records without asking for a sync; returns the offset of
/// the first record.
fn unsynced_groups(log: &mut Log, start: u64, groups: u64, per: u64, size: usize) -> u64 {
    fill(log, start, groups, per, size);
    log.reader().entries(start, 1).unwrap()[0].offset
}

#[test]
fn a_power_loss_under_write_caching_drops_the_unsynced_tail_whatever_reached_disk() {
    // Why: with write caching (as market-data ingestion runs it) several groups are unsynced at once and
    // the kernel writes their pages back in any order, so a power loss can keep a later group and
    // lose an earlier one. None of them was relied on locally (acks rested on the replicas), so
    // the node must come back with its synced prefix and repair the rest, not refuse to start.
    // Found by crates/models/src/storage.rs (MC_caching_unfixed).
    let d = tempfile::tempdir().unwrap();
    let c = || deferred(d.path(), 1 << 20, 1 << 20);
    let lost;
    {
        let mut log = Log::open(c()).unwrap();
        fill(&mut log, 0, 4, 2, 300);
        log.flush().unwrap();
        lost = unsynced_groups(&mut log, 8, 3, 2, 300);
        assert_eq!(log.stats().syncs, 1, "groups 8.. are unsynced");
    }
    // the first unsynced group never reached disk; the two after it did
    let active = segment_files(d.path()).pop().unwrap();
    patch(&active, lost, &[0u8; 64]);
    let mut log = Log::open(c()).unwrap();
    assert_eq!(
        log.next_lsn(),
        8,
        "the synced prefix, nothing after the hole"
    );
    check_all(&log, 0, 8, 300);
    // the dropped groups' records were zeroed: a shorter write cannot be followed by them
    fill(&mut log, 8, 1, 1, 10);
    log.flush().unwrap();
    drop(log);
    assert_eq!(Log::open(c()).unwrap().next_lsn(), 9);
}

#[test]
fn under_write_caching_damage_before_more_than_the_unsynced_bound_still_fails_closed() {
    // Why: at most flush_bytes plus one group (MAX_GROUP) can be unsynced, so a hole followed by
    // more than that was synced: damage, not a lost tail. Dropping it would discard data the
    // log had made durable.
    let d = tempfile::tempdir().unwrap();
    let c = || deferred(d.path(), 64 << 20, 64 * KB);
    let early;
    {
        let mut log = Log::open(c()).unwrap();
        fill(&mut log, 0, 4, 1, 300);
        early = log.reader().entries(1, 1).unwrap()[0].offset;
        // past MAX_GROUP + flush_bytes of synced groups after the damage
        let big = (record::MAX_RECORD - 4096) as u64;
        let n = (icecore_storage::log::MAX_GROUP as u64 + 64 * KB) / big + 2;
        for i in 0..n {
            let m = meta(4 + i);
            log.append(&[(m, &vec![7u8; big as usize][..])]).unwrap();
        }
        log.flush().unwrap();
    }
    let active = segment_files(d.path()).pop().unwrap();
    patch(&active, early + record::HEADER as u64 + 3, &[0x5A]);
    match Log::open(c()) {
        Err(Error::Corrupt(msg)) => assert!(msg.contains("later"), "{msg}"),
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened a log with interior damage"),
    }
}

#[test]
fn under_write_caching_the_unsynced_bound_is_exact_to_the_last_record_written() {
    // Why: the bound decides between dropping an unsynced tail and failing closed on damage; a
    // record that ends past x + Log::unsynced_bound was written after an fsync covered x.
    // Two later records: the second, found by stepping over the first, decides.
    for (past, opens) in [(0u64, true), (8, false)] {
        let d = tempfile::tempdir().unwrap();
        let c = || deferred(d.path(), 64 << 20, 4096);
        {
            let mut log = Log::open(c()).unwrap();
            fill(&mut log, 0, 2, 1, 100);
            log.flush().unwrap();
        }
        let (active, generation, lsn, x) = active_end(d.path());
        let mut torn = vec![];
        record::encode(&mut torn, generation, x, lsn, &meta(lsn), &[1; 100]);
        torn[80] ^= 0xff;
        patch(&active, x, &torn);
        let bound = Log::unsynced_bound(&c());
        let first = x + 1024;
        // (records start 8-byte aligned)
        let second = x + bound - record::HEADER.next_multiple_of(8) as u64 + past;
        for (at, l) in [(first, lsn + 1), (second, lsn + 2)] {
            let mut r = vec![];
            record::encode(&mut r, generation, at, l, &meta(l), &[2; 100]);
            patch(&active, at, &r);
        }
        match Log::open(c()) {
            Ok(log) => {
                assert!(opens, "{past} bytes past the bound must fail closed");
                assert_eq!(log.next_lsn(), 2, "the unsynced tail is dropped");
            }
            Err(Error::Corrupt(msg)) => assert!(!opens, "within the bound: {msg}"),
            Err(e) => panic!("wrong error: {e}"),
        }
    }
}

#[test]
fn retention_names_the_segments_it_would_drop_and_drops_up_to_a_boundary() {
    // Why: a node copies forward what its streams still retain from exactly the segments the
    // cap drops, then drops those and no more: what it is told must be what retention does.
    let d = tempfile::tempdir().unwrap();
    let seg = 64 * KB;
    let mut log = Log::open(cfg(d.path(), seg)).unwrap();
    fill(&mut log, 0, 150, 2, 1000);
    let total = log.stats().log_bytes;
    let (segs, t) = log.segments();
    assert_eq!(t, total);
    assert_eq!(
        segs.len() + 1,
        log.stats().segments,
        "all but the active one"
    );
    let gone = &segs[..log.retirable(Some(3 * seg), None)];
    assert!(gone.len() >= 2, "{gone:?}");
    let freed: u64 = gone.iter().map(|s| s.bytes).sum();
    assert!(total - freed <= 3 * seg && total - freed + gone.last().unwrap().bytes > 3 * seg);
    let sealed = log.reader().sealed();
    assert_eq!(sealed.len(), segs.len());
    for (s, (base, end)) in segs.iter().zip(&sealed) {
        assert_eq!((s.base, s.end), (*base, *end));
        assert_eq!(s.max_time, 1_000 + end - 1, "time_ms of its newest record");
    }
    // age: only segments whose newest record is older than the limit
    assert_eq!(log.retirable(None, Some(1_000 + sealed[1].1)), 2);
    assert_eq!(log.retirable(None, None), 0);
    // the first one only, whatever the cap says
    let floor = log.drop_until(gone[0].end).unwrap();
    assert_eq!(floor, gone[0].end);
    assert_eq!(log.stats().log_bytes, total - gone[0].bytes);
    assert!(log.reader().read(floor - 1).unwrap().is_none());
    check_all(&log, floor, 300, 1000);
    assert_eq!(
        log.drop_until(floor).unwrap(),
        floor,
        "nothing below it is left"
    );
    assert_eq!(
        log.retain(Some(3 * seg), None).unwrap(),
        gone.last().unwrap().end
    );
    // the active segment is never dropped
    let next = log.next_lsn();
    let floor = log.drop_until(next).unwrap();
    assert!(floor < next && log.reader().read(next - 1).unwrap().is_some());
}

#[test]
fn a_crash_while_retention_drops_segments_keeps_the_log_consistent() {
    // Why: the cleaner deletes a segment only after copying what streams retain from it; a
    // crash before the manifest names the drop keeps the old copy, one after keeps the new.
    for (step, dropped) in [
        ("retain:before_manifest", false),
        ("retain:after_manifest", true),
    ] {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.failpoints.fail_at = Some(step);
        let mut log = Log::open(c).unwrap();
        fill(&mut log, 0, 150, 2, 1000);
        let end = log.reader().sealed()[0].1;
        assert!(
            matches!(log.drop_until(end), Err(Error::Fatal(_))),
            "{step}"
        );
        assert!(log.is_fenced(), "{step}");
        drop(log);
        let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        let first = if dropped { end } else { 0 };
        assert_eq!(log.first_lsn(), first, "{step}");
        check_all(&log, first, 300, 1000);
    }
}

#[test]
fn a_record_s_append_time_is_read_from_its_index() {
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
    fill(&mut log, 0, 150, 2, 1000);
    let r = log.reader();
    for lsn in [0, 1, 150, 299] {
        assert_eq!(r.time_ms(lsn).unwrap(), Some(1_000 + lsn), "lsn {lsn}");
    }
    assert_eq!(r.time_ms(300).unwrap(), None, "not written");
    log.retain(Some(3 * 64 * KB), None).unwrap();
    assert_eq!(r.time_ms(0).unwrap(), None, "dropped");
}

/// Model-based test: random appends, flushes, retention by size and age, cache drops, lost
/// index files and reopens against a list of records. After every step every read API
/// (`read`, `entries`, `sealed`, `by_key`) agrees with the model.
mod model {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// records of (key 0..3, payload bytes), time step
        Append(Vec<(u8, usize)>, u64),
        Flush,
        RetainBytes(u64),
        RetainAge(u64),
        ClearCache,
        /// drop one sealed segment's index file, then reopen
        LoseIndex(prop::sample::Index),
        Reopen,
        /// the active segment is sealed before it is full (`Log::seal_active`)
        Seal,
        /// `Seal` with the index write held: the log is checked before it is written
        SealHeld,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let rec = (0u8..3, 0usize..1500);
        prop::collection::vec(
            prop_oneof![
                8 => (prop::collection::vec(rec, 1..4), 0u64..50).prop_map(|(r, t)| Op::Append(r, t)),
                1 => Just(Op::Flush),
                1 => (8u64..64).prop_map(|k| Op::RetainBytes(k * KB)),
                1 => (0u64..2000).prop_map(Op::RetainAge),
                1 => Just(Op::ClearCache),
                1 => any::<prop::sample::Index>().prop_map(Op::LoseIndex),
                1 => Just(Op::Reopen),
                2 => Just(Op::Seal),
                1 => Just(Op::SealHeld),
            ],
            1..40,
        )
    }

    struct Model {
        recs: Vec<(Meta, Vec<u8>)>,
        first: u64,
        time: u64,
    }

    fn check(log: &Log, m: &Model) -> Result<(), TestCaseError> {
        let r = log.reader();
        prop_assert_eq!(log.next_lsn(), m.recs.len() as u64);
        prop_assert_eq!(log.first_lsn(), m.first);
        let newest = m.recs[m.first as usize..].iter().map(|r| r.0.time_ms).max();
        prop_assert_eq!(
            log.max_time(),
            newest.unwrap_or(0),
            "the newest append time in the log"
        );
        // a scrub's read (past the tail cache) reads what a read does, and nothing past the end
        let disk = |l: u64| r.read_disk(l).unwrap().map(|x| (x.meta, x.payload));
        prop_assert_eq!(disk(m.recs.len() as u64), None);
        for (l, (meta, p)) in m.recs.iter().enumerate() {
            let got = r.read(l as u64).unwrap();
            prop_assert_eq!(disk(l as u64), got.clone().map(|x| (x.meta, x.payload)));
            let time = r.time_ms(l as u64).unwrap();
            if (l as u64) < m.first {
                prop_assert!(got.is_none(), "lsn {} below the floor", l);
                prop_assert_eq!(time, None);
                continue;
            }
            prop_assert_eq!(time, Some(meta.time_ms));
            let got = got.unwrap();
            prop_assert_eq!(&got.meta, meta);
            prop_assert_eq!(&got.payload[..], &p[..]);
        }
        let all = r.entries(0, usize::MAX).unwrap();
        let want: Vec<u64> = (m.first..m.recs.len() as u64).collect();
        prop_assert_eq!(all.iter().map(|e| e.lsn).collect::<Vec<_>>(), want);
        for e in &all {
            prop_assert_eq!(&e.meta, &m.recs[e.lsn as usize].0);
        }
        // the sealed segments tile the log from its floor, and each one's by-key lookup holds
        // exactly its records of that key, by first_seq
        let mut at = m.first;
        for (base, end) in r.sealed() {
            prop_assert_eq!(base, at);
            prop_assert!(end > base && end <= m.recs.len() as u64);
            for k in 0u8..4 {
                let key = format!("k{k}").into_bytes();
                let got: Vec<u64> = r
                    .by_key(base, &key)
                    .unwrap()
                    .iter()
                    .map(|e| e.lsn)
                    .collect();
                let mut want: Vec<u64> = (base..end)
                    .filter(|&l| m.recs[l as usize].0.key == key)
                    .collect();
                want.sort_by_key(|&l| (m.recs[l as usize].0.first_seq, l));
                prop_assert_eq!(got, want, "segment {} key {}", base, k);
            }
            at = end;
        }
        prop_assert!(
            r.by_key(at, b"k0").unwrap().is_empty(),
            "the active segment has no index"
        );
        let active: usize = (m.recs[at.max(m.first) as usize..].iter())
            .map(|(meta, p)| icecore_storage::record::encoded_len(meta.key.len(), p.len()))
            .sum();
        prop_assert_eq!(
            log.active_bytes(),
            active as u64,
            "what the active segment holds"
        );
        Ok(())
    }

    fn run(caching: bool, ops: Vec<Op>) -> Result<(), TestCaseError> {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 16 * KB);
        c.tail_cache_bytes = 8 * KB as usize;
        let hold = std::sync::Arc::new(std::sync::Mutex::new(()));
        c.failpoints.hold_index = Some(hold.clone());
        if caching {
            c.flush_delay_ms = 1_000;
            c.flush_bytes = 4 * KB;
        }
        let mut log = Log::open(c.clone()).unwrap();
        let mut m = Model {
            recs: vec![],
            first: 0,
            time: 1_000,
        };
        for op in ops {
            match op {
                Op::Append(rs, dt) => {
                    m.time += dt;
                    let items: Vec<(Meta, Vec<u8>)> = rs
                        .iter()
                        .map(|&(k, n)| {
                            let i = m.recs.len() as u64;
                            // first_seq descends within a key so by_key's order is not LSN order
                            let meta = Meta {
                                key: format!("k{k}").into_bytes(),
                                first_seq: u64::MAX - i,
                                count: 1,
                                tag: i,
                                time_ms: m.time,
                                accept_ms: m.time,
                            };
                            (meta, payload(i, n))
                        })
                        .collect();
                    let refs: Vec<(Meta, &[u8])> =
                        items.iter().map(|(a, p)| (a.clone(), &p[..])).collect();
                    let first = log.append(&refs).unwrap();
                    prop_assert_eq!(first, m.recs.len() as u64);
                    m.recs.extend(items);
                }
                Op::Flush => log.flush().unwrap(),
                Op::RetainBytes(max) => {
                    let sealed = log.reader().sealed();
                    let floor = log.retain(Some(max), None).unwrap();
                    prop_assert!(floor >= m.first);
                    prop_assert!(
                        floor == m.first || sealed.iter().any(|s| s.1 == floor),
                        "the floor moves to a segment boundary"
                    );
                    let left = log.reader().sealed();
                    prop_assert!(
                        left.is_empty() || log.stats().log_bytes <= max,
                        "sealed segments remain past the budget: {:?}",
                        log.stats()
                    );
                    m.first = floor;
                }
                Op::RetainAge(age) => {
                    let t = m.time.saturating_sub(age);
                    let sealed = log.reader().sealed();
                    let floor = log.retain(None, Some(t)).unwrap();
                    // exactly the leading run of sealed segments whose records are all older
                    let old = |s: &(u64, u64)| (s.0..s.1).all(|l| m.recs[l as usize].0.time_ms < t);
                    let want = sealed
                        .iter()
                        .take_while(|s| old(s))
                        .last()
                        .map_or(m.first, |s| s.1);
                    prop_assert_eq!(floor, want.max(m.first));
                    m.first = floor;
                }
                Op::ClearCache => log.reader().clear_cache(),
                Op::LoseIndex(i) => {
                    let sealed = log.reader().sealed();
                    drop(log);
                    let idx: Vec<_> = segment_files(d.path())
                        .into_iter()
                        .map(|p| p.with_extension("idx"))
                        .filter(|p| p.exists())
                        .collect();
                    let lost = !idx.is_empty();
                    if lost {
                        std::fs::remove_file(&idx[i.index(idx.len())]).unwrap();
                    }
                    log = Log::open(c.clone()).unwrap();
                    prop_assert_eq!(log.stats().index_rebuilds, u64::from(lost));
                    prop_assert_eq!(log.reader().sealed(), sealed);
                }
                Op::Seal => {
                    let sealed = log.reader().sealed();
                    let end = sealed.last().map_or(m.first, |s| s.1);
                    let holds = (m.recs.len() as u64) > end;
                    prop_assert_eq!(
                        log.seal_active().unwrap(),
                        holds,
                        "sealed iff it held a record"
                    );
                    let now = log.reader().sealed();
                    prop_assert_eq!(now.len(), sealed.len() + usize::from(holds));
                    if holds {
                        // its file is cut to what it holds: an early seal costs no disk
                        prop_assert_eq!(now.last().unwrap(), &(end, m.recs.len() as u64));
                        let files = segment_files(d.path());
                        let file = &files[files.len() - 2];
                        let bytes = log.segments().0.last().unwrap().bytes;
                        prop_assert_eq!(std::fs::metadata(file).unwrap().len(), bytes);
                        prop_assert!(bytes <= 16 * KB);
                    }
                }
                Op::SealHeld => {
                    // (the last roll's index written first: this roll waits for it). The tail
                    // cache serves the newest records: the older ones are read from RAM
                    log.wait_index().unwrap();
                    let end = log.reader().sealed().last().map_or(m.first, |s| s.1);
                    let holds = (m.recs.len() as u64) > end;
                    let _held = hold.lock().unwrap();
                    prop_assert_eq!(log.seal_active().unwrap(), holds);
                    prop_assert_eq!(
                        log.reader().indexed().len() + usize::from(holds),
                        log.reader().sealed().len()
                    );
                    check(&log, &m)?;
                }
                Op::Reopen => {
                    // a clean close: with write caching the owner flushes first (`Wal` does)
                    log.flush().unwrap();
                    drop(log);
                    log = Log::open(c.clone()).unwrap();
                }
            }
            check(&log, &m)?;
        }
        Ok(())
    }

    #[test]
    fn a_scrub_passes_over_the_slack_of_a_segment_dropped_since_the_open() {
        // Why: the open counts every sealed segment's slack as still to scrub; one dropped before
        // the scrub is no file to cut.
        let d = tempfile::tempdir().unwrap();
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 150, 2, 1000);
        drop(log);
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        let segs = log.segments().0;
        assert!(segs.len() >= 2);
        log.drop_until_with(segs[0].end, false).unwrap();
        log.scrub(false).unwrap();
        check_all(&log, segs[0].end, log.next_lsn(), 1000);
    }

    /// Why: a drop that removes its files (a delete's) must not fail when a removal does: it
    /// counts it (the WAL says so), and the next open removes what is left.
    #[test]
    fn a_removal_that_fails_is_counted_and_fails_no_drop() {
        let d = tempfile::tempdir().unwrap();
        let mut log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut log, 0, 150, 2, 1000);
        let segs = log.segments().0;
        let mut files = segment_files(d.path());
        files.sort();
        // (the oldest a directory with a file in it now: no removal of a file takes it)
        let first = files[0].clone();
        std::fs::remove_file(&first).unwrap();
        std::fs::create_dir(&first).unwrap();
        std::fs::write(first.join("x"), b"x").unwrap();
        assert_eq!(log.stats().removes_failed, 0);
        assert_eq!(
            log.drop_until_with(segs[1].end, false).unwrap(),
            segs[1].end
        );
        assert_eq!(
            log.stats().removes_failed,
            1,
            "the one, and the other removed"
        );
        std::fs::remove_dir_all(&first).unwrap();
    }

    /// Each sealed segment's point lookup by key (`Reader::by_key`) holds exactly its records
    /// of that key.
    fn check_by_key(log: &Log) {
        let r = log.reader();
        let sealed = r.sealed();
        assert!(!sealed.is_empty(), "a segment is sealed");
        for (base, end) in sealed {
            let all = r.entries(base, (end - base) as usize).unwrap();
            for k in 0..3 {
                let key = format!("log-{k}").into_bytes();
                let got: Vec<u64> = r
                    .by_key(base, &key)
                    .unwrap()
                    .iter()
                    .map(|e| e.lsn)
                    .collect();
                let want: Vec<u64> = (all.iter().filter(|e| e.meta.key == key))
                    .map(|e| e.lsn)
                    .collect();
                assert!(!want.is_empty());
                assert_eq!(got, want, "segment {base} key {k}");
            }
        }
    }

    /// Why: a roll returns once the new segment is ready, and the sealed segment's index
    /// is written after it. A crash before that index is synced leaves a segment the manifest
    /// calls sealed with no index: the open rebuilds it from the segment, and reads and the
    /// point lookup by key find every acknowledged batch.
    #[test]
    fn a_crash_after_a_roll_before_its_index_is_synced_loses_nothing() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.failpoints.fail_at = Some("seal:before_index_sync");
        let mut log = Log::open(c).unwrap();
        let mut acked = 0u64;
        for i in 0..300u64 {
            let p = payload(i, 1000);
            match log.append(&[(meta(i), &p[..])]) {
                Ok(_) => acked += 1,
                Err(e) => {
                    assert!(matches!(e, Error::Fatal(_)), "{e}");
                    break;
                }
            }
        }
        assert!(acked < 300, "the failpoint fired");
        assert!(
            log.stats().segments >= 2,
            "the failpoint fired after a roll"
        );
        drop(log);
        let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        assert!(log.stats().index_rebuilds >= 1, "{:?}", log.stats());
        assert_eq!(log.next_lsn(), acked);
        check_all(&log, 0, acked, 1000);
        check_by_key(&log);
    }

    /// Why: a roll that crashed after the new segment's header was durable but before the
    /// manifest named it leaves a successor the open adopts: it seals the segment before it
    /// there, index and all, and loses nothing.
    #[test]
    fn an_adopted_successor_s_predecessor_is_sealed_with_its_index() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.failpoints.fail_at = Some("roll:after_header");
        let mut log = Log::open(c).unwrap();
        let mut acked = 0;
        while log
            .append(&[(meta(acked), &payload(acked, 1000)[..])])
            .is_ok()
        {
            acked += 1;
        }
        drop(log);
        let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        assert_eq!(log.next_lsn(), acked);
        assert!(segment_files(d.path())[0].with_extension("idx").exists());
        check_all(&log, 0, acked, 1000);
        check_by_key(&log);
    }

    /// Why: an fsync that fails is fatal (fsyncgate), the index's too: the log refuses the
    /// next write once the index write a roll handed off has failed, not at the next roll.
    #[test]
    fn a_failed_index_write_fences_the_log_at_the_next_write() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.failpoints.fail_at = Some("seal:before_index_sync");
        let mut log = Log::open(c).unwrap();
        let mut i = 0;
        while log.stats().segments < 2 {
            fill(&mut log, i, 1, 1, 1000);
            i += 1;
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !log.is_fenced() {
            assert!(std::time::Instant::now() < deadline, "never fenced");
            std::thread::yield_now();
        }
        log.reader().wait_indexed(); // (returns: the write failed)
        let p = payload(i, 1000);
        let e = log.append(&[(meta(i), &p[..])]).unwrap_err();
        assert!(matches!(&e, Error::Fatal(m) if m.contains("index")), "{e}");
        assert_eq!(log.next_lsn(), i, "nothing written");
        assert!(matches!(log.seal_active(), Err(Error::Fatal(_))));
        log.close();
        assert!(matches!(log.flush(), Err(Error::Fatal(m)) if m.contains("index")));
    }

    /// Why: appends wait for their own group's write and fsync, not for the index of the
    /// segment a roll sealed. With that index write held, appends commit into the new segment,
    /// and the sealed one is read, and looked up by key, from RAM meanwhile.
    #[test]
    fn appends_commit_while_the_sealed_segment_s_index_write_is_held() {
        let d = tempfile::tempdir().unwrap();
        let hold = std::sync::Arc::new(std::sync::Mutex::new(()));
        let mut c = cfg(d.path(), 64 * KB);
        c.failpoints.hold_index = Some(hold.clone());
        let held = hold.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let t = std::thread::spawn(move || {
            let mut log = Log::open(c).unwrap();
            fill(&mut log, 0, 100, 1, 1000);
            tx.send(()).unwrap();
            log
        });
        rx.recv_timeout(std::time::Duration::from_secs(20))
            .expect("appends committed through a roll whose index write is held");
        let log = t.join().unwrap();
        assert_eq!(log.reader().sealed().len(), 1, "one roll");
        let idx = segment_files(d.path())[0].with_extension("idx");
        assert!(!idx.exists(), "the index is not written yet");
        assert!(log.reader().indexed().is_empty());
        let r = log.reader();
        let waiter = std::thread::spawn(move || r.wait_indexed());
        check_all(&log, 0, 100, 1000);
        check_by_key(&log);
        // one index write is out at a time: the next roll waits for it, at the second
        // segment's end (its records are the size of the first's)
        let roll = 2 * log.reader().sealed()[0].1;
        let r = log.reader();
        let (tx, rx) = std::sync::mpsc::channel();
        let t = std::thread::spawn(move || {
            let mut log = log;
            fill(&mut log, 100, 100, 1, 1000);
            tx.send(()).unwrap();
            log
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while r.next_lsn() < roll {
            assert!(std::time::Instant::now() < deadline, "at {}", r.next_lsn());
            std::thread::yield_now();
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert_eq!(
            r.next_lsn(),
            roll,
            "the second roll waits for the first's index"
        );
        assert!(rx.try_recv().is_err());
        assert!(!waiter.is_finished(), "a wait for the index is held too");
        drop(held);
        waiter.join().unwrap();
        rx.recv_timeout(std::time::Duration::from_secs(20)).unwrap();
        let mut log = t.join().unwrap();
        log.wait_index().unwrap();
        assert!(idx.exists());
        let idx2 = segment_files(d.path())[1].with_extension("idx");
        assert!(idx2.exists(), "the second roll's, once waited for");
        drop(log);
        let log = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        assert_eq!(log.stats().index_rebuilds, 0);
        check_by_key(&log);
    }

    /// Why: a drop, and a close, wait for the index write that is out. A drop removes the
    /// index of each segment it drops, and one written after it would be left behind; after a
    /// close the directory can be opened again, by an open that removes what it finds half
    /// written.
    #[test]
    fn a_drop_and_a_close_wait_for_the_index_write_that_is_out() {
        let d = tempfile::tempdir().unwrap();
        let hold = std::sync::Arc::new(std::sync::Mutex::new(()));
        let mut c = cfg(d.path(), 64 * KB);
        c.failpoints.hold_index = Some(hold.clone());
        let mut log = Log::open(c).unwrap();
        fill(&mut log, 0, 10, 1, 1000);
        for close in [false, true] {
            let held = hold.lock().unwrap();
            assert!(log.seal_active().unwrap());
            let files = segment_files(d.path());
            let idx = files[files.len() - 2].with_extension("idx");
            let end = log.segments().0.last().unwrap().end;
            let i = idx.clone();
            let t = std::thread::spawn(move || {
                match close {
                    false => assert_eq!(log.drop_until(end).unwrap(), end),
                    true => {
                        log.close();
                        assert!(i.exists(), "the index is written before a close returns");
                    }
                }
                log
            });
            std::thread::sleep(std::time::Duration::from_millis(100));
            drop(held);
            log = t.join().unwrap();
            assert_eq!(idx.exists(), close, "a dropped segment's index is gone");
            if !close {
                fill(&mut log, end, 10, 1, 1000);
            }
        }
    }

    /// Why: after a failed fsync nothing more is written (ack means durable): an early seal
    /// is a roll, which writes a header and a manifest, and must be refused like an append.
    #[test]
    fn a_log_that_failed_seals_nothing() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 1 << 20);
        c.failpoints.fail_data_sync_after = Some(3);
        let mut log = Log::open(c).unwrap();
        fill(&mut log, 0, 3, 1, 100);
        let (m, p) = (meta(3), payload(3, 100));
        assert!(matches!(log.append(&[(m, &p[..])]), Err(Error::Fatal(_))));
        let files = segment_files(d.path()).len();
        assert!(matches!(log.seal_active(), Err(Error::Fatal(_))));
        // (nor scrubs: a scrub cuts files)
        assert!(matches!(log.scrub(true), Err(Error::Fatal(_))));
        assert_eq!(segment_files(d.path()).len(), files);
    }

    /// Why: an fsync error is fatal wherever it happens (ack means durable): after one the
    /// kernel may have dropped dirty pages and cleared the error, so a later sync that
    /// succeeds proves nothing. A scrub's sync of a spare or a segment it cut is one: the log
    /// is fenced, and the append after it is refused.
    #[test]
    fn a_scrub_whose_sync_fails_fences_the_log() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.spares = 0; // no preallocator: the pool holds only recycled files
        c.failpoints.fail_at = Some("scrub:sync");
        let mut log = Log::open(c).unwrap();
        fill(&mut log, 0, 400, 1, 1000);
        log.retain(Some(64 * KB), None).unwrap();
        // (a recycled spare for the scrub to cut and sync)
        let next = log.next_lsn();
        fill(&mut log, next, 60, 1, 1000);
        assert!(matches!(log.scrub(false), Err(Error::Fatal(_))));
        assert!(log.is_fenced());
        let next = log.next_lsn();
        let (m, p) = (meta(next), payload(next, 100));
        assert!(matches!(log.append(&[(m, &p[..])]), Err(Error::Fatal(_))));
    }

    #[test]
    fn a_scrub_leaves_no_old_record_in_a_spare_or_the_active_segment_s_tail() {
        // Why: a recycled spare holds the records of the segment it was until a roll writes over
        // them, and so does a recycled active segment past what it holds; the owner's deletion
        // bound needs a deleted stream's bytes off the disk. A scrub zeroes both in place: the
        // pool keeps its spares (no roll waits for a zero-fill) and the log goes on.
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.spares = 0; // no preallocator: the pool holds only recycled files
        let mut log = Log::open(c).unwrap();
        // (each record's bytes say which it is)
        let put = |log: &mut Log, from: u64, n: u64| {
            for i in from..from + n {
                let p = format!("<record {i:06}>").repeat(60).into_bytes();
                log.append(&[(meta(i), &p[..])]).unwrap();
            }
        };
        put(&mut log, 0, 400);
        log.retain(Some(64 * KB), None).unwrap();
        let gone = log.first_lsn();
        // (the next roll takes a recycled spare: the active segment holds old records past its own)
        put(&mut log, 400, 60);
        // (the index the roll writes after it returns is in place: its tmp file goes meanwhile)
        log.wait_index().unwrap();
        let names = |prefix: &str| {
            let files = std::fs::read_dir(d.path())
                .unwrap()
                .flatten()
                .map(|e| e.path());
            files
                .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with(prefix))
                .count()
        };
        let held = || {
            let all: Vec<u8> = (std::fs::read_dir(d.path()).unwrap().flatten())
                .flat_map(|e| std::fs::read(e.path()).unwrap())
                .collect();
            let text = String::from_utf8_lossy(&all);
            (0..gone)
                .filter(|i| text.contains(&format!("<record {i:06}>")))
                .count()
        };
        assert!(
            held() > 0,
            "spares and the active tail hold dropped records"
        );
        let spares = names("spare-");
        log.scrub(false).unwrap();
        assert_eq!(held(), 0, "none after the scrub");
        assert_eq!(names("spare-"), spares, "the pool keeps its spares");
        put(&mut log, 460, 60);
    }

    #[test]
    fn a_scrub_cuts_what_a_sealed_segment_holds_past_its_records() {
        // Why: a roll seals a recycled file and then cuts what it held past its records; a crash
        // between (and every segment sealed before cuts were made) leaves a sealed segment with
        // old records past its end, and the owner's deletion bound needs them off the disk too
        // (review of an earlier change; FollowedDisk.tla, SlackCut). The next scrub cuts every segment the
        // open found.
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.spares = 0; // no preallocator: the pool holds only recycled files
        // (records of `size` repeats: the old ones smaller, so a file they filled holds them past
        // where larger ones end)
        let put = |log: &mut Log, from: u64, n: u64, size: usize| {
            for i in from..from + n {
                let p = format!("<record {i:06}>").repeat(size).into_bytes();
                if log.append(&[(meta(i), &p[..])]).is_err() {
                    return i;
                }
            }
            from + n
        };
        let mut log = Log::open(c.clone()).unwrap();
        put(&mut log, 0, 1200, 20);
        log.retain(Some(64 * KB), None).unwrap();
        let gone = log.first_lsn();
        // (the next roll takes a recycled spare into the active segment)
        let (sealed, mut next) = (log.segments().0.len(), 1200);
        while log.segments().0.len() == sealed {
            next = put(&mut log, next, 1, 60);
        }
        next = put(&mut log, next, 5, 60);
        drop(log);
        // (the roll that seals it fails after the manifest names it sealed, before the cut)
        let mut failing = c.clone();
        failing.failpoints.fail_at = Some("roll:after_manifest");
        let mut log = Log::open(failing).unwrap();
        next = put(&mut log, next, 400, 60);
        assert!(log.is_fenced(), "the roll failed");
        drop(log);
        let segs_hold = |prefix: &str| {
            let all: Vec<u8> = (std::fs::read_dir(d.path()).unwrap().flatten())
                .filter(|e| e.file_name().to_string_lossy().starts_with(prefix))
                .flat_map(|e| std::fs::read(e.path()).unwrap())
                .collect();
            let text = String::from_utf8_lossy(&all);
            (0..gone)
                .filter(|i| text.contains(&format!("<record {i:06}>")))
                .count()
        };
        let mut log = Log::open(c).unwrap();
        assert!(
            segs_hold("seg-") > 0,
            "a sealed segment holds dropped records past its end"
        );
        // (a scrub that cannot open that segment's file fails, not fatally: no sync failed, and
        // the slack is kept for the next scrub)
        let mut segs: Vec<_> = (std::fs::read_dir(d.path()).unwrap().flatten())
            .map(|e| e.path())
            .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("seg-"))
            .collect();
        segs.sort();
        segs.pop(); // (the active segment's)
        let holds = |p: &std::path::PathBuf| {
            let text = String::from_utf8_lossy(&std::fs::read(p).unwrap()).into_owned();
            (0..gone).any(|i| text.contains(&format!("<record {i:06}>")))
        };
        let held = segs.into_iter().find(holds).unwrap();
        let aside = d.path().join("aside");
        std::fs::rename(&held, &aside).unwrap();
        assert!(matches!(log.scrub(false), Err(Error::Io(_))));
        assert!(!log.is_fenced());
        std::fs::rename(&aside, &held).unwrap();
        log.scrub(false).unwrap();
        assert_eq!(segs_hold(""), 0, "none after the scrub");
        let r = log.reader();
        for i in log.first_lsn()..log.next_lsn() {
            let rec = r.read(i).unwrap().unwrap();
            assert!(
                rec.payload
                    .starts_with(format!("<record {i:06}>").as_bytes()),
                "{i}"
            );
        }
        assert!(next >= log.next_lsn());
        let at = log.next_lsn();
        assert_eq!(put(&mut log, at, 60, 60), at + 60, "the log goes on");
    }

    proptest! {

        #[test]
        fn the_log_agrees_with_a_list_of_records(ops in ops()) {
            run(false, ops)?;
        }

        #[test]
        fn under_write_caching_the_log_agrees_with_a_list_of_records(ops in ops()) {
            run(true, ops)?;
        }
    }
}

#[test]
fn rolls_says_beforehand_whether_an_append_rolls() {
    // Why: under write caching the caller appends on a network worker and hands a group that
    // rolls (seal, syncs, maybe a zero-fill) to the WAL thread instead; it decides by `rolls`,
    // so `rolls` must agree with what `append` does.
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(deferred(d.path(), 64 * KB, 1 << 30)).unwrap();
    let mut rolled = 0;
    for i in 0..200 {
        let p = payload(i, 1000);
        let group = [(meta(i), &p[..])];
        let segments = log.stats().segments;
        let rolls = log.rolls(&group);
        log.append(&group).unwrap();
        assert_eq!(rolls, log.stats().segments > segments, "group {i}");
        rolled += usize::from(rolls);
    }
    assert!(rolled >= 2, "rolled {rolled} times");
}

#[test]
fn synced_bytes_count_each_written_byte_once_whichever_fsync_covers_it() {
    // Why: a node reports each group commit's bytes as the difference of this counter across
    // it. A deferred flush taken out of the log covers what was written before it; an append
    // that syncs the whole file meanwhile covers that too, and the flush then adds nothing.
    let d = tempfile::tempdir().unwrap();
    let mut log = Log::open(deferred(d.path(), 1 << 20, 16 * KB)).unwrap();
    let at = |log: &Log| (log.stats().synced_bytes, log.stats().log_bytes);
    let (synced0, bytes0) = at(&log);
    fill(&mut log, 0, 10, 1, 1000); // ~10 KiB, under the threshold: unsynced
    assert_eq!(at(&log).0, synced0);
    let f = log.begin_flush().unwrap().unwrap();
    // one group past twice the threshold with what the flush took: the append syncs the file
    fill(&mut log, 10, 1, 25, 1000);
    assert_eq!(
        at(&log).0 - synced0,
        at(&log).1 - bytes0,
        "what the flush covers included"
    );
    let r = f.sync();
    log.end_flush(f, r).unwrap();
    assert_eq!(at(&log).0 - synced0, at(&log).1 - bytes0, "and not again");
    // a flush of its own covers what was written since
    fill(&mut log, 35, 3, 1, 1000);
    assert!(at(&log).0 - synced0 < at(&log).1 - bytes0);
    log.flush().unwrap();
    assert_eq!(at(&log).0 - synced0, at(&log).1 - bytes0);
}

/// The directory's lock: one log a directory (docs/ARCHITECTURE.md, the WAL's exclusive lock).
mod props_lock {
    use super::*;
    use proptest::prelude::*;

    /// A config whose log makes no spare of its own: the directory changes only by what an
    /// open or an append does.
    fn quiet(dir: &Path) -> Config {
        let mut c = cfg(dir, 64 * KB);
        c.spares = 0;
        c
    }

    /// Every file of the directory, by name, with its bytes.
    fn snapshot(dir: &Path) -> Vec<(String, Vec<u8>)> {
        let mut v: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap())
            .map(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                (name, std::fs::read(e.path()).unwrap())
            })
            .collect();
        v.sort();
        v
    }

    /// Held by each test here: one forks a child, and a child forked holds every file the
    /// process has open (another test's lock) until it runs the test binary again.
    static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn one() -> std::sync::MutexGuard<'static, ()> {
        ONE.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn refused(r: icecore_storage::Result<Log>) -> bool {
        matches!(r, Err(Error::Locked(_)))
    }

    /// Why: two handles on one directory both acknowledged LSN 1, and after a reopen only the
    /// second's payload was there (the codebase audit of 2026-11-27, finding 2). A second open
    /// in the same process is refused before it touches the directory (no recovery, no spare
    /// removed); the first goes on writing, and once it is dropped the directory opens again
    /// with all it wrote.
    #[test]
    fn a_second_open_is_refused_before_it_touches_the_directory() {
        let _one = one();
        let d = tempfile::tempdir().unwrap();
        let mut a = Log::open(quiet(d.path())).unwrap();
        fill(&mut a, 0, 1, 1, 100);
        // (a leftover temporary spare: an open that went ahead would remove it)
        std::fs::write(d.path().join("spare-tmp-0.log"), b"x").unwrap();
        let before = snapshot(d.path());
        assert!(refused(Log::open(quiet(d.path()))));
        assert_eq!(snapshot(d.path()), before);
        fill(&mut a, 1, 2, 1, 100);
        drop(a);
        let b = Log::open(quiet(d.path())).unwrap();
        check_all(&b, 0, 3, 100);
    }

    /// Why: a node shutting down may have tasks that still hold its log. Closing it lets the
    /// directory go at once: the next open goes ahead, the closed log writes nothing more
    /// (two would write over each other), and what it wrote is there.
    #[test]
    fn a_closed_log_lets_its_directory_go_and_writes_no_more() {
        let _one = one();
        let d = tempfile::tempdir().unwrap();
        let mut a = Log::open(cfg(d.path(), 64 * KB)).unwrap();
        fill(&mut a, 0, 2, 1, 100);
        a.close();
        let p = payload(2, 100);
        assert!(matches!(
            a.append(&[(meta(2), &p[..])]),
            Err(Error::Fatal(_))
        ));
        let mut b = Log::open(quiet(d.path())).unwrap();
        check_all(&b, 0, 2, 100);
        fill(&mut b, 2, 1, 1, 100);
        drop(a);
        check_all(&b, 0, 3, 100);
    }

    /// Where `child_opens_the_log_named_in_its_environment` finds its directory.
    const CHILD: &str = "ICECORE_STORAGE_LOCK_CHILD";

    /// Run as a child of the test below (this binary again, with `CHILD` set; otherwise it
    /// does nothing): opens the directory and appends LSN 2, exiting 0; 3 if the open is
    /// refused as held, 4 on any other failure. It exits holding the log (no drop): the
    /// lock goes with the process.
    #[test]
    fn child_opens_the_log_named_in_its_environment() {
        let Ok(dir) = std::env::var(CHILD) else {
            return;
        };
        let code = match Log::open(quiet(Path::new(&dir))) {
            Ok(mut log) => {
                let p = payload(2, 100);
                match log.append(&[(meta(2), &p[..])]) {
                    Ok(2) => 0,
                    r => {
                        eprintln!("append: {r:?}");
                        4
                    }
                }
            }
            Err(Error::Locked(_)) => 3,
            Err(e) => {
                eprintln!("open: {e}");
                4
            }
        };
        std::process::exit(code);
    }

    fn child(dir: &Path) -> Option<i32> {
        let me = std::env::current_exe().unwrap();
        let name = "props_lock::child_opens_the_log_named_in_its_environment";
        let status = std::process::Command::new(me)
            .args(["--exact", name, "--nocapture", "--test-threads", "1"])
            .env(CHILD, dir)
            .status()
            .unwrap();
        status.code()
    }

    /// Why: the same, from another process (two nodes given one data directory): it is
    /// refused while the log is held, before it changes the directory, and the holder goes
    /// on; once the holder is gone, another process opens it, and a process that exits
    /// holding it lets it go.
    #[test]
    fn another_process_is_refused_while_the_log_is_held_and_opens_it_once_let_go() {
        let _one = one();
        let d = tempfile::tempdir().unwrap();
        let mut a = Log::open(quiet(d.path())).unwrap();
        fill(&mut a, 0, 1, 1, 100);
        let before = snapshot(d.path());
        assert_eq!(child(d.path()), Some(3), "held");
        assert_eq!(snapshot(d.path()), before);
        fill(&mut a, 1, 1, 1, 100);
        drop(a);
        assert_eq!(child(d.path()), Some(0), "let go");
        // (the child exited holding it)
        let b = Log::open(quiet(d.path())).unwrap();
        check_all(&b, 0, 3, 100);
    }

    #[derive(Clone, Debug)]
    enum Op {
        Open(usize),
        Append(usize),
        Drop(usize),
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

        /// Why: whatever two handles do in turn, at most one holds the directory, an open is
        /// refused exactly while the other holds it and changes nothing then, and every
        /// append the holders made is in the log once it is opened again, in order.
        #[test]
        fn one_handle_at_a_time_holds_a_directory(ops in proptest::collection::vec(
            prop_oneof![
                (0usize..2).prop_map(Op::Open),
                (0usize..2).prop_map(Op::Append),
                (0usize..2).prop_map(Op::Drop),
            ],
            1..24,
        )) {
            let _one = one();
            let d = tempfile::tempdir().unwrap();
            let mut logs: [Option<Log>; 2] = [None, None];
            let mut n = 0;
            for op in ops {
                match op {
                    Op::Open(i) if logs[i].is_none() => {
                        let held = logs[1 - i].is_some();
                        let before = snapshot(d.path());
                        match Log::open(quiet(d.path())) {
                            Ok(log) => {
                                prop_assert!(!held, "opened while the other holds it");
                                logs[i] = Some(log);
                            }
                            Err(e) => {
                                prop_assert!(held && matches!(e, Error::Locked(_)), "{}", e);
                                prop_assert_eq!(snapshot(d.path()), before);
                            }
                        }
                    }
                    Op::Append(i) => {
                        if let Some(log) = logs[i].as_mut() {
                            n += fill(log, n, 1, 1, 100);
                        }
                    }
                    Op::Drop(i) => logs[i] = None,
                    Op::Open(_) => {}
                }
            }
            logs = [None, None];
            let log = Log::open(quiet(d.path())).unwrap();
            check_all(&log, 0, n, 100);
            drop(logs);
        }
    }
}

mod props_by_key_from {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Why: `Reader::by_key_from` binary-searches `first_seq` inside a sealed segment's
        /// sorted key run instead of reading every entry. For non-overlapping sequence ranges
        /// (all writer logs), it must return the exact same entries as `by_key` filtered by
        /// `first_seq + count > from_seq`.
        #[test]
        fn by_key_from_matches_by_key_filtered(
            counts in prop::collection::vec((0u8..3, 1u32..12, 0u64..5), 1..24),
            queries in prop::collection::vec((0u8..4, 0u64..160), 1..16),
        ) {
            let d = tempfile::tempdir().unwrap();
            let mut log = Log::open(deferred(d.path(), 64 * KB, 1 << 20)).unwrap();
            let mut next_seq = [0u64; 3];
            for (k, count, gap) in counts {
                let first_seq = next_seq[k as usize] + gap;
                next_seq[k as usize] = first_seq + count as u64;
                let m = Meta {
                    key: format!("k{k}").into_bytes(),
                    first_seq,
                    count,
                    tag: count as u64,
                    time_ms: first_seq,
                    accept_ms: first_seq,
                };
                log.append(&[(m, b"payload".as_slice())]).unwrap();
            }
            // Seal the segment so its DiskIdx is built; also keep an active segment to test unsealed base.
            prop_assert!(log.seal_active().unwrap());
            log.wait_index().unwrap();
            let active_base = log.next_lsn();
            let reader = log.reader();

            // Unknown base and unsealed active base both return empty.
            prop_assert!(reader.by_key_from(999_999, b"k0", 0).unwrap().is_empty());
            prop_assert!(reader.by_key_from(active_base, b"k0", 0).unwrap().is_empty());

            // first while the segment's index may still be written (by_key_from reads its
            // entries in RAM then), then from the index file
            for indexed in [false, true] {
            if indexed {
                log.wait_index().unwrap();
            }
            for (k, from_seq) in &queries {
                let (k, from_seq) = (*k, *from_seq);
                let key = format!("k{k}");
                let all = reader.by_key(0, key.as_bytes()).unwrap();
                let want: Vec<u64> = all
                    .iter()
                    .filter(|e| e.meta.first_seq.saturating_add(e.meta.count as u64) > from_seq)
                    .map(|e| e.lsn)
                    .collect();
                let got: Vec<u64> = reader
                    .by_key_from(0, key.as_bytes(), from_seq)
                    .unwrap()
                    .into_iter()
                    .map(|e| e.lsn)
                    .collect();
                prop_assert_eq!(&got, &want, "key={} from_seq={} indexed={}", key, from_seq, indexed);
                // a page of it: what a reader that stops early reads
                for (skip, max) in [(0, 1), (1, 2), (2, 5), (got.len(), 3), (3, usize::MAX)] {
                    let page: Vec<u64> = (reader.by_key_page(0, key.as_bytes(), from_seq, skip, max))
                        .unwrap()
                        .into_iter()
                        .map(|e| e.lsn)
                        .collect();
                    let want: Vec<u64> = got.iter().copied().skip(skip).take(max).collect();
                    prop_assert_eq!(page, want, "key={} from_seq={} skip={} max={}", key, from_seq, skip, max);
                }
            }
            }
        }
    }

    #[test]
    fn by_key_from_edge_cases_zero_count_duplicates_and_u64_max() {
        let d = tempfile::tempdir().unwrap();
        let mut log = Log::open(deferred(d.path(), 64 * KB, 1 << 20)).unwrap();
        for (first_seq, count) in [(0u64, 0u32), (5, 0), (5, 3), (5, 3), (u64::MAX - 2, 5)] {
            let m = Meta {
                key: b"edge".to_vec(),
                first_seq,
                count,
                tag: count as u64,
                time_ms: first_seq,
                accept_ms: first_seq,
            };
            log.append(&[(m, b"p".as_slice())]).unwrap();
        }
        assert!(log.seal_active().unwrap());
        log.wait_index().unwrap();
        let r = log.reader();
        let all = r.by_key(0, b"edge").unwrap();
        // from_seq == 0 returns every entry, including (first_seq=0, count=0).
        assert_eq!(all.len(), 5);
        // first while the index may still be written (from RAM), then from the index file
        for indexed in [false, true] {
            if indexed {
                log.wait_index().unwrap();
            }
            for from_seq in [0u64, 1, 5, 7, 8, u64::MAX - 2, u64::MAX] {
                let want: Vec<u64> = if from_seq == 0 {
                    all.iter().map(|e| e.lsn).collect()
                } else {
                    all.iter()
                        .filter(|e| {
                            e.meta.first_seq as u128 + e.meta.count as u128 > from_seq as u128
                        })
                        .map(|e| e.lsn)
                        .collect()
                };
                let got: Vec<u64> = r
                    .by_key_from(0, b"edge", from_seq)
                    .unwrap()
                    .into_iter()
                    .map(|e| e.lsn)
                    .collect();
                assert_eq!(got, want, "from_seq={from_seq} indexed={indexed}");
            }
        }
    }
}

mod model_tail_cache {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Why: `Shared::cache` is a `RwLock<TailCache>` so concurrent readers share tail-cache hits
    /// without blocking one another while a writer appends, evicts, clears, and retains segments.
    /// Every read across those races must agree with the reference model (exact meta and payload,
    /// or `None` once trimmed or not yet published).
    #[test]
    fn concurrent_readers_agree_with_reference_across_appends_evictions_and_clears() {
        let d = tempfile::tempdir().unwrap();
        let seg = 32 * KB;
        let mut c = deferred(d.path(), seg, 1 << 20);
        c.tail_cache_bytes = (4 * KB) as usize; // small enough to force continuous evictions
        let mut log = Log::open(c).unwrap();
        let reader = log.reader();
        let done = Arc::new(AtomicBool::new(false));
        let start = Arc::new(std::sync::Barrier::new(5));
        let total = 240u64;
        let size = 256usize;

        let mut handles = Vec::new();
        for tid in 0..4u64 {
            let r = reader.clone();
            let done = done.clone();
            let start = start.clone();
            handles.push(std::thread::spawn(move || {
                start.wait();
                let mut reads = 0u64;
                while !done.load(Ordering::Acquire) || reads < 64 {
                    let hi = r.next_lsn();
                    let lo = r.first_lsn();
                    if hi > lo {
                        // Read both the hot tail (cache hits) and older LSNs (evicted -> disk).
                        let tail_start = hi.saturating_sub(12).max(lo);
                        for lsn in [tail_start + (tid % (hi - tail_start)), lo, hi - 1, hi] {
                            match r.read(lsn).unwrap() {
                                Some(rec) => {
                                    assert_eq!(rec.lsn, lsn);
                                    assert_eq!(rec.meta, meta(lsn));
                                    assert_eq!(&rec.payload[..], &payload(lsn, size)[..]);
                                }
                                None => {
                                    assert!(
                                        lsn >= hi || lsn < r.first_lsn(),
                                        "missing live record {lsn} (first={}, next={})",
                                        r.first_lsn(),
                                        r.next_lsn()
                                    );
                                }
                            }
                            reads += 1;
                        }
                    } else {
                        std::thread::yield_now();
                    }
                }
            }));
        }

        start.wait();
        for i in 0..total {
            let p = payload(i, size);
            log.append(&[(meta(i), &p[..])]).unwrap();
            if i % 40 == 39 && i + 1 < total {
                reader.clear_cache();
            }
            if i % 60 == 59 {
                let _ = log.retain(Some(2 * seg), None).unwrap();
            }
        }
        done.store(true, Ordering::Release);
        for h in handles {
            h.join().unwrap();
        }
        assert!(
            log.stats().cache_hits > 0,
            "expected concurrent tail cache hits: {:?}",
            log.stats()
        );
    }

    /// Why: `Log::append_bytes` must pass caller-owned `Bytes` into `TailCache` without copying
    /// the payload buffer, while agreeing with `Log::append` across disk reads after eviction.
    #[test]
    fn append_bytes_hands_payload_into_tail_cache_without_copying() {
        let d = tempfile::tempdir().unwrap();
        let seg = 32 * KB;
        let mut c = deferred(d.path(), seg, 1 << 20);
        c.tail_cache_bytes = (64 * KB) as usize;
        let mut log = Log::open(c).unwrap();
        let reader = log.reader();

        let mut bufs = Vec::new();
        for i in 0..8u64 {
            let b = bytes::Bytes::from(payload(i, 512));
            let group = [(meta(i), b.clone())];
            let _ = log.rolls(&group);
            let lsn = log.append_bytes(&group).unwrap();
            assert_eq!(lsn, i);
            let hit = reader.read(lsn).unwrap().unwrap();
            assert_eq!(hit.meta, meta(i));
            assert_eq!(&hit.payload[..], &b[..]);
            assert_eq!(
                hit.payload.as_ptr(),
                b.as_ptr(),
                "tail cache must share the caller's Bytes buffer without copying"
            );
            bufs.push(b);
        }

        // Disk read after clearing the tail cache still returns exact bytes and metadata.
        reader.clear_cache();
        for (i, b) in bufs.iter().enumerate() {
            let rec = reader.read(i as u64).unwrap().unwrap();
            assert_eq!(rec.meta, meta(i as u64));
            assert_eq!(&rec.payload[..], &b[..]);
        }
    }
}

mod props_read_raw_many {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        /// Why: `Reader::read_payload_many` coalesces contiguous disk reads and checks the tail
        /// cache in one lock acquisition. Across active + sealed segments, partial tail cache,
        /// unsorted/duplicate/out-of-range LSNs, and a damaged record on disk, every position must
        /// match `Reader::read(lsn)` (exact payload, `None`, or `Err(Corrupt)`).
        #[test]
        fn read_payload_many_matches_read_across_cache_sealed_active_and_damage(
            sizes in prop::collection::vec(16usize..512, 4..20),
            seal_at in 1usize..18,
            bad_idx in 0usize..20,
            queries in prop::collection::vec(0u64..26, 0..24),
            clear_cache: bool,
        ) {
            let d = tempfile::tempdir().unwrap();
            let mut c = deferred(d.path(), 64 * KB, 1 << 20);
            c.tail_cache_bytes = 2048; // partial tail cache so queries mix hits and misses
            let mut log = Log::open(c).unwrap();
            let n = sizes.len();
            let seal_at = seal_at.min(n - 1);
            let mut payloads = Vec::with_capacity(n);
            for (i, sz) in sizes.into_iter().enumerate() {
                let p = payload(i as u64, sz);
                log.append(&[(meta(i as u64), p.as_slice())]).unwrap();
                payloads.push(p);
                if i + 1 == seal_at {
                    let _ = log.seal_active().unwrap();
                    log.wait_index().unwrap();
                }
            }
            let reader = log.reader();
            if clear_cache {
                reader.clear_cache();
                // Damage one record on disk so coalesced pread must still detect per-record CRC failure.
                let bad = bad_idx % n;
                let needle = &payloads[bad];
                for entry in std::fs::read_dir(d.path()).unwrap() {
                    let p = entry.unwrap().path();
                    let name = p.file_name().unwrap().to_string_lossy().to_string();
                    if !(name.starts_with("seg-") && name.ends_with(".log")) {
                        continue;
                    }
                    let mut raw = std::fs::read(&p).unwrap();
                    if let Some(at) = raw.windows(needle.len()).position(|w| w == &needle[..]) {
                        raw[at + 3] ^= 0x5A;
                        std::fs::write(&p, raw).unwrap();
                        break;
                    }
                }
            }

            let got = reader.read_payload_many(&queries);
            prop_assert_eq!(got.len(), queries.len());
            for (&lsn, res) in queries.iter().zip(got.into_iter()) {
                match (reader.read(lsn), res) {
                    (Ok(Some(rec)), Ok(Some(b))) => prop_assert_eq!(b, rec.payload, "lsn={}", lsn),
                    (Ok(None), Ok(None)) => {}
                    (Err(_), Err(_)) => {}
                    (want, actual) => prop_assert!(
                        false,
                        "mismatch at lsn={lsn}: want={want:?} got={actual:?}"
                    ),
                }
            }
        }
    }

    #[test]
    fn read_payload_many_handles_truncated_segment_without_poisoning_earlier_records() {
        let d = tempfile::tempdir().unwrap();
        let mut c = deferred(d.path(), 64 * KB, 1 << 20);
        c.tail_cache_bytes = 0;
        let mut log = Log::open(c).unwrap();
        for i in 0..4u64 {
            let p = payload(i, 256);
            log.append(&[(meta(i), p.as_slice())]).unwrap();
        }
        assert!(log.seal_active().unwrap());
        log.wait_index().unwrap();
        let reader = log.reader();
        let es = reader.entries(0, 4).unwrap();
        // Truncate the sealed segment file inside record 3 while records 0..3 remain intact.
        let seg_path = d.path().join(format!("seg-{:016}.log", es[3].segment));
        std::fs::OpenOptions::new()
            .write(true)
            .open(&seg_path)
            .unwrap()
            .set_len(es[3].offset + 16)
            .unwrap();

        let got = reader.read_payload_many(&[0, 1, 2, 3]);
        assert_eq!(got.len(), 4);
        for (i, r) in got.iter().enumerate().take(3) {
            assert_eq!(
                r.as_ref().unwrap().as_deref(),
                Some(payload(i as u64, 256).as_slice())
            );
        }
        assert!(got[3].is_err(), "truncated last record must error");
    }
}

/// A write-caching log's roll that finds no spare (the preallocator behind the log) reserves
/// its segment rather than zero-filling it on the caller's thread: zeros there are a whole
/// segment's write in the WAL thread's way, every append waiting it out, while no ack waits
/// for the fsync they would make cheaper (an earlier change's zero-fill default, 256 MiB segments: a 1.2 s
/// roll on all three nodes at once, acks stalled 1.3-2.2 s). A log that fsyncs every group
/// keeps its fill: there the zeros pay for themselves in the fsyncs the acks wait for.
mod model_roll_without_spare {
    use super::*;

    /// The spares a roll that found none zero-filled: `fill`, `flush_delay_ms`.
    fn zeroed_on_roll(fallocate: bool, flush_delay_ms: u64) -> u64 {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        // (a spare at 1 byte/s is never ready: every roll finds none)
        (c.prealloc_bytes_per_s, c.fallocate_spares, c.flush_delay_ms) =
            (1, fallocate, flush_delay_ms);
        let mut log = Log::open(c).unwrap();
        let n = fill(&mut log, 0, 40, 2, 1000); // ~80 KiB: past a segment
        log.flush().unwrap();
        check_all(&log, 0, n, 1000);
        let s = log.stats();
        assert!(s.roll_stalls >= 2, "rolls found no spare: {s:?}");
        s.spares_zeroed
    }

    #[test]
    fn a_write_caching_log_s_roll_that_finds_no_spare_writes_no_segment_of_zeros() {
        assert_eq!(zeroed_on_roll(false, 100), 0, "zero-fill, write caching");
        assert_eq!(zeroed_on_roll(true, 100), 0, "fallocate, write caching");
        assert!(
            zeroed_on_roll(false, 0) >= 2,
            "zero-fill, fsync per group: its fill"
        );
        assert_eq!(zeroed_on_roll(true, 0), 0, "fallocate, fsync per group");
    }

    /// Where the filesystem has no `fallocate`, zeros are the only reservation there is.
    #[test]
    fn without_fallocate_a_write_caching_roll_still_zero_fills_its_segment() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        (c.prealloc_bytes_per_s, c.fallocate_spares, c.flush_delay_ms) = (1, true, 100);
        c.failpoints.fail_at = Some("spare:fallocate");
        let mut log = Log::open(c).unwrap();
        let n = fill(&mut log, 0, 40, 2, 1000);
        log.flush().unwrap();
        check_all(&log, 0, n, 1000);
        let s = log.stats();
        assert!(s.roll_stalls >= 2 && s.spares_zeroed >= 2, "{s:?}");
    }
}

mod model_drop_files {
    use super::*;

    /// Why: a removal that fails partway through `DropFiles::finish` still syncs the directory
    /// and pools the files it already recycled: they are spares on disk, and a pool that missed
    /// them would make (zero-fill) segments it has, until the next open.
    #[test]
    fn a_drop_whose_finish_fails_partway_pools_what_it_recycled() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.spares = 0; // no preallocator; max_pool = 2
        let mut log = Log::open(c).unwrap();
        let big = payload(0, 40 * KB as usize);
        let mut seq = 0u64;
        while log.segments().0.len() < 3 {
            log.append(&[(meta(seq), big.as_slice())]).unwrap();
            seq += 1;
        }
        log.wait_index().unwrap();
        let before = log.stats().spares_ready;
        let (segs, _) = log.segments();
        let (_, files) = log.begin_drop(segs[1].end, true).unwrap();
        // the second dropped segment's file is gone: its removal fails, after the first's recycle
        let mut seg_logs: Vec<_> = std::fs::read_dir(d.path())
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                let n = p.file_name().unwrap().to_string_lossy();
                n.starts_with("seg-") && n.ends_with(".log")
            })
            .collect();
        seg_logs.sort();
        std::fs::remove_file(&seg_logs[1]).unwrap();
        assert!(files.finish().is_err(), "a removal that failed");
        let s = log.stats();
        assert_eq!((s.recycled, s.spares_ready), (1, before + 1), "{s:?}");
    }

    /// Why: the open returns a roll that crashed before its header was durable to the pool
    /// through `DropFiles::finish`, as a drop does: the file is a spare again (and one that
    /// held another segment's bytes), and the records acked before the crash all read.
    #[test]
    fn a_roll_that_crashed_before_its_header_goes_back_to_the_pool_at_the_open() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.spares = 0; // no preallocator: the pool holds only what goes back to it
        c.failpoints.fail_at = Some("roll:after_spare_rename");
        let mut log = Log::open(c.clone()).unwrap();
        let mut acked = 0;
        while log
            .append(&[(meta(acked), payload(acked, 1000).as_slice())])
            .is_ok()
        {
            acked += 1;
        }
        drop(log);
        c.failpoints.fail_at = None;
        let log = Log::open(c).unwrap();
        let s = log.stats();
        assert_eq!((s.recycled, s.spares_ready), (1, 1), "{s:?}");
        assert_eq!(log.next_lsn(), acked);
        check_all(&log, 0, acked, 1000);
    }

    /// Why: `Log::begin_drop` makes the drop durable in the manifest so `DropFiles::finish` can
    /// unlink/recycle the segment files off the WAL lock (an earlier change). A crash before `finish`
    /// sweeps the orphaned files on reopen; `finish` recycles up to the pool cap, removes past
    /// it, and counts failed removals when `recycle` is false.
    #[test]
    fn begin_drop_and_finish_recycle_remove_and_recover_without_holding_the_log() {
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(d.path(), 64 * KB);
        c.spares = 0; // no background preallocator; max_pool = 2
        let mut log = Log::open(c.clone()).unwrap();
        // Roll 4 full-size sealed segments naturally so we cover recycle (<= max_pool) and
        // pool-full remove (> max_pool).
        let big = payload(0, 40 * KB as usize);
        let mut seq = 0u64;
        while log.segments().0.len() < 4 {
            log.append(&[(meta(seq), big.as_slice())]).unwrap();
            seq += 1;
        }
        log.wait_index().unwrap();
        // No-op drop (end == 0) returns empty DropFiles.
        let (floor0, empty) = log.begin_drop(0, true).unwrap();
        assert_eq!(floor0, 0);
        assert_eq!(empty.finish().unwrap(), 0);

        // Drop 3 sealed segments with recycle=true: 2 recycled into pool, 1 removed (pool full).
        let (segs, _) = log.segments();
        assert!(segs.len() >= 4);
        let end3 = segs[2].end;
        let (floor, files) = log.begin_drop(end3, true).unwrap();
        assert_eq!(floor, end3);
        assert_eq!(log.first_lsn(), end3);
        // Appends work even before `files.finish()` runs.
        let p = payload(99, 512);
        log.append(&[(meta(99), p.as_slice())]).unwrap();
        assert_eq!(files.finish().unwrap(), 0);
        assert!(log.stats().recycled >= 1);

        // Drop 1 more sealed segment with recycle=false, after pre-removing its file to exercise
        // the `removes_failed` branch.
        let (segs, _) = log.segments();
        let end1 = segs[0].end;
        let (floor2, files2) = log.begin_drop(end1, false).unwrap();
        assert_eq!(floor2, end1);
        let mut seg_logs: Vec<_> = std::fs::read_dir(d.path())
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                let n = p.file_name().unwrap().to_string_lossy();
                n.starts_with("seg-") && n.ends_with(".log")
            })
            .collect();
        seg_logs.sort();
        std::fs::remove_file(&seg_logs[0]).unwrap();
        assert_eq!(files2.finish().unwrap(), 1);
        assert_eq!(log.stats().removes_failed, 1);

        // Crash before `finish`: reopen sweeps orphaned segment files below manifest.first_lsn.
        let p2 = payload(100, 512);
        log.append(&[(meta(100), p2.as_slice())]).unwrap();
        assert!(log.seal_active().unwrap());
        log.wait_index().unwrap();
        let (segs, _) = log.segments();
        let end_crash = segs[0].end;
        let segs_on_disk = || {
            let mut v: Vec<String> = std::fs::read_dir(d.path())
                .unwrap()
                .flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with("seg-") && n.ends_with(".log"))
                .collect();
            v.sort();
            v
        };
        let before = segs_on_disk();
        let (floor3, unrun) = log.begin_drop(end_crash, false).unwrap();
        assert_eq!(floor3, end_crash);
        std::mem::forget(unrun); // the crash: the manifest is durable, the files stay
        drop(log);
        assert_eq!(segs_on_disk(), before, "a file went before `finish`");

        let reopened = Log::open(c).unwrap();
        assert_eq!(reopened.first_lsn(), end_crash);
        // the dropped segment's file is swept, the rest stay
        assert_eq!(segs_on_disk(), before[1..], "not swept: {before:?}");
    }
}
