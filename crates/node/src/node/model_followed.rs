use super::*;
use proptest::prelude::*;

const STREAMS: [&str; 3] = ["a", "b", "c"];
const WITHIN: u64 = 60_000;
/// The test's clock starts here (ms): deletes and passes are at its times.
const T0: u64 = 1_000_000_000_000;

#[derive(Clone, Debug)]
enum Step {
    /// Batches of a stream, its writer at its epoch now.
    Give(usize, u8),
    Delete(usize),
    /// The clock moves on, by a part of the bound.
    Wait(u8),
    Pass,
    Restart,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (0..STREAMS.len(), 1..12u8).prop_map(|(s, n)| Step::Give(s, n)),
        2 => (0..STREAMS.len()).prop_map(Step::Delete),
        2 => (1..8u8).prop_map(Step::Wait),
        3 => Just(Step::Pass),
        1 => Just(Step::Restart),
    ]
}

fn config(dir: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    (c.segment_size, c.delete_within_ms) = (64 << 10, WITHIN);
    c
}

/// A batch's bytes say whose they are, so the disk can be searched for them.
fn marker(log: &LogId, seq: u64) -> Vec<u8> {
    format!("<{}:{}:{}>", log.stream, log.epoch, seq).into_bytes()
}

fn batch(log: &LogId, seq: u64) -> Batch {
    let payload = marker(log, seq).repeat(150);
    Batch::parse(Batch::encode(log, seq, &[(seq, &payload[..])]).unwrap()).unwrap()
}

/// Whether any file under the node's data directory holds `bytes`.
fn on_disk(dir: &std::path::Path, bytes: &[u8]) -> bool {
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let path = e.path();
            if path.is_dir() {
                todo.push(path);
            } else if let Ok(b) = std::fs::read(&path)
                && b.windows(bytes.len()).any(|w| w == bytes)
            {
                return true;
            }
        }
    }
    false
}

fn read(node: &Node, stream: &str) -> Vec<Bytes> {
    let (mut out, mut cursor) = (vec![], Default::default());
    loop {
        let (batches, next) = node.store.read_cursor(stream, &cursor, 1 << 20).unwrap();
        if batches.is_empty() {
            return out;
        }
        out.extend(batches);
        cursor = next;
    }
}

fn disk_gauge(node: &Node) -> String {
    let m = node.metrics();
    let line = m
        .lines()
        .find(|l| l.starts_with("icecore_deleted_oldest_seconds{copy=\"disk\"}"));
    line.unwrap().rsplit(' ').next().unwrap().to_string()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// Why: a delete is logical, and the service publishes when its bytes are gone
    /// (the design notes, S3). After a pass at least half the bound after a delete, no file
    /// of the node holds any byte of what it deleted, its active segment, a restart and
    /// later batches of the streams notwithstanding; what the other streams hold is all
    /// still served; and what is left doomed is younger than that.
    #[test]
    fn a_pass_half_the_bound_after_a_delete_leaves_none_of_its_bytes_on_disk(
        steps in prop::collection::vec(step(), 1..40)
    ) {
        follow(steps)?;
    }
}

/// Why: the counterexample CI found (an earlier change's run 46791050344): a stream deleted again
/// after a pass removed its bytes doomed its old top, below the log's first LSN, where no
/// segment was left to clear the step, and the node said for good that a delete was not
/// followed (`Inner::doom`, Held).
#[test]
fn a_stream_deleted_again_after_a_pass_leaves_nothing_doomed() {
    use Step::*;
    let steps = vec![
        Give(0, 4),
        Give(0, 7),
        Give(1, 10),
        Give(0, 3),
        Delete(0),
        Give(2, 3),
        Give(0, 5),
        Wait(4),
        Give(0, 11),
        Delete(2),
        Give(0, 7),
        Restart,
        Pass,
        Delete(2),
        Wait(4),
        Pass,
    ];
    follow(steps).unwrap();
}

fn follow(steps: Vec<Step>) -> Result<(), TestCaseError> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    rt.block_on(async {
        let mut node = Node::open(config(dir.path())).await.unwrap();
        let mut clock = T0;
        let mut epoch = [1u64; 3];
        let mut next = [0u64; 3];
        let mut held: [Vec<Bytes>; 3] = Default::default();
        // what each delete doomed, and when it was made
        let mut doomed: Vec<(Vec<u8>, u64)> = vec![];
        for step in steps {
            match step {
                Step::Give(s, n) => {
                    let log = LogId {
                        stream: STREAMS[s].into(),
                        writer: "w".into(),
                        epoch: epoch[s],
                    };
                    let batches: Vec<Batch> = (next[s]..next[s] + n as u64)
                        .map(|q| batch(&log, q))
                        .collect();
                    for got in node.take(&batches).await.unwrap() {
                        prop_assert_eq!(got, Ok(true));
                    }
                    held[s].extend(batches.into_iter().map(|b| b.bytes));
                    next[s] += n as u64;
                }
                Step::Delete(s) => {
                    epoch[s] += 1;
                    let log = |e| LogId {
                        stream: STREAMS[s].into(),
                        writer: "w".into(),
                        epoch: e,
                    };
                    doomed.extend((0..next[s]).map(|q| (marker(&log(epoch[s] - 1), q), clock)));
                    let seq = node.floor_seq.fetch_add(1, Ordering::Relaxed);
                    let event = encode_floor(STREAMS[s], epoch[s]);
                    let record = Batch::encode(&node.floor_log, seq, &[(clock * 1000, &event)]);
                    let got = node.take(&[Batch::parse(record.unwrap()).unwrap()]).await;
                    prop_assert_eq!(got.unwrap(), [Ok(true)]);
                    (held[s], next[s]) = (vec![], 0);
                }
                Step::Wait(parts) => clock += WITHIN / 8 * parts as u64,
                Step::Restart => {
                    drop(node);
                    node = Node::open(config(dir.path())).await.unwrap();
                }
                Step::Pass => {
                    let due = |d: &u64| clock >= d + WITHIN / 2;
                    // (nothing due: the pass rewrites nothing for a delete)
                    let before = node.store.oldest_doomed();
                    let none_due = before.is_none_or(|t| !due(&t));
                    // (the active segment is sealed once a spare is ready: a pass
                    // finds none at once after one that removed files)
                    for _ in 0..50 {
                        node.apply_retention_at(clock).await.unwrap();
                        let left = doomed.iter().any(|(m, d)| due(d) && on_disk(dir.path(), m))
                            || node.store.oldest_doomed().is_some_and(|t| due(&t));
                        if !left {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    for (m, d) in &doomed {
                        prop_assert!(
                            !due(d) || !on_disk(dir.path(), m),
                            "{}",
                            String::from_utf8_lossy(m)
                        );
                    }
                    prop_assert!(node.store.oldest_doomed().is_none_or(|t| !due(&t)));
                    if none_due {
                        prop_assert_eq!(node.store.oldest_doomed(), before);
                    }
                    doomed.retain(|(_, d)| !due(d));
                }
            }
            for (s, stream) in STREAMS.iter().enumerate() {
                prop_assert_eq!(&read(&node, stream), &held[s], "{}", stream);
            }
            let gauge = disk_gauge(&node);
            prop_assert_eq!(
                gauge == "0",
                node.store.oldest_doomed().is_none(),
                "{}",
                gauge
            );
            prop_assert!(
                node.metrics()
                    .contains("\nicecore_delete_within_seconds 60\n")
            );
        }
        Ok(())
    })
}

/// Why: a delete's bytes must leave the disk, and a spare file keeps the bytes it held
/// until a roll writes over them; what the node cap drops was no delete's, and its
/// files are kept as spares, as before (a spare is a segment the log need not zero).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cap_s_drop_keeps_its_files_as_spares_and_a_delete_s_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(dir.path());
    c.retention_bytes = Some(256 << 10);
    let node = Node::open(c).await.unwrap();
    let spares = |m: &[u8]| {
        let files = std::fs::read_dir(dir.path().join("log")).unwrap().flatten();
        let spares = files.filter(|e| e.file_name().to_string_lossy().starts_with("spare-"));
        spares
            .filter(|e| {
                std::fs::read(e.path())
                    .unwrap()
                    .windows(m.len())
                    .any(|w| w == m)
            })
            .count()
    };
    let log = LogId {
        stream: STREAMS[0].into(),
        writer: "w".into(),
        epoch: 1,
    };
    let batches: Vec<Batch> = (0..400).map(|q| batch(&log, q)).collect();
    for b in batches.chunks(20) {
        node.take(b).await.unwrap();
        node.apply_retention_at(T0).await.unwrap();
    }
    assert!(read(&node, STREAMS[0]).len() < 400, "the cap dropped some");
    // (the bytes of any of the log's batches: they begin "<a:1:")
    let any = &marker(&log, 0)[..5];
    assert!(spares(any) > 0, "kept as a spare, with the bytes it held");
    let seq = node.floor_seq.fetch_add(1, Ordering::Relaxed);
    let record = Batch::encode(
        &node.floor_log,
        seq,
        &[(T0 * 1000, &encode_floor(STREAMS[0], 2))],
    );
    node.take(&[Batch::parse(record.unwrap()).unwrap()])
        .await
        .unwrap();
    for _ in 0..50 {
        node.apply_retention_at(T0 + WITHIN).await.unwrap();
        if !on_disk(dir.path(), any) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !on_disk(dir.path(), any),
        "a delete's drop removes its files"
    );
}

/// The node is given the stream's delete below `epoch`, made at `at` (ms).
async fn delete_at(node: &Node, stream: &str, epoch: u64, at: u64) {
    let seq = node.floor_seq.fetch_add(1, Ordering::Relaxed);
    let record = Batch::encode(
        &node.floor_log,
        seq,
        &[(at * 1000, &encode_floor(stream, epoch))],
    );
    let got = node.take(&[Batch::parse(record.unwrap()).unwrap()]).await;
    assert_eq!(got.unwrap(), [Ok(true)]);
}

fn log(stream: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    }
}

/// Why: a node's own bounds may drop a deleted stream's segments long before its rewrite
/// is due (review of an earlier change, finding 1). The drop removes their files, as the rewrite's
/// does, rather than keep them as spares; and the node still says the delete is not
/// followed until the spares and the active segment's tail, which may hold what earlier
/// drops held, are scrubbed (the Followed model, RemoveDoomed, Residue).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_s_segments_the_cap_drops_before_the_rewrite_leave_no_spare_with_them() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(dir.path());
    c.retention_bytes = Some(256 << 10);
    let node = Node::open(c).await.unwrap();
    let (gone, kept) = (log(STREAMS[1]), log(STREAMS[2]));
    let batches: Vec<Batch> = (0..60).map(|q| batch(&gone, q)).collect();
    node.take(&batches).await.unwrap();
    delete_at(&node, STREAMS[1], 2, T0).await;
    assert_eq!(read(&node, STREAMS[1]).len(), 0);
    // (the cap drops the deleted stream's segments, long before half the bound)
    let any = &marker(&gone, 0)[..5];
    // (checked at the pass that drops them: a roll after it would write over a spare)
    for q in (0..600).step_by(20) {
        let batches: Vec<Batch> = (q..q + 20).map(|q| batch(&kept, q)).collect();
        node.take(&batches).await.unwrap();
        node.apply_retention_at(T0 + 1).await.unwrap();
        if node.store.doomed_to(u64::MAX).is_none() {
            break;
        }
    }
    assert_eq!(node.store.doomed_to(u64::MAX), None, "the cap dropped them");
    assert!(
        !on_disk(dir.path(), any),
        "no file holds the deleted stream's bytes"
    );
    assert!(
        node.store.oldest_doomed() == Some(T0),
        "the spares are still to scrub"
    );
    for _ in 0..50 {
        node.apply_retention_at(T0 + WITHIN).await.unwrap();
        if node.store.oldest_doomed().is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(node.store.oldest_doomed(), None);
}

/// Why: a scrub that fails (an I/O error) must not stop the node's own bounds, or its
/// disk fills (re-review of an earlier change): the pass drops what the cap drops, checkpoints and goes
/// on, the residue stays and is said, and a later pass scrubs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scrub_that_fails_keeps_the_residue_and_stops_no_other_retention() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(dir.path());
    c.retention_bytes = Some(256 << 10);
    let node = Node::open(c.clone()).await.unwrap();
    let (gone, kept) = (log(STREAMS[1]), log(STREAMS[2]));
    let batches: Vec<Batch> = (0..60).map(|q| batch(&gone, q)).collect();
    node.take(&batches).await.unwrap();
    delete_at(&node, STREAMS[1], 2, T0).await;
    // (the cap drops the deleted stream's segments)
    let mut q = 0;
    while node.store.doomed_to(u64::MAX).is_some() && q < 600 {
        let batches: Vec<Batch> = (q..q + 20).map(|q| batch(&kept, q)).collect();
        node.take(&batches).await.unwrap();
        node.apply_retention_at(T0 + 1).await.unwrap();
        q += 20;
    }
    let batches: Vec<Batch> = (q..q + 200).map(|q| batch(&kept, q)).collect();
    node.take(&batches).await.unwrap();
    // (restarted: the open counts every sealed segment's slack as still to scrub; the
    // newest one's file a directory now, so the scrub cannot open it)
    drop(node);
    let node = Node::open(c).await.unwrap();
    let mut segs: Vec<std::path::PathBuf> = std::fs::read_dir(dir.path().join("log"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("seg-"))
        .collect();
    segs.sort();
    // (the last is the active segment's)
    let seg = segs[segs.len() - 2].clone();
    let held = std::fs::read(&seg).unwrap();
    std::fs::remove_file(&seg).unwrap();
    std::fs::create_dir(&seg).unwrap();
    let first = node.wal.reader.first_lsn();
    node.apply_retention_at(T0 + WITHIN).await.unwrap();
    assert!(
        node.wal.reader.first_lsn() > first,
        "the cap dropped all the same"
    );
    assert_eq!(
        node.store.oldest_doomed(),
        Some(T0),
        "still to scrub, and said"
    );
    std::fs::remove_dir(&seg).unwrap();
    std::fs::write(&seg, &held).unwrap();
    for _ in 0..50 {
        node.apply_retention_at(T0 + WITHIN).await.unwrap();
        if node.store.oldest_doomed().is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(node.store.oldest_doomed(), None);
}

/// Why: what the rewrite for a delete copies is within retention: other streams'
/// acknowledged batches (review of an earlier change, finding 2). A record that does not read (a
/// transient error, here a byte damaged and then put back) must stop the rewrite before
/// anything is dropped, not go with its segment as the cap's drops let it; the next pass
/// does it all (the Followed model, Abort).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_that_fails_in_the_rewrite_drops_nothing_and_loses_no_batch() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(dir.path());
    c.tail_cache_bytes = 0;
    let node = Node::open(c).await.unwrap();
    let (gone, kept) = (log(STREAMS[1]), log(STREAMS[2]));
    for q in 0..20 {
        node.take(&[batch(&gone, q), batch(&kept, q)])
            .await
            .unwrap();
    }
    let held: Vec<Bytes> = read(&node, STREAMS[2]);
    delete_at(&node, STREAMS[1], 2, T0).await;
    // (the pass seals the active segment and rewrites: a record of `kept` damaged first)
    node.wal.seal_when_ready().await.unwrap();
    node.store.absorb();
    let m = marker(&kept, 7);
    let seg = std::fs::read_dir(dir.path().join("log"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name().unwrap().to_string_lossy().starts_with("seg-")
                && std::fs::read(p).unwrap().windows(m.len()).any(|w| w == m)
        })
        .unwrap();
    let mut bytes = std::fs::read(&seg).unwrap();
    let at = bytes.windows(m.len()).position(|w| w == m).unwrap() + 40;
    bytes[at] ^= 0xff;
    std::fs::write(&seg, &bytes).unwrap();
    node.apply_retention_at(T0 + WITHIN).await.unwrap();
    assert!(seg.exists(), "nothing dropped");
    assert!(on_disk(dir.path(), &marker(&gone, 0)), "the rewrite waits");
    bytes[at] ^= 0xff;
    std::fs::write(&seg, &bytes).unwrap();
    for _ in 0..50 {
        node.apply_retention_at(T0 + WITHIN).await.unwrap();
        if !on_disk(dir.path(), &marker(&gone, 0)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!on_disk(dir.path(), &marker(&gone, 0)));
    assert!(
        read(&node, STREAMS[2]) == held,
        "every batch of the other stream"
    );
}

/// The node of `dir` given `rounds` batches of a stream deleted at T0 and of one that is
/// kept, every one of them in a sealed segment: what the kept one holds.
async fn deleted_and_sealed(dir: &std::path::Path, rounds: u64) -> (Arc<Node>, Vec<Bytes>) {
    let mut c = config(dir);
    c.tail_cache_bytes = 0;
    // (the spares come late, as on a loaded runner's disk: none is ready as the seal is
    // asked for, and the seal waits for one)
    let spares = Arc::new(std::sync::Mutex::new(()));
    c.storage_failpoints.hold_spare = Some(spares.clone());
    // (held on a thread of its own until told: a guard is not held across awaits)
    let (held, release) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
    std::thread::spawn(move || {
        let _g = spares.lock().unwrap();
        held.0.send(()).unwrap();
        let _ = release.1.recv();
    });
    held.1.recv().unwrap();
    let node = Node::open(c).await.unwrap();
    let (gone, kept) = (log(STREAMS[1]), log(STREAMS[2]));
    for q in 0..rounds {
        node.take(&[batch(&gone, q), batch(&kept, q)])
            .await
            .unwrap();
    }
    let held = read(&node, STREAMS[2]);
    delete_at(&node, STREAMS[1], 2, T0).await;
    // (the open's spare taken by the first roll, none made since)
    assert!(!node.wal.spare_ready(), "the spares are held");
    release.0.send(()).unwrap();
    node.wal.seal_when_ready().await.unwrap();
    node.store.absorb();
    (node, held)
}

/// Passes at the bound until the deleted stream's bytes are off the disk (at most 50).
async fn until_followed(node: &Node, dir: &std::path::Path) {
    for _ in 0..50 {
        node.apply_retention_at(T0 + WITHIN).await.unwrap();
        if !on_disk(dir, &marker(&log(STREAMS[1]), 0)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the deleted stream's bytes are still on the disk");
}

/// Why: the rewrite copies everything in its segments that every stream retains, so a
/// segment's index or a dormant stream's summary that does not read is no batch to leave
/// behind (review of an earlier change, finding 2; the FollowedDisk model, Abort): the rewrite stops there,
/// drops nothing, and goes on once it reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_or_a_summary_that_does_not_read_stops_the_rewrite_and_drops_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (node, held) = deleted_and_sealed(dir.path(), 20).await;
    let first = node.wal.reader.first_lsn();
    // (a summary: the kept stream out of RAM, its summary refused)
    node.checkpoint().await.unwrap();
    let idle = crate::store::Dormancy {
        idle_ms: 0,
        budget: 0,
    };
    node.store.evict(idle, 0);
    node.store.set_failpoint(Some("summary:read"));
    let _ = node.apply_retention_at(T0 + WITHIN).await;
    node.store.set_failpoint(None);
    assert_eq!(node.wal.reader.first_lsn(), first, "nothing dropped");
    assert!(on_disk(dir.path(), &marker(&log(STREAMS[1]), 0)));
    // (an index: the sealed segment's, cut short after the node opened it)
    drop(node);
    let mut c = config(dir.path());
    // (a class: the cap's look at the segment's streams reads the index too)
    c.streams.insert("z/*".into(), StreamConfig::default());
    c.tail_cache_bytes = 0;
    let node = Node::open(c).await.unwrap();
    let idx = std::fs::read_dir(dir.path().join("log"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "idx"))
        .unwrap();
    let bytes = std::fs::read(&idx).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&idx)
        .unwrap()
        .set_len(0)
        .unwrap();
    let _ = node.apply_retention_at(T0 + WITHIN).await;
    assert_eq!(node.wal.reader.first_lsn(), first, "nothing dropped");
    std::fs::write(&idx, &bytes).unwrap();
    until_followed(&node, dir.path()).await;
    assert!(
        read(&node, STREAMS[2]) == held,
        "every batch of the other one"
    );
}

/// Why: the rewrite removes the files it drops, and one whose removal fails must not fail
/// the pass: it is counted and said, and the next open removes it (below every segment
/// the manifest lists).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_file_whose_removal_fails_fails_no_pass() {
    let dir = tempfile::tempdir().unwrap();
    let (node, held) = deleted_and_sealed(dir.path(), 20).await;
    let mut segs: Vec<std::path::PathBuf> = std::fs::read_dir(dir.path().join("log"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("seg-"))
        .collect();
    segs.sort();
    // (the oldest, doomed: a directory with a file in it, which no removal of a file takes)
    let seg = segs[0].clone();
    std::fs::remove_file(&seg).unwrap();
    std::fs::create_dir(&seg).unwrap();
    std::fs::write(seg.join("x"), b"x").unwrap();
    let first = node.wal.reader.first_lsn();
    node.apply_retention_at(T0 + WITHIN).await.unwrap();
    assert!(node.wal.reader.first_lsn() > first, "dropped");
    assert!(seg.exists(), "not removed");
    assert!(
        read(&node, STREAMS[2]) == held,
        "every batch of the other one"
    );
    std::fs::remove_dir_all(&seg).unwrap();
}

/// Why: a rewrite copies what streams retain before it drops anything, so the copies need
/// room, and a long one must not hold appends behind a whole log's copy (review of an earlier change):
/// it waits while the volume has less than twice the copies free, and copies a pass's
/// worth at a time (`DOOM_PASS_BYTES`), each pass dropping what it copied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_rewrite_goes_a_pass_s_worth_at_a_time_and_waits_for_room() {
    let waiting = |n: &Node| {
        let m = n.metrics();
        let name = "icecore_deleted_rewrite_waiting_bytes ";
        m.lines()
            .find_map(|l| l.strip_prefix(name)?.parse::<u64>().ok())
            .unwrap()
    };
    // (a pass's worth is one segment past the first copy: the first pass drops the first
    // segment only, the next the second; as many passes as segments)
    let dir = tempfile::tempdir().unwrap();
    let (node, held) = deleted_and_sealed(dir.path(), 100).await;
    let segs = node.wal.reader.sealed();
    assert!(segs.len() >= 3, "segments to rewrite");
    node.doom_pass.store(0, Ordering::Relaxed);
    node.free_seen.store(0, Ordering::Relaxed);
    node.apply_retention_at(T0 + WITHIN).await.unwrap();
    assert_eq!(node.wal.reader.first_lsn(), segs[0].0, "no room: it waits");
    let wants = waiting(&node);
    assert!(wants > 0, "and says what it would copy");
    // (room for twice the copies, less a byte: it waits; twice: it goes)
    node.free_seen.store(2 * wants - 1, Ordering::Relaxed);
    node.apply_retention_at(T0 + WITHIN).await.unwrap();
    assert_eq!(
        node.wal.reader.first_lsn(),
        segs[0].0,
        "less than twice: it waits"
    );
    node.free_seen.store(2 * wants, Ordering::Relaxed);
    node.apply_retention_at(T0 + WITHIN).await.unwrap();
    assert_eq!(waiting(&node), 0, "it does not wait");
    assert_eq!(
        node.wal.reader.first_lsn(),
        segs[1].0,
        "a segment's worth dropped"
    );
    node.free_seen.store(u64::MAX, Ordering::Relaxed);
    node.apply_retention_at(T0 + WITHIN).await.unwrap();
    assert_eq!(node.wal.reader.first_lsn(), segs[2].0, "the next");
    until_followed(&node, dir.path()).await;
    assert!(
        read(&node, STREAMS[2]) == held,
        "every batch of the other one"
    );
    // (by default a pass's worth is far more than this: one pass rewrites it all)
    let dir = tempfile::tempdir().unwrap();
    let (node, _) = deleted_and_sealed(dir.path(), 100).await;
    let segs = node.wal.reader.sealed();
    node.apply_retention_at(T0 + WITHIN).await.unwrap();
    assert!(
        node.wal.reader.first_lsn() >= segs.last().unwrap().1,
        "all in one pass"
    );
}

/// Why: a rewrite that waits for room must not hold back the cap: the cap's drop of the
/// oldest segments goes on, with its copies of what streams retain in them (`kept_below`),
/// and only the delete's segments wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rewrite_that_waits_for_room_lets_the_cap_drop_with_its_copies() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(dir.path());
    c.tail_cache_bytes = 0;
    c.retention_bytes = Some(200 << 10);
    // (the kept stream retains its batches through the cap: the cap copies them)
    let own = StreamConfig {
        retention_ms: Some(1 << 40),
        ..Default::default()
    };
    c.streams.insert(STREAMS[2].into(), own);
    let node = Node::open(c).await.unwrap();
    let (gone, kept) = (log(STREAMS[1]), log(STREAMS[2]));
    for q in 0..100 {
        node.take(&[batch(&gone, q), batch(&kept, q)])
            .await
            .unwrap();
    }
    let held = read(&node, STREAMS[2]);
    delete_at(&node, STREAMS[1], 2, T0).await;
    node.wal.seal_when_ready().await.unwrap();
    node.store.absorb();
    let first = node.wal.reader.first_lsn();
    node.free_seen.store(0, Ordering::Relaxed);
    node.apply_retention_at(T0 + WITHIN).await.unwrap();
    let waiting = node.metrics();
    assert!(
        !waiting.contains("icecore_deleted_rewrite_waiting_bytes 0\n"),
        "the rewrite waits"
    );
    assert!(node.wal.reader.first_lsn() > first, "the cap dropped");
    assert!(read(&node, STREAMS[2]) == held, "with its copies");
}

/// Why: the bound is what the service states; an operator's config that does not name
/// it follows deletes within a week.
#[test]
fn a_config_that_does_not_name_the_bound_follows_deletes_within_a_week() {
    let c: NodeConfig = serde_json::from_value(serde_json::json!({
        "id": 0, "domain": "a", "data_dir": "/d", "token": "t", "listen_tcp": null, "peers": [],
    }))
    .unwrap();
    assert_eq!(c.delete_within_ms, 7 * 24 * 3600 * 1000);
}
