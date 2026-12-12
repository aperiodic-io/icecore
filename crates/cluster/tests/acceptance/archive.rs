//! The off-site archive and a restore (features/archive.feature): one node of each stream
//! archives it to its tenant's destination as an operator configures them, and an empty
//! cluster is restored from the stores alone with the operator's commands.

use super::*;
use std::collections::BTreeMap;

pub(crate) fn store(w: &Mesh) -> PathBuf {
    w.root().join("archive")
}

/// Every node's config, edited as an operator would and the nodes restarted on it.
pub(crate) async fn reconfigure(w: &Mesh, edit: impl Fn(&mut serde_json::Value)) {
    for i in 0..w.n {
        w.kill(i);
        let p = w.root().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        edit(&mut v);
        std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    }
}

pub(crate) async fn start_all(w: &Mesh) {
    for i in 0..w.n {
        w.start(i);
    }
    for i in 0..w.n {
        w.wait_ready(i).await;
    }
}

#[given(
    regex = r#"^a (\d+)-node cluster with (\d+) MiB segments(?: and (\d+) MiB retention)?(, where the nodes keep the control plane)?, archived every second to (a directory|the S3 stand-in)(?: and to the destinations "(\w+)" and "(\w+)")?$"#
)]
#[allow(clippy::too_many_arguments)]
async fn archived_cluster(
    w: &mut Mesh,
    n: usize,
    seg_mb: u64,
    retention_mb: String,
    control: String,
    to: String,
    one: String,
    two: String,
) {
    let none = String::new;
    crate::cluster(
        w,
        n,
        seg_mb,
        retention_mb,
        none(),
        none(),
        none(),
        none(),
        none(),
        none(),
        control,
        none(),
        none(),
        none(),
        none(),
        none(),
    )
    .await;
    std::fs::create_dir_all(store(w)).unwrap();
    // as an operator writes it (a node is taken for gone after 6 s without a heartbeat, and a
    // pack compaction put again goes a second after its rewrite)
    let url = |dir: PathBuf| format!("file://{}", dir.display());
    let mut archive = serde_json::json!({
        "url": url(store(w)), "interval_ms": 1000, "timeout_ms": 2000, "takeover_ms": 6000,
        "compact_grace_ms": 1000,
    });
    if to == "the S3 stand-in" {
        archive = crate::tiered::s3_store(w, &store(w), archive).await;
    }
    for name in [one, two].iter().filter(|n| !n.is_empty()) {
        std::fs::create_dir_all(dest(w, name)).unwrap();
        archive["destinations"][name] = serde_json::json!({ "url": url(dest(w, name)) });
    }
    reconfigure(w, |v| v["object_store"] = archive.clone()).await;
    start_all(w).await;
}

/// The archive's objects of a writer log's own (an archive before packs wrote them), and its
/// packs, by a walk of its directory.
fn objects(w: &Mesh) -> (usize, usize) {
    fn walk(dir: &std::path::Path, out: &mut Vec<PathBuf>) {
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            match e.path().is_dir() {
                true => walk(&e.path(), out),
                false => out.push(e.path()),
            }
        }
    }
    let mut all = vec![];
    walk(&store(w), &mut all);
    let under = |part: &str| {
        let of = |p: &&PathBuf| p.components().any(|c| c.as_os_str() == part);
        all.iter().filter(of).count()
    };
    (under("log"), under("pack"))
}

#[then(
    regex = r"^the archive holds the writers' chunks in packs, fewer than the writers, and no object of a writer log's own$"
)]
async fn all_packed(w: &mut Mesh) {
    let (own, packs) = objects(w);
    assert_eq!(own, 0, "objects of a writer log's own");
    assert!(
        packs > 0 && packs < w.writers.len(),
        "{packs} packs of {} writers",
        w.writers.len()
    );
}

#[then(
    regex = r"^within (\d+) seconds every node's metrics say no delete is left to follow in the archive$"
)]
async fn deletes_followed(w: &mut Mesh, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let mut left = vec![];
        for i in up(w) {
            let late = series(w, i, "icecore_deleted_oldest_seconds").await;
            if late.get("archive").is_none_or(|v| *v > 0.0) {
                left.push((i, late));
            }
        }
        if left.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "still: {left:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A named destination's directory.
fn dest(w: &Mesh, name: &str) -> PathBuf {
    match name {
        "default" => store(w),
        name => w.root().join(format!("archive-{name}")),
    }
}

#[when(regex = r#"^(?:the archive's store|destination "(\w+)") is unreachable$"#)]
async fn store_away(w: &mut Mesh, name: String) {
    // a file where the store's directory was: every call fails (as root too)
    let dir = dest(w, if name.is_empty() { "default" } else { &name });
    std::fs::rename(&dir, dir.with_extension("away")).unwrap();
    std::fs::write(&dir, b"not a directory").unwrap();
}

#[when(regex = r#"^(?:the archive's store|destination "(\w+)") is back$"#)]
async fn store_back(w: &mut Mesh, name: String) {
    let dir = dest(w, if name.is_empty() { "default" } else { &name });
    std::fs::remove_file(&dir).unwrap();
    std::fs::rename(dir.with_extension("away"), &dir).unwrap();
}

/// A series of node `i`, by destination: `name{destination="..."} value`.
pub(crate) async fn series(w: &Mesh, i: usize, name: &str) -> BTreeMap<String, f64> {
    let m = scrape(w, i).await;
    let of = |l: &&str| l.split(['{', ' ']).next() == Some(name);
    let sample = |l: &str| {
        let dest = l.split('"').nth(1).unwrap_or_default().to_string();
        (dest, l.rsplit(' ').next().unwrap().parse().unwrap())
    };
    let found: BTreeMap<_, _> = (series_of(&m).into_iter().filter(of).map(sample)).collect();
    assert!(!found.is_empty(), "node {i} has no {name}:\n{m}");
    found
}

/// The largest of a series of node `i` over its destinations.
pub(crate) async fn gauge(w: &Mesh, i: usize, name: &str) -> f64 {
    series(w, i, name).await.into_values().fold(0.0, f64::max)
}

/// The nodes that are up.
pub(crate) fn up(w: &Mesh) -> Vec<usize> {
    let procs = w.procs.lock().unwrap();
    (0..w.n).filter(|i| procs[*i].is_some()).collect()
}

#[then(
    regex = r#"^within (\d+) seconds every node's metrics say (?:the archive|destination "(\w+)") holds all it is to archive$"#
)]
async fn caught_up(w: &mut Mesh, secs: u64, name: String) {
    // (a node archives the streams it is the first of the list for: none is behind with
    // its own, and between them they have put chunks. A batch acknowledged on the others
    // and not yet on the stream's archiver is in no node's lag: it is in the others'
    // under-replicated count until repair brings it, and then in the archiver's lag. So
    // the operator reads both, that one first.)
    let began = Instant::now();
    loop {
        let (mut behind, mut chunks) = (vec![], 0.0);
        for i in up(w) {
            let under = gauge(w, i, "icecore_under_replicated_batches").await;
            if under > 0.0 {
                behind.push((i, f64::NAN));
            }
        }
        for i in up(w) {
            let lag = series(w, i, "icecore_archive_lag_seconds").await;
            let put = series(w, i, "icecore_archive_chunks_total").await;
            let of = |s: &BTreeMap<String, f64>| match name.is_empty() {
                true => s.values().copied().fold(0.0, f64::max),
                false => s[&name],
            };
            chunks += of(&put);
            if of(&lag) > 0.0 {
                behind.push((i, of(&lag)));
            }
        }
        if behind.is_empty() && chunks > 0.0 {
            break;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "behind (node, seconds): {behind:?}; {chunks} chunks\n{}\n{}",
            scrape(w, 0)
                .await
                .lines()
                .filter(|l| l.contains("archive"))
                .collect::<Vec<_>>()
                .join("\n"),
            w.node_log(0)
                .lines()
                .filter(|l| l.contains("archive"))
                .take(8)
                .collect::<Vec<_>>()
                .join("\n")
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!(
        "      (the archive caught up {:.1} s after the step before)",
        began.elapsed().as_secs_f64()
    );
}

#[then(
    regex = r#"^within (\d+) seconds every node's metrics count failed passes of (?:the archive|destination "(\w+)"), and how far it is behind$"#
)]
async fn behind(w: &mut Mesh, secs: u64, name: String) {
    let name = if name.is_empty() {
        "default".to_string()
    } else {
        name
    };
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in up(w) {
        loop {
            let failed = series(w, i, "icecore_archive_failures_total").await[&name];
            let lag = series(w, i, "icecore_archive_lag_seconds").await[&name];
            if failed > 0.0 && lag > 1.0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {i}: {failed} failures, {lag} s behind"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

#[then(regex = r"^the nodes' metrics count sequences the archive never held$")]
async fn skipped(w: &mut Mesh) {
    let mut all = 0.0;
    for i in up(w) {
        all += gauge(w, i, "icecore_archive_skipped_total").await;
    }
    assert!(all > 0.0);
}

/// A live chunk in the archive: its pack, and its range and place in it.
pub(crate) struct Packed {
    pub(crate) pack: PathBuf,
    pub(crate) from: u64,
    pub(crate) to: u64,
    pub(crate) off: u64,
    pub(crate) len: u64,
}

/// The live chunks of each writer log under a destination's directory (or a scope of it), in
/// order, by the packs' indexes and marks as a restore judges them (`Stored::dead`).
pub(crate) fn chunks_in(dir: &Path) -> BTreeMap<LogId, Vec<Packed>> {
    use icecore_cluster::archive::{Entry, Held, Stored, pack_index};
    let (mut packs, mut dirs) = (vec![], vec![dir.to_path_buf()]);
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            match e.file_type().unwrap().is_dir() {
                true => dirs.push(e.path()),
                false => packs.push(e.path()),
            }
        }
    }
    // (a pack's staging file, `<name>#<n>`, is no object: the store's listing leaves it out,
    // as a PUT cut short by a kill leaves it)
    packs.retain(|p| p.components().any(|c| c.as_os_str() == "pack"));
    packs.retain(|p| {
        !p.file_name()
            .is_some_and(|n| n.to_string_lossy().contains('#'))
    });
    packs.sort();
    let mut view: BTreeMap<LogId, (Stored, Vec<Packed>)> = BTreeMap::new();
    for (at, pack) in packs.iter().enumerate() {
        let b = std::fs::read(pack).unwrap_or_default();
        for (log, entry) in pack_index(&b, b.len() as u64).into_iter().flatten() {
            let (s, chunks) = view.entry(log).or_default();
            match entry {
                Entry::Chunk {
                    from,
                    to,
                    begin,
                    era,
                    off,
                    len,
                } => {
                    s.chunks.push(Held {
                        from,
                        to,
                        begin,
                        era,
                        at,
                    });
                    let pack = pack.clone();
                    chunks.push(Packed {
                        pack,
                        from,
                        to,
                        off,
                        len,
                    });
                }
                Entry::Floor(f) => s.floors.push((f, at)),
                Entry::Tomb => s.tombs.push(at),
            }
        }
    }
    let mut out = BTreeMap::new();
    for (log, (s, chunks)) in view {
        let mut live: Vec<Packed> = (s.chunks.iter().zip(chunks))
            .filter(|(h, _)| !s.dead(h))
            .map(|c| c.1)
            .collect();
        live.sort_by_key(|c| (c.from, c.to));
        if !live.is_empty() {
            out.insert(log, live);
        }
    }
    out
}

#[then(
    regex = r"^the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node$"
)]
async fn once(w: &mut Mesh) {
    let ws = w.writers.last().unwrap();
    // (from a node that runs: one may have been killed)
    let batches = w
        .fetch(up(w)[0], ws, &(0..ws.acked).collect::<Vec<_>>())
        .await;
    let logical: u64 = batches.iter().map(|b| b.bytes.len() as u64).sum();
    let files: Vec<Packed> = chunks_in(&store(w)).into_values().flatten().collect();
    let stored: u64 = files.iter().map(|c| c.len).sum();
    let named: u64 = files.iter().map(|c| c.to - c.from).sum();
    println!(
        "      ({} batches of {logical} bytes on each of {} nodes; the archive: {} chunks of {stored} bytes, {:.3} of one copy)",
        ws.acked,
        w.n,
        files.len(),
        stored as f64 / logical as f64
    );
    assert_eq!(named, ws.acked, "each sequence in one chunk");
    assert!(
        stored < logical + logical / 20,
        "{stored} bytes for {logical}"
    );
}

/// The one node that put the archive's chunks so far, by the nodes' metrics.
async fn archiver(w: &Mesh) -> usize {
    let mut put = vec![];
    for i in 0..w.n {
        put.push(gauge(w, i, "icecore_archive_chunks_total").await);
    }
    let archiver = (0..w.n).find(|i| put[*i] > 0.0).expect("a node put chunks");
    assert_eq!(put.iter().filter(|p| **p > 0.0).count(), 1, "{put:?}");
    archiver
}

#[when(regex = r"^the node that archives the writer's stream is killed$")]
async fn kill_archiver(w: &mut Mesh) {
    let archiver = archiver(w).await;
    w.kill(archiver);
    println!("      (node {archiver})");
}

/// The archiver killed (SIGKILL) as it archives the batches appended: the moment a
/// `file://` store holds a pack of its it did not hold before the appends, or one being put
/// (its staging file, `<name>#<n>`, beside where it goes), watched for while the writer
/// appends and after. A staging file lasts as long as a PUT; a pack that landed stays, so
/// the watch never misses one, and the node is killed before it has recorded or compacted it.
#[when(
    regex = r"^the writer appends (\d+) more batches, and the node that archives its stream is killed as it archives them$"
)]
async fn kill_archiver_mid_pass(w: &mut Mesh, n: u64) {
    let archiver = archiver(w).await;
    let (procs, dir, mine) = (w.procs.clone(), store(w), format!("-{archiver}-"));
    let packs = move |d: &Path| {
        let (mut dirs, mut out) = (vec![d.to_path_buf()], vec![]);
        while let Some(d) = dirs.pop() {
            for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
                let name = e.file_name().to_string_lossy().to_string();
                match e.file_type().map(|t| t.is_dir()) {
                    Ok(true) => dirs.push(e.path()),
                    _ if name.contains(&mine) => out.push(name),
                    _ => {}
                }
            }
        }
        out
    };
    let before = packs(&dir);
    let watch = std::thread::spawn(move || {
        let began = Instant::now();
        // (no pause between looks: a pack's PUT to a local directory takes milliseconds)
        while began.elapsed() < Duration::from_secs(60) {
            let seen = packs(&dir).into_iter().find(|p| !before.contains(p));
            if let Some(seen) = seen {
                if let Some(mut c) = procs.lock().unwrap()[archiver].take() {
                    let _ = c.kill();
                    let _ = c.wait();
                }
                return Some(seen);
            }
        }
        None
    });
    let i = w.writers.len() - 1;
    w.append(i, n).await;
    let seen = tokio::task::spawn_blocking(move || watch.join().unwrap());
    let seen = seen.await.unwrap();
    let seen = seen.unwrap_or_else(|| panic!("node {archiver} was seen putting no pack"));
    println!("      (node {archiver}, at {seen})");
}

#[then(
    regex = r"^within (\d+) seconds another node has taken over, and the archive holds every acknowledged batch$"
)]
async fn taken_over(w: &mut Mesh, secs: u64) {
    let (acked, began) = (w.writers.last().unwrap().acked, Instant::now());
    let top = |w: &Mesh| (chunks_in(&store(w)).values().flatten().map(|c| c.to)).max();
    while top(w).unwrap_or(0) < acked {
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "{:?} of {acked}",
            top(w)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!("      (after {:.1} s)", began.elapsed().as_secs_f64());
    let mut took = 0.0;
    for i in up(w) {
        took += gauge(w, i, "icecore_archive_takeovers_total").await;
    }
    assert!(took > 0.0);
    // and it is all there for a restore: an empty node of its own gets every batch
    let config = empty_node(w);
    let out = restore(&config, &[]).output().unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    let held = format!("{acked} batches");
    assert!(
        out.status.success() && said.contains(&held) && said.contains("0 objects not read"),
        "{said}{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[when(regex = r#"^the operator archives tenant "(\w+)" to destination "(\w+)"$"#)]
async fn archive_to(w: &mut Mesh, tenant: String, name: String) {
    let (ok, said) = crate::operator(w, &["tenant", "--id", &tenant, "--archive", &name]).await;
    assert!(ok, "{said}");
}

#[then(
    regex = r#"^the operator is refused when it archives tenant "(\w+)" to destination "(\w+)", which no node's config names$"#
)]
async fn archive_refused(w: &mut Mesh, tenant: String, name: String) {
    let out = Command::new(node_bin())
        .args(["tenant", "--id", &tenant, "--archive", &name, "--cluster"])
        .arg(w.root().join("cluster.json"))
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && err.contains("names no archive destination"),
        "{err}"
    );
}

#[then(
    regex = r#"^destination "(\w+)" holds the batches of tenant "(\w+)" and of no other, once$"#
)]
async fn holds_only(w: &mut Mesh, name: String, tenant: String) {
    let dir = dest(w, &name);
    let by_log = chunks_in(&dir);
    assert!(!by_log.is_empty());
    for (log, chunks) in &by_log {
        assert!(log.stream.starts_with(&format!("{tenant}/")), "{log:?}");
        for c in chunks {
            let rest = c.pack.strip_prefix(&dir).unwrap();
            let scope = rest.components().next().unwrap().as_os_str();
            assert_eq!(scope.to_str(), Some(&*tenant), "{:?}", c.pack);
        }
    }
    // (its keys and class are beside its streams)
    assert!(dir.join(&tenant).join("tenant").exists());
    // (its bytes against one copy of the batches: `key_appends_and_reads`'s, 500 bytes)
    let files: Vec<&Packed> = by_log.values().flatten().collect();
    let stored: u64 = files.iter().map(|c| c.len).sum();
    let named: u64 = files.iter().map(|c| c.to - c.from).sum();
    let one = crate::tenant_batch(&format!("{tenant}/session-1"), 0, 500).len() as u64;
    println!(
        "      ({named} batches of {} bytes; {} chunks of {stored} bytes, {:.3} of one copy)",
        named * one,
        files.len(),
        stored as f64 / (named * one) as f64
    );
    // once: of each writer log no sequence in two chunks
    for (log, held) in by_log {
        let held: Vec<(u64, u64)> = held.iter().map(|c| (c.from, c.to)).collect();
        assert!(
            held.windows(2).all(|w| w[0].1 <= w[1].0),
            "{log:?}: {held:?}"
        );
    }
}

/// The operator's `restore` of the node of `config` from the archive its config names.
fn restore(config: &Path, more: &[&str]) -> Command {
    let mut cmd = Command::new(node_bin());
    cmd.arg("restore").arg("--config").arg(config).args(more);
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    cmd
}

/// The config of an empty node of its own, by node 0's (its archive too).
fn empty_node(w: &Mesh) -> PathBuf {
    let p = w.root().join("node-0.json");
    let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    let dir = w.root().join("empty");
    let _ = std::fs::remove_dir_all(&dir);
    v["data_dir"] = dir.to_str().unwrap().into();
    let config = w.root().join("empty.json");
    std::fs::write(&config, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    config
}

/// Every node killed, its disk lost, and restored from the archive (every node at once, as on
/// machines of their own), then started.
async fn restore_nodes(w: &mut Mesh, more: &[&str]) {
    for i in 0..w.n {
        w.kill(i);
        let _ = std::fs::remove_dir_all(w.root().join(format!("n{i}")));
    }
    let config = |i: usize| w.root().join(format!("node-{i}.json"));
    let runs: Vec<Child> = (0..w.n)
        .map(|i| restore(&config(i), more).spawn().unwrap())
        .collect();
    for (i, run) in runs.into_iter().enumerate() {
        let out = run.wait_with_output().unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && said.contains("0 objects not read"),
            "node {i}: {said}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        // (its last line: what the operator reads)
        println!("      ({})", said.trim().lines().last().unwrap_or_default());
    }
    start_all(w).await;
}

#[when(
    regex = r"^the cluster is lost, and its streams are restored into an empty one from the archive$"
)]
async fn restore_streams(w: &mut Mesh) {
    restore_nodes(w, &[]).await;
}

#[then(regex = r"^the nodes' metrics count (\d+) cop(?:y|ies) of a dedup id the archive skipped$")]
async fn archive_skipped(w: &mut Mesh, n: u64) {
    let mut skipped = 0.0;
    for i in up(w) {
        let s = series(w, i, "icecore_archive_late_copies_total").await;
        skipped += s.values().sum::<f64>();
    }
    assert_eq!(skipped, n as f64);
}

/// Every node's disk is empty and no node runs; then the operator's restore on each, at
/// once, the nodes started, and the tenants given back.
async fn restore_cluster(
    w: &mut Mesh,
    tenant: Option<&str>,
    early: bool,
    from: Option<&str>,
) -> String {
    let more: Vec<&str> = tenant.iter().flat_map(|t| ["--tenant", *t]).collect();
    let began = Instant::now();
    restore_nodes(w, &more).await;
    if early {
        // (the operator has given the new cluster a tenant of its own meanwhile)
        let (ok, said) = crate::operator(w, &["tenant", "--id", "early"]).await;
        assert!(ok, "{said}");
    }
    let config = w.root().join("node-0.json");
    let mut args = vec!["restore-tenants", "--config", config.to_str().unwrap()];
    args.extend(more);
    args.extend(from.iter().flat_map(|f| ["--from", *f]));
    let (ok, said) = crate::operator(w, &args).await;
    // A run whose answer was lost after its commit is sent again (by `operator`, or by the
    // command itself to the next node), and the second time is refused what the first did:
    // the tenant exists, or was deleted. That is a restore done, which is what the nodes
    // list: the steps after wait for that.
    let again = |l: &&str| l.contains("the tenant exists") || l.contains("the tenant was deleted");
    let refused = said.lines().filter(|l| l.contains("refused: "));
    assert!(
        ok || refused.clone().count() > 0 && refused.clone().all(|l| again(&l)),
        "{said}"
    );
    w.took = began.elapsed();
    println!(
        "      ({said}; the whole restore took {:.1} s)",
        w.took.as_secs_f64()
    );
    said
}

/// The tenants as node `i` lists them (asked again while the call times out: that says
/// nothing of them).
async fn tenants_of(w: &Mesh, i: usize) -> Vec<(String, usize)> {
    let q = icecore_cluster::proto::Control::Tenants;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match w.client().control(i, &q).await {
            Err(e) if crate::timed_out(&e) && Instant::now() < deadline => {}
            Ok(icecore_cluster::proto::ControlResp::Tenants { tenants }) => return tenants,
            other => panic!("node {i}: {other:?}"),
        }
    }
}

/// How many batches node `i` holds, asked again while it does not answer.
async fn batches_of(w: &Mesh, i: usize) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(s) = w.status(i).await {
            return s.batches;
        }
        assert!(Instant::now() < deadline, "node {i} gives no status");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A client's append of `bytes` through node `i`, sent again while its outcome is not
/// known (a timeout, or `Unknown`: a loaded runner), until a node says what it did.
async fn append_known(
    w: &Mesh,
    i: usize,
    bytes: &Bytes,
    copies: u8,
) -> anyhow::Result<icecore_cluster::client::Receipt> {
    use icecore_cluster::proto::AckStatus;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match w.client().append(i, bytes, copies).await {
            Err(e) if crate::timed_out(&e) && Instant::now() < deadline => {}
            Ok(r) if r.ack.status == AckStatus::Unknown && Instant::now() < deadline => {}
            r => return r,
        }
    }
}

#[when(
    regex = r"^the cluster is lost, and an empty one of the same nodes is restored from the archive$"
)]
async fn lose_and_restore(w: &mut Mesh) {
    let said = restore_cluster(w, None, true, None).await;
    // "restored" is every node's: each has the tenants in its own copy when the command
    // returns, and no client is told to ask again (asked once, at once)
    for i in 0..w.n {
        // (the lost cluster's tenant with the key it still holds, and the new one's)
        let want = [("acme".to_string(), 1), ("early".to_string(), 0)];
        lists(w, i, &want, |t| t.clone(), &said).await;
    }
}

#[when(
    regex = r#"^the cluster is lost(?: again)?, and (?:tenant "(\w+)" alone|all of it) is restored into an empty one(, its tenants from the copy)?(?:, where the nodes list (no tenant|tenant "(\w+)" alone))?$"#
)]
async fn restore_some(w: &mut Mesh, tenant: String, copy: String, list: String, alone: String) {
    // (all of it: every destination the config names, and what a restore of one tenant
    // left of the others' is still there)
    let tenant = Some(tenant).filter(|t| !t.is_empty());
    let from = (!copy.is_empty()).then(|| format!("file://{}", w.root().join("copy").display()));
    let said = restore_cluster(w, tenant.as_deref(), false, from.as_deref()).await;
    let want: Vec<String> = match (list.as_str(), &tenant) {
        ("no tenant", _) => vec![],
        ("", Some(t)) => vec![t.clone()],
        ("", None) => vec!["acme".into(), "beta".into()],
        _ => vec![alone],
    };
    for i in 0..w.n {
        lists(w, i, &want, |t| t.0.clone(), &said).await;
    }
}

/// Waits for node `i` to list `want` (each tenant as `of` gives it) as its tenants: a node
/// lists them once its own copy has them.
async fn lists<T: PartialEq + std::fmt::Debug>(
    w: &Mesh,
    i: usize,
    want: &[T],
    of: impl Fn(&(String, usize)) -> T,
    said: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let has: Vec<T> = tenants_of(w, i).await.iter().map(&of).collect();
        if has == want {
            return;
        }
        assert!(Instant::now() < deadline, "node {i}: {has:?}: {said}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}


#[when(
    regex = r"^every node's disk is lost, and the nodes are started again on their old config for (\d+) seconds$"
)]
async fn started_again_empty(w: &mut Mesh, secs: u64) {
    // what a supervisor does when every volume is gone: the same config, an empty disk
    for i in 0..w.n {
        w.kill(i);
        std::fs::remove_dir_all(w.root().join(format!("n{i}"))).unwrap();
    }
    start_all(w).await;
    // (passes of the archive, a second apart, and a control plane that elects and confirms)
    tokio::time::sleep(Duration::from_secs(secs)).await;
    for i in 0..w.n {
        let passes = gauge(w, i, "icecore_archive_failures_total").await;
        assert_eq!(passes, 0.0, "node {i}'s passes failed");
    }
}

#[then(regex = r"^the restore took less than (\d+) seconds$")]
async fn restore_took(w: &mut Mesh, secs: u64) {
    assert!(w.took < Duration::from_secs(secs), "{:?}", w.took);
}

#[then(
    regex = r"^a producer's retry of a batch it was acknowledged before the loss stores nothing, and other bytes under its identity are refused$"
)]
async fn retry_is_a_duplicate(w: &mut Mesh) {
    use icecore_cluster::proto::AckStatus;
    let ws = w.writers.last().unwrap();
    let held = w.fetch(0, ws, &[0, ws.acked - 1]).await;
    assert_eq!(held.len(), 2);
    let mut before = vec![];
    for i in 0..w.n {
        before.push(batches_of(w, i).await);
    }
    for (i, b) in held.iter().enumerate() {
        let r = append_known(w, i % w.n, &b.bytes, ws.copies).await;
        assert!(
            r.is_ok_and(|r| r.ack.is_success()),
            "the retry of {:?}",
            b.id
        );
        let other = Batch::encode(&b.id.log, b.id.first_seq, &[(0, b"other bytes")]).unwrap();
        let r = append_known(w, i % w.n, &other, ws.copies).await;
        // (refused: a node's word, not a call that went unanswered)
        let refused = match &r {
            Ok(r) => !r.ack.is_success() && r.ack.status != AckStatus::Unknown,
            Err(e) => !crate::timed_out(e),
        };
        assert!(refused, "other bytes as {:?}: {r:?}", b.id);
    }
    for (i, was) in before.iter().enumerate() {
        assert_eq!(batches_of(w, i).await, *was, "node {i}");
    }
}

#[then(regex = r#"^key "(\w+)" reads (\d+) batches of stream "([\w/-]+)" from every node$"#)]
async fn key_reads(w: &mut Mesh, key: String, n: usize, stream: String) {
    // (a node takes a key once it has confirmed its copy of the control plane: seconds)
    let deadline = Instant::now() + Duration::from_secs(20);
    let mc = crate::key_client(w, &key);
    for node in 0..w.n {
        loop {
            let got = crate::tenant_read(&mc, node, &stream).await;
            if got.as_ref().is_ok_and(|g| g.len() == n) {
                break;
            }
            // (with the end of the node's log: a node that stopped answering says why there)
            if Instant::now() >= deadline {
                let log = w.node_log(node);
                let tail: Vec<&str> = log.lines().rev().take(40).collect();
                let tail: Vec<&str> = tail.into_iter().rev().collect();
                panic!("node {node}: {got:?}\n{}", tail.join("\n"));
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

#[when(regex = r"^the operator keeps a copy of the archive$")]
async fn copy_archive(w: &mut Mesh) {
    // (once it holds every tenant's part: a pass puts them a second apart)
    let parts = |dir: &Path| {
        let tenants = std::fs::read_dir(dir).into_iter().flatten().flatten();
        tenants.filter(|e| e.path().join("tenant").exists()).count()
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while parts(&store(w)) < 2 {
        assert!(
            Instant::now() < deadline,
            "the archive holds no tenants' parts"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    copy_objects(&store(w), &w.root().join("copy"));
}

/// The objects of a store the nodes are writing, copied as an operator's copy of a live store
/// takes them: whole objects, not one being written (`object_store`'s local store stages it at
/// `<name>#<n>` and renames it into place) nor one removed after it was listed. `cp -r` failed
/// on a staged object renamed before it was copied (an earlier change's CI: `cannot stat .../nodes/1#1`).
fn copy_objects(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let (path, name) = (e.path(), e.file_name());
        if name.to_string_lossy().contains('#') {
            continue;
        }
        match e.file_type() {
            Ok(t) if t.is_dir() => copy_objects(&path, &to.join(&name)),
            Ok(_) => match std::fs::copy(&path, to.join(&name)) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                r => drop(r.unwrap()),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("{path:?}: {e}"),
        }
    }
}


#[then(regex = r#"^a restore of the tenants is refused, naming the part of tenant "(\w+)"$"#)]
async fn restore_tenants_refused(w: &mut Mesh, tenant: String) {
    let config = w.root().join("node-0.json");
    let out = Command::new(node_bin())
        .args(["restore-tenants", "--config", config.to_str().unwrap()])
        .arg("--cluster")
        .arg(w.root().join("cluster.json"))
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    let part = format!("{tenant}/tenant");
    assert!(!out.status.success() && err.contains(&part), "{err}");
}

#[when(regex = r"^a chunk in the archive is (damaged|missing)$")]
async fn damage(w: &mut Mesh, how: String) {
    // (the nodes stopped: none puts it again)
    for i in 0..w.n {
        w.kill(i);
    }
    // a chunk in the middle of its log: neither the newest (never missed: the log ends
    // below it) nor the lowest (a log that begins later)
    let logs = chunks_in(&store(w));
    let mid = logs.values().find(|c| c.len() >= 3);
    let chunk = &mid.expect("a log of three chunks")[1];
    match how.as_str() {
        // (a byte of the chunk's own, not of its pack's index)
        "damaged" => {
            let mut b = std::fs::read(&chunk.pack).unwrap();
            b[(chunk.off + chunk.len / 2) as usize] ^= 1;
            std::fs::write(&chunk.pack, b).unwrap();
        }
        // (its pack holds no other chunk: one writer, a pack a pass)
        _ => {
            let others = logs.values().flatten().filter(|c| c.pack == chunk.pack);
            assert_eq!(others.count(), 1, "{:?} holds other chunks", chunk.pack);
            std::fs::remove_file(&chunk.pack).unwrap()
        }
    }
}

#[then(
    regex = r"^a restore of an empty node fails and names the sequences it cannot read, and restores the rest only when told to go on$"
)]
async fn restore_refuses(w: &mut Mesh) {
    let config = empty_node(w);
    let out = restore(&config, &[]).output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && err.contains("are in no chunk that reads"),
        "{}{err}",
        String::from_utf8_lossy(&out.stdout)
    );
    let config = empty_node(w);
    let out = restore(&config, &["--lossy"]).output().unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && said.contains("not read: ") && said.contains("1 objects not read"),
        "{said}{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[given(
    regex = r#"^the nodes keep (stream|sessions under) "([\w/*-]+)" (\d+) seconds and tier (?:it|them)$"#
)]
async fn nodes_tier(w: &mut Mesh, what: String, stream: String, secs: u64) {
    // as an operator writes it (and retention every second, not ten); sessions as extents
    reconfigure(w, |v| {
        v["retention_interval_ms"] = 1000.into();
        v["streams"][&stream] = serde_json::json!({ "retention_ms": secs * 1000, "tier": true });
        if what == "sessions under" {
            v["streams"][&stream]["extents"] = true.into();
        }
    })
    .await;
    start_all(w).await;
}

#[then(
    regex = r#"^within (\d+) seconds no node that is up holds any of the first (\d+) batches of stream "([\w/-]+)" on its disk$"#
)]
async fn none_on_disk(w: &mut Mesh, secs: u64, n: u64, stream: String) {
    let w: &Mesh = w;
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    let seqs: Vec<u64> = (0..n).collect();
    let began = Instant::now();
    loop {
        let mut left = vec![];
        for i in up(w) {
            let held = w.fetch(i, ws, &seqs).await.len();
            if held > 0 {
                left.push((i, held));
            }
        }
        if left.is_empty() {
            break;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "on disk still (node, batches): {left:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!("      (after {:.1} s)", began.elapsed().as_secs_f64());
}

#[then(regex = r"^within (\d+) seconds the archive holds every acknowledged batch$")]
async fn archive_holds_all(w: &mut Mesh, secs: u64) {
    let began = Instant::now();
    loop {
        let live = chunks_in(&store(w));
        let short: Vec<String> = (w.writers.iter())
            .filter_map(|ws| {
                let log = LogId {
                    stream: ws.stream.clone(),
                    writer: ws.name.clone(),
                    epoch: ws.epoch,
                };
                let mut reach = 0;
                for c in live.get(&log).map(Vec::as_slice).unwrap_or_default() {
                    if c.from <= reach {
                        reach = reach.max(c.to);
                    }
                }
                (reach < ws.acked).then(|| format!("{log:?}: {reach} of {}", ws.acked))
            })
            .collect();
        if short.is_empty() {
            return;
        }
        assert!(began.elapsed() < Duration::from_secs(secs), "{short:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The store's packs, by their paths, and the node each name says put it
/// (`<ms>-<node>-<n>.<bytes>`).
fn pack_owners(w: &Mesh) -> Vec<(PathBuf, u32)> {
    let (mut packs, mut dirs) = (vec![], vec![store(w)]);
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            match e.path().is_dir() {
                true => dirs.push(e.path()),
                false => packs.push(e.path()),
            }
        }
    }
    // (a pack's staging file, `<name>#<n>`, is no object: the store's listing leaves it out,
    // as a PUT cut short by a kill leaves it)
    packs.retain(|p| p.components().any(|c| c.as_os_str() == "pack"));
    packs.retain(|p| {
        !p.file_name()
            .is_some_and(|n| n.to_string_lossy().contains('#'))
    });
    (packs.into_iter())
        .filter_map(|p| {
            let file = p.file_name()?.to_str()?.to_string();
            let node = file.split('-').nth(1)?.parse().ok()?;
            Some((p, node))
        })
        .collect()
}

#[then(
    regex = r"^within (\d+) seconds node (\d+) has looked at what the archive holds and archives its streams, having put no pack$"
)]
async fn behind_puts_none(w: &mut Mesh, secs: u64, i: usize) {
    let before = pack_owners(w);
    let began = Instant::now();
    // (it looks at everything once the others' heartbeats lapse, and archives from there)
    loop {
        let swept = series(w, i, "icecore_archive_sweeps_total").await["default"];
        let took = series(w, i, "icecore_archive_takeovers_total").await["default"];
        if swept > 0.0 && took > 0.0 {
            break;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "node {i}: {swept} looks at everything, {took} takeovers"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // (and a few passes after it)
    tokio::time::sleep(Duration::from_secs(3)).await;
    let put = series(w, i, "icecore_archive_packs_total").await["default"];
    assert_eq!(put, 0.0, "node {i} put packs");
    assert_eq!(pack_owners(w), before, "the store's packs as they were");
    println!(
        "      ({} packs; node {i} archived after {:.1} s)",
        before.len(),
        began.elapsed().as_secs_f64()
    );
}

#[when(regex = r"^the node that archives the writer's stream is frozen$")]
async fn freeze_archiver(w: &mut Mesh) {
    let mut put = vec![];
    for i in 0..w.n {
        put.push(gauge(w, i, "icecore_archive_chunks_total").await);
    }
    let archiver = (0..w.n).find(|i| put[*i] > 0.0).expect("a node put chunks");
    signal(w, archiver, "STOP");
    println!("      (node {archiver})");
}
