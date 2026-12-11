//! Memory scenarios (features/memory.feature): real `icecore-node` processes under a hard memory
//! limit. A node that passes the limit is killed by the kernel (a cgroup: v2 `memory.max`, or
//! v1 `memory.limit_in_bytes`), and each scenario ends by checking that no node was killed or
//! exited, that every node answers, and that no node's resident memory peaked over a stated
//! bound (`VmHWM`, the kernel's own high-water mark: not a sample).
//!
//! The cgroup needs root (the nightly job runs the suite under sudo with
//! `ICECORE_MEMORY_CGROUP=require`). Without it the scenarios still run and still check the
//! peak, which is what the fast subset on every pull request does.

use super::*;
use cucumber::gherkin::Step;
use futures::StreamExt;
use icecore_cluster::rpc::RpcClient;

/// A memory cgroup of one node.
pub struct Cgroup {
    dir: PathBuf,
    v2: bool,
}

impl Cgroup {
    fn new(name: &str, limit: u64) -> std::io::Result<Cgroup> {
        let v2 = Path::new("/sys/fs/cgroup/cgroup.controllers").exists();
        let root = match v2 {
            true => "/sys/fs/cgroup",
            false => "/sys/fs/cgroup/memory",
        };
        let c = Cgroup {
            dir: Path::new(root).join(name),
            v2,
        };
        std::fs::create_dir(&c.dir)?;
        // no swap: an overrun is a kill, not a slow node
        let (max, swap, no_swap) = match v2 {
            true => ("memory.max", "memory.swap.max", "0".to_string()),
            false => (
                "memory.limit_in_bytes",
                "memory.memsw.limit_in_bytes",
                limit.to_string(),
            ),
        };
        std::fs::write(c.dir.join(max), limit.to_string())?;
        let _ = std::fs::write(c.dir.join(swap), no_swap); // (a kernel without swap accounting)
        Ok(c)
    }

    /// Processes the kernel killed in it for memory.
    fn oom_kills(&self) -> u64 {
        let f = match self.v2 {
            true => "memory.events",
            false => "memory.oom_control",
        };
        let s = std::fs::read_to_string(self.dir.join(f)).unwrap_or_default();
        s.lines()
            .find_map(|l| l.strip_prefix("oom_kill ")?.trim().parse().ok())
            .unwrap_or(0)
    }
}

impl Drop for Cgroup {
    fn drop(&mut self) {
        // (its process was killed just before: the kernel may take a moment to let go of it)
        for _ in 0..50 {
            if std::fs::remove_dir(&self.dir).is_ok() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// What the memory scenarios keep of a cluster.
#[derive(Default)]
pub struct Limits {
    /// Each node's limit in bytes, if the cluster has one.
    limit: Option<u64>,
    cgroups: Vec<Option<Cgroup>>,
    /// The highest resident memory of each node's earlier processes (a restart starts a new one).
    peaks: Mutex<Vec<u64>>,
    /// Streams the scenario wrote, for the steps that read them back: (prefix, count, bytes).
    wrote: Option<(String, usize, usize)>,
    /// Requests a hostile step sent, and how many the node refused (answered with an error).
    refused: (usize, usize),
    /// Connections a step holds open (stalled readers).
    held: Vec<(Arc<RpcClient>, Vec<tokio::sync::mpsc::Receiver<Frame>>)>,
    raw: Vec<tokio::net::TcpStream>,
}

impl Limits {
    pub fn limited(&self) -> bool {
        self.limit.is_some()
    }
}

/// The command that starts node `i`: in its cgroup, if the cluster has a limit.
pub fn command(w: &Mesh, i: usize) -> Command {
    let cg = w.mem.cgroups.get(i).and_then(|c| c.as_ref());
    let Some(cg) = cg else {
        return Command::new(w.bin(i));
    };
    // the shell joins the cgroup, then becomes the node: every page of it is counted
    let mut c = Command::new("sh");
    c.args(["-c", r#"echo $$ > "$0/cgroup.procs" && exec "$@""#])
        .arg(&cg.dir)
        .arg(node_bin());
    c
}

fn vm_hwm(pid: u32) -> u64 {
    let s = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    s.lines()
        .find_map(|l| {
            l.strip_prefix("VmHWM:")?
                .trim()
                .strip_suffix("kB")?
                .trim()
                .parse::<u64>()
                .ok()
        })
        .map_or(0, |kb| kb << 10)
}

/// Keeps the peak of node `i`'s process, which is about to be killed on purpose.
pub fn note_peak(w: &Mesh, i: usize) {
    let pid = w.procs.lock().unwrap()[i].as_ref().map(|c| c.id());
    if let (Some(pid), Some(p)) = (pid, w.mem.peaks.lock().unwrap().get_mut(i)) {
        *p = (*p).max(vm_hwm(pid));
    }
}

#[given(
    regex = r"^a (\d+)-node cluster of nodes limited to (\d+) MiB of memory each, with (\d+) MiB segments(?: and (\d+) MiB retention)? and:$"
)]
async fn limited_cluster(
    w: &mut Mesh,
    step: &Step,
    n: usize,
    limit_mb: u64,
    seg_mb: u64,
    retention_mb: String,
) {
    let dir = tempfile::tempdir().unwrap();
    let base = NEXT_PORT.fetch_add(10, Ordering::Relaxed);
    let mut cmd = Command::new(node_bin());
    cmd.args(["init", "--nodes", &n.to_string()])
        .args(["--base-port", &base.to_string()])
        .args(["--segment-mb", &seg_mb.to_string()])
        .arg("--dir")
        .arg(dir.path());
    if !retention_mb.is_empty() {
        cmd.args(["--retention-mb", &retention_mb]);
    }
    let out = cmd.output().unwrap();
    assert!(
        out.status.success(),
        "init: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    // the config as an operator writes it: the table's fields over the defaults
    let table = step.table.as_ref().expect("a table of config fields");
    for i in 0..n {
        let p = dir.path().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        v["listen_metrics"] = format!("127.0.0.1:{}", base + 5 + i as u16).into();
        for row in &table.rows {
            v[row[0].as_str()] = serde_json::from_str(&row[1]).expect("a JSON value");
        }
        std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    }
    let limit = limit_mb << 20;
    let require = std::env::var("ICECORE_MEMORY_CGROUP").is_ok_and(|v| v == "require");
    w.mem.cgroups = (0..n)
        .map(|i| {
            let name = format!("icecore-mem-{}-{base}-{i}", std::process::id());
            match Cgroup::new(&name, limit) {
                Ok(c) => Some(c),
                Err(e) if require => panic!("no memory cgroup (run as root): {e}"),
                Err(_) => None,
            }
        })
        .collect();
    if w.mem.cgroups.iter().any(|c| c.is_none()) {
        eprintln!("memory: no cgroup (not root): the limit is not enforced, the peak is checked");
    }
    w.mem.limit = Some(limit);
    w.metrics_port = base + 5;
    w.mem.peaks = Mutex::new(vec![0; n]);
    let cf: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("cluster.json")).unwrap()).unwrap();
    let addrs: Vec<Addr> = (cf["nodes"].as_array().unwrap().iter())
        .map(|a| a.as_str().unwrap().parse().unwrap())
        .collect();
    (w.addrs, w.token) = (addrs.clone(), cf["token"].as_str().unwrap().into());
    let mut mc = Arc::into_inner(MeshClient::new(addrs, w.token.clone()).unwrap()).unwrap();
    mc.rpc_timeout = Duration::from_secs(30);
    mc.append_deadline = Duration::from_secs(120);
    w.client = Some(Arc::new(mc));
    w.n = n;
    w.dir = Some(dir);
    *w.procs.lock().unwrap() = (0..n).map(|_| None).collect();
    for i in 0..n {
        w.start(i);
    }
    for i in 0..n {
        w.wait_ready(i).await;
    }
}

/// A host whose transparent huge pages are `always` (GitHub's runners) backs every 2 MiB the
/// node's allocator touched with a whole page: its resident memory rises by what it never
/// used (CI's peaks 30-40 MiB over a host on `madvise`). The node opts out, as Redis does.
#[then(regex = r"^node (\d+) takes no transparent huge pages, whatever the host's setting$")]
async fn no_huge_pages(w: &mut Mesh, i: usize) {
    let pid = w.procs.lock().unwrap()[i].as_ref().map(|c| c.id()).unwrap();
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let thp = status.lines().find(|l| l.starts_with("THP_enabled:"));
    assert_eq!(
        thp.map(|l| l.split_whitespace().nth(1)),
        Some(Some("0")),
        "{status}"
    );
}

/// The scenario's verdict: nothing died, everything answers, and the peaks are under the bound.
#[then(
    regex = r"^no node was killed or exited, every node answers, and no node's memory passed (\d+) MiB$"
)]
async fn verdict(w: &mut Mesh, bound_mb: u64) {
    let mut bad = vec![];
    for i in 0..w.n {
        if let Some(died) = died(w, i) {
            bad.push(died);
            continue;
        }
        if !answers(w, i).await {
            bad.push(format!("node {i} does not answer"));
        }
        note_peak(w, i);
        let peak = w.mem.peaks.lock().unwrap()[i] >> 20;
        let limit = w.mem.limit.unwrap() >> 20;
        let enforced = w.mem.cgroups[i].is_some();
        // (the suite's report reads this line)
        eprintln!(
            "memory: node {i} peaked at {peak} MiB (bound {bound_mb}, limit {limit}, enforced: {enforced})"
        );
        if peak > bound_mb {
            bad.push(format!("node {i} peaked at {peak} MiB, over {bound_mb}"));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// How node `i` died, if it exited or the kernel killed a process of it for memory.
fn died(w: &Mesh, i: usize) -> Option<String> {
    let exited = (w.procs.lock().unwrap()[i].as_mut()).and_then(|c| c.try_wait().ok().flatten());
    let kills = w.mem.cgroups[i].as_ref().map_or(0, |c| c.oom_kills());
    (exited.is_some() || kills > 0).then(|| {
        format!(
            "node {i} died ({exited:?}, {kills} OOM kills): {}",
            tail(&w.node_log(i))
        )
    })
}

/// Whether node `i` answers a request within a minute (not `Status`: it lists every writer log,
/// which a node of many does not fit in a frame).
pub async fn answers(w: &Mesh, i: usize) -> bool {
    let req = Control::CursorAt {
        stream: "nobody".into(),
        time_ms: 0,
    };
    let body = Bytes::from(serde_json::to_vec(&req).unwrap());
    let ask = async {
        let t = Duration::from_secs(5);
        let c = icecore_cluster::transport::connect(&w.addrs[i], t).await?;
        let hello = Hello {
            token: w.token.clone(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        c.call(Kind::Hello, serde_json::to_vec(&hello)?.into(), t)
            .await?;
        c.call(Kind::Control, body, Duration::from_secs(60)).await
    };
    ask.await.is_ok()
}

fn tail(log: &str) -> String {
    log.lines().rev().take(5).collect::<Vec<_>>().join(" | ")
}

/// A connection to node `i` of its own, past the hello.
async fn conn(w: &Mesh, i: usize) -> Arc<RpcClient> {
    let t = Duration::from_secs(30);
    let c = icecore_cluster::transport::connect(&w.addrs[i], t)
        .await
        .unwrap();
    let hello = Hello {
        token: w.token.clone(),
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    c.call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
        .await
        .unwrap();
    Arc::new(c)
}

fn log_of(stream: &str, writer: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: 1,
    }
}

/// Sends `n` appends over `c`, `window` in flight, and returns how each was answered:
/// (stored, refused or unknown).
async fn pipeline(
    c: &RpcClient,
    n: usize,
    window: usize,
    copies: u8,
    make: impl Fn(usize) -> Bytes,
) -> (usize, usize) {
    let make = &make;
    let acks = futures::stream::iter(0..n)
        .map(|j| async move {
            let body = encode_append(copies, &make(j));
            // a node under pressure answers late or `Unknown`: the same bytes again, as a client does
            for _ in 0..20 {
                let f = c
                    .call(Kind::Append, body.clone(), Duration::from_secs(60))
                    .await;
                if let Ok(a) = f.and_then(|f| Ack::decode(f.body)) {
                    if a.is_success() {
                        return true;
                    }
                    if a.status != AckStatus::Unknown {
                        return false;
                    }
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            false
        })
        .buffer_unordered(window);
    let ok = acks.filter(|ok| std::future::ready(*ok)).count().await;
    (ok, n - ok)
}

/// A step's pseudo-random order over `0..n`: every index once.
fn shuffled(n: usize) -> impl Iterator<Item = usize> {
    // (a multiplier coprime to n visits every residue)
    let a = (1..)
        .map(|k| 2_654_435_761usize + k)
        .find(|a| gcd(*a, n) == 1)
        .unwrap();
    (0..n).map(move |i| (i.wrapping_mul(a) + 12_345) % n)
}

fn gcd(a: usize, b: usize) -> usize {
    if b == 0 { a } else { gcd(b, a % b) }
}

#[when(
    regex = r#"^(\d+) streams named "([\w/-]+)" each get a batch of (\d+) bytes with (\d+) cop(?:y|ies), (\d+) in flight$"#
)]
async fn streams(w: &mut Mesh, n: usize, prefix: String, size: usize, copies: u8, window: usize) {
    let c = conn(w, 0).await;
    let p = &prefix;
    let (ok, _) = pipeline(&c, n, window, copies, |j| {
        let log = log_of(&format!("{p}{j:08}"), "w");
        Batch::encode(&log, 0, &[(j as u64, &payload("w", j as u64, size)[..])]).unwrap()
    })
    .await;
    assert_eq!(ok, n, "every append is acknowledged");
    w.mem.wrote = Some((prefix, n, size));
}

/// Reads a stream from its start through node `i`: its batches.
async fn read_all(c: &RpcClient, stream: &str) -> Vec<Batch> {
    let (mut out, mut cursor) = (vec![], WireCursor::new());
    loop {
        let req = Control::ReadCursor {
            stream: stream.into(),
            cursor: cursor.clone(),
            max_bytes: 4 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        let f = c
            .call(Kind::Control, body, Duration::from_secs(60))
            .await
            .expect("a read");
        assert_eq!(f.kind, Kind::Batches);
        let mut b = &f.body[..];
        if b.is_empty() {
            return out;
        }
        while b.len() >= 4 {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let batch = Batch::parse(f.body.slice_ref(&b[4..4 + n])).expect("a batch");
            let l = &batch.id.log;
            cursor.retain(|x| (x.0.as_str(), x.1) != (l.writer.as_str(), l.epoch));
            cursor.push((l.writer.clone(), l.epoch, batch.end_seq()));
            out.push(batch);
            b = &b[4 + n..];
        }
    }
}

#[then(
    regex = r"^(\d+) of those streams, read in random order from node (\d+), each hold their batch$"
)]
async fn read_random(w: &mut Mesh, k: usize, i: usize) {
    let (prefix, n, size) = w.mem.wrote.clone().expect("streams written");
    let c = conn(w, i).await;
    let (c, prefix) = (&c, &prefix);
    let wrong = futures::stream::iter(shuffled(n).take(k))
        .map(|j| async move {
            let got = read_all(c, &format!("{prefix}{j:08}")).await;
            let want = payload("w", j as u64, size);
            let ok = got.len() == 1
                && got[0]
                    .events()
                    .next()
                    .is_some_and(|e| e.payload[..] == want[..]);
            (!ok) as usize
        })
        .buffer_unordered(64)
        .fold(0, |a, x| std::future::ready(a + x))
        .await;
    assert_eq!(wrong, 0, "streams that did not read back as written");
}

#[when(
    regex = r#"^(\d+) connections? each append (\d+) (lz4 blocks of zeros|batches) of (\d+) KiB to stream "([\w/-]+)", (\d+) in flight$"#
)]
async fn big_batches(
    w: &mut Mesh,
    conns: usize,
    n: usize,
    what: String,
    kib: usize,
    stream: String,
    window: usize,
) {
    // (every connection says hello first: making the batches takes the load generator's
    // threads, and a hello sent late is one the node closes the connection on)
    let mut cs = vec![];
    for _ in 0..conns {
        cs.push(conn(w, 0).await);
    }
    let mut tasks = vec![];
    for (k, c) in cs.into_iter().enumerate() {
        let (stream, zeros) = (stream.clone(), what != "batches");
        tasks.push(tokio::spawn(async move {
            let log = log_of(&stream, &format!("w{k}"));
            // (one payload for all: the load generator's own memory is not what is measured)
            let p = match zeros {
                true => vec![0; kib << 10],
                false => payload("w", k as u64, kib << 10),
            };
            pipeline(&c, n, window, 1, |j| {
                match zeros {
                    true => Batch::encode_compressed(&log, j as u64, &[(j as u64, b"", &p[..])]),
                    false => Batch::encode(&log, j as u64, &[(j as u64, &p[..])]),
                }
                .unwrap()
            })
            .await
        }));
    }
    for t in tasks {
        let (ok, _) = t.await.unwrap();
        // (a node that died closed every connection: each append then fails at once)
        assert_eq!(ok, n, "every append is acknowledged; {:?}", died(w, 0));
    }
}

/// A control request to node `i` on a connection of its own: its answer, or the error.
async fn ask(w: &Mesh, i: usize, c: &Control) -> anyhow::Result<Frame> {
    let body = Bytes::from(serde_json::to_vec(c).unwrap());
    conn(w, i)
        .await
        .call(Kind::Control, body, Duration::from_secs(120))
        .await
}

#[then(
    regex = r#"^an event-time read of stream "([\w/-]+)" for (\d+) events? is answered with at most that many, or refused$"#
)]
async fn event_time_read(w: &mut Mesh, stream: String, limit: u32) {
    let r = ask(
        w,
        0,
        &Control::Read {
            stream,
            from_time_us: 0,
            limit,
        },
    )
    .await;
    if let Ok(f) = r {
        let ControlResp::Read { events, .. } = serde_json::from_slice(&f.body).unwrap() else {
            panic!("not a read's answer");
        };
        assert!(events.len() <= limit as usize);
    }
}

#[when(
    regex = r#"^(\d+) connections? each open (\d+) live feeds of stream "([\w/-]+)" from (the start|now)( through a node that does not store it)? and stop reading$"#
)]
async fn stalled_feeds(
    w: &mut Mesh,
    conns: usize,
    feeds: usize,
    stream: String,
    from: String,
    relayed: String,
) {
    // (a node that does not store it relays each feed from one that does: `relay_feed`)
    let at = match relayed.is_empty() {
        true => 0,
        false => {
            let on = w.client().nodes_of(&stream, 0).await.unwrap();
            (0..w.n)
                .find(|i| on.iter().all(|o| o.0 != *i))
                .expect("a node without it")
        }
    };
    // (from now: from the cursor at the stream's end)
    let cursor = match from.as_str() {
        "now" => w.client().end(0, &stream).await.unwrap(),
        _ => vec![],
    };
    let sub = Subscribe { stream, cursor };
    let body = Bytes::from(serde_json::to_vec(&sub).unwrap());
    for _ in 0..conns {
        let c = conn(w, at).await;
        let mut rxs = vec![];
        for _ in 0..feeds {
            // a buffer of one frame, never read: the node's pushes back up into its own queues
            rxs.push(c.subscribe(Kind::Subscribe, body.clone(), 1).await.unwrap());
        }
        w.mem.held.push((c, rxs));
    }
}

#[when(regex = r"^(\d+) seconds pass$")]
async fn seconds_pass(_: &mut Mesh, s: u64) {
    tokio::time::sleep(Duration::from_secs(s)).await;
}

#[when(
    regex = r#"^stream "([\w/-]+)" gets a batch of (\d+) bytes from each of (\d+) writers, (\d+) in flight$"#
)]
async fn many_writers(w: &mut Mesh, stream: String, size: usize, n: usize, window: usize) {
    let c = conn(w, 0).await;
    let p = payload("w", 0, size);
    let (ok, _) = pipeline(&c, n, window, 1, |j| {
        Batch::encode(
            &log_of(&stream, &format!("w{j:08}")),
            0,
            &[(j as u64, &p[..])],
        )
        .unwrap()
    })
    .await;
    assert_eq!(ok, n, "every append is acknowledged");
}

#[when(
    regex = r#"^(\d+) writers each append (\d+) batches of (\d+) bytes to stream "([\w/-]+)", the last sequence first$"#
)]
async fn out_of_order(w: &mut Mesh, writers: usize, n: usize, size: usize, stream: String) {
    let mut tasks = vec![];
    for k in 0..writers {
        let (c, stream) = (conn(w, 0).await, stream.clone());
        tasks.push(tokio::spawn(async move {
            let log = log_of(&stream, &format!("w{k}"));
            let p = payload("w", k as u64, size);
            // one at a time: every batch but the last lands before its predecessor
            pipeline(&c, n, 1, 1, |j| {
                let seq = (n - 1 - j) as u64;
                Batch::encode(&log, seq, &[(seq, &p[..])]).unwrap()
            })
            .await
        }));
    }
    for t in tasks {
        assert_eq!(t.await.unwrap().0, n, "every append is acknowledged");
    }
}

#[when(
    regex = r#"^(\d+) streams named "([\w/-]+)" each get (\d+) events with dedup ids of their own, (\d+) in flight$"#
)]
async fn dedup_ids(w: &mut Mesh, n: usize, prefix: String, events: usize, window: usize) {
    let c = conn(w, 0).await;
    let (ok, _) = pipeline(&c, n, window, 1, |j| {
        let keys: Vec<[u8; 16]> = (0..events)
            .map(|e| ((j as u128) << 64 | e as u128).to_le_bytes())
            .collect();
        let evs: Vec<(u64, &[u8], &[u8])> =
            keys.iter().map(|k| (j as u64, &k[..], &b"x"[..])).collect();
        Batch::encode_keyed(&log_of(&format!("{prefix}{j:08}"), "w"), 0, &evs).unwrap()
    })
    .await;
    let kills = w.mem.cgroups[0].as_ref().map_or(0, |c| c.oom_kills());
    let log = w.node_log(0).into_bytes();
    let tail = String::from_utf8_lossy(&log[log.len().saturating_sub(3000)..]);
    assert_eq!(
        ok,
        n,
        "every append is acknowledged; oom kills {kills}; up {}; log: {tail}",
        w.is_up(0)
    );
}

#[then(regex = r"^node (\d+)'s metrics count at most (\d+) dedup ids$")]
async fn dedup_ids_at_most(w: &mut Mesh, i: usize, most: u64) {
    let indexed = super::metric(w, i, "icecore_dedup_entries{state=\"indexed\"}").await;
    let pending = super::metric(w, i, "icecore_dedup_entries{state=\"pending\"}").await;
    assert!(
        indexed + pending <= most,
        "{indexed} indexed, {pending} pending"
    );
}

#[then(
    regex = r"^node (\d+)'s metrics say the cap dropped dedup ids of (the current second|a stream's window)$"
)]
async fn dedup_capped(w: &mut Mesh, i: usize, of: String) {
    let label = match of.as_str() {
        "the current second" => "second",
        _ => "window",
    };
    let series = format!("icecore_dedup_capped_ids_total{{dropped=\"{label}\"}}");
    let n = super::metric(w, i, &series).await;
    assert!(n > 0, "{series} {n}");
}

#[when(
    regex = r#"^stream "([\w/-]+)" gets (\d+) batches of (\d+) events with dedup ids of their own, a second apart$"#
)]
async fn dedup_burst(w: &mut Mesh, stream: String, batches: u64, events: u64) {
    let c = conn(w, 0).await;
    for j in 0..batches {
        let keys: Vec<[u8; 16]> = (0..events)
            .map(|e| ((j as u128) << 64 | e as u128).to_le_bytes())
            .collect();
        let evs: Vec<(u64, &[u8], &[u8])> = keys.iter().map(|k| (j, &k[..], &b"x"[..])).collect();
        let b = Batch::encode_keyed(&log_of(&stream, "w"), j * events, &evs).unwrap();
        let (ok, _) = pipeline(&c, 1, 1, 1, |_| b.clone()).await;
        assert_eq!(ok, 1, "the batch is acknowledged");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[when(regex = r#"^stream "([\w/-]+)" gets (\d+) keys with values of (\d+) bytes$"#)]
async fn many_keys(w: &mut Mesh, stream: String, keys: usize, size: usize) {
    let c = conn(w, 0).await;
    let per = 500;
    let v = vec![7u8; size];
    let (ok, _) = pipeline(&c, keys.div_ceil(per), 16, 1, |j| {
        let ks: Vec<[u8; 8]> = (j * per..((j + 1) * per).min(keys))
            .map(|k| (k as u64).to_le_bytes())
            .collect();
        let evs: Vec<(u64, &[u8], &[u8])> = ks.iter().map(|k| (j as u64, &k[..], &v[..])).collect();
        Batch::encode_keyed(&log_of(&stream, "w"), (j * per) as u64, &evs).unwrap()
    })
    .await;
    assert_eq!(ok, keys.div_ceil(per), "every append is acknowledged");
}

#[when(regex = r#"^(\d+) reader groups each commit a position on stream "([\w/-]+)"$"#)]
async fn many_groups(w: &mut Mesh, n: usize, stream: String) {
    let c = &conn(w, 0).await;
    let stream = &stream;
    let failed = futures::stream::iter(0..n)
        .map(|j| async move {
            let req = Control::Commit {
                group: format!("group-{j:08}"),
                stream: stream.clone(),
                cursor: vec![("w0".into(), 1, 1)],
                generation: 0,
            };
            let body = Bytes::from(serde_json::to_vec(&req).unwrap());
            c.call(Kind::Control, body, Duration::from_secs(60))
                .await
                .is_err() as usize
        })
        .buffer_unordered(64)
        .fold(0, |a, x| std::future::ready(a + x))
        .await;
    assert_eq!(failed, 0, "commits that were not acknowledged");
}

// --- hostile inputs: each is answered within a frame or refused; the verdict says the node lived

#[when(
    regex = r"^(\d+) connections each claim a frame of (\d+) MiB, send (\d+) KiB of it and stay open$"
)]
async fn claimed_frames(w: &mut Mesh, conns: usize, claim_mb: u64, sent_kib: usize) {
    use tokio::io::AsyncWriteExt;
    let junk = vec![b'x'; sent_kib << 10];
    for _ in 0..conns {
        let mut s =
            tokio::net::TcpStream::connect(w.addrs[0].to_string().trim_start_matches("tcp://"))
                .await
                .unwrap();
        // (a node that refused the length has closed the connection: the write may fail)
        let _ = s.write_all(&((claim_mb << 20) as u32).to_le_bytes()).await;
        let _ = s.write_all(&junk).await;
        w.mem.raw.push(s);
    }
}

#[when(
    regex = r"^(\d+) connections that said hello each claim a frame of (\d+) MiB, send (\d+) KiB of it and stay open$"
)]
async fn claimed_frames_after_hello(w: &mut Mesh, conns: usize, claim_mb: u64, sent_kib: usize) {
    use tokio::io::AsyncWriteExt;
    let junk = vec![b'x'; sent_kib << 10];
    let hello = serde_json::json!({ "token": w.token }).to_string();
    let mut hello_frame = bytes::BytesMut::new();
    Frame::new(Kind::Hello, 1, hello.into()).encode_into(&mut hello_frame);
    for _ in 0..conns {
        let mut s =
            tokio::net::TcpStream::connect(w.addrs[0].to_string().trim_start_matches("tcp://"))
                .await
                .unwrap();
        // (a client the node knows: its frames are read into its buffer, the hello's 64 KiB
        // no longer bounds them; the node's budget must, before a byte of the body: an earlier change)
        s.write_all(&hello_frame).await.unwrap();
        // (sent from a task of its own: a node that waits for room reads none of it, and the
        // write waits too; the task holds the connection open)
        let junk = junk.clone();
        tokio::spawn(async move {
            let _ = s.write_all(&((claim_mb << 20) as u32).to_le_bytes()).await;
            let _ = s.write_all(&junk).await;
            std::future::pending::<()>().await;
        });
    }
}

/// Counts a hostile request and whether the node refused it; an answer must fit a frame.
fn judge(w: &mut Mesh, r: anyhow::Result<Frame>) {
    w.mem.refused.0 += 1;
    match r {
        Ok(f) => assert!(
            f.body.len() <= MAX_FRAME_BYTES,
            "an answer of {} bytes",
            f.body.len()
        ),
        Err(_) => w.mem.refused.1 += 1,
    }
}

#[when(regex = r#"^a client asks for all of stream "([\w/-]+)" in one read$"#)]
async fn huge_read(w: &mut Mesh, stream: String) {
    let r = ask(
        w,
        0,
        &Control::ReadCursor {
            stream,
            cursor: vec![],
            max_bytes: u32::MAX,
            times: false,
        },
    )
    .await;
    judge(w, r);
}

#[when(regex = r#"^a client reads stream "([\w/-]+)" from a cursor of (\d+) writers$"#)]
async fn huge_cursor(w: &mut Mesh, stream: String, n: usize) {
    let cursor = (0..n).map(|j| (format!("nobody-{j}"), 1, 1)).collect();
    let r = ask(
        w,
        0,
        &Control::ReadCursor {
            stream,
            cursor,
            max_bytes: 1 << 20,
            times: false,
        },
    )
    .await;
    judge(w, r);
}

#[when(regex = r#"^a client commits a position of (\d+) writers on stream "([\w/-]+)"$"#)]
async fn huge_commit(w: &mut Mesh, n: usize, stream: String) {
    let cursor = (0..n).map(|j| (format!("nobody-{j}"), 1, 1)).collect();
    let r = ask(
        w,
        0,
        &Control::Commit {
            group: "g".into(),
            stream,
            cursor,
            generation: 0,
        },
    )
    .await;
    judge(w, r);
}

#[when(regex = r#"^a client fetches (\d+) batches of stream "([\w/-]+)" by id in one request$"#)]
async fn huge_fetch(w: &mut Mesh, n: usize, stream: String) {
    let log = log_of(&stream, "w0");
    let ids = (0..n)
        .map(|j| BatchId {
            log: log.clone(),
            first_seq: j as u64,
        })
        .collect();
    let r = ask(w, 0, &Control::Fetch { ids }).await;
    judge(w, r);
}

#[when(regex = r"^a client asks node (\d+) for its status$")]
async fn status_asked(w: &mut Mesh, i: usize) {
    let r = ask(w, i, &Control::Status).await;
    judge(w, r);
}

#[when(regex = r#"^a client asks for the newest value of every key of stream "([\w/-]+)"$"#)]
async fn latest_asked(w: &mut Mesh, stream: String) {
    let r = ask(w, 0, &Control::Latest { stream }).await;
    judge(w, r);
}

#[then(regex = r"^the node refused (\d+) of those requests$")]
async fn refused(w: &mut Mesh, n: usize) {
    assert_eq!(w.mem.refused.1, n, "of {} requests", w.mem.refused.0);
}

#[when(regex = r"^repair on node (\d+) has nothing left to pull$")]
async fn caught_up(w: &mut Mesh, i: usize) {
    // (not a count of batches: each node's retention drops its own segments)
    let deadline = Instant::now() + Duration::from_secs(900);
    loop {
        if let Ok(ControlResp::Repair { fetched: 0, errors }) =
            w.client().control(i, &Control::Repair).await
            && errors.is_empty()
        {
            return;
        }
        let exited =
            (w.procs.lock().unwrap()[i].as_mut()).and_then(|c| c.try_wait().ok().flatten());
        assert!(
            exited.is_none(),
            "node {i} died while catching up ({exited:?}): {}",
            tail(&w.node_log(i))
        );
        assert!(Instant::now() < deadline, "node {i} has not caught up");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// A writer log out of RAM, and after a restart, still refuses what retention took of it: the
/// first batch of a writer's first start (`restarting_writers`), byte for byte, is refused, not
/// stored again. Its writer's later starts close that epoch here (the CursorBound model in crates/models/src/cursor.rs,
/// Fence), so a client is told rejected: retrying it anywhere is no use.
#[then(
    regex = r#"^the first batch of writer (\d+)'s first start to stream "([\w/-]+)" of (\d+) bytes, sent again, is refused$"#
)]
async fn first_batch_refused(w: &mut Mesh, j: usize, stream: String, bytes: usize) {
    let c = conn(w, 0).await;
    let b = Batch::encode(
        &log_of(&stream, &format!("w{j:04}")),
        0,
        &[(0, &payload("w", 0, bytes)[..])],
    )
    .unwrap();
    let f = c.call(Kind::Append, encode_append(1, &b), Duration::from_secs(30));
    let a = Ack::decode(f.await.unwrap().body).unwrap();
    assert_eq!(a.status, AckStatus::Rejected, "{a:?}");
}

/// Producers that restart: every start is a new epoch, so new writer logs on both streams.
#[when(
    regex = r#"^(\d+) writers that start (\d+) times each append, at every start, (\d+) batches of (\d+) KiB to stream "([\w/-]+)" and (\d+) batches of (\d+) bytes to stream "([\w/-]+)"$"#
)]
#[allow(clippy::too_many_arguments)]
async fn restarting_writers(
    w: &mut Mesh,
    writers: usize,
    starts: u64,
    n: usize,
    kib: usize,
    fast: String,
    m: usize,
    bytes: usize,
    slow: String,
) {
    let c = conn(w, 0).await;
    let (big, small) = (payload("w", 0, kib << 10), payload("w", 0, bytes));
    for epoch in 1..=starts {
        for (stream, count, p) in [(&fast, n, &big), (&slow, m, &small)] {
            // one batch a writer at a time: a writer's batches in sequence
            for seq in 0..count as u64 {
                let (ok, _) = pipeline(&c, writers, writers, 1, |j| {
                    let log = LogId {
                        epoch,
                        ..log_of(stream, &format!("w{j:04}"))
                    };
                    Batch::encode(&log, seq, &[(seq, &p[..])]).unwrap()
                })
                .await;
                assert_eq!(ok, writers, "every append is acknowledged");
            }
        }
    }
}

#[then(
    regex = r"^node (\d+)'s metrics count at most (\d+) writer logs and at most (\d+) index entries for the segments it keeps$"
)]
async fn index_is_flat(w: &mut Mesh, node: usize, logs: u64, most: u64) {
    // (once retention has caught up with the last appends: a sample taken as they end
    // counts the segments the next pass drops, and the logs its checkpoint retires; entries
    // that leaked would never go)
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let per_segment = index_entries(w, node, "log_segment").await
            + index_entries(w, node, "stream_segment").await;
        let held = index_entries(w, node, "writer_log").await;
        if per_segment <= most && held <= logs {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{per_segment} entries for the segments kept, {held} writer logs"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The cleaner did copy forward (since the node started): the log turned over many times.
#[then(regex = r"^node (\d+)'s cleaner copied batches forward$")]
async fn copied_forward(w: &mut Mesh, node: usize) {
    let copied = metric(w, node, "icecore_retention_copied_batches_total").await;
    // (with what the node's metrics say of its retention: what was cut, what it holds)
    if copied == 0 {
        let m = scrape(w, node).await;
        let lines: Vec<&str> = (m.lines())
            .filter(|l| l.starts_with("icecore_retention") || l.starts_with("icecore_stream_bytes"))
            .collect();
        panic!("node {node} copied no batch forward:\n{}", lines.join("\n"));
    }
}
