//! Acceptance scenarios (tests/acceptance/features) against real `icecore-node` processes:
//! SIGKILLs, files damaged on disk, restarts, retention, replication and subscriptions.
//!
//! cargo test -p icecore-cluster --test acceptance -- --tags 'not @nightly'
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use cucumber::{World, given, then, when};
use icecore_cluster::client::{MeshClient, Writer};
use icecore_cluster::history;
use icecore_cluster::proto::*;
use icecore_cluster::transport::Addr;
use icecore_storage::record;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

#[cfg(feature = "agents")]
mod a2a;
#[cfg(feature = "agents")]
mod agents;
#[cfg(feature = "agents")]
mod agui;
mod archive;
mod churn;
#[cfg(feature = "agents")]
mod clients;
mod conns;
#[cfg(feature = "agents")]
mod dev;
#[cfg(feature = "agents")]
mod digest;
mod drain;
#[cfg(feature = "agents")]
mod durable_streams;
mod export;
mod followed;
mod lostwrites;
#[cfg(feature = "agents")]
mod mcp;
mod memory;
mod object_store;
#[cfg(feature = "agents")]
mod otlp;
mod owned;
#[cfg(feature = "agents")]
mod owned_http;
mod panics;
#[cfg(feature = "export")]
mod parquet;
#[cfg(feature = "agents")]
mod proxy;
mod tiered;
#[cfg(feature = "agents")]
mod viewer;

/// The node's binary: `ICECORE_NODE_BIN`, else the one cargo built for this test.
fn node_bin() -> &'static Path {
    static BIN: LazyLock<PathBuf> = LazyLock::new(|| {
        std::env::var_os("ICECORE_NODE_BIN")
            .map_or_else(|| env!("CARGO_BIN_EXE_icecore-node").into(), PathBuf::from)
    });
    &BIN
}

/// The service gateway's binary: `ICECORE_GATEWAY_BIN`, else `icecore-gateway` beside the node's.
fn gateway_bin() -> &'static Path {
    static BIN: LazyLock<PathBuf> = LazyLock::new(|| {
        std::env::var_os("ICECORE_GATEWAY_BIN").map_or_else(
            || node_bin().with_file_name("icecore-gateway"),
            PathBuf::from,
        )
    });
    &BIN
}

/// The Community gateway's binary (operator-configured tokens, no tenancy):
/// `ICECORE_GATEWAY_COMMUNITY_BIN`, else `icecore-gateway-community` beside the node's.
fn community_gateway_bin() -> &'static Path {
    static BIN: LazyLock<PathBuf> = LazyLock::new(|| {
        std::env::var_os("ICECORE_GATEWAY_COMMUNITY_BIN").map_or_else(
            || node_bin().with_file_name("icecore-gateway-community"),
            PathBuf::from,
        )
    });
    &BIN
}

static NEXT_PORT: AtomicU16 = AtomicU16::new(17_100);

struct WriterState {
    stream: String,
    name: String,
    epoch: u64,
    acked: u64,
    size: usize,
    copies: u8,
    /// A producer of the release before batch format 3, begun beside its nodes: it writes
    /// format 2 for its life, and a retry of its batch is of format 2.
    format_2: bool,
}

type SubLog = Arc<Mutex<Vec<(String, u64, u32)>>>;
/// A tenant's feed of several streams: its client, the feed, and its streams with each one's
/// next sequence.
type Follow = (
    Arc<MeshClient>,
    icecore_cluster::client::Many,
    Vec<(String, u64)>,
);

#[derive(Default, World)]
pub struct Mesh {
    dir: Option<tempfile::TempDir>,
    n: usize,
    procs: Arc<Mutex<Vec<Option<Child>>>>,
    client: Option<Arc<MeshClient>>,
    /// A reader's SDK client that resumed its group before the group was rewound.
    before_rewind: Option<icecore_client::Client>,
    writers: Vec<WriterState>,
    subs: Vec<(SubLog, Arc<AtomicBool>)>,
    /// A reader reading a stream from its start over and over (catch-up.feature): what stops
    /// it, and the events it read.
    catching_up: Option<(Arc<AtomicBool>, tokio::task::JoinHandle<u64>)>,
    /// A client following a stream that does not read its feed yet (catch-up.feature): its
    /// client and its feed.
    unread: Option<(Arc<MeshClient>, icecore_cluster::client::Many)>,
    /// That client reading its feed slowly: what stops it, and the batches it read.
    slow: Option<(Arc<AtomicBool>, tokio::task::JoinHandle<u64>)>,
    /// How long the followed stream's batches took on average to reach the feed, as last
    /// measured (catch-up.feature).
    followed_mean: Option<Duration>,
    /// Set while the subscribers told to wait do not read (`a subscriber on node N that does
    /// not read until told to`).
    subs_wait: Arc<AtomicBool>,
    /// Clients holding a tenant's scoped token, by tenant.
    tenants: std::collections::HashMap<String, Arc<MeshClient>>,
    /// The epoch each deleted stream was deleted below.
    floors: std::collections::HashMap<String, u64>,
    /// Where node 0's metrics listen, and a number of series a scenario noted.
    metrics_port: u16,
    noted: usize,
    /// The keys the operator's command printed, by id.
    keys: std::collections::HashMap<String, String>,
    /// The tenants the operator's command said it created.
    created: Vec<String>,
    /// How much of a node's log there was when a step started it again: what it says since.
    log_from: std::collections::HashMap<usize, usize>,
    /// The live feeds a key holder opened, one a node: its client (the feed's connection)
    /// and the node's frames.
    key_feeds: Vec<(Arc<MeshClient>, tokio::sync::mpsc::Receiver<Frame>)>,
    /// What each client of a burst at the gateway was answered, and what a node counted
    /// before it.
    burst: Vec<u16>,
    burst_before: u64,
    /// How long the last timed step took.
    took: Duration,
    /// The median wait for an acknowledgement of the many writers and of the one beside them.
    waits: (Duration, Duration),
    /// The most appends of one producer that waited over a third of the client's timeout.
    slow_waits: usize,
    /// How many writers the many were, and how many of their appends were acknowledged while
    /// one of the one's waited, the median of its appends.
    meanwhile: (u64, u64),
    /// The CA of a cluster that serves TLS, the nodes' addresses and the cluster's token.
    ca: Option<Ca>,
    addrs: Vec<Addr>,
    token: String,
    old_cert: Vec<u8>,
    /// The sizes of the large events a scenario sent.
    large: Vec<usize>,
    /// The batch a writer appended, which a scenario sends again or forges against.
    appended: Option<Bytes>,
    /// The node a scenario killed, to start again.
    killed: Option<usize>,
    /// What the operator's last forced `place` printed (features/moves.feature).
    placed: String,
    /// The node a scenario froze, to start again on this release (features/upgrade.feature).
    stopped: Option<usize>,
    /// The node's answer to an old standby collector's hash-only append (features/dedup.feature).
    refused: Option<Result<String, String>>,
    /// A producer whose sync failed, to sync again (features/dedup.feature).
    retrying: Option<icecore_client::Producer>,
    /// The node a scenario killed that the cluster replaced (features/replace.feature).
    replaced: Option<usize>,
    /// The nodes the cluster began with: those past them were added.
    began: usize,
    /// The memory scenarios' limits and what they measured (memory.rs).
    mem: memory::Limits,
    /// The requests of the session a scenario sent, and its producer.
    session: Vec<Vec<u8>>,
    /// A time a scenario noted (microseconds since 1970), for reads `from_time` it.
    noted_us: u64,
    /// Packs a scenario noted (object_store.rs), to look at again.
    packs_seen: Vec<PathBuf>,
    producer: Option<icecore_client::Producer>,
    /// The most batches the SDK's producer had in flight at once (features/mesh.feature).
    most_in_flight: usize,
    /// What a producer was told of each event it sent, one a batch, in order: acked, refused,
    /// or of an outcome unknown (features/control.feature).
    told: Vec<(u64, Told)>,
    /// The parts of the appendable message a scenario sent (features/messages.feature).
    message: Vec<Vec<u8>>,
    /// The gateway's process and the port it listens on; the port of its HTTP door, if it
    /// is the service's gateway (`icecore-gateway`) and not the frames door alone.
    gateway: Arc<Mutex<Option<Child>>>,
    gateway_port: u16,
    http_port: Option<u16>,
    /// The gateway a step starts is the Community one (`community_gateway_bin`).
    community_gateway: bool,
    /// The service's other gateways a scenario started, each with the port of its HTTP door.
    more_gateways: Vec<(Child, u16)>,
    /// The bytes acknowledged by a timed step, and its seconds.
    acked: (u64, u64),
    /// A tenant's feed of several streams: its client, the feed, and the streams it
    /// asked for, each with the sequence of the next batch a step appends.
    follow: Option<Follow>,
    /// A reader's live tail, the stream it follows and the first sequences it received.
    tail: Option<(icecore_cluster::client::Tail, String)>,
    tailed: Vec<u64>,
    /// The tails the tenant's clients run (clients.rs): the client, its process, and the
    /// file its output goes to (`.err` beside it: what it said on standard error).
    client_tails: Vec<(String, Child, PathBuf)>,
    /// The previous release's node binary, if the cluster began on it, and the nodes that
    /// run this release's since (features/upgrade.feature).
    previous: Option<PathBuf>,
    upgraded: std::collections::HashSet<usize>,
    /// `previous` is a release before batch format 3 (not a build of this one: the Community
    /// node's, the build with agents): writers begun beside it write format 2.
    older: bool,
    /// The nodes' filesystem loses unsynced writes at a power cut (features/lostwrites.feature),
    /// and the writes and directory entries the cuts so far took back.
    lossy: Option<lostwrites::Lose>,
    lost: (usize, usize),
    /// Write caching: how long a node may acknowledge a batch before its fsync.
    flush_delay_ms: u64,
    /// How long a node's feed of several streams waits after a wake before it reads.
    feed_wake_ms: u64,
    /// What the clients did and saw, for `icecore_cluster::history::check`.
    history: Vec<history::Event>,
    /// The S3 stand-in of a scenario whose object store is one (tiered.rs).
    s3: tiered::S3,
    /// The nodes log at the default level, where an operator reads how a start went.
    info: bool,
    /// What a node's probes answered while it started: (path, status, body), in order.
    probed: Vec<(&'static str, u16, String)>,
    /// Connections a scenario holds open and reads nothing of: to the HTTP door, having sent a
    /// request's head and no more; to a node, having sent requests (drain.rs).
    idle: Vec<std::net::TcpStream>,
    /// The session as a client with the codec sent it: each request's key and encoded body.
    encoded: Vec<(String, Vec<u8>)>,
    /// A writer that starts again and again, and its reader (churn.rs).
    churn: churn::Churn,
    /// The agents' messages and sessions (agents.rs).
    #[cfg(feature = "agents")]
    a2a: a2a::A2a,
    #[cfg(feature = "agents")]
    agents: agents::Agents,
    owned: owned::Owned,
    #[cfg(feature = "agents")]
    http_owned: owned_http::HttpOwned,
    #[cfg(feature = "agents")]
    viewer: viewer::Viewer,
    #[cfg(feature = "agents")]
    agui: agui::Agui,
    /// The spans features/otlp.feature's exporter sent.
    #[cfg(feature = "agents")]
    exported: otlp::Exported,
    /// The replicas of an agent a scenario runs, by name (clients.rs).
    #[cfg(feature = "agents")]
    replicas: std::collections::HashMap<String, clients::Replica>,
    #[cfg(feature = "agents")]
    proxy: proxy::Proxy,
    #[cfg(feature = "agents")]
    mcp: mcp::Mcp,
    #[cfg(feature = "agents")]
    dev: dev::Dev,
    /// The requests a session had when an export began, and what the export printed.
    session_export: (usize, String),
    #[cfg(feature = "agents")]
    durable: durable_streams::Durable,
    drain: drain::Drain,
    /// Where a node panics, by node (`ICECORE_PANIC_AT`, the node's `test-util` fault:
    /// panics.rs), until it aborts.
    panic_at: std::collections::HashMap<usize, String>,
}

impl std::fmt::Debug for Mesh {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Mesh({} nodes)", self.n)
    }
}

impl Drop for Mesh {
    fn drop(&mut self) {
        for s in &self.subs {
            s.1.store(true, Ordering::Release);
        }
        for (stop, _) in self.catching_up.iter().chain(&self.slow) {
            stop.store(true, Ordering::Release);
        }
        let mut gateway = self.gateway.lock().unwrap();
        let tails = self.client_tails.iter_mut().map(|t| &mut t.1);
        for c in (self.procs.lock().unwrap().iter_mut().flatten())
            .chain(gateway.iter_mut())
            .chain(self.more_gateways.iter_mut().map(|g| &mut g.0))
            .chain(tails)
        {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn payload(writer: &str, seq: u64, size: usize) -> Vec<u8> {
    let h = writer.bytes().fold(seq.wrapping_mul(2654435761), |a, b| {
        a.wrapping_mul(31).wrapping_add(b as u64)
    });
    (0..size)
        .map(|j| (h.wrapping_add(j as u64 * 7) % 251) as u8)
        .collect()
}

impl Mesh {
    fn root(&self) -> &Path {
        self.dir.as_ref().unwrap().path()
    }
    fn client(&self) -> Arc<MeshClient> {
        self.client.clone().unwrap()
    }
    /// The binary node `i` runs.
    fn bin(&self, i: usize) -> PathBuf {
        match &self.previous {
            Some(p) if !self.upgraded.contains(&i) => p.clone(),
            _ => node_bin().into(),
        }
    }

    fn start(&self, i: usize) {
        let mut cmd = memory::command(self, i);
        cmd.env("RUST_LOG", if self.info { "info" } else { "warn" });
        if self.lossy.is_some() {
            lostwrites::preload(&mut cmd, &self.root().join(format!("n{i}")));
        }
        if let Some(at) = self.panic_at.get(&i) {
            cmd.env("ICECORE_PANIC_AT", at).env("RUST_BACKTRACE", "0");
        }
        self.procs.lock().unwrap()[i] = Some(serve(cmd, self.root(), i));
    }

    /// The power goes at node `i`: the process dies, and so does what its disk was not told
    /// to keep.
    fn cut(&mut self, i: usize) {
        self.kill(i);
        let lost = lostwrites::cut(&self.root().join(format!("n{i}")), self.lossy.unwrap());
        self.lost = (self.lost.0 + lost.0, self.lost.1 + lost.1);
    }

    fn kill(&self, i: usize) {
        memory::note_peak(self, i);
        if let Some(mut c) = self.procs.lock().unwrap()[i].take() {
            let _ = c.kill(); // SIGKILL
            let _ = c.wait();
        }
    }

    /// Node `i`'s process runs (it was not killed, or was started again).
    fn is_up(&self, i: usize) -> bool {
        self.procs.lock().unwrap()[i].is_some()
    }

    async fn wait_ready(&self, i: usize) {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            // (a node of many writer logs cannot answer `Status` in a frame: docs/MEMORY.md)
            let up = match self.mem.limited() {
                true => memory::answers(self, i).await,
                false => self.status(i).await.is_some(),
            };
            if up {
                return;
            }
            if let Some(c) = self.procs.lock().unwrap()[i].as_mut()
                && let Ok(Some(st)) = c.try_wait()
            {
                panic!(
                    "node {i} exited during startup ({st}): {}",
                    self.node_log(i)
                );
            }
            assert!(
                Instant::now() < deadline,
                "node {i} not ready: {}",
                self.node_log(i)
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn node_log(&self, i: usize) -> String {
        std::fs::read_to_string(self.root().join(format!("n{i}.log"))).unwrap_or_default()
    }

    async fn status(&self, i: usize) -> Option<Status> {
        match self.client().control(i, &Control::Status).await {
            Ok(ControlResp::Status(s)) => Some(s),
            _ => None,
        }
    }

    /// The batches node `i` holds among `seqs` of a writer.
    async fn fetch(&self, i: usize, w: &WriterState, seqs: &[u64]) -> Vec<Batch> {
        let mut out = vec![];
        for chunk in seqs.chunks(256) {
            let ids: Vec<BatchId> = chunk
                .iter()
                .map(|&s| BatchId {
                    log: LogId {
                        stream: w.stream.clone(),
                        writer: w.name.clone(),
                        epoch: w.epoch,
                    },
                    first_seq: s,
                })
                .collect();
            let body = Bytes::from(serde_json::to_vec(&Control::Fetch { ids }).unwrap());
            // (asked again while the call times out: a loaded runner answers late)
            let deadline = Instant::now() + Duration::from_secs(20);
            let f = loop {
                match self.client().call(i, Kind::Control, body.clone()).await {
                    Err(e) if timed_out(&e) && Instant::now() < deadline => {}
                    f => break f.expect("fetch"),
                }
            };
            assert_eq!(f.kind, Kind::Batches);
            let mut b = &f.body[..];
            while b.len() >= 4 {
                let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                out.push(Batch::parse(f.body.slice_ref(&b[4..4 + n])).expect("valid batch"));
                b = &b[4 + n..];
            }
        }
        out
    }

    fn active_segment(&self, i: usize) -> PathBuf {
        let mut v: Vec<PathBuf> = std::fs::read_dir(self.root().join(format!("n{i}/log")))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.file_name().unwrap().to_string_lossy().starts_with("seg-")
                    && p.extension().is_some_and(|x| x == "log")
            })
            .collect();
        v.sort();
        v.pop().expect("an active segment")
    }

    async fn append(&mut self, w: usize, n: u64) {
        let c = self.client();
        let preferred = w % self.n;
        let ws = &mut self.writers[w];
        let mut writer = Writer::new(c, &ws.stream, &ws.name, ws.epoch, preferred, ws.copies);
        writer.next_seq = ws.acked;
        for _ in 0..n {
            let seq = writer.next_seq;
            let p = payload(&ws.name, seq, ws.size);
            let invoked = clock();
            // (a producer of the previous release, beside its nodes: it writes format 2,
            // which nodes of either release read; nodes are rolled before producers)
            let b = writer.encode(&[(seq, &p[..])]).unwrap();
            let b = if ws.format_2 { format_2(&b) } else { b };
            writer
                .append_encoded(&b, 1)
                .await
                .unwrap_or_else(|e| panic!("append {seq}: {e}"));
            ws.acked = writer.next_seq;
            let item = history::Item {
                stream: ws.stream.clone(),
                log: format!("{}/{}", ws.name, ws.epoch),
                seq,
                crc: crc32c::crc32c(&p) as u64,
            };
            let op = history::Op::Append(item, history::Outcome::Acked);
            self.history.push(history::Event {
                op,
                invoked,
                completed: clock(),
            });
        }
    }
}

/// A batch of format 3 as a producer of a release before it writes it: format 2's magic and its
/// identity field (0, its own) in 4 bytes, under its CRC again.
fn format_2(b: &Bytes) -> Bytes {
    let at =
        4 + 2 + Batch::stream_of(b).unwrap().len() + 2 + Batch::writer_of(b).unwrap().len() + 20;
    assert_eq!(&b[..4], b"PCB3", "an uncompressed batch of format 3");
    let mut v = [&b"PCB2"[..], &b[4..at + 4], &b[at + 8..b.len() - 4]].concat();
    let crc = crc32c::crc32c(&v);
    v.extend_from_slice(&crc.to_le_bytes());
    Bytes::from(v)
}

/// The history's clock: nanoseconds since the run began.
fn clock() -> u64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

/// Node `i` of the cluster under `root`, serving: `cmd` is its binary and environment.
fn serve(mut cmd: Command, root: &Path, i: usize) -> Child {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join(format!("n{i}.log")))
        .unwrap();
    cmd.args(["serve", "--config"])
        .arg(root.join(format!("node-{i}.json")))
        .args(["--threads", "2"])
        // (the node logs to stdout, and panics to stderr: an operator reads both)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .expect("spawn icecore-node")
}

/// Segment generation (header offset 16) and the offsets of its valid records.
fn records(seg: &Path) -> (u64, Vec<(u64, usize)>) {
    let data = std::fs::read(seg).unwrap();
    let generation = u64::from_le_bytes(data[16..24].try_into().unwrap());
    let mut off = 4096;
    let mut v = vec![];
    while let record::Decoded::Record { header, next, .. } = record::decode(&data, off, generation)
    {
        v.push((off as u64, header.len as usize));
        off = next;
    }
    (generation, v)
}

fn patch(path: &Path, offset: u64, bytes: &[u8]) {
    use std::os::unix::fs::FileExt;
    let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.write_all_at(bytes, offset).unwrap();
    f.sync_all().unwrap();
}

// ---------------------------------------------------------------------------

#[given(
    regex = r#"^a (\d+)-node cluster with (\d+) MiB segments(?: and (\d+) MiB retention)?(?:, where stream "([\w/*-]+)" (?:retains (\d+) MiB|keeps (\d+) seconds( as an extents class)?|has (\d+) copies|is (compacted)))?((?:, where (?:a batch is acknowledged once written|idle streams leave RAM|the nodes keep the control plane|the nodes keep an audit log|the nodes serve TLS|its copies are not bounded|a log held at a gap counts after a second|the nodes keep a dedup window|only a scenario's repair runs|a stream holds at most \d+ writer logs|a feed holds at most \d+ batches behind gaps|a compacted stream holds at most \d+ bytes))*)(?:, with (\d+) KiB for streams in RAM)?(?:, where a node unreachable for (\d+) seconds is replaced)?(?:, where tenant "(\w+)" holds a token for "([\w/]+)"(?: at (\d+) KiB a second)? and peers have their own token)?$"#
)]
#[allow(clippy::too_many_arguments)]
async fn cluster(
    w: &mut Mesh,
    n: usize,
    seg_mb: u64,
    retention_mb: String,
    stream: String,
    stream_mb: String,
    stream_s: String,
    extents: String,
    stream_copies: String,
    compacted: String,
    flags: String,
    hot_kib: String,
    replace_s: String,
    tenant: String,
    prefix: String,
    rate_kib: String,
) {
    // the on/off clauses, in any order
    let (caching, dormant, control, audit, tls) = (
        flags.contains("acknowledged once written"),
        flags.contains("idle streams leave RAM"),
        flags.contains("control plane"),
        flags.contains("audit log"),
        flags.contains("serve TLS"),
    );
    let gap = flags.contains("held at a gap");
    let dedup = flags.contains("dedup window");
    let dir = tempfile::tempdir().unwrap();
    let base = NEXT_PORT.fetch_add(10, Ordering::Relaxed);
    let mut cmd = Command::new(w.bin(0));
    cmd.args(["init", "--nodes", &n.to_string()])
        .args([
            "--base-port",
            &base.to_string(),
            "--segment-mb",
            &seg_mb.to_string(),
        ])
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
    // TLS: a CA, one certificate for every node (they are all 127.0.0.1), and `tls://` addresses
    let secure = |v: &mut serde_json::Value| {
        *v = v.as_str().unwrap().replace("tcp://", "tls://").into();
    };
    if tls {
        let ca = Ca::new();
        std::fs::write(dir.path().join("ca.pem"), ca.cert.pem()).unwrap();
        write_pair(dir.path(), &ca.issue());
        let p = dir.path().join("cluster.json");
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        v["nodes"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .for_each(secure);
        v["ca"] = dir.path().join("ca.pem").to_str().unwrap().into();
        std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
        icecore_cluster::transport::trust(&dir.path().join("ca.pem")).unwrap();
        w.ca = Some(ca);
    }
    for i in 0..n {
        // retention runs often enough for a scenario to see it
        let p = dir.path().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        v["retention_interval_ms"] = 200.into();
        if n == 1 {
            // one node keeps one copy, as an operator of a single node writes it
            v["target_copies"] = 1.into();
        }
        if tls {
            let at = |f: &str| dir.path().join(f).to_str().unwrap().to_string();
            v["tls"] = serde_json::json!({ "cert": at("node.pem"), "key": at("node.key"), "ca": at("ca.pem") });
            for peer in v["peers"].as_array_mut().unwrap() {
                secure(&mut peer["addr"]);
            }
        }
        if gap {
            v["gap_held_ms"] = 1000.into();
        }
        if dedup {
            v["dedup_window_ms"] = 300_000.into();
        }
        // (each "holds at most N ..." clause: the cap it names)
        for m in flags.split("holds at most ").skip(1) {
            let mut words = m.split(' ');
            let max: u64 = words.next().unwrap().parse().unwrap();
            let field = match words.next() {
                Some("writer") => "max_writer_logs_per_stream",
                Some("batches") => "max_held_batches_per_feed",
                _ => "compacted_stream_bytes_max",
            };
            v[field] = max.into();
        }
        if dormant {
            v["dormant_after_ms"] = 0.into();
        }
        if let Ok(kib) = hot_kib.parse::<u64>() {
            v["hot_streams_bytes"] = (kib << 10).into();
        }
        if control {
            v["control"] = true.into();
        }
        if audit {
            v["audit"] = true.into();
        }
        if let Ok(secs) = replace_s.parse::<u64>() {
            v["replace_after_ms"] = (secs * 1000).into();
        }
        if w.lossy.is_some() || flags.contains("only a scenario's repair runs") {
            // a copy a node lost is not quietly brought back, nor a stream handed off or a
            // list settled under: only a scenario's repair runs
            v["repair_interval_ms"] = 3_600_000.into();
        }
        if w.flush_delay_ms > 0 {
            v["flush_delay_ms"] = w.flush_delay_ms.into();
        }
        if w.feed_wake_ms > 0 {
            v["feed_wake_batch_ms"] = w.feed_wake_ms.into();
        }
        if caching {
            v["flush_delay_ms"] = 50.into();
        }
        if flags.contains("its copies are not bounded") {
            v["copy_ratio"] = 1e300.into();
        }
        // (scraped by the metrics scenarios; the nodes' own ports are the first of the ten)
        v["listen_metrics"] = format!("127.0.0.1:{}", base + 5 + i as u16).into();
        if let Ok(mb) = stream_mb.parse::<u64>() {
            v["streams"] = serde_json::json!({ stream.clone(): { "retention_bytes": mb << 20 } });
        }
        if let Ok(s) = stream_s.parse::<u64>() {
            v["streams"] = serde_json::json!({ stream.clone(): { "retention_ms": s * 1000 } });
            if !extents.is_empty() {
                v["streams"][&stream]["extents"] = true.into();
            }
        }
        if let Ok(n) = stream_copies.parse::<u64>() {
            v["streams"] = serde_json::json!({ stream.clone(): { "copies": n } });
        }
        if !compacted.is_empty() {
            v["streams"] = serde_json::json!({ stream.clone(): { "compacted": true } });
        }
        if !tenant.is_empty() {
            // as an operator writes it: `read` and `write` left out
            v["tokens"] = serde_json::json!([{ "token": format!("tok-{tenant}"), "prefixes": [prefix.clone()] }]);
            v["peer_token"] = "peers-only".into();
            if let Ok(kib) = rate_kib.parse::<u64>() {
                v["tokens"][0]["append_bytes_per_s"] = (kib << 10).into();
            }
        }
        std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    }
    w.metrics_port = base + 5;
    let cf: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("cluster.json")).unwrap()).unwrap();
    let addrs: Vec<Addr> = cf["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a.as_str().unwrap().parse().unwrap())
        .collect();
    (w.addrs, w.token) = (addrs.clone(), cf["token"].as_str().unwrap().into());
    let mut mc = Arc::into_inner(
        MeshClient::new(addrs.clone(), cf["token"].as_str().unwrap().into()).unwrap(),
    )
    .unwrap();
    mc.rpc_timeout = Duration::from_millis(1500);
    mc.append_deadline = Duration::from_secs(60);
    if !tenant.is_empty() {
        let t = MeshClient::new(addrs, format!("tok-{tenant}")).unwrap();
        let mut t = Arc::into_inner(t).unwrap();
        (t.rpc_timeout, t.append_deadline) = (mc.rpc_timeout, Duration::from_secs(10));
        w.tenants.insert(tenant.clone(), Arc::new(t));
    }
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
    // (a first start of the control plane needs every node once: a scenario that then
    // takes nodes away starts from a control plane that formed)
    let deadline = Instant::now() + Duration::from_secs(60);
    for i in (0..n).filter(|_| control) {
        while gauge(w, i, "icecore_control_leader_known").await != 1.0
            || gauge(w, i, "icecore_control_rejoining").await != 0.0
        {
            assert!(
                Instant::now() < deadline,
                "node {i}: no leader of the control plane"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

#[given(regex = r"^a subscriber on node (\d+)( that does not read until told to)?$")]
async fn subscriber(w: &mut Mesh, node: usize, waits: String) {
    // (a live feed from now: the stream's end, as the node holds it)
    let mc = w.client();
    let mut sub = mc
        .tail(node, "s", mc.end(node, "s").await.unwrap())
        .await
        .unwrap();
    let log: SubLog = Default::default();
    let stop = Arc::new(AtomicBool::new(false));
    let (l, s) = (log.clone(), stop.clone());
    let wait = (!waits.is_empty()).then(|| w.subs_wait.clone());
    if let Some(wait) = &wait {
        wait.store(true, Ordering::Release);
    }
    tokio::spawn(async move {
        // (its connection takes nothing meanwhile: the node's feed waits for room, and what
        // it pushes caught-up feeds goes past it)
        while wait.as_ref().is_some_and(|x| x.load(Ordering::Acquire)) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        while !s.load(Ordering::Acquire) {
            if let Ok(Some(Ok(b))) =
                tokio::time::timeout(Duration::from_millis(200), sub.next()).await
            {
                l.lock()
                    .unwrap()
                    .push((b.id.log.writer.clone(), b.id.first_seq, b.count));
            }
        }
    });
    w.subs.push((log, stop));
}

fn new_writer(w: &mut Mesh, size: usize, copies: u8) -> usize {
    let i = w.writers.len();
    w.writers.push(WriterState {
        stream: "s".into(),
        name: format!("writer-{i}"),
        epoch: 1,
        acked: 0,
        size,
        copies,
        format_2: w.older,
    });
    i
}

#[when(
    regex = r#"^a writer appends (\d+) batches of (\d+) bytes(?: to stream "([\w./*-]+)")? with (\d+) cop(?:y|ies)$"#
)]
async fn append(w: &mut Mesh, n: u64, size: usize, stream: String, copies: u8) {
    let i = new_writer(w, size, copies);
    if !stream.is_empty() {
        w.writers[i].stream = stream;
    }
    w.append(i, n).await;
}

/// Appends whose outcome the client never learns (a copy short, until its deadline): each is
/// a batch of a writer of its own, which gives up on it, so nothing later settles it.
#[when(
    regex = r#"^(\d+) writers each send stream "([\w/-]+)" a batch with (\d+) copies that is not acknowledged$"#
)]
async fn append_unanswered(w: &mut Mesh, k: usize, stream: String, copies: u8) {
    let mc = MeshClient::new(w.addrs.clone(), w.token.clone()).unwrap();
    let mut mc = Arc::into_inner(mc).unwrap();
    (mc.rpc_timeout, mc.append_deadline) = (Duration::from_millis(1500), Duration::from_secs(2));
    let mc = Arc::new(mc);
    for i in 0..k {
        let name = format!("unanswered-{i}");
        let p = payload(&name, 0, 1000);
        let mut writer = Writer::new(mc.clone(), &stream, &name, 1, i % w.n, copies);
        let invoked = clock();
        let r = writer.append(&[(0, &p[..])]).await;
        assert!(r.is_err(), "acknowledged: {:?}", r.map(|x| x.ack));
        let item = history::Item {
            stream: stream.clone(),
            log: format!("{name}/1"),
            seq: 0,
            crc: crc32c::crc32c(&p) as u64,
        };
        w.history.push(history::Event {
            op: history::Op::Append(item, history::Outcome::Unknown),
            invoked,
            completed: clock(),
        });
    }
}

#[when(
    regex = r#"^(\d+) writers each append (\d+) batches of (\d+) bytes with (\d+) cop(?:y|ies)(?:, one in (\d+) of them to stream "([\w/-]+)")?$"#
)]
async fn append_many(
    w: &mut Mesh,
    k: usize,
    n: u64,
    size: usize,
    copies: u8,
    one_in: String,
    stream: String,
) {
    let ids: Vec<usize> = (0..k).map(|_| new_writer(w, size, copies)).collect();
    let mut tasks = vec![];
    for (j, &i) in ids.iter().enumerate() {
        if one_in.parse().is_ok_and(|m: usize| j % m == 0) {
            w.writers[i].stream = stream.clone();
        }
        let c = w.client();
        let preferred = i % w.n;
        let (name, epoch) = (w.writers[i].name.clone(), w.writers[i].epoch);
        let stream = w.writers[i].stream.clone();
        tasks.push(tokio::spawn(async move {
            let mut writer = Writer::new(c, &stream, &name, epoch, preferred, copies);
            for seq in 0..n {
                let p = payload(&name, seq, size);
                writer.append(&[(seq, &p[..])]).await.unwrap();
            }
            n
        }));
    }
    for (t, &i) in tasks.into_iter().zip(&ids) {
        w.writers[i].acked = t.await.unwrap();
    }
}

#[when(regex = r"^(\d+) streams each get a batch of (\d+) bytes with (\d+) copies$")]
async fn many_streams(w: &mut Mesh, k: usize, size: usize, copies: u8) {
    let ids: Vec<usize> = (0..k)
        .map(|j| {
            let i = new_writer(w, size, copies);
            w.writers[i].stream = format!("d{j:05}");
            i
        })
        .collect();
    // 16 at a time
    for chunk in ids.chunks(16) {
        let mut tasks = vec![];
        for &i in chunk {
            let (c, preferred) = (w.client(), i % w.n);
            let ws = &w.writers[i];
            let (stream, name, epoch) = (ws.stream.clone(), ws.name.clone(), ws.epoch);
            tasks.push(tokio::spawn(async move {
                let mut writer = Writer::new(c, &stream, &name, epoch, preferred, copies);
                let p = payload(&name, 0, size);
                writer.append(&[(0, &p[..])]).await.unwrap();
            }));
        }
        for (t, &i) in tasks.into_iter().zip(chunk) {
            t.await.unwrap();
            w.writers[i].acked = 1;
        }
    }
}

#[when(regex = r"^node (\d+) is replaced by an empty one$")]
async fn replace_node(w: &mut Mesh, i: usize) {
    w.kill(i);
    std::fs::remove_dir_all(w.root().join(format!("n{i}"))).unwrap();
    w.start(i);
    w.wait_ready(i).await;
}

#[then(regex = r"^node (\d+) holds at least (\d+) streams only on disk$")]
async fn dormant_streams(w: &mut Mesh, i: usize, n: u64) {
    // the next retention pass puts them out of RAM
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let s = w.status(i).await.unwrap();
        if s.streams_dormant >= n {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {i}: {} dormant, {} in RAM",
            s.streams_dormant,
            s.streams_hot
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Every stream but the one being written (its batches in the active segment) is out of RAM.
#[then(regex = r"^node (\d+) holds every stream but the writer's only on disk$")]
async fn all_but_writer_dormant(w: &mut Mesh, i: usize) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let s = w.status(i).await.unwrap();
        if s.streams_hot <= 1 && s.streams_dormant >= 1 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {i}: {} dormant, {} in RAM",
            s.streams_dormant,
            s.streams_hot
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[when(regex = r"^the writer appends (\d+) more batches$")]
async fn append_more(w: &mut Mesh, n: u64) {
    let i = w.writers.len() - 1;
    w.append(i, n).await;
}

/// A single node's writer whose node stops taking batches (its disk full, its fsync failed):
/// it appends until one is not acknowledged, whose outcome stays unknown in the history.
#[when(regex = r"^the writer appends up to (\d+) more batches, while they are acknowledged$")]
async fn append_while_acked(w: &mut Mesh, n: u64) {
    let mc = MeshClient::new(w.addrs.clone(), w.token.clone()).unwrap();
    let mut mc = Arc::into_inner(mc).unwrap();
    (mc.rpc_timeout, mc.append_deadline) = (Duration::from_millis(1500), Duration::from_secs(5));
    let ws = w.writers.last_mut().unwrap();
    let mut writer = Writer::new(Arc::new(mc), &ws.stream, &ws.name, ws.epoch, 0, ws.copies);
    writer.next_seq = ws.acked;
    for _ in 0..n {
        let seq = writer.next_seq;
        let p = payload(&ws.name, seq, ws.size);
        let invoked = clock();
        let r = writer.append(&[(seq, &p[..])]).await;
        ws.acked = writer.next_seq;
        let item = history::Item {
            stream: ws.stream.clone(),
            log: format!("{}/{}", ws.name, ws.epoch),
            seq,
            crc: crc32c::crc32c(&p) as u64,
        };
        let outcome = match r {
            Ok(_) => history::Outcome::Acked,
            Err(_) => history::Outcome::Unknown,
        };
        w.history.push(history::Event {
            op: history::Op::Append(item, outcome),
            invoked,
            completed: clock(),
        });
        if r.is_err() {
            return;
        }
    }
}

#[when(
    regex = r"^a writer appends (\d+) batches of (\d+) bytes with (\d+) cop(?:y|ies) while node (\d+) is killed (\d+) times$"
)]
async fn append_with_kills(w: &mut Mesh, n: u64, size: usize, copies: u8, node: usize, kills: u32) {
    let i = new_writer(w, size, copies);
    let (stop, killer) = killer(w, node, kills);
    w.append(i, n).await;
    stop.store(true, Ordering::Release);
    killer.join().unwrap();
    w.wait_ready(node).await;
}

#[when(
    regex = r"^(\d+) writers each append (\d+) batches of (\d+) bytes with (\d+) copies while node (\d+) is killed (\d+) times$"
)]
async fn append_many_with_kills(
    w: &mut Mesh,
    k: usize,
    n: u64,
    size: usize,
    copies: u8,
    node: usize,
    kills: u32,
) {
    let (stop, killer) = killer(w, node, kills);
    append_many(w, k, n, size, copies, String::new(), String::new()).await;
    stop.store(true, Ordering::Release);
    killer.join().unwrap();
    w.wait_ready(node).await;
}

/// Node `node` killed `kills` times, spread over a run, until `stop` is set.
fn killer(w: &Mesh, node: usize, kills: u32) -> (Arc<AtomicBool>, std::thread::JoinHandle<()>) {
    let stop = Arc::new(AtomicBool::new(false));
    let (procs, root, stop2) = (w.procs.clone(), w.root().to_path_buf(), stop.clone());
    // (on the binary it runs: a Community node's is not the Enterprise one)
    let bin = w.bin(node);
    // the killer: SIGKILL, restart, wait, repeat, spread over the run
    let killer = std::thread::spawn(move || {
        for _ in 0..kills {
            // (the fault's timing, not a wait: when in the run the kill lands)
            std::thread::sleep(Duration::from_millis(300 + rand::random::<u64>() % 700));
            if stop2.load(Ordering::Acquire) {
                break;
            }
            if let Some(mut c) = procs.lock().unwrap()[node].take() {
                let _ = c.kill();
                let _ = c.wait();
            }
            // (the fault: the node stays down a moment before its restart)
            std::thread::sleep(Duration::from_millis(100));
            procs.lock().unwrap()[node] = Some(serve(Command::new(&bin), &root, node));
        }
    });
    (stop, killer)
}

/// A node took its peers' replicates in frames of several (`Kind::ReplicateMany`): more
/// replicates than frames (replicates that waited for a peer went to it together).
#[then(regex = r"^the metrics of node (\d+) say its peers sent it several replicates a frame$")]
async fn replicate_frames(w: &mut Mesh, node: usize) {
    let frames = metric(w, node, "icecore_replicate_frames_total").await;
    let ok = r#"icecore_requests_total{kind="replicate",outcome="ok"}"#;
    let replicates = metric(w, node, ok).await;
    assert!(
        replicates > frames && frames > 0,
        "{replicates} in {frames} frames"
    );
}

/// A node took its clients' appends in frames of several (`Kind::AppendMany`): more appends
/// than frames.
#[then(regex = r"^the metrics of node (\d+) say its clients sent it several appends a frame$")]
async fn append_frames(w: &mut Mesh, node: usize) {
    let ok = r#"icecore_requests_total{kind="append",outcome="ok"}"#;
    let appends = metric(w, node, ok).await;
    let frames = metric(w, node, "icecore_append_frames_total").await;
    assert!(
        appends > frames && frames > 0,
        "{appends} in {frames} frames"
    );
}

/// Each writer's stream read from its start on every node: each writer's acknowledged batches,
/// each once, in order (an append sent again is stored once).
#[then(regex = r"^every writer's acknowledged batches are read once each from every node$")]
async fn read_once(w: &mut Mesh) {
    let streams: std::collections::BTreeSet<String> =
        w.writers.iter().map(|ws| ws.stream.clone()).collect();
    for stream in streams {
        for node in 0..w.n {
            // (each writer log's batches, and where the cursor stands in it)
            let mut seqs: std::collections::HashMap<(String, u64), Vec<u64>> = Default::default();
            let mut at: std::collections::HashMap<(String, u64), u64> = Default::default();
            loop {
                let req = Control::ReadCursor {
                    stream: stream.clone(),
                    cursor: (at.iter()).map(|((w, e), n)| (w.clone(), *e, *n)).collect(),
                    max_bytes: 1 << 20,
                    times: false,
                };
                let body = Bytes::from(serde_json::to_vec(&req).unwrap());
                let f = w.client().call(node, Kind::Control, body).await.unwrap();
                assert_eq!(f.kind, Kind::Batches);
                if f.body.is_empty() {
                    break;
                }
                let mut b = &f.body[..];
                while b.len() >= 4 {
                    let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                    let x = Batch::parse(f.body.slice_ref(&b[4..4 + n])).unwrap();
                    b = &b[4 + n..];
                    let log = (x.id.log.writer.clone(), x.id.log.epoch);
                    seqs.entry(log.clone()).or_default().push(x.id.first_seq);
                    at.insert(log, x.end_seq());
                }
            }
            for ws in w.writers.iter().filter(|ws| ws.stream == stream) {
                let got = seqs
                    .remove(&(ws.name.clone(), ws.epoch))
                    .unwrap_or_default();
                let want: Vec<u64> = (0..ws.acked).collect();
                assert_eq!(got, want, "writer {} on node {node}", ws.name);
            }
        }
    }
}

#[then(
    regex = r"^node (\d+)'s status names the first (\d+) of its (\d+) writer logs and says it holds (\d+)$"
)]
async fn status_cut(w: &mut Mesh, i: usize, named: usize, logs: usize, total: u64) {
    let s = w.status(i).await.expect("a status");
    let mut want: Vec<String> = (0..logs).map(|j| format!("w{j:08}")).collect();
    want.truncate(named);
    let got: Vec<String> = s.logs.iter().map(|f| f.log.writer.clone()).collect();
    assert_eq!((got, s.logs_total), (want, total));
}

#[when(regex = r"^node (\d+) is killed and restarted$")]
async fn kill_restart(w: &mut Mesh, i: usize) {
    w.kill(i);
    w.start(i);
    w.wait_ready(i).await;
}

#[when(regex = r"^node (\d+) is stopped$")]
async fn stop(w: &mut Mesh, i: usize) {
    w.kill(i);
}

/// The operator's config file, as `icecore-node init` wrote it and the cluster step changed it.
fn node_config(w: &Mesh, i: usize) -> (PathBuf, serde_json::Value) {
    let p = w.root().join(format!("node-{i}.json"));
    let v = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    (p, v)
}

#[when(regex = r#"^node (\d+)'s config gives tenant "(\w+)" the prefix "([^"]*)"$"#)]
async fn token_prefix(w: &mut Mesh, i: usize, tenant: String, prefix: String) {
    let (p, mut v) = node_config(w, i);
    let tokens = v["tokens"].as_array_mut().expect("the config's tokens");
    let t = (tokens.iter_mut())
        .find(|t| t["token"].as_str().is_some_and(|x| x.contains(&tenant)))
        .expect("the tenant's token");
    t["prefixes"] = serde_json::json!([prefix]);
    std::fs::write(p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
}

#[when(
    regex = r#"^node (\d+)'s config asks for (?:(\d+) copies|(the control plane)|an object store (with a tenant's destination|with a takeover bound)|an extents class "([\w/*-]+)"), with a data directory that does not exist yet$"#
)]
async fn ask_enterprise(
    w: &mut Mesh,
    i: usize,
    copies: String,
    control: String,
    archive: String,
    extents: String,
) {
    let (p, mut v) = node_config(w, i);
    if !extents.is_empty() {
        v["streams"][&extents] = serde_json::json!({ "retention_ms": 60_000, "extents": true });
    }
    if let Ok(n) = copies.parse::<u8>() {
        v["target_copies"] = n.into();
    }
    if !control.is_empty() {
        v["control"] = true.into();
    }
    if !archive.is_empty() {
        // (a node alone's object store is the Community's; what a cluster adds is not)
        let at = |d: &str| format!("file://{}", w.root().join(d).display());
        v["object_store"] = match archive.contains("destination") {
            true => {
                serde_json::json!({ "url": at("store"), "destinations": { "eu": { "url": at("eu") } } })
            }
            false => serde_json::json!({ "url": at("store"), "takeover_ms": 30_000 }),
        };
    }
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    std::fs::remove_dir_all(w.root().join(format!("n{i}"))).unwrap();
}

#[then(regex = r"^node (\d+)'s data directory does not exist$")]
async fn no_data_dir(w: &mut Mesh, i: usize) {
    assert!(!w.root().join(format!("n{i}")).exists());
}

/// `icecore-node init --nodes N` (the cluster binary: the Core node) writes configs that ask for
/// no more copies than there are nodes.
#[then(
    regex = r"^the operator initialising (\d+) nodes writes configs that ask for (\d+) cop(?:y|ies)$"
)]
async fn init_copies(w: &mut Mesh, nodes: u32, copies: u64) {
    let dir = w.root().join(format!("init-{nodes}"));
    let out = Command::new(w.bin(0))
        .args(["init", "--nodes", &nodes.to_string(), "--dir"])
        .arg(&dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    for i in 0..nodes {
        let cfg: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join(format!("node-{i}.json"))).unwrap())
                .unwrap();
        assert_eq!(cfg["target_copies"], copies, "node {i}");
    }
}

#[then(regex = r"^the config init wrote for node (\d+) asks for (\d+) cop(?:y|ies)$")]
async fn config_copies(w: &mut Mesh, i: usize, copies: u64) {
    assert_eq!(node_config(w, i).1["target_copies"], copies);
}

/// SIGTERM to a process the scenario started, and its exit status within `secs`.
fn terminate(mut c: Child, secs: u64) -> std::process::ExitStatus {
    let pid = c.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        if let Some(status) = c.try_wait().unwrap() {
            return status;
        }
        if Instant::now() > deadline {
            let _ = c.kill();
            panic!("still running {secs} seconds after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[then(regex = r"^(node (\d+)|the gateway) sent SIGTERM exits with status 0 within (\d+) seconds$")]
async fn sigterm(w: &mut Mesh, _who: String, node: String, secs: u64) {
    let child = match node.parse::<usize>() {
        Ok(i) => w.procs.lock().unwrap()[i].take(),
        Err(_) => w.gateway.lock().unwrap().take(),
    };
    let status = terminate(child.expect("it is running"), secs);
    assert_eq!(status.code(), Some(0), "{status:?}");
}

/// The node is held in its recovery, reading its log's manifest: a pipe stands in the
/// manifest's place, and can be opened for writing only once the node waits to read it.
#[then(
    regex = r"^node (\d+) sent SIGTERM while it recovers its log exits with status 0 within (\d+) seconds$"
)]
async fn sigterm_in_recovery(w: &mut Mesh, i: usize, secs: u64) {
    use std::os::unix::fs::OpenOptionsExt;
    let manifest = w.root().join(format!("n{i}/log/MANIFEST"));
    let aside = manifest.with_extension("aside");
    std::fs::rename(&manifest, &aside).unwrap();
    assert!(
        Command::new("mkfifo")
            .arg(&manifest)
            .status()
            .unwrap()
            .success()
    );
    w.start(i);
    let deadline = Instant::now() + Duration::from_secs(30);
    let pipe = loop {
        let mut o = std::fs::OpenOptions::new();
        match o.write(true).custom_flags(libc::O_NONBLOCK).open(&manifest) {
            Ok(f) => break f,
            Err(e) => assert!(
                Instant::now() < deadline,
                "node {i} never read its manifest: {e}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let child = w.procs.lock().unwrap()[i].take().expect("it is running");
    let status = terminate(child, secs);
    drop(pipe);
    std::fs::rename(&aside, &manifest).unwrap();
    assert_eq!(status.code(), Some(0), "{status:?}");
}

/// The index write of the segment node `i` appends to now is held once a roll seals it: a pipe
/// stands at the name the index is first written to, and nothing reads it.
#[when(regex = r"^the index write of node (\d+)'s active segment is held$")]
async fn hold_index(w: &mut Mesh, i: usize) {
    let tmp = w.active_segment(i).with_extension("idx.tmp");
    assert!(Command::new("mkfifo").arg(&tmp).status().unwrap().success());
}

#[when(regex = r"^the writer appends (\d+) more batches within (\d+) seconds$")]
async fn append_more_within(w: &mut Mesh, n: u64, secs: u64) {
    let i = w.writers.len() - 1;
    let t = tokio::time::timeout(Duration::from_secs(secs), w.append(i, n));
    t.await
        .unwrap_or_else(|_| panic!("{n} appends not answered within {secs} s"));
}

#[then(regex = r"^node (\d+) has rolled past the segment whose index write is held$")]
async fn rolled_past_held(w: &mut Mesh, i: usize) {
    use std::os::unix::fs::FileTypeExt;
    let dir = w.root().join(format!("n{i}/log"));
    let held: Vec<PathBuf> = (std::fs::read_dir(&dir).unwrap())
        .map(|e| e.unwrap().path())
        .filter(|p| p.to_string_lossy().ends_with(".idx.tmp"))
        .collect();
    let [tmp] = &held[..] else {
        panic!("one held index write: {held:?}")
    };
    let meta = std::fs::metadata(tmp).unwrap();
    assert!(meta.file_type().is_fifo(), "the index was never written");
    let seg = tmp.with_extension("").with_extension("log");
    assert!(seg.exists() && !seg.with_extension("idx").exists());
    assert!(w.active_segment(i) > seg, "a roll sealed {seg:?}");
}

#[when(regex = r"^node (\d+) is started$")]
async fn start(w: &mut Mesh, i: usize) {
    w.start(i);
    w.wait_ready(i).await;
}

#[when(
    regex = r"^a torn, unacknowledged write is left after the last record of node (\d+)'s active segment$"
)]
async fn torn_write(w: &mut Mesh, i: usize) {
    let seg = w.active_segment(i);
    let (generation, recs) = records(&seg);
    let (off, len) = *recs.last().unwrap();
    let end = off + len.next_multiple_of(8) as u64;
    // a group that was being written when the node died: header and part of the body only
    let mut buf = vec![];
    let meta = record::Meta {
        key: b"torn".to_vec(),
        first_seq: 9_999,
        count: 1,
        tag: 0,
        time_ms: 0,
        accept_ms: 0,
    };
    record::encode(&mut buf, generation, end, u64::MAX / 2, &meta, &[7u8; 3000]);
    patch(&seg, end, &buf[..buf.len() / 2]);
}

#[when(regex = r"^an early record of node (\d+)'s active segment is damaged$")]
async fn damage(w: &mut Mesh, i: usize) {
    let seg = w.active_segment(i);
    let (_, recs) = records(&seg);
    let (off, _) = recs[10];
    patch(&seg, off + record::HEADER as u64 + 40, &[0x5A, 0xA5]);
}

/// Node `i`'s segment files, oldest first.
fn segments(w: &Mesh, i: usize) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(w.root().join(format!("n{i}/log")))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name().unwrap().to_string_lossy().starts_with("seg-")
                && p.extension().is_some_and(|x| x == "log")
        })
        .collect();
    v.sort();
    assert!(v.len() > 1, "node {i} has no sealed segment: {v:?}");
    v
}

#[when(regex = r"^the header of node (\d+)'s oldest sealed segment is damaged$")]
async fn damage_sealed_header(w: &mut Mesh, i: usize) {
    patch(&segments(w, i)[0], 0, &[0u8; 64]);
}

#[when(regex = r"^a record of node (\d+)'s oldest sealed segment is damaged$")]
async fn damage_sealed(w: &mut Mesh, i: usize) {
    let v = segments(w, i);
    let (_, recs) = records(&v[0]);
    let (off, _) = recs[10];
    // (in the payload: the record's index entry, in its own file, still names it)
    patch(&v[0], off + record::HEADER as u64 + 40, &[0x5A, 0xA5]);
}

#[then(regex = r"^a read from node (\d+) fails for (\d+) acknowledged batch(?:es)?, and no other$")]
async fn reads_failing(w: &mut Mesh, i: usize, n: usize) {
    let mut failed = vec![];
    for ws in &w.writers {
        for seq in 0..ws.acked {
            let body = Control::Fetch {
                ids: vec![BatchId {
                    log: LogId {
                        stream: ws.stream.clone(),
                        writer: ws.name.clone(),
                        epoch: ws.epoch,
                    },
                    first_seq: seq,
                }],
            };
            let body = Bytes::from(serde_json::to_vec(&body).unwrap());
            match w.client().call(i, Kind::Control, body).await {
                Ok(f) => assert!(f.kind == Kind::Batches && f.body.len() > 4, "seq {seq}"),
                Err(e) => failed.push((seq, e.to_string())),
            }
        }
    }
    assert_eq!(failed.len(), n, "node {i}: {failed:?}");
}

// Dedup (features/dedup.feature)

#[when(
    regex = r#"^writers "(\w+)" and "(\w+)" each append an event with dedup key "(\w+)" to stream "([\w/-]+)"$"#
)]
async fn keyed_twice(w: &mut Mesh, a: String, b: String, key: String, stream: String) {
    for writer in [a, b] {
        let log = LogId {
            stream: stream.clone(),
            writer: writer.clone(),
            epoch: 1,
        };
        let ev = [(0, key.as_bytes(), writer.as_bytes())];
        let batch = Batch::encode_keyed(&log, 0, &ev).unwrap();
        w.client().append(0, &batch, 1).await.unwrap();
    }
}

/// The stream's first, second or third node, as the cluster says where the stream is.
async fn its_node(w: &Mesh, stream: &str, k: &str) -> usize {
    let nodes = w.client().nodes_of(stream, 0).await.unwrap();
    nodes[["first", "second", "third"]
        .iter()
        .position(|&x| x == k)
        .unwrap()]
    .0
}

#[when(
    regex = r#"^the (first|second|third) node of stream "([\w/-]+)" is (stopped|started|frozen)$"#
)]
async fn its_node_is(w: &mut Mesh, k: String, stream: String, how: String) {
    let i = its_node(w, &stream, &k).await;
    match how.as_str() {
        "stopped" => stop(w, i).await,
        "started" => start(w, i).await,
        _ => freeze(w, i).await,
    }
}

/// An append sent to that node alone, as a producer's that failed over there is.
#[when(
    regex = r#"^writer "(\w+)" appends an event with dedup key "(\w+)" to stream "([\w/-]+)" through (?:its (first|second) node|node (\d+))$"#
)]
async fn keyed_through(
    w: &mut Mesh,
    writer: String,
    key: String,
    stream: String,
    k: String,
    n: String,
) {
    let start = Instant::now();
    let i = match n.parse() {
        Ok(i) => i,
        Err(_) => its_node(w, &stream, &k).await,
    };
    let found = start.elapsed();
    let log = LogId {
        stream,
        writer: writer.clone(),
        epoch: 1,
    };
    let batch = Batch::encode_keyed(&log, 0, &[(0, key.as_bytes(), writer.as_bytes())]).unwrap();
    let f = w
        .client()
        .call(i, Kind::Append, encode_append(1, &batch))
        .await;
    // (failed once on CI with "rpc timeout after 1.5s" three seconds after the first writer's
    // append, on a node doing nothing else: say how long each part took, and what the node did)
    let f = f.unwrap_or_else(|e| {
        let (took, log) = (start.elapsed(), w.node_log(i));
        panic!("{e:#}: node {i} found in {found:?}, the append took {took:?}\n{log}")
    });
    let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
    assert_eq!(ack.status, AckStatus::Ok, "{ack:?}");
}

/// What an SDK consumer from `cursor` delivers of the stream until it is caught up, in polls of
/// `max_bytes` (one poll if under 64), and its cursor then.
async fn consume(
    w: &Mesh,
    stream: &str,
    cursor: icecore_client::Cursor,
    max_bytes: u32,
) -> (usize, icecore_client::Cursor) {
    let mut r = sdk(w).consumer_at(stream, cursor);
    let mut n = 0;
    loop {
        let evs = r.poll(max_bytes).await.unwrap();
        n += evs.len();
        if evs.is_empty() || max_bytes < 64 {
            return (n, r.cursor().clone());
        }
    }
}

#[then(regex = r#"^two consumers of stream "([\w/-]+)" each deliver (\d+) events?$"#)]
async fn two_consumers_deliver(w: &mut Mesh, stream: String, n: usize) {
    for c in 0..2 {
        let (got, _) = consume(w, &stream, Default::default(), 1 << 20).await;
        assert_eq!(got, n, "consumer {c}");
    }
}

/// A consumer that delivered the first batch, and a new one from its cursor (another process
/// that resumed it mid-window, or `secs` later: one that lags): together they deliver `n`.
#[then(
    regex = r#"^a consumer of stream "([\w/-]+)" restarted (?:(\d+) seconds )?after its first event delivers (\d+) events? in all$"#
)]
async fn restarted_consumer_delivers(w: &mut Mesh, stream: String, secs: String, n: usize) {
    let (first, cursor) = consume(w, &stream, Default::default(), 1).await;
    if let Ok(s) = secs.parse() {
        tokio::time::sleep(Duration::from_secs(s)).await;
    }
    let (rest, _) = consume(w, &stream, cursor, 1 << 20).await;
    assert_eq!(first + rest, n, "{first} before the restart, {rest} after");
}

/// Every node frozen (SIGSTOP) while a consumer opens: the SDK asks each where the stream is
/// (its 1.5 s timeout each), and the nodes run again once it has asked them all, before its read
/// (rule `known`, crates/models/src/dedup_read.rs). It waits for a node to say the window,
/// rather than read without it.
#[then(
    regex = r#"^a consumer of stream "([\w/-]+)" opened while every node is frozen, the nodes running again once it asked each of them, delivers (\d+) events?$"#
)]
async fn consumer_opened_frozen(w: &mut Mesh, stream: String, n: usize) {
    (0..w.n).for_each(|i| signal(w, i, "STOP"));
    let mut r = sdk(w).consumer_at(&stream, Default::default());
    let w = &*w;
    let thaw = async {
        tokio::time::sleep(Duration::from_millis(1500 * w.n as u64 + 700)).await;
        (0..w.n).for_each(|i| signal(w, i, "CONT"));
    };
    let read = async {
        let (mut got, deadline) = (0, Instant::now() + Duration::from_secs(60));
        loop {
            assert!(Instant::now() < deadline, "{got} delivered, not caught up");
            match r.poll(1 << 20).await {
                Ok(evs) if evs.is_empty() => return got,
                Ok(evs) => got += evs.len(),
                Err(_) => {} // (the nodes frozen: asked again)
            }
        }
    };
    let ((), got) = futures::join!(thaw, read);
    assert_eq!(got, n);
}

/// Every node but `i` stopped: a consumer from the stream's start reads it alone (and an empty
/// poll, with the others down, cannot say it is caught up: that ends it).
#[then(
    regex = r#"^a consumer of stream "([\w/-]+)" reading node (\d+) alone delivers (\d+) events?, and skips (\d+)$"#
)]
async fn consumer_reads_one(w: &mut Mesh, stream: String, i: usize, n: usize, skipped: u64) {
    for j in (0..w.n).filter(|&j| j != i) {
        stop(w, j).await;
    }
    let mut r = sdk(w).consumer_at(&stream, Default::default());
    let mut got = 0;
    loop {
        match r.poll(1 << 20).await {
            Ok(evs) if !evs.is_empty() => got += evs.len(),
            Ok(_) => break,
            Err(e) if format!("{e:#}").contains("answered") => break,
            Err(e) => panic!("{e:#}"),
        }
    }
    assert_eq!((got, r.duplicates_skipped()), (n, skipped));
}

/// What node `i` holds of the stream, its events in all, once it holds them.
#[when(regex = r#"^stream "([\w/-]+)" comes to hold (\d+) events? on node (\d+)$"#)]
async fn comes_to_hold(w: &mut Mesh, stream: String, n: usize, i: usize) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let read = Control::Read {
            stream: stream.clone(),
            from_time_us: 0,
            limit: 1000,
        };
        if let Ok(ControlResp::Read { events, .. }) = w.client().control(i, &read).await
            && events.len() == n
        {
            return;
        }
        assert!(Instant::now() < deadline, "node {i} does not hold {n}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A consumer that delivered the stream's first event (from its first or second node: the third
/// is down), then reads on from the third alone, once it is back and repaired: together `n`.
/// (With two of three nodes down, an empty poll cannot say it is caught up: that answer ends it.)
#[then(
    regex = r#"^a consumer of stream "([\w/-]+)" that delivered its first event, then reads on from its third node alone once it is started and repaired, delivers (\d+) events? in all, and skips (\d+)$"#
)]
async fn consumer_moves_to_the_third(w: &mut Mesh, stream: String, n: usize, skipped: u64) {
    let [first, second, third] = [
        its_node(w, &stream, "first").await,
        its_node(w, &stream, "second").await,
        its_node(w, &stream, "third").await,
    ];
    let mut r = sdk(w).consumer_at(&stream, Default::default());
    let mut got = r.poll(1).await.unwrap().len();
    start(w, third).await;
    repair(w).await;
    stop(w, first).await;
    stop(w, second).await;
    loop {
        match r.poll(1 << 20).await {
            Ok(evs) if !evs.is_empty() => got += evs.len(),
            Ok(_) => break,
            Err(e) if format!("{e:#}").contains("answered") => break,
            Err(e) => panic!("{e:#}"),
        }
    }
    assert_eq!((got, r.duplicates_skipped()), (n, skipped));
}

#[when(
    regex = r#"^a producer sends events (\d+) to (\d+) of stream "([\w/-]+)", and its sync fails with the outcome unknown$"#
)]
async fn producer_unknown(w: &mut Mesh, from: u64, to: u64, stream: String) {
    // (an append that cannot reach its copies fails within seconds, not the default 30)
    let mut client = sdk(w);
    client.set_append_deadline(Duration::from_secs(3)).unwrap();
    let mut p = client.producer(&stream, "p");
    for e in from..=to {
        let ev = format!("event-{e}");
        p.send(e, ev.as_bytes(), ev.as_bytes());
    }
    let e = p.sync().await.unwrap_err();
    assert!(
        e.downcast_ref::<icecore_cluster::client::Refused>()
            .is_none(),
        "{e:#}"
    );
    w.retrying = Some(p);
}

#[when(regex = r"^the producer syncs$")]
async fn producer_syncs(w: &mut Mesh) {
    w.retrying.as_mut().unwrap().sync().await.unwrap();
}

#[then(regex = r#"^stream "([\w/-]+)" holds events (\d+) to (\d+) once each on node (\d+)$"#)]
async fn holds_each_once(w: &mut Mesh, stream: String, from: u64, to: u64, i: usize) {
    let read = Control::Read {
        stream,
        from_time_us: 0,
        limit: 1000,
    };
    let ControlResp::Read { events, .. } = w.client().control(i, &read).await.unwrap() else {
        panic!("not a read's answer");
    };
    let mut got: Vec<String> = (events.iter())
        .map(|e| String::from_utf8(e.payload.to_vec()).unwrap())
        .collect();
    got.sort();
    let mut want: Vec<String> = (from..=to).map(|e| format!("event-{e}")).collect();
    want.sort();
    assert_eq!(got, want);
}

/// What an A/B standby collector of a release before peer protocol 4 sent: a frame of kind 15,
/// `u16 stream_len | stream | n × u64 hash` (its events' dedup hashes alone), on the client's
/// connection. The node's answer, an error or not, is kept for the next step.
#[when(
    regex = r#"^an old standby collector sends node (\d+) the hashes of events (\d+) to (\d+) of stream "([\w/-]+)"$"#
)]
async fn hash_only_sent(w: &mut Mesh, i: usize, from: u64, to: u64, stream: String) {
    let mut body = (stream.len() as u16).to_le_bytes().to_vec();
    body.extend_from_slice(stream.as_bytes());
    for e in from..=to {
        body.extend_from_slice(&e.to_le_bytes());
    }
    let kind = Kind::from_u8(15).unwrap();
    let answer = w.client().call(i, kind, body.into()).await;
    w.refused = Some(
        answer
            .map(|f| format!("{f:?}"))
            .map_err(|e| format!("{e:#}")),
    );
}

#[then(regex = r"^the node refuses it as a hash-only append that was removed$")]
async fn hash_only_refused(w: &mut Mesh) {
    let e = w.refused.take().unwrap().unwrap_err();
    assert!(
        e.contains("hash-only append") && e.contains("removed"),
        "{e}"
    );
}

#[then(
    regex = r#"^the old standby collector's next append of stream "([\w/-]+)" is stored on node (\d+)$"#
)]
async fn hash_only_then_append(w: &mut Mesh, stream: String, i: usize) {
    let log = LogId {
        stream: stream.clone(),
        writer: "standby".into(),
        epoch: 1,
    };
    let batch = Batch::encode_keyed(&log, 0, &[(0, &b"k"[..], &b"event"[..])]).unwrap();
    assert!(
        w.client()
            .append(i, &batch, 1)
            .await
            .unwrap()
            .ack
            .is_success()
    );
    holds_events(w, stream, 1, i).await;
}

#[then(regex = r#"^stream "([\w/-]+)" holds (\d+) events? on node (\d+)$"#)]
async fn holds_events(w: &mut Mesh, stream: String, n: usize, i: usize) {
    let (from_time_us, limit) = (0, 1000);
    let read = Control::Read {
        stream,
        from_time_us,
        limit,
    };
    let ControlResp::Read { events, .. } = w.client().control(i, &read).await.unwrap() else {
        panic!("not a read's answer");
    };
    assert_eq!(events.len(), n, "{events:?}");
}

#[then(regex = r#"^stream "([\w/-]+)" holds (\d+) events? on its (first|second) node$"#)]
async fn holds_events_on_its(w: &mut Mesh, stream: String, n: usize, k: String) {
    let i = its_node(w, &stream, &k).await;
    holds_events(w, stream, n, i).await;
}

// Batch identity (features/formats.feature)

#[when(
    regex = r#"^a writer appends a batch to stream "([\w/-]+)" through node (\d+)(?: with (\d+) copies)?$"#
)]
async fn appends_a_batch(w: &mut Mesh, stream: String, i: usize, copies: String) {
    let log = LogId {
        stream,
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode_keyed(&log, 0, &[(1, b"", b"the batch's own bytes")]).unwrap();
    // (through that node alone: the client's hedge, sent on to the next node when the first is
    // slow, made that one the batch's acknowledging origin, and this one, its fan-out answered
    // Unknown, did not know the batch acknowledged)
    let copies = copies.parse().unwrap_or(1);
    let f = (one_node_client(w))
        .call(i, Kind::Append, encode_append(copies, &b))
        .await
        .unwrap();
    let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
    assert!(ack.is_success(), "{ack:?}");
    w.appended = Some(b);
}

/// A client for an append to one node, no other tried: it waits for the answer as long as
/// an append is retried (a node under load answered past the world's 1.5 s).
fn one_node_client(w: &Mesh) -> Arc<MeshClient> {
    let mc = MeshClient::new(w.addrs.clone(), w.token.clone()).unwrap();
    let mut mc = Arc::into_inner(mc).unwrap();
    mc.rpc_timeout = mc.append_deadline;
    Arc::new(mc)
}

/// Other bytes under the id of the batch appended (`appends_a_batch`).
fn other_bytes(w: &Mesh) -> Bytes {
    let b = Batch::parse(w.appended.clone().expect("a batch appended")).unwrap();
    Batch::encode_keyed(&b.id.log, 0, &[(1, b"", b"other bytes")]).unwrap()
}

#[when(
    regex = r"^other bytes under the batch's id are sent through node (\d+), which does not acknowledge them$"
)]
async fn other_bytes_sent(w: &mut Mesh, i: usize) {
    let f = (one_node_client(w))
        .call(i, Kind::Append, encode_append(2, &other_bytes(w)))
        .await
        .unwrap();
    let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
    assert!(!ack.is_success(), "{ack:?}");
}

/// What a reader of the node reads at the batch's id: a cursor there, and a read by time.
#[then(regex = r"^a reader of node (\d+) reads (the batch|nothing) at the batch's id$")]
async fn reads_at_the_id(w: &mut Mesh, i: usize, what: String) {
    let b = Batch::parse(w.appended.clone().expect("a batch appended")).unwrap();
    let read = Control::ReadCursor {
        stream: b.id.log.stream.clone(),
        cursor: vec![(b.id.log.writer.clone(), b.id.log.epoch, 0)],
        max_bytes: 1 << 20,
        times: false,
    };
    let body = Bytes::from(serde_json::to_vec(&read).unwrap());
    let f = w.client().call(i, Kind::Control, body).await.unwrap();
    let read = Control::Read {
        stream: b.id.log.stream.clone(),
        from_time_us: 0,
        limit: 100,
    };
    let Ok(ControlResp::Read { events, .. }) = w.client().control(i, &read).await else {
        panic!("node {i}'s read");
    };
    let events: Vec<_> = events
        .iter()
        .map(|e| String::from_utf8_lossy(&e.payload))
        .collect();
    match &what[..] {
        "the batch" => {
            assert_eq!(f.body.slice(4..), b.bytes, "node {i}'s cursor: {events:?}");
            assert_eq!(events, ["the batch's own bytes"], "node {i}");
        }
        _ => assert!(
            f.body.is_empty() && events.is_empty(),
            "node {i}: {events:?}"
        ),
    }
}

/// 4 bytes that make `data` and them checksum to `target` (CRC-32C, run backwards).
fn forge(data: &[u8], target: u32) -> [u8; 4] {
    let mut reg = !target;
    for _ in 0..32 {
        reg = match reg & 0x8000_0000 {
            0 => reg << 1,
            _ => ((reg ^ 0x82F6_3B78) << 1) | 1,
        };
    }
    (reg ^ !crc32c::crc32c(data)).to_le_bytes()
}

#[then(
    regex = r"^node (\d+) refuses other bytes under the batch's id with the same CRC as a conflict$"
)]
async fn same_crc_conflicts(w: &mut Mesh, i: usize) {
    let b = w.appended.clone().expect("a batch appended");
    let ours = Batch::parse(b.clone()).unwrap();
    // (other payload bytes, of the batch's length, their last 4 forged to its CRC)
    let other =
        Batch::encode_keyed(&ours.id.log, 0, &[(1, b"", b"other bytes, same crc!")]).unwrap();
    let mut v = other.to_vec();
    let n = v.len();
    let crc = u32::from_le_bytes(b[b.len() - 4..].try_into().unwrap());
    let x = forge(&v[..n - 8], crc);
    v[n - 8..n - 4].copy_from_slice(&x);
    v[n - 4..].copy_from_slice(&crc.to_le_bytes());
    let other = Batch::parse(Bytes::from(v)).unwrap();
    assert_eq!(
        (&other.id, &other.bytes[other.bytes.len() - 4..]),
        (&ours.id, &b[b.len() - 4..])
    );
    assert_ne!(other.bytes, b);
    let f = w
        .client()
        .call(i, Kind::Append, encode_append(1, &other.bytes))
        .await
        .unwrap();
    let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
    assert_eq!(ack.status, AckStatus::Conflict, "{ack:?}");
}

/// (a duplicate is acknowledged as the batch was: `Ok`; the stream's count says it is stored once)
#[then(regex = r"^node (\d+) acknowledges the batch again as a retry$")]
async fn again_a_retry(w: &mut Mesh, i: usize) {
    let b = w.appended.clone().expect("a batch appended");
    let f = w
        .client()
        .call(i, Kind::Append, encode_append(1, &b))
        .await
        .unwrap();
    let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
    assert!(
        ack.is_success() && ack.crc == ack_crc(batch_ident(&b)),
        "{ack:?}"
    );
}

#[then(regex = r"^node (\d+)'s last start rebuilt (a|no) dedup window$")]
async fn rebuilt_window(w: &mut Mesh, i: usize, a: String) {
    let log = plain(&w.node_log(i));
    let lines = last_start(&log);
    let phase = |l: &&&str| field(l, "phase") == Some("dedup window");
    assert_eq!(lines.iter().find(phase).is_some(), a == "a", "{log}");
}

#[then(regex = r"^node (\d+)'s log warns of the batch its dedup rebuild skipped$")]
async fn rebuild_unread_logged(w: &mut Mesh, i: usize) {
    let log = plain(&w.node_log(i));
    let warned = (log.lines()).find(|l| l.contains("WARN") && l.contains("dedup window: a batch"));
    let line = warned.unwrap_or_else(|| panic!("node {i} warned of no batch:\n{log}"));
    assert!(
        field(line, "first_seq").is_some() && field(line, "key").is_some(),
        "{line}"
    );
}

#[then(regex = r"^node (\d+)'s metrics count (\d+) records? its dedup rebuild could not read$")]
async fn rebuild_unread(w: &mut Mesh, i: usize, n: u64) {
    let got = metric(w, i, "icecore_dedup_rebuild_unread_total").await;
    assert_eq!(got, n, "node {i}");
}

#[then(
    regex = r"^a scrub of node (\d+) finds (\d+|no) damaged batch(?:es)?(?: and restores (\d+|none))?$"
)]
async fn scrub(w: &mut Mesh, i: usize, damaged: String, restored: String) {
    let count = |s: &str| s.parse::<u64>().unwrap_or(0);
    match w.client().control(i, &Control::Scrub).await {
        Ok(ControlResp::Scrub {
            checked,
            damaged: d,
            restored: r,
            errors,
        }) => {
            assert!(checked > 0, "node {i} scrubbed nothing");
            assert_eq!(
                (d, r),
                (count(&damaged), count(&restored)),
                "node {i}: {errors:?}"
            );
            // (what was not restored is said, batch by batch)
            assert_eq!(errors.len() as u64, d - r, "node {i}: {errors:?}");
        }
        other => panic!("node {i}: {other:?}"),
    }
}

#[then(regex = r"^a scrub of node (\d+) says it could not ask node (\d+) or node (\d+)$")]
async fn scrub_unasked(w: &mut Mesh, i: usize, a: usize, b: usize) {
    let Ok(ControlResp::Scrub { errors, .. }) = w.client().control(i, &Control::Scrub).await else {
        panic!("node {i}: no scrub");
    };
    assert!(!errors.is_empty(), "node {i}: nothing said");
    for e in &errors {
        // (a peer down is no peer that does not hold the bytes)
        assert!(!e.contains("no peer holds"), "node {i}: {e}");
        for j in [a, b] {
            assert!(
                e.contains(&format!("node {j}: ")),
                "node {i}, node {j}: {e}"
            );
        }
    }
}

#[when(regex = r"^retention has run on (?:node (\d+)|every node)$")]
async fn retention_ran(w: &mut Mesh, node: String) {
    // Retention has run when a whole pass, begun after this step was, cut and copied nothing
    // more: the node's `icecore_retention_*` counters held still while its pass count went up
    // by two. (A cap can take several passes to cut down to.)
    let passes = |m: &str| -> f64 {
        let l = series_of(m)
            .into_iter()
            .find_map(|l| l.strip_prefix("icecore_retention_seconds_count "));
        l.expect("a retention pass count").parse().unwrap()
    };
    let counters = |m: &str| -> Vec<String> {
        (series_of(m).into_iter())
            .filter(|l| {
                l.starts_with("icecore_retention_") && !l.starts_with("icecore_retention_seconds")
            })
            .map(String::from)
            .collect()
    };
    let nodes = node.parse().map_or(0..w.n, |i: usize| i..i + 1);
    for i in nodes.filter(|&i| w.is_up(i)) {
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut before = scrape(w, i).await;
        loop {
            let mut now = scrape(w, i).await;
            while passes(&now) < passes(&before) + 2.0 {
                assert!(Instant::now() < deadline, "node {i}: no retention pass");
                tokio::time::sleep(Duration::from_millis(50)).await;
                now = scrape(w, i).await;
            }
            if counters(&now) == counters(&before) {
                break;
            }
            let moved: Vec<_> = (counters(&now).into_iter())
                .filter(|l| !counters(&before).contains(l))
                .collect();
            assert!(
                Instant::now() < deadline,
                "node {i}: retention still cutting: {moved:?}"
            );
            before = now;
        }
    }
}

/// One repair pass of node `i`, whatever it reports of the peers that are down.
#[when(regex = r"^repair runs on node (\d+) with node \d+ down$")]
async fn repair_on(w: &mut Mesh, i: usize) {
    let ok = w.client().control(i, &Control::Repair).await;
    assert!(matches!(ok, Ok(ControlResp::Repair { .. })), "{ok:?}");
}

#[when(regex = r"^repair has run on every node$")]
async fn repair(w: &mut Mesh) {
    // A peer that was just restarted stays marked down for its backoff, and a repair meanwhile
    // reports it: repair has run once it completes without errors, which must happen within the
    // deadline.
    // A pass that refills a replaced node takes longer than one request: the node goes on
    // with it (repair runs every second); ask again until a pass completes cleanly.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    for i in 0..w.n {
        loop {
            match w.client().control(i, &Control::Repair).await {
                Ok(ControlResp::Repair { errors, .. }) if errors.is_empty() => break,
                Ok(ControlResp::Repair { errors, .. }) => {
                    assert!(std::time::Instant::now() < deadline, "node {i}: {errors:?}");
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(e) => assert!(std::time::Instant::now() < deadline, "node {i}: {e}"),
                Ok(r) => panic!("{r:?}"),
            }
        }
    }
}

#[then(
    regex = r#"^every acknowledged batch(?: of stream "([\w/-]+)")? is readable from node (\d+)$"#
)]
async fn all_readable(w: &mut Mesh, stream: String, i: usize) {
    for ws in (w.writers.iter()).filter(|ws| stream.is_empty() || ws.stream == stream) {
        let seqs: Vec<u64> = (0..ws.acked).collect();
        let got = w.fetch(i, ws, &seqs).await;
        assert_eq!(
            got.len() as u64,
            ws.acked,
            "{} of {} acknowledged batches on node {i}",
            got.len(),
            ws.acked
        );
        for b in got {
            let e = b.events().next().unwrap();
            assert_eq!(
                &e.payload[..],
                &payload(&ws.name, b.id.first_seq, ws.size)[..],
                "payload of {}",
                b.id.first_seq
            );
        }
    }
}

#[then(regex = r"^every acknowledged batch is held by (?:at least (\d+)|all (\d+)) nodes$")]
async fn held_by(w: &mut Mesh, at_least: String, all: String) {
    let k: usize = if at_least.is_empty() {
        all.parse().unwrap()
    } else {
        at_least.parse().unwrap()
    };
    for ws in &w.writers {
        let seqs: Vec<u64> = (0..ws.acked).collect();
        let mut count = vec![0usize; ws.acked as usize];
        for i in 0..w.n {
            for b in w.fetch(i, ws, &seqs).await {
                count[b.id.first_seq as usize] += 1;
            }
        }
        let short: Vec<usize> = count
            .iter()
            .enumerate()
            .filter(|(_, c)| **c < k)
            .map(|(s, _)| s)
            .take(5)
            .collect();
        assert!(
            short.is_empty(),
            "batches held by fewer than {k} nodes, e.g. seqs {short:?}"
        );
    }
}

#[then(regex = r"^node (\d+) reports at least (\d+) segments$")]
async fn segments_at_least(w: &mut Mesh, i: usize, n: u64) {
    let s = w.status(i).await.unwrap();
    assert!(s.segments >= n, "{} segments", s.segments);
}

#[then(regex = r"^node (\d+) keeps at most (\d+) segments$")]
async fn segments_at_most(w: &mut Mesh, i: usize, n: u64) {
    let s = w.status(i).await.unwrap();
    assert!(s.segments <= n, "{} segments", s.segments);
}

#[then(regex = r"^node (\d+) recovered by scanning at most (\d+) MiB$")]
async fn recovered_scanning(w: &mut Mesh, i: usize, mib: u64) {
    let s = w.status(i).await.unwrap();
    assert!(
        s.recovery_scanned_bytes > 0 && s.recovery_scanned_bytes <= mib << 20,
        "scanned {}",
        s.recovery_scanned_bytes
    );
}

#[then(regex = r"^the newest (\d+) batches are readable from node (\d+)$")]
async fn newest_readable(w: &mut Mesh, n: u64, i: usize) {
    let ws = w.writers.last().unwrap();
    let seqs: Vec<u64> = (ws.acked - n..ws.acked).collect();
    assert_eq!(w.fetch(i, ws, &seqs).await.len() as u64, n);
}

#[then(regex = r"^the oldest batch is gone from node (\d+)$")]
async fn oldest_gone(w: &mut Mesh, i: usize) {
    let ws = w.writers.last().unwrap();
    assert!(w.fetch(i, ws, &[0]).await.is_empty());
}

/// A reader's position is a sequence per writer log, and retention may pass it (a group that
/// committed and came back late): it reads on from the oldest batch kept, and is not held up.
#[then(
    regex = r"^a reader that stood at the writer's first batch reads its newest (\d+) batches from node (\d+)$"
)]
async fn reads_on_past_retention(w: &mut Mesh, n: u64, i: usize) {
    let ws = w.writers.last().unwrap();
    let (mut at, mut seqs) = (0, vec![]);
    loop {
        let req = Control::ReadCursor {
            stream: ws.stream.clone(),
            cursor: vec![(ws.name.clone(), ws.epoch, at)],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        // (says nothing more: the end, as in `tenant_read`)
        let f = match w.client().call(i, Kind::Control, body).await {
            Err(e) if format!("{e:#}").contains("says nothing") => break,
            f => f.unwrap(),
        };
        assert_eq!(f.kind, Kind::Batches);
        if f.body.is_empty() {
            break;
        }
        let mut b = &f.body[..];
        while b.len() >= 4 {
            let len = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let x = Batch::parse(f.body.slice_ref(&b[4..4 + len])).unwrap();
            b = &b[4 + len..];
            seqs.push(x.id.first_seq);
            at = x.end_seq();
        }
    }
    let first = seqs.first().copied().unwrap_or(ws.acked);
    assert!(first > 0 && first <= ws.acked - n, "from {first}");
    assert_eq!(seqs, (first..ws.acked).collect::<Vec<_>>());
}

#[then(regex = r"^node (\d+) holds exactly the writer's (\d+|acknowledged) batches$")]
async fn holds_exactly(w: &mut Mesh, i: usize, n: String) {
    let s = w.status(i).await.unwrap();
    let ws = w.writers.last().unwrap();
    let n = n.parse().unwrap_or(ws.acked);
    let f = s
        .logs
        .iter()
        .find(|f| f.log.writer == ws.name)
        .expect("writer's log");
    assert_eq!((f.contiguous, f.high), (n, n));
}

/// One byte of the payload of the first batch of the last writer of `stream`, changed in node
/// `i`'s log (a disk that reads back other bytes): the node's index still lists the batch.
#[when(
    regex = r#"^one byte of the first batch of stream "([\w/-]+)" is changed in node (\d+)'s log$"#
)]
async fn damage_first(w: &mut Mesh, stream: String, i: usize) {
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    let want = payload(&ws.name, 0, ws.size);
    let dir = w.root().join(format!("n{i}/log"));
    for e in std::fs::read_dir(&dir).unwrap() {
        let p = e.unwrap().path();
        let name = p.file_name().unwrap().to_string_lossy().to_string();
        if !(name.starts_with("seg-") && name.ends_with(".log")) {
            continue;
        }
        let b = std::fs::read(&p).unwrap();
        if let Some(at) = b.windows(want.len()).position(|x| x == &want[..]) {
            let at = (at + want.len() / 2) as u64;
            patch(&p, at, &[b[at as usize] ^ 0x5a]);
            return;
        }
    }
    panic!("no segment of node {i} holds the first batch of {stream}");
}

/// A cursor read from the start on node `i` alone: the stream's two batches, or an error and
/// nothing. A page that holds the second alone is a reader moved past the first for good.
#[then(
    regex = r#"^a cursor read of stream "([\w/-]+)" from node (\d+) gets both of its batches or an error$"#
)]
async fn both_or_error(w: &mut Mesh, stream: String, i: usize) {
    let req = Control::ReadCursor {
        stream: stream.clone(),
        cursor: vec![],
        max_bytes: 1 << 20,
        times: false,
    };
    let body = Bytes::from(serde_json::to_vec(&req).unwrap());
    let Ok(f) = w.client().call(i, Kind::Control, body).await else {
        return;
    };
    assert_eq!(f.kind, Kind::Batches);
    let mut b = &f.body[..];
    let mut seqs = vec![];
    while b.len() >= 4 {
        let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
        seqs.push(
            Batch::parse(f.body.slice_ref(&b[4..4 + n]))
                .unwrap()
                .id
                .first_seq,
        );
        b = &b[4 + n..];
    }
    assert_eq!(
        seqs,
        [0, 1],
        "node {i} served a page past what it could not read"
    );
}

/// An SDK reader given node `i` first: both events of the stream, from a node whose copy reads.
#[then(
    regex = r#"^an SDK reader of stream "([\w/-]+)" that asks node (\d+) first reads both of its events$"#
)]
async fn sdk_reads_both(w: &mut Mesh, stream: String, i: usize) {
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    let mut nodes: Vec<String> = w.addrs.iter().map(|a| a.to_string()).collect();
    nodes.rotate_left(i);
    let client = icecore_client::Client::connect(&nodes, &w.token).unwrap();
    let mut c = client.consumer_at(&stream, Default::default());
    let mut got = vec![];
    for _ in 0..8 {
        let evs = c.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs.into_iter().map(|e| e.payload.to_vec()));
    }
    let want: Vec<Vec<u8>> = (0..2).map(|seq| payload(&ws.name, seq, ws.size)).collect();
    assert!(got == want, "{} events, or other bytes", got.len());
}

/// An SDK reader given node `i` first, while too few of the stream's nodes answer to hold a
/// copy of every acknowledged batch: told so, not that it read everything (an empty poll).
#[then(
    regex = r#"^an SDK reader of stream "([\w/-]+)" that asks node (\d+) first is told too few of the stream's nodes answered$"#
)]
async fn sdk_too_few_answered(w: &mut Mesh, stream: String, i: usize) {
    let mut nodes: Vec<String> = w.addrs.iter().map(|a| a.to_string()).collect();
    nodes.rotate_left(i);
    let client = icecore_client::Client::connect(&nodes, &w.token).unwrap();
    let mut c = client.consumer_at(&stream, Default::default());
    match c.poll(1 << 20).await {
        Err(e) => assert!(format!("{e:#}").contains("answered"), "{e:#}"),
        Ok(evs) => panic!("caught up with {} events read", evs.len()),
    }
}

/// A second icecore-node on node `i`'s data directory: node `i`'s config with ports of its own.
/// It exits, not successfully and within `secs`, with `msg` in its log (and node `i` is not
/// touched: the steps after say so).
#[then(
    regex = r#"^a second node started on node (\d+)'s data directory exits within (\d+) seconds, saying "([^"]+)"$"#
)]
async fn second_on_one_directory(w: &mut Mesh, i: usize, secs: u64, msg: String) {
    let p = w.root().join(format!("node-{i}.json"));
    let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    // (each port held until the test is over: the second node may bind it before it exits)
    let mut held = vec![];
    for k in ["listen_tcp", "listen_metrics", "listen_http"] {
        if v.get(k).is_some_and(|x| !x.is_null()) {
            let (socket, at) = icecore_node::test_util::reserve();
            held.push(socket);
            v[k] = at.to_string().into();
        }
    }
    let (config, out) = (w.root().join("second.json"), w.root().join("second.log"));
    std::fs::write(&config, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    let log = std::fs::File::create(&out).unwrap();
    let mut child = Command::new(w.bin(i))
        .args(["serve", "--config"])
        .arg(&config)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(secs);
    let st = loop {
        if let Some(st) = child.try_wait().unwrap() {
            break st;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("the second node still runs after {secs} s");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let said = std::fs::read_to_string(&out).unwrap_or_default();
    assert!(!st.success(), "the second node exited successfully: {said}");
    assert!(said.contains(&msg), "its log does not say {msg:?}: {said}");
}

/// Node `i`'s MANIFEST (both slots) or first segment's header rewritten to say format
/// `version`, its checksum made good again: what a release of that format would have written
/// (crates/storage/src/log.rs: magic u32, version u32, ..., CRC-32C).
#[when(
    regex = r"^node (\d+)'s (MANIFEST|first segment) is rewritten as format (\d+), under a valid checksum$"
)]
async fn rewrite_format(w: &mut Mesh, i: usize, file: String, version: u32) {
    let dir = w.root().join(format!("n{i}/log"));
    let (path, at) = match file.as_str() {
        "MANIFEST" => (dir.join("MANIFEST"), vec![0, 64 << 10]),
        _ => (dir.join(format!("seg-{:016}.log", 1)), vec![0]),
    };
    let mut b = std::fs::read(&path).unwrap();
    for o in at {
        b[o + 4..o + 8].copy_from_slice(&version.to_le_bytes());
        let crc = match file.as_str() {
            // (a slot's checksum: its first 20 bytes, then its body)
            "MANIFEST" => {
                let n = u32::from_le_bytes(b[o + 16..o + 20].try_into().unwrap()) as usize;
                crc32c::crc32c_append(crc32c::crc32c(&b[o..o + 20]), &b[o + 24..o + 24 + n])
            }
            _ => crc32c::crc32c(&b[..32]),
        };
        let at = if file == "MANIFEST" { o + 20 } else { 32 };
        b[at..at + 4].copy_from_slice(&crc.to_le_bytes());
    }
    std::fs::write(&path, b).unwrap();
}

/// Node `i`'s MANIFEST with its first two segments listed the other way round in both slots,
/// each slot's checksum made good again: damage its checksum misses (crates/storage/src/log.rs:
/// a slot's 24-byte header, then 28 bytes and 49 a segment).
#[when(
    regex = r"^node (\d+)'s MANIFEST lists its first two segments the other way round, under a valid checksum$"
)]
async fn swap_manifest_segments(w: &mut Mesh, i: usize) {
    let path = w.root().join(format!("n{i}/log/MANIFEST"));
    let mut b = std::fs::read(&path).unwrap();
    for o in [0, 64 << 10] {
        let n = u32::from_le_bytes(b[o + 16..o + 20].try_into().unwrap()) as usize;
        let segs = u32::from_le_bytes(b[o + 48..o + 52].try_into().unwrap());
        assert!(segs >= 2, "slot at {o}: {segs} segments");
        let first = o + 52;
        let one = b[first..first + 49].to_vec();
        b.copy_within(first + 49..first + 98, first);
        b[first + 49..first + 98].copy_from_slice(&one);
        let crc = crc32c::crc32c_append(crc32c::crc32c(&b[o..o + 20]), &b[o + 24..o + 24 + n]);
        b[o + 20..o + 24].copy_from_slice(&crc.to_le_bytes());
    }
    std::fs::write(&path, b).unwrap();
}

/// Every file under `dir` with its bytes.
fn files_of(dir: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut out = std::collections::BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(&d).unwrap().flatten() {
            match e.file_type().unwrap().is_dir() {
                true => todo.push(e.path()),
                false => {
                    out.insert(e.path(), std::fs::read(e.path()).unwrap());
                }
            }
        }
    }
    out
}

#[then(
    regex = r#"^node (\d+) refuses to start, saying "([^"]+)", and writes nothing in its data directory$"#
)]
async fn refuses_unchanged(w: &mut Mesh, i: usize, msg: String) {
    let dir = w.root().join(format!("n{i}"));
    let before = files_of(&dir);
    refuses(w, i, msg).await;
    let after = files_of(&dir);
    let changed: Vec<&PathBuf> = (before.keys().chain(after.keys()))
        .filter(|p| before.get(*p) != after.get(*p))
        .collect();
    assert!(changed.is_empty(), "node {i} wrote {changed:?}");
}

/// A batch of the format after this one's (`PCB3`), its checksum good: refused, and no log of
/// its writer on the node.
#[then(
    regex = r"^a batch of a newer format under a valid checksum is refused by node (\d+), which stores nothing of it$"
)]
async fn newer_batch_refused(w: &mut Mesh, i: usize) {
    let log = LogId {
        stream: "s".into(),
        writer: "newer".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(0, &[7u8; 100][..])]).unwrap();
    let mut b = b.to_vec();
    b[..4].copy_from_slice(b"PCB4");
    let n = b.len() - 4;
    let crc = crc32c::crc32c(&b[..n]);
    b[n..].copy_from_slice(&crc.to_le_bytes());
    let r = w.client().append(i, &Bytes::from(b), 1).await;
    let refused =
        (r.as_ref().err()).and_then(|e| e.downcast_ref::<icecore_cluster::client::Refused>());
    assert!(
        refused.is_some_and(|x| x.0.status == AckStatus::Rejected),
        "node {i} took a batch of a newer format, or not as a rejection: {r:?}"
    );
    let s = w.status(i).await.unwrap();
    assert!(
        s.logs.iter().all(|f| f.log.writer != "newer"),
        "node {i} holds a log of it"
    );
}

/// A node on a full disk does not stay up, whichever write failed first. Fenced at its log's
/// roll, it refuses to start: its recovery seals that segment, which needs room. Fenced at a
/// commit of its streams database (a failed write of it is fatal), it has no roll to
/// seal and may start, writing only into space its files already have (as on ext4); then its
/// first write that needs room fences it again, and it exits 70. Appends it takes meanwhile,
/// into a segment's preallocated space, are durable: a stream of its own (`full-probe`, which
/// no history names) writes until it rolls.
#[then(
    regex = r"^node (\d+) does not stay up while its disk is full: it refuses to start, or exits with status 70 at its first write that needs room$"
)]
async fn full_node_does_not_stay_up(w: &mut Mesh, i: usize) {
    w.start(i);
    let (mc, deadline) = (w.client(), Instant::now() + Duration::from_secs(60));
    let log = LogId {
        stream: "full-probe".into(),
        writer: "probe".into(),
        epoch: 1,
    };
    let mut seq = 0;
    loop {
        let st = w.procs.lock().unwrap()[i]
            .as_mut()
            .unwrap()
            .try_wait()
            .unwrap();
        if let Some(st) = st {
            let said = w.node_log(i).to_lowercase();
            let refused = said.contains("no space left on device");
            assert!(
                !st.success() && (st.code() == Some(70) || refused),
                "node {i} exited with {st:?}, saying neither a fault nor no space: {said}"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {i} stays up on a full disk: {}",
            w.node_log(i)
        );
        // (100 KB a batch: a 1 MiB segment rolls within a dozen)
        let b = Batch::encode(&log, seq, &[(seq, &vec![7u8; 100_000][..])]).unwrap();
        let _ = mc.call(i, Kind::Append, encode_append(1, &b)).await;
        seq += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(regex = r#"^node (\d+) refuses to start, saying "([^"]+)"$"#)]
async fn refuses(w: &mut Mesh, i: usize, msg: String) {
    w.start(i);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let st = w.procs.lock().unwrap()[i]
            .as_mut()
            .unwrap()
            .try_wait()
            .unwrap();
        if let Some(st) = st {
            assert!(!st.success(), "node exited successfully");
            break;
        }
        // (with what the node said: why it exited before, and what its start found)
        assert!(
            Instant::now() < deadline,
            "node {i} started despite the damage: {}",
            w.node_log(i)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let log = w.node_log(i).to_lowercase();
    assert!(
        log.contains(&msg.to_lowercase()),
        "log does not mention {msg:?}: {log}"
    );
}

#[then(
    regex = r"^the log of node (\d+) (?:warns that its streams may retain (\d+)% of its cap|has no warning of what its streams retain)$"
)]
async fn retain_share_warned(w: &mut Mesh, i: usize, share: String) {
    let log = w.node_log(i);
    let warned = log.lines().find(|l| l.contains("streams may retain"));
    match share.parse::<u64>() {
        Ok(pct) => assert!(
            warned.is_some_and(|l| l.contains(&format!("{pct}% of the node's cap"))),
            "{log}"
        ),
        Err(_) => assert_eq!(warned, None),
    }
}

#[then(
    regex = r#"^the log of node (\d+) says once that it cut stream "([\w/*-]+)" short of its retention$"#
)]
async fn forced_cut_said(w: &mut Mesh, i: usize, stream: String) {
    let log = w.node_log(i);
    let said = format!("cut stream {stream} short of its retention");
    let n = log.lines().filter(|l| l.contains(&said)).count();
    assert_eq!(n, 1, "{log}");
}

#[when(regex = r"^the subscribers that waited read$")]
async fn subscribers_read(w: &mut Mesh) {
    w.subs_wait.store(false, Ordering::Release);
}

#[then(regex = r"^every subscriber received every acknowledged batch in writer order$")]
async fn subscribers_complete(w: &mut Mesh) {
    let deadline = Instant::now() + Duration::from_secs(30);
    for (log, _) in &w.subs {
        loop {
            let done = {
                let l = log.lock().unwrap();
                w.writers
                    .iter()
                    .all(|ws| l.iter().filter(|x| x.0 == ws.name).count() as u64 == ws.acked)
            };
            if done {
                break;
            }
            assert!(Instant::now() < deadline, "a subscriber is missing batches");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let l = log.lock().unwrap();
        for ws in &w.writers {
            let seqs: Vec<u64> = l.iter().filter(|x| x.0 == ws.name).map(|x| x.1).collect();
            assert_eq!(
                seqs,
                (0..ws.acked).collect::<Vec<_>>(),
                "{}: out of order or duplicated",
                ws.name
            );
        }
    }
}

#[tokio::main]
async fn main() {
    // a base of its own for each run on one machine (CI's shards: `ICECORE_ACCEPTANCE_PORT_BASE`)
    if let Ok(base) = std::env::var("ICECORE_ACCEPTANCE_PORT_BASE") {
        NEXT_PORT.store(base.parse().expect("a port"), Ordering::Relaxed);
    }
    Mesh::cucumber()
        .max_concurrent_scenarios(1)
        .fail_on_skipped()
        .run_and_exit("tests/acceptance/features")
        .await;
}

// ---------------------------------------------------------------------------
// Scoped tokens (features/tokens.feature)

fn tenant_batch(stream: &str, seq: u64, size: usize) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: "tenant-writer".into(),
        epoch: 1,
    };
    Batch::encode(
        &log,
        seq,
        &[(seq, &payload("tenant-writer", seq, size)[..])],
    )
    .unwrap()
}

/// A call that timed out: the node said nothing, and a client asks again.
fn timed_out(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains("rpc timeout")
}

/// A node that has not yet confirmed its copy of the control plane's state.
fn waits(e: &anyhow::Error) -> bool {
    e.to_string().contains("waits")
}

/// The first sequences of the stream's batches a cursor from its start reads from node `i`,
/// or the node's refusal.
async fn tenant_read(mc: &MeshClient, i: usize, stream: &str) -> anyhow::Result<Vec<u64>> {
    let (mut cursor, mut seqs): (WireCursor, Vec<u64>) = (vec![], vec![]);
    loop {
        let req = Control::ReadCursor {
            stream: stream.into(),
            cursor: cursor.clone(),
            max_bytes: 1 << 20,
            times: false,
        };
        // (a node that passes the read on, or is new to the stream, says nothing more for
        // itself: the end of what it serves, Placement rules `own_end`, `gained_unheard`)
        let f = match mc
            .call(i, Kind::Control, Bytes::from(serde_json::to_vec(&req)?))
            .await
        {
            Err(e) if format!("{e:#}").contains("says nothing") => return Ok(seqs),
            f => f?,
        };
        anyhow::ensure!(f.kind == Kind::Batches, "unexpected {:?}", f.kind);
        if f.body.is_empty() {
            return Ok(seqs);
        }
        let mut b = &f.body[..];
        while b.len() >= 4 {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let x = Batch::parse(f.body.slice_ref(&b[4..4 + n]))?;
            b = &b[4 + n..];
            seqs.push(x.id.first_seq);
            cursor = vec![(x.id.log.writer.clone(), x.id.log.epoch, x.end_seq())];
        }
    }
}

#[when(
    regex = r#"^the tenant "(\w+)" appends (\d+) batches of (\d+) bytes to stream "([\w/-]+)" with (\d+) copies$"#
)]
async fn tenant_appends(
    w: &mut Mesh,
    tenant: String,
    n: u64,
    size: usize,
    stream: String,
    copies: u8,
) {
    let mc = w.tenants[&tenant].clone();
    for seq in 0..n {
        let r = mc
            .append(
                seq as usize % w.n,
                &tenant_batch(&stream, seq, size),
                copies,
            )
            .await;
        r.unwrap_or_else(|e| panic!("append {seq}: {e}"));
    }
}

#[then(regex = r#"^the tenant "(\w+)" reads (\d+) batches of stream "([\w/-]+)" from every node$"#)]
async fn tenant_reads(w: &mut Mesh, tenant: String, n: u64, stream: String) {
    let mc = w.tenants[&tenant].clone();
    for i in 0..w.n {
        // (a node just restarted takes what it missed from its peers first)
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let got = tenant_read(&mc, i, &stream).await;
            if got.as_ref().is_ok_and(|s| *s == (0..n).collect::<Vec<_>>()) {
                break;
            }
            assert!(Instant::now() < deadline, "node {i}: {got:?}");
            let _ = w.client().control(i, &Control::Repair).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

#[then(
    regex = r#"^the tenant "(\w+)" is refused an append to stream "([\w/-]+)" and nothing is stored$"#
)]
async fn tenant_refused_append(w: &mut Mesh, tenant: String, stream: String) {
    let mc = w.tenants[&tenant].clone();
    for i in 0..w.n {
        let e = mc.append(i, &tenant_batch(&stream, 0, 100), 1).await;
        let e = e.expect_err("refused").to_string();
        assert!(e.contains("refused"), "node {i}: {e}");
        // (the cluster's own token reads every stream)
        let held = tenant_read(&w.client(), i, &stream).await.unwrap();
        assert!(held.is_empty(), "node {i} stored {held:?}");
    }
}

#[then(regex = r#"^the tenant "(\w+)" is refused a read and a live feed of stream "([\w/-]+)"$"#)]
async fn tenant_refused_stream(w: &mut Mesh, tenant: String, stream: String) {
    let mc = w.tenants[&tenant].clone();
    for i in 0..w.n {
        let e = tenant_read(&mc, i, &stream).await.expect_err("refused");
        assert!(e.to_string().contains("forbidden"), "node {i}: {e}");
        assert!(mc.tail(i, &stream, vec![]).await.is_err(), "node {i}");
    }
}

fn names(list: &str) -> Vec<String> {
    list.split(", ").map(str::to_string).collect()
}

#[then(
    regex = r#"^the tenant "(\w+)" lists streams "([\w/, -]+)" under "([\w/]+)" through every node( that is up)?$"#
)]
async fn tenant_lists(w: &mut Mesh, tenant: String, list: String, prefix: String, _up: String) {
    let mc = w.tenants[&tenant].clone();
    for i in (0..w.n).filter(|i| w.killed != Some(*i)) {
        // two names a page, so that the list is more than one answer
        let (mut got, mut after) = (vec![], String::new());
        loop {
            let q = Control::Streams {
                prefix: prefix.clone(),
                after: after.clone(),
                limit: 2,
                local: false,
            };
            let ControlResp::Streams { names, more } = mc.control(i, &q).await.unwrap() else {
                panic!("node {i}: not a list")
            };
            after = names.last().cloned().unwrap_or(after);
            got.extend(names);
            if !more {
                break;
            }
        }
        assert_eq!(got, names(&list), "node {i}");
    }
}

#[then(
    regex = r#"^a list of the streams under "([\w/]+)" through node (\d+) names "([\w/-]+)" or is refused$"#
)]
async fn list_whole_or_refused(w: &mut Mesh, prefix: String, node: usize, stream: String) {
    let q = Control::Streams {
        prefix,
        after: String::new(),
        limit: 10,
        local: false,
    };
    match w.client().control(node, &q).await {
        Ok(ControlResp::Streams { names, .. }) => {
            assert_eq!(names, [stream], "a list without the stream")
        }
        Ok(r) => panic!("not a list: {r:?}"),
        Err(e) => assert!(e.to_string().contains("did not answer"), "{e:#}"),
    }
}

#[then(
    regex = r#"^the tenant "(\w+)" commits a position in stream "([\w/-]+)" at its writer's batch (\d+), and is refused one that names a writer the stream does not have$"#
)]
async fn tenant_commits(w: &mut Mesh, tenant: String, stream: String, seq: u64) {
    let mc = w.tenants[&tenant].clone();
    let commit = |writer: &str| Control::Commit {
        group: "g".into(),
        stream: stream.clone(),
        cursor: vec![(writer.into(), 1, seq)],
        generation: 0,
    };
    mc.control(0, &commit("tenant-writer")).await.unwrap();
    let e = mc.control(0, &commit("nobody")).await.unwrap_err();
    assert!(format!("{e:#}").contains("names only writer logs"), "{e:#}");
}

#[then(regex = r#"^the tenant "(\w+)" is refused a list of the streams under "([\w/]*)"$"#)]
async fn tenant_refused_list(w: &mut Mesh, tenant: String, prefix: String) {
    for i in 0..w.n {
        let e = w.tenants[&tenant].streams(&prefix, i).await;
        let e = format!("{:#}", e.expect_err("refused"));
        assert!(e.contains("forbidden"), "node {i}: {e}");
    }
}

#[then(
    regex = r#"^the operator's command says every node stores (?:(\d+) streams of at least (\d+) bytes|no stream) under "([\w/]+)"$"#
)]
async fn operator_reads_stored(w: &mut Mesh, streams: String, bytes: String, prefix: String) {
    let [streams, bytes]: [u64; 2] = [streams, bytes].map(|n| n.parse().unwrap_or(0));
    // (a copy that the append did not wait for, or a delete, reaches a node a moment later)
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let out = Command::new(node_bin())
            .args(["stored", "--prefix", &prefix, "--cluster"])
            .arg(w.root().join("cluster.json"))
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stdout).to_string();
        // a line a node: `node 0: 2 streams, 6168 bytes`
        let lines: Vec<Vec<u64>> = (said.lines())
            .map(|l| {
                l.split(|c: char| !c.is_ascii_digit())
                    .filter_map(|n| n.parse().ok())
                    .collect()
            })
            .collect();
        let same = lines.windows(2).all(|p| p[0][1..] == p[1][1..]);
        let all = lines.len() == w.n && lines.iter().all(|l| l.len() == 3);
        if out.status.success() && all && same && lines[0][1] == streams && lines[0][2] >= bytes {
            // no more than the batches and what a batch adds to its payload
            assert!(lines[0][2] <= bytes + bytes / 4, "{said}");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{said}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The operator's command against the cluster: whether it succeeded, and what it printed.
/// (A cluster that has just started, or lost a node, has no leader for a moment: asked again.)
async fn operator(w: &Mesh, args: &[&str]) -> (bool, String) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let out = Command::new(node_bin())
            .args(args)
            .arg("--cluster")
            .arg(w.root().join("cluster.json"))
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr).to_string();
        if out.status.success() || err.contains("refused: ") || Instant::now() > deadline {
            let said = String::from_utf8_lossy(&out.stdout).trim().to_string();
            return (out.status.success(), format!("{said}{err}"));
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[when(regex = r#"^the operator creates tenant "(\w+)" and issues it key "(\w+)"$"#)]
async fn create_tenant(w: &mut Mesh, tenant: String, key: String) {
    let (ok, said) = operator(w, &["tenant", "--id", &tenant]).await;
    assert!(ok, "{said}");
    issue_key(w, tenant, key).await;
}

#[when(regex = r#"^the operator issues tenant "(\w+)" key "(\w+)"$"#)]
async fn issue_key(w: &mut Mesh, tenant: String, key: String) {
    let (ok, said) = operator(w, &["key", "--tenant", &tenant, "--key", &key]).await;
    assert!(
        ok && said.starts_with(&format!("pk_{tenant}_{key}_")),
        "{said}"
    );
    w.keys.insert(key, said);
}

#[then(regex = r#"^the operator creates tenant "(\w+)" again and is told it exists$"#)]
async fn tenant_again(w: &mut Mesh, tenant: String) {
    let (ok, said) = operator(w, &["tenant", "--id", &tenant]).await;
    assert!(ok && said.contains("the tenant exists"), "{said}");
}

#[then(regex = r#"^the operator creating tenant "(\w+)" is told that the outcome is not known$"#)]
async fn outcome_unknown(w: &mut Mesh, tenant: String) {
    let out = Command::new(node_bin())
        .args(["tenant", "--id", &tenant, "--cluster"])
        .arg(w.root().join("cluster.json"))
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && err.contains("the outcome is not known"),
        "{err}"
    );
}

#[then(regex = r#"^the operator creating tenant "(\w+)" is told it needs the Enterprise edition$"#)]
async fn tenant_needs_enterprise(w: &mut Mesh, tenant: String) {
    let (ok, said) = operator(w, &["tenant", "--id", &tenant]).await;
    assert!(
        !ok && said.contains("refused: ") && said.contains("needs the Enterprise edition"),
        "{said}"
    );
}

#[then(
    regex = r#"^the operator initialising (\d+) nodes is told this binary runs one node, and nothing is written$"#
)]
async fn init_needs_a_cluster(w: &mut Mesh, n: u32) {
    let dir = w.root().join("init-more");
    let out = Command::new(w.bin(0))
        .args(["init", "--nodes", &n.to_string(), "--dir"])
        .arg(&dir)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && said.contains(
                "--nodes 3: this binary runs one node; for a cluster run icecore-node (Core)"
            ),
        "{said}"
    );
    assert!(!dir.exists(), "init wrote {}", dir.display());
}

/// The Community binary: the node's, run against it (acceptance-community), or the one built
/// beside it, with the workspace's `enterprise` feature (scripts/acceptance-bins.sh): the
/// binary picks the edition, whatever its build.
fn community_bin() -> PathBuf {
    let node = PathBuf::from(node_bin());
    if (node.file_name()).is_some_and(|n| n.to_string_lossy().contains("community")) {
        return node;
    }
    let bin = node.with_file_name("icecore-node-community");
    assert!(
        bin.exists(),
        "{} is not built: cargo build -p icecore-node --features enterprise --bin icecore-node-community",
        bin.display()
    );
    bin
}

/// The Community binary's node of `dir`'s `node-0.json` started, a status request answered
/// through `cluster.json` within 30 s, and the node stopped.
fn community_serves(dir: &std::path::Path) {
    let bin = community_bin();
    let mut node = Command::new(&bin)
        .arg("serve")
        .arg("--config")
        .arg(dir.join("node-0.json"))
        .stdout(std::process::Stdio::null())
        .stderr(std::fs::File::create(dir.join("serve.log")).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let answered = loop {
        let out = Command::new(&bin)
            .arg("status")
            .arg("--cluster")
            .arg(dir.join("cluster.json"))
            .output()
            .unwrap();
        if out.status.success() {
            break true;
        }
        if Instant::now() > deadline || node.try_wait().unwrap().is_some() {
            break false;
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    let _ = node.kill();
    let _ = node.wait();
    let log = std::fs::read_to_string(dir.join("serve.log")).unwrap_or_default();
    assert!(answered, "no status answer from {}: {log}", bin.display());
}

/// `init` of the Community binary into a new directory, on a free port.
fn community_init(dir: &std::path::Path) {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let out = Command::new(community_bin())
        .args([
            "init",
            "--segment-mb",
            "1",
            "--base-port",
            &port.to_string(),
            "--dir",
        ])
        .arg(dir)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}");
}

#[then(
    regex = r"^the Community binary's init writes a config of 1 copy, and the node it configures answers a status request$"
)]
async fn community_init_serves(w: &mut Mesh) {
    let dir = w.root().join("community-init");
    community_init(&dir);
    let cfg: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("node-0.json")).unwrap()).unwrap();
    assert_eq!(cfg["target_copies"], 1, "{cfg}");
    tokio::task::spawn_blocking(move || community_serves(&dir))
        .await
        .unwrap();
}

#[then(
    regex = r"^the Community binary serves a config that does not say how many copies, and answers a status request$"
)]
async fn community_serves_unsaid(w: &mut Mesh) {
    let dir = w.root().join("community-unsaid");
    community_init(&dir);
    let p = dir.join("node-0.json");
    let mut cfg: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    cfg.as_object_mut().unwrap().remove("target_copies");
    std::fs::write(&p, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    tokio::task::spawn_blocking(move || community_serves(&dir))
        .await
        .unwrap();
}

#[then(
    regex = r"^the files init writes are the operator's alone under a umask of 022, and again when it runs over them$"
)]
async fn init_files_private(w: &mut Mesh) {
    use std::os::unix::fs::PermissionsExt;
    let dir = w.root().join("init-private");
    let init = || {
        // (as an operator's shell runs it: a umask that leaves files readable by all)
        let out = Command::new("sh")
            .arg("-c")
            .arg(r#"umask 022 && exec "$0" init --nodes 1 --dir "$1""#)
            .arg(w.bin(0))
            .arg(&dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    let files = ["node-0.json", "cluster.json"];
    init();
    assert_eq!(mode(&dir), 0o700, "the directory");
    for f in files {
        assert_eq!(mode(&dir.join(f)), 0o600, "{f}");
    }
    // a rerun over files and a directory others can read makes them the operator's again
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    for f in files {
        std::fs::set_permissions(dir.join(f), std::fs::Permissions::from_mode(0o644)).unwrap();
    }
    init();
    assert_eq!(mode(&dir), 0o700, "the directory, again");
    for f in files {
        assert_eq!(mode(&dir.join(f)), 0o600, "{f}, again");
    }
}

#[then(
    regex = r#"^the operator restoring tenant "(\w+)" to node 0 is told it needs the Enterprise edition$"#
)]
async fn restore_tenant_needs_enterprise(w: &mut Mesh, tenant: String) {
    let out = Command::new(w.bin(0))
        .args(["restore", "--config"])
        .arg(w.root().join("node-0.json"))
        .args(["--tenant", &tenant])
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && said.contains("needs the Enterprise edition"),
        "{said}"
    );
}

/// The Community binary's `args` for node `i`'s config, run to its end: success, and what
/// it said on stdout and stderr.
fn community_op(w: &Mesh, i: usize, args: &[&str]) -> (bool, String) {
    let out = Command::new(community_bin())
        .arg(args[0])
        .arg("--config")
        .arg(w.root().join(format!("node-{i}.json")))
        .args(&args[1..])
        .output()
        .unwrap();
    let said =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    (out.status.success(), said)
}

#[when(
    regex = r#"^reader group "(\w+)" commits a position in the writer's stream at batch (\d+) through node (\d+)$"#
)]
async fn commit_at(w: &mut Mesh, group: String, seq: u64, i: usize) {
    let ws = w.writers.last().unwrap();
    let c = Control::Commit {
        group,
        stream: ws.stream.clone(),
        cursor: vec![(ws.name.clone(), ws.epoch, seq)],
        generation: 0,
    };
    w.client().control(i, &c).await.unwrap();
}

#[then(
    regex = r#"^reader group "(\w+)"'s position in the writer's stream on node (\d+) is at batch (\d+)$"#
)]
async fn position_at(w: &mut Mesh, group: String, i: usize, seq: u64) {
    let ws = w.writers.last().unwrap();
    let q = Control::Position {
        group,
        stream: ws.stream.clone(),
    };
    let cursor = w.client().control(i, &q).await.unwrap().cursor();
    assert_eq!(cursor, Some(vec![(ws.name.clone(), ws.epoch, seq)]));
}

/// The writer's stream's cursor at `seq` of the writer's log.
fn at_batch(ws: &WriterState, seq: u64) -> icecore_client::Cursor {
    let log = LogId {
        stream: ws.stream.clone(),
        writer: ws.name.clone(),
        epoch: ws.epoch,
    };
    [(log, seq)].into()
}

/// A reader resumes its group through the SDK (and keeps its client); then an operator's own
/// client takes the group back (`Client::rewind`).
#[when(
    regex = r#"^a reader of reader group "(\w+)" resumes, and an operator rewinds the group to batch (\d+) of the writer's stream$"#
)]
async fn rewound(w: &mut Mesh, group: String, seq: u64) {
    let ws = w.writers.last().unwrap();
    let nodes: Vec<String> = w.addrs.iter().map(|a| a.to_string()).collect();
    let reader = icecore_client::Client::connect(&nodes, &w.token).unwrap();
    let start = icecore_client::Start::Committed {
        or: Box::new(icecore_client::Start::Beginning),
    };
    reader.consumer(&ws.stream, &group, start).await.unwrap();
    w.before_rewind = Some(reader);
    let operator = icecore_client::Client::connect(&nodes, &w.token).unwrap();
    operator
        .rewind(&group, &ws.stream, &at_batch(ws, seq))
        .await
        .unwrap();
}

/// The reader that resumed before the rewind goes on committing, through its own client.
#[when(
    regex = r#"^the reader of reader group "(\w+)" from before the rewind commits batch (\d+) of the writer's stream$"#
)]
async fn commit_before_rewind(w: &mut Mesh, group: String, seq: u64) {
    let ws = w.writers.last().unwrap();
    let reader = w
        .before_rewind
        .as_ref()
        .expect("a reader from before a rewind");
    reader
        .commit(&group, &ws.stream, &at_batch(ws, seq))
        .await
        .unwrap();
}

/// A node that was down while a commit was acknowledged, before repair: what it holds of the
/// group's position, if anything, is not that commit.
#[then(
    regex = r#"^node (\d+) does not hold reader group "(\w+)"'s position in the writer's stream at batch (\d+)$"#
)]
async fn position_missed(w: &mut Mesh, i: usize, group: String, seq: u64) {
    let ws = w.writers.last().unwrap();
    let q = Control::Position {
        group,
        stream: ws.stream.clone(),
    };
    let cursor = w.client().control(i, &q).await.unwrap().cursor();
    assert_ne!(cursor, Some(vec![(ws.name.clone(), ws.epoch, seq)]));
}

/// The SDK's reopen of a group (`Start::Committed`), its client given the nodes so that the
/// stream's preferred node, the one it asks first, is node `i`.
#[then(
    regex = r#"^a reader of reader group "(\w+)" whose client asks node (\d+) first resumes at batch (\d+) of the writer's stream$"#
)]
async fn reopens_at(w: &mut Mesh, group: String, i: usize, seq: u64) {
    let ws = w.writers.last().unwrap();
    let n = w.addrs.len();
    let preferred = (xxhash_rust::xxh3::xxh3_64(ws.stream.as_bytes()) % n as u64) as usize;
    let mut nodes: Vec<String> = w.addrs.iter().map(|a| a.to_string()).collect();
    nodes.rotate_left((i + n - preferred) % n);
    let client = icecore_client::Client::connect(&nodes, &w.token).unwrap();
    let start = icecore_client::Start::Committed {
        or: Box::new(icecore_client::Start::Beginning),
    };
    let c = client.consumer(&ws.stream, &group, start).await.unwrap();
    let want: Vec<_> = [(ws.name.clone(), ws.epoch, seq)].into();
    let got: Vec<_> = (c.cursor().iter())
        .map(|(l, s)| (l.writer.clone(), l.epoch, *s))
        .collect();
    assert_eq!(got, want);
}

#[then(
    regex = r#"^the operator backing up node (\d+) while it runs is refused, saying "([^"]+)"$"#
)]
async fn backup_running(w: &mut Mesh, i: usize, msg: String) {
    let to = w.root().join("running.backup");
    let (ok, said) = community_op(w, i, &["backup", "--to", to.to_str().unwrap()]);
    assert!(!ok && said.contains(&msg), "{said}");
    assert!(!to.exists(), "a backup of a running node was written");
}

#[when(regex = r#"^the operator backs up node (\d+) to "([\w.-]+)"$"#)]
async fn backup(w: &mut Mesh, i: usize, file: String) {
    let to = w.root().join(file);
    let (ok, said) = community_op(w, i, &["backup", "--to", to.to_str().unwrap()]);
    assert!(ok, "{said}");
}

#[when(regex = r#"^node (\d+)'s snapshot of stream "([\w/-]+)" is damaged$"#)]
async fn damage_snapshot(w: &mut Mesh, i: usize, stream: String) {
    // (as a disk that acknowledged an fsync it did not keep leaves it: its length, no bytes;
    // the row of its streams database that holds it, streams.redb 12)
    let p = w.root().join(format!("n{i}/streams.redb"));
    let db = icecore_node::summary::Db::open(&p, 1 << 20).unwrap();
    let b = (db.snapshot(&stream).unwrap())
        .unwrap_or_else(|| panic!("{}: no snapshot of {stream:?}", p.display()));
    db.set_snapshots(&[(stream, vec![0u8; b.len()])]).unwrap();
}

#[when(regex = r"^node (\d+)'s data directory is moved aside$")]
async fn move_aside(w: &mut Mesh, i: usize) {
    let dir = w.root().join(format!("n{i}"));
    std::fs::rename(&dir, w.root().join(format!("n{i}.aside"))).unwrap();
}

#[then(regex = r#"^node (\d+) answers the newest values of stream "([\w/-]+)" as (.+)$"#)]
async fn node_newest(w: &mut Mesh, i: usize, stream: String, want: String) {
    let want: Vec<(Vec<u8>, Vec<u8>)> = (want.split(", "))
        .map(|kv| {
            let (k, v) = kv.split_once(" = ").unwrap();
            (vec![k.parse().unwrap()], vec![v.parse().unwrap()])
        })
        .collect();
    match w
        .client()
        .control(i, &Control::Latest { stream })
        .await
        .unwrap()
    {
        ControlResp::Latest { mut entries, .. } => {
            entries.sort();
            assert_eq!(entries, want, "node {i}");
        }
        r => panic!("node {i}: {r:?}"),
    }
}

#[when(regex = r"^node (\d+)'s data directory is wiped$")]
async fn wipe(w: &mut Mesh, i: usize) {
    std::fs::remove_dir_all(w.root().join(format!("n{i}"))).unwrap();
}

#[when(regex = r#"^the operator restores node (\d+) from "([\w.-]+)"$"#)]
async fn restore(w: &mut Mesh, i: usize, file: String) {
    let from = w.root().join(file);
    let (ok, said) = community_op(w, i, &["restore", "--from", from.to_str().unwrap()]);
    assert!(ok, "{said}");
}

#[then(
    regex = r#"^the operator restoring node (\d+) from "([\w.-]+)" is refused, saying "([^"]+)"$"#
)]
async fn restore_refused(w: &mut Mesh, i: usize, file: String, msg: String) {
    let from = w.root().join(file);
    let (ok, said) = community_op(w, i, &["restore", "--from", from.to_str().unwrap()]);
    assert!(!ok && said.contains(&msg), "{said}");
}

#[then(
    regex = r#"^the Enterprise node refuses to start on node (\d+)'s directory, saying "([^"]+)"$"#
)]
async fn enterprise_refuses_dir(w: &mut Mesh, i: usize, msg: String) {
    // (the Enterprise node cargo built for the suite: the Community job's ICECORE_NODE_BIN is
    // the Community one, and acceptance.tar holds this one at its path)
    let bin = PathBuf::from(env!("CARGO_BIN_EXE_icecore-node"));
    let out = Command::new(&bin)
        .args(["serve", "--config"])
        .arg(w.root().join(format!("node-{i}.json")))
        .env("RUST_BACKTRACE", "0")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && said.contains(&msg),
        "{}: {said}",
        bin.display()
    );
}

#[when(
    regex = r#"^the operator's restore of node (\d+) from "([\w.-]+)" is killed after its first chunk$"#
)]
async fn restore_killed(w: &mut Mesh, i: usize, file: String) {
    use std::io::BufRead;
    let mut c = Command::new(community_bin())
        .args(["restore", "--config"])
        .arg(w.root().join(format!("node-{i}.json")))
        .arg("--from")
        .arg(w.root().join(file))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    // (past the log's lines on stdout)
    let mut lines = std::io::BufReader::new(c.stdout.take().unwrap()).lines();
    let first = lines.find_map(|l| l.ok().filter(|l| l.starts_with("restored chunk ")));
    assert_eq!(
        first.as_deref().and_then(|l| l.split(" of ").next()),
        Some("restored chunk 1")
    );
    let _ = c.kill(); // SIGKILL
    let st = c.wait().unwrap();
    assert!(!st.success(), "the restore finished before it was killed");
}

#[then(regex = r#"^the backup files "([\w.-]+)" and "([\w.-]+)" are of one length$"#)]
async fn backups_of_one_length(w: &mut Mesh, a: String, b: String) {
    let len = |f: &str| std::fs::metadata(w.root().join(f)).unwrap().len();
    assert_eq!(len(&a), len(&b));
}

/// The streams node `i` holds (but the node's own, `_`), sorted.
#[then(regex = r#"^node (\d+) holds exactly the streams "([\w, -]+)"$"#)]
async fn holds_streams(w: &mut Mesh, i: usize, want: String) {
    let s = w.status(i).await.expect("a status");
    let mut got: Vec<String> = (s.logs.iter().map(|f| f.log.stream.clone()))
        .filter(|s| !s.starts_with('_'))
        .collect();
    got.sort();
    got.dedup();
    assert_eq!(got.join(", "), want);
}

#[when(
    regex = r#"^the backup file "([\w.-]+)" (?:(has one byte of its last chunk changed)|is cut short by (\d+) bytes)$"#
)]
async fn damage_backup(w: &mut Mesh, file: String, flip: String, cut: String) {
    let p = w.root().join(file);
    let len = std::fs::metadata(&p).unwrap().len();
    if !flip.is_empty() {
        // (inside the last batch's payload: the chunk's own checksum is its last 4 bytes)
        let at = len - 100;
        let b = std::fs::read(&p).unwrap();
        patch(&p, at, &[b[at as usize] ^ 0x5a]);
    } else {
        let f = std::fs::OpenOptions::new().write(true).open(&p).unwrap();
        f.set_len(len - cut.parse::<u64>().unwrap()).unwrap();
    }
}

#[then(regex = r#"^the operator is refused a second key "(\w+)" for tenant "(\w+)"$"#)]
async fn second_key_refused(w: &mut Mesh, key: String, tenant: String) {
    let (ok, said) = operator(w, &["key", "--tenant", &tenant, "--key", &key]).await;
    assert!(
        !ok && said.contains("refused: the key exists, or did"),
        "{said}"
    );
}

#[when(regex = r#"^the operator deletes tenant "(\w+)"$"#)]
async fn delete_tenant(w: &mut Mesh, tenant: String) {
    let (ok, said) = operator(w, &["tenant", "--id", &tenant, "--delete"]).await;
    assert!(ok, "{said}");
}

#[then(
    regex = r#"^the operator is refused another tenant "(\w+)", as its id was a deleted tenant's$"#
)]
async fn tenant_id_used(w: &mut Mesh, tenant: String) {
    let (ok, said) = operator(w, &["tenant", "--id", &tenant]).await;
    assert!(
        !ok && said.contains("refused: the tenant was deleted"),
        "{said}"
    );
}

#[when(regex = r#"^the operator revokes key "(\w+)" of tenant "(\w+)"$"#)]
async fn revoke_key(w: &mut Mesh, key: String, tenant: String) {
    let (ok, said) = operator(w, &["key", "--tenant", &tenant, "--key", &key, "--revoke"]).await;
    assert!(ok, "{said}");
}

#[then(
    regex = r#"^the operator revoking key "(\w+)" of tenant "(\w+)" again is told the first time may have done it$"#
)]
async fn revoked_twice(w: &mut Mesh, key: String, tenant: String) {
    // (the command line asks the cluster's first node first, and that one is down)
    let (ok, said) = operator(w, &["key", "--tenant", &tenant, "--key", &key, "--revoke"]).await;
    let told = said.contains("refused: no such key") && said.contains("gave no answer");
    assert!(!ok && told, "{said}");
}

#[then(regex = r#"^the operator's command lists tenant "(\w+)" with (\d+) keys$"#)]
async fn lists_tenant(w: &mut Mesh, tenant: String, keys: usize) {
    // (the node asked answers from its copy, which it confirms every few seconds)
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (ok, said) = operator(w, &["tenants"]).await;
        if ok && said.lines().any(|l| l == format!("{tenant}: {keys} keys")) {
            return;
        }
        assert!(Instant::now() < deadline, "{said}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[when(regex = r#"^the operator has tenant "(\w+)" keep its streams (\d+) seconds$"#)]
async fn set_class(w: &mut Mesh, tenant: String, secs: u64) {
    let secs = secs.to_string();
    let (ok, said) = operator(w, &["class", "--tenant", &tenant, "--retention-s", &secs]).await;
    assert!(ok, "{said}");
}

#[when(
    regex = r"^every node is restarted with the control plane's heartbeat at (\d+) ms and its elections at (\d+) to (\d+) ms in its config$"
)]
async fn control_timing(w: &mut Mesh, heartbeat: u64, low: u64, high: u64) {
    for i in 0..w.n {
        w.kill(i);
        let (p, mut v) = node_config(w, i);
        v["control_heartbeat_ms"] = heartbeat.into();
        v["control_election_ms"] = serde_json::json!([low, high]);
        std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    }
    for i in 0..w.n {
        w.start(i);
    }
    for i in 0..w.n {
        w.wait_ready(i).await;
    }
}

#[when(regex = r"^node (\d+)'s config has the control plane's elections at (\d+) to (\d+) ms$")]
async fn control_elections(w: &mut Mesh, i: usize, low: u64, high: u64) {
    let (p, mut v) = node_config(w, i);
    v["control_election_ms"] = serde_json::json!([low, high]);
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
}

#[when(regex = r"^the node that leads the control plane is killed$")]
async fn kill_control_leader(w: &mut Mesh) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for i in (0..w.n).filter(|&i| Some(i) != w.stopped) {
            if gauge(w, i, "icecore_control_leader").await == 1.0 {
                w.kill(i);
                w.killed = Some(i);
                return;
            }
        }
        assert!(Instant::now() < deadline, "no node leads the control plane");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[then(regex = r#"^the operator creates tenant "(\w+)" within (\d+) seconds$"#)]
async fn create_tenant_within(w: &mut Mesh, tenant: String, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let (ok, said) = operator(w, &["tenant", "--id", &tenant]).await;
        // (an attempt whose answer was lost may have created it)
        if ok || said.contains("the tenant exists") {
            w.created.push(tenant);
            return;
        }
        assert!(Instant::now() < deadline, "{said}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[when(regex = r#"^the operator creates tenant "(\w+)"$"#)]
async fn create_tenant_alone(w: &mut Mesh, tenant: String) {
    let (ok, said) = operator(w, &["tenant", "--id", &tenant]).await;
    assert!(ok, "{said}");
    w.created.push(tenant);
}

#[when(
    regex = r"^the operator creates (\d+) tenants while node (\d+)'s control-plane directory is emptied and the node started again$"
)]
async fn tenants_while_wiped(w: &mut Mesh, n: usize, i: usize) {
    // (one command at a time, each asked once: a tenant is noted only if it was answered)
    let cluster = w.root().join("cluster.json");
    let creates = tokio::task::spawn_blocking(move || {
        (0..n)
            .map(|t| format!("w{t}"))
            .filter(|id| {
                let out = Command::new(node_bin())
                    .args(["tenant", "--id", id, "--cluster"])
                    .arg(&cluster)
                    .output()
                    .unwrap();
                out.status.success()
            })
            .collect::<Vec<_>>()
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    w.kill(i);
    std::fs::remove_dir_all(w.root().join(format!("n{i}")).join("control")).unwrap();
    w.log_from.insert(i, w.node_log(i).len());
    w.start(i);
    w.wait_ready(i).await;
    w.created = creates.await.unwrap();
    assert!(!w.created.is_empty(), "no tenant was created meanwhile");
}

#[then(regex = r"^the metrics of node (\d+) say it does not rejoin the control plane$")]
async fn not_rejoining(w: &mut Mesh, node: usize) {
    assert_eq!(gauge(w, node, "icecore_control_rejoining").await, 0.0);
}

#[then(regex = r"^the operator's command lists every tenant it was told it created$")]
async fn lists_created(w: &mut Mesh) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (ok, said) = operator(w, &["tenants"]).await;
        let listed = |t: &String| said.lines().any(|l| l.starts_with(&format!("{t}: ")));
        if ok && w.created.iter().all(listed) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{:?} not all in {said}",
            w.created
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[then(regex = r#"^node (\d+)'s log says "([^"]+)" within (\d+) seconds$"#)]
async fn log_says_within(w: &mut Mesh, node: usize, what: String, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    // (since the step that started it again, if one did: a first start can say it too)
    let from = w.log_from.get(&node).copied().unwrap_or(0);
    while !w
        .node_log(node)
        .get(from..)
        .is_some_and(|l| l.contains(&what))
    {
        assert!(Instant::now() < deadline, "{}", w.node_log(node));
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[when(regex = r#"^the operator lets tenant "(\w+)" hold (\d+) streams?$"#)]
async fn set_streams_quota(w: &mut Mesh, tenant: String, streams: u64) {
    let streams = streams.to_string();
    let (ok, said) = operator(w, &["class", "--tenant", &tenant, "--streams", &streams]).await;
    assert!(ok, "{said}");
}

#[when(regex = r#"^the operator lets tenant "(\w+)" store (\d+) bytes$"#)]
async fn set_quota(w: &mut Mesh, tenant: String, bytes: u64) {
    let bytes = bytes.to_string();
    let (ok, said) = operator(w, &["class", "--tenant", &tenant, "--stored-bytes", &bytes]).await;
    assert!(ok, "{said}");
}

#[when(regex = r#"^the operator lets tenant "(\w+)" commit under (\d+) reader groups?$"#)]
async fn set_groups_quota(w: &mut Mesh, tenant: String, groups: u64) {
    let groups = groups.to_string();
    let (ok, said) = operator(
        w,
        &[
            "class",
            "--tenant",
            &tenant,
            "--position-groups-max",
            &groups,
        ],
    )
    .await;
    assert!(ok, "{said}");
}

/// The key's commit of where the stream ends, under `group`, through node `i`.
/// `through`: a node's index, or empty for the service's gateway (its frames door).
async fn key_commit(
    w: &Mesh,
    key: &str,
    stream: &str,
    group: &str,
    through: &str,
) -> anyhow::Result<()> {
    let (mc, i) = match through.parse() {
        Ok(i) => (key_client(w, key), i),
        Err(_) => {
            let at: Addr = format!("tcp://127.0.0.1:{}", w.gateway_port).parse()?;
            (MeshClient::new(vec![at], w.keys[key].clone())?, 0)
        }
    };
    let end = Control::CursorAt {
        stream: stream.into(),
        time_ms: u64::MAX,
    };
    let cursor = mc.control(i, &end).await?.cursor().unwrap_or_default();
    let commit = Control::Commit {
        group: group.into(),
        stream: stream.into(),
        cursor,
        generation: 0,
    };
    mc.control(i, &commit).await.map(drop)
}

#[when(
    regex = r#"^key "(\w+)" commits a position of stream "([\w/-]+)" under group "(\w+)" through (?:node (\d+)|the service's gateway)$"#
)]
async fn key_commits(w: &mut Mesh, key: String, stream: String, group: String, i: String) {
    key_commit(w, &key, &stream, &group, &i).await.unwrap();
}

#[then(
    regex = r#"^key "(\w+)" is refused a commit of stream "([\w/-]+)" under group "(\w+)" through (?:node (\d+)|the service's gateway), told "([^"]+)"$"#
)]
async fn key_commit_refused(
    w: &mut Mesh,
    key: String,
    stream: String,
    group: String,
    i: String,
    said: String,
) {
    // (a node takes a key once it has confirmed its copy of the control plane: seconds)
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let e = format!(
            "{:#}",
            key_commit(w, &key, &stream, &group, &i).await.unwrap_err()
        );
        if e.contains(&said) {
            break;
        }
        assert!(Instant::now() < deadline, "{e}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[then(regex = r#"^key "(\w+)" reads nothing of stream "([\w/-]+)" from any node$"#)]
async fn key_reads_nothing(w: &mut Mesh, key: String, stream: String) {
    let mc = key_client(w, &key);
    for node in 0..w.n {
        let got = tenant_read(&mc, node, &stream).await.unwrap();
        assert!(got.is_empty(), "node {node}: {got:?}");
    }
}

/// A client that holds the key, with short patience.
fn key_client(w: &Mesh, key: &str) -> Arc<MeshClient> {
    let mc = MeshClient::new(w.addrs.clone(), w.keys[key].clone()).unwrap();
    let mut mc = Arc::into_inner(mc).unwrap();
    (mc.rpc_timeout, mc.append_deadline) = (Duration::from_millis(1500), Duration::from_secs(10));
    Arc::new(mc)
}

#[then(
    regex = r#"^key "(\w+)" appends (\d+) batches to stream "([\w/-]+)" and reads them from every node$"#
)]
async fn key_appends_and_reads(w: &mut Mesh, key: String, n: u64, stream: String) {
    // (a node takes a key once it has confirmed its copy of the control plane: seconds)
    let deadline = Instant::now() + Duration::from_secs(20);
    let mc = key_client(w, &key);
    for seq in 0..n {
        loop {
            let b = tenant_batch(&stream, seq, 500);
            match mc.append(seq as usize % w.n, &b, 2).await {
                Ok(_) => break,
                Err(e) => assert!(Instant::now() < deadline, "append {seq}: {e:#}"),
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
    for node in 0..w.n {
        loop {
            let got = tenant_read(&mc, node, &stream).await;
            if got.as_ref().is_ok_and(|g| g.len() as u64 == n) {
                break;
            }
            assert!(Instant::now() < deadline, "node {node}: {got:?}");
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

/// Node `node` serves the tenant's stream nothing: an append is not taken and a read refused
/// (features/no-agents.feature: a node without agents whose plane stopped knows no class of the
/// tenant's).
/// The cluster's token (`the cluster's token`), which takes no key's lease, or a tenant's key.
#[then(
    regex = r#"^node (\d+) refuses (?:the cluster's token|key "(\w+)") an append and a read of stream "([\w/-]+)"$"#
)]
async fn node_refuses_key(w: &mut Mesh, node: usize, key: String, stream: String) {
    let mc = match key.as_str() {
        "" => w.client(),
        _ => key_client(w, &key),
    };
    let b = icecore_cluster::proto::encode_append(1, &tenant_batch(&stream, 100, 100));
    let f = mc.call(node, Kind::Append, b).await;
    let took = f.as_ref().ok().map(icecore_cluster::node::parse_frame_ack);
    let took = took.is_some_and(|a| a.is_ok_and(|a| a.is_success()));
    assert!(!took, "node {node} took the append: {f:?}");
    let read = tenant_read(&mc, node, &stream).await;
    assert!(read.is_err(), "node {node} served a read: {read:?}");
}

#[when(regex = r#"^key "(\w+)" deletes stream "([\w/-]+)" through node (\d+)$"#)]
async fn key_deletes(w: &mut Mesh, key: String, stream: String, node: usize) {
    delete_through(&key_client(w, &key), node, &stream)
        .await
        .unwrap();
}

/// The records of a tenant's audit stream on node `i`, each as `op` and the key or stream it
/// names, and their sequences.
async fn audit_records(
    mc: &MeshClient,
    i: usize,
    tenant: &str,
) -> anyhow::Result<(Vec<String>, Vec<u64>)> {
    let req = Control::ReadCursor {
        stream: format!("{tenant}/_audit"),
        cursor: vec![],
        max_bytes: 1 << 20,
        times: false,
    };
    let f = (mc.call(i, Kind::Control, Bytes::from(serde_json::to_vec(&req)?))).await?;
    anyhow::ensure!(f.kind == Kind::Batches, "unexpected {:?}", f.kind);
    let (mut said, mut seqs, mut b) = (vec![], vec![], &f.body[..]);
    while b.len() >= 4 {
        let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
        let x = Batch::parse(f.body.slice_ref(&b[4..4 + n]))?;
        b = &b[4 + n..];
        for e in x.events() {
            let r: serde_json::Value = serde_json::from_slice(&e.payload)?;
            anyhow::ensure!(r["at_ms"].as_u64().is_some(), "no time: {r}");
            let named = r.get("key").or(r.get("stream")).and_then(|v| v.as_str());
            let op = r["op"].as_str().unwrap_or("?");
            said.push(named.map_or(op.to_string(), |n| format!("{op} {n}")));
            seqs.push(e.seq);
        }
    }
    Ok((said, seqs))
}

#[then(
    regex = r#"^key "(\w+)" reads its audit stream from every node within (\d+) seconds: "([\w/ ,-]+)"$"#
)]
async fn key_reads_audit(w: &mut Mesh, key: String, secs: u64, want: String) {
    let mc = key_client(w, &key);
    let tenant = w.keys[&key].split('_').nth(1).unwrap().to_string();
    let want: Vec<String> = want.split(", ").map(String::from).collect();
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in 0..w.n {
        loop {
            let got = audit_records(&mc, i, &tenant).await;
            // once each, in the order they were taken, numbered from 0 with no gap
            let seqs: Vec<u64> = (0..want.len() as u64).collect();
            if got.as_ref().is_ok_and(|(s, q)| *s == want && *q == seqs) {
                break;
            }
            assert!(Instant::now() < deadline, "node {i}: {got:?}");
            let _ = w.client().control(i, &Control::Repair).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

#[then(
    regex = r#"^key "(\w+)" is refused an append to stream "([\w/-]+)" and its delete on every node$"#
)]
async fn key_refused_audit(w: &mut Mesh, key: String, stream: String) {
    let mc = key_client(w, &key);
    for i in 0..w.n {
        let b = icecore_cluster::proto::encode_append(1, &tenant_batch(&stream, 100, 100));
        let f = mc.call(i, Kind::Append, b).await.unwrap();
        let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
        assert!(!ack.is_success(), "node {i}: {ack:?}");
        let e = delete_through(&mc, i, &stream).await;
        let e = e.expect_err("refused").to_string();
        assert!(e.contains("forbidden"), "node {i}: {e}");
    }
}

#[then(
    regex = r"^the metrics of every node say only a node that led the control plane appended audit records$"
)]
async fn only_leaders_audited(w: &mut Mesh) {
    let mut records = 0;
    for i in 0..w.n {
        let n = metric(w, i, "icecore_audit_records_total").await;
        if metric(w, i, "icecore_control_terms_led_total").await == 0 {
            assert_eq!(n, 0, "node {i} never led, and appended");
        }
        records += n;
    }
    assert!(records > 0, "nobody appended");
}

#[then(regex = r"^the metrics of every node say no audit record is pending$")]
async fn no_audit_pending(w: &mut Mesh) {
    for i in 0..w.n {
        let deadline = Instant::now() + Duration::from_secs(15);
        while metric(w, i, "icecore_audit_pending").await > 0 {
            assert!(Instant::now() < deadline, "node {i}");
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

#[then(regex = r#"^key "(\w+)" is refused stream "([\w/-]+)" on every node$"#)]
async fn key_refused_stream(w: &mut Mesh, key: String, stream: String) {
    let mc = key_client(w, &key);
    for node in 0..w.n {
        let e = mc
            .call(
                node,
                Kind::Append,
                icecore_cluster::proto::encode_append(1, &tenant_batch(&stream, 0, 100)),
            )
            .await;
        let refused = e
            .as_ref()
            .is_ok_and(|f| icecore_cluster::node::parse_frame_ack(f).is_ok_and(|a| !a.is_success()));
        assert!(refused || e.is_err(), "node {node} took it");
        assert!(
            tenant_read(&mc, node, &stream).await.is_err(),
            "node {node} served it"
        );
    }
}

#[then(
    regex = r#"^key "(\w+)" is refused by (?:every node that is up|node (\d+)) within (\d+) seconds$"#
)]
async fn key_refused_everywhere(w: &mut Mesh, key: String, node: String, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    for node in node.parse().map_or(0..w.n, |i: usize| i..i + 1) {
        if w.procs.lock().unwrap()[node].is_none() {
            continue;
        }
        loop {
            // The node's own refusal: of the request ("forbidden"), or of the hello, where a
            // node says nothing and closes the connection it took. A node that takes no
            // connection (just started, not listening yet) or does not answer in time has
            // refused nothing: asked again.
            let mc = key_client(w, &key);
            let read = tenant_read(&mc, node, "acme/session-1").await;
            let said = read.as_ref().err().map(|e| format!("{e:#}"));
            if said.is_some_and(|e| e.contains("forbidden") || e.contains("connection closed")) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {node} has not refused the key: {read:?}"
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

/// Stops (`STOP`) or continues (`CONT`) node `i`'s process: stopped, it is alive and holds
/// its connections, and answers nothing.
fn signal(w: &Mesh, i: usize, signal: &str) {
    let pid = w.procs.lock().unwrap()[i]
        .as_ref()
        .unwrap()
        .id()
        .to_string();
    let done = Command::new("kill")
        .args([&format!("-{signal}"), &pid])
        .status();
    assert!(done.unwrap().success());
}

#[when(regex = r"^every node but node (\d+) is frozen$")]
async fn freeze_others(w: &mut Mesh, node: usize) {
    (0..w.n)
        .filter(|&i| i != node)
        .for_each(|i| signal(w, i, "STOP"));
}

#[when(regex = r"^node (\d+) is frozen$")]
async fn freeze(w: &mut Mesh, node: usize) {
    signal(w, node, "STOP");
}

/// Producers that each send batch after batch, every one to `node` first (as the gateway
/// does: `MeshClient::append`), with the shared client (its 1.5 s timeout); `w.waits` is
/// the longest wait for an acknowledgement and the 99th percentile.
#[when(
    regex = r"^(\d+) producers append batches of (\d+) bytes with (\d+) copies for (\d+) seconds, each trying node (\d+) first$"
)]
async fn producers_try_first(
    w: &mut Mesh,
    n: usize,
    size: usize,
    copies: u8,
    secs: u64,
    node: usize,
) {
    produce(w, n, size, copies, secs, node, None).await;
}

/// `producers_try_first`, with the node they try first frozen (SIGSTOP) `at` seconds in: the
/// appends in flight to it then wait for it.
#[when(
    regex = r"^(\d+) producers append batches of (\d+) bytes with (\d+) copies for (\d+) seconds, each trying node (\d+) first, and it is frozen (\d+) seconds in$"
)]
async fn producers_try_first_frozen(
    w: &mut Mesh,
    n: usize,
    size: usize,
    copies: u8,
    secs: u64,
    node: usize,
    at: u64,
) {
    produce(w, n, size, copies, secs, node, Some(at)).await;
}

async fn produce(
    w: &mut Mesh,
    n: usize,
    size: usize,
    copies: u8,
    secs: u64,
    node: usize,
    freeze: Option<u64>,
) {
    let mc = w.client();
    let end = Instant::now() + Duration::from_secs(secs);
    let run = (0..n).map(|p| {
        let mc = mc.clone();
        async move {
            let (name, mut out) = (format!("producer-{p}"), vec![]);
            let log = LogId {
                stream: "s".into(),
                writer: name.clone(),
                epoch: 1,
            };
            let mut seq = 0;
            while Instant::now() < end {
                let body = payload(&name, seq, size);
                let b = Batch::encode(&log, seq, &[(seq, &body[..])]).unwrap();
                let (invoked, t) = (clock(), Instant::now());
                let r = mc.append(node, &b, copies).await;
                let item = history::Item {
                    stream: "s".into(),
                    log: format!("{name}/1"),
                    seq,
                    crc: crc32c::crc32c(&body) as u64,
                };
                let outcome = match &r {
                    Ok(_) => history::Outcome::Acked,
                    Err(_) => history::Outcome::Unknown,
                };
                let ev = history::Event {
                    op: history::Op::Append(item, outcome),
                    invoked,
                    completed: clock(),
                };
                out.push((ev, r.map(|_| t.elapsed())));
                seq += 1;
            }
            out
        }
    });
    let frozen = async {
        if let Some(at) = freeze {
            tokio::time::sleep(Duration::from_secs(at)).await;
            signal(w, node, "STOP");
        }
    };
    let (all, ()) = futures::join!(futures::future::join_all(run), frozen);
    let (mut waits, third) = (vec![], mc.rpc_timeout / 3);
    w.slow_waits = 0;
    for out in all {
        let slow = out
            .iter()
            .filter(|(_, r)| !matches!(r, Ok(d) if *d <= third));
        w.slow_waits = w.slow_waits.max(slow.count());
        for (ev, r) in out {
            w.history.push(ev);
            waits.push(r.unwrap_or(Duration::MAX));
        }
    }
    waits.sort();
    w.waits = (waits[waits.len() - 1], waits[waits.len() * 99 / 100]);
}

/// A reader far behind: the stream read from its start by a consumer, a megabyte a
/// poll, as fast as answers come, and again from its start once read, until a step stops it.
#[when(regex = r#"^a reader reads stream "([\w/-]+)" from its start, over and over$"#)]
async fn catch_up(w: &mut Mesh, stream: String) {
    let nodes: Vec<String> = w.addrs.iter().map(|a| a.to_string()).collect();
    let client = icecore_client::Client::connect(&nodes, &w.token).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let s = stop.clone();
    let task = tokio::spawn(async move {
        let mut read = 0;
        while !s.load(Ordering::Acquire) {
            let mut c = client.consumer_at(&stream, Default::default());
            loop {
                let evs = c.poll(1 << 20).await.unwrap();
                if evs.is_empty() || s.load(Ordering::Acquire) {
                    break;
                }
                read += evs.len() as u64;
            }
        }
        read
    });
    w.catching_up = Some((stop, task));
}

/// A client of its own follows the stream and reads none of it: its connection fills, and the
/// node holds the feed where it got to.
#[when(regex = r#"^another client follows stream "([\w/-]+)" and does not read it$"#)]
async fn follows_unread(w: &mut Mesh, stream: String) {
    let mc = MeshClient::new(w.addrs.clone(), w.token.clone()).unwrap();
    let many = mc.subscribe_many(0, &[stream]).await.unwrap();
    w.unread = Some((mc, many));
}

/// That client reads its feed `n` batches a millisecond, far behind the stream's end.
#[when(regex = r"^that client reads its feed, (\d+) batches every millisecond$")]
async fn reads_slowly(w: &mut Mesh, n: u64) {
    let (mc, mut many) = w.unread.take().expect("a client that does not read");
    let stop = Arc::new(AtomicBool::new(false));
    let s = stop.clone();
    let task = tokio::spawn(async move {
        let _mc = mc; // (its connection, while it reads)
        let mut read = 0;
        while !s.load(Ordering::Acquire) {
            // (caught up, it waits for more, and is stopped meanwhile)
            let Ok(f) = tokio::time::timeout(Duration::from_millis(100), many.next()).await else {
                continue;
            };
            match f {
                Some(Ok(icecore_cluster::client::Fed::Batch(_))) => read += 1,
                Some(Ok(_)) => continue,
                _ => break,
            }
            if read % n == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        read
    });
    w.slow = Some((stop, task));
}

/// The followed stream's batches, appended one at a time, each timed from its append to its
/// arrival on the feed; and with a reader catching up, it stopped, how much it read, and the
/// batches' average against the one measured before it began. The bound is the larger of a
/// ratio and a margin: on two cores a baseline under a millisecond more than doubles while the
/// reader runs (1.86 ms against 0.80 ms), while a reader served on the runtime thread takes it
/// 2.5 to 3.3 ms higher (before an earlier change).
#[then(
    regex = r"^batches appended to the followed stream for (\d+) seconds reach the feed, 99 of every 100 within (\d+) milliseconds(?:, and on average within (\d+) times as long as before the reader or (\d+) microseconds longer, whichever is more)?$"
)]
async fn followed_within_p99(w: &mut Mesh, secs: u64, ms: u64, times: String, us: String) {
    let writer = w.client();
    let (_, many, streams) = w.follow.as_mut().unwrap();
    let (stream, seq) = streams.first_mut().unwrap();
    let end = Instant::now() + Duration::from_secs(secs);
    let mut took = vec![];
    while Instant::now() < end {
        let t = Instant::now();
        let b = tenant_batch(stream, *seq, 1000);
        writer.append(0, &b, 1).await.unwrap();
        let want = *seq;
        *seq += 1;
        loop {
            let f = tokio::time::timeout(Duration::from_secs(30), many.next()).await;
            let f = f.expect("the batch never came").expect("the feed is open");
            if let icecore_cluster::client::Fed::Batch(b) = f.unwrap()
                && b.id.first_seq == want
            {
                break;
            }
        }
        took.push(t.elapsed());
    }
    if let Some((stop, task)) = w.catching_up.take() {
        stop.store(true, Ordering::Release);
        let read = task.await.unwrap();
        assert!(
            read > 20_000,
            "the reader read {read} events: it was not catching up"
        );
    }
    if let Some((stop, task)) = w.slow.take() {
        stop.store(true, Ordering::Release);
        let read = task.await.unwrap();
        assert!(
            read > 100,
            "the slow client read {read} batches: it was not reading"
        );
    }
    let mean = took.iter().sum::<Duration>() / took.len() as u32;
    // (none: the feed alone, measured as what the next is held to)
    if let (Ok(times), Ok(us)) = (times.parse::<u32>(), us.parse::<u64>()) {
        let before = w.followed_mean.expect("measured before the reader");
        let bound = (before * times).max(before + Duration::from_micros(us));
        assert!(
            mean <= bound,
            "on average {mean:?}, against {before:?} before (at most {bound:?})"
        );
    }
    w.followed_mean = Some(mean);
    took.sort();
    let p99 = took[took.len() * 99 / 100];
    assert!(
        p99 <= Duration::from_millis(ms),
        "the 99th percentile: {p99:?} of {}",
        took.len()
    );
}

#[then(regex = r"^every one of their appends was acknowledged within (\d+) seconds$")]
async fn acked_within(w: &mut Mesh, secs: u64) {
    let longest = w.waits.0;
    assert!(
        longest <= Duration::from_secs(secs),
        "the longest wait: {longest:?}"
    );
}

/// The promise of a failover: no append waits out its client's timeout at a node that does not
/// answer (an earlier change waited one per append queued before it), whatever a loaded runner's tail is. A
/// bound below the timeout failed on CI at 1.18 s with 99 of 100 within 250 ms: the tail, not
/// a wait for the frozen node, which would be the timeout's 1.5 s at least.
#[then(regex = r"^every one of their appends was acknowledged before the client's timeout$")]
async fn acked_before_timeout(w: &mut Mesh) {
    let (longest, timeout) = (w.waits.0, w.client().rpc_timeout);
    assert!(
        longest < timeout,
        "the longest wait: {longest:?}, past the client's timeout of {timeout:?}"
    );
}

/// A wait at a node that does not answer, if shorter than the timeout (a hedge delay gone
/// wrong), comes back at every look at that node: each producer waits again, three or four
/// times in 6 seconds with a 1.2 s wait. A loaded runner's stall holds all of them at once,
/// once each (a 0.54 s stall here, 1 run of 16; the 1.18 s longest wait an earlier change saw on CI).
#[then(regex = r"^no producer waited over a third of the client's timeout more than once$")]
async fn slow_once(w: &mut Mesh) {
    assert!(
        w.slow_waits <= 1,
        "a producer waited over a third of the client's timeout {} times",
        w.slow_waits
    );
}

#[then(regex = r"^99 of every 100 of their appends were acknowledged within (\d+) milliseconds$")]
async fn acked_within_p99(w: &mut Mesh, ms: u64) {
    let p99 = w.waits.1;
    assert!(
        p99 <= Duration::from_millis(ms),
        "the 99th percentile: {p99:?}"
    );
}

#[then(regex = r"^within (\d+) seconds no node's metrics count an under-replicated batch$")]
async fn none_under(w: &mut Mesh, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let mut under = vec![];
        for i in 0..w.n {
            under.push(gauge(w, i, "icecore_under_replicated_batches").await);
        }
        if under.iter().all(|&u| u == 0.0) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "under-replicated per node: {under:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[when(regex = r"^the frozen nodes run again$")]
async fn thaw(w: &mut Mesh) {
    // (a process that was not stopped takes no notice; one stopped for good has none)
    (0..w.n)
        .filter(|&i| w.is_up(i))
        .for_each(|i| signal(w, i, "CONT"));
}

#[then(regex = r#"^node (\d+)'s log says "([^"]+)"$"#)]
async fn log_says(w: &mut Mesh, node: usize, what: String) {
    let log = w.node_log(node);
    assert!(log.contains(&what), "{log}");
}

#[when(
    regex = r#"^the holder of key "(\w+)" opens a live feed of stream "([\w/-]+)" on every node$"#
)]
async fn key_opens_feeds(w: &mut Mesh, key: String, stream: String) {
    let sub = Subscribe {
        stream,
        cursor: vec![],
    };
    w.key_feeds.clear();
    for node in 0..w.n {
        let mc = key_client(w, &key);
        let mut rx = mc.subscribe_raw(node, &sub).await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
        let first = first.expect("no answer").expect("closed");
        assert_eq!(first.kind, Kind::Push, "node {node} refused the feed");
        w.key_feeds.push((mc, rx));
    }
}

#[then(regex = r"^the feeds on the nodes that are up end, refused, within (\d+) seconds$")]
async fn key_feeds_end(w: &mut Mesh, secs: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    let up: Vec<bool> = (w.procs.lock().unwrap().iter().map(Option::is_some)).collect();
    for (node, (_, rx)) in w.key_feeds.iter_mut().enumerate().filter(|f| up[f.0]) {
        loop {
            let f = tokio::time::timeout_at(deadline, rx.recv()).await;
            let f = f.unwrap_or_else(|_| panic!("node {node}'s feed went on"));
            let f = f.unwrap_or_else(|| panic!("node {node}'s feed closed, saying nothing"));
            if f.kind == Kind::Error {
                let said = String::from_utf8_lossy(&f.body);
                assert!(said.starts_with("forbidden"), "node {node}: {said}");
                break;
            }
        }
    }
}

#[then(regex = r#"^the operator's command lists streams "([\w/, -]+)"$"#)]
async fn operator_lists(w: &mut Mesh, list: String) {
    let out = Command::new(node_bin())
        .args(["streams", "--cluster"])
        .arg(w.root().join("cluster.json"))
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(said.lines().collect::<Vec<_>>(), names(&list));
}

#[then(
    regex = r#"^the tenant "(\w+)" is refused the status of every node and a live feed of every stream$"#
)]
async fn tenant_refused_node(w: &mut Mesh, tenant: String) {
    let mc = w.tenants[&tenant].clone();
    for i in 0..w.n {
        let e = mc.control(i, &Control::Status).await.expect_err("refused");
        assert!(e.to_string().contains("forbidden"), "node {i}: {e}");
        refused_feed(&mc, i, r#"{"stream":null,"from_start":true}"#).await;
    }
}

/// A feed's request node `node` must refuse, saying what a feed needs (not by closing).
async fn refused_feed(mc: &MeshClient, node: usize, body: &str) {
    let (_conn, mut rx) = mc
        .feed(node, Bytes::copy_from_slice(body.as_bytes()))
        .await
        .unwrap();
    let f = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
    let f = f.expect("no answer").expect("closed, saying nothing");
    let said = String::from_utf8_lossy(&f.body);
    assert_eq!(f.kind, Kind::Error, "node {node} served {body}: {said}");
    assert!(
        said.starts_with("a feed is of one stream from a cursor"),
        "node {node}, {body}: {said}"
    );
}

#[then(
    regex = r#"^a client is refused a live feed of every stream, and of stream "([\w/-]+)" from its start or from now without a cursor, by every node$"#
)]
async fn log_feeds_refused(w: &mut Mesh, stream: String) {
    let mc = w.client();
    let bodies = [
        r#"{"stream":null,"from_start":true}"#.to_string(),
        r#"{"stream":null,"cursor":[]}"#.to_string(),
        format!(r#"{{"stream":"{stream}","from_start":true}}"#),
        format!(r#"{{"stream":"{stream}","from_start":false}}"#),
    ];
    for i in 0..w.n {
        for b in &bodies {
            refused_feed(&mc, i, b).await;
        }
    }
}

#[then(regex = r#"^no client token makes a peer of node (\d+)$"#)]
async fn no_client_peer(w: &mut Mesh, node: usize) {
    let cf: serde_json::Value =
        serde_json::from_slice(&std::fs::read(w.root().join("cluster.json")).unwrap()).unwrap();
    let addr: Addr = cf["nodes"][node].as_str().unwrap().parse().unwrap();
    let shared = cf["token"].as_str().unwrap().to_string();
    let t = Duration::from_secs(2);
    let mut tokens: Vec<(String, bool)> = vec![(shared, false), ("peers-only".into(), true)];
    tokens.extend(w.tenants.keys().map(|k| (format!("tok-{k}"), false)));
    for (token, ok) in tokens {
        let conn = icecore_cluster::transport::connect(&addr, t).await.unwrap();
        let hello = Hello {
            token: token.clone(),
            node_id: Some(((node + 1) % w.n) as u32),
            incarnation: None,
            protocol: None,
        };
        let r = conn
            .call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
            .await;
        assert_eq!(r.is_ok(), ok, "{token} as a peer");
    }
}

// ---------------------------------------------------------------------------
// Stream delete (features/delete.feature)

/// A delete through node `i`, asked again until it is acknowledged, as a caller does.
async fn delete_through(mc: &MeshClient, i: usize, stream: &str) -> anyhow::Result<u64> {
    let c = Control::Delete {
        stream: stream.into(),
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match mc.control(i, &c).await {
            Ok(r) => return r.deleted().ok_or_else(|| anyhow::anyhow!("{r:?}")),
            Err(e) if e.to_string().contains("forbidden") => return Err(e),
            Err(e) if Instant::now() > deadline => return Err(e),
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
}

#[when(regex = r#"^stream "([\w./-]+)" is deleted through node (\d+)$"#)]
async fn delete_stream(w: &mut Mesh, stream: String, node: usize) {
    let invoked = clock();
    let floor = delete_through(&w.client(), node, &stream).await.unwrap();
    let op = history::Op::Delete {
        stream: stream.clone(),
        ok: true,
    };
    w.history.push(history::Event {
        op,
        invoked,
        completed: clock(),
    });
    w.floors.insert(stream, floor);
}

#[when(regex = r#"^the tenant "(\w+)" deletes stream "([\w/-]+)" through node (\d+)$"#)]
async fn tenant_deletes(w: &mut Mesh, tenant: String, stream: String, node: usize) {
    let floor = delete_through(&w.tenants[&tenant], node, &stream)
        .await
        .unwrap();
    w.floors.insert(stream, floor);
}

#[then(regex = r#"^the tenant "(\w+)" is refused a delete of stream "([\w/-]+)"$"#)]
async fn tenant_refused_delete(w: &mut Mesh, tenant: String, stream: String) {
    for i in 0..w.n {
        let e = delete_through(&w.tenants[&tenant], i, &stream).await;
        let e = e.expect_err("refused").to_string();
        assert!(e.contains("forbidden"), "node {i}: {e}");
    }
}

#[then(regex = r#"^stream "([\w/-]+)" holds no batch on (?:node (\d+)|any node)$"#)]
async fn holds_nothing(w: &mut Mesh, stream: String, node: String) {
    let nodes: Vec<usize> = match node.parse() {
        Ok(i) => vec![i],
        Err(_) => (0..w.n).collect(),
    };
    for i in nodes {
        // (a node just started says "waits" until it has confirmed its copy of the
        // tenants, and a loaded one may answer late: it is asked again, as a client would)
        let deadline = Instant::now() + Duration::from_secs(20);
        let held = loop {
            match tenant_read(&w.client(), i, &stream).await {
                Err(e) if (waits(&e) || timed_out(&e)) && Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                read => break read.unwrap(),
            }
        };
        assert!(held.is_empty(), "node {i} serves {held:?}");
        // nor by identity: what a repairing peer would ask for
        for ws in w.writers.iter().filter(|x| x.stream == stream) {
            let seqs: Vec<u64> = (0..ws.acked).collect();
            assert!(w.fetch(i, ws, &seqs).await.is_empty(), "node {i}");
        }
    }
}

#[cfg(feature = "agents")]
#[when(regex = r#"^the node the gateway asks first about stream "([\w/-]+)" is frozen$"#)]
async fn freeze_gateway_first(w: &mut Mesh, stream: String) {
    signal(w, icecore_gateway::frames::preferred(&stream, w.n), "STOP");
}

#[then(
    regex = r#"^the tenant "(\w+)"'s delete of stream "([\w/-]+)" is said to be of unknown outcome$"#
)]
async fn tenant_delete_unknown(w: &mut Mesh, tenant: String, stream: String) {
    // (a client that waits longer than the gateway does for a node)
    let at: Addr = format!("tcp://127.0.0.1:{}", w.gateway_port)
        .parse()
        .unwrap();
    let mut mc = Arc::into_inner(MeshClient::new(vec![at], format!("tok-{tenant}")).unwrap());
    mc.as_mut().unwrap().rpc_timeout = Duration::from_secs(10);
    let c = Control::Delete { stream };
    let e = mc.unwrap().control(0, &c).await.unwrap_err();
    assert!(format!("{e:#}").contains("outcome unknown"), "{e:#}");
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^every node but the one the gateway asks first about stream "([\w/-]+)" still serves its (\d+) batches$"#
)]
async fn others_still_serve(w: &mut Mesh, stream: String, n: usize) {
    let first = icecore_gateway::frames::preferred(&stream, w.n);
    for i in (0..w.n).filter(|&i| i != first) {
        let held = tenant_read(&w.client(), i, &stream).await.unwrap();
        assert_eq!(held.len(), n, "node {i}");
    }
}

#[then(regex = r#"^within (\d+) seconds stream "([\w/-]+)" holds no batch on any node$"#)]
async fn within_holds_nothing(w: &mut Mesh, secs: u64, stream: String) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in 0..w.n {
        loop {
            match tenant_read(&w.client(), i, &stream).await {
                Ok(held) if held.is_empty() => break,
                r if Instant::now() > deadline => panic!("node {i}: {r:?}"),
                _ => tokio::time::sleep(Duration::from_millis(300)).await,
            }
        }
    }
}

#[then(
    regex = r#"^a client's (zstd |)compressed batch to stream "([\w/-]+)" whose block does not decompress is refused by every node, and no node serves stream "([\w/-]+)"$"#
)]
async fn unreadable_compressed_refused(w: &mut Mesh, zstd: String, stream: String, _same: String) {
    let codec = match zstd.is_empty() {
        true => BatchCodec::Lz4,
        false => BatchCodec::Zstd,
    };
    let log = LogId {
        stream: stream.clone(),
        writer: "w".into(),
        epoch: 1,
    };
    let good = Batch::encode_with(codec, &log, 0, &[(1, &b"k"[..], &[7u8; 64][..])]).unwrap();
    // its block (last, after its length) swapped for one of a shorter buffer, the CRC made
    // good again: a producer that is broken, or hostile
    let body = &good[..good.len() - 4];
    let len = |at: usize| u32::from_le_bytes(body[at - 4..at].try_into().unwrap()) as usize;
    let off = (8..body.len())
        .find(|&at| len(at) == body.len() - at)
        .unwrap();
    let mut bad = body[..off].to_vec();
    let short = codec.compress(&[0u8; 8]);
    bad[off - 4..off].copy_from_slice(&(short.len() as u32).to_le_bytes());
    bad.extend_from_slice(&short);
    let crc = crc32c::crc32c(&bad);
    bad.extend_from_slice(&crc.to_le_bytes());
    let bad = Bytes::from(bad);
    for i in 0..w.n {
        let f = w
            .client()
            .call(i, Kind::Append, encode_append(2, &bad))
            .await
            .unwrap();
        let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
        assert_eq!(ack.status, AckStatus::Rejected, "node {i}");
    }
    for i in 0..w.n {
        let held = tenant_read(&w.client(), i, &stream).await.unwrap();
        assert!(held.is_empty(), "node {i}: {held:?}");
    }
}

#[then(
    regex = r#"^a client's batch to stream "([\w/-]+)" (under the last epoch|that names another batch's identity) is refused by every node, and no node serves it$"#
)]
async fn identity_refused(w: &mut Mesh, stream: String, how: String) {
    let last = how == "under the last epoch";
    let log = LogId {
        stream: stream.clone(),
        writer: "w".into(),
        epoch: if last { u64::MAX } else { 1 },
    };
    let b = Batch::encode_keyed(&log, 0, &[(1, &b"k"[..], &[7u8; 64][..])]).unwrap();
    // its header's identity (after the magic, the names, epoch, sequence and count) set to
    // another batch's CRC, its own CRC made good again: a producer that is broken, or hostile
    let b = if last {
        b
    } else {
        let at = 4 + 2 + stream.len() + 2 + 1 + 20;
        let mut f = b[..b.len() - 4].to_vec();
        f[at..at + 4].copy_from_slice(&0x5eed_u32.to_le_bytes());
        let crc = crc32c::crc32c(&f);
        f.extend_from_slice(&crc.to_le_bytes());
        Bytes::from(f)
    };
    for i in 0..w.n {
        let f = w
            .client()
            .call(i, Kind::Append, encode_append(1, &b))
            .await
            .unwrap();
        let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
        assert_eq!(ack.status, AckStatus::Rejected, "node {i}");
    }
    for i in 0..w.n {
        let held = tenant_read(&w.client(), i, &stream).await.unwrap();
        assert!(held.is_empty(), "node {i}: {held:?}");
    }
}

/// A writer the stream has not seen, as a producer that starts: its first batch, one copy.
#[then(regex = r#"^a new writer of stream "([\w/-]+)" is refused by node (\d+)$"#)]
async fn new_writer_refused(w: &mut Mesh, stream: String, i: usize) {
    let log = LogId {
        stream,
        writer: "late".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, &[7u8; 64][..])]).unwrap();
    let f = (w.client().call(i, Kind::Append, encode_append(1, &b)))
        .await
        .unwrap();
    let ack = icecore_cluster::node::parse_frame_ack(&f).unwrap();
    assert_eq!(ack.status, AckStatus::Rejected, "node {i}");
}

#[then(regex = r#"^node (\d+) still serves (\d+) batches of stream "([\w/-]+)"$"#)]
async fn still_serves(w: &mut Mesh, node: usize, n: usize, stream: String) {
    let held = tenant_read(&w.client(), node, &stream).await.unwrap();
    assert_eq!(held.len(), n, "node {node}");
}

/// The writer of `stream`'s batch at `seq`, byte for byte as it sends it (and would send again).
fn batch_of(w: &Mesh, stream: &str, seq: u64) -> (Bytes, u8) {
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    let log = LogId {
        stream: ws.stream.clone(),
        writer: ws.name.clone(),
        epoch: ws.epoch,
    };
    let b = Batch::encode(&log, seq, &[(seq, &payload(&ws.name, seq, ws.size)[..])]).unwrap();
    // (as `Mesh::append` wrote it: of format 2 by a writer begun beside nodes of the previous
    // release)
    let b = if ws.format_2 { format_2(&b) } else { b };
    (b, ws.copies)
}

#[when(regex = r#"^a writer of stream "([\w/-]+)" sends its batch (\d+) with (\d+) cop(?:y|ies)$"#)]
async fn send_one(w: &mut Mesh, stream: String, seq: u64, copies: u8) {
    let i = new_writer(w, 1000, copies);
    w.writers[i].stream = stream.clone();
    let (b, copies) = batch_of(w, &stream, seq);
    w.client().append(0, &b, copies).await.unwrap();
}

/// Batches of the writer's log that land after a later one of it (a late batch, a repair's).
#[when(regex = r#"^the writer of stream "([\w/-]+)" sends its batches (\d+) to (\d+) late$"#)]
async fn send_late(w: &mut Mesh, stream: String, from: u64, to: u64) {
    for seq in from..=to {
        let (b, copies) = batch_of(w, &stream, seq);
        w.client().append(0, &b, copies).await.unwrap();
    }
}

#[then(regex = r#"^a retry of batch (\d+) of stream "([\w/-]+)" is refused by node (\d+)$"#)]
async fn retry_below_floor(w: &mut Mesh, seq: u64, stream: String, i: usize) {
    let (b, copies) = batch_of(w, &stream, seq);
    let r = w.client().append(i, &b, copies).await;
    assert!(r.is_err(), "node {i} took sequence {seq} again: {r:?}");
}

#[then(
    regex = r#"^a (?:retry|repair) of batch (\d+) of stream "([\w/-]+)" is acknowledged by node (\d+)$"#
)]
async fn retry_acknowledged(w: &mut Mesh, seq: u64, stream: String, i: usize) {
    let (b, copies) = batch_of(w, &stream, seq);
    let r = w.client().append(i, &b, copies).await;
    assert!(
        r.is_ok(),
        "node {i} refused sequence {seq}, which it holds: {r:?}"
    );
}

#[then(regex = r#"^node (\d+) serves no batch (\d+) of stream "([\w/-]+)"$"#)]
async fn serves_no(w: &mut Mesh, i: usize, seq: u64, stream: String) {
    let read = tenant_read(&w.client(), i, &stream).await.unwrap();
    assert!(!read.contains(&seq), "node {i} serves {read:?}");
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    assert!(
        w.fetch(i, ws, &[seq]).await.is_empty(),
        "node {i}, by identity"
    );
}

#[then(
    regex = r#"^a retry of a batch of the deleted stream "([\w/-]+)" is refused by every node$"#
)]
async fn retry_refused(w: &mut Mesh, stream: String) {
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    let log = LogId {
        stream: ws.stream.clone(),
        writer: ws.name.clone(),
        epoch: ws.epoch,
    };
    // what the writer sent first, byte for byte, and what it would send next
    for seq in [0, ws.acked] {
        let b = Batch::encode(&log, seq, &[(seq, &payload(&ws.name, seq, ws.size)[..])]).unwrap();
        for i in 0..w.n {
            let e = w.client().append(i, &b, 1).await;
            assert!(e.is_err(), "node {i} took sequence {seq}");
        }
    }
}

#[then(regex = r#"^a client's own delete record for stream "([\w/-]+)" is refused by every node$"#)]
async fn forged_delete_refused(w: &mut Mesh, stream: String) {
    // as a node writes a delete (the floors' stream), with the highest floor there is
    let log = LogId {
        stream: icecore_cluster::store::FLOORS.into(),
        writer: "client".into(),
        epoch: 1,
    };
    let e = icecore_cluster::store::encode_floor(&stream, u64::MAX);
    let b = Batch::encode(&log, 0, &[(0, &e[..])]).unwrap();
    for i in 0..w.n {
        let r = w.client().append(i, &b, 1).await;
        assert!(r.is_err(), "node {i} took a client's delete record: {r:?}");
    }
}

#[when(
    regex = r#"^a writer that starts after the delete appends (\d+) batches of (\d+) bytes to stream "([\w/-]+)" with (\d+) copies$"#
)]
async fn append_after_delete(w: &mut Mesh, n: u64, size: usize, stream: String, copies: u8) {
    let i = new_writer(w, size, copies);
    // an epoch at the delete's floor: the lowest a writer of the new stream can have
    (w.writers[i].epoch, w.writers[i].stream) = (w.floors[&stream], stream);
    w.append(i, n).await;
}

#[then(
    regex = r#"^every node serves exactly the new writer's (\d+) batches of stream "([\w/-]+)"$"#
)]
async fn serves_new(w: &mut Mesh, n: u64, stream: String) {
    for i in 0..w.n {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let got = tenant_read(&w.client(), i, &stream).await.unwrap();
            if got == (0..n).collect::<Vec<_>>() {
                break;
            }
            assert!(Instant::now() < deadline, "node {i}: {got:?}");
            let _ = w.client().control(i, &Control::Repair).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

#[then(regex = r#"^a cursor reads every batch of stream "([\w/*-]+)" from every node$"#)]
async fn cursor_reads_all(w: &mut Mesh, stream: String) {
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    for i in (0..w.n).filter(|&i| w.is_up(i)) {
        let seqs = cursor_seqs(w, i, &stream).await;
        assert_eq!(seqs, (0..ws.acked).collect::<Vec<_>>(), "node {i}");
    }
}

/// Exactly these batches, in this order, read by a cursor from the start.
#[then(regex = r#"^a cursor reads batches (\d+) to (\d+) of stream "([\w/-]+)" from node (\d+)$"#)]
async fn cursor_reads(w: &mut Mesh, from: u64, to: u64, stream: String, i: usize) {
    let seqs = cursor_seqs(w, i, &stream).await;
    assert_eq!(seqs, (from..=to).collect::<Vec<_>>(), "node {i}");
}

/// The first sequences of the batches a cursor of `stream` reads from node `i`, from the start
/// to its end, each checked byte for byte against what its writer sent.
async fn cursor_seqs(w: &Mesh, i: usize, stream: &str) -> Vec<u64> {
    cursor_seqs_from(w, i, stream, vec![]).await
}

/// `cursor_seqs` from a reader's saved position.
async fn cursor_seqs_from(w: &Mesh, i: usize, stream: &str, mut cursor: WireCursor) -> Vec<u64> {
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    let mut seqs = vec![];
    loop {
        let req = Control::ReadCursor {
            stream: stream.to_string(),
            cursor: cursor.clone(),
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        // (says nothing more: the end, as in `tenant_read`)
        let f = match w.client().call(i, Kind::Control, body).await {
            Err(e) if format!("{e:#}").contains("says nothing") => break,
            f => f.unwrap(),
        };
        assert_eq!(f.kind, Kind::Batches);
        if f.body.is_empty() {
            break;
        }
        let mut b = &f.body[..];
        while b.len() >= 4 {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let x = Batch::parse(f.body.slice_ref(&b[4..4 + n])).unwrap();
            b = &b[4 + n..];
            let e = x.events().next().unwrap();
            assert_eq!(
                &e.payload[..],
                &payload(&ws.name, x.id.first_seq, ws.size)[..]
            );
            seqs.push(x.id.first_seq);
            cursor = vec![(x.id.log.writer.clone(), x.id.log.epoch, x.end_seq())];
        }
    }
    seqs
}

#[then(regex = r#"^the oldest batch of stream "([\w/*-]+)" is gone from every node$"#)]
async fn oldest_gone_everywhere(w: &mut Mesh, stream: String) {
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    for i in 0..w.n {
        assert!(w.fetch(i, ws, &[0]).await.is_empty(), "node {i}");
    }
}

// ---------------------------------------------------------------------------
// Recovery (features/recovery.feature)

#[when(regex = r"^the nodes log how far their recovery is every (\d+) ms$")]
async fn log_recovery(w: &mut Mesh, ms: u64) {
    // as an operator sets it, read at the next start
    for i in 0..w.n {
        let p = w.root().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        v["recovery_progress_ms"] = ms.into();
        std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    }
    w.info = true;
}

/// The value of `field` in a line of the node's log (`field=7`, `field="index replay"`).
fn field<'a>(line: &'a str, field: &str) -> Option<&'a str> {
    let rest = &line[line.find(&format!(" {field}="))? + field.len() + 2..];
    Some(match rest.strip_prefix('"') {
        Some(quoted) => quoted.split('"').next()?,
        None => rest.split(' ').next()?,
    })
}

/// The node's log without the colours its lines are written with.
fn plain(log: &str) -> String {
    let mut out = String::new();
    let mut rest = log;
    while let Some(i) = rest.find("\x1b[") {
        out.push_str(&rest[..i]);
        rest = rest[i..].split_once('m').map_or("", |x| x.1);
    }
    out + rest
}

/// The lines of the node's last start in its log.
fn last_start(log: &str) -> Vec<&str> {
    let lines: Vec<&str> = log.lines().collect();
    // (a start's first line of its recovery: the log's segments)
    let first = |l: &&str| l.contains(" recovered ") && field(l, "phase") == Some("log segments");
    let from = lines.iter().rposition(first).unwrap_or(0);
    lines[from..].to_vec()
}

#[then(regex = r"^node (\d+)'s log says how far each phase of its recovery was$")]
async fn recovery_logged(w: &mut Mesh, i: usize) {
    let log = plain(&w.node_log(i));
    let lines = last_start(&log);
    // a line a phase once it is done, with what it took
    for phase in [
        "log segments",
        "index replay",
        "compacted replay",
        "dedup window",
    ] {
        let done =
            (lines.iter()).find(|l| l.contains(" recovered ") && field(l, "phase") == Some(phase));
        let done = done.unwrap_or_else(|| panic!("no line of {phase:?} done:\n{log}"));
        let n = |f: &str| field(done, f).and_then(|v| v.parse::<u64>().ok());
        assert!(n("steps").is_some() && n("ms").is_some(), "{done}");
    }
    // and lines on the way: the phase, how far of how much, and how fast
    let on_the_way: Vec<_> = lines
        .iter()
        .filter(|l| l.contains(" recovering "))
        .collect();
    assert!(!on_the_way.is_empty(), "no line on the way:\n{log}");
    for l in &on_the_way {
        let n = |f: &str| field(l, f).and_then(|v| v.parse::<u64>().ok());
        let (done, total) = (n("done").expect(l), n("total").expect(l));
        assert!(field(l, "phase").is_some() && n("per_s").is_some(), "{l}");
        assert!(done <= total, "{l}");
    }
    // the dedup window's records are all of the log here (written within it): a line of
    // that phase on the way says so
    let held = w.status(i).await.unwrap().batches;
    if let Some(l) = (on_the_way.iter()).find(|l| field(l, "phase") == Some("dedup window")) {
        assert_eq!(field(l, "unit"), Some("records"), "{l}");
        assert!(
            field(l, "total").unwrap().parse::<u64>().unwrap() >= held,
            "{l}"
        );
    }
}

#[when(regex = r"^node (\d+) is killed (\d+) times while it starts$")]
async fn killed_starting(w: &mut Mesh, i: usize, times: u32) {
    w.kill(i);
    for k in 0..times {
        w.start(i);
        // at another point of its start each time: before its log is open, in its replay
        // (the fault's timing, not a wait)
        tokio::time::sleep(Duration::from_millis(3 + 12 * k as u64)).await;
        w.kill(i);
    }
}

#[then(regex = r"^node (\d+)'s last start replayed the index of fewer than (\d+) records$")]
async fn replayed_fewer(w: &mut Mesh, i: usize, n: u64) {
    let log = plain(&w.node_log(i));
    let lines = last_start(&log);
    let replay = |l: &&&str| l.contains(" recovered ") && field(l, "phase") == Some("index replay");
    let line = lines
        .iter()
        .find(replay)
        .unwrap_or_else(|| panic!("no index replay:\n{log}"));
    let steps: u64 = field(line, "steps").unwrap().parse().unwrap();
    let held = w.status(i).await.unwrap().batches;
    assert!(
        steps < n && n < held,
        "{steps} records replayed of {held}: {line}"
    );
}

/// One probe of the node: the status and body, or None while nothing listens.
async fn probe(w: &Mesh, node: usize, path: &str) -> Option<(u16, String)> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let addr = format!("127.0.0.1:{}", w.metrics_port + node as u16);
    let mut s = tokio::net::TcpStream::connect(&addr).await.ok()?;
    let get = format!("GET {path} HTTP/1.0\r\n\r\n");
    s.write_all(get.as_bytes()).await.ok()?;
    let mut answer = String::new();
    s.read_to_string(&mut answer).await.ok()?;
    let status = answer.split(' ').nth(1)?.parse().ok()?;
    Some((status, answer.split("\r\n\r\n").nth(1)?.to_string()))
}

#[when(regex = r"^node (\d+) is killed and started while its probes are watched$")]
async fn watched_start(w: &mut Mesh, i: usize) {
    w.kill(i);
    w.start(i);
    let deadline = Instant::now() + Duration::from_secs(120);
    w.probed.clear();
    loop {
        assert!(
            Instant::now() < deadline,
            "node {i} never served: {}",
            w.node_log(i)
        );
        for path in ["/live", "/health"] {
            if let Some((status, body)) = probe(w, i, path).await {
                w.probed.push((path, status, body));
            }
        }
        if w.probed
            .last()
            .is_some_and(|p| p.0 == "/health" && p.1 == 200)
        {
            let (status, body) = probe(w, i, "/live").await.expect("alive");
            w.probed.push(("/live", status, body));
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    w.wait_ready(i).await;
}

#[then(regex = r"^node (\d+)'s probes said it was alive and recovering, then that it was serving$")]
async fn probes_said(w: &mut Mesh, _i: usize) {
    let said: Vec<String> = (w.probed.iter())
        .map(|(p, s, b)| format!("{p} {s} {}", b.trim()))
        .collect();
    let all = said.join("\n");
    // while it recovers: alive (a liveness probe leaves it be), not serving (no traffic yet),
    // and both say how far it is
    let recovering = |p: &(&str, u16, String)| p.2.starts_with("recovering");
    let live: Vec<_> = (w.probed.iter()).filter(|p| p.0 == "/live").collect();
    let health: Vec<_> = (w.probed.iter()).filter(|p| p.0 == "/health").collect();
    assert!(
        live.iter().all(|p| p.1 == 200),
        "alive from its first answer on:\n{all}"
    );
    assert!(
        live.iter().any(|p| recovering(p)),
        "alive and recovering:\n{all}"
    );
    let unready: Vec<_> = health.iter().filter(|p| p.1 == 503).collect();
    assert!(
        !unready.is_empty() && unready.iter().all(|p| recovering(p)),
        "{all}"
    );
    assert!(
        unready.iter().any(|p| p.2.contains(" of ")),
        "how far it is:\n{all}"
    );
    // then serving, for good: no 503 after the first 200
    let first = health.iter().position(|p| p.1 == 200).expect("served");
    assert!(
        health[first..].iter().all(|p| p.1 == 200 && p.2 == "ok\n"),
        "{all}"
    );
    assert_eq!(
        live.last().map(|p| (p.1, p.2.as_str())),
        Some((200, "ok\n")),
        "{all}"
    );
}

// ---------------------------------------------------------------------------
// Metrics and readers' positions (features/metrics.feature)

/// A node's `/metrics`, as a scraper reads it.
async fn scrape(w: &Mesh, node: usize) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let addr = format!("127.0.0.1:{}", w.metrics_port + node as u16);
    let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").await.unwrap();
    let mut body = String::new();
    s.read_to_string(&mut body).await.unwrap();
    body
}

#[then(
    regex = r"^(\d+) clients that connect to node (\d+)'s metrics port and send nothing are let go within (\d+) seconds, and a scrape is answered meanwhile$"
)]
async fn silent_metrics_clients(w: &mut Mesh, n: usize, node: usize, secs: u64) {
    use tokio::io::AsyncReadExt;
    let addr = format!("127.0.0.1:{}", w.metrics_port + node as u16);
    let mut silent = vec![];
    for _ in 0..n {
        silent.push(tokio::net::TcpStream::connect(&addr).await.unwrap());
    }
    assert!(
        scrape(w, node).await.contains("icecore_build_info"),
        "answered meanwhile"
    );
    let deadline = Duration::from_secs(secs);
    for (i, s) in silent.iter_mut().enumerate() {
        let read = tokio::time::timeout(deadline, s.read(&mut [0u8; 1])).await;
        assert!(
            matches!(read, Ok(Ok(0)) | Ok(Err(_))),
            "client {i} still held: {read:?}"
        );
    }
}

/// The series of a scrape: its lines that are not comments or headers.
fn series_of(m: &str) -> Vec<&str> {
    m.lines().filter(|l| l.starts_with("icecore_")).collect()
}

#[when(
    regex = r#"^(\d+)(?: more)? sessions of (\d+) batches are written under "([\w/]+)" and a reader group commits a position in each through node (\d+)$"#
)]
async fn sessions(w: &mut Mesh, n: usize, batches: u64, prefix: String, node: usize) {
    for _ in 0..n {
        let i = new_writer(w, 500, w.n.min(2) as u8);
        w.writers[i].stream = format!("{prefix}session-{i}");
        w.append(i, batches).await;
        let ws = &w.writers[i];
        let c = Control::Commit {
            group: "ui".into(),
            stream: ws.stream.clone(),
            cursor: vec![(ws.name.clone(), ws.epoch, ws.acked)],
            generation: 0,
        };
        w.client().control(node, &c).await.unwrap();
    }
}

#[then(regex = r#"^node (\d+)'s metrics count (\d+) positions under class "([\w/*-]+)"$"#)]
async fn class_positions(w: &mut Mesh, node: usize, n: usize, class: String) {
    let m = scrape(w, node).await;
    let line = format!("icecore_class_positions{{stream=\"{class}\"}} {n}");
    assert!(
        series_of(&m).contains(&line.as_str()),
        "no {line:?} in\n{m}"
    );
    // and no series of a session's own
    let own: Vec<&str> = (series_of(&m).into_iter())
        .filter(|l| l.contains("session-"))
        .collect();
    assert!(own.is_empty(), "{own:?}");
}

#[then(
    regex = r#"^node (\d+)'s metrics count the cap's cuts under class "([\w/*-]+)" and under no session$"#
)]
async fn class_forced(w: &mut Mesh, node: usize, class: String) {
    let head = format!("icecore_retention_forced_total{{stream=\"{class}\"}} ");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let m = scrape(w, node).await;
        let forced: Vec<&str> = (series_of(&m).into_iter())
            .filter(|l| l.starts_with("icecore_retention_forced_total"))
            .collect();
        if let [line] = forced[..]
            && line.starts_with(&head)
        {
            return;
        }
        assert!(Instant::now() < deadline, "{forced:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// A gauge of node `node`'s metrics.
async fn gauge(w: &Mesh, node: usize, name: &str) -> f64 {
    let m = scrape(w, node).await;
    let line = series_of(&m)
        .into_iter()
        .find(|l| l.starts_with(&format!("{name} ")));
    let line = line.unwrap_or_else(|| panic!("node {node} has no {name}:\n{m}"));
    line[name.len() + 1..].parse().unwrap()
}

/// `icecore_control_stopped`: this node's part of the control plane stopped for good.
#[then(
    regex = r"^within (\d+) seconds the metrics of node (\d+) say its control plane (stopped|runs)$"
)]
async fn control_stopped(w: &mut Mesh, secs: u64, i: usize, what: String) {
    let want = if what == "stopped" { 1.0 } else { 0.0 };
    let end = Instant::now() + Duration::from_secs(secs);
    while gauge(w, i, "icecore_control_stopped").await != want {
        assert!(Instant::now() < end, "node {i}: {}", w.node_log(i));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(regex = r#"^node (\d+)'s /health answers (\d+)(?: "([^"]*)")? and its /live (\d+)$"#)]
async fn health_and_live(w: &mut Mesh, i: usize, health: u16, said: String, live: u16) {
    let (code, body) = probe(w, i, "/health").await.expect("/health answers");
    assert_eq!(code, health, "{body}");
    assert!(said.is_empty() || body.trim() == said, "{body}");
    assert_eq!(probe(w, i, "/live").await.expect("/live answers").0, live);
}

#[then(
    regex = r"^the metrics of (every node|node (\d+)) say (?:(a|no) leader of the control plane is known and )?its copy is (confirmed within|older than) the lease$"
)]
async fn control_gauges(w: &mut Mesh, _all: String, node: String, leader: String, age: String) {
    let nodes = node.parse().map_or(0..w.n, |i: usize| i..i + 1);
    // (a node asks every quarter of a lease; an election takes a second or two)
    let deadline = Instant::now() + Duration::from_secs(20);
    for node in nodes {
        loop {
            let known = gauge(w, node, "icecore_control_leader_known").await == 1.0;
            let fresh = gauge(w, node, "icecore_control_confirm_age_seconds").await < 10.0;
            // (a node cut off that led may go on naming itself: its leader is not asked then)
            let leader = leader.is_empty() || known == (leader == "a");
            if leader && fresh == (age == "confirmed within") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {node}: leader {known}, fresh {fresh}"
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

#[then(regex = r"^the metrics of every node say its control plane waits for no commit$")]
async fn control_commit_wait(w: &mut Mesh) {
    // (a commit under way is waited for a moment: none is, once the node is at rest)
    let deadline = Instant::now() + Duration::from_secs(15);
    for node in 0..w.n {
        while gauge(w, node, "icecore_control_commit_wait_seconds").await > 0.0 {
            assert!(Instant::now() < deadline, "node {node}");
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

#[then(regex = r"^the number of series in node (\d+)'s metrics is noted$")]
async fn note_series(w: &mut Mesh, node: usize) {
    w.noted = series_of(&scrape(w, node).await).len();
}

#[then(regex = r"^node (\d+)'s metrics have as many series as noted$")]
async fn same_series(w: &mut Mesh, node: usize) {
    let m = scrape(w, node).await;
    assert_eq!(series_of(&m).len(), w.noted, "{m}");
}

#[then(
    regex = r#"^node (\d+)'s metrics count the tenant's appends under "([\w/]+)" and name no token$"#
)]
async fn token_series(w: &mut Mesh, node: usize, prefix: String) {
    let m = scrape(w, node).await;
    let head = format!("icecore_token_appends_total{{token=\"{prefix}\"}} ");
    let n: u64 = (series_of(&m).iter())
        .find_map(|l| l.strip_prefix(head.as_str()))
        .unwrap_or_else(|| panic!("no {head:?} in\n{m}"))
        .parse()
        .unwrap();
    assert!(n > 0, "{m}");
    for secret in ["tok-", "peers-only"] {
        assert!(!m.contains(secret), "a token in\n{m}");
    }
}

#[then(
    regex = r#"^within (\d+) seconds no node holds a position of the reader group in a stream under "([\w/]+)"$"#
)]
async fn positions_expire(w: &mut Mesh, secs: u64, prefix: String) {
    let streams: Vec<String> = (w.writers.iter())
        .filter(|x| x.stream.starts_with(&prefix))
        .map(|x| x.stream.clone())
        .collect();
    assert!(!streams.is_empty());
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let mut held = vec![];
        for i in 0..w.n {
            for stream in &streams {
                let q = Control::Position {
                    group: "ui".into(),
                    stream: stream.clone(),
                };
                match w.client().control(i, &q).await {
                    Ok(ControlResp::Cursor { cursor: None, .. }) => {}
                    r => held.push((i, stream.clone(), format!("{r:?}"))),
                }
            }
        }
        if held.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "still held: {held:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

// ---------------------------------------------------------------------------
// A tenant's append rate (features/limits.feature)

#[when(
    regex = r#"^the tenant "(\w+)" appends (\d+) batches of (\d+) bytes to stream "([\w/-]+)" through node (\d+), (one at a time|all at once)$"#
)]
async fn tenant_appends_through(
    w: &mut Mesh,
    tenant: String,
    n: u64,
    size: usize,
    stream: String,
    node: usize,
    how: String,
) {
    let mc = w.tenants[&tenant].clone();
    let start = Instant::now();
    let one = |seq: u64| {
        let (mc, b) = (mc.clone(), tenant_batch(&stream, seq, size));
        async move { mc.append(node, &b, 2).await }
    };
    if how == "one at a time" {
        for seq in 0..n {
            one(seq)
                .await
                .unwrap_or_else(|e| panic!("append {seq}: {e}"));
        }
    } else {
        // (an append refused for the rate is retried by the client, here and on the other nodes)
        let all = (0..n).map(|seq| tokio::spawn(one(seq)));
        for (seq, r) in all.collect::<Vec<_>>().into_iter().enumerate() {
            r.await
                .unwrap()
                .unwrap_or_else(|e| panic!("append {seq}: {e}"));
        }
    }
    w.took = start.elapsed();
}

#[when(
    regex = r#"^(\d+) writers append batches of (\d+) KiB under "([\w/]+)" through node (\d+) for (\d+) seconds, beside one writer of (\d+) bytes under "([\w/]+)"$"#
)]
#[allow(clippy::too_many_arguments)]
async fn neighbours_append(
    w: &mut Mesh,
    many: u64,
    kib: usize,
    theirs: String,
    node: usize,
    secs: u64,
    size: usize,
    its: String,
) {
    // each appends back to back, one in flight, until the time is up: `secs` from when the
    // many are under way (a loaded machine takes longer to get them going than to measure)
    let end = Arc::new(std::sync::OnceLock::<Instant>::new());
    let acks = Arc::new(AtomicU64::new(0));
    let (counted, ends) = (acks.clone(), end.clone());
    let writer = move |mc: Arc<MeshClient>, stream: String, size: usize| {
        let (acks, end) = (counted.clone(), ends.clone());
        async move {
            let log = LogId {
                stream,
                writer: "w".into(),
                epoch: 1,
            };
            let (bytes, mut waits) = (vec![7u8; size], vec![]);
            for seq in 0.. {
                let b = Batch::encode(&log, seq, &[(seq, &bytes[..])]).unwrap();
                let (t, before) = (Instant::now(), acks.load(Ordering::Acquire));
                (mc.append(node, &b, 1).await).unwrap_or_else(|e| panic!("{log:?} {seq}: {e}"));
                // (and the others' acknowledgements meanwhile: its own is counted after)
                waits.push((t.elapsed(), acks.load(Ordering::Acquire) - before));
                acks.fetch_add(1, Ordering::Release);
                if end.get().is_some_and(|&e| Instant::now() >= e) {
                    break;
                }
            }
            waits
        }
    };
    // (each has a connection of its own, as the one has: what each waits for is the node, not
    // the others' requests on the way there. Over one connection the many's 16 MiB queued on
    // it, and their waits were that queue's whatever the node did: the check held with the
    // node's turns off, and with them on missed by a hair under CI's load)
    let big: Vec<_> = (0..many)
        .map(|i| {
            let own = MeshClient::new(w.addrs.clone(), w.token.clone()).unwrap();
            tokio::spawn(writer(own, format!("{theirs}{i}"), kib << 10))
        })
        .collect();
    // (the one has a thread of its own too)
    let (addrs, token) = (w.addrs.clone(), w.token.clone());
    let small = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // the many are under way first: as many acknowledgements as there are of them
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let n = acks.load(Ordering::Acquire);
                if n >= many {
                    break;
                }
                if Instant::now() > deadline {
                    let _ = end.set(Instant::now()); // (the many stop: the step fails, not hangs)
                    panic!("the many have {n} acknowledgements of {many} after 60 s");
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = end.set(Instant::now() + Duration::from_secs(secs));
            let alone = MeshClient::new(addrs, token).unwrap();
            writer(alone, format!("{its}0"), size).await
        })
    });
    let mut all = vec![];
    for t in big {
        all.extend(t.await.unwrap().into_iter().map(|w| w.0));
    }
    // (its panic again here, so the step says what it was, not `Any { .. }`)
    let small = tokio::task::spawn_blocking(|| small.join())
        .await
        .unwrap()
        .unwrap_or_else(|p| std::panic::resume_unwind(p));
    let median = |mut v: Vec<Duration>| {
        v.sort();
        v[v.len() / 2]
    };
    let mut meanwhile: Vec<u64> = small.iter().map(|w| w.1).collect();
    meanwhile.sort();
    w.waits = (median(all), median(small.iter().map(|w| w.0).collect()));
    w.meanwhile = (many, meanwhile[meanwhile.len() / 2]);
}

/// The one's appends do not wait for the many's backlog: while one of them waited (the median),
/// fewer of the many's appends were acknowledged than the many are writers, each with one in
/// flight. Counted, not timed: on a runner short of CPU every wait is longer, the one's most
/// (its thread's turn), and a ratio of waits missed on CI with the turns on. On a disk
/// (`@disk`): two loaded cores, 20 to 30 with the turns on, 254 to 2,730 with them off
/// (`QUANTUM` = 2^40), the one behind the whole backlog and more.
#[then(
    regex = r#"^the writer under "[\w/]+" was acknowledged ahead of the backlog of the writers under "[\w/]+"$"#
)]
async fn ahead_of_the_backlog(w: &mut Mesh) {
    let ((writers, meanwhile), (many, one)) = (w.meanwhile, w.waits);
    assert!(
        meanwhile < writers,
        "{meanwhile} of the {writers} writers' appends acknowledged while the one waited \
         (it waited {one:?}, they {many:?})"
    );
}

#[then(regex = r"^that took at least (\d+) ms$")]
async fn took_at_least(w: &mut Mesh, ms: u128) {
    assert!(w.took.as_millis() >= ms, "{:?}", w.took);
}

/// A per-token counter of a node's metrics.
async fn token_counter(w: &Mesh, node: usize, what: &str, token: &str) -> u64 {
    let m = scrape(w, node).await;
    let head = format!("icecore_token_{what}{{token=\"{token}\"}} ");
    let v = series_of(&m)
        .into_iter()
        .find_map(|l| l.strip_prefix(head.as_str()));
    v.unwrap_or_else(|| panic!("no {head:?} in\n{m}"))
        .parse()
        .unwrap()
}

#[then(
    regex = r#"^node (\d+)'s metrics count appends under "([\w/*]+)" that (waited for|were refused for|neither waited for nor were refused for) (?:its|a) rate$"#
)]
async fn rate_counters(w: &mut Mesh, node: usize, token: String, what: String) {
    let waited = token_counter(w, node, "rate_wait_microseconds_total", &token).await;
    let refused = token_counter(w, node, "over_rate_total", &token).await;
    match what.as_str() {
        "waited for" => assert!(waited > 0),
        "were refused for" => assert!(refused > 0),
        _ => assert_eq!((waited, refused), (0, 0)),
    }
}

// ---------------------------------------------------------------------------
// TLS (features/tls.feature)

/// A CA that issues the nodes' certificate (for 127.0.0.1 and localhost).
struct Ca {
    cert: rcgen::Certificate,
    key: rcgen::KeyPair,
}

impl Ca {
    fn new() -> Ca {
        let mut p = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        p.distinguished_name
            .push(rcgen::DnType::CommonName, "acceptance");
        let key = rcgen::KeyPair::generate().unwrap();
        Ca {
            cert: p.self_signed(&key).unwrap(),
            key,
        }
    }

    /// (certificate, key), as PEM.
    fn issue(&self) -> (String, String) {
        let names = vec!["localhost".to_string(), "127.0.0.1".to_string()];
        let p = rcgen::CertificateParams::new(names).unwrap();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = p.signed_by(&key, &self.cert, &self.key).unwrap();
        (cert.pem(), key.serialize_pem())
    }
}

/// Replaces the nodes' certificate and key, each file at once (a rename), the key first.
fn write_pair(dir: &Path, (cert, key): &(String, String)) {
    for (name, pem) in [("node.key", key), ("node.pem", cert)] {
        std::fs::write(dir.join("tmp"), pem).unwrap();
        std::fs::rename(dir.join("tmp"), dir.join(name)).unwrap();
    }
}

/// The certificate node `i` serves to a client that trusts the cluster's CA (DER).
async fn served_cert(w: &Mesh, i: usize) -> Vec<u8> {
    use tokio_rustls::rustls;
    use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
    let mut roots = rustls::RootCertStore::empty();
    let ca = w.ca.as_ref().unwrap().cert.pem();
    roots
        .add(CertificateDer::from_pem_slice(ca.as_bytes()).unwrap())
        .unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let addr = w.addrs[i].to_string();
    let s = tokio::net::TcpStream::connect(addr.trim_start_matches("tls://"))
        .await
        .unwrap();
    let name = ServerName::try_from("localhost").unwrap();
    let c = tokio_rustls::TlsConnector::from(Arc::new(cfg));
    let s = c.connect(name, s).await.unwrap();
    s.get_ref().1.peer_certificates().unwrap()[0].to_vec()
}

#[then(regex = r"^a client that does not speak TLS gets no answer from any node$")]
async fn plain_refused(w: &mut Mesh) {
    let plain: Vec<Addr> = (w.addrs.iter())
        .map(|a| a.to_string().replace("tls://", "tcp://").parse().unwrap())
        .collect();
    let mut mc = Arc::into_inner(MeshClient::new(plain, w.token.clone()).unwrap()).unwrap();
    mc.rpc_timeout = Duration::from_millis(1000);
    for i in 0..w.n {
        let r = mc.control(i, &Control::Status).await;
        assert!(r.is_err(), "node {i} answered a plain client: {r:?}");
    }
}

#[when(regex = r"^the nodes' certificate is replaced on disk$")]
async fn replace_cert(w: &mut Mesh) {
    let before = served_cert(w, 0).await;
    let pair = w.ca.as_ref().unwrap().issue();
    tokio::time::sleep(Duration::from_millis(20)).await; // (a later modification time)
    write_pair(w.dir.as_ref().unwrap().path(), &pair);
    w.old_cert = before;
}

#[then(regex = r"^every node serves the new certificate to its next connection$")]
async fn new_cert_served(w: &mut Mesh) {
    use tokio_rustls::rustls::pki_types::{CertificateDer, pem::PemObject};
    let dir = w.dir.as_ref().unwrap().path();
    let pem = std::fs::read(dir.join("node.pem")).unwrap();
    let new = CertificateDer::from_pem_slice(&pem).unwrap().to_vec();
    assert_ne!(new, w.old_cert);
    for i in 0..w.n {
        assert_eq!(served_cert(w, i).await, new, "node {i}");
    }
}

// ---------------------------------------------------------------------------
// Events larger than a batch, through the SDK (features/large.feature)

/// The bytes of the `i`th large event of a scenario.
fn large_event(i: usize, n: usize) -> Vec<u8> {
    (0..n).map(|j| (i * 31 + j / 4093) as u8).collect()
}

fn sdk(w: &Mesh) -> icecore_client::Client {
    let nodes: Vec<String> = w.addrs.iter().map(|a| a.to_string()).collect();
    icecore_client::Client::connect(&nodes, &w.token).unwrap()
}

#[when(
    regex = r#"^the SDK sends events of ([\d, ]+) KiB to stream "([\w/-]+)" as a chunked producer( that compresses its batches with zstd)?$"#
)]
async fn sdk_sends(w: &mut Mesh, sizes: String, stream: String, zstd: String) {
    w.large = (sizes.split(", ").map(|s| s.parse::<usize>().unwrap() << 10)).collect();
    let mut p = sdk(w).producer(&stream, "sdk-writer");
    match zstd.is_empty() {
        // (as sent: a megabyte a batch on the wire and on disk, so a reader's poll ends
        // mid-stream)
        true => p.set_compression(false),
        false => p.set_batch_codec(BatchCodec::Zstd),
    }
    p.set_chunked(true);
    for (i, &n) in w.large.iter().enumerate() {
        p.send(
            i as u64,
            format!("event-{i}").as_bytes(),
            &large_event(i, n),
        );
    }
    p.sync().await.unwrap();
}

/// The SDK, or with `tenant` the tenant's SDK through the gateway (its frames door).
fn sdk_of(w: &Mesh, tenant: &str) -> icecore_client::Client {
    match tenant {
        "" => sdk(w),
        t => {
            let at = format!("tcp://127.0.0.1:{}", w.gateway_port);
            icecore_client::Client::connect(&[at], &format!("tok-{t}")).unwrap()
        }
    }
}

#[when(regex = r#"^the SDK(?: of tenant "(\w+)")? puts key (\d+) = (\d+) to stream "([\w/-]+)"$"#)]
async fn sdk_puts(w: &mut Mesh, tenant: String, k: u8, v: u8, stream: String) {
    let mut p = sdk_of(w, &tenant).producer(&stream, "sdk-putter");
    p.put(1, &[k], &[v]);
    p.sync().await.unwrap();
}

#[then(regex = r#"^the SDK is refused a put of key (\d+) = (\d+) to stream "([\w/-]+)"$"#)]
async fn sdk_put_refused(w: &mut Mesh, k: u8, v: u8, stream: String) {
    let mut p = sdk(w).producer(&stream, "sdk-putter-2");
    p.put(1, &[k], &[v]);
    assert!(p.sync().await.is_err(), "key {k} = {v} was taken");
}

#[then(
    regex = r#"^asking node (\d+) for the newest values of stream "([\w/-]+)" is answered "([^"]+)"$"#
)]
async fn latest_answered(w: &mut Mesh, i: usize, stream: String, said: String) {
    let e = w
        .client()
        .control(i, &Control::Latest { stream })
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains(&said), "{e:#}");
}

#[then(
    regex = r#"^the SDK(?: of tenant "(\w+)")? reads the newest values of stream "([\w/-]+)" as (.+)$"#
)]
async fn sdk_newest(w: &mut Mesh, tenant: String, stream: String, want: String) {
    let want: Vec<(Vec<u8>, Vec<u8>)> = (want.split(", "))
        .filter(|kv| *kv != "nothing")
        .map(|kv| {
            let (k, v) = kv.split_once(" = ").unwrap();
            (vec![k.parse().unwrap()], vec![v.parse().unwrap()])
        })
        .collect();
    let got: Vec<(Vec<u8>, Vec<u8>)> = (sdk_of(w, &tenant).latest(&stream).await.unwrap())
        .into_iter()
        .map(|(k, v)| (k, v.to_vec()))
        .collect();
    assert_eq!(got, want);
}

/// Every event a chunked reader gets from `cursor` on, and where it then stands.
async fn sdk_read(
    w: &Mesh,
    stream: &str,
    cursor: icecore_client::Cursor,
    polls: Option<usize>,
) -> (Vec<Vec<u8>>, icecore_client::Cursor) {
    let mut c = sdk(w).consumer_at(stream, cursor);
    c.set_chunked(true);
    let mut out = vec![];
    for _ in 0..polls.unwrap_or(usize::MAX) {
        let evs = c.poll(1 << 20).await.unwrap();
        if evs.is_empty() && polls.is_none() {
            break;
        }
        out.extend(evs.into_iter().map(|e| e.payload.to_vec()));
    }
    (out, c.cursor().clone())
}

#[then(
    regex = r#"^a chunked SDK reader reads those events from stream "([\w/-]+)", byte for byte$"#
)]
async fn sdk_reads_all(w: &mut Mesh, stream: String) {
    let (got, _) = sdk_read(w, &stream, Default::default(), None).await;
    assert_eq!(got.len(), w.large.len());
    for (i, e) in got.iter().enumerate() {
        assert!(
            *e == large_event(i, w.large[i]),
            "event {i}: {} bytes",
            e.len()
        );
    }
}

#[then(
    regex = r#"^a chunked SDK reader that stops after its first poll and resumes from its position reads every event of stream "([\w/-]+)" once$"#
)]
async fn sdk_resumes(w: &mut Mesh, stream: String) {
    // the first poll ends with the first event; by then the reader holds the next one's first
    // chunk (they share a batch), and its position is that event's start
    let (some, at) = sdk_read(w, &stream, Default::default(), Some(1)).await;
    assert_eq!(some.len(), 1, "the first event, and no other yet");
    let (rest, _) = sdk_read(w, &stream, at, None).await;
    let got = [some, rest].concat();
    assert_eq!(got.len(), w.large.len());
    for (i, e) in got.iter().enumerate() {
        assert!(
            *e == large_event(i, w.large[i]),
            "event {i}: {} bytes",
            e.len()
        );
    }
}

/// What a producer was told of a batch.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Told {
    Acked,
    Refused,
    Unknown,
}

/// The `popped` oldest of `flying` as a call that popped them says: the last its error, unless
/// the error is `still_in_flight` (that one is still in flight), and the others acked.
fn took(
    told: &mut Vec<(u64, Told)>,
    flying: &mut std::collections::VecDeque<u64>,
    r: &icecore_client::Result<()>,
    popped: usize,
) {
    let failed = r.as_ref().err().filter(|e| !e.still_in_flight());
    for k in 0..popped {
        let e = flying.pop_front().unwrap();
        let t = match failed {
            Some(f) if k + 1 == popped && f.append_refused() => Told::Refused,
            Some(f) if k + 1 == popped && f.outcome_unknown() => Told::Unknown,
            Some(f) if k + 1 == popped => panic!("event {e}: {f:#}"),
            _ => Told::Acked,
        };
        told.push((e, t));
    }
}

/// A producer of one event a batch, the operator revoking its key while it sends: it reads
/// what it is told of each batch off `flush` and `sync`, which take outcomes oldest first (a
/// call that pops `k` batches and errs told the `k`th that error and the others acked; one
/// whose error is `still_in_flight` popped only acked ones).
#[when(
    regex = r#"^key "(\w+)" sends events( with dedup ids)? to stream "([\w/-]+)" through the SDK, one a batch, while the operator revokes it from tenant "(\w+)"$"#
)]
async fn sdk_sends_while_revoked(
    w: &mut Mesh,
    key: String,
    ids: String,
    stream: String,
    tenant: String,
) {
    let id = |i: u64| match ids.is_empty() {
        true => vec![],
        false => format!("id-{i:08}").into_bytes(),
    };
    let nodes: Vec<String> = w.addrs.iter().map(|a| a.to_string()).collect();
    let mut client = icecore_client::Client::connect(&nodes, &w.keys[&key]).unwrap();
    client.set_append_deadline(Duration::from_secs(5)).unwrap();
    let mut p = client.producer(&stream, "feed");
    let (started_tx, started) = tokio::sync::oneshot::channel();
    let send = async move {
        let (mut told, mut flying) = (vec![], std::collections::VecDeque::new());
        let (mut started_tx, t0) = (Some(started_tx), Instant::now());
        let (mut i, mut buffered, mut refused_at) = (0u64, false, None);
        // (until well past the revocation: 1,000 events past the first told refused, whatever
        // the machine's speed; a revocation never told fails the step)
        while refused_at.is_none_or(|r| i < r + 1000) {
            assert!(
                t0.elapsed() < Duration::from_secs(120),
                "no event told refused in 120 s: {i} sent"
            );
            if i == 2000 {
                let _ = started_tx.take().map(|t| t.send(()));
            }
            if !buffered {
                p.send(i, &id(i), format!("event-{i:08}").as_bytes());
                buffered = true;
            }
            let before = p.in_flight();
            let r = p.flush().await;
            // (a flush that errs sent nothing: the event waits for the next)
            if r.is_ok() {
                flying.push_back(i);
                i += 1;
                buffered = false;
            }
            let sent = usize::from(r.is_ok());
            took(&mut told, &mut flying, &r, before + sent - p.in_flight());
            // (a call's refusal is the last it told)
            if refused_at.is_none() && told.last().is_some_and(|t| t.1 == Told::Refused) {
                refused_at = Some(i);
            }
        }
        // (the last event sent, then what is in flight drained: a sync sends nothing new; a
        // drain that never ends fails the step, not the job's timeout)
        let give_up = Instant::now() + Duration::from_secs(60);
        let hung = |p: &icecore_client::Producer, told: usize, r: &icecore_client::Result<()>| {
            assert!(
                Instant::now() < give_up,
                "the producer did not drain in 60 s: {} in flight, {told} told, last {r:?}",
                p.in_flight(),
            )
        };
        while buffered {
            let before = p.in_flight();
            let r = p.flush().await;
            hung(&p, told.len(), &r);
            if r.is_ok() {
                flying.push_back(i);
                buffered = false;
            }
            let sent = usize::from(r.is_ok());
            took(&mut told, &mut flying, &r, before + sent - p.in_flight());
        }
        while p.in_flight() > 0 {
            let before = p.in_flight();
            let r = p.sync().await;
            hung(&p, told.len(), &r);
            if r.as_ref().is_err_and(|e| e.still_in_flight()) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            took(&mut told, &mut flying, &r, before - p.in_flight());
        }
        told
    };
    let revoke = async {
        let _ = started.await;
        let (ok, said) =
            operator(w, &["key", "--tenant", &tenant, "--key", &key, "--revoke"]).await;
        assert!(ok, "{said}");
    };
    let (told, ()) = tokio::join!(send, revoke);
    w.told = told;
}

#[then(
    regex = r#"^every event it was told acked is read once from stream "([\w/-]+)", in order, and it was told the others refused or of an outcome unknown, some refused$"#
)]
async fn told_and_read(w: &mut Mesh, stream: String) {
    let acked: Vec<u64> = (w.told.iter())
        .filter(|(_, t)| *t == Told::Acked)
        .map(|(e, _)| *e)
        .collect();
    let refused = w.told.iter().filter(|(_, t)| *t == Told::Refused).count();
    assert!(
        acked.len() >= 2000 && refused > 0,
        "{} acked, {refused} refused of {}",
        acked.len(),
        w.told.len()
    );
    let mut c = sdk(w).consumer_at(&stream, Default::default());
    let mut read = vec![];
    loop {
        let evs = c.poll(4 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        read.extend(
            evs.into_iter()
                .map(|e| String::from_utf8(e.payload.to_vec()).unwrap()),
        );
    }
    let want: Vec<String> = acked.iter().map(|i| format!("event-{i:08}")).collect();
    // (every acked event once, in order; an event told refused or unknown may be read too:
    // unknown, its batch may be stored; refused, one an application sent again)
    // (counted once, not each event against all read: quadratic took 39 min of CI on ~50,000)
    let times = times_read(&read);
    let at: Vec<usize> = want
        .iter()
        .map(|e| times.get(e).copied().unwrap_or(0))
        .collect();
    assert!(
        at.iter().all(|n| *n == 1),
        "acked events read other than once: {:?}",
        want.iter()
            .zip(&at)
            .filter(|(_, n)| **n != 1)
            .take(5)
            .collect::<Vec<_>>()
    );
    let wanted: std::collections::HashSet<&String> = want.iter().collect();
    let order: Vec<&String> = read.iter().filter(|r| wanted.contains(r)).collect();
    assert!(
        order.windows(2).all(|p| p[0] < p[1]),
        "acked events out of order"
    );
}

/// How many times each payload was read.
fn times_read(read: &[String]) -> std::collections::HashMap<&String, usize> {
    let mut n = std::collections::HashMap::new();
    read.iter().for_each(|r| *n.entry(r).or_default() += 1);
    n
}

/// The application's resend of what it was told refused: the same events under the
/// same dedup ids, one a batch, by a producer of the same writer with another key (a newer
/// epoch).
#[when(
    regex = r#"^key "(\w+)" sends the events told refused to stream "([\w/-]+)" again under their dedup ids$"#
)]
async fn sdk_resends_refused(w: &mut Mesh, key: String, stream: String) {
    let nodes: Vec<String> = w.addrs.iter().map(|a| a.to_string()).collect();
    let client = icecore_client::Client::connect(&nodes, &w.keys[&key]).unwrap();
    let mut p = client.producer(&stream, "feed");
    let refused = w.told.iter().filter(|(_, t)| *t == Told::Refused).count();
    assert!(refused > 0, "none of {} refused", w.told.len());
    // (a resend that never settles fails the step, not the job's timeout)
    let resent = std::cell::Cell::new(0);
    let resend = async {
        for (i, t) in &mut w.told {
            if *t == Told::Refused {
                p.send(
                    *i,
                    format!("id-{i:08}").as_bytes(),
                    format!("event-{i:08}").as_bytes(),
                );
                p.flush().await.unwrap();
                *t = Told::Acked;
                resent.set(resent.get() + 1);
            }
        }
        p.sync().await.unwrap();
    };
    let sent = tokio::time::timeout(Duration::from_secs(300), resend).await;
    sent.unwrap_or_else(|_| {
        panic!(
            "{} of the {refused} refused events resent in 300 s",
            resent.get()
        )
    });
}

#[then(
    regex = r#"^every event it was told acked or sent again is read once from stream "([\w/-]+)"$"#
)]
async fn acked_or_resent_read_once(w: &mut Mesh, stream: String) {
    let mut c = sdk(w).consumer_at(&stream, Default::default());
    let mut read = vec![];
    loop {
        let evs = c.poll(4 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        read.extend(
            evs.into_iter()
                .map(|e| String::from_utf8(e.payload.to_vec()).unwrap()),
        );
    }
    let want: Vec<String> = (w.told.iter())
        .filter(|(_, t)| *t == Told::Acked)
        .map(|(i, _)| format!("event-{i:08}"))
        .collect();
    let times = times_read(&read);
    let at: Vec<(&String, usize)> = (want.iter())
        .map(|e| (e, times.get(e).copied().unwrap_or(0)))
        .filter(|(_, n)| *n != 1)
        .collect();
    assert!(
        at.is_empty(),
        "{} events read other than once: {:?}",
        at.len(),
        &at[..at.len().min(5)]
    );
}

/// A feed handler's way: each event its own batch, flushed as it comes.
#[when(
    regex = r#"^the SDK sends (\d+) events to stream "([\w/-]+)", one a batch, and node (\d+) is killed once (\d+) are sent$"#
)]
async fn sdk_sends_one_a_batch(w: &mut Mesh, n: usize, stream: String, node: usize, at: usize) {
    let mut p = sdk(w).producer(&stream, "feed");
    for i in 0..n {
        if i == at {
            w.kill(node);
        }
        p.send(i as u64, &[], format!("event-{i:08}").as_bytes());
        p.flush().await.unwrap();
        w.most_in_flight = w.most_in_flight.max(p.in_flight());
    }
    p.sync().await.unwrap();
}

#[then(regex = r"^the producer had more than (\d+) batches in flight at once$")]
async fn most_in_flight(w: &mut Mesh, n: usize) {
    assert!(w.most_in_flight > n, "{}", w.most_in_flight);
}

#[then(
    regex = r#"^an SDK reader of stream "([\w/-]+)" reads its (\d+) events once each, in order$"#
)]
async fn sdk_reads_in_order(w: &mut Mesh, stream: String, n: usize) {
    let mut c = sdk(w).consumer_at(&stream, Default::default());
    let mut got = vec![];
    loop {
        let evs = c.poll(4 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs.into_iter().map(|e| e.payload));
    }
    let want: Vec<Vec<u8>> = (0..n)
        .map(|i| format!("event-{i:08}").into_bytes())
        .collect();
    assert_eq!(got.len(), n);
    assert!(
        got.iter().zip(&want).all(|(g, w)| g[..] == w[..]),
        "out of order"
    );
}

#[then(
    regex = r#"^a reader that is not chunked sees more than (\d+) events in stream "([\w/-]+)"$"#
)]
async fn raw_reader(w: &mut Mesh, n: usize, stream: String) {
    let mut c = sdk(w).consumer_at(&stream, Default::default());
    let mut seen = 0;
    loop {
        let evs = c.poll(4 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        seen += evs.len();
    }
    assert!(seen > n, "{seen}");
}

// Appendable messages, through the SDK (features/messages.feature)

#[cfg(feature = "agents")]
#[when(regex = r#"^the SDK begins message "(\w+)" in stream "([\w/-]+)" and appends (\d+) parts$"#)]
async fn message_begins(w: &mut Mesh, name: String, stream: String, n: usize) {
    let mut p = sdk(w).producer(&stream, "sdk-writer");
    p.set_chunked(true);
    w.message = (0..=n)
        .map(|i| format!("{name} part {i}; ").into_bytes())
        .collect();
    p.begin(0, &w.message[0]);
    for (i, part) in w.message.iter().enumerate().skip(1) {
        p.append(i as u64, part);
        p.sync().await.unwrap(); // (each part a batch of its own, as tokens come)
    }
    p.sync().await.unwrap();
    w.producer = Some(p);
}

#[cfg(feature = "agents")]
#[when(
    regex = r"^the SDK (appends (\d+) parts to its message and commits|aborts) it(?:s message)?$"
)]
async fn message_ends(w: &mut Mesh, what: String, n: String) {
    let mut p = w.producer.take().unwrap();
    let at = w.message.len();
    if what == "aborts" {
        p.abort(at as u64);
    } else {
        for i in at..at + n.parse::<usize>().unwrap() {
            w.message.push(format!("more part {i}; ").into_bytes());
            p.append(i as u64, &w.message[i]);
            p.sync().await.unwrap();
        }
        p.commit(99, b"");
    }
    p.send(100, &[], b"after");
    p.sync().await.unwrap();
}

#[then(
    regex = r#"^a whole SDK reader sees (nothing|the message once) in stream "([\w/-]+)"(, with event "after")?$"#
)]
async fn message_whole(w: &mut Mesh, what: String, stream: String, after: String) {
    let (got, _) = sdk_read(w, &stream, Default::default(), None).await;
    let mut want = vec![];
    if what != "nothing" {
        want.push(w.message.concat());
    }
    if !after.is_empty() {
        want.push(b"after".to_vec());
    }
    assert_eq!(got, want);
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^a delta SDK reader sees the message's parts in stream "([\w/-]+)", (open|committed|aborted)$"#
)]
async fn message_deltas(w: &mut Mesh, stream: String, end: String) {
    use icecore_wire::chunks::{ABORT, FIRST, LAST, MIDDLE, WHOLE};
    let mut c = sdk(w).consumer_at(&stream, Default::default());
    c.set_deltas(true);
    let mut got = vec![];
    loop {
        let evs = c.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs.into_iter().map(|e| (e.seq, e.payload.to_vec())));
    }
    let mut want: Vec<(u64, Vec<u8>)> = (w.message.iter().enumerate())
        .map(|(i, p)| {
            (
                0,
                [vec![if i == 0 { FIRST } else { MIDDLE }], p.clone()].concat(),
            )
        })
        .collect();
    let after = (w.message.len() + 1) as u64;
    match &end[..] {
        "committed" => want.push((0, vec![LAST])),
        "aborted" => want.push((0, vec![ABORT])),
        _ => {}
    }
    if end != "open" {
        want.push((after, [&[WHOLE][..], b"after"].concat()));
    }
    assert_eq!(got, want);
}

// ---------------------------------------------------------------------------
// The gateway

impl Mesh {
    /// Starts the gateway process from `gateway.json` and waits until it takes connections.
    async fn start_gateway(&self) {
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.root().join("gateway.log"))
            .unwrap();
        // the service's gateway is a binary of its own, built beside the node's
        let bin = match self.community_gateway {
            true => community_gateway_bin(),
            false => gateway_bin(),
        };
        assert!(
            bin.exists(),
            "{bin:?} is not built: cargo build -p icecore-gateway -p icecore-tenancy"
        );
        let child = Command::new(bin)
            .arg("--config")
            .arg(self.root().join("gateway.json"))
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .expect("spawn the gateway");
        *self.gateway.lock().unwrap() = Some(child);
        let deadline = Instant::now() + Duration::from_secs(30);
        while tokio::net::TcpStream::connect(("127.0.0.1", self.gateway_port))
            .await
            .is_err()
        {
            assert!(Instant::now() < deadline, "the gateway does not listen");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[given(regex = r#"^a gateway where tenant "(\w+)" holds a token for "([\w/]+)"$"#)]
async fn gateway(w: &mut Mesh, tenant: String, prefix: String) {
    w.gateway_port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    let cfg = serde_json::json!({
        "listen_tcp": format!("127.0.0.1:{}", w.gateway_port),
        "nodes": w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "node_token": w.token,
        "tokens": [{"token": format!("tok-{tenant}"), "prefixes": [prefix]}],
    });
    let file = w.root().join("gateway.json");
    std::fs::write(file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    w.start_gateway().await;
    // the tenant's client knows the gateway and nothing else: once for each node, so that the
    // steps that go "through every node" go through the gateway each time
    let at: Addr = format!("tcp://127.0.0.1:{}", w.gateway_port)
        .parse()
        .unwrap();
    let t = MeshClient::new(vec![at; w.n], format!("tok-{tenant}")).unwrap();
    let mut t = Arc::into_inner(t).unwrap();
    (t.rpc_timeout, t.append_deadline) = (Duration::from_millis(1500), Duration::from_secs(20));
    w.tenants.insert(tenant, Arc::new(t));
}

#[cfg(feature = "agents")]
#[given(
    regex = r#"^the service's gateway where tenant "(\w+)" holds a token for "([\w/]+)"(, metering every second|, holding 1 MiB of requests and waiting 2 s for a body|, ending tails at 3 s|, reached at "[^"]+"|, dropping a client that takes nothing for 2 s)?$"#
)]
async fn service_gateway(w: &mut Mesh, tenant: String, prefix: String, metering: String) {
    let tokens = serde_json::json!([{"token": format!("tok-{tenant}"), "prefixes": [prefix]}]);
    service_gateway_of(w, tokens, &metering).await;
}

#[then(regex = r#"^the gateway's log warns that token prefix "([^"]+)" reaches past its name$"#)]
async fn gateway_warns_prefix(w: &mut Mesh, prefix: String) {
    let log = std::fs::read_to_string(w.root().join("gateway.log")).unwrap();
    let want = format!("token prefix {prefix:?} ends in neither");
    assert!(log.contains(&want), "{want} in {log}");
}

#[cfg(feature = "agents")]
#[given(
    regex = r#"^the service's gateway where tenants "(\w+)" and "(\w+)" hold tokens for "([\w/]+)" and "([\w/]+)"$"#
)]
async fn service_gateway_two(w: &mut Mesh, t1: String, t2: String, p1: String, p2: String) {
    let tokens = serde_json::json!([
        {"token": format!("tok-{t1}"), "prefixes": [p1]},
        {"token": format!("tok-{t2}"), "prefixes": [p2]},
    ]);
    service_gateway_of(w, tokens, "").await;
}

#[cfg(feature = "agents")]
#[given(
    regex = r#"^the service's gateway where tenant "(\w+)" holds a token for "([\w/]+)" at (\d+) KiB a second$"#
)]
async fn service_gateway_rated(w: &mut Mesh, tenant: String, prefix: String, kib: u64) {
    let tokens = serde_json::json!([{"token": format!("tok-{tenant}"), "prefixes": [prefix],
        "append_bytes_per_s": kib << 10}]);
    service_gateway_of(w, tokens, "").await;
}

#[cfg(feature = "agents")]
#[given(
    regex = r#"^two of the service's gateways where tenant "(\w+)" holds a token for "([\w/]+)" at (\d+) KiB a second$"#
)]
async fn two_service_gateways(w: &mut Mesh, tenant: String, prefix: String, kib: u64) {
    service_gateway_rated(w, tenant, prefix, kib).await;
    // the second: the first's config on ports of its own, as an operator runs another
    let port = NEXT_PORT.fetch_add(2, Ordering::Relaxed);
    let first = std::fs::read(w.root().join("gateway.json")).unwrap();
    let mut cfg: serde_json::Value = serde_json::from_slice(&first).unwrap();
    cfg["listen_tcp"] = format!("127.0.0.1:{port}").into();
    cfg["listen_http"] = format!("127.0.0.1:{}", port + 1).into();
    let file = w.root().join("gateway-2.json");
    std::fs::write(&file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    let log = std::fs::File::create(w.root().join("gateway-2.log")).unwrap();
    let child = Command::new(gateway_bin())
        .arg("--config")
        .arg(file)
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .expect("spawn the second gateway");
    w.more_gateways.push((child, port + 1));
    let deadline = Instant::now() + Duration::from_secs(30);
    while tokio::net::TcpStream::connect(("127.0.0.1", port + 1))
        .await
        .is_err()
    {
        assert!(
            Instant::now() < deadline,
            "the second gateway does not listen"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[when(
    regex = r#"^clients with no SDK post events of 1 KiB as tenant "(\w+)" through both gateways at once for (\d+) seconds$"#
)]
async fn post_through_both(w: &mut Mesh, tenant: String, secs: u64) {
    let ports: Vec<u16> = (w.http_port.into_iter())
        .chain(w.more_gateways.iter().map(|g| g.1))
        .collect();
    assert_eq!(ports.len(), 2);
    let file = w.root().join("event.bin");
    std::fs::write(&file, vec![7u8; 1024]).unwrap();
    let end = Instant::now() + Duration::from_secs(secs);
    let acked = Arc::new(std::sync::atomic::AtomicU64::new(0));
    // four clients a gateway, each posting back to back to a stream of its own
    let posting =
        (ports.iter().enumerate()).flat_map(|(g, port)| (0..4).map(move |c| (g, c, *port)));
    let threads: Vec<_> = posting
        .map(|(g, c, port)| {
            let (acked, data) = (acked.clone(), format!("@{}", file.display()));
            let auth = format!("Authorization: Bearer tok-{tenant}");
            let url = format!("http://127.0.0.1:{port}/v1/streams/{tenant}/g{g}-c{c}/events");
            std::thread::spawn(move || {
                while Instant::now() < end {
                    let out = Command::new("curl")
                        .args(["-sS", "-o", "/dev/null", "-w", "%{http_code}"])
                        .args(["--max-time", "10", "-H", &auth, "-X", "POST"])
                        .args(["--data-binary", &data, &url])
                        .output()
                        .expect("curl");
                    if out.stdout == b"200" {
                        acked.fetch_add(1024, Ordering::Relaxed);
                    }
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    w.acked = (acked.load(Ordering::Relaxed), secs);
}

#[when(
    regex = r#"^the tenant "(\w+)" appends batches of 1000 bytes through nodes (\d+) and (\d+) at once for (\d+) seconds$"#
)]
async fn tenant_appends_through_two(w: &mut Mesh, tenant: String, a: usize, b: usize, secs: u64) {
    let mc = w.tenants[&tenant].clone();
    let end = Instant::now() + Duration::from_secs(secs);
    let acked = Arc::new(std::sync::atomic::AtomicU64::new(0));
    // four writers a node, each appending back to back to a stream of its own; one refused
    // for the rate is retried by the client, on the node it names
    let writers = [a, b].into_iter().flat_map(|n| (0..4).map(move |c| (n, c)));
    let tasks: Vec<_> = writers
        .map(|(node, c)| {
            let (mc, acked, stream) = (mc.clone(), acked.clone(), format!("{tenant}/n{node}-{c}"));
            tokio::spawn(async move {
                let mut seq = 0;
                while Instant::now() < end {
                    let b = tenant_batch(&stream, seq, 1000);
                    if mc.append(node, &b, 2).await.is_ok() {
                        acked.fetch_add(1000, Ordering::Relaxed);
                        seq += 1;
                    }
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    w.acked = (acked.load(Ordering::Relaxed), secs);
}

#[then(
    regex = r"^what was acknowledged in those seconds is at most (\d+) KiB a second with its burst, and at least half of that$"
)]
async fn held_to_one_rate(w: &mut Mesh, kib: u64) {
    let ((bytes, secs), rate) = (w.acked, kib << 10);
    // the rate for the time, an idle tenant's burst (1 s), what may wait for its turn
    // (0.5 s), and the eight appends in flight
    let most = rate * secs + rate * 3 / 2 + 8 * 1024;
    assert!(
        bytes <= most,
        "{bytes} bytes in {secs} s at {rate} a second"
    );
    assert!(
        bytes >= rate * secs / 2,
        "{bytes} bytes in {secs} s at {rate} a second"
    );
}

/// The service's gateway (both doors) as an operator starts it, with these tokens in its config.
#[cfg(feature = "agents")]
async fn service_gateway_of(w: &mut Mesh, tokens: serde_json::Value, metering: &str) {
    w.gateway_port = NEXT_PORT.fetch_add(2, Ordering::Relaxed);
    w.http_port = Some(w.gateway_port + 1);
    let mut cfg = serde_json::json!({
        "listen_tcp": format!("127.0.0.1:{}", w.gateway_port),
        "listen_http": format!("127.0.0.1:{}", w.gateway_port + 1),
        "nodes": w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "node_token": w.token,
        "tokens": tokens,
    });
    if let Some(up) = proxy::upstreams(w) {
        cfg["proxy_upstreams"] = up;
    }
    if metering.contains("metering") {
        (cfg["usage_interval_ms"], cfg["stored_interval_ms"]) = (1000.into(), 1000.into());
    } else if metering.contains("ending tails") {
        cfg["tail_max_ms"] = 3000.into();
    } else if let Some(url) = metering.strip_prefix(", reached at \"") {
        cfg["public_url"] = url.trim_end_matches('"').into();
    } else if metering.contains("dropping") {
        cfg["write_timeout_ms"] = 2000.into();
    } else if !metering.is_empty() {
        (cfg["inflight_bytes"], cfg["body_timeout_ms"]) = ((1 << 20).into(), 2000.into());
    }
    let file = w.root().join("gateway.json");
    std::fs::write(file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    w.start_gateway().await;
}

#[when(
    regex = r#"^the operator starts the service's gateway with only its HTTP door and tenant "(\w+)"'s token given twice$"#
)]
async fn service_gateway_token_twice(w: &mut Mesh, tenant: String) {
    let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    w.http_port = Some(port);
    let token = format!("tok-{tenant}");
    let cfg = serde_json::json!({
        "listen_http": format!("127.0.0.1:{port}"),
        "nodes": w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "node_token": w.token,
        "tokens": [{"token": token, "prefixes": [format!("{tenant}/")]},
                   {"token": token, "prefixes": ["other/"]}],
    });
    let file = w.root().join("gateway.json");
    std::fs::write(&file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    let log = std::fs::File::create(w.root().join("gateway.log")).unwrap();
    let child = Command::new(gateway_bin())
        .arg("--config")
        .arg(file)
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .expect("spawn the gateway");
    *w.gateway.lock().unwrap() = Some(child);
}

#[then(
    regex = r#"^the gateway refuses to start, saying "([^"]+)", and nothing listens on its HTTP port$"#
)]
async fn gateway_refuses(w: &mut Mesh, msg: String) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let st = w
            .gateway
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .try_wait()
            .unwrap();
        if let Some(st) = st {
            assert!(!st.success(), "the gateway exited successfully");
            break;
        }
        assert!(Instant::now() < deadline, "the gateway started");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let log = std::fs::read_to_string(w.root().join("gateway.log")).unwrap();
    assert!(log.contains(&msg), "the log does not say {msg:?}: {log}");
    let port = w.http_port.unwrap();
    let listening = tokio::net::TcpStream::connect(("127.0.0.1", port)).await;
    assert!(listening.is_err(), "something listens on {port}");
}

#[cfg(feature = "agents")]
#[given(regex = r#"^the Community gateway where tenant "(\w+)" holds a token for "([\w/]+)"$"#)]
async fn community_gateway(w: &mut Mesh, tenant: String, prefix: String) {
    w.community_gateway = true;
    service_gateway(w, tenant, prefix, String::new()).await;
}

#[when(
    regex = r#"^the operator starts the Community gateway with tenant "(\w+)"'s token at (\d+) KiB a second$"#
)]
async fn community_gateway_rated(w: &mut Mesh, tenant: String, kib: u64) {
    let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    w.http_port = Some(port);
    let cfg = serde_json::json!({
        "listen_http": format!("127.0.0.1:{port}"),
        "nodes": w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "node_token": w.token,
        "tokens": [{"token": format!("tok-{tenant}"), "prefixes": [format!("{tenant}/")],
                    "append_bytes_per_s": kib << 10}],
    });
    let file = w.root().join("gateway.json");
    std::fs::write(&file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    let log = std::fs::File::create(w.root().join("gateway.log")).unwrap();
    let child = Command::new(community_gateway_bin())
        .arg("--config")
        .arg(file)
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .expect("spawn the Community gateway");
    *w.gateway.lock().unwrap() = Some(child);
}

#[then(regex = r#"^a usage request as tenant "(\w+)" is answered (\d+), saying "([^"]+)"$"#)]
async fn usage_refused(w: &mut Mesh, tenant: String, status: u16, why: String) {
    let (got, said) = curl(w, &tenant, &[], "/v1/usage");
    assert_eq!(got, status, "{said}");
    assert!(said.contains(&why), "{said}");
}

/// The gateway knows no tenant from its config: who comes is the control plane's to say.
#[cfg(feature = "agents")]
#[given(regex = r"^the service's gateway with no tenant's token of its own$")]
async fn service_gateway_for_keys(w: &mut Mesh) {
    service_gateway_of(w, serde_json::json!([]), "").await;
}

#[then(
    regex = r#"^a client that tails stream "([\w/-]+)" as tenant "(\w+)" has its tail end whole within (\d+) seconds, and coming back with its last id gets the (\d+) events appended since, each once$"#
)]
async fn tail_ends_and_resumes(
    w: &mut Mesh,
    stream: String,
    tenant: String,
    secs: u64,
    more: usize,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let port = w.http_port.unwrap();
    let ask = |last: Option<&str>| {
        let last = last.map_or(String::new(), |l| format!("last-event-id: {l}\r\n"));
        format!(
            "GET /v1/streams/{stream}/tail HTTP/1.1\r\nhost: gateway\r\nauthorization: Bearer tok-{tenant}\r\n{last}\r\n"
        )
    };
    let bodies = |got: &str| -> Vec<Vec<u8>> {
        (got.lines().filter_map(|l| l.strip_prefix("data: ")))
            .flat_map(|d| page_bodies(&serde_json::from_str(d).unwrap()))
            .collect()
    };
    // the tail, read as it comes, to its end: a last chunk, not a cut
    let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    s.write_all(ask(None).as_bytes()).await.unwrap();
    let mut got = vec![];
    let read = tokio::time::timeout(Duration::from_secs(secs), async {
        let mut b = [0; 1 << 16];
        while !got.ends_with(b"0\r\n\r\n") {
            let n = s.read(&mut b).await.unwrap();
            assert!(n > 0, "the tail was cut, not ended");
            got.extend(&b[..n]);
        }
    });
    read.await.expect("the tail outlived its lifetime");
    let got = String::from_utf8(got).unwrap();
    assert!(
        bodies(&got) == w.session,
        "the tail did not carry the session whole"
    );
    let last = got
        .lines()
        .rev()
        .find_map(|l| l.strip_prefix("id: "))
        .expect("an id")
        .to_string();
    // more events while the client is away, then it comes back as an EventSource does
    let added: Vec<Vec<u8>> = (0..more)
        .map(|i| format!("{{\"after\":{i}}}").into_bytes())
        .collect();
    for body in &added {
        let body = String::from_utf8(body.clone()).unwrap();
        let args = [
            "-X",
            "POST",
            "-H",
            "Content-Type: application/json",
            "--data-binary",
            &body,
        ];
        let (status, said) = curl(w, &tenant, &args, &format!("/v1/streams/{stream}/events"));
        assert_eq!(status, 200, "{said}");
    }
    let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    s.write_all(ask(Some(&last)).as_bytes()).await.unwrap();
    let (mut got, mut b) = (String::new(), vec![0; 1 << 16]);
    while bodies(&got).len() < more {
        let n = tokio::time::timeout(Duration::from_secs(20), s.read(&mut b)).await;
        let n = n.expect("the events appended since").unwrap();
        assert!(n > 0, "{got}");
        got.push_str(std::str::from_utf8(&b[..n]).unwrap());
    }
    assert_eq!(
        bodies(&got),
        added,
        "not the events appended since, each once"
    );
}

#[then(
    regex = r#"^a client that tails stream "([\w/-]+)" as tenant "(\w+)" and takes nothing for (\d+) seconds has its connection dropped before the stream's end$"#
)]
async fn tail_taking_nothing(w: &mut Mesh, stream: String, tenant: String, secs: u64) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // (a small window of its own: what waits for it is the gateway's to hold)
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let at = ([127, 0, 0, 1], w.http_port.unwrap()).into();
    let mut s = socket.connect(at).await.unwrap();
    let head = format!(
        "GET /v1/streams/{stream}/tail HTTP/1.1\r\nhost: gateway\r\nauthorization: Bearer tok-{tenant}\r\n\r\n"
    );
    s.write_all(head.as_bytes()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(secs)).await;
    let mut got = vec![];
    let read = tokio::time::timeout(Duration::from_secs(20), s.read_to_end(&mut got));
    let _ = read
        .await
        .expect("the connection of a client that took nothing lasts");
    let sent: usize = w.session.iter().map(Vec::len).sum();
    assert!(
        got.len() < sent,
        "{} bytes of {sent}: the whole stream",
        got.len()
    );
}

#[then(regex = r#"^the gateway's log says "([^"]+)"$"#)]
async fn gateway_logged(w: &mut Mesh, what: String) {
    let log = std::fs::read_to_string(w.root().join("gateway.log")).unwrap();
    assert!(log.contains(&what), "{log}");
}

#[when(
    regex = r#"^a client with no SDK posts a session of (\d+) requests to stream "([\w/-]+)" with key "(\w+)"$"#
)]
async fn http_posts_with_key(w: &mut Mesh, calls: usize, stream: String, key: String) {
    // (a node takes a key once it has confirmed its copy of the control plane: seconds)
    let deadline = Instant::now() + Duration::from_secs(20);
    while curl(w, &key, &[], "/v1/streams").0 != 200 {
        assert!(
            Instant::now() < deadline,
            "the gateway does not take key {key}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    http_posts(w, calls, stream, key).await;
}

#[then(
    regex = r#"^a client with no SDK reads the session's requests from stream "([\w/-]+)" with key "(\w+)", each whole$"#
)]
async fn http_reads_with_key(w: &mut Mesh, stream: String, key: String) {
    http_reads(w, stream, String::new(), key).await;
}

#[then(regex = r#"^a client with no SDK is refused stream "([\w/-]+)" with key "(\w+)"$"#)]
async fn http_refused_with_key(w: &mut Mesh, stream: String, key: String) {
    let path = format!("/v1/streams/{stream}/events");
    for args in [&[][..], &["-X", "POST", "--data-binary", "x"]] {
        let (status, said) = curl(w, &key, args, &path);
        assert_eq!(status, 403, "{args:?}: {said}");
    }
}

#[then(regex = r#"^the service's gateway answers 401 to key "(\w+)" within (\d+) seconds$"#)]
async fn http_key_stops(w: &mut Mesh, key: String, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let (status, said) = curl(w, &key, &[], "/v1/streams");
        if status == 401 {
            return;
        }
        assert!(Instant::now() < deadline, "{status}: {said}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[then(
    regex = r#"^the service's gateway answers (\d+) to an event posted to stream "([\w/-]+)" with key "(\w+)" within (\d+) seconds$"#
)]
async fn http_post_answers(w: &mut Mesh, want: u16, stream: String, key: String, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    let path = format!("/v1/streams/{stream}/events");
    loop {
        let (status, said) = curl(w, &key, &["-d", "one more"], &path);
        if status == want {
            return;
        }
        assert!(Instant::now() < deadline, "{status}: {said}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[when(regex = r#"^a client with no SDK deletes stream "([\w/-]+)" with key "(\w+)"$"#)]
async fn http_key_deletes(w: &mut Mesh, stream: String, key: String) {
    let (status, said) = curl(w, &key, &["-X", "DELETE"], &format!("/v1/streams/{stream}"));
    assert_eq!(status, 200, "{said}");
}

#[then(
    regex = r#"^the service's gateway answers 503 to key "(\w+)" within (\d+) seconds, and 401 at no time$"#
)]
async fn http_key_unchecked(w: &mut Mesh, key: String, secs: u64) {
    // (the node that runs takes the key until its lease is over; then no node can say)
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let (status, said) = curl(w, &key, &[], "/v1/streams");
        assert_ne!(
            status, 401,
            "a key that could not be checked was called bad: {said}"
        );
        if status == 503 && said.contains("whether the key is good") {
            return;
        }
        assert!(Instant::now() < deadline, "{status}: {said}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[then(regex = r#"^the service's gateway takes key "(\w+)" again within (\d+) seconds$"#)]
async fn http_key_again(w: &mut Mesh, key: String, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let (status, said) = curl(w, &key, &[], "/v1/streams");
        if status == 200 {
            return;
        }
        assert!(Instant::now() < deadline, "{status}: {said}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// The requests about a key that node `node` could not answer (`Control::Scope` on a copy
/// that is not confirmed), as its `/metrics` count them.
async fn unanswered(w: &Mesh, node: usize) -> u64 {
    metric(
        w,
        node,
        r#"icecore_requests_total{kind="control",outcome="error"}"#,
    )
    .await
}

#[when(regex = r#"^(\d+) clients with no SDK present key "(\w+)" at once$"#)]
async fn http_key_burst(w: &mut Mesh, clients: usize, key: String) {
    // (what the gateway was last told of the key is older than it goes by: it must ask)
    // (a wait for time itself: twice the gateway's KEY_TTL, 1 s, which no endpoint shows)
    tokio::time::sleep(Duration::from_secs(2)).await;
    w.burst_before = unanswered(w, 2).await;
    let url = format!("http://127.0.0.1:{}/v1/streams", w.http_port.unwrap());
    let auth = format!("Authorization: Bearer {}", w.keys[&key]);
    let args = [
        "-sS",
        "--max-time",
        "30",
        "-o",
        "/dev/null",
        "-w",
        "%{http_code}",
        "-H",
    ];
    let ask = |_| {
        let mut c = Command::new("curl");
        c.args(args).arg(&auth).arg(&url).stdout(Stdio::piped());
        c.spawn().expect("curl")
    };
    let asked: Vec<_> = (0..clients).map(ask).collect();
    let status = |c: std::process::Child| {
        let out = c.wait_with_output().expect("curl");
        String::from_utf8_lossy(&out.stdout).parse().unwrap_or(0)
    };
    w.burst = asked.into_iter().map(status).collect();
}

#[then(regex = r"^each of them is answered (\d+)$")]
async fn burst_answered(w: &mut Mesh, status: u16) {
    assert!(w.burst.iter().all(|s| *s == status), "{:?}", w.burst);
}

#[then(
    regex = r"^the metrics of node (\d+) say it was asked about a key fewer than (\d+) times meanwhile$"
)]
async fn burst_asked(w: &mut Mesh, node: usize, most: u64) {
    let asked = unanswered(w, node).await - w.burst_before;
    assert!(asked < most, "node {node} was asked {asked} times");
}

#[when(regex = r#"^the operator has tenant "(\w+)" append at most (\d+) bytes a second$"#)]
async fn set_rate(w: &mut Mesh, tenant: String, rate: u64) {
    let rate = rate.to_string();
    let args = ["class", "--tenant", &tenant, "--append-bytes-per-s", &rate];
    let (ok, said) = operator(w, &args).await;
    assert!(ok, "{said}");
}

#[then(
    regex = r#"^the service's gateway answers (\d+) to an append to stream "([\w/-]+)" with key "(\w+)" within (\d+) seconds$"#
)]
async fn http_append_answered(w: &mut Mesh, want: u16, stream: String, key: String, secs: u64) {
    // (the nodes learn the rate as they confirm their copies, and the gateway asks again)
    let args = ["-X", "POST", "--data-binary", "an event of some bytes"];
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let (status, said) = curl(w, &key, &args, &format!("/v1/streams/{stream}/events"));
        if status == want {
            return;
        }
        assert!(Instant::now() < deadline, "{status}, not {want}: {said}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// `curl` to the gateway's HTTP door as `tenant` ("": no token; the name of a key an
/// operator issued: that key): the status and the body.
fn curl(w: &Mesh, tenant: &str, args: &[&str], path: &str) -> (u16, String) {
    let url = format!("http://127.0.0.1:{}{path}", w.http_port.unwrap());
    let mut c = Command::new("curl");
    c.args(["-sS", "--max-time", "20", "-w", "\n%{http_code}"]);
    if !tenant.is_empty() {
        let token = w.keys.get(tenant).cloned();
        let token = token.unwrap_or(format!("tok-{tenant}"));
        c.args(["-H", &format!("Authorization: Bearer {token}")]);
    }
    let out = c.args(args).arg(url).output().expect("curl");
    let said = String::from_utf8_lossy(&out.stdout).to_string();
    let (body, status) = said.rsplit_once('\n').unwrap_or(("", &said));
    (status.parse().unwrap_or(0), body.to_string())
}

#[then(
    regex = r#"^the service tells tenant "(\w+)" that it appended the session's requests, and what the nodes store of them$"#
)]
async fn service_tells_usage(w: &mut Mesh, tenant: String) {
    let sent: usize = w.session.iter().map(Vec::len).sum();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (status, said) = curl(w, &tenant, &[], "/v1/usage");
        let u: serde_json::Value = serde_json::from_str(&said).unwrap_or_default();
        let n = |v: &serde_json::Value| v.as_u64().unwrap_or(0);
        let stored = &u["stored"];
        // every node answered, and the codec left less than was sent, on three nodes together
        let sampled = n(&stored["nodes"]) == 3 && n(&stored["bytes"]) > 0;
        if status == 200 && n(&u["appended_events"]) == w.session.len() as u64 && sampled {
            assert_eq!(n(&u["appended_bytes"]), sent as u64, "{said}");
            assert_eq!((n(&stored["streams"]), n(&stored["of"])), (1, 3), "{said}");
            assert!(n(&stored["bytes"]) < sent as u64, "{said}");
            return;
        }
        assert!(Instant::now() < deadline, "{status}: {said}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[when(
    regex = r#"^the SDK appends the session's requests to stream "([\w/-]+)" through the service's gateway as tenant "(\w+)"$"#
)]
async fn sdk_appends_through_gateway(w: &mut Mesh, stream: String, tenant: String) {
    let frames = format!("tcp://127.0.0.1:{}", w.gateway_port);
    let client = icecore_client::Client::connect(&[frames], &format!("tok-{tenant}")).unwrap();
    let mut p = client.producer(&stream, "sdk");
    for (i, request) in w.session.iter().enumerate() {
        p.send(i as u64, &[], request);
        p.sync().await.unwrap();
    }
}

#[when(
    regex = r#"^the SDK appends (\d+) KiB of random bytes to stream "([\w/-]+)" through the service's gateway as tenant "(\w+)"$"#
)]
async fn sdk_appends_random(w: &mut Mesh, kib: usize, stream: String, tenant: String) {
    let frames = format!("tcp://127.0.0.1:{}", w.gateway_port);
    let client = icecore_client::Client::connect(&[frames], &format!("tok-{tenant}")).unwrap();
    let mut p = client.producer(&stream, "sdk");
    // (incompressible: the SDK's batch is as large as what it carries)
    let body: Vec<u8> = (0..kib << 10).map(|_| rand::random::<u8>()).collect();
    p.send(0, &[], &body);
    p.sync().await.unwrap();
}

#[then(
    regex = r#"^the service tells tenant "(\w+)" that it appended the session's requests through both doors, the same bytes through each$"#
)]
async fn service_tells_both_doors(w: &mut Mesh, tenant: String) {
    let sent: u64 = w.session.iter().map(|r| r.len() as u64).sum();
    let n = w.session.len() as u64;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (status, said) = curl(w, &tenant, &[], "/v1/usage");
        let u: serde_json::Value = serde_json::from_str(&said).unwrap_or_default();
        let get = |f: &str| u[f].as_u64().unwrap_or(0);
        if status == 200 && get("appended_events") >= 2 * n {
            assert_eq!(get("appended_events"), 2 * n, "{said}");
            assert_eq!(get("appended_bytes"), 2 * sent, "{said}");
            return;
        }
        assert!(Instant::now() < deadline, "{status}: {said}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// The operator's prober (`deploy/prober/probe.sh`) against the HTTP door with `tenant`'s
/// token: whether it passed, what it said, and what it wrote for the metrics collector.
fn prober(w: &Mesh, tenant: &str) -> (bool, String, String) {
    let (key, textfile) = (w.root().join("prober.key"), w.root().join("probe.prom"));
    std::fs::write(&key, format!("tok-{tenant}")).unwrap();
    let out = Command::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/prober/probe.sh"
    ))
    .env(
        "PROBE_URL",
        format!("http://127.0.0.1:{}", w.http_port.unwrap()),
    )
    .env("PROBE_KEY_FILE", key)
    .env("PROBE_PREFIX", format!("{tenant}/"))
    .env("PROBE_TEXTFILE", &textfile)
    .output()
    .expect("the prober");
    let said = String::from_utf8_lossy(&out.stderr).to_string();
    (
        out.status.success(),
        said,
        std::fs::read_to_string(textfile).unwrap(),
    )
}

#[then(regex = r#"^the prober passes as tenant "(\w+)"$"#)]
async fn prober_passes(w: &mut Mesh, tenant: String) {
    let (ok, said, wrote) = prober(w, &tenant);
    assert!(ok && said.is_empty(), "{said}");
    assert!(wrote.contains("\nicecore_probe_success 1\n"), "{wrote}");
}

#[then(
    regex = r#"^the prober fails as tenant "(\w+)", saying in one line that the door answered (\d+)$"#
)]
async fn prober_fails(w: &mut Mesh, tenant: String, status: String) {
    let (ok, said, wrote) = prober(w, &tenant);
    assert!(!ok && said.lines().count() == 1, "{said}");
    assert!(
        said.starts_with("probe failed: POST ") && said.contains(&format!(": {status} ")),
        "{said}"
    );
    assert!(wrote.contains("\nicecore_probe_success 0\n"), "{wrote}");
}

/// The requests of a session as text, each the conversation so far and one more message.
fn text_session(calls: usize) -> Vec<Vec<u8>> {
    let mut context = String::from("{\"system\":\"you are an agent\",\"messages\":[");
    (0..calls)
        .map(|i| {
            let words: String = (0..1500)
                .map(|j| (b'a' + ((i * 31 + j * 7) % 26) as u8) as char)
                .collect();
            context.push_str(&format!("{{\"call\":{i},\"content\":\"{words}\"}},"));
            context.clone().into_bytes()
        })
        .collect()
}

#[when(
    regex = r#"^a client with no SDK posts a session of (\d+) requests to stream "([\w/-]+)" as tenant "(\w+)"$"#
)]
async fn http_posts(w: &mut Mesh, calls: usize, stream: String, tenant: String) {
    w.session = text_session(calls);
    let file = w.root().join("request.json");
    for (i, body) in w.session.iter().enumerate() {
        std::fs::write(&file, body).unwrap();
        let data = format!("@{}", file.display());
        let args = [
            "-X",
            "POST",
            "-H",
            "Content-Type: application/json",
            "--data-binary",
            &data,
        ];
        let (status, said) = curl(w, &tenant, &args, &format!("/v1/streams/{stream}/events"));
        assert_eq!(status, 200, "request {i}: {said}");
    }
}

/// Posts each of the session's encoded requests with its key, as a client with the codec
/// does: every one must be stored (a retry finds it stored).
fn post_encoded(w: &Mesh, stream: &str, tenant: &str) {
    let file = w.root().join("request.bin");
    for (key, body) in &w.encoded {
        std::fs::write(&file, body).unwrap();
        let (data, key) = (
            format!("@{}", file.display()),
            format!("Idempotency-Key: {key}"),
        );
        let args = [
            "-X",
            "POST",
            "-H",
            "Content-Type: application/x-icecore-extents",
            "-H",
            &key,
            "--data-binary",
            &data,
        ];
        let (status, said) = curl(w, tenant, &args, &format!("/v1/streams/{stream}/events"));
        assert_eq!(status, 200, "{key}: {said}");
    }
}

#[cfg(feature = "agents")]
#[when(
    regex = r#"^a client with the codec posts a session of (\d+) requests to stream "([\w/-]+)" as tenant "(\w+)", each twice with its key$"#
)]
async fn http_posts_encoded(w: &mut Mesh, calls: usize, stream: String, tenant: String) {
    w.session = text_session(calls);
    let mut enc = icecore_cluster::extents::Encoder::new(Default::default());
    // (one writer log of the client's; an event this small is one chunk, one sequence)
    w.encoded = (w.session.iter().enumerate())
        .map(|(seq, e)| {
            (
                format!("agent-1:1:{seq}"),
                enc.encode(seq as u64, e).unwrap(),
            )
        })
        .collect();
    post_encoded(w, &stream, &tenant);
    post_encoded(w, &stream, &tenant);
}

#[when(
    regex = r#"^the client with the codec posts the session's requests to stream "([\w/-]+)" as tenant "(\w+)" again with their keys$"#
)]
async fn http_posts_encoded_again(w: &mut Mesh, stream: String, tenant: String) {
    post_encoded(w, &stream, &tenant);
}

/// The bodies of the events of a page (`{"events": [{"text": ...}], "cursor": ...}`).
fn page_bodies(page: &serde_json::Value) -> Vec<Vec<u8>> {
    let events = page["events"].as_array().expect("events");
    let body = |e: &serde_json::Value| e["text"].as_str().expect("a text body").as_bytes().to_vec();
    events.iter().map(body).collect()
}

/// The time a step's " from the noted time" or " from time <n>" names, if it names one.
fn from_time(w: &Mesh, from: &str) -> Option<u64> {
    match from.trim() {
        "" => None,
        "from the noted time" => Some(w.noted_us),
        t => Some(t.trim_start_matches("from time ").parse().unwrap()),
    }
}

#[when(regex = r"^the time is noted$")]
async fn note_time(w: &mut Mesh) {
    // (a few milliseconds either side: the nodes log in milliseconds)
    tokio::time::sleep(Duration::from_millis(20)).await;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    w.noted_us = now.unwrap().as_micros() as u64;
    tokio::time::sleep(Duration::from_millis(20)).await;
}

#[then(
    regex = r#"^a client with no SDK reads the session's requests from stream "([\w/-]+)"((?: from the noted time| from time \d+)?) as tenant "(\w+)", each whole$"#
)]
async fn http_reads(w: &mut Mesh, stream: String, from: String, tenant: String) {
    // (from a time: its first page, then on from the page's cursor)
    let (mut got, mut cursor) = (vec![], String::new());
    let mut start = from_time(w, &from);
    loop {
        let at = match start.take() {
            Some(t) => format!("from_time={t}"),
            None => format!("cursor={cursor}"),
        };
        let path = format!("/v1/streams/{stream}/events?{at}&max_bytes=20000");
        let (status, said) = curl(w, &tenant, &[], &path);
        assert_eq!(status, 200, "{said}");
        let page: serde_json::Value = serde_json::from_str(&said).unwrap();
        let bodies = page_bodies(&page);
        cursor = page["cursor"].as_str().unwrap().to_string();
        if bodies.is_empty() {
            break;
        }
        got.extend(bodies);
    }
    assert_eq!(got.len(), w.session.len());
    assert!(got == w.session, "not the requests sent");
}

#[when(
    regex = r#"^a client with no SDK posts one request of (\d+) MiB (\d+) times to stream "([\w/-]+)" as tenant "(\w+)"$"#
)]
async fn http_posts_again(w: &mut Mesh, mib: usize, times: usize, stream: String, tenant: String) {
    let body: Vec<u8> = (0..mib << 20).map(|j| b'a' + (j / 7 % 26) as u8).collect();
    let file = w.root().join("request.json");
    std::fs::write(&file, &body).unwrap();
    let data = format!("@{}", file.display());
    for i in 0..times {
        let args = ["-X", "POST", "--data-binary", &data];
        let (status, said) = curl(w, &tenant, &args, &format!("/v1/streams/{stream}/events"));
        assert_eq!(status, 200, "request {i}: {said}");
    }
    w.session = vec![body; times];
}

#[then(
    regex = r#"^a client with no SDK reads the requests from stream "([\w/-]+)" as tenant "(\w+)" in pages of less than (\d+) MiB$"#
)]
async fn http_reads_pages(w: &mut Mesh, stream: String, tenant: String, mib: usize) {
    let (mut got, mut cursor) = (vec![], String::new());
    loop {
        let path = format!("/v1/streams/{stream}/events?cursor={cursor}&max_bytes=8388608");
        let (status, said) = curl(w, &tenant, &[], &path);
        assert_eq!(status, 200, "{}", &said[..said.len().min(300)]);
        assert!(said.len() < mib << 20, "a page of {} bytes", said.len());
        let page: serde_json::Value = serde_json::from_str(&said).unwrap();
        let bodies = page_bodies(&page);
        cursor = page["cursor"].as_str().unwrap().to_string();
        if bodies.is_empty() {
            break;
        }
        got.extend(bodies);
    }
    assert!(got == w.session, "{} requests, not those sent", got.len());
}

#[then(
    regex = r#"^an event stream of stream "([\w/-]+)"((?: from the noted time| from time \d+)?) as tenant "(\w+)" carries the session's requests(?: from the start)?$"#
)]
async fn http_tails(w: &mut Mesh, stream: String, from: String, tenant: String) {
    // (an event stream does not end: curl is cut off once the session has had time to come)
    let query = from_time(w, &from).map_or(String::new(), |t| format!("?from_time={t}"));
    let url = format!(
        "http://127.0.0.1:{}/v1/streams/{stream}/tail{query}",
        w.http_port.unwrap()
    );
    let out = Command::new("curl")
        .args(["-sS", "-N", "--max-time", "5"])
        .args(["-H", &format!("Authorization: Bearer tok-{tenant}")])
        .arg(url)
        .output()
        .expect("curl");
    let said = String::from_utf8_lossy(&out.stdout);
    let mut got = vec![];
    for line in said.lines() {
        if let Some(data) = line.strip_prefix("data: ") {
            got.extend(page_bodies(&serde_json::from_str(data).unwrap()));
        }
    }
    assert_eq!(
        got.len(),
        w.session.len(),
        "{} bytes of event stream",
        said.len()
    );
    assert!(got == w.session, "not the requests sent");
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^the HTTP door answers (\d+) to a (read|append|conflicting append) of stream "([\w/-]+)"(?: from time "([^"]*)")? (?:as tenant "(\w+)"|with no token)(?:, saying code "(\w+)")?$"#
)]
async fn http_refuses(
    w: &mut Mesh,
    status: u16,
    what: String,
    stream: String,
    time: String,
    tenant: String,
    code: String,
) {
    let path = match time.is_empty() {
        true => format!("/v1/streams/{stream}/events"),
        false => format!("/v1/streams/{stream}/events?from_time={time}"),
    };
    let file = w.root().join("conflict.bin");
    let (data, key) = (
        format!("@{}", file.display()),
        "Idempotency-Key: conflict-1:1:0",
    );
    let encoded = [
        "-X",
        "POST",
        "-H",
        "Content-Type: application/x-icecore-extents",
        "-H",
        key,
        "--data-binary",
        &data,
    ];
    let args: &[&str] = match what.as_str() {
        "append" => &["-X", "POST", "--data-binary", "x"],
        // one key, first with one event's bytes and then with another's
        "conflicting append" => {
            let mut enc = icecore_cluster::extents::Encoder::new(Default::default());
            std::fs::write(&file, enc.encode(0, b"first").unwrap()).unwrap();
            let (got, said) = curl(w, &tenant, &encoded, &path);
            assert_eq!(got, 200, "{said}");
            let mut enc = icecore_cluster::extents::Encoder::new(Default::default());
            std::fs::write(&file, enc.encode(0, b"other").unwrap()).unwrap();
            &encoded
        }
        _ => &[],
    };
    let (got, said) = curl(w, &tenant, args, &path);
    assert_eq!(got, status, "{said}");
    if !code.is_empty() {
        let body: serde_json::Value = serde_json::from_str(&said).expect("a JSON body");
        assert_eq!(body["code"].as_str(), Some(code.as_str()), "{said}");
        assert!(
            !body["error"].as_str().unwrap_or_default().is_empty(),
            "{said}"
        );
    }
}

#[when(
    regex = r#"^a client sends the head of a 1 MiB append to stream "([\w/-]+)" as tenant "(\w+)" and no body$"#
)]
async fn http_head_only(w: &mut Mesh, stream: String, tenant: String) {
    use std::io::Write;
    let mut s = std::net::TcpStream::connect(("127.0.0.1", w.http_port.unwrap())).unwrap();
    let head = format!(
        "POST /v1/streams/{stream}/events HTTP/1.1\r\nHost: gateway\r\n\
         Authorization: Bearer tok-{tenant}\r\nContent-Length: 1048576\r\n\r\n"
    );
    s.write_all(head.as_bytes()).unwrap();
    w.idle.push(s);
}

#[then(regex = r"^the client that sent no body is answered (\d+)$")]
async fn http_head_answered(w: &mut Mesh, status: u16) {
    use std::io::Read;
    let mut s = w.idle.pop().unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut answer = [0u8; 256];
    let n = s.read(&mut answer).expect("an answer to the head");
    let answer = String::from_utf8_lossy(&answer[..n]);
    assert!(
        answer.starts_with(&format!("HTTP/1.1 {status}")),
        "{answer}"
    );
}

#[then(regex = r#"^no node takes the token of tenant "(\w+)" itself$"#)]
async fn nodes_refuse_tenant(w: &mut Mesh, tenant: String) {
    let direct = MeshClient::new(w.addrs.clone(), format!("tok-{tenant}")).unwrap();
    for i in 0..w.n {
        let r = direct.control(i, &Control::Status).await;
        assert!(r.is_err(), "node {i} answered the tenant's token");
    }
}

#[when(regex = r"^the gateway is killed and restarted$")]
async fn restart_gateway(w: &mut Mesh) {
    if let Some(mut c) = w.gateway.lock().unwrap().take() {
        let _ = c.kill(); // SIGKILL
        let _ = c.wait();
    }
    w.start_gateway().await;
}

// ---------------------------------------------------------------------------
// A live tail from a cursor

#[when(regex = r#"^a reader tails stream "([\w/-]+)" from its start through node (\d+)$"#)]
async fn tail_from_start(w: &mut Mesh, stream: String, node: usize) {
    let t = w.client().tail(node, &stream, vec![]).await.unwrap();
    w.tail = Some((t, stream));
}

#[when(regex = r"^the reader tails on from its position through node (\d+)$")]
async fn tail_on(w: &mut Mesh, node: usize) {
    let (old, stream) = w.tail.take().unwrap();
    let t = w.client().tail(node, &stream, old.cursor()).await.unwrap();
    w.tail = Some((t, stream));
}

#[then(
    regex = r"^the reader has received the writer's first (\d+) batches, each once and in order$"
)]
async fn tail_received(w: &mut Mesh, n: u64) {
    let (t, _) = w.tail.as_mut().unwrap();
    while (w.tailed.len() as u64) < n {
        let b = tokio::time::timeout(Duration::from_secs(20), t.next()).await;
        let b = b.unwrap_or_else(|_| panic!("after {:?}: nothing for 20 s", w.tailed));
        w.tailed
            .push(b.expect("the feed is open").unwrap().id.first_seq);
    }
    assert_eq!(w.tailed, (0..n).collect::<Vec<_>>());
    // and nothing more is on its way
    let more = tokio::time::timeout(Duration::from_millis(300), t.next()).await;
    assert!(
        more.is_err(),
        "a batch past the writer's last: {:?}",
        more.map(|b| b.is_some())
    );
}

#[then(regex = r"^the reader receives nothing for (\d+) ms$")]
async fn tail_nothing(w: &mut Mesh, ms: u64) {
    let (t, _) = w.tail.as_mut().unwrap();
    let more = tokio::time::timeout(Duration::from_millis(ms), t.next()).await;
    assert!(
        more.is_err(),
        "a batch on a quiet stream: {:?}",
        more.map(|b| b.is_some())
    );
}

#[then(regex = r"^the reader receives the writer's first (\d+) batches within (\d+) ms$")]
async fn tail_within(w: &mut Mesh, n: u64, ms: u64) {
    let (t, _) = w.tail.as_mut().unwrap();
    let by = tokio::time::Instant::now() + Duration::from_millis(ms);
    while (w.tailed.len() as u64) < n {
        let b = tokio::time::timeout_at(by, t.next()).await;
        let b = b.unwrap_or_else(|_| panic!("after {:?}: not within {ms} ms", w.tailed));
        w.tailed
            .push(b.expect("the feed is open").unwrap().id.first_seq);
    }
    assert_eq!(w.tailed, (0..n).collect::<Vec<_>>());
}

#[then(
    regex = r#"^a tail and a read of stream "([\w/-]+)" from a cursor of (\d+) writer logs are (refused|taken) by node (\d+)$"#
)]
async fn cursor_too_long(w: &mut Mesh, stream: String, logs: usize, what: String, node: usize) {
    let cursor: WireCursor = (0..logs).map(|i| (format!("w{i}"), 1, 0)).collect();
    let read = Control::ReadCursor {
        stream: stream.clone(),
        cursor: cursor.clone(),
        max_bytes: 1 << 20,
        times: false,
    };
    let body = serde_json::to_vec(&read).unwrap();
    let read = w.client().call(node, Kind::Control, body.into()).await;
    let tail = w.client().tail(node, &stream, cursor).await;
    assert_eq!(
        (read.is_err(), tail.is_err()),
        (what == "refused", what == "refused"),
        "{:?}",
        read.err()
    );
}

#[then(regex = r"^the reader's tail ends, and says the stream is no longer its node's$")]
async fn tail_ends(w: &mut Mesh) {
    let (t, _) = w.tail.as_mut().unwrap();
    let end = tokio::time::timeout(Duration::from_secs(20), t.next()).await;
    let end = end.expect("the tail says nothing for 20 s");
    let e = end
        .expect("an end, said")
        .expect_err("an error")
        .to_string();
    assert!(
        e.contains("feed ended") && e.contains("not this node's"),
        "{e}"
    );
}

// ---------------------------------------------------------------------------
// Placement: a stream on its own nodes of a larger cluster

impl Mesh {
    /// The nodes that are up and hold a batch of the stream's writer, by what each answers
    /// for itself (`Control::Fetch` is never passed on).
    async fn storing(&self, stream: &str) -> Vec<usize> {
        let ws = self.writers.iter().find(|x| x.stream == stream).unwrap();
        let seqs: Vec<u64> = (0..ws.acked).collect();
        let mut on = vec![];
        for i in (0..self.n).filter(|&i| Some(i) != self.killed) {
            if !self.fetch(i, ws, &seqs).await.is_empty() {
                on.push(i);
            }
        }
        on
    }

    /// A node that is up and holds nothing of the stream.
    async fn not_storing(&self, stream: &str) -> usize {
        let on = self.storing(stream).await;
        (0..self.n)
            .find(|i| !on.contains(i) && Some(*i) != self.killed)
            .unwrap_or_else(|| panic!("every node stores {stream}"))
    }
}

#[then(regex = r#"^stream "([\w/*-]+)" is stored on exactly (\d+) nodes$"#)]
async fn stored_on(w: &mut Mesh, stream: String, n: usize) {
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    let seqs: Vec<u64> = (0..ws.acked).collect();
    let mut held = vec![];
    // (of the nodes that are up: a node killed for good holds what it held)
    let up: Vec<usize> = (0..w.n).filter(|&i| w.is_up(i)).collect();
    for &i in &up {
        held.push(w.fetch(i, ws, &seqs).await.len() as u64);
    }
    // every batch on each of its nodes, and nothing of it on the others
    let on = held.iter().filter(|&&h| h == ws.acked).count();
    let off = held.iter().filter(|&&h| h == 0).count();
    assert_eq!(
        (on, off),
        (n, up.len() - n),
        "batches of {stream} by node: {held:?}"
    );
}

#[when(regex = r#"^a node that (stores|does not store) stream "([\w/*-]+)" is killed$"#)]
async fn kill_one_of(w: &mut Mesh, which: String, stream: String) {
    let i = match which.as_str() {
        "stores" => w.storing(&stream).await[0],
        _ => w.not_storing(&stream).await,
    };
    w.kill(i);
    w.killed = Some(i);
}

#[when(
    regex = r#"^the operator (sets|removes) "(\w+)"(?: to (\d+|false))? (?:in|from) node (\d+)'s config$"#
)]
async fn set_flag(w: &mut Mesh, how: String, field: String, to: String, i: usize) {
    let p = w.root().join(format!("node-{i}.json"));
    let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    match how.as_str() {
        "sets" if to == "false" => v[&field] = false.into(),
        "sets" if !to.is_empty() => v[&field] = to.parse::<u64>().unwrap().into(),
        "sets" => v[&field] = true.into(),
        _ => drop(v.as_object_mut().unwrap().remove(&field)),
    }
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
}

#[when(regex = r#"^the tenant "(\w+)" follows (\d+) streams under "([\w/-]+)" with one feed$"#)]
async fn tenant_follows(w: &mut Mesh, tenant: String, n: usize, prefix: String) {
    let streams: Vec<String> = (0..n).map(|i| format!("{prefix}{i}")).collect();
    let mc = w.tenants[&tenant].clone();
    let many = mc.subscribe_many(0, &streams).await.unwrap();
    let streams = streams.into_iter().map(|s| (s, 0)).collect();
    w.follow = Some((mc, many, streams));
    follow_holds_all(w).await;
}

/// Until the tenant's feed holds every stream it asked for: its answers come in parts.
async fn follow_holds_all(w: &mut Mesh) {
    let (_, many, streams) = w.follow.as_mut().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while many.members().len() < streams.len() {
        let f = tokio::time::timeout_at(deadline, many.next()).await;
        let f = f
            .expect("the feed's answers are late")
            .expect("the feed is open");
        match f.unwrap() {
            icecore_cluster::client::Fed::Changed(c) => assert!(c.refused.is_empty(), "{c:?}"),
            icecore_cluster::client::Fed::Batch(b) => panic!("a batch before it asked: {b:?}"),
        }
    }
}

#[then(regex = r"^a batch appended to each of (\d+) of those streams reaches the tenant's feed$")]
async fn follow_gets(w: &mut Mesh, k: usize) {
    let writer = w.client();
    let (_, many, streams) = w.follow.as_mut().unwrap();
    let step = streams.len() / k;
    let mut want = std::collections::BTreeSet::new();
    for (stream, seq) in streams.iter_mut().step_by(step).take(k) {
        writer
            .append(0, &tenant_batch(stream, *seq, 100), 2)
            .await
            .unwrap();
        want.insert((stream.clone(), *seq));
        *seq += 1;
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !want.is_empty() {
        let f = tokio::time::timeout_at(deadline, many.next()).await;
        let f = f.unwrap_or_else(|_| panic!("{} batches never came: {want:?}", want.len()));
        if let icecore_cluster::client::Fed::Batch(b) = f.expect("the feed is open").unwrap() {
            want.remove(&(b.id.log.stream.clone(), b.id.first_seq));
        }
    }
}

/// The linger of a feed of several streams (`feed_wake_batch_ms`), as its subscriber sees it: a
/// batch to an idle feed comes no sooner (load only delays it). Idle: a second with nothing
/// written first, since a batch that lands while a linger runs waits only what is left of it
/// (the feed's opening wakes it too).
#[then(
    regex = r"^a batch appended to one of those streams reaches the tenant's feed no sooner than (\d+) ms after its append began$"
)]
async fn follow_lingers(w: &mut Mesh, ms: u64) {
    let writer = w.client();
    let (_, many, streams) = w.follow.as_mut().unwrap();
    let (stream, seq) = streams.first_mut().unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let t = Instant::now();
    writer
        .append(0, &tenant_batch(stream, *seq, 100), 2)
        .await
        .unwrap();
    let want = (stream.clone(), *seq);
    *seq += 1;
    loop {
        let f = tokio::time::timeout(Duration::from_secs(30), many.next()).await;
        let f = f
            .expect("the batch never came")
            .expect("the feed is open")
            .unwrap();
        if let icecore_cluster::client::Fed::Batch(b) = f
            && (b.id.log.stream.clone(), b.id.first_seq) == want
        {
            break;
        }
    }
    let took = t.elapsed();
    assert!(took >= Duration::from_millis(ms), "came after {took:?}");
}

#[cfg(feature = "agents")]
#[when(regex = r"^the node the tenant's feed is on is killed$")]
async fn kill_follow_node(w: &mut Mesh) {
    let (_, _, streams) = w.follow.as_ref().unwrap();
    // (the gateway opens it on its first stream's preferred node: `frames::preferred`)
    let i = icecore_gateway::frames::preferred(&streams[0].0, w.n);
    w.kill(i);
    w.killed = Some(i);
}

#[when(regex = r#"^a client follows stream "([\w/-]+)" with one feed$"#)]
async fn client_follows(w: &mut Mesh, stream: String) {
    let mc = w.client();
    let many = mc
        .subscribe_many(0, std::slice::from_ref(&stream))
        .await
        .unwrap();
    w.follow = Some((mc, many, vec![(stream, 0)]));
    follow_holds_all(w).await;
}

/// A writer that sends its batch 0, leaves a gap at 1, and sends batches 2 on, each followed by
/// another writer's batch (which wakes the feeds of the stream), with one copy each.
#[when(
    regex = r#"^a writer of stream "([\w/-]+)" leaves a gap and sends (\d+) batches past it, each followed by another writer's$"#
)]
async fn gapped_writer(w: &mut Mesh, stream: String, n: u64) {
    let batch = |writer: &str, seq: u64| {
        let log = LogId {
            stream: stream.clone(),
            writer: writer.into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &[7u8; 64][..])]).unwrap()
    };
    let c = w.client();
    c.append(0, &batch("gapped", 0), 1).await.unwrap();
    for seq in 2..2 + n {
        c.append(0, &batch("gapped", seq), 1).await.unwrap();
        c.append(0, &batch("other", seq), 1).await.unwrap();
    }
}

#[then(regex = r#"^the client's feed ends, saying "([^"]+)"$"#)]
async fn follow_ends_saying(w: &mut Mesh, said: String) {
    let (_, many, _) = w.follow.as_mut().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let f = tokio::time::timeout_at(deadline, many.next()).await;
        match f.expect("the feed did not end") {
            Some(Ok(_)) => {}
            Some(Err(e)) => {
                assert!(format!("{e:#}").contains(&said), "{e:#}");
                return;
            }
            None => panic!("the feed ended without saying why"),
        }
    }
}

#[then(regex = r"^the tenant's feed ends, and opened again with its streams it holds them all$")]
async fn follow_reopened(w: &mut Mesh) {
    let (mc, many, _) = w.follow.as_mut().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let f = tokio::time::timeout_at(deadline, many.next()).await;
        match f.expect("the feed went on past its node") {
            None | Some(Err(_)) => break,
            Some(Ok(_)) => {}
        }
    }
    let members: Vec<String> = many.members().iter().cloned().collect();
    *many = mc.subscribe_many(0, &members).await.unwrap();
    follow_holds_all(w).await;
}

#[when(regex = r"^node (\d+) is killed$")]
async fn kill_node(w: &mut Mesh, i: usize) {
    w.kill(i);
    w.killed = Some(i);
}

#[when(regex = r"^the killed node is started$")]
async fn start_killed(w: &mut Mesh) {
    let i = w.killed.take().unwrap();
    w.start(i);
    w.wait_ready(i).await;
}

#[then(
    regex = r#"^a cursor reads every batch of stream "([\w/*-]+)" through a node that does not store it$"#
)]
async fn cursor_reads_through(w: &mut Mesh, stream: String) {
    let i = w.not_storing(&stream).await;
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    // one of the stream's nodes is down: the node asked passes the read to another, and what
    // it answers with was acknowledged on two of them
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let got = tenant_read(&w.client(), i, &stream).await;
        if got.as_ref().is_ok_and(|g| g.len() as u64 == ws.acked) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {i}: {got:?} of {}",
            ws.acked
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[then(
    regex = r#"^the metrics of a node that does not store stream "([\w/*-]+)" count the requests it passed on$"#
)]
async fn counts_forwarded(w: &mut Mesh, stream: String) {
    let i = w.not_storing(&stream).await;
    let m = scrape(w, i).await;
    let line = (series_of(&m).into_iter()).find(|l| l.starts_with("icecore_forwarded_total "));
    let n: u64 = line
        .and_then(|l| l.rsplit(' ').next()?.parse().ok())
        .unwrap_or(0);
    assert!(n > 0, "node {i}:\n{m}");
}

#[when(regex = r#"^the SDK sends (\d+) events to stream "([\w/-]+)" and reads them back$"#)]
async fn sdk_round_trip(w: &mut Mesh, n: u64, stream: String) {
    let client = sdk(w);
    let mut p = client.producer(&stream, "sdk-writer");
    for i in 0..n {
        p.send(i, format!("event-{i}").as_bytes(), b"x");
        if i % 8 == 7 {
            p.flush().await.unwrap();
        }
    }
    p.sync().await.unwrap();
    let mut c = client.consumer_at(&stream, Default::default());
    let mut got = 0;
    loop {
        let evs = c.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got += evs.len() as u64;
    }
    assert_eq!(got, n, "events of {stream} read back");
    assert_eq!(client.end(&stream).await.unwrap().values().sum::<u64>(), n);
}

#[then(regex = r"^no node's metrics count a spare segment written with zeros$")]
async fn no_spare_zeroed(w: &mut Mesh) {
    for i in 0..w.n {
        assert_eq!(
            metric(w, i, "icecore_spares_zeroed_total").await,
            0,
            "node {i}"
        );
    }
}

#[then(regex = r"^node (\d+)'s metrics count spare segments written with zeros$")]
async fn spares_zeroed(w: &mut Mesh, i: usize) {
    let t = Instant::now();
    // (the preallocator's spare is counted once written, in the background)
    while metric(w, i, "icecore_spares_zeroed_total").await == 0 {
        assert!(
            t.elapsed() < Duration::from_secs(20),
            "node {i} zero-filled no spare"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(regex = r"^no node's metrics count a request passed on$")]
async fn none_forwarded(w: &mut Mesh) {
    for i in 0..w.n {
        assert_eq!(metric(w, i, "icecore_forwarded_total").await, 0, "node {i}");
    }
}

#[then(
    regex = r#"^the end of stream "([\w/*-]+)" is every acknowledged batch for an SDK client that was given only the nodes that do not store it$"#
)]
async fn end_through_others(w: &mut Mesh, stream: String) {
    let on = w.storing(&stream).await;
    let given: Vec<String> = (0..w.n)
        .filter(|i| !on.contains(i))
        .map(|i| w.addrs[i].to_string())
        .collect();
    assert_eq!(given.len(), w.n - 3, "{stream} is on {on:?}");
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    let client = icecore_client::Client::connect(&given, &w.token).unwrap();
    let end = client.end(&stream).await.unwrap();
    assert_eq!(end.values().sum::<u64>(), ws.acked, "{end:?}");
}

#[when(regex = r#"^stream "([\w/*-]+)" is deleted through a node that does not store it$"#)]
async fn delete_through_another(w: &mut Mesh, stream: String) {
    let i = w.not_storing(&stream).await;
    let floor = delete_through(&w.client(), i, &stream).await.unwrap();
    w.floors.insert(stream, floor);
}

#[then(
    regex = r#"^a feed of stream "([\w/*-]+)" opened on a node that does not store it carries every batch, and the next one appended$"#
)]
async fn feed_through(w: &mut Mesh, stream: String) {
    let i = w.not_storing(&stream).await;
    let mut sub = w.client().tail(i, &stream, vec![]).await.unwrap();
    let wi = w.writers.iter().position(|x| x.stream == stream).unwrap();
    let before = w.writers[wi].acked;
    w.append(wi, 1).await;
    for seq in 0..=before {
        let next = tokio::time::timeout(Duration::from_secs(20), sub.next()).await;
        let b = next.unwrap_or_else(|_| panic!("the feed is late at batch {seq}"));
        assert_eq!(b.unwrap().unwrap().id.first_seq, seq, "node {i}");
    }
}

// ---------------------------------------------------------------------------
// Moves: the list of nodes changes

/// The cluster's nodes as a list for `icecore-node place`: (id, failure domain, address).
fn members(w: &Mesh, ids: impl Iterator<Item = usize>) -> serde_json::Value {
    let member = |i: usize| serde_json::json!({ "id": i, "domain": format!("domain-{i}"), "addr": w.addrs[i].to_string() });
    ids.map(member).collect()
}

#[when(regex = r"^(\d+) nodes? (?:is|are) added to the cluster$")]
async fn add_nodes(w: &mut Mesh, k: usize) {
    let (n, base) = (w.n, w.metrics_port - 5);
    w.began = n;
    let root = w.root().to_path_buf();
    let read = |f: &str| -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(root.join(f)).unwrap()).unwrap()
    };
    for i in n..n + k {
        w.addrs.push(
            format!("tcp://127.0.0.1:{}", base + i as u16)
                .parse()
                .unwrap(),
        );
    }
    for i in n..n + k {
        // as an operator writes it: a node's config, with the other nodes as its peers
        let mut v = read("node-0.json");
        v["id"] = i.into();
        v["domain"] = format!("domain-{i}").into();
        v["data_dir"] = root.join(format!("n{i}")).to_str().unwrap().into();
        v["listen_tcp"] = format!("127.0.0.1:{}", base + i as u16).into();
        v["listen_metrics"] = format!("127.0.0.1:{}", base + 5 + i as u16).into();
        v["peers"] = members(w, (0..n + k).filter(|&j| j != i));
        let file = root.join(format!("node-{i}.json"));
        std::fs::write(file, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    }
    // clients are told of the new nodes too
    let mut cf = read("cluster.json");
    cf["nodes"] = w.addrs.iter().map(|a| a.to_string()).collect();
    std::fs::write(
        root.join("cluster.json"),
        serde_json::to_vec_pretty(&cf).unwrap(),
    )
    .unwrap();
    let mc = MeshClient::new(w.addrs.clone(), w.token.clone()).unwrap();
    let mut mc = Arc::into_inner(mc).unwrap();
    (mc.rpc_timeout, mc.append_deadline) = (Duration::from_millis(1500), Duration::from_secs(60));
    w.client = Some(Arc::new(mc));
    w.n = n + k;
    w.procs.lock().unwrap().extend((0..k).map(|_| None));
    for i in n..n + k {
        w.start(i);
    }
    for i in n..n + k {
        w.wait_ready(i).await;
    }
}

/// Runs `icecore-node place` with `list` as its `--nodes` file: what it printed.
fn run_place(w: &Mesh, list: serde_json::Value) -> String {
    let (ok, said, err) = try_place(w, list, false);
    assert!(ok, "{said}{err}");
    said
}

#[when(
    regex = r#"^the operator gives every node the list of (?:all (\d+) nodes|the nodes other than node (\d+))(?:, with (\d+) copies of the streams "([\w/*-]+)")?$"#
)]
async fn place(w: &mut Mesh, all: String, without: String, copies: String, class: String) {
    let ids = (0..w.n).filter(|i| Some(*i) != without.parse().ok());
    assert!(all.is_empty() || all.parse() == Ok(w.n));
    // as an operator writes it: the nodes alone, or with how many nodes a stream is on
    let list = match copies.parse::<u8>() {
        Err(_) => members(w, ids),
        Ok(c) => {
            serde_json::json!({ "nodes": members(w, ids), "target_copies": 3, "copies": { class: c } })
        }
    };
    let said = run_place(w, list);
    assert!(
        said.contains(&format!("with {0} of {0} nodes", w.n)),
        "{said}"
    );
}

/// A node restarted with what it held says nothing more of a stream till it heard a peer
/// (Placement rule `restart_looks`): it has, within the bound (`icecore_looked`).
#[then(regex = r"^node (\d+) says it has heard its peers since it started, within (\d+) seconds$")]
async fn looked_within(w: &mut Mesh, node: usize, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while metric(w, node, "icecore_looked").await != 1 {
        assert!(
            Instant::now() < deadline,
            "node {node} has not heard a peer"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A node added with a config whose list its peers do not go by says nothing more of no stream
/// (Placement rule `config_agree`, `MC_move_join`): a cursor from each stream's start reads
/// the stream's batches (passed on) or is told the node is behind, never that it holds nothing
/// more; and it is behind on at least one, a stream its config's list places on it.
#[then(
    regex = r#"^node (\d+) says it is behind on, or reads, each of the streams ([\w", -]+), and holds nothing more of none$"#
)]
async fn added_says_behind(w: &mut Mesh, node: usize, streams: String) {
    let mc = w.client.clone().unwrap();
    let mut behind = 0;
    for s in streams.split([',', ' ']).filter(|s| s.starts_with('"')) {
        let stream = s.trim_matches('"');
        let req = Control::ReadCursor {
            stream: stream.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        match mc.call(node, Kind::Control, body).await {
            Err(e) if format!("{e:#}").contains("says nothing more") => behind += 1,
            Err(e) => panic!("node {node}, stream {stream:?}: {e:#}"),
            Ok(f) => assert!(
                f.kind == Kind::Batches && !f.body.is_empty(),
                "node {node} says it holds nothing more of stream {stream:?}"
            ),
        }
    }
    assert!(behind > 0, "node {node} is behind on none of {streams}");
}

/// A list of the nodes named: those it leaves out hand their streams to them.
#[when(regex = r"^the operator gives every node the list of nodes ([\d, and]+)$")]
async fn place_ids(w: &mut Mesh, which: String) {
    let t = Instant::now();
    let said = run_place(w, members(w, ids(&which).into_iter()));
    println!("the list of nodes {which} was given in {:?}", t.elapsed());
    assert!(
        said.contains(&format!("with {0} of {0} nodes", w.n)),
        "{said}"
    );
}

/// A consumer from the stream's start while it moves: polls till a poll says it is caught up
/// (an answer of "behind" is polled again), and has then delivered every acknowledged batch
/// (Placement `EndCoversAckedMoved`: a node new to the stream, one passing the read on, one not
/// yet settled, never makes it caught up short).
#[then(
    regex = r#"^a consumer of stream "([\w/-]+)" reading while the cluster settles is caught up only once it delivered every acknowledged batch$"#
)]
async fn consumer_while_settling(w: &mut Mesh, stream: String) {
    let want: u64 = (w.writers.iter().filter(|x| x.stream == stream))
        .map(|x| x.acked)
        .sum();
    let mut r = sdk(w).consumer_at(&stream, Default::default());
    let (mut got, deadline) = (0u64, Instant::now() + Duration::from_secs(120));
    loop {
        assert!(
            Instant::now() < deadline,
            "{got} of {want} delivered, and never caught up"
        );
        match r.poll(1 << 20).await {
            Ok(evs) if evs.is_empty() => break,
            Ok(evs) => got += evs.len() as u64,
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
    assert_eq!(got, want, "caught up after {got} of {want}");
}

/// The last writer appends `n` more batches to a stream whose old and new nodes share fewer than
/// its copies: each is not acknowledged (Unknown, sent again as the SDKs do) till the node that
/// takes it settles under the list (Placement rule `joint_ack`), then is; how long they waited
/// is printed.
#[when(regex = r"^the writer appends (\d+) more batches, waiting while the stream's nodes settle$")]
async fn append_while_settling(w: &mut Mesh, n: u64) {
    let started = Instant::now();
    let deadline = started + Duration::from_secs(180);
    let c = w.client();
    let ws = w.writers.last_mut().unwrap();
    let mut writer = Writer::new(c, &ws.stream, &ws.name, ws.epoch, 0, ws.copies);
    writer.next_seq = ws.acked;
    for _ in 0..n {
        let seq = writer.next_seq;
        let p = payload(&ws.name, seq, ws.size);
        let invoked = clock();
        let b = writer.encode(&[(seq, &p[..])]).unwrap();
        while let Err(e) = writer.append_encoded(&b, 1).await {
            assert!(Instant::now() < deadline, "append {seq}: {e}");
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        ws.acked = writer.next_seq;
        let item = history::Item {
            stream: ws.stream.clone(),
            log: format!("{}/{}", ws.name, ws.epoch),
            seq,
            crc: crc32c::crc32c(&p) as u64,
        };
        w.history.push(history::Event {
            op: history::Op::Append(item, history::Outcome::Acked),
            invoked,
            completed: clock(),
        });
    }
    println!(
        "{n} appends waited {:?} for the stream's nodes to settle",
        started.elapsed()
    );
}

#[when(regex = r"^the operator gives the list of all (\d+) nodes while node (\d+) is down$")]
async fn place_with_one_down(w: &mut Mesh, all: usize, down: usize) {
    assert_eq!(all, w.n);
    let said = run_place(w, members(w, 0..w.n));
    // the command says which node it did not reach, and that the others have the list
    assert!(
        said.contains(&format!("node {down} did not take the list")),
        "{said}"
    );
    assert_eq!(said.matches("did not take the list").count(), 1, "{said}");
    assert!(
        said.contains(&format!("with {} of {} nodes", w.n - 1, w.n)),
        "{said}"
    );
}

/// Runs `icecore-node place` with `list`, `--force` if `force`: whether it succeeded, and what
/// it printed and printed as errors.
fn try_place(w: &Mesh, list: serde_json::Value, force: bool) -> (bool, String, String) {
    let file = w.root().join("nodes.json");
    std::fs::write(&file, serde_json::to_vec_pretty(&list).unwrap()).unwrap();
    let out = Command::new(node_bin())
        .args(["place", "--cluster"])
        .arg(w.root().join("cluster.json"))
        .arg("--nodes")
        .arg(&file)
        .args(force.then_some("--force"))
        .output()
        .unwrap();
    let text = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    (out.status.success(), text(&out.stdout), text(&out.stderr))
}

#[then(
    regex = r"^the operator giving the list of the nodes other than node (\d+) is refused, as nodes ([\d, and]+) have not settled$"
)]
async fn place_unsettled(w: &mut Mesh, without: usize, waiting: String) {
    let list = members(w, (0..w.n).filter(|&i| i != without));
    let (ok, said, err) = try_place(w, list, false);
    assert!(!ok, "{said}");
    // the nodes that stand in the way, and what a list given now can lose
    let named = format!("nodes {:?}", ids(&waiting));
    assert!(err.contains(&named), "{err}");
    assert!(err.contains("lose acknowledged events"), "{err}");
    assert!(err.contains("--force"), "{err}");
}

#[when(regex = r"^the operator forces the list of the nodes other than node (\d+)$")]
async fn place_forced(w: &mut Mesh, without: usize) {
    let list = members(w, (0..w.n).filter(|&i| i != without));
    let (ok, said, err) = try_place(w, list, true);
    assert!(ok, "{said}{err}");
    w.placed = said;
}

#[then(regex = r"^the command says a takeover of an owned stream may lose acknowledged events$")]
async fn place_forced_says(w: &mut Mesh) {
    assert!(w.placed.contains("--force"), "{}", w.placed);
    assert!(
        w.placed.contains("may lose acknowledged events"),
        "{}",
        w.placed
    );
}

#[then(regex = r"^every node up goes by list (\d+)$")]
async fn up_goes_by(w: &mut Mesh, version: u64) {
    for i in (0..w.n).filter(|&i| w.is_up(i)) {
        match w.client().control(i, &Control::Placement).await.unwrap() {
            ControlResp::Placement { version: v, .. } => assert_eq!(v, version, "node {i}"),
            r => panic!("node {i}: {r:?}"),
        }
    }
}

/// Node ids as a scenario names them: "4", "0 and 2", "1, 3 and 4".
fn ids(s: &str) -> Vec<usize> {
    s.split([',', ' '])
        .filter(|t| !t.is_empty() && *t != "and")
        .map(|t| t.parse().unwrap())
        .collect()
}

#[when(
    regex = r#"^the operator gives the list of (?:all (\d+) nodes|nodes ([\d, and]+)), with (\d+) copies of the streams "([\w/*-]+)", while nodes ([\d, and]+) are down( and have not settled, forcing it)?$"#
)]
async fn place_with_down(
    w: &mut Mesh,
    all: String,
    some: String,
    copies: u8,
    class: String,
    down: String,
    forcing: String,
) {
    let list: Vec<usize> = match all.parse() {
        Ok(n) => (0..n).collect(),
        Err(_) => ids(&some),
    };
    let list = serde_json::json!({ "nodes": members(w, list.into_iter()), "target_copies": 3, "copies": { class: copies } });
    let (ok, said, err) = try_place(w, list, !forcing.is_empty());
    assert!(ok, "{said}{err}");
    // the nodes that are down are named, and the others have the list
    let down = ids(&down);
    for i in &down {
        assert!(
            said.contains(&format!("node {i} did not take the list")),
            "{said}"
        );
    }
    assert!(
        said.contains(&format!("with {} of {} nodes", w.n - down.len(), w.n)),
        "{said}"
    );
}

/// The entries of a node's index of one kind (`icecore_index_entries`).
pub async fn index_entries(w: &Mesh, node: usize, kind: &str) -> u64 {
    let m = scrape(w, node).await;
    let name = format!("icecore_index_entries{{kind=\"{kind}\"}}");
    let line = (series_of(&m).into_iter()).find(|l| l.split(' ').next() == Some(name.as_str()));
    let line = line.unwrap_or_else(|| panic!("node {node} has no {name}:\n{m}"));
    line.rsplit(' ').next().unwrap().parse().unwrap()
}

#[then(regex = r"^node (\d+)'s metrics count (\d+) writer logs and (\d+) batches in its index$")]
async fn index_counts(w: &mut Mesh, node: usize, logs: u64, batches: u64) {
    assert_eq!(index_entries(w, node, "writer_log").await, logs);
    assert_eq!(index_entries(w, node, "batch").await, batches);
    // nothing is sealed, in flight or superseded
    for kind in ["log_segment", "stream_segment", "pending", "dead"] {
        assert_eq!(index_entries(w, node, kind).await, 0, "{kind}");
    }
}

/// Node `i`'s batches in RAM (`icecore_index_entries{kind="batch"}`) are `n` within `secs`: a
/// retention pass moved the rest out, to be read from their segment's index.
#[then(regex = r"^within (\d+) seconds node (\d+) holds (\d+) batch(?:es)? in RAM$")]
async fn batches_in_ram(w: &mut Mesh, secs: u64, i: usize, n: u64) {
    let until = std::time::Instant::now() + Duration::from_secs(secs);
    loop {
        let got = index_entries(w, i, "batch").await;
        if got == n {
            return;
        }
        assert!(
            std::time::Instant::now() < until,
            "node {i} holds {got} batches in RAM"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The commit delay's waits a node began since its start (`icecore_commit_delay_waits_total`).
/// `icecore_logs_held_at_gap` of node `i` is `n` within `secs`.
#[then(
    regex = r"^within (\d+) seconds node (\d+)'s metrics count (\d+) writer logs? held at a gap$"
)]
async fn held_at_gap(w: &mut Mesh, secs: u64, i: usize, n: u64) {
    let until = std::time::Instant::now() + Duration::from_secs(secs);
    loop {
        let got = metric(w, i, "icecore_logs_held_at_gap").await;
        if got == n {
            return;
        }
        assert!(
            std::time::Instant::now() < until,
            "node {i} counts {got} logs held at a gap"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(regex = r"^node (\d+)'s metrics count (no wait|waits) of the commit delay$")]
async fn commit_delay_waits(w: &mut Mesh, node: usize, how: String) {
    let n = metric(w, node, "icecore_commit_delay_waits_total").await;
    assert_eq!(n > 0, how == "waits", "{n} waits");
}

/// A metric of a node without labels.
async fn metric(w: &Mesh, node: usize, name: &str) -> u64 {
    let m = scrape(w, node).await;
    let line = (series_of(&m).into_iter()).find(|l| l.split(' ').next() == Some(name));
    let line = line.unwrap_or_else(|| panic!("node {node} has no {name}:\n{m}"));
    line.rsplit(' ').next().unwrap().parse().unwrap()
}

#[then(
    regex = r#"^node (\d+) has copied forward no more than it took in, and its cap cut stream "([\w/*-]+)"$"#
)]
async fn copies_bounded(w: &mut Mesh, node: usize, stream: String) {
    let copied = metric(w, node, "icecore_retention_copied_bytes_total").await;
    let taken = metric(w, node, "icecore_wal_bytes").await - copied;
    // (and its credit at the start besides: a cap's worth, 8 MiB here)
    assert!(
        copied > 0 && copied <= taken + (8 << 20),
        "copied {copied} bytes, took in {taken}"
    );
    let cut = format!("icecore_retention_forced_total{{stream=\"{stream}\"}}");
    assert!(metric(w, node, &cut).await > 0);
}

#[then(regex = r"^node (\d+) has copied at least (\d+) MiB forward$")]
async fn copied_forward(w: &mut Mesh, node: usize, mb: u64) {
    let bytes = metric(w, node, "icecore_retention_copied_bytes_total").await;
    assert!(
        bytes >= mb << 20,
        "node {node} copied {bytes} bytes forward"
    );
}

#[then(regex = r"^node (\d+) answered every append within (\d+) seconds?$")]
async fn appends_within(w: &mut Mesh, node: usize, s: u64) {
    let all = metric(w, node, r#"icecore_append_seconds_count{outcome="ok"}"#).await;
    let within = format!(r#"icecore_append_seconds_bucket{{outcome="ok",le="{s}"}}"#);
    let within = metric(w, node, &within).await;
    assert!(all > 0, "node {node} counts no append");
    let m = scrape(w, node).await;
    let slow: Vec<&str> = (m.lines())
        .filter(|l| l.contains(r#"_bucket{outcome="ok""#) || l.contains("_seconds_sum"))
        .collect();
    assert_eq!(
        within, all,
        "appends node {node} answered within {s} s: {slow:#?}"
    );
}

#[when(regex = r"^the cluster has settled$")]
async fn settled(w: &mut Mesh) {
    // repair and hand-off run on every node until a round fetches nothing, fails nowhere and
    // no node is handing a stream off (the nodes do this by themselves, every second)
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let mut busy = vec![];
        for i in (0..w.n).filter(|&i| w.is_up(i)) {
            match w.client().control(i, &Control::Repair).await {
                Ok(ControlResp::Repair { fetched: 0, errors }) if errors.is_empty() => {}
                r => busy.push(format!("node {i}: {r:?}")),
            }
            let leaving = metric(w, i, "icecore_streams_leaving").await;
            if leaving > 0 {
                busy.push(format!("node {i} hands off {leaving} streams"));
            }
        }
        if busy.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "not settled: {busy:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[then(regex = r"^a node that was added stores one of the streams$")]
async fn added_stores(w: &mut Mesh) {
    for ws in &w.writers {
        let seqs: Vec<u64> = (0..ws.acked).collect();
        for i in w.began..w.n {
            if w.fetch(i, ws, &seqs).await.len() as u64 == ws.acked {
                return;
            }
        }
    }
    panic!("the nodes added hold none of the streams");
}

#[then(regex = r"^node (\d+) stores none of the streams$")]
async fn stores_none(w: &mut Mesh, node: usize) {
    for ws in &w.writers {
        let seqs: Vec<u64> = (0..ws.acked).collect();
        let held = w.fetch(node, ws, &seqs).await.len();
        assert_eq!(held, 0, "batches of {} on node {node}", ws.stream);
    }
}

#[then(regex = r"^every node's metrics say it goes by list (\d+) and hands off no stream$")]
async fn goes_by(w: &mut Mesh, version: u64) {
    for i in 0..w.n {
        assert_eq!(
            metric(w, i, "icecore_placement_version").await,
            version,
            "node {i}"
        );
        assert_eq!(metric(w, i, "icecore_streams_leaving").await, 0, "node {i}");
    }
}

// Re-sent context stored once, through the SDK (features/extents.feature)

/// The requests of an agent's session: each is the conversation's last 20 messages of 2 KB
/// (older tool output is dropped, as agents do) with what is new.
#[cfg(feature = "agents")]
fn session(calls: usize) -> Vec<Vec<u8>> {
    let mut x = 0x2545_F491_4F6C_DD1Du64 ^ calls as u64;
    let mut msgs: Vec<Vec<u8>> = vec![];
    (0..calls)
        .map(|i| {
            let mut msg = vec![0u8; 2000];
            for b in &mut msg {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                *b = x as u8;
            }
            msgs.push(msg);
            let head = format!("{{\"call\":{i},\"system\":\"you are an agent\",\"messages\":[");
            let window = &msgs[msgs.len().saturating_sub(20)..];
            [head.as_bytes(), &window.concat(), b"]}"].concat()
        })
        .collect()
}

#[cfg(feature = "agents")]
#[when(
    regex = r#"^the SDK sends a session of (\d+) requests to stream "([\w/-]+)" as an extents producer(?: that resets every (\d+) requests)?$"#
)]
async fn sdk_sends_session(w: &mut Mesh, calls: usize, stream: String, reset: String) {
    w.session = session(calls);
    let mut p = sdk(w).producer(&stream, "agent");
    p.set_extents(Some(icecore_wire::extents::Extents {
        reset_events: reset.parse().unwrap_or(64),
        ..Default::default()
    }));
    for (i, e) in w.session.iter().enumerate() {
        p.send(i as u64, b"", e);
        // (several batches in flight, and a reader's poll that ends inside the session)
        if i % 10 == 9 {
            p.flush().await.unwrap();
        }
    }
    p.sync().await.unwrap();
    w.producer = Some(p);
}

/// Every request an extents reader gets from `cursor` on, where it then stands, and how many
/// events it passed over.
#[cfg(feature = "agents")]
async fn extents_read(
    w: &Mesh,
    stream: &str,
    cursor: icecore_client::Cursor,
    polls: Option<usize>,
) -> (Vec<Vec<u8>>, icecore_client::Cursor, u64) {
    let mut c = sdk(w).consumer_at(stream, cursor);
    c.set_extents(true);
    let mut out = vec![];
    for _ in 0..polls.unwrap_or(usize::MAX) {
        // (a reader that stops takes a batch a poll)
        let max = if polls.is_some() { 1 } else { 256 << 10 };
        let evs = c.poll(max).await.unwrap();
        if evs.is_empty() && polls.is_none() {
            break;
        }
        out.extend(evs.into_iter().map(|e| e.payload.to_vec()));
    }
    (out, c.cursor().clone(), c.passed_over())
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^an extents SDK reader reads the session's requests from stream "([\w/-]+)", byte for byte$"#
)]
async fn extents_reads_all(w: &mut Mesh, stream: String) {
    let (got, _, passed) = extents_read(w, &stream, Default::default(), None).await;
    assert_eq!(got.len(), w.session.len());
    assert!(got == w.session && passed == 0);
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^an extents SDK reader that stops inside the session and resumes from its position reads every request of stream "([\w/-]+)" once$"#
)]
async fn extents_resumes(w: &mut Mesh, stream: String) {
    // three batches in: inside the session, and inside an arena
    let (some, at, _) = extents_read(w, &stream, Default::default(), Some(3)).await;
    assert!(
        !some.is_empty() && some.len() < w.session.len(),
        "{}",
        some.len()
    );
    let (rest, _, _) = extents_read(w, &stream, at, None).await;
    assert!([some, rest].concat() == w.session);
}

#[then(regex = r#"^stream "([\w/-]+)" holds less than a tenth of the bytes the session sent$"#)]
async fn stored_a_tenth(w: &mut Mesh, stream: String) {
    // what a reader without the mode is served: the events as they are stored
    let mut c = sdk(w).consumer_at(&stream, Default::default());
    let mut stored = 0;
    loop {
        let evs = c.poll(4 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        stored += evs.iter().map(|e| e.payload.len()).sum::<usize>();
    }
    let sent: usize = w.session.iter().map(|e| e.len()).sum();
    assert!(stored > 0 && stored * 10 < sent, "{stored} of {sent}");
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^an extents SDK reader of stream "([\w/-]+)" reads the session's newest requests whole, from a reset on, passing over fewer than (\d+)$"#
)]
async fn extents_reads_after_trim(w: &mut Mesh, stream: String, reset: usize) {
    let (got, _, passed) = extents_read(w, &stream, Default::default(), None).await;
    let first = w.session.len() - got.len();
    assert!(
        first > 0,
        "retention cut nothing: the scenario tests nothing"
    );
    assert!(got.len() >= 100, "{} requests", got.len());
    assert!(got == w.session[first..], "the newest {}, whole", got.len());
    assert_eq!(first % reset, 0, "the first is a reset");
    assert!((passed as usize) < reset, "{passed} passed over");
}

#[then(
    regex = r"^the extents producer's next request fails, and it refuses every request after it$"
)]
async fn extents_producer_stops(w: &mut Mesh) {
    let p = w.producer.as_mut().unwrap();
    p.send(0, b"", &w.session[0]);
    let e = p.sync().await.unwrap_err();
    assert!(!format!("{e:#}").contains("sends nothing more"), "{e:#}");
    p.send(0, b"", &w.session[1]);
    let e = p.sync().await.unwrap_err();
    assert!(format!("{e:#}").contains("sends nothing more"), "{e:#}");
}

/// Where request `n` of the stream's session is stored: its writer log's epoch (as any
/// reader of the stream sees it on an event) and the request's first sequence number (a
/// request is one stored event here: none is over a chunk).
#[cfg(feature = "agents")]
async fn request_at(w: &Mesh, stream: &str, n: u64) -> (u64, u64) {
    let mut c = sdk(w).consumer_at(stream, Default::default());
    let evs = c.poll(1).await.unwrap();
    (evs[0].epoch, n)
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^a reader without the SDK's state gets request (\d+) of stream "([\w/-]+)" from a node, byte for byte$"#
)]
async fn node_rebuilds(w: &mut Mesh, n: u64, stream: String) {
    let (epoch, seq) = request_at(w, &stream, n).await;
    let got = sdk(w).event(&stream, "agent", epoch, seq).await.unwrap();
    assert!(
        got.as_deref() == Some(&w.session[n as usize][..]),
        "request {n}"
    );
}

#[cfg(feature = "agents")]
#[then(regex = r#"^a node answers that request (\d+) of stream "([\w/-]+)" is gone$"#)]
async fn node_says_gone(w: &mut Mesh, n: u64, stream: String) {
    let (epoch, seq) = request_at(w, &stream, n).await;
    assert_eq!(
        sdk(w).event(&stream, "agent", epoch, seq).await.unwrap(),
        None
    );
}

/// A request as an SDK of the extents codec's format version 1 (arena recipes) stored it: a
/// root of one request, made by that codec's encoder (`icecore_extents::Encoder`) before the
/// trace codec (version 2) replaced it.
const V1_REQUEST: &str = "010001000032320a2e50d3033872d67b2273797374656d223a22796f752061726520616e206167656e74222c226d65737361676573223a5b2268656c6c6f225d7d";

/// `V1_REQUEST` as that SDK stored it: a whole event's chunk tag, then the encoded request.
fn v1_stored_event() -> Vec<u8> {
    let v1 = (0..V1_REQUEST.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&V1_REQUEST[i..i + 2], 16).unwrap());
    std::iter::once(icecore_wire::chunks::WHOLE)
        .chain(v1)
        .collect()
}

#[when(regex = r#"^stream "([\w/-]+)" holds a request an SDK of format version 1 stored$"#)]
async fn v1_stored(w: &mut Mesh, stream: String) {
    let mut p = sdk(w).producer(&stream, "agent");
    p.send(0, b"", &v1_stored_event());
    p.sync().await.unwrap();
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^an extents SDK reader of stream "([\w/-]+)" is refused, naming format version 1, and gets no request$"#
)]
async fn v1_refused_to_reader(w: &mut Mesh, stream: String) {
    let mut c = sdk(w).consumer_at(&stream, Default::default());
    c.set_extents(true);
    let (mut got, mut errs) = (0, vec![]);
    for _ in 0..3 {
        match c.poll(1 << 20).await {
            Ok(evs) => got += evs.len(),
            Err(e) => errs.push(format!("{e:#}")),
        }
    }
    assert_eq!(got, 0, "a request of version 1 read as other bytes");
    assert!(errs.iter().any(|e| e.contains("version 1")), "{errs:?}");
}

#[cfg(feature = "agents")]
#[when(
    regex = r#"^the SDK sends (\d+) requests of (\d+) MiB of zeros to stream "([\w/-]+)" as an extents producer that never resets$"#
)]
async fn sdk_sends_zeros(w: &mut Mesh, calls: usize, mib: usize, stream: String) {
    w.session = vec![vec![0; mib << 20]; calls];
    let mut p = sdk(w).producer(&stream, "agent");
    // (one chain however long: the SDK's default would start another past 32 MiB)
    p.set_extents(Some(icecore_wire::extents::Extents {
        reset_events: 64,
        arena_bytes: usize::MAX,
    }));
    for (i, e) in w.session.iter().enumerate() {
        p.send(i as u64, b"", e);
    }
    p.sync().await.unwrap();
}

#[cfg(feature = "agents")]
#[then(regex = r#"^a node refuses request (\d+) of stream "([\w/-]+)", told "([^"]+)"$"#)]
async fn node_refuses_event(w: &mut Mesh, n: u64, stream: String, said: String) {
    let (epoch, seq) = request_at(w, &stream, n).await;
    let e = sdk(w).event(&stream, "agent", epoch, seq).await;
    let e = format!("{:#}", e.map(|b| b.map(|b| b.len())).expect_err("rebuilt"));
    assert!(e.contains(&said), "{e}");
}

#[cfg(feature = "agents")]
#[then(regex = r#"^a node refuses request (\d+) of stream "([\w/-]+)", naming format version 1$"#)]
async fn v1_refused_by_node(w: &mut Mesh, n: u64, stream: String) {
    let (epoch, seq) = request_at(w, &stream, n).await;
    let e = sdk(w).event(&stream, "agent", epoch, seq).await;
    let e = format!("{:#}", e.expect_err("a request of version 1 rebuilt"));
    assert!(e.contains("version 1"), "{e}");
}

// ---------------------------------------------------------------------------
// Upgrade and rollback (features/upgrade.feature)

#[given(regex = r"^nodes of the previous release$")]
async fn previous_release(w: &mut Mesh) {
    // (CI builds it in a step of its own and caches it; the script is a `test -x` then)
    let out = Command::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/previous-node.sh"
    ))
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    w.previous = Some(String::from_utf8(out.stdout).unwrap().trim().into());
    w.older = true;
}

/// The release this one comes from, whose control plane's messages are this one's (the
/// pinned previous release's are not: nodes of the two exchange none, docs/ARCHITECTURE.md):
/// the commit where this branch leaves main, or on main the commit before.
#[given(regex = r"^nodes of the commit this release comes from$")]
async fn base_release(w: &mut Mesh) {
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    let head = git(&["rev-parse", "HEAD"]);
    let base = match git(&["merge-base", "HEAD", "origin/main"]) {
        b if b == head => git(&["rev-parse", "HEAD^"]),
        b => b,
    };
    let out = Command::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/previous-node.sh"
    ))
    .arg(&base)
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    w.previous = Some(String::from_utf8(out.stdout).unwrap().trim().into());
    w.older = true;
}

/// The nodes start on the build with `agents` (this test's own `icecore-node`), and
/// `node N is restarted on the build without agents` moves one to `ICECORE_NODE_BIN`, the build
/// without it (features/no-agents.feature, and ci.yml's shard of nodes without it): `previous` and
/// `upgraded` as a release's.
#[given(regex = r"^nodes of the build with agents$")]
async fn icecore_build(w: &mut Mesh) {
    w.previous = Some(env!("CARGO_BIN_EXE_icecore-node").into());
}

/// The Core node, the cluster binary without the `tenants` feature (`ICECORE_CORE_NODE_BIN`, else
/// the one `scripts/acceptance-bins.sh` leaves in `target/core`).
fn core_bin() -> PathBuf {
    std::env::var_os("ICECORE_CORE_NODE_BIN").map_or_else(
        || Path::new(env!("CARGO_BIN_EXE_icecore-node")).with_file_name("../core/debug/icecore-node"),
        PathBuf::from,
    )
}

/// `node N is restarted on the Core build`: the others stay on the node they were (features/
/// upgrade.feature). `node N is restarted on the Enterprise edition` takes it back.
#[when(regex = r"^node (\d+) is restarted on the Core build$")]
async fn restart_on_core(w: &mut Mesh, i: usize) {
    w.kill(i);
    w.previous = Some(core_bin());
    w.upgraded = (0..w.n).filter(|&j| j != i).collect();
    w.start(i);
}

#[when(regex = r"^node (\d+) is restarted on the build without agents$")]
async fn restart_without_agents(w: &mut Mesh, i: usize) {
    on_release(w, i, "this");
    w.wait_ready(i).await;
}

/// Through the nodes with `agents` alone (a node without agents refuses it before it proposes): a copy of
/// cluster.json that names only them.
#[when(
    regex = r#"^the operator gives tenant "(\w+)" an extents class through the nodes with agents$"#
)]
async fn give_extents_class(w: &mut Mesh, tenant: String) {
    let p = w.root().join("cluster.json");
    let mut cf: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    let nodes = cf["nodes"].as_array().unwrap().iter().enumerate();
    let icecore = nodes
        .filter(|(i, _)| !w.upgraded.contains(i))
        .map(|(_, a)| a.clone());
    cf["nodes"] = icecore.collect();
    let file = w.root().join("cluster-icecore.json");
    std::fs::write(&file, serde_json::to_vec(&cf).unwrap()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let out = Command::new(node_bin())
            .args([
                "class",
                "--tenant",
                &tenant,
                "--retention-s",
                "60",
                "--extents",
            ])
            .arg("--cluster")
            .arg(&file)
            .output()
            .unwrap();
        if out.status.success() {
            return;
        }
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(Instant::now() < deadline, "{said}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The nodes start on the Community binary (`community_bin`, as `previous`), until `node N is
/// restarted on the Enterprise edition`: from then on every node, and every node added, is
/// Enterprise, until one is started on the Community edition again (features/import.feature).
#[given(regex = r"^nodes of the Community edition$")]
async fn community_nodes(w: &mut Mesh) {
    w.previous = Some(community_bin());
}

#[when(regex = r"^node (\d+) is (?:re)?started on the (Enterprise|Community) edition$")]
async fn restart_on_edition(w: &mut Mesh, i: usize, edition: String) {
    w.kill(i);
    (w.previous, w.upgraded) = match edition.as_str() {
        "Enterprise" => (None, Default::default()),
        _ => (
            Some(community_bin()),
            (0..w.n).filter(|&j| j != i).collect(),
        ),
    };
    w.start(i);
    w.wait_ready(i).await;
}

/// The operator's export of a stopped node of the cluster to one file, with its config: the
/// Enterprise node's `backup`, which the Community node's `restore` takes.
#[when(
    regex = r#"^the operator exports node (\d+) to "([\w.-]+)" with the Enterprise node( though it is not the cluster's whole)?$"#
)]
async fn export_node(w: &mut Mesh, i: usize, file: String, partial: String) {
    let mut cmd = Command::new(node_bin());
    cmd.args(["backup", "--config"])
        .arg(w.root().join(format!("node-{i}.json")))
        .arg("--to")
        .arg(w.root().join(file));
    if !partial.is_empty() {
        cmd.arg("--partial");
    }
    let out = cmd.output().unwrap();
    let said =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}");
}

#[then(
    regex = r#"^the operator's export of node (\d+) with the Enterprise node is refused, saying "([^"]+)", and writes no file$"#
)]
async fn export_refused(w: &mut Mesh, i: usize, msg: String) {
    let to = w.root().join("refused.backup");
    let out = Command::new(node_bin())
        .args(["backup", "--config"])
        .arg(w.root().join(format!("node-{i}.json")))
        .arg("--to")
        .arg(&to)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && said.contains(&msg), "{said}");
    assert!(!to.exists(), "an export was written");
}

#[then(
    regex = r#"^a reader resuming from reader group "(\w+)"'s position reads batches (\d+) to (\d+) of the writer's stream from node (\d+)$"#
)]
async fn resumes_from_position(w: &mut Mesh, group: String, from: u64, to: u64, i: usize) {
    let stream = w.writers.last().unwrap().stream.clone();
    let q = Control::Position {
        group,
        stream: stream.clone(),
    };
    let at = w
        .client()
        .control(i, &q)
        .await
        .unwrap()
        .cursor()
        .expect("a position");
    let seqs = cursor_seqs_from(w, i, &stream, at).await;
    assert_eq!(seqs, (from..=to).collect::<Vec<_>>(), "node {i}");
}

/// The writer's batch at `seq` under its identity with other bytes: a conflict, never a duplicate.
#[then(
    regex = r#"^a zstd batch to stream "([\w/-]+)" with 1 copy is (refused|acknowledged) by node (\d+), which serves (nothing of it|it)$"#
)]
async fn zstd_batch(w: &mut Mesh, stream: String, how: String, i: usize, _serves: String) {
    let log = LogId {
        stream: stream.clone(),
        writer: "zw".into(),
        epoch: 1,
    };
    let b = Batch::encode_with(BatchCodec::Zstd, &log, 0, &[(1, &b""[..], &[7u8; 500][..])]);
    let r = w.client().append(i, &b.unwrap(), 1).await;
    let held = tenant_read(&w.client(), i, &stream).await.unwrap();
    match how == "acknowledged" {
        true => assert!(r.is_ok() && held == [0], "node {i}: {r:?}, holds {held:?}"),
        false => assert!(
            r.is_err() && held.is_empty(),
            "node {i}: {r:?}, holds {held:?}"
        ),
    }
}

#[then(
    regex = r#"^a retry of batch (\d+) of stream "([\w/-]+)" with other bytes is refused by node (\d+)$"#
)]
async fn retry_other_bytes(w: &mut Mesh, seq: u64, stream: String, i: usize) {
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    let log = LogId {
        stream: ws.stream.clone(),
        writer: ws.name.clone(),
        epoch: ws.epoch,
    };
    let other = vec![0xa5; ws.size];
    let b = Batch::encode(&log, seq, &[(seq, &other[..])]).unwrap();
    let r = w.client().append(i, &b, ws.copies).await;
    let refused =
        (r.as_ref().err()).and_then(|e| e.downcast_ref::<icecore_cluster::client::Refused>());
    assert!(
        refused.is_some_and(|x| x.0.status == AckStatus::Conflict),
        "node {i} took other bytes as batch {seq}, or not as a conflict: {r:?}"
    );
}

fn on_release(w: &mut Mesh, i: usize, release: &str) {
    w.kill(i);
    match release {
        "this" => w.upgraded.insert(i),
        _ => w.upgraded.remove(&i),
    };
    w.start(i);
}

/// A rollback across segment format 2: the previous release reads format 1 alone. Node
/// `i`, restarted on it, exits, saying a segment is of format 2, and leaves every file of its
/// data directory as it was; it is restarted on this release then.
#[when(
    regex = r"^node (\d+) is restarted on the previous release, which refuses its log loudly and changes nothing, and then on this release$"
)]
async fn rollback_refused(w: &mut Mesh, i: usize) {
    let dir = w
        .root()
        .join(node_config(w, i).1["data_dir"].as_str().unwrap());
    w.kill(i);
    let before = files_of(&dir);
    w.upgraded.remove(&i);
    w.start(i);
    let deadline = Instant::now() + Duration::from_secs(60);
    let st = loop {
        let st = w.procs.lock().unwrap()[i]
            .as_mut()
            .unwrap()
            .try_wait()
            .unwrap();
        if let Some(st) = st {
            break st;
        }
        assert!(
            Instant::now() < deadline,
            "the previous release serves a log of format 3"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let log = w.node_log(i);
    assert!(
        !st.success(),
        "the previous release exited successfully: {log}"
    );
    assert!(
        // (segment format 3, an earlier change: a format past 2 the previous release reads none of)
        log.contains("is format 3: this node reads format 1"),
        "{log}"
    );
    assert_eq!(
        files_of(&dir),
        before,
        "the previous release changed the data directory"
    );
    w.procs.lock().unwrap()[i] = None;
    w.upgraded.insert(i);
    w.start(i);
    w.wait_ready(i).await;
}

/// The files a node of the previous release kept beside streams.redb, which this release
/// carries into it (streams.redb 11): each node's data directory holds both, or neither.
#[then(regex = r"^(every|no) node's data directory holds owned.redb (?:and|or) placement.json$")]
async fn files_carried(w: &mut Mesh, which: String) {
    for i in 0..w.procs.lock().unwrap().len() {
        let dir = (w.root()).join(node_config(w, i).1["data_dir"].as_str().unwrap());
        for f in ["owned.redb", "placement.json"] {
            assert_eq!(
                dir.join(f).exists(),
                which == "every",
                "node {i}: {f} in {}",
                dir.display()
            );
        }
    }
}

/// Keyed events written as a client's batches are, one batch each, in the order given: in
/// batch format 2, which both releases take (no SDK: the previous release takes neither its
/// zstd batches nor format 3).
#[when(regex = r#"^a writer puts (.+) to stream "([\w/-]+)", a batch each$"#)]
async fn puts_raw(w: &mut Mesh, kvs: String, stream: String) {
    // (an epoch of its own each step, and times in the order given: the newest by its order)
    let now = std::time::SystemTime::UNIX_EPOCH
        .elapsed()
        .unwrap()
        .as_millis() as u64;
    let log = LogId {
        stream,
        writer: "putter".into(),
        epoch: now,
    };
    for (seq, kv) in kvs.split(", ").enumerate() {
        let (k, v) = kv.split_once(" = ").unwrap();
        let (k, v): (u8, u8) = (k.parse().unwrap(), v.parse().unwrap());
        let (seq, time) = (seq as u64, now + seq as u64);
        let batch = Batch::encode_keyed_v2(&log, seq, &[(time, &[k][..], &[v][..])]);
        w.client().append(0, &batch.unwrap(), 3).await.unwrap();
    }
}

/// The file a node of the previous release kept a compacted stream's snapshot in, which this
/// release carries into streams.redb (12): each node's data directory holds it, or none does.
#[then(regex = r#"^(every|no) node's data directory holds a snapshot file of stream "([\w/-]+)"$"#)]
async fn snapshot_files(w: &mut Mesh, which: String, stream: String) {
    let hex: String = stream.bytes().map(|b| format!("{b:02x}")).collect();
    for i in 0..w.procs.lock().unwrap().len() {
        let dir = (w.root()).join(node_config(w, i).1["data_dir"].as_str().unwrap());
        let f = dir.join(format!("compact/{hex}.snap"));
        assert_eq!(f.exists(), which == "every", "node {i}: {}", f.display());
    }
}

#[when(regex = r"^node (\d+) is restarted on (this|the previous) release$")]
async fn restart_on(w: &mut Mesh, i: usize, release: String) {
    on_release(w, i, &release);
    w.wait_ready(i).await;
}

#[when(regex = r#"^the node that does not store stream "([\w/-]+)" is restarted on this release$"#)]
async fn restart_not_storing(w: &mut Mesh, stream: String) {
    let i = w.not_storing(&stream).await;
    on_release(w, i, "this");
    w.wait_ready(i).await;
}

#[when(
    regex = r#"^a reader tails stream "([\w/-]+)" from its start through a node of the previous release$"#
)]
async fn tail_through_previous(w: &mut Mesh, stream: String) {
    let i = (0..w.n)
        .find(|i| !w.upgraded.contains(i))
        .expect("a node of the previous release");
    tail_from_start(w, stream, i).await;
}

#[when(regex = r#"^the nodes that store stream "([\w/-]+)" are restarted on this release$"#)]
async fn restart_storing(w: &mut Mesh, stream: String) {
    for i in w.storing(&stream).await {
        on_release(w, i, "this");
        w.wait_ready(i).await;
    }
}

/// The two nodes that hold the first record of tenant `tenant`'s audit stream (kept on 2
/// copies), by what each answers for itself (`Control::Fetch` is never passed on).
async fn audit_storing(w: &Mesh, tenant: &str) -> Vec<usize> {
    let id = BatchId {
        log: LogId {
            stream: format!("{tenant}/_audit"),
            writer: "audit".into(),
            epoch: u64::MAX - 1,
        },
        first_seq: 0,
    };
    let body = Bytes::from(serde_json::to_vec(&Control::Fetch { ids: vec![id] }).unwrap());
    // (both its copies: the second may be on its way)
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut on = vec![];
        for i in (0..w.n).filter(|&i| Some(i) != w.killed && Some(i) != w.stopped) {
            let f = w
                .client()
                .call(i, Kind::Control, body.clone())
                .await
                .expect("fetch");
            if f.kind == Kind::Batches && !f.body.is_empty() {
                on.push(i);
            }
        }
        if on.len() == 2 {
            return on;
        }
        assert!(
            Instant::now() < deadline,
            "{tenant}'s audit stream on nodes {on:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[when(
    regex = r#"^the node that stores tenant "(\w+)"'s audit stream and does not lead the control plane is frozen$"#
)]
async fn stop_storing_follower(w: &mut Mesh, tenant: String) {
    let storing = audit_storing(w, &tenant).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    let leader = loop {
        let mut leader = None;
        for i in 0..w.n {
            if gauge(w, i, "icecore_control_leader").await == 1.0 {
                leader = Some(i);
            }
        }
        if let Some(l) = leader {
            break l;
        }
        assert!(Instant::now() < deadline, "no node leads the control plane");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let i = *storing.iter().find(|&&i| i != leader).unwrap();
    signal(w, i, "STOP");
    w.stopped = Some(i);
}

/// Every node stopped, its config's elections set, and started again: the node that stores
/// none of the tenant's audit stream is slow to stand, so a node that stores it leads.
#[when(
    regex = r#"^the cluster is restarted with the control plane's elections at (\d+) to (\d+) ms on the node that does not store tenant "(\w+)"'s audit stream, and at (\d+) to (\d+) ms on the others$"#
)]
async fn restart_all_elections(
    w: &mut Mesh,
    slow_low: u64,
    slow_high: u64,
    tenant: String,
    quick_low: u64,
    quick_high: u64,
) {
    let storing = audit_storing(w, &tenant).await;
    for i in 0..w.n {
        w.kill(i);
        let (low, high) = match storing.contains(&i) {
            true => (quick_low, quick_high),
            false => (slow_low, slow_high),
        };
        control_elections(w, i, low, high).await;
    }
    for i in 0..w.n {
        w.start(i);
    }
    for i in 0..w.n {
        w.wait_ready(i).await;
    }
}

#[when(regex = r"^the frozen node is restarted$")]
async fn restart_frozen(w: &mut Mesh) {
    let i = w.stopped.take().unwrap();
    w.kill(i);
    w.start(i);
    w.wait_ready(i).await;
}

/// The node neither killed nor frozen, which stores none of the tenant's audit stream (its
/// two nodes are those), restarted on this release.
#[when(
    regex = r#"^the node that does not store tenant "(\w+)"'s audit stream is restarted on this release, with the control plane's elections at (\d+) to (\d+) ms$"#
)]
async fn restart_not_storing_audit(w: &mut Mesh, _tenant: String, low: u64, high: u64) {
    let i = (0..w.n)
        .find(|&i| Some(i) != w.killed && Some(i) != w.stopped)
        .unwrap();
    control_elections(w, i, low, high).await;
    on_release(w, i, "this");
    w.wait_ready(i).await;
}

#[then(
    regex = r"^the metrics of the node that leads the control plane say an audit record is pending$"
)]
async fn audit_pending_on_leader(w: &mut Mesh) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        for i in (0..w.n).filter(|&i| Some(i) != w.stopped) {
            if gauge(w, i, "icecore_control_leader").await == 1.0
                && metric(w, i, "icecore_audit_pending").await > 0
            {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "no leader has an audit record pending"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A node of this release leads the control plane, and has had time to build the record
/// again and append it.
#[then(regex = r"^the node of this release leads the control plane$")]
async fn upgraded_leads(w: &mut Mesh) {
    let i = *w.upgraded.iter().next().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while gauge(w, i, "icecore_control_leader").await != 1.0 {
        assert!(
            Instant::now() < deadline,
            "node {i} does not lead the control plane"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // (passes of its audit drain: it appends every `AUDIT_MS`, 250 ms, while one is pending)
    tokio::time::sleep(Duration::from_secs(2)).await;
}

#[then(regex = r"^the metrics of every node say no audit record was dropped$")]
async fn no_audit_dropped(w: &mut Mesh) {
    for i in 0..w.n {
        assert_eq!(
            metric(w, i, "icecore_audit_dropped_total").await,
            0,
            "node {i}"
        );
    }
}

/// The read an SDK of this release sends, over TCP to that node: answered as a plain read
/// (the node in between takes no times), and a second time on the same connection.
#[then(
    regex = r#"^a read of stream "([\w/-]+)" that asks for the nodes' times, sent to a node of the previous release that does not store it, is answered with every batch, twice$"#
)]
async fn timed_read_through_previous(w: &mut Mesh, stream: String) {
    let on = w.storing(&stream).await;
    let i = (0..w.n)
        .find(|i| !w.upgraded.contains(i) && !on.contains(i))
        .expect("a node of the previous release that does not store the stream");
    let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
    let read = Control::ReadCursor {
        stream: stream.clone(),
        cursor: vec![],
        max_bytes: 1 << 20,
        times: true,
    };
    let c = w.client();
    for round in 0..2 {
        let body = Bytes::from(serde_json::to_vec(&read).unwrap());
        let f = c.call(i, Kind::Control, body).await.unwrap();
        assert_eq!(
            f.kind,
            Kind::Batches,
            "round {round}: {}",
            String::from_utf8_lossy(&f.body)
        );
        let mut body = &f.body[..];
        let mut n = 0;
        while body.len() >= 4 {
            let len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
            body = &body[4 + len..];
            n += 1;
        }
        assert_eq!(n as u64, ws.acked, "round {round}");
    }
}

/// A rollout as an operator does it, with a client writing all the while. While a node is
/// down every acknowledged batch is served by a node that is up (in the writer's order, once);
/// once it is back and repair has run, by every node. A release's or a build's: the build without
/// `agents` is rolled out as this release is (features/no-agents.feature, the design notes
/// §7.1.3), over nodes of the build with it.
#[when(
    regex = r"^(each node in turn|node (\d+)) is restarted on (this release|the previous release|the build without agents|the build with agents) while a writer appends with (\d+) copies$"
)]
async fn roll(w: &mut Mesh, _which: String, node: String, release: String, copies: u8) {
    let release = match release.as_str() {
        "this release" | "the build without agents" => "this",
        _ => "previous",
    };
    let i = match w.writers.last() {
        Some(_) => w.writers.len() - 1,
        None => new_writer(w, 1000, copies),
    };
    let (ws, c) = (&w.writers[i], w.client());
    let (name, size, epoch, from, old) =
        (ws.name.clone(), ws.size, ws.epoch, ws.acked, ws.format_2);
    let acked = Arc::new(std::sync::atomic::AtomicU64::new(from));
    let stop = Arc::new(AtomicBool::new(false));
    let (a, s) = (acked.clone(), stop.clone());
    let mut writer = tokio::spawn(async move {
        let mut wr = Writer::new(c, "s", &name, epoch, 0, copies);
        wr.next_seq = from;
        while !s.load(Ordering::Acquire) {
            let seq = wr.next_seq;
            let p = payload(&name, seq, size);
            let b = wr.encode(&[(seq, &p[..])]).unwrap();
            let b = if old { format_2(&b) } else { b };
            wr.append_encoded(&b, 1)
                .await
                .unwrap_or_else(|e| panic!("append {seq}: {e}"));
            a.store(wr.next_seq, Ordering::Release);
        }
    });
    let nodes = match node.parse::<usize>() {
        Ok(i) => vec![i],
        Err(_) => (0..w.n).collect(),
    };
    for i in nodes {
        // the restart lands while the writer appends: once it has been acknowledged again
        let (since, deadline) = (
            acked.load(Ordering::Acquire),
            Instant::now() + Duration::from_secs(30),
        );
        while acked.load(Ordering::Acquire) < since + 20 {
            if writer.is_finished() {
                // it ends only by panicking: its own error, not a timeout
                let e = (&mut writer).await.expect_err("the writer stopped");
                std::panic::resume_unwind(e.into_panic());
            }
            assert!(Instant::now() < deadline, "the writer is not acknowledged");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        on_release(w, i, release);
        let told = acked.load(Ordering::Acquire);
        let mut up = std::collections::BTreeSet::new();
        for j in (0..w.n).filter(|&j| j != i) {
            let got = tenant_read(&w.client(), j, "s").await.unwrap();
            assert!(got.is_sorted_by(|a, b| a < b), "node {j} serves {got:?}");
            up.extend(got);
        }
        let lost: Vec<u64> = (0..told).filter(|s| !up.contains(s)).take(5).collect();
        assert!(lost.is_empty(), "node {i} down: no node serves {lost:?}");
        w.wait_ready(i).await;
        let told = acked.load(Ordering::Acquire);
        let deadline = Instant::now() + Duration::from_secs(60);
        for j in 0..w.n {
            loop {
                let got = tenant_read(&w.client(), j, "s").await.unwrap_or_default();
                assert!(got.is_sorted_by(|a, b| a < b), "node {j} serves {got:?}");
                if got.len() as u64 >= told {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "node {j}: {} of {told}",
                    got.len()
                );
                let _ = w.client().control(j, &Control::Repair).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    stop.store(true, Ordering::Release);
    writer.await.unwrap();
    w.writers[i].acked = acked.load(Ordering::Acquire);
}

// ---------------------------------------------------------------------------
// Power cuts (features/lostwrites.feature, lostwrites.rs)

#[given(
    regex = r"^a filesystem that (?:loses unsynced writes|can fill up|can fail an fsync)(, and keeps a part of them)?$"
)]
async fn lossy(w: &mut Mesh, part: String) {
    w.lossy = Some(match part.is_empty() {
        true => lostwrites::Lose::All,
        false => lostwrites::Lose::Some,
    });
}

#[given(
    regex = r"^nodes whose feeds of several streams wait (\d+) ms after a wake before they read$"
)]
async fn feed_wake(w: &mut Mesh, ms: u64) {
    w.feed_wake_ms = ms;
}

#[given(regex = r"^nodes that acknowledge a write up to (\d+) ms before its fsync$")]
async fn write_caching(w: &mut Mesh, ms: u64) {
    w.flush_delay_ms = ms;
}

/// The shim checked against a process that is not a node: every call it stands in for, once
/// synced and once not.
#[when(
    regex = r"^a process writes, renames and removes files, syncing some, and the power is cut$"
)]
async fn shim_self_check(w: &mut Mesh) {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().join("d");
    std::fs::create_dir(&d).unwrap();
    for f in ["old", "gone", "replaced", "shrunk"] {
        std::fs::write(d.join(f), f.repeat(1000)).unwrap();
    }
    let script = r#"
import os, sys
os.chdir(sys.argv[1]); d = sys.argv[1] + "/"
def put(name, data, sync, at=None, flags=os.O_WRONLY | os.O_CREAT):
    fd = os.open(d + name, flags)
    os.write(fd, data) if at is None else os.pwrite(fd, data, at)
    if sync: os.fsync(fd)
    os.close(fd)
def sync_dir():
    fd = os.open(d, os.O_RDONLY); os.fsync(fd); os.close(fd)
put("synced", b"kept" * 1000, True)            # created, written and synced: stays
os.rename(d + "synced", d + "renamed-synced")  # renamed, the directory synced: stays renamed
sync_dir()
put("old", b"NEW!", True, at=0)                # an overwrite that was synced: stays
put("old", b"lost", False, at=8)               # one that was not: the old bytes are back
put("unsynced", b"x" * 5000, False)            # created and never synced: gone
put("replaced", b"y", False, flags=os.O_WRONLY | os.O_TRUNC)  # truncated on open: whole again
fd = os.open(d + "shrunk", os.O_WRONLY); os.ftruncate(fd, 10); os.close(fd)  # and by ftruncate
os.unlink(d + "gone")                          # removed, the directory not synced: back
os.rename(d + "renamed-synced", d + "renamed-unsynced")  # renamed, not synced: the old name
os.kill(os.getpid(), 9)
"#;
    let mut cmd = Command::new("python3");
    cmd.args(["-c", script]).arg(&d);
    lostwrites::preload(&mut cmd, &d);
    assert!(!cmd.status().unwrap().success(), "it kills itself");
    w.lost = lostwrites::cut(&d, w.lossy.unwrap());
    w.dir = Some(dir);
}

#[then(regex = r"^what it synced is there and nothing else of what it did$")]
async fn shim_kept(w: &mut Mesh) {
    let d = w.root().join("d");
    let read = |f: &str| std::fs::read(d.join(f)).unwrap();
    assert_eq!(read("renamed-synced"), b"kept".repeat(1000));
    assert_eq!(
        read("old"),
        [&b"NEW!"[..], &b"old".repeat(1000)[4..]].concat()
    );
    for f in ["gone", "replaced", "shrunk"] {
        assert_eq!(read(f), f.repeat(1000).into_bytes(), "{f}");
    }
    let mut names: Vec<_> = std::fs::read_dir(&d)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        ["gone", "old", "renamed-synced", "replaced", "shrunk"]
    );
    // (one overwrite, one new file's bytes, a truncate on open, an ftruncate; a create, an
    // unlink, a rename)
    assert_eq!(w.lost, (4, 3));
}

#[when(
    regex = r"^a writer appends (\d+) batches or more of (\d+) bytes with (\d+) cop(?:y|ies) while (?:nodes? (\d+(?: and \d+)*)|every node) loses? power (\d+) times$"
)]
async fn append_with_power_cuts(
    w: &mut Mesh,
    n: u64,
    size: usize,
    copies: u8,
    node: String,
    cuts: u32,
) {
    let i = new_writer(w, size, copies);
    // ("node 1", "nodes 1 and 2": they lose power at the same moment; none: every node)
    let nodes: Vec<usize> = match node.is_empty() {
        true => (0..w.n).collect(),
        false => node.split(" and ").map(|k| k.parse().unwrap()).collect(),
    };
    let lose = w.lossy.expect("a filesystem that loses unsynced writes");
    let (procs, root, nodes2) = (w.procs.clone(), w.root().to_path_buf(), nodes.clone());
    let addrs: Vec<String> = (w.addrs.iter())
        .map(|a| a.to_string().trim_start_matches("tcp://").to_string())
        .collect();
    let killer = std::thread::spawn(move || {
        let mut lost = (0, 0);
        for _ in 0..cuts {
            // a cut lands under load: after the nodes are back and taking writes again
            for &k in &nodes2 {
                while std::net::TcpStream::connect(&addrs[k]).is_err() {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
            // (the fault's timing, not a wait: when in the load the cut lands)
            std::thread::sleep(Duration::from_millis(300 + rand::random::<u64>() % 700));
            // the cut lands while a disk holds writes it was not told to keep: the processes
            // stopped, then their journals read (a stopped process syncs nothing more)
            let pids: Vec<i32> = (nodes2.iter())
                .map(|&k| procs.lock().unwrap()[k].as_ref().unwrap().id() as i32)
                .collect();
            loop {
                for &pid in &pids {
                    let mut status = 0;
                    // SAFETY: a signal to, and a wait for, a child process this test started
                    #[allow(unsafe_code)]
                    unsafe {
                        assert_eq!(libc::kill(pid, libc::SIGSTOP), 0);
                        assert_eq!(libc::waitpid(pid, &mut status, libc::WUNTRACED), pid);
                    }
                }
                if (nodes2.iter()).any(|k| lostwrites::unsynced(&root.join(format!("n{k}")))) {
                    break;
                }
                for &pid in &pids {
                    // SAFETY: a signal to a child process this test started
                    #[allow(unsafe_code)]
                    unsafe {
                        libc::kill(pid, libc::SIGCONT)
                    };
                }
                // (the fault: the processes run on a moment before the next stop, not a wait)
                std::thread::sleep(Duration::from_millis(5));
            }
            // every process first, then what their disks had not been told to keep
            for &k in &nodes2 {
                if let Some(mut c) = procs.lock().unwrap()[k].take() {
                    let _ = c.kill();
                    let _ = c.wait();
                }
            }
            for &k in &nodes2 {
                let dir = root.join(format!("n{k}"));
                let (writes, entries) = lostwrites::cut(&dir, lose);
                lost = (lost.0 + writes, lost.1 + entries);
                let mut cmd = Command::new(node_bin());
                lostwrites::preload(&mut cmd, &dir);
                procs.lock().unwrap()[k] = Some(serve(cmd, &root, k));
            }
        }
        lost
    });
    // at least `n` batches, and on until the last cut: every cut lands under load
    while w.writers[i].acked < n || !killer.is_finished() {
        w.append(i, 10).await;
    }
    let lost = killer.join().unwrap();
    w.lost = (w.lost.0 + lost.0, w.lost.1 + lost.1);
    for k in nodes {
        w.wait_ready(k).await;
    }
}

#[when(regex = r"^every node loses power and is started again$")]
async fn all_lose_power(w: &mut Mesh) {
    for i in 0..w.n {
        w.kill(i);
    }
    for i in 0..w.n {
        w.cut(i);
        w.start(i);
    }
    for i in 0..w.n {
        w.wait_ready(i).await;
    }
}

#[then(regex = r"^unsynced writes were lost$")]
async fn writes_lost(w: &mut Mesh) {
    assert!(w.lost.0 > 0, "no power cut took a write back: {:?}", w.lost);
}

#[then(regex = r"^node (\d+) no longer holds every acknowledged batch$")]
async fn lost_acked(w: &mut Mesh, i: usize) {
    let ws = w.writers.last().unwrap();
    let seqs: Vec<u64> = (0..ws.acked).collect();
    let held = w.fetch(i, ws, &seqs).await.len() as u64;
    assert!(held < ws.acked, "node {i} holds all {held}");
}

// ---------------------------------------------------------------------------
// A batch no segment holds (features/oversize.feature)

/// The same bytes each time for a size: sent again, the batch is a byte-identical retry.
/// The bound is far below the client's deadline (60 seconds): an answer within it is an
/// answer of the first node asked, not of a client that retried until it gave up.
#[then(
    regex = r"^a batch of (\d+) bytes with a dedup key and (\d+) copies is (refused|acknowledged) within (\d+) seconds$"
)]
async fn oversize(w: &mut Mesh, size: usize, copies: u8, what: String, secs: u64) {
    let log = LogId {
        stream: "s".into(),
        writer: format!("big{size}"),
        epoch: 1,
    };
    let b = Batch::encode_keyed(&log, 0, &[(0, b"key", &payload("big", 0, size))]).unwrap();
    let t = Instant::now();
    let r = w.client().append(0, &b, copies).await;
    if what == "refused" {
        let refused = r
            .as_ref()
            .err()
            .and_then(|e| e.downcast_ref::<icecore_cluster::client::Refused>())
            .map(|r| r.0.status);
        assert_eq!(refused, Some(AckStatus::Rejected), "{:?}", r.map(|x| x.ack));
    } else {
        r.unwrap_or_else(|e| panic!("{size} bytes: {e}"));
    }
    assert!(
        t.elapsed() < Duration::from_secs(secs),
        "took {:?}",
        t.elapsed()
    );
    for i in 0..w.n {
        let exited = w.procs.lock().unwrap()[i]
            .as_mut()
            .unwrap()
            .try_wait()
            .unwrap();
        assert!(exited.is_none(), "node {i} exited: {}", w.node_log(i));
    }
}

#[when(regex = r"^every node is stopped and started again with (\d+) MiB segments$")]
async fn restart_with_segments(w: &mut Mesh, mib: u64) {
    for i in 0..w.n {
        w.kill(i);
        let p = w.root().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        v["segment_size"] = (mib << 20).into();
        std::fs::write(p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
        w.start(i);
    }
    for i in 0..w.n {
        w.wait_ready(i).await;
    }
}

// ---------------------------------------------------------------------------
// A full disk (features/diskfull.feature): the shim of lostwrites.rs refuses what would grow
// a file while `<journal>.full` exists

/// The shim's switch `flag` (`full`, `eio`) of node `i`'s disk.
fn disk_flag(w: &Mesh, i: usize, flag: &str) -> PathBuf {
    let j = lostwrites::journal(&w.root().join(format!("n{i}")));
    PathBuf::from(format!("{}.{flag}", j.display()))
}

#[when(regex = r"^node (\d+)'s (disk fills up|disk has room again|fsync fails|fsync works again)$")]
async fn disk_fault(w: &mut Mesh, i: usize, what: String) {
    let flag = if what.starts_with("disk") {
        "full"
    } else {
        "eio"
    };
    match what.as_str() {
        "disk fills up" | "fsync fails" => std::fs::write(disk_flag(w, i, flag), b"").unwrap(),
        _ => std::fs::remove_file(disk_flag(w, i, flag)).unwrap(),
    }
}

/// Node `i`'s fsyncs of `file` fail, its other files' work (`fsync works again` ends it).
#[when(regex = r"^node (\d+)'s fsync of ([\w.]+) fails$")]
async fn file_fsync_fails(w: &mut Mesh, i: usize, file: String) {
    std::fs::write(disk_flag(w, i, "eio"), file).unwrap();
}

// The write gate (features/writegate.feature): the shim's disk of a size

#[given(
    regex = r"^node (\d+)'s disk holds (\d+) MiB(?:, and it follows deletes within (\d+) seconds)?$"
)]
async fn disk_size(w: &mut Mesh, i: usize, mib: u64, within: String) {
    std::fs::write(disk_flag(w, i, "size"), (mib << 20).to_string()).unwrap();
    if let Ok(s) = within.parse::<u64>() {
        let (p, mut v) = node_config(w, i);
        v["delete_within_ms"] = (s * 1000).into();
        std::fs::write(p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
        w.kill(i);
        w.start(i);
        w.wait_ready(i).await;
    }
}

/// One append of the newest writer's next batch, with a deadline short enough for a refusal
/// to come back as one: its outcome goes in the history.
async fn append_once(w: &mut Mesh) -> anyhow::Result<()> {
    let mc = MeshClient::new(w.addrs.clone(), w.token.clone()).unwrap();
    let mut mc = Arc::into_inner(mc).unwrap();
    (mc.rpc_timeout, mc.append_deadline) = (Duration::from_millis(1500), Duration::from_secs(1));
    let ws = w.writers.last_mut().unwrap();
    let mut writer = Writer::new(Arc::new(mc), &ws.stream, &ws.name, ws.epoch, 0, ws.copies);
    writer.next_seq = ws.acked;
    let seq = writer.next_seq;
    let p = payload(&ws.name, seq, ws.size);
    let invoked = clock();
    let r = writer.append(&[(seq, &p[..])]).await;
    ws.acked = writer.next_seq;
    let item = history::Item {
        stream: ws.stream.clone(),
        log: format!("{}/{}", ws.name, ws.epoch),
        seq,
        crc: crc32c::crc32c(&p) as u64,
    };
    let outcome = match r {
        Ok(_) => history::Outcome::Acked,
        Err(_) => history::Outcome::Unknown,
    };
    w.history.push(history::Event {
        op: history::Op::Append(item, outcome),
        invoked,
        completed: clock(),
    });
    r.map(drop)
}

#[when(
    regex = r#"^a writer appends batches of (\d+) bytes to stream "([\w/-]+)" until node (\d+) refuses one, within (\d+) batches$"#
)]
async fn append_until_refused(w: &mut Mesh, size: usize, stream: String, i: usize, max: u64) {
    let k = new_writer(w, size, 1);
    w.writers[k].stream = stream;
    for _ in 0..max {
        if let Err(e) = append_once(w).await {
            // the answer a client retries, before any side effect: not a timeout, not fenced
            let e = format!("{e:#}");
            assert!(
                e.contains("status: Unknown, copies: 0"),
                "{e}: {}",
                w.node_log(i)
            );
            return;
        }
    }
    panic!("node {i} took {max} batches: {}", w.node_log(i));
}

#[given(regex = r"^node (\d+)'s volume reports no size$")]
async fn volume_of_no_size(w: &mut Mesh, i: usize) {
    std::fs::write(disk_flag(w, i, "nosize"), "").unwrap();
    // (the gate looks at its start, and the warning is the start's)
    w.kill(i);
    w.start(i);
    w.wait_ready(i).await;
}

#[then(
    regex = r"^node (\d+)'s metrics say its write gate does not know its disk, and the gate is open$"
)]
async fn gate_unknown(w: &mut Mesh, i: usize) {
    let disk = |name: &str| format!("{name}{{resource=\"disk\"}}");
    assert_eq!(metric(w, i, &disk("icecore_write_gate_unknown")).await, 1);
    assert_eq!(metric(w, i, &disk("icecore_write_gate_closed")).await, 0);
    assert!(
        w.node_log(i).contains("its size is not known"),
        "{}",
        w.node_log(i)
    );
}

#[then(
    regex = r"^node (\d+)'s metrics say its write gate is closed for its disk, and it is not fenced$"
)]
async fn gate_closed(w: &mut Mesh, i: usize) {
    let disk = |name: &str| format!("{name}{{resource=\"disk\"}}");
    assert_eq!(metric(w, i, &disk("icecore_write_gate_closed")).await, 1);
    assert!(metric(w, i, &disk("icecore_write_gate_refused_total")).await >= 1);
    assert_eq!(metric(w, i, "icecore_fatal").await, 0);
}

#[then(
    regex = r#"^within (\d+) seconds node (\d+) takes a new writer's appends to stream "([\w/-]+)", and its write gate is open$"#
)]
async fn gate_reopens(w: &mut Mesh, secs: u64, i: usize, stream: String) {
    let k = new_writer(w, 4000, 1);
    w.writers[k].stream = stream;
    let deadline = Instant::now() + Duration::from_secs(secs);
    while append_once(w).await.is_err() {
        if Instant::now() >= deadline {
            let m = scrape(w, i).await;
            let m: Vec<&str> = (m.lines())
                .filter(|l| {
                    l.contains("segment")
                        || l.contains("gate")
                        || l.contains("retention")
                        || l.contains("fatal")
                        || l.contains("wal_bytes")
                        || l.contains("log_bytes")
                })
                .collect();
            let files: Vec<String> = std::fs::read_dir(w.root().join(format!("n{i}")))
                .unwrap()
                .flatten()
                .map(|e| format!("{:?} {}", e.file_name(), e.metadata().unwrap().len()))
                .collect();
            panic!(
                "still refused: {}\n{}\n{files:#?}",
                w.node_log(i),
                m.join("\n")
            );
        }
    }
    for _ in 0..5 {
        append_once(w).await.unwrap();
    }
    let closed = "icecore_write_gate_closed{resource=\"disk\"}";
    assert_eq!(metric(w, i, closed).await, 0);
}

#[then(regex = r"^node (\d+) exits with status (\d+) within (\d+) seconds$")]
async fn exits_with(w: &mut Mesh, i: usize, code: i32, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let st = w.procs.lock().unwrap()[i]
            .as_mut()
            .unwrap()
            .try_wait()
            .unwrap();
        if let Some(st) = st {
            assert_eq!(st.code(), Some(code), "{st:?}: {}", w.node_log(i));
            w.procs.lock().unwrap()[i] = None;
            return;
        }
        assert!(Instant::now() < deadline, "node {i} still runs");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// ---------------------------------------------------------------------------
// The clients' history (icecore_cluster::history)

/// Every stream the history wrote, read from its start on every node once repair has run, and
/// every node's list of the streams, then the history checked against the contract. A history
/// without an append would check nothing: it is refused.
#[then(regex = r"^the clients' history checks out against what every node serves$")]
async fn history_checks_out(w: &mut Mesh) {
    let streams: std::collections::BTreeSet<String> = (w.history.iter())
        .filter_map(|e| match &e.op {
            history::Op::Append(i, _) => Some(i.stream.clone()),
            _ => None,
        })
        .collect();
    assert!(!streams.is_empty(), "the history holds no append");
    for stream in streams {
        for node in 0..w.n {
            let invoked = clock();
            // (a position per writer log: a stream has several)
            let mut at = std::collections::BTreeMap::new();
            let mut items: Vec<history::Item> = vec![];
            loop {
                let req = Control::ReadCursor {
                    stream: stream.clone(),
                    cursor: (at.iter())
                        .map(|((w, e), n)| (String::clone(w), *e, *n))
                        .collect(),
                    max_bytes: 1 << 20,
                    times: false,
                };
                let body = Bytes::from(serde_json::to_vec(&req).unwrap());
                let f = w.client().call(node, Kind::Control, body).await.unwrap();
                assert_eq!(f.kind, Kind::Batches);
                if f.body.is_empty() {
                    break;
                }
                let mut b = &f.body[..];
                while b.len() >= 4 {
                    let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                    let x = Batch::parse(f.body.slice_ref(&b[4..4 + n])).unwrap();
                    b = &b[4 + n..];
                    let e = x.events().next().unwrap();
                    items.push(history::Item {
                        stream: x.id.log.stream.clone(),
                        log: format!("{}/{}", x.id.log.writer, x.id.log.epoch),
                        seq: x.id.first_seq,
                        crc: crc32c::crc32c(&e.payload) as u64,
                    });
                    at.insert((x.id.log.writer.clone(), x.id.log.epoch), x.end_seq());
                }
            }
            let op = history::Op::Read {
                stream: stream.clone(),
                node,
                items,
                settled: true,
            };
            w.history.push(history::Event {
                op,
                invoked,
                completed: clock(),
            });
        }
    }
    for node in 0..w.n {
        let invoked = clock();
        let op = history::Op::List {
            prefix: String::new(),
            streams: w.client().streams("", node).await.unwrap(),
            settled: true,
        };
        w.history.push(history::Event {
            op,
            invoked,
            completed: clock(),
        });
    }
    assert_eq!(history::check(&w.history), None);
}

// ---------------------------------------------------------------------------
// A node replaced with no operator (features/replace.feature)

/// The version of the list node `i` goes by, and the ids of its nodes.
async fn list_of(w: &Mesh, i: usize) -> (u64, Vec<u32>) {
    match w.client().control(i, &Control::Placement).await {
        Ok(ControlResp::Placement { version, nodes, .. }) => {
            (version, nodes.iter().map(|n| n.id).collect())
        }
        r => panic!("node {i}'s list: {r:?}"),
    }
}

#[then(
    regex = r"^within (\d+) seconds every node that is up goes by list (\d+), which leaves the killed node out$"
)]
async fn replaced_within(w: &mut Mesh, secs: u64, version: u64) {
    let gone = w.killed.unwrap() as u32;
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let mut lists = vec![];
        for i in (0..w.n).filter(|&i| w.is_up(i)) {
            lists.push((i, list_of(w, i).await));
        }
        let done = |(_, (v, ids)): &(usize, (u64, Vec<u32>))| *v == version && !ids.contains(&gone);
        if lists.iter().all(done) {
            w.replaced = w.killed;
            return;
        }
        assert!(Instant::now() < deadline, "lists by node: {lists:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[then(regex = r"^every node that is up goes by list (\d+)$")]
async fn up_go_by(w: &mut Mesh, version: u64) {
    for i in (0..w.n).filter(|&i| w.is_up(i)) {
        assert_eq!(list_of(w, i).await.0, version, "node {i}");
    }
}

#[then(regex = r"^the metrics of the nodes count (\d+) nodes? replaced$")]
async fn count_replaced(w: &mut Mesh, n: u64) {
    let mut sum = 0;
    for i in (0..w.n).filter(|&i| w.is_up(i)) {
        sum += metric(w, i, "icecore_nodes_replaced_total").await;
    }
    assert_eq!(sum, n);
}

#[then(regex = r"^the killed node stores none of the streams and goes by list (\d+)$")]
async fn replaced_node_is_out(w: &mut Mesh, version: u64) {
    let i = w.replaced.unwrap();
    stores_none(w, i).await;
    let (v, ids) = list_of(w, i).await;
    assert_eq!(v, version);
    assert!(
        !ids.contains(&(i as u32)),
        "node {i} is back in the list: {ids:?}"
    );
}

// ---------------------------------------------------------------------------
// The Enterprise edition's entitlement (features/entitlement.feature)



/// Names the entitlement file in every node's config and restarts them on it.
#[given(regex = r"^the nodes go by the vendor's entitlement$")]
async fn go_by_entitlement(w: &mut Mesh) {
    // as an operator writes it, read again every 200 ms for the scenarios to see it soon
    for i in 0..w.n {
        let p = w.root().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        let path = w.root().join("entitlement");
        v["entitlement"] = serde_json::json!({ "path": path, "reload_ms": 200 });
        std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
        w.kill(i);
        w.start(i);
    }
    for i in 0..w.n {
        w.wait_ready(i).await;
    }
}





#[when(regex = r"^the entitlement file can no longer be read$")]
async fn entitlement_gone(w: &mut Mesh) {
    std::fs::remove_file(w.root().join("entitlement")).unwrap();
}

#[then(
    regex = r"^every node's metrics say its entitlement (has more than (\d+) seconds left|has expired) within (\d+) seconds$"
)]
async fn entitlement_metrics(w: &mut Mesh, what: String, more: String, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in 0..w.n {
        loop {
            let m = scrape(w, i).await;
            let left = m
                .lines()
                .find_map(|l| l.strip_prefix("icecore_entitlement_expires_seconds "))
                .map(|v| v.parse::<f64>().unwrap());
            let ok = match more.parse::<f64>() {
                Ok(more) => left > Some(more),
                Err(_) => left.is_some_and(|l| l <= 0.0),
            };
            if ok {
                break;
            }
            assert!(Instant::now() < deadline, "node {i} {what}: {left:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[then(
    regex = r#"^the operator giving tenant "(\w+)" an extents class is refused, told "([^"]+)"$"#
)]
async fn extents_class_refused(w: &mut Mesh, tenant: String, why: String) {
    let args = [
        "class",
        "--tenant",
        &tenant,
        "--retention-s",
        "60",
        "--extents",
    ];
    let (ok, said) = operator(w, &args).await;
    assert!(!ok && said.contains(&why), "{said}");
}

#[then(
    regex = r#"^a client asking node (\d+) for one event of stream "([\w/-]+)" is told the request is unknown$"#
)]
async fn read_event_unknown(w: &mut Mesh, i: usize, stream: String) {
    // (as a build with agents encodes `Control::ReadEvent`: the suite builds without it too)
    let body = serde_json::json!({
        "op": "read_event",
        "log": { "stream": stream, "writer": "w", "epoch": 1 },
        "seq": 1,
    });
    let body = Bytes::from(serde_json::to_vec(&body).unwrap());
    let e = (w.client().call(i, Kind::Control, body).await).expect_err("refused");
    assert!(
        e.to_string().contains("unknown variant `read_event`"),
        "{e}"
    );
}

#[then(regex = r#"^the operator creating tenant "(\w+)" is refused, told "([^"]+)"$"#)]
async fn tenant_refused(w: &mut Mesh, tenant: String, why: String) {
    let (ok, said) = operator(w, &["tenant", "--id", &tenant]).await;
    assert!(!ok && said.contains(&why), "{said}");
}

#[then(
    regex = r#"^the operator giving every node the list of all (\d+) nodes is taken by all of them$"#
)]
async fn place_taken(w: &mut Mesh, all: usize) {
    assert_eq!(all, w.n);
    let file = w.root().join("nodes.json");
    std::fs::write(
        &file,
        serde_json::to_vec_pretty(&members(w, 0..w.n)).unwrap(),
    )
    .unwrap();
    let out = Command::new(node_bin())
        .args(["place", "--cluster"])
        .arg(w.root().join("cluster.json"))
        .arg("--nodes")
        .arg(&file)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stdout).to_string();
    assert!(
        !said.contains("did not take the list")
            && said.contains(&format!("is with {all} of {all} nodes")),
        "{said}"
    );
}

#[then(regex = r#"^every node's log says "([^"]+)" within (\d+) seconds$"#)]
async fn logs_say(w: &mut Mesh, what: String, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in 0..w.n {
        while !w.node_log(i).contains(&what) {
            assert!(Instant::now() < deadline, "node {i}: {}", w.node_log(i));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
