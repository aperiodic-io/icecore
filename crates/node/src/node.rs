//! The local node (`LocalNode`): accepts appends for *any* writer log and stores them in its
//! group-commit WAL; a cluster (`icecore-cluster`'s `Node`, through `ext::Ext`) replicates them
//! directly to peers in other failure domains and acknowledges once `copies` distinct
//! domains hold a durable copy.
//!
//! There is no leader and no per-partition consensus on the data path:
//! every writer log has exactly one writer, so the order inside a log is fixed
//! by the writer's sequence numbers, and logs never have to be ordered relative
//! to each other at write time. Readers merge logs by event time.

#[cfg(feature = "agents")]
mod extents;

use crate::keys::Presented;
use icecore_wire::control::Scope;

use crate::dedup::{self, Streams};

use crate::metrics::{Histogram, SECONDS};

use crate::proto::*;

use crate::rpc::{
    BoxRead, BoxWrite, Meter, Out, read_frame_admitted, read_frame_max, write_loop_metered,
};

use crate::store::{
    Cursor, FLOORS, Kept, Recovery, Reserve, State, Store, encode_floor, floors_in,
};

use crate::wal::Wal;

use anyhow::{Context, Result, anyhow, bail, ensure};

use bytes::{BufMut, Bytes, BytesMut};

use futures::future::BoxFuture;

use serde::{Deserialize, Serialize};

use std::collections::{BTreeMap, HashMap, HashSet};

use std::net::SocketAddr;

use std::path::PathBuf;

use std::sync::Arc;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

pub type PeerConfig = Member;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeConfig {
    pub id: u32,
    pub domain: String,
    pub data_dir: PathBuf,
    /// The unscoped token: its holder reaches every stream and every request a client can make.
    /// Peers present it too unless `peer_token` is set.
    pub token: String,
    /// Tokens confined to stream prefixes and to reading or writing (a tenant's).
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
    /// What a peer presents. Set it wherever `tokens` are given out, or whoever learns the
    /// unscoped token can also replicate. Unset: `token`.
    #[serde(default)]
    pub peer_token: Option<String>,
    pub listen_tcp: Option<SocketAddr>,
    /// Prometheus `/metrics` and `/health` (503 once storage is fenced) over plain HTTP.
    #[serde(default)]
    pub listen_metrics: Option<SocketAddr>,
    /// Serve TLS on `listen_tcp`, and dial peers with it (their addresses are `tls://`).
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    pub peers: Vec<PeerConfig>,
    /// Copies the node tries to create for every append (including its own).
    #[serde(default = "copies")]
    pub target_copies: u8,
    /// A request to a peer is given this, and the request's bytes at 4 MB/s on top
    /// (`rpc::deadline`): a 16 MiB batch gets 4 s more. Not its answer's (`Node::peer_raw`).
    #[serde(default = "rpc_ms")]
    pub rpc_timeout_ms: u64,
    #[serde(default = "repair_ms")]
    pub repair_interval_ms: u64,
    /// SIGTERM drains the node (`LocalNode::drain`, `sigterm`): it exits once drained, or this
    /// long after the signal, whichever is first (a second SIGTERM: at once).
    #[serde(default = "drain_ms")]
    pub drain_timeout_ms: u64,
    /// Segment file size of the node's log (header page included).
    #[serde(default = "segment_size")]
    pub segment_size: u64,
    /// Keep at most this many bytes of log (oldest sealed segments go first).
    #[serde(default)]
    pub retention_bytes: Option<u64>,
    /// Drop sealed segments whose newest batch is older than this.
    #[serde(default)]
    pub retention_ms: Option<u64>,
    /// A bound on what the node copies forward (the copies of what streams retain in the
    /// segments the cap drops; docs/ARCHITECTURE.md, the segment cleaner): this many bytes
    /// for each byte it takes in, with a cap's worth in hand. Past it the streams' oldest
    /// batches are cut instead (`icecore_retention_forced_total`). 1: over any stretch the
    /// node writes each byte at most once more. 0: the node copies a cap's worth after each
    /// start and nothing after. None (the default) is 1: streams that may retain more than
    /// half of the cap are cut. 1e18 or more (`1e300`) is no bound, every stream keeping its
    /// own retention whatever the copies cost. On a node with no `retention_bytes` the credit
    /// is a segment's worth at most (nothing older than `retention_ms` is copied anyway).
    #[serde(default)]
    pub copy_ratio: Option<f64>,
    /// How often retention runs.
    #[serde(default = "retention_interval_ms")]
    pub retention_interval_ms: u64,
    /// The deletion bound (docs/ARCHITECTURE.md, "Deletes followed to every copy"): a
    /// deleted stream's bytes leave this node's disk within this long of its delete (the
    /// cleaner rewrites the segments that hold them once half of it has passed), its pack
    /// objects at the next retention pass and its chunks in the archive at its archiver's
    /// next pass. `icecore_deleted_oldest_seconds` is how far each copy is behind.
    #[serde(default = "delete_within_ms")]
    pub delete_within_ms: u64,
    /// Write caching, as Redpanda's `write_caching_default` runs it: 0 fsyncs
    /// every group commit before acknowledging; otherwise a batch is acknowledged once written
    /// (on `target_copies` nodes, durability then rests on the replicas) and the fsync follows
    /// within this many ms, or once `flush_bytes` are unsynced.
    #[serde(default)]
    pub flush_delay_ms: u64,
    #[serde(default = "flush_bytes")]
    pub flush_bytes: u64,
    /// A feed of several streams woken from idle waits this many ms before it reads, so one
    /// pass reads (and writes together) every member that woke meanwhile: fewer wakes, reads
    /// and sends for a subscriber of many streams with a batch each now and then, at up to this
    /// much more delivery latency. 0 (the default): it reads at once.
    #[serde(default)]
    pub feed_wake_batch_ms: u64,
    /// A spare segment's space is reserved with `fallocate` (true) rather than zero-filled
    /// (false). Unset (the default): `fallocate` with write caching (`flush_delay_ms` > 0),
    /// zeros without. Zeros make each later fsync cheaper: at high throughput a group commit
    /// over a `fallocate`d extent pays for converting it (bench/compare, -20%), which
    /// pays only where acks wait for the fsync. Under write caching none does, and the zeros
    /// cost: the preallocator's land between the deferred fsyncs, and an earlier change's zero-filled
    /// default had a roll that found no spare write a segment of them on the WAL thread, every
    /// node at once (acks stalled 1.3-2.2 s). `fallocate` also spares the disk a segment of
    /// writes per roll, which pays where many small streams share a disk (the many-streams
    /// benchmark, three nodes on one disk: 1.17-1.35x). Either way the space is taken before
    /// a roll needs it (`icecore_spares_zeroed_total` counts the zero-filled ones). Under write
    /// caching a roll that finds no spare ready always reserves its segment by `fallocate`,
    /// whatever this says (zeros only where the filesystem has none). On a fast NVMe-class disk
    /// `false` buys write-caching throughput back (CI's perf gate: about 16%), the zeros
    /// landing between the deferred fsyncs; it is warned of at the start (`spare_fill_warning`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallocate_spares: Option<bool>,
    /// The commit delay, as PostgreSQL's `commit_delay` and `commit_siblings`: once a group
    /// commit held at least `commit_siblings` batches, the next waits up to this many µs (and
    /// no longer than that group's write and fsync took) before its own, until as many batches
    /// have come, so they share its fsync. Every ack still follows its group's fsync. 0: no
    /// wait. Default 4000 (`props_commit_delay`).
    #[serde(default = "commit_delay_us")]
    pub commit_delay_us: u64,
    #[serde(default = "commit_siblings")]
    pub commit_siblings: usize,
    /// Frames of replicates (`Kind::ReplicateMany`) a node sends a peer before it waits for an
    /// answer: what waits for the peer meanwhile goes in the next. A peer answers a frame after
    /// its group commit, so 1 holds every replicate that arrives meanwhile for a commit (    /// write caching 12% slower). Default 4.
    #[serde(default = "replicate_frames_in_flight")]
    pub replicate_frames_in_flight: usize,
    /// Recent batches kept in memory for subscribers.
    /// How long a writer log is held at a gap (a cursor stops there until it fills: an earlier change)
    /// before `icecore_logs_held_at_gap` counts it. Repair fills a node's gaps behind its peers
    /// well within it. Default 300000.
    #[serde(default = "gap_held_ms")]
    pub gap_held_ms: u64,
    #[serde(default = "tail_cache_bytes")]
    pub tail_cache_bytes: usize,
    /// Drop an event whose dedup key this node saw within this window (5 minutes on raw
    /// market-data streams); `None`, the default, leaves dedup off: no ids are held and a restart rebuilds
    /// no window. Events without a key are never dropped.
    #[serde(default = "dedup_window_ms")]
    pub dedup_window_ms: Option<u64>,
    /// At most this many dedup ids per stream (~28 bytes each where the stream is accepted, 8
    /// where it is only replicated); past it the stream's window shortens.
    #[serde(default = "dedup_max_entries")]
    pub dedup_max_entries: usize,
    /// Streams with a retention of their own (a Kafka topic's `retention.bytes` / `retention.ms`);
    /// others keep what the node-level budget leaves.
    #[serde(default)]
    pub streams: HashMap<String, StreamConfig>,
    /// A stream with no appends, reads or subscriptions for this long leaves RAM once none of
    /// its batches is in RAM, and is a summary on disk until it is used again (docs/ARCHITECTURE.md,
    /// "Dormant streams"). Past `dedup_window_ms`, so its dedup ids have expired by then.
    #[serde(default = "dormant_after_ms")]
    pub dormant_after_ms: u64,
    /// What the streams in RAM may cost (their metadata, about): past it the least recently used
    /// ones leave RAM before their idle time.
    #[serde(default = "hot_streams_bytes")]
    pub hot_streams_bytes: u64,
    /// The node keeps the control plane with its peers (`consensus`, `control`): tenants and
    /// their keys are the cluster's own state, and a tenant's key is a token here. Every node
    /// of a cluster has it or none does.
    #[serde(default)]
    pub control: bool,
    /// The audit log (the design notes, S4; the Audit model in crates/models/src/control.rs): every command of the
    /// control plane about a tenant, and every delete of one of its streams, is recorded once
    /// in the tenant's stream `<tenant>/_audit`, which its keys read and nobody writes. Needs
    /// `control`; every node of a cluster has it or none does.
    #[serde(default)]
    pub audit: bool,
    /// A node of the list that has not answered for this long is replaced with no operator:
    /// the control plane's leader gives every node the list without it, one version up, and
    /// the streams it held go back to their copies on the others (`Node::replace`;
    /// docs/ARCHITECTURE.md, "Replacing a node that stays unreachable"). None: never (an
    /// operator does it with `icecore-node place`). Needs `control`, and a list given by
    /// `place`; every node of the cluster runs a version that knows `Command::Replace`.
    #[serde(default)]
    pub replace_after_ms: Option<u64>,
    /// How often the control plane's leader tells the others it leads. Needs `control`.
    #[serde(default = "control_heartbeat_ms")]
    pub control_heartbeat_ms: u64,
    /// A follower of the control plane that has not heard from its leader stands for election
    /// after a time drawn from this range, `[low, high]`, both above `control_heartbeat_ms`:
    /// a dead leader is replaced in two to three times `high`. An election commits a vote
    /// (an fsync of the control plane's log) on each node that takes part, so `low` must be
    /// above what such a commit takes on the node's disk under load, or no election ends
    /// while the disk is that slow. Needs `control`.
    #[serde(default = "control_election_ms")]
    pub control_election_ms: (u64, u64),
    /// The node does not start unless `data_dir` is on a dm-crypt device, or on one stacked on
    /// it (LVM on LUKS): encryption at rest is the volume's (the design notes, S2;
    /// deploy/). Off by default. A best-effort check of dm-crypt alone (`encrypted_volume`):
    /// other encryption is refused (a volume a cloud encrypts below the machine, EBS or a KMS
    /// key; ZFS native encryption; fscrypt; a self-encrypting drive), and a device is taken for
    /// dm-crypt by the name cryptsetup gives it, which root can give any device.
    #[serde(default)]
    pub require_encrypted_volume: bool,
    /// The page cache of the dormant streams' database (`<data_dir>/streams.redb`).
    #[serde(default = "summary_cache_bytes")]
    pub summary_cache_bytes: u64,
    /// How often a start logs how far its recovery is (a line a phase when it is done, and
    /// one every this many ms meanwhile; 0: none meanwhile: docs/ARCHITECTURE.md, "Recovery").
    #[serde(default = "recovery_progress_ms")]
    pub recovery_progress_ms: u64,
    /// Bytes of requests held in memory while they are served (appends above all), for clients;
    /// peers' replication has as much again. Past it a connection is not read until there is
    /// room, so its sender waits (docs/MEMORY.md).
    #[serde(default = "inflight_bytes")]
    pub inflight_bytes: usize,
    /// The object store the node's streams' batches go to, a pack a scope a pass, as it takes
    /// them (`tier::Uploader`; docs/ARCHITECTURE.md, "The off-site archive"): the off-site
    /// archive of every stream, and the cold tier of a `tier` class's. None: nothing is put.
    /// Every node of a cluster names the same store, and one of each stream's nodes puts it
    /// (`takeover_ms`); a cluster restored from one names another prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_store: Option<crate::tier::ObjectStoreConfig>,
    /// The derived Parquet + Delta Log export of the export classes (`StreamConfig::export`;
    /// `crate::export`): where its table is and how it writes it. A node alone's (Core); a
    /// build without the `export` feature refuses it.
    #[cfg(feature = "export")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export: Option<crate::export::ExportConfig>,
    /// The Enterprise edition's signed entitlement (`crate::entitlement`): with it, creating
    /// a tenant and growing the cluster past its size need a valid, unexpired one. None: not
    /// enforced.
    #[serde(default)]
    pub entitlement: Option<EntitlementConfig>,
    /// Fault injection for tests.
    #[serde(skip)]
    pub storage_failpoints: icecore_storage::Failpoints,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EntitlementConfig {
    /// The vendor's signed entitlement file.
    pub path: PathBuf,
    /// How often the node reads it again.
    #[serde(default = "reload_ms")]
    pub reload_ms: u64,
}

pub fn reload_ms() -> u64 {
    60_000
}

/// A `copy_ratio` past any stretch's copies (1e18 or more): no bound (`Node::copy_room`).
fn unbounded(ratio: f64) -> bool {
    !ratio.is_finite() || ratio >= 1e18
}

/// Where a stream's class comes from (`classed`): the config's entry, under its key (the
/// stream's own name, or a class's `prefix*`), or its tenant's class in the control plane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClassKey<'a> {
    Config(&'a str),
    Tenant,
}

impl ClassKey<'_> {
    /// Its key where it is counted (metrics, the passes' counts): the config's, or
    /// `<tenant>/*` for a tenant's. Made only when asked: an append asks for none.
    pub fn label(self, stream: &str) -> Option<String> {
        match self {
            ClassKey::Config(k) => Some(k.into()),
            ClassKey::Tenant => Some(format!("{}*", &stream[..=stream.find('/')?])),
        }
    }

    /// A class, of however many streams, not a stream's own entry: its readers are one series.
    pub fn is_class(self) -> bool {
        match self {
            ClassKey::Config(k) => k.ends_with('*'),
            ClassKey::Tenant => true,
        }
    }
}

/// What a stream is kept by, decided here alone: its own entry or its class in the config
/// (`NodeConfig::stream`), else `tenant`, its tenant's class in the control plane.
pub fn classed<'a>(
    cfg: &'a NodeConfig,
    stream: &str,
    tenant: impl FnOnce() -> Option<StreamConfig>,
) -> Option<(ClassKey<'a>, StreamConfig)> {
    match cfg.stream(stream) {
        Some((k, c)) => Some((ClassKey::Config(k), c.clone())),
        None => Some((ClassKey::Tenant, tenant()?)),
    }
}

impl NodeConfig {
    /// A node's config file, read by a binary of the edition `enterprise`: a file that does
    /// not say how many copies takes that edition's default (`copies_of`), whatever this
    /// build's features (a workspace build unifies icecore-cluster's `enterprise` into this
    /// crate, and the Community binary with it).
    pub fn parse(bytes: &[u8], enterprise: bool) -> Result<NodeConfig> {
        let mut v: serde_json::Value = serde_json::from_slice(bytes)?;
        #[cfg(not(feature = "export"))]
        anyhow::ensure!(
            v.get("export").is_none(),
            "export: this build has no Parquet export (the `export` feature)"
        );
        archive_read_as_object_store(&mut v)?;
        packs_gone(&v)?;
        if let Some(m) = v.as_object_mut() {
            m.entry("target_copies")
                .or_insert(copies_of(enterprise).into());
        }
        let cfg: NodeConfig = serde_json::from_value(v)?;
        warn_unbounded(&cfg.tokens);
        Ok(cfg)
    }

    /// A node with no peers and default settings.
    pub fn single(id: u32, domain: &str, data_dir: PathBuf, token: String) -> NodeConfig {
        NodeConfig {
            id,
            domain: domain.into(),
            data_dir,
            token,
            tokens: vec![],
            peer_token: None,
            listen_tcp: None,
            listen_metrics: None,
            tls: None,
            peers: vec![],
            target_copies: copies(),
            rpc_timeout_ms: rpc_ms(),
            repair_interval_ms: repair_ms(),
            drain_timeout_ms: drain_ms(),
            segment_size: segment_size(),
            retention_bytes: None,
            retention_ms: None,
            copy_ratio: None,
            retention_interval_ms: retention_interval_ms(),
            delete_within_ms: delete_within_ms(),
            dedup_window_ms: dedup_window_ms(),
            streams: HashMap::new(),
            dormant_after_ms: dormant_after_ms(),
            hot_streams_bytes: hot_streams_bytes(),
            control: false,
            audit: false,
            replace_after_ms: None,
            control_heartbeat_ms: control_heartbeat_ms(),
            control_election_ms: control_election_ms(),
            require_encrypted_volume: false,
            summary_cache_bytes: summary_cache_bytes(),
            dedup_max_entries: dedup_max_entries(),
            gap_held_ms: gap_held_ms(),
            tail_cache_bytes: tail_cache_bytes(),
            recovery_progress_ms: recovery_progress_ms(),
            inflight_bytes: inflight_bytes(),
            flush_delay_ms: 0,
            flush_bytes: flush_bytes(),
            feed_wake_batch_ms: 0,
            fallocate_spares: None,
            commit_delay_us: commit_delay_us(),
            commit_siblings: commit_siblings(),
            replicate_frames_in_flight: replicate_frames_in_flight(),
            object_store: None,
            #[cfg(feature = "export")]
            export: None,
            entitlement: None,
            storage_failpoints: Default::default(),
        }
    }

    /// This config for member `id` of a cluster whose `peers` list every node, itself included:
    /// takes its id and failure domain, and keeps the others as peers (one ConfigMap for a
    /// whole StatefulSet).
    pub fn for_member(mut self, id: u32) -> Result<NodeConfig> {
        let me = self
            .peers
            .iter()
            .position(|p| p.id == id)
            .with_context(|| format!("node {id} is not in the peer list"))?;
        let me = self.peers.remove(me);
        self.id = id;
        self.domain = me.domain;
        Ok(self)
    }

    /// The stream's config and the key it is under: its own entry, else its class, the key
    /// ending in `*` with the longest prefix the name starts with (`acme/*` is every stream
    /// named `acme/...`). No class covers a stream named `__...`: those are the node's own
    /// (reader positions), and a catch-all class must not trim them.
    /// Limitation: tries every class; a prefix tree if a node has thousands of them
    pub fn stream(&self, name: &str) -> Option<(&str, &StreamConfig)> {
        if let Some((k, c)) = self.streams.get_key_value(name) {
            return Some((k, c));
        }
        class_of(&self.streams, name)
    }

    /// The share of the node's byte cap that streams with a byte cap of their own may retain
    /// (None: the node has no cap). What they retain of a dropped segment is copied forward,
    /// and the copies spread through the log, so a node at its cap rewrites about this share
    /// of every segment it drops. A class counts once, whatever number of streams it covers.
    pub fn retained_share(&self) -> Option<f64> {
        let own = |c: &StreamConfig| c.retention_bytes.filter(|_| !c.compacted);
        let sum: u64 = self.streams.values().filter_map(own).sum();
        Some(sum as f64 / self.retention_bytes? as f64)
    }

    /// The share of the cap past which streams' copies cost more than `copy_ratio` (unset: 1)
    /// lets the node copy: a stream of share `s` has `s` of the
    /// cap copied each time the log turns over, and the node takes in `1 - s` of it
    /// meanwhile, so the copies fit `copy_ratio = r` while `s <= r / (1 + r)`.
    pub fn retained_share_fits(&self) -> f64 {
        match self.copy_ratio() {
            // no bound (`copy_room`): past half of the cap the node rewrites more than it takes in
            r if unbounded(r) => 0.5,
            r => r / (1.0 + r),
        }
    }

    /// `copy_ratio`, unset being 1: copies never exceed what the node takes in.
    pub fn copy_ratio(&self) -> f64 {
        self.copy_ratio.unwrap_or(1.0)
    }

    /// What a write-caching node whose config names zero-filled spares is told at the start:
    /// main's `init` wrote `"fallocate_spares": false` into every config it made.
    pub fn spare_fill_warning(&self) -> Option<String> {
        (self.flush_delay_ms > 0 && self.fallocate_spares == Some(false)).then(|| {
            "fallocate_spares is false with write caching (flush_delay_ms > 0): spares are \
             zero-filled, the zeros landing between the deferred fsyncs (on a slow disk ack p99 \
             up to 2x; icecore_spares_zeroed_total counts them). On a fast NVMe-class disk that \
             buys write-caching throughput (about 16%); otherwise remove the field to reserve \
             them by fallocate, the default with write caching"
                .into()
        })
    }

    /// What an operator is told at the start when `retained_share` is past what fits.
    pub fn retained_share_warning(&self) -> Option<String> {
        let fits = self.retained_share_fits();
        let share = self.retained_share().filter(|s| *s > fits)?;
        if unbounded(self.copy_ratio()) {
            return Some(format!(
                "streams may retain {}% of the node's cap (retention_bytes): with copy_ratio \
                 unbounded the node rewrites more than it takes in at its cap, and appends wait \
                 behind the copies; keep it under 50% (docs/ARCHITECTURE.md, the segment cleaner)",
                (share * 100.0).round()
            ));
        }
        Some(format!(
            "streams may retain {}% of the node's cap (retention_bytes): at its cap the node \
             copies forward what copy_ratio lets it and cuts these streams short of their \
             retention (icecore_retention_forced_total); keep it under {}% \
             (docs/ARCHITECTURE.md, the segment cleaner)",
            (share * 100.0).round(),
            (fits * 100.0).round()
        ))
    }

    /// How the list of this config places streams (`Rules`).
    pub fn rules(&self) -> Rules {
        let copies = |(k, c): (&String, &StreamConfig)| Some((k.clone(), c.copies?));
        Rules {
            scheme: PLACEMENT_SCHEME,
            target_copies: self.target_copies,
            copies: self.streams.iter().filter_map(copies).collect(),
        }
    }

    pub fn storage(&self) -> icecore_storage::Config {
        let mut c = icecore_storage::Config::new(self.data_dir.join("log"));
        c.segment_size = self.segment_size;
        c.tail_cache_bytes = self.tail_cache_bytes;
        c.flush_delay_ms = self.flush_delay_ms;
        c.flush_bytes = self.flush_bytes;
        c.fallocate_spares = self.fallocate_spares.unwrap_or(self.flush_delay_ms > 0);
        (c.commit_delay_us, c.commit_siblings) = (self.commit_delay_us, self.commit_siblings);
        c.failpoints = self.storage_failpoints.clone();
        c
    }

    /// Logs how far `rec` is every `recovery_progress_ms` (0: never), until what it returns is
    /// dropped.
    fn report(&self, rec: &Arc<Recovery>) -> std::sync::mpsc::Sender<()> {
        let (stop, ticks) = std::sync::mpsc::channel::<()>();
        let (rec, every) = (
            rec.clone(),
            Duration::from_millis(self.recovery_progress_ms),
        );
        std::thread::spawn(move || {
            let mut last = None;
            // (a tick: nothing is ever sent, and the sender's drop ends it)
            while !every.is_zero()
                && ticks.recv_timeout(every) == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            {
                rec.log(&mut last);
            }
        });
        stop
    }
}

/// What `streams` says of the stream `name`: its own entry, else that of its longest class
/// (a key ending in `*`). The node's own streams (`__...`) are in no class.
pub fn class_of<'a, V>(
    streams: impl IntoIterator<Item = (&'a String, &'a V)> + Copy,
    name: &str,
) -> Option<(&'a str, &'a V)> {
    if let Some((k, c)) = streams.into_iter().find(|(k, _)| *k == name) {
        return Some((k, c));
    }
    (streams.into_iter())
        .filter_map(|(k, c)| Some((k.strip_suffix('*')?, k, c)))
        .filter(|(prefix, ..)| name.starts_with(prefix) && !name.starts_with("__"))
        .max_by_key(|(prefix, ..)| prefix.len())
        .map(|(_, k, c)| (k.as_str(), c))
}

fn commit_delay_us() -> u64 {
    4000 // capped by the fsync before: a disk whose flushes are cheap waits little
}

fn commit_siblings() -> usize {
    4
}

fn replicate_frames_in_flight() -> usize {
    4
}

fn flush_bytes() -> u64 {
    256 << 10 // Redpanda's raft_replica_max_pending_flush_bytes
}

fn segment_size() -> u64 {
    1 << 30
}

/// A StatefulSet pod's ordinal from its hostname (`icecore-2` -> 2).
pub fn ordinal(hostname: &str) -> Result<u32> {
    let (_, n) = hostname
        .rsplit_once('-')
        .with_context(|| format!("no ordinal in hostname {hostname:?}"))?;
    n.parse()
        .with_context(|| format!("no ordinal in hostname {hostname:?}"))
}

/// N-1 (the design notes, U5): `archive`, merged into `object_store`, is read as
/// it for one release, so a rolling upgrade starts on the config the release before ran; its
/// `pack` is dropped (the store always packs). Named beside `object_store`, it is refused: two
/// stores for one. `null` is no store (the release before's `init` writes every field).
// Limitation: remove with the release after this one, which refuses `archive` by name
fn archive_read_as_object_store(v: &mut serde_json::Value) -> Result<()> {
    let a = v.as_object_mut().and_then(|m| m.remove("archive"));
    let Some(mut a) = a.filter(|a| !a.is_null()) else {
        return Ok(());
    };
    if v.get("object_store").is_some_and(|o| !o.is_null()) {
        bail!(
            "archive and object_store both name the store: archive is object_store's name of \
             the release before; keep object_store alone (the design notes)"
        );
    }
    if let Some(o) = a.as_object_mut() {
        o.remove("pack");
    }
    tracing::warn!("archive: read as object_store; rename it, the next release refuses it");
    v["object_store"] = a;
    Ok(())
}

/// Refuses a config written for the PCPK packs store, gone since (the design notes,
/// O3): `packs`, or a class that says `pack`, named, never read as a config without them. What
/// asks for nothing (`null`, `pack: false`: the release before's `init` writes every field) is
/// read as absent.
fn packs_gone(v: &serde_json::Value) -> Result<()> {
    let asks = |x: &serde_json::Value| !x.is_null() && *x != false;
    let classes = v
        .get("streams")
        .and_then(|s| s.as_object())
        .into_iter()
        .flatten();
    let pack = classes.filter(|(_, c)| c.get("pack").is_some_and(asks));
    let named = (v
        .get("packs")
        .filter(|p| asks(p))
        .map(|_| "packs".to_string()))
    .or_else(|| pack.map(|(k, _)| format!("streams.{k}.pack")).next());
    if let Some(what) = named {
        bail!(
            "{what}: the packs store is gone; name the store as object_store and the class \
             tier: true (the design notes)"
        );
    }
    Ok(())
}

/// A client token that reaches only the streams whose name starts with one of `prefixes`, to
/// read them, write them or both. It never reaches the node's own `__` streams, a request that
/// is not about one stream (status, repair, a feed of every stream), or replication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenConfig {
    pub token: String,
    pub prefixes: Vec<String>,
    #[serde(default = "yes")]
    pub read: bool,
    #[serde(default = "yes")]
    pub write: bool,
    /// At most this many bytes of appends a second through this node, after a burst of one
    /// second's worth: an append over it waits, and is refused past `LIMIT_MAX_WAIT_NS`
    /// (`Limiter`). None: no limit. Each node counts on its own: a client that appends
    /// through all three gets three times this.
    #[serde(default)]
    pub append_bytes_per_s: Option<u64>,
}

fn yes() -> bool {
    true
}

/// Whether a token's `prefix` reaches past its own name: it ends in neither `/` nor `.` (and
/// is not empty, which reaches every stream), so `acme` reaches `acme-corp/...` as well
/// (`TokenConfig::allows` matches by `starts_with`).
pub fn open_prefix(prefix: &str) -> bool {
    !prefix.is_empty() && !prefix.ends_with(['/', '.'])
}

/// Warns, at the start, of each of `tokens`' prefixes that is `open_prefix`.
pub fn warn_unbounded(tokens: &[TokenConfig]) {
    for p in tokens
        .iter()
        .flat_map(|t| &t.prefixes)
        .filter(|p| open_prefix(p))
    {
        tracing::warn!(
            "token prefix {p:?} ends in neither '/' nor '.': it reaches {p:?} and the streams \
             under {p}/ and {p}. alone, no longer {p}-other/... (it did before this release); \
             end it with '/'"
        );
    }
}

impl TokenConfig {
    /// Whether the token reads `stream` (a list: `allows(Need::List(prefix))`).
    pub fn reads(&self, stream: &str) -> bool {
        self.allows(Need::Read(stream))
    }

    /// Whether the token writes `stream`.
    pub fn writes(&self, stream: &str) -> bool {
        self.allows(Need::Write(stream))
    }

    pub fn allows(&self, need: Need<'_>) -> bool {
        allows_need(
            self.read,
            self.write,
            need,
            self.prefixes.iter().map(String::as_str),
        )
    }
}

fn allows_need<'p>(
    read: bool,
    write: bool,
    need: Need<'_>,
    mut prefixes: impl Iterator<Item = &'p str>,
) -> bool {
    let (stream, may, list) = match need {
        Need::Read(s) => (s, read, false),
        Need::Write(s) => (s, write, false),
        Need::Reach(s) => (s, read || write, false),
        Need::List(s) => (s, read, true),
        Need::All => return false,
    };
    may && prefixes.any(|p| reaches(p, stream, list))
        && !stream.starts_with("__")
        && !stream.starts_with(crate::keys::LEDGER)
}

/// Whether a token's or a key's `prefix` reaches `stream` (`list`: every stream whose name
/// starts with `stream`), at a boundary: a prefix that ends in `/` or `.` (or is empty)
/// reaches every name that starts with it; any other, `p`, reaches `p` and the names that go
/// on from it with `/` or `.`, never `p-corp/...` (P1). A list of `p` itself would name
/// `p-corp`: only a prefix at a boundary reaches it.
pub fn reaches(prefix: &str, stream: &str, list: bool) -> bool {
    let Some(rest) = stream.strip_prefix(prefix) else {
        return false;
    };
    !open_prefix(prefix) || rest.starts_with(['/', '.']) || (rest.is_empty() && !list)
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StreamConfig {
    /// Keep at most this many bytes of the stream (its oldest batches go first).
    #[serde(default)]
    pub retention_bytes: Option<u64>,
    /// Drop the stream's batches older than this.
    #[serde(default)]
    pub retention_ms: Option<u64>,
    /// Keep the newest event of every key (`cleanup.policy=compact`), through retention and
    /// restarts; the event key is the compaction key, and the stream is never deduplicated.
    #[serde(default)]
    pub compacted: bool,
    /// The nodes that hold the stream (`placement::nodes_of`). None: the node's `target_copies`.
    /// Every node of a cluster needs the same value, or they disagree on where the stream is.
    #[serde(default)]
    pub copies: Option<u8>,
    /// The stream's events are context extents (`crate::extents`): each is stored as what it
    /// adds to its writer log's arena, and is rebuilt from the arena's first event on. The
    /// node then keeps a rebuilt event's arena with it (the ExtentsTrim model in crates/models/src/extents.rs):
    /// retention cuts a writer log only where an arena starts (`trim_arenas`), an append to
    /// a writer log gone idle is refused (`Node::class_refuses`: its writer starts a new
    /// log), and so is an event with a dedup id. Kept by age only: `retention_bytes` and
    /// `compacted` are refused with it.
    #[serde(default)]
    pub extents: bool,
    /// The stream stays in the object store past `retention_ms`, and is read from there: its
    /// local retention drops only what the store holds (`tier::trim_tiered`; with the store
    /// away, the stream stays on disk), a read below what the node holds is served from the
    /// store (`Uploader::read_cold`), and a delete asks the store for its writers first
    /// (the Tiered model in crates/models/src/tiered.rs). Needs `retention_ms` and
    /// `NodeConfig::object_store`; refused with `retention_bytes` and `compacted`.
    #[serde(default)]
    pub tier: bool,
    /// How long the object store keeps a `tier` stream's batches, by when each was accepted:
    /// past it the store's chunks go, and a read from the start begins after them. None: for
    /// good.
    #[serde(default)]
    pub remote_retention_ms: Option<u64>,
    /// The stream's events are written to the node's export table as Parquet
    /// (`NodeConfig::export`, `crate::export`), its rows removed there when it is deleted, and
    /// (with `remote_retention_ms`) a file once its newest row is past it. Needs `export`.
    #[serde(default)]
    pub export: bool,
}

fn dedup_window_ms() -> Option<u64> {
    None
}

fn dedup_max_entries() -> usize {
    8_000_000
}

fn dormant_after_ms() -> u64 {
    600_000
}

fn hot_streams_bytes() -> u64 {
    256 << 20
}

fn summary_cache_bytes() -> u64 {
    64 << 20
}

fn retention_interval_ms() -> u64 {
    10_000
}

/// A week: a segment is rewritten for a delete at most every three and a half days, and the
/// bound leaves days for a node that is away, a store that does not answer, a pass that fails.
fn delete_within_ms() -> u64 {
    7 * 24 * 3600 * 1000
}

fn recovery_progress_ms() -> u64 {
    5_000
}

fn inflight_bytes() -> usize {
    256 << 20
}

fn gap_held_ms() -> u64 {
    300_000
}

fn tail_cache_bytes() -> usize {
    64 << 20
}

/// Three copies, or one in the Community edition: a node with no peers holds the only one.
pub fn copies_of(enterprise: bool) -> u8 {
    if enterprise { 3 } else { 1 }
}

/// This build's: a config read by serde alone, `NodeConfig::single`. A binary reads its file
/// with its own edition's (`NodeConfig::parse`).
fn copies() -> u8 {
    copies_of(cfg!(feature = "enterprise"))
}

/// What a Community node refuses (`enterprise` false; the design notes, step G): a config
/// that needs more than one node, the control plane or tenants, write caching (with one copy
/// a power cut loses what it acknowledged: lostwrites.feature), and a data directory a cluster
/// kept, before the node writes anything there.
pub fn edition(cfg: &NodeConfig, enterprise: bool) -> Result<()> {
    if enterprise {
        return Ok(());
    }
    let copies = (cfg.streams.iter()).find(|(_, c)| c.copies.is_some_and(|n| n > 1));
    let asked = [
        (!cfg.peers.is_empty()).then(|| format!("peers ({} given)", cfg.peers.len())),
        (cfg.target_copies > 1).then(|| format!("target_copies = {}", cfg.target_copies)),
        copies.map(|(k, c)| format!("streams.{k}.copies = {}", c.copies.unwrap())),
        cfg.control.then(|| "control = true".into()),
        (!cfg.tokens.is_empty()).then(|| "tokens (tenants' scoped tokens)".into()),
        (cfg.object_store.as_ref())
            .filter(|o| !o.destinations.is_empty())
            .map(|_| "object_store.destinations".into()),
        (cfg.object_store.as_ref().and_then(|o| o.takeover_ms))
            .map(|_| "object_store.takeover_ms".into()),
        (cfg.flush_delay_ms > 0).then(|| {
            format!(
                "flush_delay_ms = {} (write caching rests on replicas)",
                cfg.flush_delay_ms
            )
        }),
    ];
    if let Some(what) = asked.into_iter().flatten().next() {
        bail!("{what} needs the Enterprise edition: a Community node runs alone with one copy");
    }
    for kept in ["control", "placement.json"] {
        let p = cfg.data_dir.join(kept);
        anyhow::ensure!(
            !p.exists(),
            "{} is a cluster's (its control plane or placement): opening it needs the Enterprise \
             edition",
            p.display()
        );
    }
    Ok(())
}

/// `init`'s directory, owner-only (0700) whatever the umask, and made so again on a rerun:
/// the files in it hold the cluster's token.
pub fn private_dir(dir: &std::path::Path) -> Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    Ok(())
}

/// A file that holds a token, owner-only (0600) from its creation, whatever the umask: written
/// beside its name and put in place, so a file or a link already there is replaced, never
/// written through or left with its own mode.
pub fn private_file(path: &std::path::Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = path.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    f.write_all(bytes)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// What a Community `icecore-node` refuses on its command line, before it writes (step G):
/// `init --nodes` for more than one node, and `restore --tenant`, a tenants' feature.
pub fn edition_command(nodes: u32, tenant: bool, enterprise: bool) -> Result<()> {
    let what = match () {
        _ if enterprise => return Ok(()),
        _ if nodes > 1 => format!("--nodes {nodes}"),
        _ if tenant => "--tenant".into(),
        _ => return Ok(()),
    };
    bail!("{what} needs the Enterprise edition: a Community node runs alone with one copy")
}

/// What a Community node refuses to serve (`enterprise` false; the design notes, step G):
/// a request only a cluster or its tenants make, answered by saying so. A request of the frame
/// `kind`, or the control request `c` once it is parsed. (`Scope` is answered: no key is taken,
/// which a gateway tells its client as a bad key.)
pub fn edition_serves(kind: Kind, c: Option<&Control>, enterprise: bool) -> Result<()> {
    let what = match (kind_edition(kind), c.map(control_edition)) {
        _ if enterprise => return Ok(()),
        (Edition::Enterprise(what), _) | (_, Some(Edition::Enterprise(what))) => what,
        _ => return Ok(()),
    };
    bail!("{what} needs the Enterprise edition: a Community node runs alone with one copy")
}

/// The edition that serves a request: Community, or Enterprise only, with what the request is
/// for (what a Community node's refusal says).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Edition {
    Community,
    Enterprise(&'static str),
}

/// Where a live feed joins each writer log (`Store::live_start`): its LSN, each log's next
/// sequence, and the batches held that came before their predecessor (`LocalNode::in_log_order`).
type Live = (u64, HashMap<LogId, u64>, HashMap<LogId, BTreeMap<u64, u64>>);

/// An owned stream's runs as its owner last wrote with them, and what it said was acknowledged
/// of them (`LocalNode::committed`).
type Committed = (Vec<(u64, u64)>, u64);

/// How far a live feed sent each owner log it reads (`LocalNode::owner_due`): an owned stream's
/// batches go by sequence as far as they are read, not in the node's log order.
type Gate = HashMap<LogId, u64>;

/// What one read of a live feed did (`LocalNode::feed_read`).
enum Read {
    /// It sent batches.
    Sent,
    /// It found none, past other streams' LSNs: read again.
    Moved,
    /// There is nothing to read: wait.
    Nothing,
    /// The feed ends.
    Ended,
}

/// The edition each frame kind needs: only a peer sends a replicate or a control plane message.
pub fn kind_edition(k: Kind) -> Edition {
    match k {
        Kind::Replicate | Kind::ReplicateMany | Kind::ReplicateTimed => {
            Edition::Enterprise("a peer's replicate")
        }
        Kind::Raft => Edition::Enterprise("a message of the control plane"),
        Kind::Hello
        | Kind::Append
        | Kind::Ack
        | Kind::Control
        | Kind::ControlResp
        | Kind::Error
        | Kind::Batches
        | Kind::TimedBatches
        | Kind::Subscribe
        | Kind::SubscribeMany
        | Kind::AppendMany
        | Kind::HashOnly
        | Kind::Push => Edition::Community,
    }
}

/// The edition each control command needs. No wildcard: a new command names its own.
pub fn control_edition(c: &Control) -> Edition {
    match c {
        Control::Tenant { .. } | Control::Tenants => {
            Edition::Enterprise("the tenants' control plane")
        }
        Control::Repair | Control::Inventory { .. } | Control::Lacks { .. } => {
            Edition::Enterprise("repair between nodes")
        }
        Control::Placement | Control::Place { .. } => {
            Edition::Enterprise("the cluster's placement")
        }
        Control::Admit { .. } => Edition::Enterprise("a tenant's rate across the cluster"),
        // (one node is a majority of 1: the design notes, decision 4)
        Control::Promise { .. }
        | Control::Own { .. }
        | Control::Owned { .. }
        | Control::Status
        | Control::Read { .. }
        | Control::FetchLog { .. }
        | Control::Fetch { .. }
        | Control::ReadCursor { .. }
        | Control::Ends { .. }
        | Control::CursorAt { .. }
        | Control::Commit { .. }
        | Control::Position { .. }
        | Control::Latest { .. }
        | Control::Delete { .. }
        | Control::DeleteOwned { .. }
        | Control::Floor { .. }
        | Control::Streams { .. }
        | Control::Stored { .. }
        | Control::Scope { .. }
        | Control::ScopeOf { .. }
        | Control::Nodes { .. }
        // (a node alone finds what does not read; it has no peer to restore from, and says so)
        | Control::Scrub => Edition::Community,
        #[cfg(feature = "agents")]
        Control::ReadEvent { .. } => Edition::Community,
    }
}

/// `resp` for a connection whose hello says no protocol with times (`timed` false, an earlier change's
/// review): a `TimedBatches` answer without its times, as a plain read's `Batches`; one whose
/// times do not read is an error on its request, never sent on as it is.
fn untimed_answer(resp: Frame, timed: bool) -> Frame {
    if timed || resp.kind != Kind::TimedBatches {
        return resp;
    }
    match decode_timed_batches(resp.body) {
        Ok((_, batches)) => Frame::new(Kind::Batches, resp.req_id, batches),
        Err(e) => Frame::new(Kind::Error, resp.req_id, Bytes::from(e.to_string())),
    }
}

fn rpc_ms() -> u64 {
    1000
}

/// `NodeConfig::control_heartbeat_ms` by default.
pub fn control_heartbeat_ms() -> u64 {
    250
}

/// `NodeConfig::control_election_ms` by default: a commit of a vote on a loaded disk took
/// longer than the library's 250 to 500 ms, and no election ended (CI's audit test;
/// `consensus::model::a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout`).
pub fn control_election_ms() -> (u64, u64) {
    (1000, 2000)
}

fn repair_ms() -> u64 {
    1000
}

fn drain_ms() -> u64 {
    10_000
}

/// What a stream (its config key: its name, or its class) ingested and served, for `/metrics`.
#[derive(Default)]
pub struct StreamCounts {
    pub appended_events: u64,
    pub appended_bytes: u64,
    pub replicated_events: u64,
    pub replicated_bytes: u64,
    pub dedup_dropped: u64,
    pub read_bytes: u64,
}

/// An append's answer, as `icecore_append_seconds` labels it.
const OUTCOMES: [&str; 4] = ["ok", "duplicate", "rejected", "error"];

/// Requests by kind and outcome (`icecore_requests_total`).
const KINDS: [&str; 8] = [
    "hello",
    "append",
    "replicate",
    "read",
    "commit",
    "control",
    "subscribe",
    // (an old A/B standby's frame, refused: its own label, not control's errors)
    "hash_only",
];

const RESULTS: [&str; 4] = ["ok", "error", "forbidden", "unauthenticated"];

const HELLO: usize = 0;

const SUBSCRIBE: usize = 6;

/// What a client token did, for `/metrics`.
#[derive(Default)]
pub struct Traffic {
    pub appends: AtomicU64,
    pub append_bytes: AtomicU64,
    pub requests: AtomicU64,
    pub sent_bytes: AtomicU64,
    pub refused: AtomicU64,
    /// Appends refused for the token's rate, and how long the others waited for it.
    pub over_rate: AtomicU64,
    pub rate_wait_us: AtomicU64,
    /// The token's rate, and the name it is counted under (`rate_key`).
    pub limit: Option<(u64, String)>,
}

/// The hooks a cluster adds (`ext::Ext`), in a module of their own: never in scope where
/// `Node` is used, where their names would take the place of its own methods' (`self: Arc<Self>`
/// is looked up before `&self`). They are called on the `dyn Ext` alone.
pub mod ext {
    use super::*;

    /// What a cluster adds to the local node (`Node` is the one there is): a `LocalNode` with
    /// none is one node on its own, and answers each of these as one node does.
    pub trait Ext: Send + Sync {
        /// This node's failure domain, by the cluster's list.
        fn domain(&self) -> String;
        /// Whether this node is one of the stream's nodes.
        fn holds(&self, stream: &str) -> bool;
        /// The copies the node's own records (reader positions, deletes) are acknowledged at.
        fn majority(&self) -> u8;
        /// An append: this node's copy, and the stream's other nodes' (`Node::append`).
        fn append(self: Arc<Self>, copies: u8, bytes: Bytes) -> BoxFuture<'static, Ack>;
        /// The streams of every node, with `here` this node's page (`Node::streams`).
        fn streams(
            self: Arc<Self>,
            q: (String, String, u32),
            here: (Vec<String>, bool),
        ) -> BoxFuture<'static, Result<(Vec<String>, bool)>>;
        /// `batch` is durable on this node (the archive takes note).
        fn durable(&self, batch: &Batch);
        /// A retention pass dropped what it dropped (`Node::forget_gone`).
        fn retained(&self);
        /// The class a stream the config does not name is kept by: its tenant's (under the
        /// key `<tenant>/*`, which `LocalNode::class` makes: an append reads no key).
        fn class(&self, stream: &str) -> Option<StreamConfig>;
        /// Whether the stream's requests wait for the node's first copy of the tenants' classes.
        fn class_unknown(&self, stream: &str) -> bool;
        /// Whether a request of `ident` for the stream goes to one of the stream's nodes.
        fn passes_on(&self, ident: Ident, stream: &str) -> bool;
        /// A request one of the stream's nodes answers (`Node::forward`); `once`: one that
        /// must be applied at most once (a delete), sent to one node at most.
        fn forward(
            self: Arc<Self>,
            stream: String,
            kind: Kind,
            body: Bytes,
            once: bool,
        ) -> BoxFuture<'static, Result<Frame>>;
        /// A live feed one of the stream's nodes serves (`Node::relay_feed`).
        fn relay_feed(
            self: Arc<Self>,
            stream: String,
            req: Frame,
            ident: Ident,
            tx: Out,
        ) -> BoxFuture<'static, ()>;
        /// The members of a feed of several streams this node does not hold, each carried by
        /// one of its nodes (`Node::relay_many`): `changes` are their adds and removes, and
        /// what their nodes answer and push goes to `tx`. It returns when one of them ends its
        /// part, with why (the feed ends, and says so), or with none once that is said (a key
        /// refused) or nobody is told (`changes` closed, `tx` gone).
        fn relay_many(
            self: Arc<Self>,
            req_id: u64,
            ident: Ident,
            tx: Out,
            changes: mpsc::Receiver<SubscribeMany>,
        ) -> BoxFuture<'static, Option<String>>;
        /// A tenant's key a connection presented, if the control plane takes it.
        fn key(&self, token: &str) -> Option<Ident>;
        /// What a tenant's key may do now.
        fn scope(&self, key: &Presented) -> Option<Scope>;
        /// A token's append rate, counted for the cluster (`Node::admit_rate`): the wait, or
        /// none if it is refused.
        fn admit_rate(
            self: Arc<Self>,
            key: String,
            rate: u64,
            bytes: u64,
        ) -> BoxFuture<'static, Option<u64>>;
        /// A peer's copy of a batch (`Node::replicate`).
        /// `from`: the peer that sent it, and the incarnation its link's hello said.
        /// `accept`: when its origin accepted it (`Kind::ReplicateTimed`), else None (a peer of a
        /// version before it: it is accepted now, here).
        fn replicate(
            self: Arc<Self>,
            batch: Bytes,
            fenced: bool,
            from: (u32, u64),
            accept: Option<u64>,
        ) -> BoxFuture<'static, Ack>;
        /// A message of the control plane's log, from peer `from` (authenticated).
        fn raft(self: Arc<Self>, from: u32, body: Bytes) -> BoxFuture<'static, Result<Bytes>>;
        /// A request of the Enterprise edition, and those a cluster answers its own way.
        fn control(
            self: Arc<Self>,
            c: Control,
            ident: Ident,
        ) -> BoxFuture<'static, Result<ControlResp>>;
        /// Restores a batch whose copy here (at `lsn`) does not read, from a peer.
        fn restore(self: Arc<Self>, id: BatchId, lsn: u64) -> BoxFuture<'static, Result<()>>;
        /// A batch was logged in place of another (the archive takes note).
        fn replaced(&self, log: &LogId, first_seq: u64);
        /// The cluster's own series of `/metrics`, and its peers'.
        fn metrics(&self, out: &mut String);
        fn peer_metrics(&self, out: &mut String);
        /// The oldest delete the archive has yet to follow.
        fn oldest_deleted(&self) -> Option<u64>;
    }
}

/// Probes in a row a peer must miss to be gone (with `replace_after_ms` since its last answer):
/// a peer is gone because it does not answer, not because the leader was slow to ask.
pub const MISSES: u32 = 3;

/// An idle token saves up this much of its rate, and an append waits at most this long for
/// its turn: under a client's RPC timeout, so a waiting append is not also retried elsewhere.
const LIMIT_BURST_NS: u64 = 1_000_000_000;

const LIMIT_MAX_WAIT_NS: u64 = 500_000_000;

/// A byte rate limit (the generic cell rate algorithm): one time, when the bytes admitted so
/// far are paid for at the rate. An append goes ahead then, and adds its own bytes' time.
pub struct Limiter {
    /// The rate, and the time the bytes admitted so far are paid for at it.
    paid: parking_lot::Mutex<(u64, u64)>,
}

impl Limiter {
    pub fn new(bytes_per_s: u64) -> Limiter {
        Limiter {
            paid: parking_lot::Mutex::new((bytes_per_s, 0)),
        }
    }

    /// Admits an append of `bytes` at `now_ns`: how long it waits before it goes ahead. None:
    /// longer than an append may wait, and nothing is charged.
    pub fn admit(&self, bytes: u64, now_ns: u64) -> Option<u64> {
        let rate = self.paid.lock().0;
        self.admit_at(bytes, now_ns, rate)
    }

    /// `admit` at `rate` from now on: what was counted stays counted, so a rate that changes
    /// (a class changed, two gateways' configs that differ) grants no fresh burst
    /// (crates/models/src/rate.rs, `keep_on_rate`). What is owed, or saved up, is bytes: at
    /// another rate it is owed for as long as those bytes take at it, so a rate raised is
    /// not held back by a debt run up at the old one.
    pub fn admit_at(&self, bytes: u64, now_ns: u64, rate: u64) -> Option<u64> {
        let mut paid = self.paid.lock();
        let rate = rate.max(1);
        if paid.0 != rate {
            let off = paid.1 as i128 - now_ns as i128;
            let at = now_ns as i128 + off * paid.0 as i128 / rate as i128;
            (paid.0, paid.1) = (rate, at.clamp(0, u64::MAX as i128) as u64);
        }
        let cost = bytes as u128 * 1_000_000_000 / paid.0 as u128;
        // (time unused is credit, up to the burst)
        let start = paid.1.max(now_ns.saturating_sub(LIMIT_BURST_NS));
        let wait = start.saturating_sub(now_ns);
        if wait > LIMIT_MAX_WAIT_NS {
            return None;
        }
        paid.1 = start.saturating_add(cost.min(u64::MAX as u128) as u64);
        Some(wait)
    }
}

/// The name a token's rate is counted under across the cluster (`Node::admit_rate`): its
/// digest, so the token is not sent about. The nodes and the gateways that hold one token
/// count it once.
pub fn rate_key(token: &str) -> String {
    let d = crate::keys::digest(token.as_bytes());
    let hex: String = d[..16].iter().map(|b| format!("{b:02x}")).collect();
    format!("token/{hex}")
}

/// The local node: its log, its streams, their retention, its feeds and its answers, as one
/// node serves them. A cluster (`Node`, `ext`) adds placement, replication, the control
/// plane, tenants and the archive.
pub struct LocalNode {
    pub cfg: NodeConfig,
    /// (shared with the blocking thread a checkpoint commits on)
    pub store: Arc<Store>,
    /// The object store a node alone puts its log in (`NodeConfig::object_store`).
    pub uploader: Option<crate::tier::Uploader>,
    /// The export of a node alone (`NodeConfig::export`).
    #[cfg(feature = "export")]
    pub exporter: Option<crate::export::Exporter>,
    /// Per client token: the unscoped one, then the scoped ones as the config lists them.
    pub traffic: Vec<Traffic>,
    /// Batches a stream's own retention forgot, by its config key (its name, or its class).
    pub trimmed: parking_lot::Mutex<BTreeMap<String, u64>>,
    /// Deletes this node accepted (`delete_stream`) that deleted something.
    pub deletes: AtomicU64,
    /// The clock the rate limits run on.
    pub started: Instant,
    pub wal: Wal,
    /// Sealed segments past which the node seals none early (`EARLY_SEALS`; a field for its
    /// test), and whether it is over its streams' budget with no room to make (`relieve`):
    /// appends that would bring a stream into RAM then wait.
    pub early_seals: AtomicUsize,
    pub crowded: AtomicBool,
    /// The listeners' tasks (`listen`), each with the connections it took: `shutdown` ends
    /// them. And whether it has (a connection's task cut short then takes its writes with it).
    pub listeners: parking_lot::Mutex<Vec<tokio::task::AbortHandle>>,
    pub stopped: Arc<AtomicBool>,
    /// Whether the node drains (`drain`): its listeners and connections take no more.
    pub draining: tokio::sync::watch::Sender<bool>,
    pub inflight: Semaphore,
    /// The requests held in memory, in bytes: clients', and peers' (`NodeConfig::inflight_bytes`
    /// each: a peer's replicate never waits behind the clients' appends that wait for it).
    pub admitted: [Meter; 2],
    /// Held while a client batch is deduplicated and queued to the log, so ids are claimed in
    /// log order: a batch whose duplicates were dropped is durable only after the batches that
    /// claimed them (the log commits in order and fences on any write error).
    pub dedup: parking_lot::Mutex<Option<Streams>>,
    pub dedup_dropped: AtomicU64,
    /// Each log held at a gap, and when this node first saw it so (`icecore_logs_held_at_gap`).
    gaps: parking_lot::Mutex<HashMap<LogId, u64>>,
    /// Records the dedup window's rebuild at this start could not read (and skipped).
    pub dedup_rebuild_unread: u64,
    /// Compacted streams: key -> its newest event (see `Compacted`).
    pub compact: parking_lot::Mutex<HashMap<String, Compacted>>,
    /// This node's writer log for consumer-position commits (a new epoch per boot).
    pub pos_log: LogId,
    pub pos_seq: AtomicU64,
    /// The event time (us) of this node's last position commit: it never goes back.
    pub pos_time: AtomicU64,
    /// This node's writer log for deletes (`delete_stream`; a new epoch per boot).
    pub floor_log: LogId,
    pub floor_seq: AtomicU64,
    /// Held while the cleaner copies batches forward and while a replacement takes a batch's
    /// place, so a copy never carries bytes a replacement superseded.
    pub clean: tokio::sync::Mutex<()>,
    /// Held by a retention pass and by `relieve`: one checkpoint is taken and written at a time.
    pub pass: tokio::sync::Mutex<()>,
    pub copied_bytes: AtomicU64,
    /// Of `copied_bytes`, those of deletes' rewrites: none of them spends the credit.
    pub rewritten_bytes: AtomicU64,
    /// What the node may copy forward now (`copy_room`): what it had taken in and copied
    /// under the cap's rule when that was last worked out, and the credit then.
    pub copy_credit: parking_lot::Mutex<(u64, u64, f64)>,
    pub copied_batches: AtomicU64,
    /// Batches the node cap cut from streams that still retained them, by stream.
    pub forced: parking_lot::Mutex<BTreeMap<String, u64>>,
    /// Passes whose `Store::vacate` failed: in all, and in a row (the drop waits for at most
    /// `VACATE_TRIES` of them).
    pub vacate_errors: AtomicU64,
    pub vacate_failed: AtomicU64,
    /// The checkpoints taken (`checkpoint`), for a test that counts a pass's.
    checkpoints: AtomicU64,
    /// The times a feed of several streams found no member to read and waited (`many_feed`),
    /// for a test that writes once one is idle.
    feed_idles: AtomicU64,
    /// What the rewrite for a delete copies a pass, at most (`DOOM_PASS_BYTES`), and the
    /// volume's free bytes as it sees them (`u64::MAX`: what `statvfs` says): tests set less.
    pub doom_pass: AtomicU64,
    pub free_seen: AtomicU64,
    /// What the rewrite for a delete would copy, while it waits for room on the volume (0:
    /// it does not wait): `icecore_deleted_rewrite_waiting_bytes`.
    pub rewrite_waits: AtomicU64,
    /// This boot, for peers following its log (`Control::Inventory`; `Store::boot`).
    pub incarnation: u64,
    /// The config has a class (a `streams` key ending in `*`): streams not named in it may
    /// have a retention too.
    pub classes: bool,
    /// Appends by their answer (`OUTCOMES`), from arrival to answer.
    pub append_seconds: [Histogram; 4],
    pub per_stream: parking_lot::Mutex<HashMap<String, StreamCounts>>,
    pub requests: [[AtomicU64; RESULTS.len()]; KINDS.len()],
    /// `Kind::ReplicateMany` frames taken from peers (`icecore_replicate_frames_total`).
    pub replicate_frames: AtomicU64,
    /// `Kind::AppendMany` frames taken from clients (`icecore_append_frames_total`).
    pub append_frames: AtomicU64,
    /// Open connections: clients', peers'.
    pub connections: [AtomicU64; 2],
    pub retention_seconds: Histogram,
    /// The cluster this node is part of, if any (`Ext`): none, and the node is one node.
    pub ext: std::sync::OnceLock<std::sync::Weak<dyn ext::Ext>>,
    /// Whether the node serves the Enterprise edition's requests (`edition_serves`).
    pub enterprise: bool,
    /// The node's copies of its owned streams (`owned`), and how far it last found each held
    /// its log (`held_copy`). Limitation: an entry a stream owned since the node started; drop
    /// a stream's when it leaves RAM if many owned streams go idle.
    pub owned: Arc<crate::owned::Copies>,
    held: parking_lot::Mutex<HashMap<String, (crate::owned::Copy, u64)>>,
    /// Per owned stream, the log its owner last wrote with and what it said was acknowledged
    /// of it (`Control::Own`'s `acked`): readers read that far (F1-1, `owner_end`). The newest
    /// mark, in RAM; the copy's record has it as of the owner's last tell (`mark_of`).
    committed: parking_lot::Mutex<HashMap<String, Committed>>,
}

impl LocalNode {
    /// The cluster this node is part of, if any.
    fn ext(&self) -> Option<Arc<dyn ext::Ext>> {
        self.ext.get().and_then(std::sync::Weak::upgrade)
    }

    /// This node's failure domain.
    fn domain(&self) -> String {
        self.ext()
            .map_or_else(|| self.cfg.domain.clone(), |x| x.domain())
    }

    /// Whether this node is one of the stream's nodes: one node alone holds every stream.
    fn holds(&self, stream: &str) -> bool {
        self.ext().is_none_or(|x| x.holds(stream))
    }

    /// The copies the node's own records are acknowledged at.
    fn majority(&self) -> u8 {
        self.ext().map_or(1, |x| x.majority())
    }
}

/// How often the node checks what its streams in RAM cost (`Node::relieve`), in ms.
const RELIEF_MS: u64 = 100;

/// `f` on a blocking thread (`spawn_blocking`): a slow disk holds that, not a worker that
/// answers requests. In the simulation's build (`sim`, crates/cluster/tests/sim.rs) on the
/// calling thread, in no virtual time: else when its answer lands among the simulation's
/// steps is the machine's timing, and a seed would not replay.
pub async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    // (and under shuttle's schedules, `wal::model_shuttle`, which have no runtime to spawn on)
    #[cfg(any(feature = "sim", all(test, shuttle)))]
    return Ok(f());
    #[cfg(not(any(feature = "sim", all(test, shuttle))))]
    Ok(tokio::task::spawn_blocking(f).await?)
}

/// Whether the store holds sequence number `k` of owned stream `stream`'s owner log `log`
/// (its runs) as its retention left it, and if so its retention keeps the stream from `k`
/// from now on (`Store::pin`: the look and the pin one step against a trim). A node that never
/// held it says no, and hears of the checkpoint with an owner's request once it does.
/// (`log` is one `Copy::accept` took: its first run starts at 0, so one holds `k`.)
fn pin(store: &Store, stream: &str, log: &[(u64, u64)], k: u64) -> bool {
    log.iter()
        .rev()
        .find(|r| r.1 <= k)
        .is_some_and(|&(epoch, _)| {
            let log = LogId {
                stream: stream.into(),
                writer: OWNER.into(),
                epoch,
            };
            store.pin(&log, k)
        })
}

/// How long the node waits before it next looks at what its streams in RAM cost, in ms, after
/// a look that put `left` streams out (None: they were under the budget): ten times as long
/// when it was over and none could leave.
fn relief_wait(left: Option<usize>) -> u64 {
    RELIEF_MS * if left == Some(0) { 10 } else { 1 }
}

/// Sealed segments past which none is sealed early. The bound is on all the log's segments,
/// because it is the manifest's: that holds 1,149 (`MF_SLOT`, 57 bytes each) and a roll past
/// them fails, so the rest is for the segments that fill. A log configured to hold 1,000
/// full segments (its cap over `segment_size`) therefore seals none early.
const EARLY_SEALS: usize = 1000;

/// The least an active segment holds for it to be sealed early: this part of a segment, and
/// no more than this many bytes. Below it the streams stay, which bounds what they cost by
/// what so few bytes can introduce, and the segments a log holds by this many times as many.
const EARLY_SEAL_PART: u64 = 64;

const EARLY_SEAL_BYTES: u64 = 16 << 20;

/// Within a pass, the cost of the streams in RAM past which it looks for some to put out: an
/// eighth of the budget over the budget, or over what the last look left (`floor`).
fn relief_due(budget: usize, floor: usize) -> usize {
    budget.max(floor) + budget / 8
}

/// Live feeds one connection carries at a time.
pub const MAX_FEEDS_PER_CONN: usize = 1024;

/// Passes in a row whose `Store::vacate` may fail before the cap drops its segments all the
/// same (`Node::retain_segments`).
const VACATE_TRIES: u64 = 3;

/// What the rewrite for a delete copies forward in one pass, at most (past one segment's
/// worth): a long one goes on at the next passes, each dropping what it copied, so a crash
/// costs a pass's worth of it, and appends never wait behind a whole log's copy.
const DOOM_PASS_BYTES: u64 = 256 << 20;

/// Aborts a task when dropped while the node is stopping (`Node::shutdown`).
struct Stopping(Arc<AtomicBool>, tokio::task::AbortHandle);

impl Drop for Stopping {
    fn drop(&mut self) {
        if self.0.load(Ordering::Acquire) {
            self.1.abort();
        }
    }
}

/// How long a node's start waits for another to let go of its data directory's log.
const WAL_PATIENCE: Duration = Duration::from_secs(10);

/// The node's WAL, once its log's directory is the node's alone (`icecore_storage::LOCK`). A
/// node opened again in one process waits up to `patience` for the one before to let go (its
/// WAL thread ends after the node is dropped), as for the control plane's log
/// (`consensus::hold`); a second process given the same data directory then refuses to start.
pub async fn open_wal(cfg: icecore_storage::Config, patience: Duration) -> Result<Wal> {
    let until = crate::clock::tokio_now() + patience;
    loop {
        match Wal::open(cfg.clone()) {
            Err(e) if matches!(e.downcast_ref(), Some(icecore_storage::Error::Locked(_))) => {
                if crate::clock::tokio_now() >= until {
                    bail!("another node holds this data directory: {e:#}");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            wal => return wal,
        }
    }
}

/// Whether the batch the cap keeps is in a segment below the one at `from` (what a rewrite
/// that waits for room still drops). The segment at `from` is the first a delete dooms: its
/// batches are the rewrite's, never the cap's.
fn kept_below(k: &Kept, from: u64) -> bool {
    k.lsn < from
}

/// Most bytes of a connection's first frame, its hello: until it is read nothing says who
/// sends it, so anyone could have the node hold a frame.
pub const MAX_HELLO_BYTES: usize = 64 << 10;

/// Most bytes of answers and pushes a connection has read, built or queued for its socket
/// (`Out`): a reader that stops reading costs this, not what it asked for.
pub const CONN_OUT_BYTES: usize = 4 * MAX_FRAME_BYTES;

/// What a live feed reads ahead at most: `Store::tail`'s bytes and the batch that passes them.
const FEED_READ: usize = (1 << 20) + MAX_BATCH_BYTES;

/// Cursor feed read chunk (P17): 4 MiB per page, bounded by `CURSOR_FEED_READ` of `CONN_OUT_BYTES`.
const CURSOR_FEED_CHUNK: usize = 4 << 20;

const CURSOR_FEED_READ: usize = CURSOR_FEED_CHUNK + MAX_BATCH_BYTES;

/// The most bytes the answer to a control request takes of its connection's `CONN_OUT_BYTES`
/// before it is read or built.
pub fn answer_bound(c: &Control) -> usize {
    match c {
        Control::ReadCursor { max_bytes, .. } | Control::FetchLog { max_bytes, .. } => {
            (*max_bytes as usize).min(MAX_FRAME_BYTES / 2) + MAX_BATCH_BYTES
        }
        // a line each
        Control::Commit { .. }
        | Control::Delete { .. }
        | Control::DeleteOwned { .. }
        | Control::Floor { .. }
        | Control::Repair => 0,
        _ => MAX_FRAME_BYTES,
    }
}

/// Applies a stream's own retention now: how many batches it forgot.
fn trim(store: &Store, stream: &str, c: &StreamConfig, now: u64) -> usize {
    match (c.extents, c.retention_ms) {
        // (only what the store holds: the Tiered model's `tier_gate`)
        (_, Some(age)) if c.tier => crate::tier::trim_tiered(store, stream, age, now),
        (false, _) => store.trim_stream(stream, c.retention_bytes, c.retention_ms, now),
        #[cfg(feature = "agents")]
        (true, Some(age)) => extents::trim_arenas(store, stream, age, now),
        // (none without `agents`: `open_with` refuses the class)
        (true, _) => 0,
    }
}

/// Refuses a cursor from the wire that names more writer logs than `MAX_CURSOR_LOGS`.
fn cursor_fits(cursor: &[(String, u64, u64)]) -> Result<()> {
    anyhow::ensure!(
        cursor.len() <= MAX_CURSOR_LOGS,
        "a cursor names at most {MAX_CURSOR_LOGS} writer logs: {}",
        cursor.len()
    );
    Ok(())
}

/// Whether `path` is on a dm-crypt device, or on a device stacked on such, by the sysfs at
/// `sys`: the block device it is on (`dev/block/<major>:<minor>`) has a `dm/uuid` that starts
/// `CRYPT-` (LUKS1, LUKS2 and plain dm-crypt), or it has `slaves` and every one of them is
/// so, down the stack: a device on several (RAID, an LVM volume over disks) writes to each.
/// A file system on no block device (tmpfs, overlay, btrfs' anonymous ids) is not, nor is a
/// device whose `slaves` do not read.
///
/// Best effort: the `CRYPT-` uuid is what cryptsetup names its devices, not the device's
/// target, which sysfs does not show (`dmsetup table` reads it, as root): `dmsetup create
/// --uuid CRYPT-x` over a plain disk passes. It guards against a node started on the wrong
/// volume, not against whoever is root on the machine.
pub fn encrypted_volume(sys: &std::path::Path, path: &std::path::Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let dev = std::fs::metadata(path)?.dev();
    let (major, minor) = (libc::major(dev), libc::minor(dev));
    Ok(crypt_below(
        &sys.join(format!("dev/block/{major}:{minor}")),
        0,
    ))
}

/// `encrypted_volume` for the device at `dir`, `depth` layers down (8 at most).
fn crypt_below(dir: &std::path::Path, depth: u32) -> bool {
    let uuid = std::fs::read_to_string(dir.join("dm/uuid")).unwrap_or_default();
    // every device below, each with dm-crypt on every path down (one plain disk of
    // an aggregate is tenants' bytes in the clear); none, or one that does not read, is not
    let below = || {
        let slaves =
            std::fs::read_dir(dir.join("slaves")).and_then(|d| d.collect::<Result<Vec<_>, _>>());
        slaves.is_ok_and(|s| !s.is_empty() && s.iter().all(|e| crypt_below(&e.path(), depth + 1)))
    };
    uuid.starts_with("CRYPT-") || (depth < 8 && below())
}

/// Names per answer to `Control::Streams` at most.
const LIST_MAX: u32 = 1000;

/// Most bytes the cleaner copies forward in one group (one write to the log, as a client group).
const COPY_CHUNK: u64 = 4 << 20;

/// Largest copy-forward group for `cfg`: under write caching, capped to `flush_bytes` (floored
/// at 64 KiB) so a single copy group does not cross `2 * flush_bytes` and force a synchronous
/// `fdatasync` under the WAL lock (an earlier change).
fn copy_limit_for(cfg: &NodeConfig) -> u64 {
    let cap = if cfg.flush_delay_ms > 0 {
        COPY_CHUNK.min(cfg.flush_bytes.max(64 << 10))
    } else {
        COPY_CHUNK
    };
    cap.min(cfg.segment_size - icecore_storage::SEG_HEADER)
}

/// What copying `cost` bytes of records in groups of at most `limit` adds to the log at most: a
/// new segment's header for each group (`groups`: any two groups in a row hold more than
/// `limit`).
fn copy_bytes(cost: u64, limit: u64) -> u64 {
    if cost == 0 {
        return 0;
    }
    cost + icecore_storage::SEG_HEADER * (2 * cost / limit + 1)
}

/// The most credit to copy a node holds (`Node::copy_room`): its cap's worth, and a segment
/// at least.
fn copy_credit_most(cfg: &NodeConfig) -> f64 {
    cfg.retention_bytes.unwrap_or(0).max(cfg.segment_size) as f64
}

/// Whether copying `cost` bytes in groups of at most `limit` fits in `room` bytes.
fn fits(cost: u64, limit: u64, room: u64) -> bool {
    copy_bytes(cost, limit) <= room
}

/// The kept batches, in order, in groups of at most `limit` bytes (a larger one alone).
fn groups(kept: &[Kept], limit: u64) -> Vec<Vec<u64>> {
    let mut out: Vec<(u64, Vec<u64>)> = vec![];
    for k in kept {
        match out.last_mut() {
            Some((size, g)) if *size + k.cost <= limit => {
                *size += k.cost;
                g.push(k.lsn);
            }
            _ => out.push((k.cost, vec![k.lsn])),
        }
    }
    out.into_iter().map(|g| g.1).collect()
}

/// The internal compacted stream of consumer positions, keyed by group and stream.
pub const POSITIONS: &str = "__positions";

/// A name as a label's value in `/metrics`: a backslash, a quote and a newline escaped, as the
/// exposition format reads them back. A group's or a stream's name is a client's to choose.
pub fn label(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for c in name.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// Most bytes of a reader's position (its cursor, encoded): what one commit may add to every
/// node's RAM.
const MAX_POSITION_BYTES: usize = 1 << 20;

pub fn position_key(group: &str, stream: &str) -> Vec<u8> {
    [group.as_bytes(), b"\0", stream.as_bytes()].concat()
}

/// Where an event stands in read order: (event time, writer, epoch, seq).
pub type Order = (u64, String, u64, u64);

/// A compacted stream: key -> (its newest event's place in read order, LSN here, payload).
/// The newest is the last in read order, not the last logged here: replication and repair bring
/// batches to each node in its own order, and every node must pick the same value (crates/models/src/consumers.rs).
pub type Compacted = BTreeMap<Vec<u8>, (Order, u64, Bytes)>;

const SNAP_MAGIC: &[u8; 4] = b"PCS2";

/// A compacted stream's snapshot: magic, count, then (key len u16, key, time u64, writer len
/// u16, writer, epoch u64, seq u64, lsn u64, payload len u32, payload) per key, then CRC-32C of
/// everything before it.
pub fn encode_snapshot(m: &Compacted) -> Vec<u8> {
    let mut b = SNAP_MAGIC.to_vec();
    b.extend_from_slice(&(m.len() as u64).to_le_bytes());
    for (k, ((time, writer, epoch, seq), lsn, p)) in m {
        b.extend_from_slice(&(k.len() as u16).to_le_bytes());
        b.extend_from_slice(k);
        b.extend_from_slice(&time.to_le_bytes());
        b.extend_from_slice(&(writer.len() as u16).to_le_bytes());
        b.extend_from_slice(writer.as_bytes());
        for v in [epoch, seq, lsn] {
            b.extend_from_slice(&v.to_le_bytes());
        }
        b.extend_from_slice(&(p.len() as u32).to_le_bytes());
        b.extend_from_slice(p);
    }
    let c = crc32c::crc32c(&b);
    b.extend_from_slice(&c.to_le_bytes());
    b
}

pub fn decode_snapshot(b: &[u8]) -> Result<Compacted> {
    let fail = || anyhow!("compacted-stream snapshot is damaged or of an unknown version");
    let (body, crc) = b
        .split_at_checked(b.len().checked_sub(4).ok_or_else(fail)?)
        .ok_or_else(fail)?;
    if crc32c::crc32c(body) != u32::from_le_bytes(crc.try_into()?) {
        return Err(fail());
    }
    if body.get(..4) == Some(&b"PCS1"[..]) {
        // (written before read-order compaction, an earlier change, by no release kept since)
        bail!("a compacted-stream snapshot of format 1 (PCS1): this node reads format 2 (PCS2)");
    }
    if body.get(..4) != Some(&SNAP_MAGIC[..]) {
        return Err(fail());
    }
    let mut c = &body[4..];
    let mut take = |n: usize| -> Result<&[u8]> {
        let (a, rest) = c.split_at_checked(n).ok_or_else(fail)?;
        c = rest;
        Ok(a)
    };
    let n = u64::from_le_bytes(take(8)?.try_into()?);
    let mut m = Compacted::new();
    for _ in 0..n {
        let kl = u16::from_le_bytes(take(2)?.try_into()?) as usize;
        let k = take(kl)?.to_vec();
        let time = u64::from_le_bytes(take(8)?.try_into()?);
        let wl = u16::from_le_bytes(take(2)?.try_into()?) as usize;
        let writer = String::from_utf8(take(wl)?.to_vec()).map_err(|_| fail())?;
        let epoch = u64::from_le_bytes(take(8)?.try_into()?);
        let seq = u64::from_le_bytes(take(8)?.try_into()?);
        let order = (time, writer, epoch, seq);
        let lsn = u64::from_le_bytes(take(8)?.try_into()?);
        let pl = u32::from_le_bytes(take(4)?.try_into()?) as usize;
        m.insert(k, (order, lsn, Bytes::copy_from_slice(take(pl)?)));
    }
    if !c.is_empty() {
        return Err(fail());
    }
    Ok(m)
}

/// Writes each file in `dir` durably: a temporary file, fsynced, renamed, then the directory.
pub fn write_durably(dir: &std::path::Path, files: Vec<(PathBuf, Vec<u8>)>) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    for (p, bytes) in files {
        let tmp = p.with_extension("tmp");
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &p)?;
    }
    // the renames are durable only once the directory is
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn snapshot_path(dir: &std::path::Path, stream: &str) -> PathBuf {
    dir.join("compact")
        .join(format!("{}.snap", hex_encode(stream.as_bytes())))
}

/// The digests of a batch's keyed events, with their positions.
pub fn digests(batch: &Batch) -> Vec<(usize, u64)> {
    let seed = dedup::stream_seed(&batch.id.log.stream);
    batch
        .keys()
        .enumerate()
        .filter_map(|(i, k)| Some((i, dedup::digest(seed, k?))))
        .collect()
}

/// Applies a durable batch at `lsn` to a compacted stream's newest values (by read order).
fn apply_compacted(m: &mut Compacted, batch: &Batch, lsn: u64) {
    let kvs = match batch.keyed() {
        Ok(kvs) => kvs,
        Err(e) => {
            // the CRC held, so its producer wrote it this way; the log keeps it as written
            tracing::error!(
                "compacted stream {}: batch {:?} unreadable: {e}",
                batch.id.log.stream,
                batch.id
            );
            return;
        }
    };
    let log = &batch.id.log;
    for (seq, time, k, p) in kvs {
        let order = (time, log.writer.clone(), log.epoch, seq);
        if m.get(&k).is_none_or(|(o, ..)| *o <= order) {
            m.insert(k, (order, lsn, p));
        }
    }
}

/// The epoch a delete deletes a stream below: just above every writer log the nodes asked hold
/// of it, and no lower than `held`, the floor it has here. No clock: an epoch is its writer's
/// choice (the SDK's is its clock in nanoseconds; a counter is as good), and a floor at this
/// node's clock would refuse every writer with lower epochs, and every new one for as long as
/// this node's clock is ahead of theirs.
/// A delete by the owner of `owner` (`Control::DeleteOwned`) against the owner `fences` the
/// stream's nodes promised: refused (`Refused::Fenced`, the newest) if one is newer.
pub fn fenced(owner: Option<u64>, fences: &[u64]) -> Result<()> {
    let newest = fences.iter().copied().max().unwrap_or(0);
    match owner {
        Some(e) if newest > e => Err(crate::proto::Refused::Fenced(newest).into()),
        _ => Ok(()),
    }
}

fn delete_floor(held: u64, epochs: &[u64]) -> Result<u64> {
    let top = epochs.iter().copied().max();
    anyhow::ensure!(
        top != Some(u64::MAX),
        "a writer log with the last epoch cannot be deleted"
    );
    Ok(top.map_or(0, |e| e + 1).max(held))
}

/// The clock in nanoseconds: the epoch of the node's own writer logs.
pub fn now_ns() -> u64 {
    crate::clock::since_epoch().as_nanos() as u64
}

pub fn now_s() -> u64 {
    crate::clock::since_epoch().as_secs()
}

/// A batch queued to the log by `begin_local`; `claimed`: it took dedup ids.
pub struct Queued {
    rx: oneshot::Receiver<Result<u64, String>>,
    claimed: bool,
}

pub enum Local {
    Stored,
    Duplicate,
    Conflict(String),
    /// What the log forgot here: refused to a writer, nothing missing to repair.
    Expired(String),
    /// `Reserve::Closed`: refused, and no copy.
    Closed(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ident {
    /// The unscoped token's holder.
    Client,
    /// The holder of `cfg.tokens[i]`.
    Scoped(usize),
    /// The holder of a tenant's key (`control`): what it may do is asked at every request.
    Key(Presented),
    /// A peer node: its id, and the incarnation its hello said (0: none, a node before it).
    Peer(u32, u64),
}

/// Whether a key of this scope may do what the request needs: as a token of its prefix may.
pub fn key_allows(s: &Scope, need: Need<'_>) -> bool {
    allows_need(s.read, s.write, need, std::iter::once(s.prefix.as_str()))
}

/// Returns when a live feed with nothing to push asks for its key again
/// (`Node::feed_goes_on`): a quarter of a lease, so a feed of an idle stream ends within
/// seconds of its key. Never for a token of the config: its feed has no timer.
pub async fn key_asked_again(ident: Ident) {
    match ident {
        Ident::Key(_) => tokio::time::sleep(Duration::from_millis(crate::keys::CONFIRM_MS)).await,
        _ => std::future::pending().await,
    }
}

/// What a request needs of its connection's token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Need<'a> {
    Read(&'a str),
    Write(&'a str),
    /// To read the stream or to write to it: where the stream is (`Control::Nodes`).
    Reach(&'a str),
    /// To read every stream whose name starts with this: a list of them (`Control::Streams`,
    /// `Control::Stored`).
    List(&'a str),
    /// Not about one stream: no scoped token has it.
    All,
}

/// A node's TLS: its certificate chain and key (PEM files, read again when they change:
/// `transport::acceptor`), and the CAs its peers' certificates are checked against.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    pub cert: PathBuf,
    pub key: PathBuf,
    /// CA certificates (PEM) for dialing peers. A node with peers needs it.
    #[serde(default)]
    pub ca: Option<PathBuf>,
}

/// Why a client's batch must not be acknowledged, with its identity, or `None`: a peer's was
/// checked where a client sent it, and one that does not parse is refused where it is parsed
///.
/// - Under the last epoch (`u64::MAX`, finding 10): no delete could reach its log, since a
///   delete's floor is an epoch above the writer's.
/// - Naming a CRC other than its own as its identity (finding 11): every node would take it
///   for a retry of the batch of that CRC, or a conflict with it. A client's identity is 0
///   (parsed as its own CRC); another is the dedup's rewrite of a stored batch, a node's.
/// - A compressed block that does not decompress to its length (finding 12): parsing does not
///   look, and one stored would be acknowledged and never read.
///
/// Limitation: a client's compressed batch is decompressed once more here; a check in
/// `Batch::parse` if the copy shows in the perf gate.
pub fn client_refuses(ident: Ident, batch: &Bytes) -> Option<(u32, &'static str)> {
    if matches!(ident, Ident::Peer(..)) {
        return None;
    }
    let b = Batch::parse(batch.clone()).ok()?;
    let why = if b.id.log.epoch == u64::MAX {
        "its writer's epoch is the last (u64::MAX), which no delete reaches"
    } else if b.ident != batch_crc(batch) {
        "its identity names another batch"
    } else if b.readable().is_err() {
        "its compressed block does not decompress"
    } else {
        return None;
    };
    Some((b.ident, why))
}

/// What a client's append frame decompresses to on its way in (`client_refuses`): the raw
/// lengths of its compressed batches, from their headers. 0 for a peer's (not decompressed)
/// and for any other frame.
fn decompressed_bytes(f: &Frame, ident: Ident) -> usize {
    let raw = |append: &[u8]| append.get(1..).map_or(0, Batch::raw_len_of);
    match (f.kind, ident) {
        (_, Ident::Peer(..)) => 0,
        (Kind::Append, _) => raw(&f.body),
        (Kind::AppendMany, _) => {
            decode_append_many(f.body.clone()).map_or(0, |a| a.iter().map(|a| raw(a)).sum())
        }
        _ => 0,
    }
}

/// How long a failed accept waits before the next.
pub const ACCEPT_PAUSE: Duration = Duration::from_millis(50);

/// What `accept` gives once it succeeds, with `ACCEPT_PAUSE` after each failure: out of
/// descriptors an accept fails at once each time, and a loop without a pause would take a
/// core while nothing can be accepted; a loop that ended at a failure listened no more
/// (the node's metrics port did).
pub async fn retried<T, F: std::future::Future<Output = std::io::Result<T>>>(
    mut accept: impl FnMut() -> F,
) -> T {
    loop {
        if let Ok(got) = accept().await {
            return got;
        }
        tokio::time::sleep(ACCEPT_PAUSE).await;
    }
}

/// How long a metrics request may take to arrive and be answered, and how many may be served at
/// once: the port takes no token, and a client that sends nothing held a task for good.
const METRICS_WAIT: Duration = Duration::from_secs(5);
const METRICS_CONNS: usize = 64;

/// Whether a reader's position names only writer logs `stream` has (`has`: the writer logs
/// its nodes hold): a commit is durable, replicated and kept in RAM on every node, and one a
/// token that may only read makes holds no more than the stream's writers put there. A node
/// checks a scoped token's and a key's commits by it, and the frames gateway its tenants'
/// (the gateway sends them under the nodes' own token).
pub fn names_its_writers(
    stream: &str,
    cursor: &[(String, u64, u64)],
    has: &HashSet<(String, u64)>,
) -> Result<()> {
    let known = (cursor.iter()).all(|(w, e, _)| has.contains(&(w.clone(), *e)));
    anyhow::ensure!(
        known && !has.is_empty(),
        "a position names only writer logs stream {stream:?} has on its nodes"
    );
    Ok(())
}

/// What a control request needs: its stream to read (a commit moves a reader's position, which
/// is its to read), or everything.
pub fn need(c: &Control) -> Need<'_> {
    match c {
        Control::Read { stream, .. }
        | Control::ReadCursor { stream, .. }
        | Control::CursorAt { stream, .. }
        | Control::Ends { stream }
        | Control::Commit { stream, .. }
        | Control::Position { stream, .. }
        | Control::Floor { stream }
        | Control::Latest { stream } => Need::Read(stream),
        // (an owner log by its sequence is an owner's read, and a peer's: past what readers read)
        Control::FetchLog { log, .. } if log.writer == OWNER => Need::Write(&log.stream),
        Control::FetchLog { log, .. } => Need::Read(&log.stream),
        #[cfg(feature = "agents")]
        Control::ReadEvent { log, .. } => Need::Read(&log.stream),
        Control::Delete { stream }
        | Control::DeleteOwned { stream, .. }
        | Control::Promise { stream, .. }
        | Control::Own { stream, .. } => Need::Write(stream),
        Control::Owned { stream } => Need::Read(stream),
        Control::Nodes { stream } => Need::Reach(stream),
        // a token that reads every stream the prefix can name reads the list
        Control::Streams { prefix, .. } | Control::Stored { prefix } => Need::List(prefix),
        Control::Status
        | Control::Repair
        | Control::Scrub
        | Control::Fetch { .. }
        | Control::Inventory { .. }
        | Control::Placement
        | Control::Place { .. }
        | Control::Tenant { .. }
        | Control::Tenants
        | Control::Scope { .. }
        | Control::ScopeOf { .. }
        | Control::Admit { .. }
        | Control::Lacks { .. } => Need::All,
    }
}

/// The stream a control request is answered from, by one of its nodes: what the request reads
/// or deletes is only there. None: any node answers (a reader's position is on every node, and
/// so is what a request not about one stream asks for).
fn on_its_nodes(c: &Control) -> Option<&str> {
    match c {
        Control::Read { stream, .. }
        | Control::ReadCursor { stream, .. }
        | Control::CursorAt { stream, .. }
        | Control::Latest { stream }
        | Control::Delete { stream }
        | Control::DeleteOwned { stream, .. }
        | Control::Floor { stream } => Some(stream),
        Control::FetchLog { log, .. } => Some(&log.stream),
        #[cfg(feature = "agents")]
        Control::ReadEvent { log, .. } => Some(&log.stream),
        // (what this node holds and fences, whatever its list says: the CursorBound model, Ask)
        Control::Ends { .. }
        | Control::Commit { .. }
        | Control::Position { .. }
        | Control::Nodes { .. }
        // (an owner asks each of the stream's nodes itself: `Node::owned_control`)
        | Control::Promise { .. }
        | Control::Own { .. }
        | Control::Owned { .. }
        | Control::Streams { .. }
        | Control::Stored { .. }
        | Control::Tenant { .. }
        | Control::Tenants
        | Control::Scope { .. }
        | Control::ScopeOf { .. }
        | Control::Admit { .. }
        | Control::Status
        | Control::Repair
        | Control::Scrub
        | Control::Fetch { .. }
        | Control::Inventory { .. }
        | Control::Placement
        | Control::Place { .. }
        | Control::Lacks { .. } => None,
    }
}

const UNAVAILABLE: &str = "503 Service Unavailable";

/// An answer of the metrics port: a status line, the headers, and a body of text.
fn http_answer(code: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {code}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// The metrics port while the node recovers (`Node::start`): a thread of its own, as the
/// recovery keeps the node's.
pub struct Recovering {
    stop: Arc<std::sync::atomic::AtomicBool>,
    thread: std::thread::JoinHandle<std::net::TcpListener>,
}

impl Recovering {
    pub fn listen(addr: SocketAddr, rec: Arc<Recovery>) -> Result<Recovering> {
        let l =
            std::net::TcpListener::bind(addr).with_context(|| format!("bind metrics {addr}"))?;
        l.set_nonblocking(true)?;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stopped.load(std::sync::atomic::Ordering::Acquire) {
                match l.accept() {
                    Ok((s, _)) => {
                        if let Err(e) = Recovering::answer(s, &rec) {
                            tracing::debug!("metrics request: {e}");
                        }
                    }
                    // (nobody asks: look again shortly, and whether the node is open)
                    Err(_) => std::thread::sleep(Duration::from_millis(2)),
                }
            }
            l
        });
        Ok(Recovering { stop, thread })
    }

    /// `/live`: alive. Anything else (`/health`, `/metrics`): not serving yet. Both say how
    /// far the recovery is.
    fn answer(mut s: std::net::TcpStream, rec: &Recovery) -> Result<()> {
        use std::io::{Read, Write};
        s.set_nonblocking(false)?;
        // (a client that sends nothing, or a byte at a time, does not keep the port from the
        // others: the probes are answered one at a time)
        let end = crate::clock::now() + Duration::from_millis(500);
        let mut buf = [0u8; 2048];
        let mut n = 0;
        while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
            anyhow::ensure!(n < buf.len(), "request too large");
            let left = end.saturating_duration_since(crate::clock::now());
            anyhow::ensure!(!left.is_zero(), "request too slow");
            s.set_read_timeout(Some(left))?;
            let k = s.read(&mut buf[n..])?;
            anyhow::ensure!(k > 0, "closed");
            n += k;
        }
        let path = std::str::from_utf8(&buf[..n])?.split(' ').nth(1);
        let code = match path {
            Some("/live") => "200 OK",
            _ => UNAVAILABLE,
        };
        let at = rec.status().unwrap_or_else(|| "starting".into());
        s.write_all(http_answer(code, &format!("recovering: {at}\n")).as_bytes())?;
        Ok(())
    }

    /// Ends the thread: the listener, for the node to answer on.
    pub fn stop(self) -> std::net::TcpListener {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        self.thread.join().expect("the recovering thread")
    }
}

impl LocalNode {
    /// One node on its own (the Community binary) and its listeners: the metrics port
    /// answers from before the recovery, as `icecore-cluster`'s `Node::start` (docs/ARCHITECTURE.md,
    /// "Recovery"). It takes the Community edition's config whatever this build's features: a
    /// workspace build unifies icecore-cluster's `enterprise` into this crate, and a node with
    /// no cluster must still refuse what only a cluster keeps (`edition`).
    pub async fn start(cfg: NodeConfig) -> Result<Arc<LocalNode>> {
        edition(&cfg, false)?;
        let rec = Arc::<Recovery>::default();
        let early = match cfg.listen_metrics {
            Some(addr) => Some(Recovering::listen(addr, rec.clone())?),
            None => None,
        };
        // (and serves as Community: the binary picks the edition, not the build's features)
        let opened = Self::open_with(cfg, rec, false).await;
        let metrics = early.map(Recovering::stop);
        let node = opened?;
        node.listen(metrics).await?;
        Ok(node)
    }

    /// A restore's batches (`Archive::restore`): those of this node's streams go to its log
    /// as a repair's do, each under its identity (one of a deleted stream is refused, a
    /// delete's record deletes: `durable`). Of each: whether this node holds it now, or
    /// `Err` of what it holds under the batch's identity with other bytes.
    pub async fn take(&self, batches: &[Batch]) -> Result<Vec<Result<bool, String>>> {
        let mine = |b: &&Batch| self.holds(&b.id.log.stream);
        // (together: one group commit, not one each)
        // (unfenced, as repair: a restore puts back every epoch of a writer, in any order)
        let stored = (batches.iter().filter(mine)).map(|b| self.store_unexpired(b, false));
        let mut stored = futures::future::join_all(stored).await.into_iter();
        let mut held = vec![];
        for b in batches {
            held.push(
                match mine(&b)
                    .then(|| stored.next().expect("one each"))
                    .transpose()?
                {
                    Some(Ok(Local::Stored | Local::Duplicate)) => Ok(true),
                    Some(Ok(Local::Conflict(e))) => Err(e),
                    Some(Err(_) | Ok(Local::Expired(_) | Local::Closed(_))) | None => Ok(false),
                },
            );
        }
        Ok(held)
    }

    /// One node on its own, of this build's edition.
    pub async fn open(cfg: NodeConfig) -> Result<Arc<LocalNode>> {
        let enterprise = cfg!(feature = "enterprise");
        Self::open_with(cfg, Arc::default(), enterprise).await
    }

    /// The local node of `Node::open_with`: `enterprise`, whether this build takes the
    /// Enterprise edition's config (`edition`).
    /// A directory a restore did not finish is refused, by either edition's node: it holds
    /// part of a backup (icecore-models `restore`, rules `refuse`, `refuse_enterprise`).
    pub async fn open_with(
        cfg: NodeConfig,
        rec: Arc<Recovery>,
        enterprise: bool,
    ) -> Result<Arc<LocalNode>> {
        edition(&cfg, enterprise)?;
        crate::backup::unfinished(&cfg.data_dir)?;
        Self::open_any(cfg, rec, enterprise).await
    }

    /// A Community node of a directory a restore may have marked, for the restore alone
    /// (`backup::restore`: it goes on with what a killed one took).
    pub async fn open_restoring(cfg: NodeConfig) -> Result<Arc<LocalNode>> {
        edition(&cfg, false)?;
        Self::open_any(cfg, Arc::default(), false).await
    }

    async fn open_any(
        cfg: NodeConfig,
        rec: Arc<Recovery>,
        enterprise: bool,
    ) -> Result<Arc<LocalNode>> {
        anyhow::ensure!(cfg.id < 32, "node id must be < 32");
        anyhow::ensure!(cfg.peers.len() <= 31, "too many peers");
        anyhow::ensure!(
            cfg.control || !cfg.audit,
            "audit is kept by the control plane: set control too"
        );
        let ((low, high), beat) = (cfg.control_election_ms, cfg.control_heartbeat_ms);
        anyhow::ensure!(
            beat < low && low < high,
            "control_election_ms [{low}, {high}] must rise from above control_heartbeat_ms ({beat})"
        );
        if cfg.require_encrypted_volume {
            // (where the directory will be, before anything is written there)
            let at = (cfg.data_dir.ancestors().find(|p| p.exists())).context("no data_dir")?;
            anyhow::ensure!(
                encrypted_volume(std::path::Path::new("/sys"), at)?,
                "data_dir {} is not on an encrypted volume (no dm-crypt device below it), and \
                 require_encrypted_volume is set",
                cfg.data_dir.display()
            );
        }
        // a compacted stream's newest values are kept in RAM per configured name
        if let Some((k, _)) = (cfg.streams.iter()).find(|(k, c)| k.ends_with('*') && c.compacted) {
            bail!("stream class {k:?} cannot be compacted: name each compacted stream");
        }
        #[cfg(feature = "agents")]
        extents::kept_by_age(&cfg)?;
        // (a node without `agents`: the design notes §4.3)
        #[cfg(not(feature = "agents"))]
        if let Some((k, _)) = cfg.streams.iter().find(|(_, c)| c.extents) {
            bail!("stream class {k:?}: extents is not in this build");
        }
        // (a byte cap or compaction would drop what the store does not hold yet)
        let store = cfg.object_store.is_some();
        if let Some((k, _)) = (cfg.streams.iter()).find(|(_, c)| {
            c.tier
                && !(c.retention_ms.is_some()
                    && c.retention_bytes.is_none()
                    && !c.compacted
                    && store)
        }) {
            bail!(
                "stream {k:?} tier: that takes retention_ms and the node's object_store, and \
                 no retention_bytes or compacted"
            );
        }
        if let Some((k, _)) =
            (cfg.streams.iter()).find(|(_, c)| c.remote_retention_ms.is_some() && !c.tier)
        {
            bail!("stream {k:?}: remote_retention_ms takes tier");
        }
        anyhow::ensure!(
            cfg.replace_after_ms.is_none() || cfg.control,
            "replace_after_ms needs control: the control plane's leader replaces a node"
        );
        // (a peer is gone after `MISSES` probes in a row, each up to a repair interval and an
        // RPC timeout apart: a shorter grace would not be the grace)
        let least = MISSES as u64 * (cfg.repair_interval_ms + cfg.rpc_timeout_ms);
        if let Some(after) = cfg.replace_after_ms {
            anyhow::ensure!(
                after >= least,
                "replace_after_ms {after}: at least {least} ({MISSES} times repair_interval_ms \
                 and rpc_timeout_ms), or a node is replaced for missing fewer probes"
            );
        }
        // the node's age limit drops a segment whole, held by the store or not; its byte cap
        // never cuts a tier class's stream (`fit`)
        anyhow::ensure!(
            cfg.object_store.is_none()
                || cfg.retention_ms.is_none()
                || !cfg.streams.values().any(|c| c.tier),
            "object_store and the node's retention_ms with a tier class: the age limit would \
             drop what the store does not hold yet"
        );
        let uploader = cfg.object_store.as_ref().map(crate::tier::Uploader::open);
        let uploader = uploader.transpose()?;
        #[cfg(feature = "export")]
        let exporter = (cfg.export.as_ref().map(crate::export::Exporter::open)).transpose()?;
        #[cfg(not(feature = "export"))]
        let exporter: Option<()> = None;
        if let Some((k, _)) = cfg
            .streams
            .iter()
            .find(|(_, c)| c.export && exporter.is_none())
        {
            bail!("stream {k:?} export: that takes the node's export");
        }
        // (the gateway stores the spans encoded, as every event it writes: a class read as
        // stored would export their bytes, every column null)
        #[cfg(all(feature = "export", feature = "agents"))]
        if (cfg.export.as_ref()).is_some_and(|x| x.kind == crate::export::ExportKind::OtelTraces)
            && let Some((k, _)) = cfg.streams.iter().find(|(_, c)| c.export && !c.extents)
        {
            bail!(
                "stream {k:?} export: export.kind otel_traces reads the spans the gateway \
                 stores, encoded: the class needs extents: true"
            );
        }
        if let Some(w) = cfg.retained_share_warning() {
            tracing::warn!("{w}");
        }
        let _ = cfg.spare_fill_warning().inspect(|w| tracing::warn!("{w}"));
        if let Some(r) = cfg.copy_ratio.filter(|r| !r.is_finite() || *r < 0.0) {
            bail!("copy_ratio is {r}: a number of bytes copied for each taken in, 0 or more");
        }
        // (with the control plane, every tenant is a class)
        let classes = cfg.control || cfg.streams.keys().any(|k| k.ends_with('*'));
        if let Some((k, _)) = cfg.streams.iter().find(|(_, c)| c.copies == Some(0)) {
            bail!("stream {k:?} has 0 copies: a stream is on at least one node");
        }
        // a config that would not confine a token fails closed: an empty token is anyone's, a
        // peers' token that is the clients' separates nothing, and with scoped tokens given
        // out the unscoped one must not make a peer
        anyhow::ensure!(!cfg.token.is_empty(), "the token is empty");
        anyhow::ensure!(
            cfg.peer_token
                .as_ref()
                .is_none_or(|p| !p.is_empty() && *p != cfg.token),
            "the peers' token is empty or the clients' token"
        );
        anyhow::ensure!(
            cfg.tokens.is_empty() || cfg.peer_token.is_some(),
            "scoped tokens need a peers' token (peer_token): the unscoped token would make a peer"
        );
        // a scoped token that is also the unscoped or the peer token would not be confined
        let mut all = vec![&cfg.token];
        all.extend(&cfg.peer_token);
        for t in &cfg.tokens {
            anyhow::ensure!(!t.token.is_empty(), "a scoped token is empty");
            anyhow::ensure!(!all.contains(&&t.token), "a scoped token is given twice");
            anyhow::ensure!(
                !t.prefixes.iter().any(|p| p.is_empty()),
                "a scoped token's prefix is empty: that is every stream (the unscoped token's)"
            );
            anyhow::ensure!(
                !t.prefixes.iter().any(|p| crate::keys::reaches_ledger(p)),
                "a scoped token's prefix reaches the usage ledgers ({})",
                crate::keys::LEDGER
            );
            anyhow::ensure!(
                t.append_bytes_per_s != Some(0),
                "a scoped token's append rate is 0: a token that may not write has `write` false"
            );
            all.push(&t.token);
        }
        std::fs::create_dir_all(&cfg.data_dir)?;
        let reporting = cfg.report(&rec);
        // (the log counts the segments it opens itself)
        rec.phase("log segments", "segments", 0);
        let mut storage = cfg.storage();
        storage.progress = rec.steps.clone();
        let wal = open_wal(storage, WAL_PATIENCE).await?;
        rec.phase("streams database", "databases", 1);
        let mut dedup = cfg
            .dedup_window_ms
            .map(|w| Streams::new(w.div_ceil(1000).max(1), 3, cfg.dedup_max_entries));
        let since = cfg
            .dedup_window_ms
            .map(|w| (now_s() * 1000).saturating_sub(w));
        // compacted streams: their snapshots, then whatever the log holds that is newer
        let mut compact: HashMap<String, Compacted> = HashMap::new();
        let compacted = cfg
            .streams
            .iter()
            .filter(|(_, s)| s.compacted)
            .map(|(n, _)| n.as_str());
        for name in compacted.chain([POSITIONS]) {
            let p = snapshot_path(&cfg.data_dir, name);
            let m = match std::fs::read(&p) {
                Ok(b) => decode_snapshot(&b).with_context(|| format!("{}", p.display()))?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Compacted::new(),
                Err(e) => return Err(e.into()),
            };
            compact.insert(name.to_string(), m);
        }
        // the store: back to its checkpoint, then the log past it (dormant streams stay on disk)
        let db = crate::summary::Db::open(
            &cfg.data_dir.join("streams.redb"),
            cfg.summary_cache_bytes as usize,
        )
        .map_err(anyhow::Error::msg)?;
        let rebuilt = db.checkpoint().map_err(anyhow::Error::msg)?.is_none();
        let store = Arc::new(Store::open_with(wal.reader.clone(), db, &rec)?);
        // the streams' retention floors of a node before the streams database: no release
        // kept since writes the file, and a rebuild without it would bring back what they forgot
        let p = cfg.data_dir.join("floors");
        if rebuilt && p.exists() {
            bail!(
                "{}: retention floors of format 1 (PCF1), of a node before the streams database: \
                 this node no longer reads them; remove the file to rebuild from the log, and what \
                 the streams' retention forgot comes back until it runs again",
                p.display()
            );
        }
        let n = store.totals().0;
        // the compacted streams' replay (bounded: those, not the log)
        let held: Vec<Vec<u64>> = compact.keys().map(|name| store.lsns(name)).collect();
        let total = held.iter().map(|l| l.len() as u64).sum();
        rec.phase("compacted replay", "batches", total);
        let mut replayed = 0;
        for ((name, m), lsns) in compact.iter_mut().zip(held) {
            // (a snapshot from before a delete of the stream holds what it deleted, which
            // would hide a new writer's value with an earlier event time)
            let floor = store.floor(name);
            m.retain(|_, ((_, _, epoch, _), ..)| *epoch >= floor);
            for lsn in lsns {
                if let Some(r) = wal.reader.read(lsn)? {
                    let b = Batch::parse(r.payload)?;
                    apply_compacted(m, &b, lsn);
                }
                replayed += 1;
                rec.at(replayed);
            }
        }
        // the dedup window's batches rebuild its index: the segments logged within it
        let mut rebuild_unread = 0;
        if let (Some(d), Some(since)) = (dedup.as_mut(), since) {
            // append times never go back: a segment's newest is no older than any before it
            let at = window_start(&wal.retirable(None, None).0, wal.reader.first_lsn(), since);
            rec.phase(
                "dedup window",
                "records",
                wal.reader.next_lsn().saturating_sub(at),
            );
            // a dormant stream's floor is in its summary: read once a stream, not once a batch
            let mut floors: HashMap<String, u64> = HashMap::new();
            // (`retains` wakes each stream the window names: they leave RAM as a pass's do,
            // `relieve_in_pass`, or a window of every stream would hold them all)
            let (budget, mut floor) = (cfg.hot_streams_bytes as usize, 0);
            // LSNs are dense: each chunk is the next 64k of them
            for from in (at..wal.reader.next_lsn()).step_by(1 << 16) {
                let es = wal.reader.entries(from, 1 << 16)?;
                for e in es.iter().filter(|e| e.meta.time_ms >= since) {
                    rec.at(e.lsn + 1 - at);
                    // (not a record another took the place of: a scrub's restore leaves the
                    // copy that did not read on disk, as a replacement and a copy forward do)
                    let retained = store.retains(e.lsn, &e.meta);
                    if store.over(relief_due(budget, floor)) {
                        // (not the stream just woken: one over the budget on its own was
                        // woken and put out again by each of its records)
                        // Limitation: keeps one stream; streams over the budget whose records
                        // alternate still wake once a record each. Keep the last few if so.
                        let keep = decode_record_key(&e.meta.key).ok().map(|(l, _)| l.stream);
                        store.relieve(budget, crate::store::now_ms(), keep.as_deref());
                        floor = store.hot_bytes();
                    }
                    if !retained {
                        continue;
                    }
                    // a record that does not read (a disk's damage) is skipped, warned of and
                    // counted: the node starts, its reads of the batch still fail until a scrub
                    // restores it, and its dedup ids are missing from the window till it
                    // expires (Scrub model, `rebuild_skips_unread`)
                    // (damage only: an I/O error, a dying disk's, still refuses the start)
                    let r = match wal.reader.read(e.lsn) {
                        Err(icecore_storage::Error::Corrupt(err)) => {
                            let key = String::from_utf8_lossy(&e.meta.key);
                            let seq = e.meta.first_seq;
                            tracing::warn!(lsn = e.lsn, %key, first_seq = seq, "dedup window: a batch that does not read is skipped: {err}");
                            rebuild_unread += 1;
                            None
                        }
                        r => r?,
                    };
                    if let Some(r) = r {
                        let b = Batch::parse(r.payload)?;
                        let ds: Vec<u64> = digests(&b).into_iter().map(|(_, h)| h).collect();
                        // (no ids, no index: as `begin_local`, or every stream would have one)
                        if ds.is_empty() {
                            continue;
                        }
                        // (a deleted log's records are in the log until their segments go)
                        let s = &b.id.log.stream;
                        let floor = *floors.entry(s.clone()).or_insert_with(|| store.floor(s));
                        if b.id.log.epoch < floor {
                            continue;
                        }
                        d.record(&b.id.log.stream, &ds, now_s());
                    }
                }
            }
        }
        rec.done();
        drop(reporting);
        tracing::info!(node = cfg.id, batches = n, "recovered log");
        let cfg_id = cfg.id;
        // a class's streams the replay loaded, trimmed before this start's checkpoint covers
        // them: a later start replays nothing of them, and a pass trims only the class's
        // streams in RAM, so one over its retention would stay so on disk until read or written
        if classes {
            let now = crate::store::now_ms();
            for name in store.streams_in_ram() {
                if let Some((_, s)) = cfg.stream(&name) {
                    trim(&store, &name, s, now);
                }
            }
        }
        // this boot, on disk before any peer follows it
        let incarnation = rand::random::<u64>().max(1);
        store.boot(incarnation, wal.reader.next_lsn());
        let p = store.begin_checkpoint();
        let synced = wal.sync().await.map(|_| ());
        store.end_checkpoint(p, synced)?;
        store.set_failpoint(cfg.storage_failpoints.fail_at); // tests: faults past the open
        let copy_credit = copy_credit_most(&cfg);
        let owned = Arc::new(crate::owned::Copies::open(&cfg.data_dir)?);
        // (every owned stream's mark as its record has it: a feed, of every stream too, knows
        // each from the start, whether its owner speaks again or not)
        let copies = owned.all()?;
        // (and each one's checkpoint, which its retention keeps: F1-4)
        for (s, c) in &copies {
            store.keep(s, c.ckpt);
        }
        // (and what each took as gone, which the store's view holds again: what it lacks there
        // is retention's, and a reader goes past it, as before a crash)
        let gone: Vec<(String, crate::owned::Copy)> =
            (copies.iter()).filter(|c| c.1.gone > 0).cloned().collect();
        let committed = (copies.into_iter())
            .map(|(s, c)| (s, (c.log, c.acked)))
            .collect();
        let node = Arc::new(LocalNode {
            uploader,
            #[cfg(feature = "export")]
            exporter,
            traffic: std::iter::once(None)
                .chain(cfg.tokens.iter().map(|t| Some(t).zip(t.append_bytes_per_s)))
                .map(|rate| Traffic {
                    limit: rate.map(|(t, r)| (r, rate_key(&t.token))),
                    ..Default::default()
                })
                .collect(),
            started: crate::clock::now(),
            trimmed: Default::default(),
            deletes: AtomicU64::new(0),
            admitted: [(); 2].map(|()| Meter::new(cfg.inflight_bytes)),
            cfg,
            store,
            wal,
            early_seals: AtomicUsize::new(EARLY_SEALS),
            crowded: AtomicBool::new(false),
            listeners: Default::default(),
            stopped: Default::default(),
            draining: Default::default(),
            inflight: Semaphore::new(16_384),

            dedup: parking_lot::Mutex::new(dedup),
            dedup_dropped: AtomicU64::new(0),
            gaps: Default::default(),
            compact: parking_lot::Mutex::new(compact),
            pos_log: LogId {
                stream: POSITIONS.into(),
                writer: format!("node-{cfg_id}"),
                epoch: crate::clock::since_epoch().as_nanos() as u64,
            },
            pos_seq: AtomicU64::new(0),
            pos_time: AtomicU64::new(0),
            floor_log: LogId {
                stream: FLOORS.into(),
                writer: format!("node-{cfg_id}"),
                epoch: now_ns(),
            },
            floor_seq: AtomicU64::new(0),
            clean: Default::default(),
            pass: Default::default(),
            copied_bytes: AtomicU64::new(0),
            dedup_rebuild_unread: rebuild_unread,
            rewritten_bytes: AtomicU64::new(0),
            copy_credit: parking_lot::Mutex::new((0, 0, copy_credit)),
            copied_batches: AtomicU64::new(0),
            forced: Default::default(),
            vacate_errors: AtomicU64::new(0),
            vacate_failed: AtomicU64::new(0),
            checkpoints: AtomicU64::new(0),
            feed_idles: AtomicU64::new(0),
            doom_pass: AtomicU64::new(DOOM_PASS_BYTES),
            free_seen: AtomicU64::new(u64::MAX),
            rewrite_waits: AtomicU64::new(0),
            incarnation,
            classes,
            append_seconds: std::array::from_fn(|_| Histogram::new(SECONDS)),
            per_stream: Default::default(),
            requests: Default::default(),
            replicate_frames: AtomicU64::new(0),
            append_frames: AtomicU64::new(0),
            connections: Default::default(),
            retention_seconds: Histogram::new(SECONDS),
            ext: Default::default(),
            enterprise,
            owned,
            held: Default::default(),
            committed: parking_lot::Mutex::new(committed),
        });
        for (s, c) in &gone {
            node.gone_below(s, c, c.gone);
        }
        Ok(node)
    }
}

impl LocalNode {
    /// The node's status, with every log's frontier (a read of every dormant stream's summary).
    pub fn status(&self) -> Status {
        Status {
            logs: self.store.frontiers(None),
            ..self.counters()
        }
    }

    /// `status` without the frontiers.
    pub fn counters(&self) -> Status {
        let (dedup_entries, dedup_window_s) = self
            .dedup
            .lock()
            .as_ref()
            .map_or((0, 0), |d| (d.len() as u64, d.effective_window_s(now_s())));
        use std::sync::atomic::Ordering::Relaxed;
        let (batches, events, bytes) = self.store.totals();
        let w = &self.wal.stats;
        let h = self.store.hot_stats();
        Status {
            node_id: self.cfg.id,
            domain: self.domain(),
            batches,
            events,
            bytes,
            wal_bytes: w.bytes.load(Relaxed),
            fsyncs: w.syncs.load(Relaxed),
            segments: w.segments.load(Relaxed),
            recovery_scanned_bytes: w.recovery_scanned_bytes.load(Relaxed),
            dedup_dropped: self.dedup_dropped.load(Relaxed),
            dedup_entries,
            dedup_window_s,
            logs: vec![],
            streams_hot: h.hot,
            streams_dormant: h.dormant,
        }
    }

    /// The bytes of requests held in memory now: (clients', peers'), each at most
    /// `inflight_bytes` or one request.
    pub fn admitted_bytes(&self) -> (usize, usize) {
        (self.admitted[0].held(), self.admitted[1].held())
    }

    /// The fence `is_fatal` reads: set, the node takes no write or replicate and runs no
    /// retention pass until it restarts. A node without `agents` sets it as its control plane
    /// stops at a class it cannot keep (icecore-cluster's `Plane::stop`).
    pub fn fence(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        self.wal.fatal.clone()
    }

    /// The storage layer hit a fatal error; nothing more is acknowledged until restart.
    pub fn is_fatal(&self) -> bool {
        self.wal.fatal.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Applies the configured retention to the log and forgets trimmed batches.
    /// Commits a reader group's position in a stream, durably on as many nodes as possible
    /// (up to 2); the newest commit wins.
    pub async fn commit_position(
        self: &Arc<Self>,
        group: &str,
        stream: &str,
        cursor: &Cursor,
    ) -> Result<()> {
        let entries: Vec<(&str, u64, u64)> = cursor
            .iter()
            .filter(|(l, _)| l.stream == stream)
            .map(|(l, s)| (l.writer.as_str(), l.epoch, *s))
            .collect();
        let payload = serde_json::to_vec(&entries)?;
        // before the commit takes its number: one refused after it would leave a sequence of
        // this node's log that nobody wrote, which feeds and repair then wait for
        let name = |n: &str| !n.is_empty() && n.len() <= MAX_NAME && !n.contains('\0');
        anyhow::ensure!(
            name(group),
            "a reader group's name is 1 to {MAX_NAME} bytes, none of them NUL"
        );
        anyhow::ensure!(
            name(stream),
            "a stream's name is 1 to {MAX_NAME} bytes, none of them NUL"
        );
        anyhow::ensure!(
            payload.len() <= MAX_POSITION_BYTES,
            "a position of {} bytes (at most {MAX_POSITION_BYTES})",
            payload.len()
        );
        let seq = self.pos_seq.fetch_add(1, Ordering::Relaxed);
        // the commit time orders commits across nodes (the newest wins everywhere); on this node
        // it never goes back (equal times fall to the sequence). Limitation: commits through two
        // nodes closer together than their clock skew may keep the earlier one; an order from
        // the reader if that matters.
        let now = crate::store::now_ms() * 1000;
        let time = self.pos_time.fetch_max(now, Ordering::Relaxed).max(now);
        let b = Batch::encode_keyed(
            &self.pos_log,
            seq,
            &[(time, &position_key(group, stream), &payload)],
        )?;
        let ack = self.append(self.majority(), b).await;
        anyhow::ensure!(
            ack.is_success(),
            "position commit not acknowledged: {ack:?}"
        );
        Ok(())
    }
}

impl LocalNode {
    /// Deletes the stream: every writer log of it with an epoch below the one returned, on
    /// every node, for good (the Delete model in crates/models/src/mesh_a.rs). The delete is a record of the floors'
    /// stream, durable on a majority, and on every node this one reaches, before this returns;
    /// each node applies it when it becomes durable there (`Store`: it forgets what it holds of those logs and takes nothing of
    /// them again), repair included, so a node that was down is brought along and cannot hand
    /// the stream back.
    ///
    /// The epoch is just above every writer log that enough of the stream's nodes hold for one
    /// of them to hold any batch acknowledged on two (as `Client::end` covers the
    /// acknowledged): those writers are deleted, and a writer with an epoch at or above it
    /// writes a new stream of the name (`delete_floor`). 0: no node asked holds anything of
    /// the stream, and nothing is deleted. Not covered: a batch acknowledged on one node
    /// alone (`copies` 1) that is down during the delete, of a writer no other node has seen.
    pub async fn delete_stream(self: &Arc<Self>, stream: &str) -> Result<u64> {
        self.delete_as(stream, None).await
    }

    /// `delete_stream` by the stream's owner of `epoch` (`Control::DeleteOwned`): refused,
    /// deleting nothing, if this node promised a newer owner.
    pub async fn delete_owned(self: &Arc<Self>, stream: &str, epoch: u64) -> Result<u64> {
        self.delete_as(stream, Some(epoch)).await
    }

    /// `delete_stream`, fenced at `owner` if one is named: the fence is read before the
    /// writers are. A promise between the two is above `owner` and is read with the writers,
    /// so the floor deletes that owner too (owned::Copy, rule `delete_refuses`), as any delete
    /// during a takeover does.
    async fn delete_as(self: &Arc<Self>, stream: &str, owner: Option<u64>) -> Result<u64> {
        fenced(owner, &[self.owned_fence(stream)?])?;
        let epochs = self.delete_writers(stream).await?;
        let Some((epoch, at, b)) = self.delete_record(stream, &epochs)? else {
            return Ok(0);
        };
        let ack = self.append(1, b).await;
        anyhow::ensure!(ack.is_success(), "delete not acknowledged: {ack:?}");
        self.deleted(stream, epoch, at);
        Ok(epoch)
    }

    /// The epochs of the stream's writer logs this node knows of: those it holds, and those
    /// the object store holds of a tier stream (`delete_stream`).
    pub async fn delete_writers(&self, stream: &str) -> Result<Vec<u64>> {
        anyhow::ensure!(
            !stream.is_empty() && stream.len() <= MAX_NAME && !stream.starts_with("__"),
            "cannot delete stream {stream:?}"
        );
        let mut epochs: Vec<u64> = (self.store.cursor_at(stream, u64::MAX).keys())
            .map(|l| l.epoch)
            .collect();
        // a tier stream's logs in the object store are its writers too, where no node knows
        // of them any more (every node replaced, or the stream moved since it was put): a
        // store that does not answer, no delete; a floor picked without its writers would
        // leave one at or above it, to be adopted and served later (the Tiered model's
        // `ask_on_delete`)
        if let Some(u) = self.uploader.as_ref().filter(|_| self.tier_class(stream)) {
            let listed = u.epochs(self, stream).await.with_context(|| {
                format!("unknown: stream {stream:?}'s object store did not answer; try again")
            });
            epochs.extend(listed?);
        }
        // and the owner epoch it promised: an owner taking over is deleted too, with no
        // batch written yet (owned::Copy, rule delete_refuses; 0: none promised)
        epochs.extend(Some(self.owned.get(stream)?.fence).filter(|&f| f > 0));
        Ok(epochs)
    }

    /// The owner epoch this node promised for `stream` (0: none).
    pub fn owned_fence(&self, stream: &str) -> Result<u64> {
        Ok(self.owned.get(stream)?.fence)
    }

    /// The delete's record of the floors' stream, for the writers' `epochs`: the floor, its
    /// time, and the batch (`delete_floor`). None: nothing to delete.
    pub fn delete_record(&self, stream: &str, epochs: &[u64]) -> Result<Option<(u64, u64, Bytes)>> {
        let epoch = delete_floor(self.store.floor(stream), epochs)?;
        if epoch == 0 {
            return Ok(None);
        }
        let seq = self.floor_seq.fetch_add(1, Ordering::Relaxed);
        let event = encode_floor(stream, epoch);
        // (the delete's time is its event's: the bound counts from it on every node, one
        // that learns of it late by repair too: the Followed model in crates/models/src/deletes.rs, ByDeleteTime)
        let at = crate::store::now_ms();
        let b = Batch::encode(&self.floor_log, seq, &[(at * 1000, &event)])?;
        Ok(Some((epoch, at, b)))
    }

    /// The delete's record is acknowledged: it applies here at once (the copies may be the
    /// peers' while this node's is still being written).
    pub fn deleted(&self, stream: &str, epoch: u64, at: u64) {
        self.store.set_floor(stream, epoch);
        self.forget_deleted(stream, epoch, at);
        self.deletes.fetch_add(1, Ordering::Relaxed);
    }

    /// The streams with `prefix` that this node holds something of, in order, after `after`:
    /// at most `limit` (at least one), and whether there are more. A stream whose every
    /// batch is past its age limit is not named: one in RAM is trimmed now, as a read of it
    /// would (`expire`), and one idle on disk is passed over by its summary and not loaded
    /// (`Store::streams`), so a list costs the node no index read and no stream in RAM
    /// however many of a tenant's sessions have expired. A summary that does not read is an
    /// error of the list, never a shorter one.
    pub fn streams_here(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<(Vec<String>, bool)> {
        let now = crate::store::now_ms();
        for n in self.store.streams_in_ram() {
            if n.starts_with(prefix) && *n > *after {
                self.expire(&n, now);
            }
        }
        let age = |n: &str| self.class(n)?.1.retention_ms;
        let (names, more) = self.store.streams(prefix, after, limit, age, now)?;
        // and a tier stream wholly off the disk, which a cursor reads from the store
        // (Limitation: every log `REMOTE` names, a list; an index of its streams if it shows)
        let mut names: std::collections::BTreeSet<String> = names.into_iter().collect();
        for log in self
            .store
            .db()
            .remote_logs(b"")
            .map_err(anyhow::Error::msg)?
        {
            let s = &log.stream;
            if s.as_str() > after
                && s.starts_with(prefix)
                && log.epoch >= self.store.floor(s)
                && self.tier_class(s)
            {
                names.insert(log.stream);
            }
        }
        let more = more || names.len() > limit;
        Ok((names.into_iter().take(limit).collect(), more))
    }

    /// The names of the streams with `prefix` that hold something, in order, after `after`:
    /// at most `limit`, and whether there are more (`Control::Streams`). A stream is on some
    /// of the nodes, so every node is asked for what it holds (`local`: this node alone) and
    /// the pages are merged (`merge_pages`). With as many nodes silent as an acknowledged
    /// batch is sure to be on (two, or one where a stream has one place) a stream could be
    /// on those alone: the list is refused, not given short. So a list names every stream
    /// whose batches were acknowledged on two nodes or more; a stream written only with
    /// `copies` 1 (acknowledged on one node) may be missing while that node is silent.
    ///
    /// Not a snapshot: a stream created or deleted while a caller pages may or may not be
    /// named. While nodes go by different lists (`adopt`) a stream is on the nodes of either,
    /// and the count of silent nodes is this node's list's. Limitation: the peers are asked one
    /// after another, as a delete asks them; at once if a list is ever slow.
    pub async fn streams(
        &self,
        prefix: &str,
        after: &str,
        limit: u32,
        local: bool,
    ) -> Result<(Vec<String>, bool)> {
        let limit = limit.clamp(1, LIST_MAX);
        let here = self.streams_here(prefix, after, limit as usize)?;
        match self.ext().filter(|_| !local) {
            Some(x) => x.streams((prefix.into(), after.into(), limit), here).await,
            None => Ok(here),
        }
    }

    /// What the node keeps of a stream outside its log, deleted below `epoch`: a compacted
    /// stream's values from the deleted writer logs, and the stream's dedup ids. Limitation: the
    /// ids of the new stream of its name go too if the delete's record arrives late (repair),
    /// so an event sent twice across that moment is stored twice; ids per epoch if it matters.
    fn forget_deleted(&self, stream: &str, epoch: u64, at: u64) {
        if let Some(m) = self.compact.lock().get_mut(stream) {
            m.retain(|_, ((_, _, e, _), ..)| *e >= epoch);
        }
        if let Some(d) = self.dedup.lock().as_mut() {
            d.forget(stream);
        }
        // its chunks in the store: marked, and the packs rid of them (of any class: the
        // stream's class may have changed)
        if let Some(u) = self.uploads() {
            u.note_deleted(stream, at);
        }
    }

    /// The uploader whose passes put this node's logs: a node alone's. In a cluster the
    /// archive's pass of each stream's first fresh node puts them (`icecore_cluster::archive`),
    /// and the uploader serves cold reads and deletes alone: two would put every batch twice.
    pub fn uploads(&self) -> Option<&crate::tier::Uploader> {
        self.uploader.as_ref().filter(|_| self.alone())
    }

    /// Whether this node runs alone: no cluster around it (`Ext`).
    pub fn alone(&self) -> bool {
        self.ext().is_none()
    }

    /// Whether the stream is of a tier class (`StreamConfig::tier`).
    pub fn tier_class(&self, stream: &str) -> bool {
        self.class(stream).is_some_and(|(_, c)| c.tier)
    }
}

impl LocalNode {
    /// A restore says `log` begins at `seq` (`Store::start_at`).
    pub async fn begin_at(&self, log: &LogId, seq: u64) -> Result<bool> {
        if seq == 0 {
            return Ok(false);
        }
        Ok(self.store.start_at(log, seq))
    }

    /// A cursor read's next batches where they are in the object store and no longer here
    /// (a tier stream's, `read_tier_cold`). None: the node's own batches are next.
    async fn read_cursor_cold(
        &self,
        stream: &str,
        cursor: &Cursor,
        max: usize,
    ) -> Result<Option<(LogId, u64, Vec<Bytes>)>> {
        match self.uploader.as_ref().filter(|_| self.tier_class(stream)) {
            Some(u) => self.read_tier_cold(u, stream, cursor, max).await,
            None => Ok(None),
        }
    }

    /// What the object store holds of tier log `log`, as one pack for an event's read (its
    /// arena from its start): every chunk `REMOTE` names, from where the store's log begins.
    /// None: it holds none, or the log is deleted.
    // Limitation: every chunk of the log for one event; chunks cut where arenas start, and the
    // arena's alone read, if sessions grow past a few chunks (the design notes, 8)
    #[cfg(feature = "agents")]
    async fn tier_pack(&self, log: &LogId) -> Result<Option<extents::Pack>> {
        let u = self.uploader.as_ref().context("no object store")?;
        // (a log deleted is not asked of the store, whose packs of it may be gone already)
        if self.store.floor(&log.stream) > log.epoch {
            return Ok(None);
        }
        let unknown = || {
            format!(
                "unknown: {}/{} did not read from the object store; try again",
                log.stream, log.writer
            )
        };
        u.adopted(self).await.with_context(unknown)?;
        let mut pack: Option<extents::Pack> = None;
        let mut at = 0;
        while let Some(chunk) = u.read_cold(self, log, at).await.with_context(unknown)? {
            let p = pack.get_or_insert_with(|| extents::Pack {
                from: chunk.batches.first().map_or(at, |b| {
                    Batch::parse(b.clone()).map_or(at, |b| b.id.first_seq)
                }),
                batches: vec![],
            });
            for b in chunk.batches {
                let x = Batch::parse(b.clone())?;
                at = x.end_seq();
                p.batches.push((x.id.first_seq..at, b));
            }
        }
        Ok(pack.filter(|_| self.store.floor(&log.stream) <= log.epoch))
    }

    /// `read_cursor_cold` of a tier stream (the Tiered model's Read): the first of its logs in
    /// `REMOTE` not deleted whose cursor stands where the node does not
    /// hold the log (trimmed, or never held), its batches from the cursor on from the chunk the
    /// store holds there (`Uploader::read_cold`), byte for byte as the node took them; or past
    /// the cursor, from where the store's log begins (remote retention took what lay below).
    /// Every log `REMOTE` names, a feed's too, not only those with news: a log only the store
    /// holds (a node replaced empty) has none.
    async fn read_tier_cold(
        &self,
        u: &crate::tier::Uploader,
        stream: &str,
        cursor: &Cursor,
        max: usize,
    ) -> Result<Option<(LogId, u64, Vec<Bytes>)>> {
        // Limitation: a look at `REMOTE`'s logs of the stream, and at each one's frontier, a
        // cursor read of a tier stream; the stream's cold logs kept in RAM if a feed's reads show
        // it in a profile
        // (`REMOTE` names all the store holds once the node looked at it, on its disk ever)
        u.adopted(self).await.with_context(|| {
            format!("unknown: stream {stream:?}'s object store did not answer; try again")
        })?;
        let mut key = (stream.len() as u16).to_le_bytes().to_vec();
        key.extend_from_slice(stream.as_bytes());
        let remote = self
            .store
            .db()
            .remote_logs(&key)
            .map_err(anyhow::Error::msg)?;
        for log in remote {
            let deleted = || self.store.floor(stream) > log.epoch;
            let at = crate::store::position(cursor, &log).unwrap_or(0);
            // (from the cursor on the node holds the log itself; and a log deleted is not asked
            // of the store, whose packs of it its peers may have compacted away already)
            if self.store.frontier(&log).high > 0 && !self.store.trimmed(&log, at) || deleted() {
                continue;
            }
            let read = u.read_cold(self, &log, at).await;
            let read = read
                .inspect_err(|e| tracing::warn!("object store: a cold read of {log:?}: {e:#}"))
                .with_context(|| {
                    format!(
                        "unknown: {}/{} did not read from the object store; try again",
                        log.stream, log.writer
                    )
                })?;
            // (nothing of a deleted log, one deleted while it is fetched too; until the next
            // pass's tomb `REMOTE` still names it)
            let Some(chunk) = read.filter(|_| !deleted()) else {
                continue;
            };
            let (mut next, mut size, mut out) = (at, 0, vec![]);
            for b in chunk.batches {
                let end = Batch::parse(b.clone())?.end_seq();
                if end <= at || size >= max {
                    continue;
                }
                (next, size) = (end, size + b.len());
                out.push(b);
            }
            if !out.is_empty() {
                return Ok(Some((log, next, out)));
            }
        }
        Ok(None)
    }

    /// `batch` is on stable storage at `lsn`: the store indexes it, and the node applies what
    /// it holds of it itself (a compacted stream's values; a delete, to those and to the
    /// stream's dedup ids).
    fn durable(&self, batch: &Batch, lsn: u64) {
        self.compacted_durable(batch, lsn);
        self.store.mark_durable(batch, lsn);
        if batch.id.log.stream == FLOORS {
            for (stream, epoch, at) in floors_in(batch) {
                self.forget_deleted(&stream, epoch, at);
            }
        }
        if let Some(x) = self.ext() {
            x.durable(batch);
        }
        // (the node's own streams are not put: what they hold is the node's, as the archive's)
        if let Some(u) = self.uploads()
            && !batch.id.log.stream.starts_with("__")
        {
            u.dirty.note(&batch.id.log);
        }
        #[cfg(feature = "export")]
        if let Some(x) = &self.exporter
            && !batch.id.log.stream.starts_with("__")
        {
            x.dirty.note(&batch.id.log);
        }
    }

    /// A reader group's committed position in a stream, if it has one.
    pub fn position(&self, group: &str, stream: &str) -> Option<Cursor> {
        let g = self.compact.lock();
        let (_, _, p) = g.get(POSITIONS)?.get(&position_key(group, stream))?;
        let entries: Vec<(String, u64, u64)> = serde_json::from_slice(p).ok()?;
        Some(
            entries
                .into_iter()
                .map(|(writer, epoch, s)| {
                    (
                        LogId {
                            stream: stream.into(),
                            writer,
                            epoch,
                        },
                        s,
                    )
                })
                .collect(),
        )
    }

    /// A compacted stream's newest value of every key, by key.
    pub fn latest(&self, stream: &str) -> Vec<(Vec<u8>, Bytes)> {
        self.compact.lock().get(stream).map_or(vec![], |m| {
            m.iter()
                .map(|(k, (_, _, p))| (k.clone(), p.clone()))
                .collect()
        })
    }

    fn compacted_durable(&self, batch: &Batch, lsn: u64) {
        let log = &batch.id.log;
        // (not one of a deleted log, reserved before its stream's floor arrived)
        if let Some(m) = self.compact.lock().get_mut(&log.stream)
            && log.epoch >= self.store.floor(&log.stream)
        {
            apply_compacted(m, batch, lsn);
        }
    }

    /// Writes every compacted stream's snapshot durably (before retention frees segments), on
    /// a blocking thread: a slow disk holds that, not a worker that answers requests.
    async fn write_snapshots(&self) -> Result<()> {
        let snaps: Vec<(PathBuf, Vec<u8>)> = self
            .compact
            .lock()
            .iter()
            .map(|(s, m)| (snapshot_path(&self.cfg.data_dir, s), encode_snapshot(m)))
            .collect();
        if snaps.is_empty() {
            return Ok(());
        }
        let dir = self.cfg.data_dir.join("compact");
        blocking(move || write_durably(&dir, snaps)).await?
    }

    /// Applies each stream's own retention, then the node's bounds. Before the node drops its
    /// oldest segments, the cleaner copies forward the batches in them that streams still retain
    /// under their own retention (docs/ARCHITECTURE.md, "The segment cleaner").
    pub async fn apply_retention(&self) -> Result<()> {
        self.apply_retention_at(crate::store::now_ms()).await
    }

    /// A step of the retention loop (`until_fault`): a retention pass, its error said in the
    /// log.
    pub async fn retention_step(&self) -> Result<()> {
        let r = self.apply_retention().await;
        if let Err(e) = &r {
            tracing::error!("retention: {e}");
        }
        r
    }

    /// Serves until the node's storage faults: its retention, a step at a time, and the watch
    /// for the fault. A storage fault fences the log (fsyncgate): the caller exits (70), so that
    /// the node restarts and recovers rather than run on.
    pub async fn until_fault(self: &Arc<Self>) {
        // the object store's passes, which nothing waits for
        if let Some(every) = self.uploads().map(|u| u.interval) {
            let node = Arc::downgrade(self);
            tokio::spawn(async move {
                while let Some(node) = node.upgrade() {
                    if let Err(e) = node.upload_pass().await {
                        tracing::warn!("object store: {e:#}; the next pass goes on from there");
                    }
                    drop(node);
                    tokio::time::sleep(every).await;
                }
            });
        }
        // the export's passes, which nothing waits for either
        #[cfg(feature = "export")]
        if let Some(every) = self.exporter.as_ref().map(|x| x.interval) {
            let node = Arc::downgrade(self);
            tokio::spawn(async move {
                while let Some(node) = node.upgrade() {
                    if let Err(e) = node.export_pass_at(crate::store::now_ms()).await {
                        tracing::warn!("export: {e:#}; the next pass reads from the table");
                    }
                    drop(node);
                    tokio::time::sleep(every).await;
                }
            });
        }
        let n = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(n.cfg.retention_interval_ms.max(10)))
                    .await;
                let _ = n.retention_step().await;
            }
        });
        while !self.is_fatal() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tracing::error!("storage fault: exiting so the node restarts and recovers");
    }

    /// One pass of the object store's uploader (`tier::Uploader::pass`); a fenced node puts
    /// nothing until it restarts.
    pub async fn upload_pass(&self) -> Result<()> {
        self.upload_pass_at(crate::store::now_ms()).await
    }

    /// `upload_pass` as of `now_ms` (remote retention's clock): a test's, as
    /// `apply_retention_at`.
    pub async fn upload_pass_at(&self, now_ms: u64) -> Result<()> {
        match self.uploads().filter(|_| !self.is_fatal()) {
            Some(u) => u.pass(self, now_ms).await,
            None => Ok(()),
        }
    }

    /// One pass of the export (`export::Exporter::pass`) as of `now_ms`; a fenced node exports
    /// nothing until it restarts.
    #[cfg(feature = "export")]
    pub async fn export_pass_at(&self, now_ms: u64) -> Result<()> {
        match self.exporter.as_ref().filter(|_| !self.is_fatal()) {
            Some(x) => x.pass(self, now_ms).await,
            None => Ok(()),
        }
    }

    /// `apply_retention` as of `now_ms`: a retention pass at a time of the caller's choosing
    /// (a test that must not wait for an age limit to pass).
    pub async fn apply_retention_at(&self, now_ms: u64) -> Result<()> {
        let t = crate::clock::now();
        let r = self.retention_pass(now_ms).await;
        self.retention_seconds.observe_since(t);
        r
    }

    async fn retention_pass(&self, now: u64) -> Result<()> {
        let _pass = self.pass.lock().await;
        // (a fenced node changes nothing on disk until it restarts: `is_fatal`)
        if self.is_fatal() {
            return Ok(());
        }
        // sealed segments' batches leave RAM (their index is on disk)
        self.absorb().await?;
        self.expire_positions(now);
        self.write_snapshots().await?;
        for (name, s) in &self.cfg.streams {
            trim(&self.store, name, s, now);
        }
        // a class's streams: those in RAM (a stream grows only by appends, which put it there);
        // an idle one is trimmed when a read loads it (`expire`) and when the cleaner meets it.
        // (The streams the config names were trimmed above; with no class there is no other.)
        if self.classes {
            for name in self.store.streams_in_ram() {
                if !self.cfg.streams.contains_key(&name) {
                    self.expire(&name, now);
                }
            }
        }
        let checkpointed = self.retain_segments(now).await?;
        if let Some(x) = self.ext() {
            x.retained();
        }
        // what changed goes to disk; then unused streams leave RAM. A pass that dropped
        // segments checkpointed before the drop: what the drop and the moments since changed
        // is the next pass's to write, as what appends change after a checkpoint is (a crash
        // meanwhile restarts from that one, as one between the drop and a second did); its
        // streams that changed stay in RAM till then
        if !checkpointed {
            self.checkpoint().await?;
        }
        let d = crate::store::Dormancy {
            idle_ms: self.cfg.dormant_after_ms,
            budget: self.cfg.hot_streams_bytes as usize,
        };
        self.store.evict(d, now);
        if let Some(d) = self.dedup.lock().as_mut() {
            d.sweep(now / 1000);
        }
        Ok(())
    }

    /// Between retention passes (`RELIEF_MS`): if the streams in RAM cost more than
    /// `hot_streams_bytes`, the part of a pass that puts them on disk. Sealed segments' batches
    /// leave RAM, what changed is written, and the least recently used streams leave until the
    /// budget holds or none can (docs/MEMORY.md: those of the active segment cannot).
    /// Returns how many streams left; None: they were under the budget, the node is fenced, or a
    /// pass is under way (it ends with an eviction of its own).
    pub async fn relieve(&self) -> Result<Option<usize>> {
        let budget = self.cfg.hot_streams_bytes as usize;
        // (a fenced node writes no checkpoint: its streams stay till it restarts)
        if self.is_fatal() || !self.store.over(budget) {
            self.crowded.store(false, Ordering::Relaxed);
            return Ok(None);
        }
        let Ok(_pass) = self.pass.try_lock() else {
            return Ok(None);
        };
        self.absorb().await?;
        self.checkpoint().await?;
        let mut left = self.store.relieve(budget, crate::store::now_ms(), None);
        // what is left cannot leave while its batches are in the active segment: seal it
        // early (docs/MEMORY.md, finding 5), unless it holds too little to be worth a
        // segment, or the log holds as many segments as its manifest should
        let mut crowded = false;
        if self.store.over(budget) {
            let segment = self.cfg.segment_size / EARLY_SEAL_PART;
            let full = self.wal.stats.segments.load(Ordering::Relaxed)
                >= self.early_seals.load(Ordering::Relaxed) as u64;
            crowded = full;
            if !full && self.wal.active_bytes() >= segment.min(EARLY_SEAL_BYTES) {
                self.wal.seal().await?;
                self.absorb().await?;
                self.checkpoint().await?;
                left += self.store.relieve(budget, crate::store::now_ms(), None);
            }
        }
        self.crowded.store(crowded, Ordering::Relaxed);
        Ok(Some(left))
    }

    /// Within a pass, which wakes every stream it trims or copies for: once they cost an eighth
    /// more than the budget, what a pass between passes does (`relieve`): sealed segments'
    /// batches leave RAM (the copies' too), what changed is written, and streams leave. `floor`:
    /// what was left the last time (streams of the active segment cannot leave); it looks
    /// again once there is an eighth of the budget more than that.
    async fn relieve_in_pass(&self, floor: &mut usize) -> Result<()> {
        let budget = self.cfg.hot_streams_bytes as usize;
        if self.store.over(relief_due(budget, *floor)) {
            self.absorb().await?;
            self.checkpoint().await?;
            self.store.relieve(budget, crate::store::now_ms(), None);
            *floor = self.store.hot_bytes();
        }
        Ok(())
    }

    /// Applies the stream's retention (its own or its class's) now, as a read of it is about to
    /// be served: a stream idle on disk is not trimmed by the passes, and nothing older than
    /// its age limit may be served.
    pub fn expire(&self, stream: &str, now: u64) {
        if let Some((key, c)) = self.class(stream) {
            let n = trim(&self.store, stream, &c, now);
            if n > 0 {
                *self.trimmed.lock().entry(key).or_default() += n as u64;
            }
        }
    }
}

impl LocalNode {
    /// What the stream is kept by: its own entry or its class in the config, else its
    /// tenant's class in the control plane (`control::Class`, under the key `<tenant>/*`).
    pub fn class(&self, stream: &str) -> Option<(String, StreamConfig)> {
        let (key, c) = self.classed(stream)?;
        Some((key.label(stream)?, c))
    }

    /// `classed` of this node's config and its tenants' classes.
    fn classed(&self, stream: &str) -> Option<(ClassKey<'_>, StreamConfig)> {
        classed(&self.cfg, stream, || self.ext()?.class(stream))
    }

    /// Drops the readers' positions that are older than their stream's age limit: everything
    /// at or before such a position has expired, so a reader that comes back with it reads
    /// what one without a position reads. One per group and stream would otherwise stay for
    /// good. (A restart may replay an expired one from the log; the next pass drops it again.
    /// A position of unknown age, time 0, stays.)
    pub fn expire_positions(&self, now_ms: u64) {
        if let Some(m) = self.compact.lock().get_mut(POSITIONS) {
            m.retain(|key, ((time_us, ..), ..)| {
                let stream = std::str::from_utf8(key)
                    .ok()
                    .and_then(|k| k.split_once('\0'));
                let age = stream.and_then(|(_, s)| self.class(s)?.1.retention_ms);
                *time_us == 0 || age.is_none_or(|a| now_ms.saturating_sub(*time_us / 1000) <= a)
            });
        }
    }

    /// The client token's counters (none for a peer: its requests are the cluster's own).
    pub fn traffic(&self, ident: Ident) -> Option<&Traffic> {
        match ident {
            Ident::Client => self.traffic.first(),
            Ident::Scoped(i) => self.traffic.get(i + 1),
            Ident::Peer(..) | Ident::Key(_) => None,
        }
    }

    /// The streams with batches in the sealed segment that have a retention from a class, each
    /// trimmed to it: the cleaner asks the segment, not every stream of every class.
    /// Limitation: decodes every record's key; a segment's key table would name each log once
    async fn class_streams(
        &self,
        seg: &icecore_storage::Sealed,
        now: u64,
        relief: &mut usize,
    ) -> Result<Vec<String>> {
        if !self.classes {
            return Ok(vec![]);
        }
        // (what the index gave before an error: what is not read goes with the segment, as
        // before copying)
        let (names, err) = self.streams_read(seg);
        if let Some(e) = err {
            tracing::error!("{e}");
        }
        let names: Vec<String> = names.into_iter().filter(|s| self.retains(s)).collect();
        for some in names.chunks(256) {
            for name in some {
                self.expire(name, now);
            }
            self.relieve_in_pass(relief).await?;
        }
        Ok(names)
    }

    /// `Store::absorb` on a blocking thread: it waits for the last sealed segment's index and
    /// lets appends take the store's lock between its slices, and on the runtime's own thread
    /// it held those appends instead (`a_retention_pass_absorbing_a_segment_holds_no_worker`).
    async fn absorb(&self) -> Result<()> {
        let store = self.store.clone();
        blocking(move || store.absorb()).await
    }

    /// `Store::vacate` on a blocking thread: its index reads (at 50,000 streams 0.3 to 0.9 s a
    /// pass) hold that, not the runtime's thread, which serves requests
    /// (`the_cap_s_vacate_and_trim_hold_no_worker`).
    /// The streams out of RAM it wakes go a few hundred at a time, RAM relieved between
    /// (`relieve_in_pass`): the cleaner's copies make every stream of a class one.
    async fn vacate(&self, bases: Vec<u64>) -> Result<icecore_storage::Result<()>> {
        let (store, b) = (self.store.clone(), bases.clone());
        let asleep = blocking(move || store.vacate_ram(&b)).await?;
        let mut relief = 0;
        for some in asleep.chunks(256) {
            let (store, b, some) = (self.store.clone(), bases.clone(), some.to_vec());
            if let Err(e) = blocking(move || store.vacate_asleep(&b, &some)).await? {
                return Ok(Err(e));
            }
            self.relieve_in_pass(&mut relief).await?;
        }
        Ok(Ok(()))
    }

    /// `Store::trim` on a blocking thread, as `vacate`: its sweep of the streams holds the
    /// store's lock, and whoever waits for that (an append) waits, not the whole runtime.
    async fn trim(&self, floor: u64) -> Result<()> {
        let store = self.store.clone();
        blocking(move || store.trim(floor)).await
    }

    /// Writes the store's checkpoint once the log has synced what it covers, on blocking
    /// threads: its commit's fsyncs under a loaded disk hold that, not a worker that answers
    /// requests (`a_checkpoint_stalled_on_its_disk_holds_no_worker`).
    pub async fn checkpoint(&self) -> Result<()> {
        self.checkpoints.fetch_add(1, Ordering::Relaxed);
        // (its summaries are taken under the store's lock: on a blocking thread too, so the
        // runtime goes on while it holds it, `a_checkpoint_waiting_for_the_store_s_lock_holds_no_worker`)
        let store = self.store.clone();
        let p = blocking(move || store.begin_checkpoint()).await?;
        let synced = match self.store.unchanged(&p) {
            true => Ok(()),
            false => self.wal.sync().await.map(|_| ()),
        };
        let (store, hold) = (
            self.store.clone(),
            self.cfg.storage_failpoints.hold_checkpoint.clone(),
        );
        blocking(move || {
            let _held = hold.as_ref().map(|h| h.lock());
            store.end_checkpoint(p, synced)
        })
        .await?
    }

    /// The node's bounds: drops the oldest segments, after the cleaner copies forward what
    /// streams with a retention of their own still retain in them. And the deletion bound:
    /// the segments up to the last that holds bytes of a stream deleted half
    /// `delete_within_ms` ago go too, everything they still retain copied forward first
    /// (the Followed model in crates/models/src/deletes.rs, Rewrite). Returns whether it checkpointed (before a drop).
    async fn retain_segments(&self, now: u64) -> Result<bool> {
        self.rewrite_waits.store(0, Ordering::Relaxed);
        // (all that is doomed, once the oldest of it is due: one rewrite for every delete
        // made since the last, at most one every half bound)
        let due = (self.store.oldest_doomed())
            .is_some_and(|t| t <= now.saturating_sub(self.cfg.delete_within_ms / 2));
        let doomed = match due {
            true => self.follow_deletes().await?,
            false => None,
        };
        if self.cfg.retention_bytes.is_none() && self.cfg.retention_ms.is_none() && doomed.is_none()
        {
            return Ok(false);
        }
        let (segs, want, total) = self
            .wal
            .retirable(self.cfg.retention_bytes, self.cfg.retention_ms);
        // the segments the bounds drop; past them, those a delete dooms
        let mut doomed = doomed.map_or(0, |hi| segs.iter().take_while(|s| s.base <= hi).count());
        // absorbed ones only: a segment with a batch not marked durable yet waits for a pass
        let absorbed = self.store.absorbed_end();
        let n = segs.iter().take_while(|s| s.end <= absorbed).count();
        // the later ones' bytes take no room from the copies, or a segment waiting a pass would
        // force a cut of what streams retain; the log can be over the cap by them for that pass
        let waiting: u64 = segs[n..].iter().map(|s| s.bytes).sum();
        let segs = &segs[..n];
        // the node's age limit is a ceiling: nothing older than it is copied
        let min_time = self.cfg.retention_ms.map_or(0, |a| now.saturating_sub(a));
        let cap = self.cfg.retention_bytes.unwrap_or(u64::MAX);
        let limit = self.copy_limit();
        // the segments the bounds drop, and as many more as the copies of what streams retain in
        // them need room for
        let (mut n, mut left, mut keep) = (0, total - waiting, HashMap::<String, Vec<Kept>>::new());
        let mut relief = 0;
        let mut cost = 0;
        let own: Vec<&str> = (self.cfg.streams.keys())
            .filter(|s| self.retains(s))
            .map(|s| s.as_str())
            .collect();
        // (the node copies no more than its rule leaves: what is past it is cut, not copied,
        // and takes no room)
        let room = self.copy_room();
        // (what a delete dooms is copied whole, past the cap's rule: none of it is the cap's
        // to drop)
        let (mut whole, mut whole_cost) = (HashMap::<String, Vec<Kept>>::new(), 0);
        while let Some(s) = segs.get(n)
            && (n < want.max(doomed) || !fits(cost.min(room), limit, cap.saturating_sub(left)))
        {
            // (a pass's worth, then the next pass goes on)
            if (want..doomed).contains(&n) && n > want && whole_cost >= self.doom_pass_bytes() {
                doomed = n;
                continue;
            }
            // each once: a stream named in the config may also be under a class
            let of_classes = self.class_streams(s, now, &mut relief).await?;
            if (want..doomed).contains(&n) {
                // (a read that fails: nothing from here is dropped this pass; Abort)
                match self.whole(s, min_time, &mut relief).await? {
                    Ok(v) => {
                        whole_cost += v.values().flatten().map(|k| k.cost).sum::<u64>();
                        for (stream, v) in v {
                            whole.entry(stream).or_default().extend(v);
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            "deletes: the rewrite stops at the segment at {}: {e}; it goes on \
                             at the next pass",
                            s.base
                        );
                        doomed = n;
                        continue;
                    }
                }
            } else {
                let own: std::collections::BTreeSet<&str> = (own.iter().copied())
                    .chain(of_classes.iter().map(|s| s.as_str()))
                    .collect();
                let own: Vec<&str> = own.into_iter().collect();
                // a few hundred streams at a time: `retained` reads their index runs on a
                // blocking thread so Tokio workers keep serving appends
                for some in own.chunks(256) {
                    let (store, base, some) = (
                        self.store.clone(),
                        s.base,
                        some.iter().map(|&s| s.to_string()).collect::<Vec<_>>(),
                    );
                    let got = blocking(move || {
                        let refs: Vec<&str> = some.iter().map(String::as_str).collect();
                        store.retained(&[base], &refs, min_time)
                    })
                    .await?;
                    for (stream, v) in got {
                        cost += v.iter().map(|k| k.cost).sum::<u64>();
                        keep.entry(stream).or_default().extend(v);
                    }
                    self.relieve_in_pass(&mut relief).await?;
                }
            }
            left -= s.bytes;
            n += 1;
        }
        // (the copies need room until the segments are dropped: with less than twice what
        // they take free on the volume, the rewrite waits, said in the log and in
        // `icecore_deleted_oldest_seconds`, rather than fill the disk)
        if whole_cost > 0 && self.free_bytes().is_some_and(|free| free < 2 * whole_cost) {
            self.rewrite_waits.store(whole_cost, Ordering::Relaxed);
            tracing::warn!(
                "deletes: the rewrite would copy {whole_cost} bytes, and the volume has less \
                 than twice that free; it waits for a pass with room"
            );
            n = n.min(want);
            whole.clear();
            let from = segs.get(n).map_or(u64::MAX, |s| s.base);
            keep.values_mut()
                .for_each(|v| v.retain(|k| kept_below(k, from)));
        }
        let Some(end) = segs[..n].last().map(|s| s.end) else {
            return Ok(false);
        };
        let bases: Vec<u64> = segs[..n].iter().map(|s| s.base).collect();
        let budget = cap.saturating_sub(left).min(room);
        self.fit(&mut keep, budget, &bases, min_time);
        // (what a delete dooms first: a record of it that does not read back stops the pass
        // before anything is dropped)
        if !self.copy_forward(whole, true).await? {
            return Ok(false);
        }
        self.copy_forward(keep, false).await?;
        // a summary that does not read: nothing is dropped this pass, and the next does it all
        // again; a summary that never reads again (damage) holds the cap only so long, as the
        // disk would fill: then the cap drops all the same, as before `vacate` read summaries
        if let Err(e) = self.vacate(bases.clone()).await? {
            self.vacate_errors.fetch_add(1, Ordering::Relaxed);
            let n = self.vacate_failed.fetch_add(1, Ordering::Relaxed) + 1;
            if n < VACATE_TRIES {
                tracing::warn!("retention: vacating the segments to drop: {e}; they wait a pass");
                return Ok(false);
            }
            tracing::error!(
                "retention: vacating the segments to drop failed {n} passes in a row: {e}; the \
                 cap drops them all the same"
            );
        }
        self.vacate_failed.store(0, Ordering::Relaxed);
        // before the drop: what streams forgot stays forgotten across a restart (copies of it
        // outlive the segments about to be dropped), and the checkpoint then covers the log past
        // them, so a restart never needs what they held
        self.checkpoint().await?;
        // (nor drops a segment, fenced while the pass ran)
        if self.is_fatal() {
            return Ok(false);
        }
        // (what a delete dooms leaves the disk: no file of it is kept as a spare, whichever
        // rule drops it; RemoveDoomed)
        let removing = self
            .store
            .doomed_to(u64::MAX)
            .is_some_and(|hi| bases[0] <= hi);
        let floor = match removing {
            true => self.wal.drop_removing(end).await?,
            false => self.wal.drop_until(end).await?,
        };
        self.trim(floor).await?;
        Ok(true)
    }

    /// What the rewrite for a delete copies a pass, at most.
    fn doom_pass_bytes(&self) -> u64 {
        self.doom_pass.load(Ordering::Relaxed)
    }

    /// The free bytes of the data directory's volume (None: not known).
    fn free_bytes(&self) -> Option<u64> {
        match self.free_seen.load(Ordering::Relaxed) {
            u64::MAX => volume(&self.cfg.data_dir).map(|(free, _)| free),
            seen => Some(seen),
        }
    }

    /// The deletion bound's part of a pass, once what is doomed is due: the spares and the
    /// active segment's tail scrubbed (they may hold what dropped segments held), and the
    /// active segment sealed if it holds doomed bytes, in one job of the WAL (`Wal::scrub`:
    /// the pool keeps its spares, so no roll waits). Returns how far the log is to be
    /// rewritten this pass: nothing while the active segment still holds doomed bytes (no
    /// spare was ready: the next pass seals it; Seal).
    async fn follow_deletes(&self) -> Result<Option<u64>> {
        let (seen, hi) = (self.store.residue(), self.store.doomed_to(u64::MAX));
        let in_active = |hi: u64| self.wal.reader.sealed().last().is_none_or(|s| s.1 <= hi);
        let seal = hi.is_some_and(in_active);
        // (a scrub that fails keeps the residue, said by the gauge, and the next pass tries
        // again; the node's own bounds go on meanwhile, or its disk would fill)
        if let Err(e) = self.wal.scrub(seal).await {
            tracing::warn!(
                "deletes: scrubbing the spares and the active segment's tail: {e}; the next \
                 pass tries again"
            );
            return Ok(None);
        }
        self.absorb().await?;
        self.store.scrubbed(seen);
        Ok(hi.filter(|&hi| !in_active(hi)))
    }

    /// What every stream retains in the segment, for a rewrite a delete dooms: all of it is
    /// within retention, so a stream its index names that does not read, or a run that does
    /// not, is an error (the Followed model, Abort), never a batch left to go with the segment.
    async fn whole(
        &self,
        seg: &icecore_storage::Sealed,
        min_time: u64,
        relief: &mut usize,
    ) -> Result<std::result::Result<HashMap<String, Vec<Kept>>, String>> {
        let names = match self.streams_in(seg) {
            Ok(names) => names.into_iter().collect::<Vec<_>>(),
            Err(e) => return Ok(Err(e)),
        };
        let mut out = HashMap::<String, Vec<Kept>>::new();
        for some in names.chunks(256) {
            let some: Vec<&str> = some.iter().map(|s| s.as_str()).collect();
            match self.store.retained_whole(&[seg.base], &some, min_time) {
                Ok(v) => out.extend(v),
                Err(e) => return Ok(Err(format!("{e}"))),
            }
            self.relieve_in_pass(relief).await?;
        }
        Ok(Ok(out))
    }

    /// The streams the segment's index names, and the error of an index that does not read
    /// (what is past it is not read). The
    /// cap's caller takes what was read (what is not copied goes with the segment, as before
    /// copying), a rewrite for a delete stops (`streams_in`). LSNs are dense: each chunk is the
    /// next 64k (the last may run into the next segment, whose streams are then trimmed a pass
    /// early).
    fn streams_read(
        &self,
        seg: &icecore_storage::Sealed,
    ) -> (std::collections::BTreeSet<String>, Option<String>) {
        let (mut names, mut err) = (std::collections::BTreeSet::new(), None);
        for from in (seg.base..seg.end).step_by(1 << 16) {
            let es = match self.wal.reader.entries(from, 1 << 16) {
                Ok(es) => es,
                Err(e) => {
                    err = Some(format!("reading the index of segment at {}: {e}", seg.base));
                    break;
                }
            };
            // (a key that does not decode is no record of a batch: the store indexes only
            // batches' records, and a segment it has not absorbed is not rewritten)
            let streams = es
                .iter()
                .filter_map(|e| decode_record_key(&e.meta.key).ok());
            names.extend(streams.map(|(l, _)| l.stream));
        }
        (names, err)
    }

    /// The streams the segment's index names, all of them (`streams_read`) or an error.
    fn streams_in(
        &self,
        seg: &icecore_storage::Sealed,
    ) -> std::result::Result<std::collections::BTreeSet<String>, String> {
        match self.streams_read(seg) {
            (names, None) => Ok(names),
            (_, Some(e)) => Err(e),
        }
    }

    /// The stream has a retention of its own, kept through the node cap (a compacted stream
    /// keeps its newest values in its snapshot instead).
    fn retains(&self, stream: &str) -> bool {
        self.class(stream).is_some_and(|(_, c)| {
            !c.compacted && (c.retention_bytes.is_some() || c.retention_ms.is_some())
        })
    }

    /// How many bytes the node may copy forward now (the CopyBound model in crates/models/src/store.rs, the rule
    /// `"taken"`): a credit that each byte taken in adds `copy_ratio` to, each byte copied
    /// takes one from, and that is never more than the node's cap (`copy_ratio` unset: 1).
    /// Copies come round and are copied again, so with no bound a stream that may retain
    /// most of the cap has the node rewrite its log many times over; with it the node
    /// copies, over any stretch, no more than `copy_ratio` times what it took in and a cap's
    /// worth, and `fit` cuts what streams retain past that. A node starts with the whole
    /// credit (`Seeded`): what it had before is not kept, and one that started with less
    /// would cut a stream that fits when the cap reaches a run of it just after a restart. A
    /// delete's rewrite spends none of it (`Rewrite`): its copies are bounded by the
    /// deletes, and a large one would otherwise have the next passes cut streams that fit.
    /// A ratio past any stretch's copies (1e18 or more) is no bound, not a cap's worth.
    fn copy_room(&self) -> u64 {
        let ratio = self.cfg.copy_ratio();
        if unbounded(ratio) {
            return u64::MAX;
        }
        let copied = self.copied_bytes.load(Ordering::Relaxed);
        let taken = (self.wal.stats.bytes.load(Ordering::Relaxed)).saturating_sub(copied);
        let copied = copied.saturating_sub(self.rewritten_bytes.load(Ordering::Relaxed));
        let mut at = self.copy_credit.lock();
        let (taken0, copied0, credit) = *at;
        let spent = copied.saturating_sub(copied0) as f64;
        let earned = ratio * taken.saturating_sub(taken0) as f64;
        let credit = ((credit - spent).max(0.0) + earned).min(copy_credit_most(&self.cfg));
        *at = (taken, copied, credit);
        credit as u64
    }

    fn copy_limit(&self) -> u64 {
        copy_limit_for(&self.cfg)
    }

    /// The node cap wins over what streams retain: while copying `keep` would take the log past
    /// `budget` bytes, cuts the oldest batches of the stream furthest over its share of the cap.
    /// Every stream with a retention of its own has an equal share, so that is the one
    /// retaining the most bytes; cut it down to the next one, then both, and so on. Counts them.
    /// Limitation: each round asks every stream still kept for its bytes and cuts one down to the
    /// next, so it is quadratic in the streams being cut. Fine for the handful a config names;
    /// with a class's streams by the thousand, size the cap above what they retain (a
    /// per-class byte quota would keep them from reaching it: the design notes).
    /// An extents stream is cut only where an arena starts (`trim_arenas`), so it may stay
    /// over: then the others are cut, and what is left is copied all the same.
    fn fit(&self, keep: &mut HashMap<String, Vec<Kept>>, budget: u64, bases: &[u64], min: u64) {
        // (an extents class's: `cut_arenas`)
        #[cfg(not(feature = "agents"))]
        let _ = (bases, min);
        let limit = self.copy_limit();
        let mut cost: u64 = keep.values().flatten().map(|k| k.cost).sum();
        // (extents streams that cannot be cut short of an arena's start this pass)
        let mut whole = std::collections::HashSet::new();
        while !fits(cost, limit, budget) {
            // (never a tier class's: what it keeps is not in the store yet, and the cap
            // does not drop it; the log is over its cap until the store takes it)
            let mut most: Vec<(u64, String)> = keep
                .iter()
                .filter(|(s, v)| !v.is_empty() && !self.tier_class(s) && !whole.contains(*s))
                .map(|(s, _)| (self.store.stream_bytes(s), s.clone()))
                .collect();
            most.sort_unstable_by(|a, b| b.cmp(a));
            let next = most.get(1).map_or(0, |x| x.0);
            // cost counts only what `keep` holds, so while it does not fit something is kept
            if most.is_empty() {
                tracing::error!(
                    "retention: over the cap by what pack classes have yet to pack, by \
                     extents arenas that are not cut short of their start, or by owned \
                     streams' checkpoints and what follows them"
                );
                break;
            }
            let (_, stream) = most.swap_remove(0);
            #[cfg(feature = "agents")]
            let arenas = (self.class(&stream).is_some_and(|(_, c)| c.extents)).then(|| {
                self.cut_arenas(keep, &stream, &mut cost, limit, budget, next, bases, min)
            });
            #[cfg(not(feature = "agents"))]
            let arenas = None;
            let cut = if let Some(cut) = arenas {
                if cut == 0 {
                    whole.insert(stream);
                    continue;
                }
                cut
            } else {
                let mut kept: HashMap<u64, Kept> =
                    keep[&stream].iter().map(|k| (k.lsn, *k)).collect();
                let cut = self.store.cut(&stream, |bytes, lsn| {
                    if fits(cost, limit, budget) || bytes < next {
                        return false;
                    }
                    if let Some(k) = kept.remove(&lsn) {
                        cost -= k.cost;
                    }
                    true
                });
                keep.insert(stream.clone(), kept.into_values().collect());
                // an owned stream's checkpoint, and what follows it, stay (`Store::cut`, model
                // rule `keep_checkpoint`): the cut goes on to the other streams
                if cut == 0 && self.store.kept(&stream).is_some() {
                    tracing::warn!(
                        "retention: owned stream {stream} is cut no further than its \
                         checkpoint: the cap is met from other streams, or not at all"
                    );
                    whole.insert(stream);
                    continue;
                }
                if cut == 0 {
                    tracing::error!("retention: stream {stream} could not be cut");
                    break;
                }
                cut
            };
            // by the class's key: a class is one series, however many streams it has
            let key = self.class(&stream).map_or(stream, |(k, _)| k);
            let mut forced = self.forced.lock();
            let n = forced.entry(key.clone()).or_default();
            // (once a key: what a class or a stream kept by age retains is not known at the
            // start, so `retained_share_warning` cannot say it)
            if *n == 0 {
                tracing::warn!(
                    "retention: the node cut stream {key} short of its retention: it retains \
                     more than the cap (retention_bytes) and the copies it allows (copy_ratio) \
                     hold; icecore_retention_forced_total counts the cuts \
                     (the design notes)"
                );
            }
            *n += cut as u64;
        }
    }

    /// Logs the kept batches again, oldest first, in groups of at most `copy_limit` bytes, each
    /// its own write to the log (appends go on between them) and each taking its batches'
    /// place in the store once written.
    /// With `whole` (a rewrite a delete dooms) a record that does not read stops the copy
    /// (false): nothing of the pass is dropped (the Followed model, Abort).
    pub async fn copy_forward(
        &self,
        keep: HashMap<String, Vec<Kept>>,
        whole: bool,
    ) -> Result<bool> {
        let mut all: Vec<Kept> = keep.into_values().flatten().collect();
        all.sort_unstable_by_key(|k| (k.time, k.lsn));
        let mut relief = 0;
        for lsns in groups(&all, self.copy_limit()) {
            let _g = self.clean.lock().await;
            // a record that does not read back goes with its segment, as before copying: failing
            // the pass would fail every later one at it, and the cap would drop nothing again
            let (reader, store) = (self.wal.reader.clone(), self.store.clone());
            let (recs, unread) = blocking(move || {
                let mut unread = false;
                let recs: Vec<_> = lsns
                    .iter()
                    .filter_map(|&l| match reader.read(l) {
                        Ok(Some(r)) => Some(r),
                        r => {
                            let e = r.err();
                            tracing::error!("retention: lsn {l} to copy does not read: {e:?}");
                            unread = true;
                            None
                        }
                    })
                    // a replacement may have superseded it since it was picked (the lock keeps
                    // replacements out from here to `moved`)
                    .filter(|r| store.retains(r.lsn, &r.meta))
                    .collect();
                (recs, unread)
            })
            .await?;
            if whole && unread {
                return Ok(false);
            }
            if !recs.is_empty() {
                let first = self
                    .wal
                    .copy(
                        recs.iter()
                            .map(|r| (r.meta.clone(), r.payload.clone()))
                            .collect(),
                    )
                    .await?;
                let bytes: usize = recs
                    .iter()
                    .map(|r| icecore_storage::record::encoded_len(r.meta.key.len(), r.payload.len()))
                    .sum();
                let count = recs.len() as u64;
                let store = self.store.clone();
                blocking(move || {
                    store.moved(
                        recs.iter()
                            .zip(first..)
                            .map(|(r, lsn)| (r.lsn, lsn, &r.meta, r.payload.len() as u32)),
                    );
                })
                .await?;
                if whole {
                    self.rewritten_bytes
                        .fetch_add(bytes as u64, Ordering::Relaxed);
                }
                self.copied_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
                self.copied_batches.fetch_add(count, Ordering::Relaxed);
            }
            self.relieve_in_pass(&mut relief).await?;
        }
        Ok(true)
    }

    /// Prometheus text exposition of `status()`.
    pub fn metrics(&self) -> String {
        let s = self.counters();
        let w = &self.wal.stats;
        let h = self.store.hot_stats();
        let rows: [(&str, &str, u64); 20] = [
            ("icecore_batches", "gauge", s.batches),
            ("icecore_events", "gauge", s.events),
            ("icecore_bytes", "gauge", s.bytes),
            ("icecore_wal_bytes", "gauge", s.wal_bytes),
            ("icecore_fsyncs_total", "counter", s.fsyncs),
            ("icecore_segments", "gauge", s.segments),
            (
                "icecore_spares_zeroed_total",
                "counter",
                w.spares_zeroed.load(Ordering::Relaxed),
            ),
            (
                "icecore_recovery_scanned_bytes",
                "gauge",
                s.recovery_scanned_bytes,
            ),
            ("icecore_dedup_window_seconds", "gauge", s.dedup_window_s),
            (
                "icecore_dedup_rebuild_unread_total",
                "counter",
                self.dedup_rebuild_unread,
            ),
            ("icecore_fatal", "gauge", self.is_fatal() as u64),
            (
                "icecore_log_bytes",
                "gauge",
                w.log_bytes.load(Ordering::Relaxed),
            ),
            (
                "icecore_retention_copied_bytes_total",
                "counter",
                self.copied_bytes.load(Ordering::Relaxed),
            ),
            (
                "icecore_retention_copied_batches_total",
                "counter",
                self.copied_batches.load(Ordering::Relaxed),
            ),
            ("icecore_streams_hot", "gauge", h.hot),
            ("icecore_streams_dormant", "gauge", h.dormant),
            // 1: over the streams' budget with no room to make; streams not in RAM wait
            (
                "icecore_streams_crowded",
                "gauge",
                self.crowded.load(Ordering::Relaxed) as _,
            ),
            ("icecore_stream_loads_total", "counter", h.loads),
            ("icecore_stream_evictions_total", "counter", h.evictions),
            // the time of the loads, in µs (a rate of it over the loads' is their mean)
            (
                "icecore_stream_load_microseconds_total",
                "counter",
                h.load_ns / 1000,
            ),
        ];
        let mut out = String::new();
        for (name, kind, v) in rows {
            out.push_str(&format!("# TYPE {name} {kind}\n{name} {v}\n"));
        }
        // what the index holds in RAM, by kind (docs/MEMORY.md, finding 16)
        let x = self.store.index_stats();
        out.push_str("# TYPE icecore_index_entries gauge\n");
        for (kind, n) in [
            ("writer_log", x.logs),
            ("log_segment", x.log_segments),
            ("stream_segment", x.stream_segments),
            ("batch", x.batches),
            ("pending", x.pending),
            ("dead", x.dead),
        ] {
            out.push_str(&format!("icecore_index_entries{{kind=\"{kind}\"}} {n}\n"));
        }
        self.render_ops(&mut out);
        out.push_str("# TYPE icecore_retention_forced_total counter\n");
        for (stream, n) in self.forced.lock().iter() {
            let stream = label(stream);
            out.push_str(&format!(
                "icecore_retention_forced_total{{stream=\"{stream}\"}} {n}\n"
            ));
        }
        out.push_str("# TYPE icecore_retention_vacate_errors_total counter\n");
        out.push_str(&format!(
            "icecore_retention_vacate_errors_total {}\n",
            self.vacate_errors.load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE icecore_retention_trimmed_batches_total counter\n");
        for (key, n) in self.trimmed.lock().iter() {
            let key = label(key);
            out.push_str(&format!(
                "icecore_retention_trimmed_batches_total{{stream=\"{key}\"}} {n}\n"
            ));
        }
        let deletes = self.deletes.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE icecore_stream_deletes_total counter\nicecore_stream_deletes_total {deletes}\n"
        ));
        if let Some(x) = self.ext() {
            x.metrics(&mut out);
        }
        if let Some(u) = self.uploads() {
            u.metrics(&mut out);
        }
        #[cfg(feature = "export")]
        if let Some(x) = &self.exporter {
            x.metrics(&mut out);
        }
        // the deletion bound: how long ago the oldest delete was made that each copy this
        // node keeps still holds bytes of (its disk), or has yet to be removed from (the
        // archive's destinations, the object store); 0: none
        let now = crate::store::now_ms();
        let archive = (self.ext().and_then(|x| x.oldest_deleted()))
            .or_else(|| self.uploads().and_then(|u| u.oldest_deleted()));
        out.push_str("# TYPE icecore_deleted_oldest_seconds gauge\n");
        for (copy, at) in [("disk", self.store.oldest_doomed()), ("archive", archive)] {
            let age = at.map_or(0.0, |t| now.saturating_sub(t).max(1) as f64 / 1000.0);
            out.push_str(&format!(
                "icecore_deleted_oldest_seconds{{copy=\"{copy}\"}} {age}\n"
            ));
        }
        let within = self.cfg.delete_within_ms as f64 / 1000.0;
        out.push_str(&format!(
            "# TYPE icecore_delete_within_seconds gauge\nicecore_delete_within_seconds {within}\n"
        ));
        let waits = self.rewrite_waits.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE icecore_deleted_rewrite_waiting_bytes gauge\n\
             icecore_deleted_rewrite_waiting_bytes {waits}\n"
        ));
        // per client token, under its prefixes (never the token: a secret); tokens with the
        // same prefixes count together
        let mut by_token: BTreeMap<String, [u64; 7]> = BTreeMap::new();
        for (i, t) in self.traffic.iter().enumerate() {
            let name = match i.checked_sub(1) {
                Some(i) => self.cfg.tokens[i].prefixes.join(","),
                None => "*".into(),
            };
            let all = [
                &t.appends,
                &t.append_bytes,
                &t.requests,
                &t.sent_bytes,
                &t.refused,
                &t.over_rate,
                &t.rate_wait_us,
            ];
            let sum = by_token.entry(name).or_default();
            for (s, v) in sum.iter_mut().zip(all) {
                *s += v.load(Ordering::Relaxed);
            }
        }
        let names = [
            "appends",
            "append_bytes",
            "requests",
            "sent_bytes",
            "refused",
            "over_rate",
            "rate_wait_microseconds",
        ];
        for (i, what) in names.iter().enumerate() {
            out.push_str(&format!("# TYPE icecore_token_{what}_total counter\n"));
            for (name, v) in &by_token {
                let (name, v) = (label(name), v[i]);
                out.push_str(&format!(
                    "icecore_token_{what}_total{{token=\"{name}\"}} {v}\n"
                ));
            }
        }
        // readers: events not yet covered by a group's committed position, and how long ago it
        // committed (what kafka-exporter gives a Kafka deployment's alerts). Per group and stream
        // for a stream the config names or no class covers; a class's streams are counted
        // under the class, however many there are, and only those in RAM count towards its
        // lag (a scrape loads no stream).
        // Limitation: a scrape still visits every position; counts kept as positions are
        // committed and expire if that shows.
        let positions: Vec<(Vec<u8>, u64, Bytes)> =
            self.compact.lock().get(POSITIONS).map_or(vec![], |m| {
                m.iter()
                    .map(|(k, (_, lsn, p))| (k.clone(), *lsn, p.clone()))
                    .collect()
            });
        out.push_str(
            "# TYPE icecore_group_lag_events gauge\n# TYPE icecore_group_commit_age_seconds gauge\n",
        );
        let now = crate::store::now_ms();
        let in_ram: HashSet<String> = match self.classes {
            true => self.store.streams_in_ram().into_iter().collect(),
            false => HashSet::new(),
        };
        let mut classes: BTreeMap<String, (u64, u64)> = (self.cfg.streams.keys())
            .filter(|k| k.ends_with('*'))
            .map(|k| (k.clone(), (0, 0)))
            .collect();
        for (key, lsn, payload) in positions {
            let Some((group, stream)) = std::str::from_utf8(&key)
                .ok()
                .and_then(|k| k.split_once('\0'))
            else {
                continue;
            };
            // (a tenant's class too: one series a class, as the design notes says)
            let class = (self.classed(stream))
                .filter(|(k, _)| k.is_class())
                .and_then(|(k, _)| k.label(stream))
                .map(|k| classes.entry(k).or_default());
            let class = match class {
                Some(c) if !in_ram.contains(stream) => {
                    c.0 += 1;
                    continue;
                }
                c => c,
            };
            let Ok(entries) = serde_json::from_slice::<Vec<(String, u64, u64)>>(&payload) else {
                continue;
            };
            let at: HashMap<(String, u64), u64> =
                entries.into_iter().map(|(w, e, s)| ((w, e), s)).collect();
            let lag: u64 = self
                .store
                .frontiers(Some(stream))
                .iter()
                .map(|f| {
                    f.high.saturating_sub(
                        at.get(&(f.log.writer.clone(), f.log.epoch))
                            .copied()
                            .unwrap_or(0),
                    )
                })
                .sum();
            if let Some(c) = class {
                (c.0, c.1) = (c.0 + 1, c.1 + lag);
                continue;
            }
            let labels = format!("group=\"{}\",stream=\"{}\"", label(group), label(stream));
            out.push_str(&format!("icecore_group_lag_events{{{labels}}} {lag}\n"));
            let at = self.wal.reader.entries(lsn, 1).unwrap_or_else(|e| {
                tracing::error!("reading the log's index at lsn {lsn}: {e}");
                vec![]
            });
            if let Some(e) = at.first().filter(|e| e.lsn == lsn) {
                let age = now.saturating_sub(e.meta.time_ms) / 1000;
                out.push_str(&format!(
                    "icecore_group_commit_age_seconds{{{labels}}} {age}\n"
                ));
            }
        }
        out.push_str("# TYPE icecore_class_positions gauge\n# TYPE icecore_class_lag_events gauge\n");
        for (class, (n, lag)) in classes {
            let class = label(&class);
            out.push_str(&format!(
                "icecore_class_positions{{stream=\"{class}\"}} {n}\n\
                 icecore_class_lag_events{{stream=\"{class}\"}} {lag}\n"
            ));
        }
        out
    }

    /// What operating a node needs beside the store's totals (the design notes): latencies,
    /// ingest per stream, copies, the volume, memory, requests and identity.
    fn render_ops(&self, out: &mut String) {
        use std::fmt::Write;
        let w = &self.wal.stats;
        out.push_str("# TYPE icecore_append_seconds histogram\n");
        for (h, o) in self.append_seconds.iter().zip(OUTCOMES) {
            h.render(
                out,
                "icecore_append_seconds",
                &format!("outcome=\"{o}\""),
                1e9,
            );
        }
        out.push_str("# TYPE icecore_fsync_seconds histogram\n");
        w.commits
            .seconds
            .render(out, "icecore_fsync_seconds", "", 1e9);
        out.push_str("# TYPE icecore_fsync_batch_bytes histogram\n");
        w.commits
            .bytes
            .render(out, "icecore_fsync_batch_bytes", "", 1.0);
        let waits = [(&w.waits, ""), (&w.waits_out, "_out")];
        for (n, which) in waits {
            let name = format!("icecore_commit_delay_waits{which}_total");
            let n = n.load(Ordering::Relaxed);
            let _ = writeln!(out, "# TYPE {name} counter\n{name} {n}");
        }
        out.push_str("# TYPE icecore_retention_seconds histogram\n");
        self.retention_seconds
            .render(out, "icecore_retention_seconds", "", 1e9);
        // per stream, under its config key
        type Field = fn(&StreamCounts) -> u64;
        let fields: [(&str, Field); 6] = [
            ("appended_events", |c| c.appended_events),
            ("appended_bytes", |c| c.appended_bytes),
            ("replicated_events", |c| c.replicated_events),
            ("replicated_bytes", |c| c.replicated_bytes),
            ("dedup_dropped", |c| c.dedup_dropped),
            ("read_bytes", |c| c.read_bytes),
        ];
        {
            let g = self.per_stream.lock();
            let mut keys: Vec<&String> = g.keys().collect();
            keys.sort_unstable();
            for (what, f) in fields {
                let _ = writeln!(out, "# TYPE icecore_{what}_total counter");
                for k in &keys {
                    let (k, v) = (label(k), f(&g[*k]));
                    let _ = writeln!(out, "icecore_{what}_total{{stream=\"{k}\"}} {v}");
                }
            }
        }
        // copies and peers
        if let Some(x) = self.ext() {
            x.peer_metrics(out);
        }
        // the volume
        let dir = &self.cfg.data_dir;
        let _ = writeln!(
            out,
            "# TYPE icecore_data_dir_bytes gauge\nicecore_data_dir_bytes {}",
            du(dir)
        );
        if let Some((free, capacity)) = volume(dir) {
            let _ = writeln!(
                out,
                "# TYPE icecore_data_dir_free_bytes gauge\nicecore_data_dir_free_bytes {free}\n\
                 # TYPE icecore_data_dir_capacity_bytes gauge\nicecore_data_dir_capacity_bytes {capacity}"
            );
        }
        if let Some(limit) = self.cfg.retention_bytes {
            let _ = writeln!(
                out,
                "# TYPE icecore_retention_bytes_limit gauge\nicecore_retention_bytes_limit {limit}"
            );
        }
        // writer logs held at a gap for at least `gap_held_ms`
        let held = {
            let (now, gapped) = (crate::store::now_ms(), self.store.gapped());
            let mut gaps = self.gaps.lock();
            let gapped: HashSet<LogId> = gapped.into_iter().collect();
            gaps.retain(|l, _| gapped.contains(l));
            for l in gapped {
                gaps.entry(l).or_insert(now);
            }
            let long = |&&since: &&u64| now.saturating_sub(since) >= self.cfg.gap_held_ms;
            gaps.values().filter(long).count()
        };
        let _ = writeln!(
            out,
            "# TYPE icecore_logs_held_at_gap gauge\nicecore_logs_held_at_gap {held}"
        );
        // memory
        let ((indexed, pending), memory) =
            (self.dedup.lock().as_ref()).map_or(((0, 0), 0), |d| (d.entries(), d.memory_bytes()));
        let _ = writeln!(
            out,
            "# TYPE icecore_dedup_entries gauge\n\
             icecore_dedup_entries{{state=\"indexed\"}} {indexed}\n\
             icecore_dedup_entries{{state=\"pending\"}} {pending}\n\
             # TYPE icecore_dedup_memory_bytes gauge\nicecore_dedup_memory_bytes {memory}"
        );
        if let Some((cpu, rss, fds)) = process() {
            let _ = writeln!(
                out,
                "# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total {cpu}\n\
                 # TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes {rss}\n\
                 # TYPE process_open_fds gauge\nprocess_open_fds {fds}"
            );
        }
        // clients
        let [clients, peers] = self
            .connections
            .each_ref()
            .map(|c| c.load(Ordering::Relaxed));
        let _ = writeln!(
            out,
            "# TYPE icecore_connections gauge\n\
             icecore_connections{{role=\"client\"}} {clients}\n\
             icecore_connections{{role=\"peer\"}} {peers}"
        );
        let frames = self.replicate_frames.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# TYPE icecore_replicate_frames_total counter\nicecore_replicate_frames_total {frames}"
        );
        let frames = self.append_frames.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# TYPE icecore_append_frames_total counter\nicecore_append_frames_total {frames}"
        );
        out.push_str("# TYPE icecore_requests_total counter\n");
        for (kind, by) in KINDS.iter().zip(&self.requests) {
            for (outcome, n) in RESULTS.iter().zip(by) {
                let n = n.load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "icecore_requests_total{{kind=\"{kind}\",outcome=\"{outcome}\"}} {n}"
                );
            }
        }
        // identity
        let commit = option_env!("ICECORE_COMMIT").unwrap_or("unknown");
        let _ = writeln!(
            out,
            "# TYPE icecore_build_info gauge\nicecore_build_info{{version=\"{}\",commit=\"{}\"}} 1\n\
             # TYPE icecore_node_info gauge\nicecore_node_info{{node=\"{}\",domain=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION"),
            label(commit),
            self.cfg.id,
            label(&self.cfg.domain),
        );
    }

    async fn serve_http(self: Arc<Self>, mut s: tokio::net::TcpStream) -> Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut buf = vec![0u8; 8192];
        let mut n = 0;
        while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
            anyhow::ensure!(n < buf.len(), "request too large");
            let k = s.read(&mut buf[n..]).await?;
            anyhow::ensure!(k > 0, "closed");
            n += k;
        }
        let path = std::str::from_utf8(&buf[..n])?
            .split(' ')
            .nth(1)
            .unwrap_or("");
        let (code, body) = match path {
            "/metrics" => ("200 OK", self.metrics()),
            // (`/live`: what a node answers while it recovers too, where `/health` does not)
            "/health" | "/live" if self.is_fatal() => (UNAVAILABLE, "storage fenced\n".into()),
            "/health" | "/live" => ("200 OK", "ok\n".into()),
            _ => ("404 Not Found", String::new()),
        };
        s.write_all(http_answer(code, &body).as_bytes()).await?;
        Ok(())
    }
}

impl LocalNode {
    /// What `ControlResp::Nodes` says of the node's dedup window: its length and its cap.
    pub fn dedup_window(&self) -> Option<(u64, u64)> {
        (self.cfg.dedup_window_ms).map(|w| (w, self.cfg.dedup_max_entries as u64))
    }

    pub async fn spawn_listeners(self: &Arc<Self>) -> Result<()> {
        self.listen(None).await
    }

    /// Stops the node in place, for another to open its data directory in this process (a
    /// restart): `stop`, then its WAL is closed (`Wal::close`), so the log's directory is free
    /// when this returns, whatever task still holds the node (`Node::shutdown` stops the
    /// control plane between the two).
    pub async fn shutdown(&self) {
        self.stop();
        self.wal.close();
    }

    /// The node takes no write, and its listeners close with every connection they took.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        for l in self.listeners.lock().drain(..) {
            l.abort();
        }
    }

    /// SIGTERM's drain (`sigterm`): the node takes no connection and no request more, and
    /// answers those it took, each connection closing once what it took is answered and
    /// written; then its log is synced (what write caching acknowledged is on its disk too).
    /// Returns once every listener and connection ended, with the sync's error, a storage
    /// fault (exit 70). The caller's deadline (`drain_timeout_ms`) bounds it: a client that
    /// takes no answer holds its connection.
    pub async fn drain(&self) -> Result<()> {
        self.draining.send_replace(true);
        // Limitation: polls the listeners every 10 ms; a JoinSet of them if a drain's end
        // must be known sooner
        while !self.listeners.lock().iter().all(|l| l.is_finished()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.wal.sync().await.map(drop)
    }

    /// Starts the node's listeners; `metrics`: the metrics port's, if it is open already.
    pub async fn listen(self: &Arc<Self>, metrics: Option<std::net::TcpListener>) -> Result<()> {
        // with the listeners: what they serve is what brings streams into RAM
        let node = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(node) = node.upgrade() {
                // over the budget and none could leave (they are the active segment's), or the
                // checkpoint failed (the pass reports that): a look sorts the streams in RAM
                // under the store's lock, so the next one waits longer
                let left = node.relieve().await.unwrap_or(Some(0));
                drop(node);
                let wait = relief_wait(left);
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
        });
        if let Some(addr) = self.cfg.listen_metrics {
            let l = match metrics {
                Some(l) => tokio::net::TcpListener::from_std(l)?,
                None => tokio::net::TcpListener::bind(addr)
                    .await
                    .with_context(|| format!("bind metrics {addr}"))?,
            };
            // (a listener holds the node, and its cluster, while it listens)
            let (node, ext) = (self.clone(), self.ext());
            let task = tokio::spawn(async move {
                let _ext = ext;
                // (its requests' tasks go with it: `shutdown`)
                let mut conns = tokio::task::JoinSet::new();
                let room = Arc::new(Semaphore::new(METRICS_CONNS));
                let mut draining = node.draining.subscribe();
                loop {
                    let (s, _) = tokio::select! {
                        biased;
                        _ = draining.wait_for(|d| *d) => break,
                        s = retried(|| l.accept()) => s,
                    };
                    while conns.try_join_next().is_some() {}
                    // (past the bound a connection is closed at once: the port takes no token)
                    let Ok(permit) = room.clone().try_acquire_owned() else {
                        continue;
                    };
                    let node = node.clone();
                    conns.spawn(async move {
                        let served = tokio::time::timeout(METRICS_WAIT, node.serve_http(s));
                        match served.await {
                            Ok(Err(e)) => tracing::debug!("metrics request: {e}"),
                            Err(_) => {
                                tracing::debug!("metrics request: took over {METRICS_WAIT:?}")
                            }
                            Ok(Ok(())) => {}
                        }
                        drop(permit);
                    });
                }
                // (drained: the port closes, and the task ends with its connections)
                drop(l);
                while conns.join_next().await.is_some() {}
            });
            self.listeners.lock().push(task.abort_handle());
        }
        if let Some(addr) = self.cfg.listen_tcp {
            let l = crate::transport::TcpListener::bind(addr)
                .await
                .with_context(|| format!("bind {addr}"))?;
            let tls = match &self.cfg.tls {
                Some(t) => Some(crate::transport::acceptor(&t.cert, &t.key)?),
                None => None,
            };
            let how = if tls.is_some() { "tls" } else { "tcp" };
            tracing::info!(node = self.cfg.id, "{how} listening on {addr}");
            let (node, ext) = (self.clone(), self.ext());
            let task = tokio::spawn(async move {
                let _ext = ext;
                // (its connections' tasks go with it: `shutdown`)
                let mut conns = tokio::task::JoinSet::new();
                let mut draining = node.draining.subscribe();
                loop {
                    let (s, _) = tokio::select! {
                        biased;
                        _ = draining.wait_for(|d| *d) => break,
                        s = retried(|| l.accept()) => s,
                    };
                    while conns.try_join_next().is_some() {}
                    let _ = s.set_nodelay(true);
                    let (node, tls) = (node.clone(), tls.clone());
                    conns.spawn(async move {
                        let Some(tls) = tls else {
                            let (r, w) = s.into_split();
                            return node.serve_conn(Box::new(r), Box::new(w)).await;
                        };
                        // (a client that never finishes its handshake does not keep the task;
                        // one that does not speak TLS is closed here)
                        let hello = tokio::time::timeout(Duration::from_secs(5), tls.accept(s));
                        if let Ok(Ok(s)) = hello.await {
                            let (r, w) = tokio::io::split(s);
                            node.serve_conn(Box::new(r), Box::new(w)).await
                        }
                    });
                }
                // (drained: the port closes, and the task ends with its connections)
                drop(l);
                while conns.join_next().await.is_some() {}
            });
            self.listeners.lock().push(task.abort_handle());
        }
        Ok(())
    }

    async fn serve_conn(self: Arc<Self>, mut r: BoxRead, w: BoxWrite) {
        let mut buf = BytesMut::new();
        let first = read_frame_max(&mut r, &mut buf, MAX_HELLO_BYTES);
        let hello = match tokio::time::timeout(Duration::from_secs(5), first).await {
            Ok(Ok(Some(f))) if f.kind == Kind::Hello => f,
            _ => return,
        };
        let ident = match self.authenticate(&hello.body) {
            Ok(i) => i,
            Err(e) => {
                tracing::warn!("rejected connection: {e}");
                self.requests[HELLO][3].fetch_add(1, Ordering::Relaxed);
                return;
            }
        };
        self.requests[HELLO][0].fetch_add(1, Ordering::Relaxed);
        let role = matches!(ident, Ident::Peer(..)) as usize;
        self.connections[role].fetch_add(1, Ordering::Relaxed);
        self.clone().serve_frames(r, buf, w, hello, ident).await;
        self.connections[role].fetch_sub(1, Ordering::Relaxed);
    }

    /// A connection's frames after its hello.
    async fn serve_frames(
        self: Arc<Self>,
        mut r: BoxRead,
        mut buf: BytesMut,
        w: BoxWrite,
        hello: Frame,
        ident: Ident,
    ) {
        let (tx, rx) = mpsc::channel::<Frame>(4096);
        let meter = Meter::new(CONN_OUT_BYTES);
        let tx = Out::metered(tx, meter.clone());
        let writer = tokio::spawn(async move {
            let _ = write_loop_metered(w, rx, Some(meter)).await;
        });
        // (a connection's task cut short by `shutdown` ends its writes too: the socket closes,
        // and a feed on it ends with it. Otherwise its writer finishes what is queued)
        let _writer = Stopping(self.stopped.clone(), writer.abort_handle());
        // (the protocol this node speaks, to a peer and a client alike: a client of a version
        // before it reads no body)
        let speaks = Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes());
        let ack = Frame::new(Kind::Ack, hello.req_id, speaks);
        let _ = tx.send(ack, &mut None).await;
        // (a connection whose hello says no protocol with times, a relay of a version before
        // them among others, is answered a read's batches without them: an earlier change)
        let timed = serde_json::from_slice::<Hello>(&hello.body)
            .ok()
            .and_then(|h| h.protocol)
            .is_some_and(|p| p >= TIMED_PROTOCOL);
        let admitted = &self.admitted[matches!(ident, Ident::Peer(..)) as usize];
        let per_conn = Arc::new(Semaphore::new(4096));
        // live feeds are not requests: each is a task that walks the node's log for as long as
        // its connection lives, so a connection carries a bounded number of them
        let feeds = Arc::new(Semaphore::new(MAX_FEEDS_PER_CONN));
        // a feed ends with its connection: its task is stopped when this returns, not when it
        // next has a batch to send (a feed of an idle stream would never find out, and one
        // carried for another node would keep that node's feed too)
        let mut feeding = tokio::task::JoinSet::new();
        // the feeds of several streams open on this connection, by req_id: a change of one's set
        // is sent on its req_id (`Kind::SubscribeMany`)
        let mut many: HashMap<u64, mpsc::Sender<Frame>> = HashMap::new();
        let mut draining = self.draining.subscribe();
        loop {
            // (room for a frame's bytes before they are read: its sender waits for it, and the
            // next frame is not read until then; a drain takes none after it began)
            let read = tokio::select! {
                biased;
                _ = draining.wait_for(|d| *d) => break,
                read = read_frame_admitted(&mut r, &mut buf, admitted) => read,
            };
            let (f, body) = match read {
                Ok(Some(f)) => f,
                _ => break,
            };
            // a stopped node answers nothing: its listener's abort reaches this task when the
            // runtime gets to it, after `shutdown` has returned
            if self.stopped.load(Ordering::Acquire) {
                break;
            }
            // (a feed's request is parsed and let go: its room with it)
            let body = body.filter(|_| !matches!(f.kind, Kind::Subscribe | Kind::SubscribeMany));
            // a client's compressed blocks are decompressed before they are acknowledged
            // (`client_refuses`): the request holds what they decompress to as well, taken with
            // nothing held (two that held their bytes and waited for more could hold the whole
            // budget between them, for good)
            let raw = decompressed_bytes(&f, ident);
            let body = match raw {
                0 => body,
                _ => {
                    drop(body);
                    admitted.admit(13 + f.body.len() + raw).await
                }
            };
            if f.kind == Kind::SubscribeMany {
                many.retain(|_, c| !c.is_closed());
                if let Some(changes) = many.get(&f.req_id) {
                    // (its feed reads them in order; one that ended takes none)
                    let _ = changes.send(f).await;
                    continue;
                }
                let (node, tx, id) = (self.clone(), tx.clone(), f.req_id);
                match feeds.clone().try_acquire_owned() {
                    Ok(permit) => {
                        while feeding.try_join_next().is_some() {}
                        let (changes, rx) = mpsc::channel(16);
                        many.insert(id, changes);
                        feeding.spawn(async move {
                            node.many_feed(f, ident, tx, rx).await;
                            drop(permit);
                        });
                    }
                    Err(_) => {
                        let e =
                            format!("more than {MAX_FEEDS_PER_CONN} live feeds on a connection");
                        let _ = tx
                            .send(Frame::new(Kind::Error, id, Bytes::from(e)), &mut None)
                            .await;
                    }
                }
                continue;
            }
            if f.kind == Kind::Subscribe {
                let (node, tx, id) = (self.clone(), tx.clone(), f.req_id);
                match feeds.clone().try_acquire_owned() {
                    Ok(permit) => {
                        while feeding.try_join_next().is_some() {} // (those that ended)
                        feeding.spawn(async move {
                            node.push_loop(f, ident, tx).await;
                            drop(permit);
                        });
                    }
                    Err(_) => {
                        let e =
                            format!("more than {MAX_FEEDS_PER_CONN} live feeds on a connection");
                        let e = Frame::new(Kind::Error, id, Bytes::from(e));
                        let _ = tx.send(e, &mut None).await;
                    }
                }
                continue;
            }
            let Ok(permit) = per_conn.clone().acquire_owned().await else {
                break;
            };
            debug_assert!(body.is_some(), "the node's meters are never closed");
            let node = self.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let id = f.req_id;
                let (resp, mut room) = match node.answer(f, ident, body, &tx).await {
                    Ok(r) => r,
                    Err(e) => (
                        Frame::new(Kind::Error, id, Bytes::from(e.to_string())),
                        None,
                    ),
                };
                let _ = tx.send(untimed_answer(resp, timed), &mut room).await;
                drop(permit);
            });
        }
        // a drain closes the connection once what it took is answered and written: the writer
        // ends with the last sender, the requests' (its feeds end here)
        if *draining.borrow() {
            drop((tx, many));
            feeding.shutdown().await;
            let _ = writer.await;
            // (and what the client sent since is read and let go, a second at most, its end
            // of the socket closed by now: a socket closed with bytes unread is reset, and the
            // answers it has not yet sent go with it)
            let mut sink = tokio::io::sink();
            let rest = tokio::io::copy(&mut r, &mut sink);
            let _ = tokio::time::timeout(Duration::from_secs(1), rest).await;
        }
    }
}

impl LocalNode {
    /// Whether a live feed goes on (the KeyLease model in crates/models/src/control.rs, Push): a feed opened with a
    /// tenant's key is a request for as long as its connection lives, so the key is asked for
    /// again before the feed reads what it will push, and a key that is refused (revoked,
    /// expired, its tenant deleted, the node's copy not confirmed within the lease) ends the
    /// feed with that refusal, sent from the room the feed holds (`room`) so that it does not
    /// wait for more. What was read before the answer changed may still arrive. A
    /// token of the config is what it was when the feed began: nothing is asked.
    pub async fn feed_goes_on(
        &self,
        ident: Ident,
        stream: &str,
        req_id: u64,
        tx: &Out,
        room: &mut Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> bool {
        let Ident::Key(_) = ident else { return true };
        let Err(e) = self.allow(ident, Need::Read(stream)) else {
            return true;
        };
        let e = Frame::new(Kind::Error, req_id, Bytes::from(e.to_string()));
        let _ = tx.send(e, room).await;
        false
    }
}

impl LocalNode {
    /// A live feed of one stream from a reader's position (`Kind::Subscribe`): carried for a
    /// stream another node holds (`Ext::relay_feed`), else `cursor_feed`. A request without a
    /// stream and a cursor is refused (`Subscribe::decode`): there is no feed of the node's log.
    pub async fn push_loop(self: Arc<Self>, req: Frame, ident: Ident, tx: impl Into<Out>) {
        let tx: Out = tx.into();
        let sub = Subscribe::decode(&req.body).and_then(|sub| {
            self.allow(ident, Need::Read(&sub.stream))?;
            cursor_fits(&sub.cursor)?;
            Ok(sub)
        });
        let traffic = self.traffic(ident);
        let Subscribe { stream, cursor } = match sub {
            Ok(s) => s,
            Err(e) => {
                let result = 1 + e.to_string().starts_with("forbidden") as usize;
                self.requests[SUBSCRIBE][result].fetch_add(1, Ordering::Relaxed);
                if let Some(t) = traffic {
                    t.refused.fetch_add(1, Ordering::Relaxed);
                }
                let e = Frame::new(Kind::Error, req.req_id, Bytes::from(e.to_string()));
                let _ = tx.send(e, &mut None).await;
                return;
            }
        };
        self.requests[SUBSCRIBE][0].fetch_add(1, Ordering::Relaxed);
        if let Some(x) = self.ext().filter(|x| x.passes_on(ident, &stream)) {
            // (as this version writes it, which a holder of the protocol before takes too)
            let sub = Subscribe {
                stream: stream.clone(),
                cursor,
            };
            let req = Frame::new(
                req.kind,
                req.req_id,
                serde_json::to_vec(&sub).unwrap().into(),
            );
            return x.relay_feed(stream, req, ident, tx).await;
        }
        // (a peer carries a client's feed here, and the stream is not this node's by its
        // own list: a feed from here would never carry anything)
        if !self.holds(&stream) {
            let e = format!("stream {stream:?} is not this node's by its list of nodes");
            let e = Frame::new(Kind::Error, req.req_id, e.into());
            let _ = tx.send(e, &mut None).await;
            return;
        }
        self.expire(&stream, crate::store::now_ms());
        self.cursor_feed(&stream, cursor, req.req_id, ident, traffic, tx)
            .await
    }

    /// One read of a member of a live feed from `pos` (`many_feed`): the batches of `stream`
    /// there sent from `room`, each writer log in sequence from its live start (`live`,
    /// `in_log_order`). `pos` moves past what it read, and
    /// past the LSNs of other streams' batches. A batch that does not read ends the feed, and its
    /// reader asks again from where it is, of this node or another (`TailWatch`, `StopAtDamage`).
    #[allow(clippy::too_many_arguments)]
    async fn feed_read(
        &self,
        stream: &str,
        pos: &mut u64,
        live: &mut Live,
        gate: &mut Gate,
        req_id: u64,
        traffic: Option<&Traffic>,
        tx: &Out,
        room: &mut Option<OwnedSemaphorePermit>,
    ) -> Read {
        let (batches, next) = match self.store.tail_raw(*pos, Some(stream), 1 << 20) {
            Ok(read) => read,
            Err(e) => {
                let _ = tx
                    .send(Frame::new(Kind::Error, req_id, e.into()), &mut None)
                    .await;
                return Read::Ended;
            }
        };
        let moved = next != *pos;
        *pos = next;
        // (owner logs go by sequence, as far as they are read: `owner_due`)
        let batches: Vec<_> = (batches.into_iter())
            .filter(|b| b.0.writer != OWNER)
            .collect();
        let due = match self.owner_due(stream, gate) {
            Ok(due) => due,
            Err(e) => {
                let _ = tx
                    .send(Frame::new(Kind::Error, req_id, e.into()), &mut None)
                    .await;
                return Read::Ended;
            }
        };
        let sent = !due.is_empty();
        for (stream_name, b) in due {
            if let Some(t) = traffic {
                t.sent_bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
            }
            self.count(&stream_name, |c| c.read_bytes += b.len() as u64);
            if !tx.send(Frame::new(Kind::Push, req_id, b), room).await {
                return Read::Ended;
            }
        }
        // (an owner log's backlog is sent a read's worth at a time: one sent reads again, and
        // does not wait for the next wake-up: an earlier change's review, finding 1)
        if batches.is_empty() && sent {
            return Read::Sent;
        }
        if batches.is_empty() {
            return if moved { Read::Moved } else { Read::Nothing };
        }
        for (log, first_seq, end_seq, bytes) in batches {
            let stream_name = log.stream.clone();
            let (start, next, held) = &mut *live;
            let (b, then) = self.in_log_order(*start, next, held, log, first_seq, end_seq, bytes);
            // what it releases is read as it is sent: a log's backlog behind a gap is never in
            // memory at once
            let then = then.into_iter().map(|id| self.store.try_get_raw(&id));
            // (one gone since is passed over; one that does not read ends the feed)
            let all = std::iter::once(Ok(b)).chain(then);
            for b in all.filter_map(Result::transpose) {
                let b = match b {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = tx
                            .send(Frame::new(Kind::Error, req_id, e.into()), &mut None)
                            .await;
                        return Read::Ended;
                    }
                };
                if let Some(t) = traffic {
                    t.sent_bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
                }
                self.count(&stream_name, |c| c.read_bytes += b.len() as u64);
                if !tx.send(Frame::new(Kind::Push, req_id, b), room).await {
                    return Read::Ended;
                }
            }
        }
        Read::Sent
    }

    /// The batches of the owner logs of `stream` a live feed is
    /// due to send: of each, by sequence from where it last sent (where the feed joined it,
    /// `owner_gate`; else its start) as far as readers read it (`owner_end`), up to a gap. They go
    /// so, not in the node's log order: an owner log can land out of order (a node caught up
    /// behind an append), and is read only as far as its owner says is acknowledged, which a
    /// request with no batch moves (`acked`, which wakes the feeds). A log the feed did not
    /// place as it joined (`owner_gate`) goes from its run's start. (A batch that ends where
    /// the feed is never comes: `log_batches` gives none ending at or before where it reads
    /// from, and batches are never empty; so `end_seq() >= at` there is `> at`.)
    fn owner_due(&self, stream: &str, gate: &mut Gate) -> Result<Vec<(String, Bytes)>, String> {
        let mut out = vec![];
        for (log, start, end) in self.owner_logs(stream) {
            let at = gate.entry(log.clone()).or_insert(start); // (unplaced: `owner_gate`)
            if *at >= end {
                continue;
            }
            for b in self.store.log_batches(&log, *at, 1 << 20)? {
                let x = Batch::parse(b.clone()).map_err(|e| e.to_string())?;
                // (what retention took is passed over, F1-2; any other gap waits)
                if x.id.first_seq > *at && self.store.trimmed(&log, *at) {
                    *at = x.id.first_seq;
                }
                if x.id.first_seq > *at || x.end_seq() > end {
                    break;
                }
                // (one that ends where the feed is was sent: the feed never goes back)
                if x.end_seq() > *at {
                    *at = x.end_seq();
                    out.push((log.stream.clone(), b));
                }
            }
        }
        Ok(out)
    }

    /// The owner logs of `stream`, each with where its run starts
    /// (where its owner took over) and where readers stop in it now (`owner_end`).
    fn owner_logs(&self, stream: &str) -> Vec<(LogId, u64, u64)> {
        let logs: Vec<(LogId, u64)> = {
            let c = self.committed.lock();
            let owned = c.iter().filter(|(s, _)| s.as_str() == stream);
            (owned.flat_map(|(s, (runs, _))| {
                runs.iter().map(|r| {
                    let log = LogId {
                        stream: s.clone(),
                        writer: OWNER.into(),
                        epoch: r.0,
                    };
                    (log, r.1)
                })
            }))
            .collect()
        };
        (logs.into_iter())
            .map(|(log, start)| {
                let end = self.owner_ends(&log.stream)(&log);
                (log, start, end)
            })
            .collect()
    }

    /// Where a live feed that joins stands in each owner log (`owner_due`): where it joined the
    /// log (`live`), and no further than the mark, past which it holds what the mark frees
    /// later; a log new since, from its run's start. `marks` is `owner_logs` read before the
    /// live start (`MultiFeed`'s `OwnerJoin`, rule `mark_first`): read after, an ack between
    /// the two reads was taken as where the feed joined, and what it freed was never sent;
    /// read before, the mark is at most what it was at the live start, so the feed errs
    /// towards sending. The feed places them as it joins, before it is answered (rule
    /// `place_at_join`): placed at its first read, an ack once it was answered was taken so.
    fn owner_gate(live: &Live, marks: Vec<(LogId, u64, u64)>) -> Gate {
        (marks.into_iter())
            .map(|(log, start, end)| {
                let next = live.1.get(&log).copied();
                let at = next.map_or(0, |next| next.min(end)).max(start);
                (log, at)
            })
            .collect()
    }

    /// A live feed of a set of streams (`MultiFeed` in `crates/models`), opened by `first`
    /// and changed by the frames that come on its req_id (`changes`). Each member is fed as a
    /// live feed of it alone is (`push_loop`): from its live start, each writer log in sequence,
    /// a key asked for again before each read, and it reads only the members its wake-up marked
    /// (`Store::watch_many`), so a wake costs what is ready, not the size of the set.
    /// - `start_at_add`: a member's live start is taken as its add is applied, and the answer
    ///   (`FeedChanged`) goes on the wire before anything of it.
    /// - `wake_on_add` / `arm_first`: `WatchMany::add` marks it, and it is registered before it
    ///   is read.
    /// - `send_checks_generation`: changes are applied between two reads, on this task, so no
    ///   batch read of a member is sent after its remove's answer.
    ///
    ///
    /// A member the node does not hold is carried by one of its nodes (`Ext::relay_many`,
    /// MultiRelay), which answers its changes: a change is answered in parts, this node's and
    /// each carrying node's, each naming its streams.
    pub async fn many_feed(
        self: Arc<Self>,
        first: Frame,
        ident: Ident,
        tx: Out,
        mut changes: mpsc::Receiver<Frame>,
    ) {
        let req_id = first.req_id;
        let mut feed = self.store.watch_many();
        let mut members: HashMap<String, (u64, Live, Gate)> = HashMap::new();
        // the members carried by other nodes, once there is one
        type Relay = (
            mpsc::Sender<SubscribeMany>,
            tokio::task::JoinHandle<Option<String>>,
        );
        let mut relay: Option<Relay> = None;
        // (it ended its part: the feed ends, and says so)
        let end = async |relay: Option<Relay>| {
            if let Some((_, ended)) = relay
                && let Ok(Some(why)) = ended.await
            {
                let _ = tx
                    .send(Frame::new(Kind::Error, req_id, why.into()), &mut None)
                    .await;
            }
        };
        let mut change = Some(first);
        loop {
            // (a relay that ended its part, while the members here keep the feed busy)
            if relay.as_ref().is_some_and(|(r, _)| r.is_closed()) {
                return end(relay).await;
            }
            // the changes that came, between two reads
            while let Some(f) = change.take().or_else(|| changes.try_recv().ok()) {
                let Ok(c) = serde_json::from_slice::<SubscribeMany>(&f.body) else {
                    let e = Frame::new(Kind::Error, req_id, "not a feed's change".into());
                    let _ = tx.send(e, &mut None).await;
                    return;
                };
                let mut done = FeedChanged::default();
                let mut carried = SubscribeMany::default();
                let passed = |s: &str| self.ext().filter(|x| x.passes_on(ident, s));
                for stream in c.remove {
                    if members.remove(&stream).is_some() {
                        feed.remove(&stream);
                    } else if passed(&stream).is_some() {
                        carried.remove.push(stream);
                        continue;
                    }
                    done.removed.push(stream);
                }
                for stream in c.add {
                    if members.contains_key(&stream) {
                        done.added.push(stream);
                        continue;
                    }
                    let refused = if let Err(e) = self.allow(ident, Need::Read(&stream)) {
                        Some(e.to_string())
                    } else if passed(&stream).is_some() {
                        carried.add.push(stream);
                        continue;
                    } else if !self.holds(&stream) {
                        // (a peer carries a client's feed here, and the stream is not this
                        // node's by its own list: a feed from here would never carry anything)
                        Some(format!("stream {stream:?} is not this node's"))
                    } else {
                        None
                    };
                    if let Some(why) = refused {
                        done.refused.push((stream, why));
                        continue;
                    }
                    self.expire(&stream, crate::store::now_ms());
                    let marks = self.owner_logs(&stream); // (first: `owner_gate`)
                    let (pos, next) = self.store.live_start(Some(&stream));
                    feed.add(&stream);
                    let live = (pos, next, HashMap::new());
                    let gate = Self::owner_gate(&live, marks);
                    members.insert(stream.clone(), (pos, live, gate));
                    done.added.push(stream);
                }
                self.requests[SUBSCRIBE][0].fetch_add(1, Ordering::Relaxed);
                let carries = carried != SubscribeMany::default();
                if carries {
                    if relay.is_none()
                        && let Some(x) = self.ext()
                    {
                        let (to, from) = mpsc::channel(4);
                        let ended = tokio::spawn(x.relay_many(req_id, ident, tx.clone(), from));
                        relay = Some((to, ended));
                    }
                    // (the relay gone: it ended its part, which the loop's next turn says)
                    let (to, _) = relay.as_ref().expect("a relay");
                    let _ = to.send(carried).await;
                }
                if carries && done == FeedChanged::default() {
                    continue;
                }
                let body = Bytes::from(serde_json::to_vec(&done).expect("json"));
                if !tx
                    .send(Frame::new(Kind::ControlResp, req_id, body), &mut None)
                    .await
                {
                    return;
                }
            }
            // the members marked since the feed last looked
            let ready = feed.take_ready();
            if ready.is_empty() {
                self.feed_idles.fetch_add(1, Ordering::Relaxed);
                let relayed = async {
                    match &relay {
                        Some((r, _)) => r.closed().await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    () = feed.notify().notified() => {
                        // (`feed_wake_batch_ms`: the members that wake meanwhile are read in the
                        // same pass, `a_feed_woken_from_idle_waits_its_linger_and_reads_what_
                        // woke_meanwhile`)
                        if let Some(ms) = std::num::NonZeroU64::new(self.cfg.feed_wake_batch_ms) {
                            tokio::time::sleep(Duration::from_millis(ms.get())).await;
                        }
                    }
                    f = changes.recv() => match f {
                        Some(f) => change = Some(f),
                        None => return, // (its connection ended)
                    },
                    () = tx.closed() => return,
                    () = relayed => {}
                    // (its key asked for again with nothing to push, as a feed of one stream's:
                    // a key refused ends it within seconds, the KeyLease model in crates/models/src/control.rs, Push;
                    // a key is refused for every stream, so one member's check says)
                    () = key_asked_again(ident) => {
                        if let Some(stream) = members.keys().next()
                            && !self.feed_goes_on(ident, stream, req_id, &tx, &mut None).await
                        {
                            return;
                        }
                    }
                }
                continue;
            }
            // (a member let go has no mark: `WatchMany::remove`)
            for stream in ready {
                let (pos, live, gate) = members
                    .get_mut(&stream)
                    .expect("a marked stream is a member");
                loop {
                    let mut room = tx.room(FEED_READ).await;
                    if !self
                        .feed_goes_on(ident, &stream, req_id, &tx, &mut room)
                        .await
                    {
                        return;
                    }
                    let traffic = self.traffic(ident);
                    let read =
                        self.feed_read(&stream, pos, live, gate, req_id, traffic, &tx, &mut room);
                    match read.await {
                        Read::Ended => return,
                        Read::Moved => continue,
                        Read::Nothing => break,
                        // a read a member a wake: one with more is read again after the others
                        Read::Sent => {
                            feed.again(&stream);
                            break;
                        }
                    }
                }
            }
        }
    }

    /// A live feed of `stream` from a reader's position: what a cursor read from it gives
    /// (`Store::read_cursor`: per writer log in sequence, nothing skipped), then the same
    /// again whenever the stream has more (the CursorFeed model in crates/models/src/livefeed.rs). It reads its
    /// stream's batches and never the node's log, and of them only the logs with news since
    /// its last read (`Store::news`): a wake costs what changed, not every writer start the
    /// stream had. While it waits it costs the node a map entry (`Store::watch`). The reader
    /// keeps its own position (the end of the last batch it received, per writer log), so a
    /// feed lost with its connection or its node is opened again from there on any node.
    async fn cursor_feed(
        &self,
        stream: &str,
        cursor: WireCursor,
        req_id: u64,
        ident: Ident,
        traffic: Option<&Traffic>,
        tx: Out,
    ) {
        let mut cursor = crate::store::cursor_from_wire(cursor, stream);
        let mut news = crate::store::News::default();
        let watch = self.store.watch(stream);
        // An empty push confirms the feed: the client's subscribe waits for it. (A connection
        // that is gone ends the feed at its first send.)
        let confirm = Frame::new(Kind::Push, req_id, Bytes::new());
        let mut open = tx.send(confirm, &mut None).await;
        while open {
            // room for what it reads, before it reads: a feed whose connection takes nothing
            // waits here holding nothing
            let mut room = tx.room(CURSOR_FEED_READ).await;
            // registered before the read (ArmFirst): a batch readable after the read has
            // fired this
            let notified = watch.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self
                .feed_goes_on(ident, stream, req_id, &tx, &mut room)
                .await
            {
                return;
            }
            // the stream is no longer this node's (a newer list of nodes, `adopt_list`, which
            // wakes the feeds): its batches land elsewhere from now on, so the feed ends and
            // says so, and its reader opens another from its position (the
            // CursorFeed model, EndOnMove). A feed carried for another node ends the same way.
            if !self.holds(stream) {
                let e = format!("stream {stream:?} is not this node's by its list of nodes");
                let _ = tx
                    .send(Frame::new(Kind::Error, req_id, e.into()), &mut None)
                    .await;
                return;
            }
            // (a feed open for longer than the stream's age limit serves nothing past it)
            self.expire(stream, crate::store::now_ms());
            self.owner_starts(stream, &mut cursor);
            // (one look at where its owner logs are read to, for all of this pass)
            let end = self.owner_ends(stream);
            // (after the wake-up is armed: news after this wakes it, CursorNews's MarkAtPick)
            let logs = self.store.news(stream, &cursor, &mut news);
            let (batches, moved) = match self
                .read_cursor_cold(stream, &cursor, CURSOR_FEED_CHUNK)
                .await
            {
                Ok(Some((log, next, cold))) => (cold, vec![(log, next)]),
                Ok(None) => {
                    let chunk = CURSOR_FEED_CHUNK;
                    match (self.store).read_logs(stream, &cursor, chunk, Some(&logs), &end) {
                        Ok(read) => read,
                        // a batch that does not read: the feed ends, and says so, and its reader
                        // asks again from its position, of this node or another (`read_batch`)
                        Err(e) => {
                            let error = Frame::new(Kind::Error, req_id, e.into());
                            let _ = tx.send(error, &mut None).await;
                            return;
                        }
                    }
                }
                // the store did not answer: the feed ends, and its reader asks again
                Err(_) => return,
            };
            cursor.extend(moved);
            // (an owned stream is not tiered: the cold read is a writer's)
            let batches = Self::readable(batches, &end);
            if batches.is_empty() {
                drop(room);
                tokio::select! {
                    _ = notified => {}
                    () = tx.closed() => return,
                    () = key_asked_again(ident) => {}
                }
                continue;
            }
            for bytes in batches {
                if let Some(t) = traffic {
                    t.sent_bytes
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                }
                self.count(stream, |c| c.read_bytes += bytes.len() as u64);
                let push = Frame::new(Kind::Push, req_id, bytes);
                open = open && tx.send(push, &mut room).await;
            }
        }
    }
}

impl LocalNode {
    /// A live feed's batches in log order: `b` if it is due, and the batches it releases, by id
    /// (held ones, and ones durable before the feed began that follow it); nothing while its
    /// predecessor is missing. A batch below where the feed joined its log was never due.
    /// `held`: per log, the batches that landed before their predecessor, as (first sequence,
    /// end): their bytes are in the log, and a writer that leaves a gap makes every feed of its
    /// stream wait with all it writes after.
    #[allow(clippy::too_many_arguments)]
    fn in_log_order(
        &self,
        start: icecore_storage::Lsn,
        next: &mut HashMap<LogId, u64>,
        held: &mut HashMap<LogId, BTreeMap<u64, u64>>,
        log: LogId,
        first_seq: u64,
        end_seq: u64,
        bytes: Bytes,
    ) -> (Option<Bytes>, Vec<BatchId>) {
        let n = next.entry(log.clone()).or_insert(0);
        match first_seq.cmp(n) {
            std::cmp::Ordering::Greater => {
                (held.entry(log).or_default()).insert(first_seq, end_seq);
                return (None, vec![]);
            }
            std::cmp::Ordering::Less => return (None, vec![]), // below where the feed joined the log
            std::cmp::Ordering::Equal => {}
        }
        *n = end_seq;
        let mut then = vec![];
        let h = held.entry(log.clone()).or_default();
        // durable before the feed began, but past the gap the feed joined the log at: the
        // client takes the log in sequence from the first batch it saw, so it is due (skipping
        // it stalled the log on the client for good: crates/models/src/livefeed.rs); or held
        while let Some(end) =
            (self.store.durable_below(&log, *n, start)).or_else(|| h.get(n).copied())
        {
            h.remove(n);
            then.push(BatchId {
                log: log.clone(),
                first_seq: *n,
            });
            *n = end;
        }
        if h.is_empty() {
            held.remove(&log);
        }
        (Some(bytes), then)
    }

    pub fn authenticate(&self, body: &[u8]) -> Result<Ident> {
        let h: Hello = serde_json::from_slice(body)?;
        let is = |t: &str| constant_time_eq(h.token.as_bytes(), t.as_bytes());
        match h.node_id {
            None => {
                // every token is compared: a miss takes as long as a hit
                let scoped = (self.cfg.tokens.iter().enumerate()).fold(None, |found, (i, t)| {
                    is(&t.token).then_some(Ident::Scoped(i)).or(found)
                });
                let config = is(&self.cfg.token).then_some(Ident::Client).or(scoped);
                // A tenant's key, on a node that keeps the control plane. The config's tokens
                // come first, and whole: one shaped like a key (`pk_prod_ingest_8f3a`) stays
                // the token it is, and whether the plane is asked depends on the shape of
                // what was presented alone, never on how it compared to a config token.
                let key = || self.ext()?.key(&h.token);
                let key = self.cfg.control.then(key).flatten();
                config.or(key).context("bad token")
            }
            Some(id) => {
                // A holder of the peers' token may claim any node's id but this node's: one
                // the node's list does not have yet, or no longer has, is a peer all the same
                // (a node that joins asks before the others go by the list that has it; one
                // that leaves hands its streams off after they do).
                anyhow::ensure!(is(self.peer_token()), "bad token");
                anyhow::ensure!(id < 32 && id != self.cfg.id, "bad peer id {id}");
                Ok(Ident::Peer(id, h.incarnation.unwrap_or(0)))
            }
        }
    }
}

impl LocalNode {
    /// What this node's peers present, and it to them.
    pub fn peer_token(&self) -> &str {
        self.cfg.peer_token.as_deref().unwrap_or(&self.cfg.token)
    }
}

impl LocalNode {
    /// Whether the connection may do what the request needs. The unscoped token and peers may
    /// do anything a client can ask (replication has its own check); a scoped token only reads
    /// or writes, as it is allowed, streams under its prefixes that are not the node's own.
    fn allow(&self, ident: Ident, need: Need<'_>) -> Result<()> {
        if let Need::Read(stream) | Need::Write(stream) = need
            && self.ext().is_some_and(|x| x.class_unknown(stream))
        {
            bail!(
                "stream {stream:?} waits: this node has not confirmed its copy of the \
                 tenants' classes since it started (ask again, or another node)"
            );
        }
        self.permit(ident, need)
    }

    /// `allow`, for a request that does not wait for the tenants' classes.
    fn permit(&self, ident: Ident, need: Need<'_>) -> Result<()> {
        // a tenant's audit stream is written by the cluster alone (the Audit model: a record is a
        // committed action's): no token, key or operator deletes it
        if let Need::Write(stream) = need
            && self.cfg.audit
            && crate::keys::is_audit(stream.as_bytes())
            && !matches!(ident, Ident::Peer(..))
        {
            bail!("forbidden: {need:?}: an audit stream is the cluster's to write");
        }
        match ident {
            Ident::Scoped(i) if !self.cfg.tokens[i].allows(need) => bail!("forbidden: {need:?}"),
            // a key is asked for again at every request: revoked, or on a node that has not
            // confirmed its copy of the control plane within the lease, it opens nothing
            Ident::Key(k) => match self.ext().and_then(|x| x.scope(&k)) {
                Some(s) if key_allows(&s, need) => Ok(()),
                _ => bail!("forbidden: {need:?}"),
            },
            _ => Ok(()),
        }
    }

    /// Serves a request, and counts it under its client token.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn handle(self: &Arc<Self>, f: Frame, ident: Ident) -> Result<Frame> {
        let (tx, _) = mpsc::channel(1);
        Ok(self.answer(f, ident, None, &tx.into()).await?.0)
    }

    /// `handle` on a connection: `body` is the room the request's bytes hold (`admitted`), and
    /// the answer comes with the room it holds of the connection's `out`.
    async fn answer(
        self: &Arc<Self>,
        f: Frame,
        ident: Ident,
        body: Option<OwnedSemaphorePermit>,
        out: &Out,
    ) -> Result<(Frame, Option<OwnedSemaphorePermit>)> {
        let control = f.kind == Kind::Control;
        let many = match f.kind {
            Kind::ReplicateMany | Kind::ReplicateTimed => Some(&self.replicate_frames),
            Kind::AppendMany => Some(&self.append_frames),
            _ => None,
        };
        let mut kind = match f.kind {
            Kind::Append | Kind::AppendMany => 1,
            Kind::Replicate | Kind::ReplicateMany | Kind::ReplicateTimed => 2,
            Kind::HashOnly => 7,
            _ => 5,
        };
        let r = self.serve(f, ident, body, out, &mut kind).await;
        let result = match &r {
            Ok((f, _)) if f.kind == Kind::Ack => !ack_frame_is_success(f) as usize,
            Ok(_) => 0,
            Err(e) if e.to_string().starts_with("forbidden") => 2,
            Err(_) => 1,
        };
        match &r {
            // (a frame of replicates or appends counts each, as a `Replicate` or an `Append` of
            // each would count)
            Ok((a, _)) if let Some(frames) = many => {
                frames.fetch_add(1, Ordering::Relaxed);
                for x in a.body.chunks(10) {
                    let failed = !matches!(x[0], 0 | 1) as usize;
                    self.requests[kind][failed].fetch_add(1, Ordering::Relaxed);
                }
            }
            _ => _ = self.requests[kind][result].fetch_add(1, Ordering::Relaxed),
        }
        if let Some(t) = self.traffic(ident).filter(|_| control) {
            t.requests.fetch_add(1, Ordering::Relaxed);
            match &r {
                Ok((f, _)) => t
                    .sent_bytes
                    .fetch_add(f.body.len() as u64, Ordering::Relaxed),
                Err(e) => {
                    let refused = e.to_string().starts_with("forbidden");
                    t.refused.fetch_add(refused as u64, Ordering::Relaxed)
                }
            };
        }
        r
    }

    /// Serves a request; `kind`: what `KINDS` calls it, for a control request.
    async fn serve(
        self: &Arc<Self>,
        f: Frame,
        ident: Ident,
        body: Option<OwnedSemaphorePermit>,
        out: &Out,
        kind: &mut usize,
    ) -> Result<(Frame, Option<OwnedSemaphorePermit>)> {
        let id = f.req_id;
        let enterprise = self.enterprise;
        if f.kind != Kind::Control {
            edition_serves(f.kind, None, enterprise)?;
            // an ack: a line, whatever was sent
            return Ok((self.serve_write(f, ident).await?, None));
        }
        let c: Control = serde_json::from_slice(&f.body)?;
        // (what `KINDS` calls it)
        *kind = match c {
            Control::Read { .. }
            | Control::ReadCursor { .. }
            | Control::CursorAt { .. }
            | Control::Ends { .. }
            | Control::Position { .. }
            | Control::Latest { .. } => 3,
            Control::Commit { .. } => 4,
            _ => 5,
        };
        // a peer's repair is answered with what is here, whatever the node knows of the
        // classes: it trims by none it has not learnt, and the copies of a tenant's streams
        // must not wait for the control plane to have a leader
        match (&ident, &c) {
            (Ident::Peer(..), Control::FetchLog { .. }) => self.permit(ident, need(&c))?,
            _ => self.allow(ident, need(&c))?,
        }
        edition_serves(Kind::Control, Some(&c), enterprise)?;
        // a stream this node does not hold: one of its nodes answers, and the answer takes
        // its room here as one built here would
        let ext = self.ext();
        if let Some((stream, x)) =
            (on_its_nodes(&c).zip(ext)).filter(|(s, x)| x.passes_on(ident, s))
        {
            let request = f.body;
            drop(body);
            let room = out.room(answer_bound(&c)).await;
            // (applied again, a delete forgets a writer that started in between: an earlier change)
            let once = matches!(c, Control::Delete { .. } | Control::DeleteOwned { .. });
            let answer = x
                .forward(stream.into(), Kind::Control, request, once)
                .await?;
            return Ok((Frame::new(answer.kind, id, answer.body), room));
        }
        // the request is parsed: its bytes are gone, and the answer's room comes first
        drop((f, body));
        let room = out.room(answer_bound(&c)).await;
        Ok((self.serve_control(c, id, ident).await?, room))
    }

    /// An append or a replicate: its ack.
    async fn serve_write(self: &Arc<Self>, f: Frame, ident: Ident) -> Result<Frame> {
        let id = f.req_id;
        match f.kind {
            Kind::Append => {
                let body = f.body.clone();
                let (copies, batch) = decode_append(f.body)?;
                let traffic = self.traffic(ident);
                let reject = |crc| {
                    let ack = Ack {
                        status: AckStatus::Rejected,
                        copies: 0,
                        nodes: 0,
                        crc,
                    };
                    if let Some(t) = traffic {
                        t.refused.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(Frame::new(Kind::Ack, id, ack.encode()))
                };
                // the node's own streams (readers' positions, deletes) are written by the node:
                // `Control::Commit` and `Control::Delete` check what goes into them
                // (and a tenant's audit stream by the leader of the control plane: `drain_audit`)
                let audit = |s: &[u8]| {
                    self.cfg.audit && crate::keys::is_audit(s) && !matches!(ident, Ident::Peer(..))
                };
                if Batch::stream_of(&batch).is_some_and(|s| s.starts_with(b"__") || audit(s)) {
                    return reject(batch_crc(&batch));
                }
                let unknown = |batch: &Bytes| {
                    let ack = Ack {
                        status: AckStatus::Unknown,
                        copies: 0,
                        nodes: 0,
                        crc: batch_crc(batch),
                    };
                    Ok(Frame::new(Kind::Ack, id, ack.encode()))
                };
                // (a tenant's stream on a node that has no copy of the classes yet: asked again)
                let stream = Batch::stream_of(&batch).and_then(|s| std::str::from_utf8(s).ok());
                let ext = self.ext();
                if stream.is_some_and(|s| ext.as_ref().is_some_and(|x| x.class_unknown(s))) {
                    return unknown(&batch);
                }
                // Limitation: a scoped token's batch is parsed twice (here for its stream, then by
                // `append`). One that does not parse is rejected here: its stream cannot be
                // checked, and passed on it would arrive at the stream's node as a peer's
                if let Ident::Scoped(_) | Ident::Key(_) = ident {
                    let Ok(b) = Batch::parse(batch.clone()) else {
                        return reject(batch_crc(&batch));
                    };
                    if let Err(e) = self.allow(ident, Need::Write(&b.id.log.stream)) {
                        tracing::debug!("append refused: {e}");
                        return reject(b.ident);
                    }
                }
                if let Some((crc, why)) = client_refuses(ident, &batch) {
                    tracing::debug!("append refused: {why}");
                    return reject(crc);
                }
                // (after the token's check: it looks at the stream, which loads an idle one)
                #[cfg(feature = "agents")]
                if let Some(why) = self.class_refuses(&batch, crate::store::now_ms()) {
                    tracing::debug!("append refused: {why}");
                    return reject(batch_crc(&batch));
                }
                let len = batch.len() as u64;
                // the token's rate: the append waits its turn, or is refused before any side
                // effect with the answer a client retries (`Unknown`, no copy)
                if let Some((t, (rate, key), x)) =
                    traffic.and_then(|t| Some((t, t.limit.as_ref()?, ext.clone()?)))
                {
                    let Some(wait) = x.admit_rate(key.clone(), *rate, len).await else {
                        t.over_rate.fetch_add(1, Ordering::Relaxed);
                        return unknown(&batch);
                    };
                    t.rate_wait_us.fetch_add(wait / 1000, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_nanos(wait)).await;
                }
                // over its streams' budget with no room to make (`relieve`): a stream that
                // is not in RAM waits, with the answer a client retries
                if self.crowded.load(Ordering::Relaxed)
                    && stream.is_some_and(|s| !self.store.in_ram(s))
                {
                    return unknown(&batch);
                }
                // a stream this node does not hold: one of its nodes accepts the append
                let on = |s: &&str| ext.as_ref().is_some_and(|x| x.passes_on(ident, s));
                let ack = match stream.filter(on).zip(ext) {
                    Some((stream, x)) => {
                        let answer = x.forward(stream.into(), Kind::Append, body, false).await;
                        answer.and_then(|f| parse_frame_ack(&f)).unwrap_or(Ack {
                            status: AckStatus::Unknown,
                            copies: 0,
                            nodes: 0,
                            crc: batch_crc(&batch),
                        })
                    }
                    None => self.append(copies, batch).await,
                };
                if let Some(t) = traffic.filter(|_| ack.is_success()) {
                    t.appends.fetch_add(1, Ordering::Relaxed);
                    t.append_bytes.fetch_add(len, Ordering::Relaxed);
                }
                Ok(Frame::new(Kind::Ack, id, ack.encode()))
            }
            Kind::AppendMany => {
                let appends = decode_append_many(f.body)?;
                // each append as an `Append` of it (the arm above), side by side, every check its
                // own (crates/models/src/append_many.rs, `each_as_append`); the answer goes once
                // each has its outcome (`answer_when_durable`), one that errs answered `Unknown`
                // in its place (`answer_every_batch`: the client reads ack i as append i's; its
                // crc 0: an append that errs may not even hold a batch)
                let acks = appends.into_iter().map(|a| async move {
                    let alone = Box::pin(self.serve_write(Frame::new(Kind::Append, id, a), ident));
                    let ack = alone.await.and_then(|f| Ack::decode(f.body));
                    ack.unwrap_or(Ack {
                        status: AckStatus::Unknown,
                        copies: 0,
                        nodes: 0,
                        crc: 0,
                    })
                });
                let acks = futures::future::join_all(acks).await;
                Ok(Frame::new(Kind::Ack, id, encode_acks(&acks)))
            }
            Kind::Replicate => {
                let Ident::Peer(pid, inc) = ident else {
                    bail!("replicate from non-peer connection")
                };
                let (origin, batch) = decode_replicate(f.body)?;
                let (origin, handoff) = (origin & !HANDOFF, origin & HANDOFF != 0);
                anyhow::ensure!(
                    origin == pid,
                    "replicate origin {origin} != authenticated peer {pid}"
                );
                let x = self.ext().context("this node has no peers")?;
                let ack = x.replicate(batch, !handoff, (pid, inc), None).await;
                Ok(Frame::new(Kind::Ack, id, ack.encode()))
            }
            Kind::ReplicateMany => {
                let Ident::Peer(pid, inc) = ident else {
                    bail!("replicate from non-peer connection")
                };
                // (a hand-off's copy goes alone: its origin's bit is no peer's id here)
                let (origin, batches) = decode_replicate_many(f.body)?;
                anyhow::ensure!(
                    origin == pid,
                    "replicate origin {origin} != authenticated peer {pid}"
                );
                let x = self.ext().context("this node has no peers")?;
                // each batch as a `Replicate` of it, side by side, their writes meeting in a
                // group commit (crates/models/src/replicate_many.rs): each reserves before its
                // first await and `join_all` polls them in order, so a second copy of a batch
                // in the frame finds the first's reservation (`reserve_in_order`); the answer
                // goes once each has its outcome (`answer_when_durable`)
                let acks =
                    (batches.into_iter()).map(|b| x.clone().replicate(b, true, (pid, inc), None));
                let acks = futures::future::join_all(acks).await;
                Ok(Frame::new(Kind::Ack, id, encode_acks(&acks)))
            }
            // `ReplicateMany`'s, each batch with when its origin accepted it, or a
            // hand-off's copy alone (its origin's `HANDOFF` bit)
            Kind::ReplicateTimed => {
                let Ident::Peer(pid, inc) = ident else {
                    bail!("replicate from non-peer connection")
                };
                let (origin, batches) = decode_replicate_timed(f.body)?;
                let (origin, handoff) = (origin & !HANDOFF, origin & HANDOFF != 0);
                anyhow::ensure!(
                    origin == pid,
                    "replicate origin {origin} != authenticated peer {pid}"
                );
                anyhow::ensure!(
                    !handoff || batches.len() == 1,
                    "a hand-off's copy goes alone"
                );
                let x = self.ext().context("this node has no peers")?;
                let acks = (batches.into_iter())
                    // (a time of 0 is none: the batch is accepted here, now, as repair takes it)
                    .map(|(t, b)| {
                        let t = Some(t).filter(|&t| t > 0);
                        x.clone().replicate(b, !handoff, (pid, inc), t)
                    });
                let acks = futures::future::join_all(acks).await;
                Ok(Frame::new(Kind::Ack, id, encode_acks(&acks)))
            }
            Kind::Raft => {
                let Ident::Peer(pid, _) = ident else {
                    bail!("a message of the control plane from a non-peer connection")
                };
                let x = self.ext().context("this node keeps no control plane")?;
                Ok(Frame::new(Kind::Raft, id, x.raft(pid, f.body).await?))
            }
            Kind::HashOnly => bail!(HASH_ONLY_REMOVED),
            k => bail!("unexpected frame {k:?}"),
        }
    }

    /// Answers a control request `serve` has allowed.
    async fn serve_control(self: &Arc<Self>, c: Control, id: u64, ident: Ident) -> Result<Frame> {
        // a peer passed it on, and by this node's list the stream is not its own (the two
        // lists differ): an answer from here would say the stream is empty. What a peer asks
        // on its own account is answered with what is here: repair's fetches, and where the
        // stream ends (a delete counts its writers)
        let own = matches!(c, Control::FetchLog { .. } | Control::CursorAt { .. });
        if let Some(stream) = on_its_nodes(&c).filter(|s| !own && !self.holds(s)) {
            bail!("stream {stream:?} is not this node's by its list of nodes");
        }
        if let Control::Fetch { ids } = &c {
            let mut out = BytesMut::new();
            let streams: HashSet<&str> = ids.iter().map(|i| i.log.stream.as_str()).collect();
            for stream in streams {
                self.expire(stream, crate::store::now_ms());
            }
            for bid in ids {
                // (one that does not read is an error, not one this node lacks)
                if let Some(b) = self.store.try_get(bid).map_err(anyhow::Error::msg)? {
                    // (an owner log's batch is fetched as far as it is read, `owner_end`; a peer
                    // fetches what it holds, to yield, restore or scrub)
                    let peer = matches!(ident, Ident::Peer(..));
                    if !peer && b.end_seq() > self.owner_end(&b.id.log) {
                        continue;
                    }
                    if out.len() + b.bytes.len() > MAX_FRAME_BYTES - 1024 {
                        break;
                    }
                    out.put_u32_le(b.bytes.len() as u32);
                    out.put_slice(&b.bytes);
                }
            }
            return Ok(Frame::new(Kind::Batches, id, out.freeze()));
        }
        if let Control::FetchLog {
            log,
            from_seq,
            max_bytes,
            times,
        } = &c
        {
            let max = (*max_bytes as usize).min(MAX_FRAME_BYTES / 2);
            let mut out = BytesMut::new();
            self.expire(&log.stream, crate::store::now_ms());
            let batches =
                (self.store).log_batches_below(log, *from_seq, max, icecore_storage::Lsn::MAX);
            let batches = batches.map_err(anyhow::Error::msg)?;
            for (b, _) in &batches {
                out.put_u32_le(b.len() as u32);
                out.put_slice(b);
            }
            // (a repair that asked: when each was accepted, which it logs it with)
            if *times {
                let ts: Vec<u64> = (batches.iter())
                    .map(|(_, lsn)| self.store.time_at(*lsn).unwrap_or(0))
                    .collect();
                let body = encode_timed_batches(&ts, &out);
                return Ok(Frame::new(Kind::TimedBatches, id, body));
            }
            return Ok(Frame::new(Kind::Batches, id, out.freeze()));
        }
        #[cfg(feature = "agents")]
        if let Control::ReadEvent { log, seq } = &c {
            anyhow::ensure!(
                *seq < self.owner_end(log),
                "{log:?} seq {seq} is not read here yet: its owner has not said it is acknowledged"
            );
            // what the node trimmed of a tier log is in the object store: the event's arena
            // is read from there on
            // (from the node first: an event it holds whole asks the store nothing, and
            // reads with the store away; `read_event` answers an event only if the node
            // holds it from its arena's start)
            let tier = self.uploader.is_some() && self.tier_class(&log.stream);
            let read = match self.read_event(log, *seq, None) {
                Ok(Ok(event)) => Ok(event),
                warm if !tier => warm?,
                _ => {
                    let cold = self.tier_pack(log).await?;
                    self.read_event(log, *seq, cold.as_ref())?
                }
            };
            return Ok(match read {
                Ok(event) => Frame::new(Kind::Batches, id, event.into()),
                Err(gone) => {
                    let none = serde_json::to_vec(&ControlResp::Event { gone })?;
                    Frame::new(Kind::ControlResp, id, none.into())
                }
            });
        }
        if let Control::ReadCursor {
            stream,
            cursor,
            max_bytes,
            times,
        } = &c
        {
            cursor_fits(cursor)?;
            let mut cursor = crate::store::cursor_from_wire(cursor.clone(), stream);
            self.owner_starts(stream, &mut cursor);
            let max = (*max_bytes as usize).min(MAX_FRAME_BYTES / 2);
            self.expire(stream, crate::store::now_ms());
            // (an owner log is read as far as its owner said, by one look: `owner_ends`)
            let end = self.owner_ends(stream);
            // (with when this node logged each, its record's time: 0 for a pack's)
            let untimed = |bs: Vec<Bytes>| bs.into_iter().map(|b| (b, 0)).collect::<Vec<_>>();
            let mut batches = match self.read_cursor_cold(stream, &cursor, max).await? {
                Some((.., cold)) => untimed(cold),
                None => {
                    (self.store.read_logs_timed(stream, &cursor, max, None, &end))
                        .map_err(anyhow::Error::msg)?
                        .0
                }
            };
            let mut out = BytesMut::new();
            // (the reader's cursor is its own, moved by what it is sent: one held back is
            // asked for again until it is read)
            batches.retain(|(b, _)| Self::is_readable(b, &end));
            for (b, _) in &batches {
                out.put_u32_le(b.len() as u32);
                out.put_slice(b);
            }
            self.count(stream, |c| c.read_bytes += out.len() as u64);
            // (a reader that asked: when this node took each, its dedup window's time)
            if *times {
                let ts: Vec<u64> = batches.iter().map(|x| x.1).collect();
                let body = encode_timed_batches(&ts, &out);
                return Ok(Frame::new(Kind::TimedBatches, id, body));
            }
            return Ok(Frame::new(Kind::Batches, id, out.freeze()));
        }
        let read = match &c {
            Control::Read { stream, .. } => Some(stream.clone()),
            _ => None,
        };
        if let Control::Inventory { format, .. } = c {
            // (0: a node before the binary format, which read JSON)
            ensure!(
                format == INVENTORY_FORMAT,
                "an inventory asked for in format {format}: this node answers in format \
                 {INVENTORY_FORMAT}"
            );
        }
        let resp = Bytes::from(self.control(c, ident).await?.encode()?);
        if let Some(stream) = read {
            self.count(&stream, |c| c.read_bytes += resp.len() as u64);
        }
        Ok(Frame::new(Kind::ControlResp, id, resp))
    }

    pub async fn control(self: &Arc<Self>, c: Control, ident: Ident) -> Result<ControlResp> {
        Ok(match c {
            Control::Status => ControlResp::Status(self.status()),
            Control::Read {
                stream,
                from_time_us,
                limit,
            } => {
                self.expire(&stream, crate::store::now_ms());
                // (an owner log's events as far as it is read, taking none of the limit past
                // that, and its coverage no further, by one look)
                let end = self.owner_ends(&stream);
                let keep = |e: &Event| {
                    let log = LogId {
                        stream: e.stream.clone(),
                        writer: e.writer.clone(),
                        epoch: e.epoch,
                    };
                    e.seq < end(&log)
                };
                let (events, mut coverage) = (self.store)
                    .read_kept(&stream, from_time_us, limit.min(10_000) as usize, &keep)
                    .map_err(|e| anyhow!(e))?;
                for f in &mut coverage {
                    let end = end(&f.log);
                    (f.contiguous, f.high) = (f.contiguous.min(end), f.high.min(end));
                }
                ControlResp::Read { events, coverage }
            }
            Control::Scrub => {
                let (checked, damaged, restored, errors) = self.scrub().await?;
                ControlResp::Scrub {
                    checked,
                    damaged,
                    restored,
                    errors,
                }
            }
            Control::Streams {
                prefix,
                after,
                limit,
                local,
            } => {
                let (names, more) = self.streams(&prefix, &after, limit, local).await?;
                ControlResp::Streams { names, more }
            }
            c @ (Control::Repair
            | Control::Tenant { .. }
            | Control::Tenants
            | Control::Admit { .. }
            | Control::Placement
            | Control::Place { .. }
            | Control::Lacks { .. }
            | Control::Inventory { .. }) => {
                let x = self
                    .ext()
                    .context("an Enterprise request: this node is one node")?;
                return x.control(c, ident).await;
            }
            // (a cluster's node answers for a stream it holds: `Node::owned_control`)
            c @ (Control::Promise { .. } | Control::Own { .. } | Control::Owned { .. }) => {
                match self.ext() {
                    Some(x) => return x.control(c, ident).await,
                    None => self.owned_control(c).await?,
                }
            }
            c @ (Control::Scope { .. } | Control::ScopeOf { .. } | Control::Nodes { .. })
                if self.ext().is_some() =>
            {
                return self.ext().expect("a cluster").control(c, ident).await;
            }
            // (one node: it keeps no control plane, so it takes no key, and holds every stream)
            Control::Scope { .. } | Control::ScopeOf { .. } => ControlResp::Scope { scope: None },
            Control::Nodes { .. } => ControlResp::Nodes {
                nodes: vec![Member {
                    id: self.cfg.id,
                    domain: self.cfg.domain.clone(),
                    addr: String::new(),
                }],
                dedup: self.dedup_window(),
            },
            Control::Stored { prefix } => {
                let age = |n: &str| self.class(n)?.1.retention_ms;
                let (streams, bytes) = self.store.stored(&prefix, age, crate::store::now_ms())?;
                ControlResp::Stored { streams, bytes }
            }
            Control::Fetch { .. } | Control::ReadCursor { .. } | Control::FetchLog { .. } => {
                unreachable!()
            }
            #[cfg(feature = "agents")]
            Control::ReadEvent { .. } => unreachable!(),
            Control::Ends { stream } => {
                let (ends, newest) = self.store.ends(&stream)?;
                ControlResp::Ends {
                    ends: (ends.into_iter())
                        .map(|(l, (trimmed, end))| (l.writer, l.epoch, trimmed, end))
                        .collect(),
                    newest: newest.into_iter().collect(),
                }
            }
            Control::CursorAt { stream, time_ms } => {
                self.expire(&stream, crate::store::now_ms());
                let c = self.store.cursor_at(&stream, time_ms);
                ControlResp::Cursor {
                    cursor: Some(crate::store::cursor_to_wire(&c, &stream)),
                }
            }
            Control::Commit {
                group,
                stream,
                cursor,
            } => {
                // (a position no read would take is refused now, not by every read after)
                cursor_fits(&cursor)?;
                // a commit is durable, replicated and kept in RAM, and a token that may only
                // read can make one: it names only writer logs its stream has here, so it
                // holds no more than the stream's writers put there
                if let Ident::Scoped(_) | Ident::Key(_) = ident {
                    // (positions are on every node, so any node takes the commit; the
                    // stream's writers are known to its nodes)
                    let has: HashSet<(String, u64)> = if self.holds(&stream) {
                        (self.store.frontiers(Some(&stream)).into_iter())
                            .map(|f| (f.log.writer, f.log.epoch))
                            .collect()
                    } else {
                        let end = Control::CursorAt {
                            stream: stream.clone(),
                            time_ms: u64::MAX,
                        };
                        let body = Bytes::from(serde_json::to_vec(&end)?);
                        let x = self.ext().context("a stream of no node")?;
                        let f = x
                            .forward(stream.clone(), Kind::Control, body, false)
                            .await?;
                        let end: ControlResp = serde_json::from_slice(&f.body)?;
                        let end = end.cursor().unwrap_or_default();
                        end.into_iter().map(|(w, e, _)| (w, e)).collect()
                    };
                    names_its_writers(&stream, &cursor, &has)?;
                }
                self.commit_position(
                    &group,
                    &stream,
                    &crate::store::cursor_from_wire(cursor, &stream),
                )
                .await?;
                ControlResp::Committed
            }
            Control::Position { group, stream } => ControlResp::Cursor {
                cursor: self
                    .position(&group, &stream)
                    .map(|c| crate::store::cursor_to_wire(&c, &stream)),
            },
            Control::Floor { stream } => ControlResp::Deleted {
                epoch: self.store.floor(&stream),
            },
            Control::Delete { stream } => {
                if let Some(x) = self.ext() {
                    return x.control(Control::Delete { stream }, ident).await;
                }
                ControlResp::Deleted {
                    epoch: self.delete_stream(&stream).await?,
                }
            }
            Control::DeleteOwned { stream, epoch } => {
                if let Some(x) = self.ext() {
                    return x
                        .control(Control::DeleteOwned { stream, epoch }, ident)
                        .await;
                }
                ControlResp::Deleted {
                    epoch: self.delete_owned(&stream, epoch).await?,
                }
            }
            Control::Latest { stream } => {
                let (entries, order) =
                    (self.compact.lock().get(&stream)).map_or_else(Default::default, |m| {
                        m.iter()
                            .map(|(k, (o, _, p))| ((k.clone(), p.to_vec()), o.clone()))
                            .unzip()
                    });
                let floor = self.store.floor(&stream);
                ControlResp::Latest {
                    entries,
                    order,
                    floor,
                }
            }
        })
    }

    /// A client batch: if it is new, drops its duplicate events and queues it to the log, both
    /// under the dedup lock (ids are claimed in log order). Returns the batch to store and
    /// replicate, and its queued write; `None` leaves it to `store_local` (a retry, a conflict).
    pub fn begin_local(&self, batch: Batch) -> Result<(Batch, Option<Queued>)> {
        let mut g = self.dedup.lock();
        if !matches!(self.store.reserve_fenced(&batch), Reserve::New) {
            return Ok((batch, None)); // reserve only peeked: store_local reserves again
        }
        let mut batch = batch;
        let mut claimed = false;
        let compacted = self.compact.lock().contains_key(&batch.id.log.stream);
        if let Some(d) = g.as_mut().filter(|_| !compacted) {
            let ds = digests(&batch);
            if !ds.is_empty() {
                let hs: Vec<u64> = ds.iter().map(|&(_, h)| h).collect();
                let mut dup = vec![];
                d.check(&batch.id.log.stream, &hs, now_s(), &mut dup);
                claimed = dup.contains(&false);
                if dup.contains(&true) {
                    let n = dup.iter().filter(|&&x| x).count();
                    let mut drop = vec![false; batch.count as usize];
                    for (&(i, _), &x) in ds.iter().zip(&dup) {
                        drop[i] = x;
                    }
                    let (ident, accept) = (batch.id.clone(), batch.accept_ms);
                    batch = Batch::parse(batch.without(&drop)?)?;
                    batch.accept_ms = accept;
                    debug_assert_eq!(batch.id, ident);
                    self.dedup_dropped.fetch_add(n as u64, Ordering::Relaxed);
                    self.count(&batch.id.log.stream, |c| c.dedup_dropped += n as u64);
                }
            }
        }
        match self.wal.submit(batch.clone()) {
            Ok(rx) => Ok((batch, Some(Queued { rx, claimed }))),
            Err(e) => {
                self.store.mark_failed(&batch.id);
                if claimed {
                    self.wal.fatal.store(true, Ordering::Release);
                }
                Err(e)
            }
        }
    }

    /// Waits for `begin_local`'s write, or stores the batch the ordinary way.
    pub async fn finish_local(&self, batch: &Batch, submitted: Option<Queued>) -> Result<Local> {
        let Some(Queued { rx, claimed }) = submitted else {
            return self.store_local(batch, true).await;
        };
        match Wal::durable(rx).await {
            Ok(lsn) => {
                self.durable(batch, lsn);
                Ok(Local::Stored)
            }
            Err(e) => {
                self.store.mark_failed(&batch.id);
                if claimed {
                    // its ids stay claimed in the index: fence, and recover the index from the log
                    self.wal.fatal.store(true, Ordering::Release);
                }
                Err(e)
            }
        }
    }

    /// Whether no segment of this node's log holds `batch` (`Wal::fits`) and the node does not
    /// hold it already, from when its segments were larger: a byte-identical retry is a
    /// duplicate whatever `segment_size` is now.
    pub fn too_large(&self, batch: &Batch) -> bool {
        !self.wal.fits(batch) && !self.store.has(&batch.id, batch.ident)
    }

    /// `fenced`: a client's batch or a peer's replication of one, not repair's (`Store::
    /// reserve_fenced`).
    pub async fn store_local(&self, batch: &Batch, fenced: bool) -> Result<Local> {
        let stored = self.store_unexpired(batch, fenced).await?;
        Ok(stored.unwrap_or_else(Local::Expired))
    }

    /// `store_local`, with what it refuses told apart: `Err` is a batch below what the
    /// node has trimmed or deleted of its log (to an append and a repair `Local::Expired`;
    /// to a restore what the cluster had dropped).
    pub async fn store_unexpired(
        &self,
        batch: &Batch,
        fenced: bool,
    ) -> Result<Result<Local, String>> {
        loop {
            let reserved = match fenced {
                true => self.store.reserve_fenced(batch),
                false => self.store.reserve(batch),
            };
            match reserved {
                Reserve::New => {
                    return match self.wal.append(batch.clone()).await {
                        Ok(lsn) => {
                            self.durable(batch, lsn);
                            Ok(Ok(Local::Stored))
                        }
                        Err(e) => {
                            self.store.mark_failed(&batch.id);
                            Err(e)
                        }
                    };
                }
                Reserve::Duplicate(mut rx) => loop {
                    let s = *rx.borrow_and_update();
                    match s {
                        State::Durable => return Ok(Ok(Local::Duplicate)),
                        State::Failed => break, // the earlier attempt failed: try again
                        State::Pending => {
                            if rx.changed().await.is_err() {
                                break;
                            }
                        }
                    }
                },
                Reserve::Conflict(e) => return Ok(Ok(Local::Conflict(e))),
                Reserve::Closed(e) => return Ok(Ok(Local::Closed(e))),
                Reserve::Error(e) => bail!(e),
                Reserve::Expired => {
                    return Ok(Err(format!(
                        "{:?} seq {} is below the retention floor",
                        batch.id.log, batch.id.first_seq
                    )));
                }
            }
        }
    }
}

impl LocalNode {
    /// An owner's requests (`Control::Promise`, `Own`, `Owned`), on this node's copy of the
    /// stream alone: an owner asks each of the stream's nodes itself (a cluster's node checks
    /// it is one of them first: `Node::owned_control`).
    pub async fn owned_control(&self, c: Control) -> Result<ControlResp> {
        let (Control::Promise { stream, .. }
        | Control::Own { stream, .. }
        | Control::Owned { stream }) = &c
        else {
            bail!("not an owner's request")
        };
        let stream = stream.clone();
        let own = matches!(c, Control::Own { .. });
        // a class whose retention cuts by its own path keeps neither an owner's numbering nor
        // its checkpoint (`Store::keep` is `trim_stream`'s and `cut`'s alone): no owner there
        let other = |c: &StreamConfig| c.tier || c.extents || c.compacted;
        if !matches!(c, Control::Owned { .. }) && self.class(&stream).is_some_and(|c| other(&c.1)) {
            bail!("forbidden: an owned stream cannot be of a pack, extents or compacted class");
        }
        // (the delete's floor: owned::Copy, rule delete_refuses)
        let floor = self.store.floor(&stream);
        let answer = match c {
            Control::Promise { epoch, .. } => {
                let (owned, s) = (self.owned.clone(), stream.clone());
                blocking(move || owned.promise(&s, epoch, floor)).await??
            }
            Control::Own {
                epoch,
                log,
                batch,
                acked,
                gone,
                ckpt,
                ..
            } => {
                let write_mark = batch.is_none();
                // (a gone point only with no batch: a catch-up's word, `Owner::sync`; taken
                // with the log in one write, `Copy::go`, before anything says it)
                let told_gone = if write_mark { gone } else { 0 };
                let (owned, store, s) = (self.owned.clone(), self.store.clone(), stream.clone());
                let accept = move |wait| {
                    // (a checkpoint only where this node's retention left it, as this request
                    // leaves it, and pinned in the same look: model rule `ckpt_held`)
                    let still = |k| k >= gone;
                    let keeps = |k| still(k) && pin(&store, &s, &log, k);
                    // retention keeps what the copy took, in the order the copies were stored
                    // (a pin above it let go)
                    let kept = |k| store.keep(&s, k);
                    let told = (&log[..], acked, ckpt, told_gone);
                    owned.accept(
                        &s,
                        epoch,
                        told,
                        floor,
                        write_mark,
                        (still, keeps),
                        kept,
                        wait,
                    )
                };
                // (here if it stores nothing, as most requests; else its write, and fsync, on a
                // blocking thread: a slow disk holds no worker, an earlier change's current-thread runtime
                // least of all)
                let accepted = match accept(false)? {
                    Some(r) => r,
                    None => blocking(move || accept(true)).await??.expect("waited"),
                };
                let gone = told_gone;
                match accepted {
                    Ok(copy) => {
                        self.acked(&stream, &copy.log, copy.acked);
                        match batch {
                            None if gone > 0 => {
                                // (the store's view of it, after the copy holds it on disk:
                                // `held_copy` counts from `Copy::gone` either way)
                                self.gone_below(&stream, &copy, gone);
                                Ok(copy)
                            }
                            Some(b) => self
                                .own_batch(&stream, &copy, b.into())
                                .await?
                                .map(|()| copy),
                            None => Ok(copy),
                        }
                    }
                    r => r,
                }
            }
            _ => Ok(self.owned.get(&stream)?),
        };
        let copy = match &answer {
            Ok(c) => c.clone(),
            Err(_) => self.owned.get(&stream)?,
        };
        let held = self.held_copy(&stream, &copy);
        // (the runs it holds to, model rule `rank_held`: an owner of any release that ranks a
        // copy by its last run, at a takeover or a fork's look, ranks it as `best` does; an
        // owner's request, whose catch-up goes by `held`, the runs whole)
        let log = match own {
            true => copy.log,
            false => copy.runs_held(held),
        };
        Ok(ControlResp::Copy {
            held,
            fence: copy.fence,
            log,
            refused: answer.err(),
            ckpt: copy.ckpt,
        })
    }

    /// The owner of `log` says `acked` of it is acknowledged: kept, the mark carried over from
    /// the log before where `log` holds what it covered (`owned::carry`; for the same log the
    /// larger: a tell may come after the next request), and the stream's feeds woken if it
    /// grew.
    fn acked(&self, stream: &str, log: &[(u64, u64)], acked: u64) {
        // (under one lock: two requests at once never move the mark back)
        let grew = {
            let mut c = self.committed.lock();
            let old = c.entry(stream.into()).or_default();
            let mark = crate::owned::carry(&old.0, old.1, log, acked);
            let grew = mark > old.1;
            *old = (log.to_vec(), mark);
            grew
        };
        // (a new log alone frees nothing: a new owner's run starts at or past the mark)
        if grew {
            self.store.fire_feeds(stream);
        }
    }

    /// The runs an owned stream's owner last wrote with and its mark (`committed`: every
    /// record's from the node's start, and each request's since). None: not an owned stream
    /// here.
    fn mark_of(&self, stream: &str) -> Option<Committed> {
        self.committed.lock().get(stream).cloned()
    }

    /// Where readers stop in each log of `stream`, as of now (`owner_end`): one look, so that a
    /// read takes all it reads of the stream by one mark, never two (a takeover or a mark
    /// moved between two looks skipped or doubled events: an earlier change's review, finding 4).
    pub fn owner_ends(&self, stream: &str) -> impl Fn(&LogId) -> u64 + use<> {
        let (log, acked) = self.mark_of(stream).unwrap_or_default();
        let copy = crate::owned::Copy {
            log,
            ..Default::default()
        };
        // (a log below the stream's delete floor is not read anyway: the store forgot it)
        move |l: &LogId| match l.writer == OWNER {
            false => u64::MAX,
            true => copy.visible_end(l.epoch, acked),
        }
    }

    /// Where readers stop in `log` (F1-1, model rule `reads_committed`): a writer's log is
    /// read to its end; an owner log of an owned stream only to the end of its run on the
    /// runs its owner last wrote with, and no further than that owner said is acknowledged
    /// (`owned::Copy::visible_end`). A superseded owner's batches past where a newer owner's
    /// run starts are never read, nor any batch a majority may not hold.
    pub fn owner_end(&self, log: &LogId) -> u64 {
        if log.writer != OWNER {
            return u64::MAX;
        }
        self.owner_ends(&log.stream)(log)
    }

    /// `cursor` at least at the start of each owner log on its stream's runs: an owner log
    /// starts where its owner took over, and a cursor read waits at a gap it would see from 0
    /// to there (a writer's log starts at 0).
    fn owner_starts(&self, stream: &str, cursor: &mut crate::store::Cursor) {
        for (epoch, start) in self.mark_of(stream).unwrap_or_default().0 {
            let log = LogId {
                stream: stream.into(),
                writer: OWNER.into(),
                epoch,
            };
            let at = cursor.entry(log).or_insert(0);
            *at = (*at).max(start);
        }
    }

    /// `batches` without those of owner logs readers do not read yet by `end` (`owner_ends`):
    /// of each owner log, the batches past its end.
    fn readable(batches: Vec<Bytes>, end: &dyn Fn(&LogId) -> u64) -> Vec<Bytes> {
        (batches.into_iter())
            .filter(|b| Self::is_readable(b, end))
            .collect()
    }

    fn is_readable(b: &Bytes, end: &dyn Fn(&LogId) -> u64) -> bool {
        Batch::writer_of(b) != Some(OWNER.as_bytes())
            || Batch::parse(b.clone()).is_ok_and(|x| x.end_seq() <= end(&x.id.log))
    }

    /// Stores an owner's batch on this node alone, unfenced (an owner hands over the batches
    /// of older owners' logs it took, below what their writer has here). Malformed: not a
    /// batch of the owner log `copy`'s log names at its sequence numbers.
    async fn own_batch(
        &self,
        stream: &str,
        copy: &crate::owned::Copy,
        b: Bytes,
    ) -> Result<Result<(), Refused>> {
        let Ok(batch) = Batch::parse(b) else {
            return Ok(Err(Refused::Malformed));
        };
        let (log, first) = (&batch.id.log, batch.id.first_seq);
        let run_end = (copy.log.iter())
            .find(|r| r.1 > first)
            .map_or(u64::MAX, |r| r.1);
        let ours = log.stream == stream
            && log.writer == OWNER
            && copy.epoch_at(first) == Some(log.epoch)
            && batch.end_seq() <= run_end;
        if !ours || self.too_large(&batch) {
            return Ok(Err(Refused::Malformed));
        }
        match self.store_local(&batch, false).await? {
            Local::Stored | Local::Duplicate => Ok(Ok(())),
            // (another batch there: not one of the log's owner, or below a trim; `Closed` is
            // only a fenced store's)
            Local::Conflict(_) | Local::Expired(_) | Local::Closed(_) => {
                Ok(Err(Refused::Malformed))
            }
        }
    }

    /// The owner's source took the copy's log below `gone` by retention (model
    /// `skip_trimmed`): what this node lacks of each run's owner log below it is gone here
    /// too (`Store::gone_below`), and how far it holds the log is counted afresh.
    fn gone_below(&self, stream: &str, copy: &crate::owned::Copy, gone: u64) {
        for (i, &(epoch, start)) in copy.log.iter().enumerate() {
            let end = copy.log.get(i + 1).map_or(u64::MAX, |r| r.1);
            if start < gone {
                let log = LogId {
                    stream: stream.into(),
                    writer: OWNER.into(),
                    epoch,
                };
                self.store.gone_below(&log, end.min(gone));
            }
        }
        self.held.lock().remove(stream);
    }

    /// How far this node holds the copy's log without a gap (`owned::Copy::held`), from where
    /// it last found the same log held. Limitation: an index read a batch from there.
    fn held_copy(&self, stream: &str, copy: &crate::owned::Copy) -> u64 {
        let mut known = self.held.lock();
        // a log that names a deleted owner log holds nothing (its batches are forgotten)
        let floor = self.store.floor(stream);
        if copy.log.iter().any(|r| r.0 < floor) {
            known.remove(stream);
            return 0;
        }
        // (what retention took of the log is held: an owner numbers on past it, F1-2; up to
        // each owner log's contiguous end, not its trim, below which a batch the node never
        // held may lie; asked once a log, as retention takes no more than what is held)
        // (and what the copy holds as gone, on disk with it: model rule `gone_durable`)
        let from = match known.get(stream) {
            Some((known, at)) if known.log == copy.log => (*at).max(copy.gone),
            _ => copy.gone.max(copy.trimmed_to(|epoch| {
                let log = LogId {
                    stream: stream.into(),
                    writer: OWNER.into(),
                    epoch,
                };
                self.store.frontier(&log).contiguous
            })),
        };
        let held = copy.held(from, |epoch, seq| {
            let log = LogId {
                stream: stream.into(),
                writer: OWNER.into(),
                epoch,
            };
            let ids = self.store.ids(&log, seq, 1).ok()?;
            ids.first().filter(|x| x.0 == seq).map(|x| seq + x.1 as u64)
        });
        known.insert(stream.into(), (copy.clone(), held));
        held
    }
}

impl LocalNode {
    /// Accepts a batch, acknowledged at `copies` (`icecore_append_seconds` times it): the
    /// cluster's append, else this node's copy, which is all there is (`copies` 1).
    pub async fn append(self: &Arc<Self>, copies: u8, bytes: Bytes) -> Ack {
        // an owner log takes a batch only through its owner's fence (`Control::Own`), in
        // either edition
        if Batch::writer_of(&bytes) == Some(OWNER.as_bytes()) {
            return Ack {
                status: AckStatus::Rejected,
                copies: 0,
                nodes: 0,
                crc: batch_crc(&bytes),
            };
        }
        if let Some(x) = self.ext() {
            return x.append(copies, bytes).await;
        }
        let t = crate::clock::now();
        let (ack, dup) = self.append_here(copies, bytes).await;
        self.appended(&ack, dup, t);
        ack
    }

    /// An append's answer, timed from `t` (`icecore_append_seconds`).
    pub fn appended(&self, ack: &Ack, dup: bool, t: Instant) {
        let outcome = match ack.status {
            AckStatus::Ok if !dup => 0,
            AckStatus::Ok | AckStatus::Duplicate => 1,
            AckStatus::Rejected | AckStatus::Conflict => 2,
            AckStatus::Unknown => 3,
        };
        self.append_seconds[outcome].observe_since(t);
    }

    /// One node's append: the batch logged here (`begin_local`, then `finish_local`), and
    /// whether the node held it already. A cluster's append runs the same pair beside the
    /// peers' copies (`Node::append_timed`).
    async fn append_here(&self, copies: u8, bytes: Bytes) -> (Ack, bool) {
        let crc = if bytes.len() >= 4 {
            batch_crc(&bytes)
        } else {
            0
        };
        let reject = Ack {
            status: AckStatus::Rejected,
            copies: 0,
            nodes: 0,
            crc,
        };
        let _permit = self.inflight.acquire().await; // (never closed)
        let Ok(batch) = Batch::parse(bytes) else {
            return (reject, false);
        };
        if copies != 1 || self.too_large(&batch) {
            return (reject, false); // cannot possibly satisfy: no side effects yet
        }
        let unknown = Ack {
            status: AckStatus::Unknown,
            ..reject
        };
        let (batch, submitted) = match self.begin_local(batch) {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                return (unknown, false);
            }
        };
        match self.finish_local(&batch, submitted).await {
            Ok(l @ (Local::Stored | Local::Duplicate)) => {
                if let Local::Stored = l {
                    self.count(&batch.id.log.stream, |c| {
                        c.appended_events += batch.kept();
                        c.appended_bytes += batch.bytes.len() as u64;
                    });
                }
                let ack = Ack {
                    status: AckStatus::Ok,
                    copies: 1,
                    nodes: 1 << self.cfg.id,
                    crc,
                };
                (ack, matches!(l, Local::Duplicate))
            }
            Ok(Local::Closed(e)) => {
                tracing::debug!("append refused: {e}");
                (reject, false)
            }
            Ok(Local::Conflict(e) | Local::Expired(e)) => {
                tracing::debug!("append refused: {e}");
                let conflict = Ack {
                    status: AckStatus::Conflict,
                    ..reject
                };
                (conflict, false)
            }
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                (unknown, false)
            }
        }
    }
}

impl LocalNode {
    /// Counts towards a stream's series, under its config key (its name, or its class): a
    /// class is one series however many streams it has, and so are the streams no config
    /// covers (`*`, as a class of every stream would be). The node's own keep their names.
    pub fn count(&self, stream: &str, f: impl FnOnce(&mut StreamCounts)) {
        let key = match self.cfg.stream(stream) {
            Some((k, _)) => k,
            None if stream.starts_with("__") => stream,
            None => "*",
        };
        let mut g = self.per_stream.lock();
        match g.get_mut(key) {
            Some(c) => f(c),
            None => f(g.entry(key.to_string()).or_default()),
        }
    }
}

impl LocalNode {
    /// Logs `theirs` in place of the batch this node holds under its identity (other bytes over
    /// the same range). A restore does so too, for the bytes an archived log held last
    /// (`Archive::settle`).
    pub async fn replace_with(&self, theirs: &Batch) -> Result<()> {
        let _g = self.clean.lock().await;
        anyhow::ensure!(
            self.store.replaceable(theirs),
            "the majority's batch has another range"
        );
        let lsn = self.wal.append_replacing(theirs.clone()).await?;
        self.store.replace(theirs, lsn);
        if let Some(x) = self.ext() {
            x.replaced(&theirs.id.log, theirs.id.first_seq);
        }
        Ok(())
    }

    /// An operator's scrub (`Control::Scrub`; spec/README.md, "A scrub of what a node
    /// holds"): rereads from the disk every batch this node holds, and restores each that does
    /// not read from a peer (the Scrub model: Scrub, Restore). How many it reread, how many did not
    /// read, how many it restored, and why each other one was not.
    pub async fn scrub(self: &Arc<Self>) -> Result<(u64, u64, u64, Vec<String>)> {
        let node = self.clone();
        // (a read a batch, of the whole log: not on the runtime's threads)
        let (checked, damaged) = blocking(move || node.damaged()).await??;
        let (mut restored, mut errors) = (0, vec![]);
        for (id, lsn) in &damaged {
            tracing::warn!("scrub: {id:?} does not read from this node's disk");
            let restore = match self.ext() {
                Some(x) => x.restore(id.clone(), *lsn).await,
                None => Err(anyhow!("no peer holds the bytes this node acknowledged")),
            };
            match restore {
                Ok(()) => {
                    restored += 1;
                    tracing::warn!("scrub: {id:?} restored from a peer");
                }
                Err(e) => errors.push(format!("{id:?}: {e:#}")),
            }
        }
        Ok((checked, damaged.len() as u64, restored, errors))
    }

    /// The batches this node holds whose records do not read from its disk, whatever its tail
    /// cache holds, and how many it reread. Only what the store still serves: a record a
    /// restore, a copy or retention has taken the place of is not looked at.
    fn damaged(&self) -> Result<(u64, Vec<(BatchId, u64)>)> {
        let r = &self.wal.reader;
        let (mut checked, mut out, mut from) = (0, vec![], r.first_lsn());
        // Limitation: one read a batch; read a segment's run at a time if scrubs take too long
        // (to the log's end, where its index has no more entries)
        loop {
            let es = r.entries(from, 1 << 12)?;
            let Some(last) = es.last() else { break };
            from = last.lsn + 1;
            for e in es.iter().filter(|e| self.store.retains(e.lsn, &e.meta)) {
                checked += 1;
                if r.read_disk(e.lsn).is_err() {
                    let (log, _) = decode_record_key(&e.meta.key)?;
                    let first_seq = e.meta.first_seq;
                    out.push((BatchId { log, first_seq }, e.lsn));
                }
            }
        }
        Ok((checked, out))
    }
}

impl LocalNode {
    /// Logs a peer's copy (`theirs`) in place of the batch's copy here (at `lsn`), which does
    /// not read, if they are the bytes this node acknowledged (the Scrub model, Restore:
    /// `same_ident`); false if they are not.
    pub async fn restore_with(&self, lsn: u64, theirs: Batch) -> Result<bool> {
        if !self.store.restorable(&theirs) {
            return Ok(false);
        }
        let _g = self.clean.lock().await;
        // (retention may have forgotten it meanwhile)
        anyhow::ensure!(self.store.restorable(&theirs), "no longer held here");
        // a damaged record of the active segment, anything logged after it, stops the
        // log's recovery at the next start: sealed first (`seal_before_restore`)
        let sealed = |r: &icecore_storage::Reader| {
            (r.sealed().iter()).any(|&(base, end)| base <= lsn && lsn < end)
        };
        if !sealed(&self.wal.reader) {
            self.wal.seal().await?;
            anyhow::ensure!(
                sealed(&self.wal.reader),
                "in the active segment, which cannot be sealed now (no spare segment \
                 ready): scrub again"
            );
        }
        let lsn = self.wal.append_replacing(theirs.clone()).await?;
        self.store.replace(&theirs, lsn);
        Ok(true)
    }
}

/// Bytes on disk under `path`, as `du` counts them (allocated blocks, directories too).
pub fn du(path: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    let Ok(m) = std::fs::symlink_metadata(path) else {
        return 0; // (gone since it was listed: a spare renamed)
    };
    let mut n = m.blocks() * 512;
    if m.is_dir()
        && let Ok(entries) = std::fs::read_dir(path)
    {
        n += entries.flatten().map(|e| du(&e.path())).sum::<u64>();
    }
    n
}

/// The volume under `path`: its bytes free to an unprivileged writer, and its size (`df`).
pub fn volume(path: &std::path::Path) -> Option<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    let p = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: statvfs is plain integers: all zeroes is a value of it
    #[allow(unsafe_code)]
    let mut v: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: statvfs fills the struct given for a NUL-terminated path
    #[allow(unsafe_code)]
    if unsafe { libc::statvfs(p.as_ptr(), &mut v) } != 0 {
        return None;
    }
    let unit = v.f_frsize as u64;
    let bytes = |blocks: u64| blocks.saturating_mul(unit);
    Some((bytes(v.f_bavail), bytes(v.f_blocks)))
}

/// This process's CPU seconds, resident bytes and open descriptors, from /proc (Linux).
pub fn process() -> Option<(f64, u64, u64)> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // past the command's closing parenthesis, field 3 (state) comes first: utime and stime are
    // fields 14 and 15
    let f: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    let ticks = f.get(11)?.parse::<u64>().ok()? + f.get(12)?.parse::<u64>().ok()?;
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    let fds = std::fs::read_dir("/proc/self/fd").ok()?.count() as u64;
    // SAFETY: sysconf only reads a system constant
    #[allow(unsafe_code)]
    let (hz, page) = unsafe {
        (
            libc::sysconf(libc::_SC_CLK_TCK),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    // (-1: sysconf failed, which these two never do on Linux; cast, it would be 2^64 - 1)
    let (hz, page) = (u64::try_from(hz).ok()?, u64::try_from(page).ok()?);
    Some((ticks as f64 / hz as f64, pages.saturating_mul(page), fds))
}

pub use crate::keys::constant_time_eq;

/// Whether an `Ack` frame reports `Ok` or `Duplicate`, without decoding the full 10-byte body.
pub fn ack_frame_is_success(f: &Frame) -> bool {
    f.kind == Kind::Ack && f.body.len() == 10 && matches!(f.body[0], 0 | 1)
}

pub use crate::proto::parse_frame_ack;

/// Where the dedup window's batches start in the log: past the last sealed segment whose newest
/// batch is older than `since` (append times never go back, so none before it is newer).
pub fn window_start(segs: &[icecore_storage::Sealed], first: u64, since: u64) -> u64 {
    segs.iter()
        .rev()
        .find(|s| s.max_time < since)
        .map_or(first, |s| s.end)
}

/// The local node's tests open nodes of their own: one node each, no cluster.
#[cfg(test)]
type Node = LocalNode;

/// The older node's writer of `<data_dir>/floors`.
#[cfg(test)]
fn encode_floors(m: &BTreeMap<String, crate::store::Age>) -> Vec<u8> {
    let mut b = b"PCF1".to_vec();
    b.extend_from_slice(&(m.len() as u64).to_le_bytes());
    for (name, &(time, seq, lsn)) in m {
        b.extend_from_slice(&(name.len() as u16).to_le_bytes());
        b.extend_from_slice(name.as_bytes());
        for v in [time, seq, lsn] {
            b.extend_from_slice(&v.to_le_bytes());
        }
    }
    let c = crc32c::crc32c(&b);
    b.extend_from_slice(&c.to_le_bytes());
    b
}

#[cfg(test)]
mod props_cleaner {
    // Most of these tests are of the Enterprise edition; its helpers go unused without it.
    #![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]

    use super::*;

    use proptest::prelude::*;

    proptest! {
        /// Why: the node never exceeds its cap because of copying, so what it reserves for a
        /// copy must cover what the copy adds: its records and a segment header for each group
        /// (each may roll the log). Records of just over half a group are the worst case.
        #[test]
        fn what_a_copy_reserves_covers_its_records_and_a_header_per_group(
            costs in prop::collection::vec(1u64..3000, 0..40), limit in 1000u64..4000,
        ) {
            let kept: Vec<Kept> = costs.iter().zip(0..).map(|(&cost, lsn)| Kept { lsn, time: 0, cost }).collect();
            let gs = groups(&kept, limit);
            prop_assert_eq!(gs.concat(), (0..kept.len() as u64).collect::<Vec<_>>(), "all, in order");
            let size = |g: &Vec<u64>| g.iter().map(|&l| costs[l as usize]).sum::<u64>();
            for g in &gs {
                prop_assert!(g.len() == 1 || size(g) <= limit, "a group holds at most `limit`");
            }
            for w in gs.windows(2) {
                let next = costs[w[1][0] as usize];
                prop_assert!(size(&w[0]) + next > limit, "as few groups as fit: the next did not");
            }
            let cost: u64 = costs.iter().sum();
            prop_assert!(copy_bytes(cost, limit) >= cost + icecore_storage::SEG_HEADER * gs.len() as u64);
        }
    }

    /// Why: before the cap drops segments the pass checkpoints (a restart never needs what they
    /// held), and every pass checkpoints at its end. At 50,000 streams each is ~1.1 s of a
    /// node's CPU, and a pass that dropped took both. The second covers only what the drop and
    /// the moments since changed, which the next pass's checkpoint covers too: a crash before
    /// it restarts from the first, as a crash between the drop and the second did
    /// (`store::model_dormant`, `Retain` then `Crash`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_checkpoints_once_whether_or_not_the_cap_drops() {
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        c.retention_bytes = Some(4 * (64 << 10));
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let segments = |node: &Node| {
            let m = node.metrics();
            let l = m
                .lines()
                .find(|l| l.starts_with("icecore_segments "))
                .unwrap();
            l.split(' ').nth(1).unwrap().parse::<u64>().unwrap()
        };
        let mut seq = 0..;
        for (n, drops) in [(50, false), (400, true)] {
            for _ in 0..n {
                let q = seq.next().unwrap();
                let b = Batch::encode(&log, q, &[(q, &[1u8; 1000][..])]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
            let (was, before) = (segments(&node), node.checkpoints.load(Ordering::Relaxed));
            node.apply_retention().await.unwrap();
            assert_eq!(segments(&node) < was, drops, "the cap drops: {drops}");
            let took = node.checkpoints.load(Ordering::Relaxed) - before;
            assert_eq!(took, 1, "checkpoints of a pass that drops: {drops}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restart_does_not_bring_back_what_a_stream_s_retention_forgot() {
        // Why: a copy forward puts a stream's older batches in a newer segment than its next
        // ones. When its own retention then forgets both and the cap drops the older segment,
        // only the copies are left on disk. Unless the stream's retention floor survives a
        // restart, they come back below a hole, and a reader from the stream's start stops there.
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        c.retention_bytes = Some(4 * (64 << 10));
        let at = |stream: &str, seq: u64| {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            Batch::encode(&log, seq, &[(seq, &[1u8; 1000][..])]).unwrap()
        };
        let one = at("low", 0).len() as u64;
        c.streams.insert(
            "low".into(),
            StreamConfig {
                retention_bytes: Some(10 * one),
                ..Default::default()
            },
        );
        let node = Node::open(c.clone()).await.unwrap();
        let mut hs = 0..;
        let mut low = 0..;
        let mut write = async |stream: &str, n: usize| {
            for _ in 0..n {
                let seq = if stream == "low" {
                    low.next()
                } else {
                    hs.next()
                }
                .unwrap();
                assert!(node.append(1, at(stream, seq)).await.is_success());
            }
        };
        write("low", 5).await;
        write("high", 70).await; // low 0..5 in the oldest segment
        write("low", 5).await;
        write("high", 150).await;
        node.apply_retention().await.unwrap(); // copies low 0..5 forward, past low 5..10
        write("low", 8).await;
        for _ in 0..2 {
            write("high", 60).await;
            // low forgets 0..8; the cap drops the segment of 5..10 (copying 8 and 9)
            node.apply_retention().await.unwrap();
        }
        let read = |node: &Node| {
            let (mut c, mut seqs) = (node.store.cursor_at("low", 0), vec![]);
            loop {
                let (bs, next) = node.store.read_cursor("low", &c, 1 << 20).unwrap();
                if bs.is_empty() {
                    return seqs;
                }
                seqs.extend(
                    bs.into_iter()
                        .map(|b| Batch::parse(b).unwrap().id.first_seq),
                );
                c = next;
            }
        };
        assert_eq!(read(&node), (8..18).collect::<Vec<_>>());
        drop(node);
        let node = Node::open(c).await.unwrap();
        assert_eq!(read(&node), (8..18).collect::<Vec<_>>(), "after a restart");
    }

    /// A node whose stream "low" (5 batches) a pass copied forward and never vacated (an
    /// error after some copies, a crash after a checkpoint inside them), behind 100 batches
    /// of "high"; and the batch of "high" to append next.
    async fn copied_and_not_vacated(c: &NodeConfig) -> Arc<Node> {
        let node = Node::open(c.clone()).await.unwrap();
        for seq in 0..5 {
            assert!(
                node.append(1, unvacated_batch("low", seq))
                    .await
                    .is_success()
            );
        }
        for seq in 0..100 {
            assert!(
                node.append(1, unvacated_batch("high", seq))
                    .await
                    .is_success()
            );
        }
        node.store.absorb();
        let base = node.wal.retirable(None, None).0[0].base;
        let keep = node.store.retained(&[base], &["low"], 0);
        assert_eq!(keep["low"].len(), 5);
        node.copy_forward(keep, false).await.unwrap();
        node
    }

    fn unvacated_batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &[1u8; 1000][..])]).unwrap()
    }

    fn unvacated_config(d: &tempfile::TempDir) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        c.retention_bytes = Some(4 * (64 << 10));
        c.hot_streams_bytes = 0; // every stream that can leaves RAM, in a pass too
        c.streams.insert(
            "low".into(),
            StreamConfig {
                retention_bytes: Some(1 << 20),
                ..Default::default()
            },
        );
        c
    }

    /// The next pass, past the cap by less than a segment: it drops the old segment only, not
    /// the copies' (at 105..110). Then what a cursor from the start reads of "low".
    async fn drop_and_read_low(node: &Arc<Node>) -> Vec<u64> {
        for seq in 100..270 {
            assert!(
                node.append(1, unvacated_batch("high", seq))
                    .await
                    .is_success()
            );
        }
        node.store.absorb();
        node.checkpoint().await.unwrap();
        node.store.evict(
            crate::store::Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!node.store.in_ram("low"));
        node.apply_retention().await.unwrap();
        let first = node.wal.reader.first_lsn();
        assert!(
            first > 0 && first <= 105,
            "the old segment dropped, not the copies': {first}"
        );
        let (mut cursor, mut seqs) = (Cursor::new(), vec![]);
        loop {
            let (bs, next) = node.store.read_cursor("low", &cursor, 1 << 20).unwrap();
            if bs.is_empty() {
                return seqs;
            }
            seqs.extend(
                bs.into_iter()
                    .map(|b| Batch::parse(b).unwrap().id.first_seq),
            );
            cursor = next;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_that_vacates_the_cleaner_s_copies_keeps_their_streams_out_of_ram() {
        // Why: the cleaner copies forward what a class's streams retain, and each stream
        // it copied is woken to vacate the segment it leaves (`Store::vacate`). Woken all in
        // one call, a node with 200,000 such streams held every one in RAM until the pass
        // ended (+250 MiB a peer). The pass relieves them as it goes, as the copies do.
        let d = tempfile::tempdir().unwrap();
        let mut c = unvacated_config(&d);
        // (the copies small beside the cap: no stream is cut to fit them, `fit`)
        c.retention_bytes = Some(4 << 20);
        c.streams.insert(
            "m/*".into(),
            StreamConfig {
                retention_bytes: Some(1 << 20),
                ..Default::default()
            },
        );
        let node = Node::open(c).await.unwrap();
        let n = 3000;
        let small = |i: u64| {
            let log = LogId {
                stream: format!("m/{i:05}"),
                writer: "w".into(),
                epoch: 1,
            };
            Batch::encode(&log, 0, &[(0, &[1u8; 100][..])]).unwrap()
        };
        for i in 0..n {
            assert!(node.append(1, small(i)).await.is_success());
        }
        for seq in 0..4800 {
            assert!(
                node.append(1, unvacated_batch("high", seq))
                    .await
                    .is_success()
            );
        }
        node.store.absorb();
        node.checkpoint().await.unwrap();
        let none = crate::store::Dormancy {
            idle_ms: 0,
            budget: 0,
        };
        node.store.evict(none, 0);
        // the most streams in RAM at once while the pass runs
        let (peak, done) = (
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicBool::new(false)),
        );
        let watch = {
            let (node, peak, done) = (node.clone(), peak.clone(), done.clone());
            std::thread::spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    peak.fetch_max(node.store.hot_stats().hot, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_micros(200));
                }
            })
        };
        node.apply_retention().await.unwrap();
        done.store(true, Ordering::Relaxed);
        watch.join().unwrap();
        assert!(node.wal.reader.first_lsn() > 0, "the cap dropped segments");
        let peak = peak.load(Ordering::Relaxed);
        assert!(peak < n / 2, "{peak} of {n} streams in RAM at once");
        // and each still holds its batch
        let first = |i: u64| node.store.cursor_at(&format!("m/{i:05}"), 0);
        for i in [0, n / 2, n - 1] {
            let (bs, _) = (node
                .store
                .read_cursor(&format!("m/{i:05}"), &first(i), 1 << 20))
            .unwrap();
            assert_eq!(bs.len(), 1, "m/{i:05}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn copies_an_earlier_pass_left_unvacated_keep_their_place_when_their_stream_sleeps() {
        // Why: the next pass finds nothing of that stream to copy (its old records are dead),
        // and the stream is out of RAM when the segment drops: if `vacate` did not look at it,
        // its log's floor would rise past the copies, and no cursor would read them.
        let d = tempfile::tempdir().unwrap();
        let node = copied_and_not_vacated(&unvacated_config(&d)).await;
        assert_eq!(drop_and_read_low(&node).await, (0..5).collect::<Vec<_>>());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_summary_that_does_not_read_holds_the_cap_a_few_passes_and_no_more() {
        // Why: `vacate` must read the summary of a stream out of RAM with copies in the segment
        // to drop. One that does not read (a transient error) waits a pass rather than raise the
        // stream's floor past its copies; one that never reads again (damage) must not stop the
        // cap for good, or the disk fills: after a few passes the cap drops all the same, and
        // the rest of each pass (checkpoint, eviction) goes on. An operator sees it counted.
        let d = tempfile::tempdir().unwrap();
        let node = copied_and_not_vacated(&unvacated_config(&d)).await;
        for seq in 100..270 {
            assert!(
                node.append(1, unvacated_batch("high", seq))
                    .await
                    .is_success()
            );
        }
        node.store.absorb();
        node.checkpoint().await.unwrap();
        node.store.evict(
            crate::store::Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        node.store.set_failpoint(Some("summary:read"));
        let errors = |n: &Node| {
            let m = n.metrics();
            let name = "icecore_retention_vacate_errors_total ";
            m.lines()
                .find_map(|l| l.strip_prefix(name)?.parse::<f64>().ok())
        };
        for pass in 1..VACATE_TRIES {
            node.apply_retention().await.unwrap();
            assert_eq!(
                node.wal.reader.first_lsn(),
                0,
                "pass {pass}: nothing dropped"
            );
            assert_eq!(errors(&node), Some(pass as f64));
        }
        node.apply_retention().await.unwrap();
        assert!(
            node.wal.reader.first_lsn() > 0,
            "the cap drops all the same"
        );
        assert_eq!(errors(&node), Some(VACATE_TRIES as f64));
        node.store.set_failpoint(None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn copies_keep_their_place_after_the_streams_retention_is_removed() {
        // Why: as above, with the node restarted without the stream's retention in between (or
        // its class changed, or not known yet): the pass asks the stream nothing, and its
        // copies must stay readable all the same.
        let d = tempfile::tempdir().unwrap();
        let mut c = unvacated_config(&d);
        let node = copied_and_not_vacated(&c).await;
        node.checkpoint().await.unwrap();
        drop(node);
        c.streams.clear();
        let node = Node::open(c).await.unwrap();
        assert_eq!(drop_and_read_low(&node).await, (0..5).collect::<Vec<_>>());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_replaced_after_the_cleaner_picked_it_is_not_copied() {
        // Why: a replacement can land between the cleaner picking a batch and copying it. A copy
        // of the superseded bytes logged after the replacement would conflict with it on disk:
        // the next start refuses the log. The copy must take only what is still retained.
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        c.retention_bytes = Some(4 * (64 << 10));
        c.streams.insert(
            "low".into(),
            StreamConfig {
                retention_bytes: Some(1 << 20),
                ..Default::default()
            },
        );
        let node = Node::open(c.clone()).await.unwrap();
        let log = |stream: &str| LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let at = |stream: &str, seq: u64, v: u8| {
            Batch::encode(&log(stream), seq, &[(seq, &[v; 1000][..])]).unwrap()
        };
        for seq in 0..5 {
            assert!(node.append(1, at("low", seq, 1)).await.is_success());
        }
        for seq in 0..300 {
            assert!(node.append(1, at("high", seq, 1)).await.is_success());
        }
        node.store.absorb();
        let base = node.wal.retirable(None, None).0[0].base;
        let own: Vec<&str> = (node.cfg.streams.keys())
            .filter(|s| node.retains(s))
            .map(|s| s.as_str())
            .collect();
        let keep = node.store.retained(&[base], &own, 0);
        assert!(!keep.is_empty());
        let theirs = Batch::parse(at("low", 0, 2)).unwrap();
        node.replace_with(&theirs).await.unwrap();
        node.copy_forward(keep, false).await.unwrap();
        let id = BatchId {
            log: log("low"),
            first_seq: 0,
        };
        assert_eq!(
            node.store.get(&id).map(|b| b.bytes),
            Some(theirs.bytes.clone())
        );
        drop(node);
        let node = Node::open(c).await.expect("the log reopens");
        assert_eq!(node.store.get(&id).map(|b| b.bytes), Some(theirs.bytes));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_segment_waiting_to_be_absorbed_does_not_force_a_cut() {
        // Why: the cleaner drops only absorbed segments; a sealed one holding a batch not marked
        // durable yet waits a pass. Its bytes are not what streams retain: counting them against
        // the copies' room cut a stream within its retention, the loss the cleaner prevents.
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        let cap = 4 * (64 << 10);
        c.retention_bytes = Some(cap);
        c.streams.insert(
            "low".into(),
            StreamConfig {
                retention_bytes: Some(1 << 20),
                ..Default::default()
            },
        );
        let node = Node::open(c).await.unwrap();
        let at = |stream: &str, seq: u64| {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            Batch::encode(&log, seq, &[(seq, &[1u8; 1000][..])]).unwrap()
        };
        for seq in 0..20 {
            assert!(node.append(1, at("low", seq)).await.is_success());
        }
        for seq in 0..150 {
            assert!(node.append(1, at("high", seq)).await.is_success());
        }
        // written to the log, not marked durable yet: absorption waits for it
        let slow = Batch::parse(at("slow", 0)).unwrap();
        assert!(matches!(node.store.reserve(&slow), Reserve::New));
        let lsn = node.wal.append(slow.clone()).await.unwrap();
        for seq in 150..450 {
            assert!(node.append(1, at("high", seq)).await.is_success());
        }
        node.apply_retention().await.unwrap();
        assert!(node.forced.lock().is_empty(), "{:?}", node.forced.lock());
        node.store.mark_durable(&slow, lsn);
        node.apply_retention().await.unwrap();
        assert!(node.forced.lock().is_empty(), "{:?}", node.forced.lock());
        assert!(node.wal.stats.log_bytes.load(Ordering::Relaxed) <= cap);
        for seq in 0..20 {
            let id = BatchId {
                log: LogId {
                    stream: "low".into(),
                    writer: "w".into(),
                    epoch: 1,
                },
                first_seq: seq,
            };
            assert!(node.store.get(&id).is_some(), "low {seq}");
        }
    }

    #[test]
    fn copies_of_just_over_half_a_group_each_take_a_group_and_the_reserve_holds() {
        let kept: Vec<Kept> = (0..10)
            .map(|lsn| Kept {
                lsn,
                time: 0,
                cost: 501,
            })
            .collect();
        assert_eq!(groups(&kept, 1000).len(), 10);
        assert_eq!(
            copy_bytes(5010, 1000),
            5010 + icecore_storage::SEG_HEADER * 11
        );
        assert_eq!(copy_bytes(0, 1000), 0, "nothing to copy reserves nothing");
        assert_eq!(copy_bytes(1, 1000), 1 + icecore_storage::SEG_HEADER);
        // a copy fits exactly when the room is what it reserves
        assert!(fits(1, 1000, 1 + icecore_storage::SEG_HEADER));
        assert!(!fits(1, 1000, icecore_storage::SEG_HEADER));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[cfg(feature = "enterprise")]
        #[test]
        fn the_cleaner_keeps_each_stream_s_retention_within_the_cap(caching: bool, doze: bool, classes: bool, ops in ops()) {
            run(caching, doze, classes, ops)?;
        }

        #[test]
        fn the_cap_holds_whatever_damage_sealed_segments_take(ops in prop::collection::vec(
            prop_oneof![
                // mostly streams the cleaner copies: damage then hits what it reads
                3 => (0usize..2, 1usize..40).prop_map(|(s, n)| Hurt::Write(s, n)),
                1 => (1usize..40).prop_map(|n| Hurt::Write(2, n)),
                2 => (any::<bool>(), any::<prop::sample::Index>(), any::<prop::sample::Index>())
                    .prop_map(|(i, f, a)| Hurt::Damage(i, f, a)),
                3 => Just(Hurt::Retain),
            ],
            1..24,
        )) {
            hurt(ops)?;
        }
    }

    #[derive(Clone, Debug)]
    enum Hurt {
        /// batches of 1000 bytes appended to a stream
        Write(usize, usize),
        /// a sealed segment's index file cut short, or one byte of its records flipped
        Damage(bool, prop::sample::Index, prop::sample::Index),
        Retain,
    }

    /// Why: the cap protects the disk. Damage to sealed segments (a bad sector, a stray write)
    /// makes reads of them fail; that must not stop the cap: every pass succeeds, the log stays
    /// within the cap, and readers get errors or less, never a panic.
    fn hurt(ops: Vec<Hurt>) -> Result<(), TestCaseError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 16 << 10;
        c.tail_cache_bytes = 0; // reads go to the disk
        let cap = 6 * (16 << 10);
        c.retention_bytes = Some(cap);
        // (the second has its retention from a class: the cleaner then reads each segment's
        // index for the class's streams too)
        for (key, m) in [("low", 20_000u64), ("mi*", 50_000)] {
            c.streams.insert(
                key.into(),
                StreamConfig {
                    retention_bytes: Some(m),
                    ..Default::default()
                },
            );
        }
        rt.block_on(async {
            let node = Node::open(c.clone()).await.unwrap();
            let mut next = [0u64; 4];
            let mut damaged: Vec<PathBuf> = vec![];
            for op in ops {
                match op {
                    Hurt::Write(s, n) => {
                        for _ in 0..n {
                            let seq = next[s];
                            next[s] += 1;
                            let b =
                                Batch::encode(&log(s, 0), seq, &[(seq, &[7u8; 1000][..])]).unwrap();
                            let ack = node.append(1, b).await;
                            prop_assert!(ack.is_success(), "{:?} fatal {}", ack, node.is_fatal());
                        }
                    }
                    Hurt::Damage(index, file, at) => {
                        let ext = if index { "idx" } else { "log" };
                        let mut fs: Vec<_> = std::fs::read_dir(d.path().join("log"))
                            .unwrap()
                            .map(|e| e.unwrap().path())
                            .filter(|p| p.extension().is_some_and(|x| x == ext))
                            .collect();
                        fs.sort();
                        if !index {
                            fs.pop(); // the active segment's: appends go on there
                        }
                        if fs.is_empty() {
                            continue;
                        }
                        let p = &fs[file.index(fs.len())];
                        damaged.push(p.clone());
                        let f = std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(p)
                            .unwrap();
                        let len = f.metadata().unwrap().len();
                        if len == 0 {
                            continue;
                        }
                        let off = at.index(len as usize) as u64;
                        if index {
                            // cut short: its reads fail (Limitation: an index file has no checksum
                            // of its entries, so a flipped byte there reads as wrong entries)
                            f.set_len(off).unwrap();
                        } else {
                            use std::os::unix::fs::FileExt;
                            let mut b = [0u8];
                            f.read_exact_at(&mut b, off).unwrap();
                            f.write_all_at(&[!b[0]], off).unwrap();
                        }
                    }
                    Hurt::Retain => {
                        let r = node.apply_retention().await;
                        prop_assert!(r.is_ok(), "a pass fails: {:?}", r);
                        // a damaged segment can keep the cap from cutting what it holds until it
                        // goes itself (the oldest go first): then the next pass is within it
                        damaged.retain(|p| p.exists());
                        if damaged.is_empty() {
                            prop_assert!(node.apply_retention().await.is_ok());
                            let bytes = node.wal.stats.log_bytes.load(Ordering::Relaxed);
                            prop_assert!(bytes <= cap, "log {} over the cap {}", bytes, cap);
                        }
                    }
                }
                for s in STREAMS {
                    let mut cur = node.store.cursor_at(s, 0);
                    // (a read stops at what does not read, and says so: `Store::read_batch`)
                    for _ in 0..64 {
                        let Ok((bs, n)) = node.store.read_cursor(s, &cur, 16 << 10) else {
                            break;
                        };
                        if bs.is_empty() {
                            break;
                        }
                        cur = n;
                    }
                    let _ = node.store.tail(0, Some(s), 1 << 20);
                    let _ = node.store.read(s, 0, 1 << 20);
                    node.store.lsns(s);
                    let _ = node.store.inventory(0, 1 << 16, 1 << 16, |_, _| false);
                }
            }
            Ok(())
        })
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// batches of (stream, writer, payload bytes) appended in this order
        Write(Vec<(usize, usize, usize)>),
        /// a batch logged but not marked durable until the next `Retain`: absorption waits
        Slow,
        /// a held batch of (stream, writer, which) replaced by other bytes (a majority's)
        Replace(usize, usize, prop::sample::Index),
        Retain,
        Reopen,
        /// a pass that crashes at a step (a failpoint), then a restart without it
        Crash(prop::sample::Index),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                6 => prop::collection::vec((0usize..4, 0usize..2, 200usize..3000), 1..40)
                    .prop_map(Op::Write),
                1 => Just(Op::Slow),
                1 => (0usize..4, 0usize..2, any::<prop::sample::Index>())
                    .prop_map(|(s, w, i)| Op::Replace(s, w, i)),
                3 => Just(Op::Retain),
                1 => Just(Op::Reopen),
                1 => any::<prop::sample::Index>().prop_map(Op::Crash),
            ],
            1..16,
        )
    }

    const STREAMS: [&str; 4] = ["low", "mid", "high", "bare"];

    /// The same four streams where the first two get their retention from a class.
    const IN_CLASSES: [&str; 4] = ["low/a", "mid/b", "high", "bare"];

    fn log(stream: usize, writer: usize) -> LogId {
        log_of(STREAMS, stream, writer)
    }

    fn log_of(names: [&str; 4], stream: usize, writer: usize) -> LogId {
        LogId {
            stream: names[stream].into(),
            writer: ["w1", "w2"][writer].into(),
            epoch: 1,
        }
    }

    /// The stream's batches a cursor from its oldest (a seek to time 0) reads, per log, by
    /// sequence. Not from an empty cursor: after a restart a log whose first batches went with
    /// dropped segments starts at sequence 0 and reads as a gap there (as on main: the store's
    /// trimmed floors are not kept on disk).
    fn cursor(node: &Node, stream: &str) -> BTreeMap<LogId, Vec<u64>> {
        let (mut c, mut out) = (
            node.store.cursor_at(stream, 0),
            BTreeMap::<LogId, Vec<u64>>::new(),
        );
        loop {
            let (bs, next) = node.store.read_cursor(stream, &c, 16 << 10).unwrap();
            if bs.is_empty() {
                return out;
            }
            for b in bs {
                let b = Batch::parse(b).unwrap();
                out.entry(b.id.log).or_default().push(b.id.first_seq);
            }
            c = next;
        }
    }

    /// Why: the cleaner is what keeps each stream's own retention under the node cap. Whatever
    /// the writes, passes, batches slow to be marked and restarts: after a pass the log is within
    /// the cap, every stream holds the newest suffix of what was written to each of its logs
    /// (no holes, each batch once and byte for byte), and a stream with a retention of its own
    /// that the cap did not cut holds all of its retention. `classes`: the streams with a
    /// retention of their own have it from a class (`low/*`, `mid/*`) instead of by name.
    fn run(caching: bool, doze: bool, classes: bool, ops: Vec<Op>) -> Result<(), TestCaseError> {
        let names = if classes { IN_CLASSES } else { STREAMS };
        let keys = if classes {
            ["low/*", "mid/*"]
        } else {
            ["low", "mid"]
        };
        let log = |s, w| log_of(names, s, w);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 16 << 10;
        let cap = 6 * (16 << 10);
        c.retention_bytes = Some(cap);
        if caching {
            c.flush_delay_ms = 60_000;
        }
        if doze {
            // every stream with no batch in RAM leaves it at each pass: what follows reads them
            // back from their summaries
            c.dormant_after_ms = 0;
            c.hot_streams_bytes = 0;
        }
        let own = [20_000u64, 50_000];
        for (s, m) in own.iter().enumerate() {
            c.streams.insert(
                keys[s].into(),
                StreamConfig {
                    retention_bytes: Some(*m),
                    ..Default::default()
                },
            );
        }
        c.streams.insert("bare".into(), Default::default());
        rt.block_on(async {
            let mut node = Node::open(c.clone()).await.unwrap();
            // per stream, what was written in order: (log, seq, bytes)
            let mut written: Vec<Vec<(LogId, u64, Bytes)>> = vec![vec![]; 4];
            let mut next: BTreeMap<LogId, u64> = BTreeMap::new();
            let mut slow: Option<(Batch, u64)> = None;
            let mut slow_seq = 0;
            let mut cut = std::collections::BTreeSet::new();
            // logs with a replacement: its record is later than its neighbours' and so is its
            // append time, so it may outlive them (Limitation: a replacement does not keep the
            // batch's age); for those, only that what is served is what was written last
            let mut replaced = std::collections::BTreeSet::new();
            for op in ops {
                let pass = match op {
                    Op::Write(bs) => {
                        for (s, w, size) in bs {
                            let l = log(s, w);
                            let seq = next.get(&l).copied().unwrap_or(0);
                            next.insert(l.clone(), seq + 1);
                            let b = Batch::encode(&l, seq, &[(seq, &vec![seq as u8; size][..])])
                                .unwrap();
                            let ack = node.append(1, b.clone()).await;
                            prop_assert!(ack.is_success(), "{:?} {:?} {}", ack, l, seq);
                            written[s].push((l, seq, b));
                        }
                        false
                    }
                    Op::Slow => {
                        if slow.is_none() {
                            let l = LogId {
                                stream: "slow".into(),
                                writer: "w".into(),
                                epoch: 1,
                            };
                            let b = Batch::parse(
                                Batch::encode(&l, slow_seq, &[(slow_seq, b"x")]).unwrap(),
                            )
                            .unwrap();
                            slow_seq += 1;
                            prop_assert!(matches!(node.store.reserve(&b), Reserve::New));
                            let lsn = node.wal.append(b.clone()).await.unwrap();
                            slow = Some((b, lsn));
                        }
                        false
                    }
                    Op::Replace(s, w, i) => {
                        let l = log(s, w);
                        let of: Vec<usize> = (0..written[s].len())
                            .filter(|&j| written[s][j].0 == l)
                            .collect();
                        if !of.is_empty() {
                            let j = of[i.index(of.len())];
                            let (seq, old) = (written[s][j].1, written[s][j].2.len());
                            // other bytes, as many of them
                            let size =
                                old - Batch::encode(&l, seq, &[(seq, &[][..])]).unwrap().len();
                            let theirs =
                                Batch::encode(&l, seq, &[(seq, &vec![!(seq as u8); size][..])])
                                    .unwrap();
                            if node
                                .replace_with(&Batch::parse(theirs.clone()).unwrap())
                                .await
                                .is_ok()
                            {
                                written[s][j].2 = theirs;
                                replaced.insert(l);
                            }
                        }
                        false
                    }
                    Op::Retain => true,
                    Op::Reopen => {
                        slow = None; // logged: recovery finds it
                        drop(node);
                        node = Node::open(c.clone()).await.unwrap();
                        true
                    }
                    Op::Crash(i) => {
                        slow = None;
                        drop(node);
                        let at = [
                            "summary:before_commit",
                            "summary:after_commit",
                            "retain:before_manifest",
                            "retain:after_manifest",
                        ];
                        let mut f = c.clone();
                        f.storage_failpoints.fail_at = Some(at[i.index(at.len())]);
                        let faulty = Node::open(f).await.unwrap();
                        let _ = faulty.apply_retention().await; // fails, if it gets there
                        // what the cap cut before the fault stays cut
                        cut.extend(faulty.forced.lock().keys().cloned());
                        drop(faulty);
                        node = Node::open(c.clone()).await.unwrap();
                        true
                    }
                };
                if !pass {
                    continue;
                }
                let waiting = slow.is_some();
                node.apply_retention().await.unwrap();
                if let Some((b, lsn)) = slow.take() {
                    node.store.mark_durable(&b, lsn);
                    node.apply_retention().await.unwrap();
                }
                let bytes = node.wal.stats.log_bytes.load(Ordering::Relaxed);
                // a segment waiting to be absorbed may keep the log over the cap for a pass
                prop_assert!(waiting || bytes <= cap, "log {bytes} over the cap {cap}");
                let metrics = node.metrics();
                prop_assert!(metrics.contains("icecore_retention_copied_batches_total"));
                prop_assert_eq!(node.status().logs, node.store.frontiers(None));
                // (the metric starts again with the process)
                cut.extend(node.forced.lock().keys().cloned());
                for (s, w) in written.iter().enumerate() {
                    let got = cursor(&node, names[s]);
                    let (mut held, mut held_bytes) = (0, 0u64);
                    let whole = !replaced.iter().any(|l: &LogId| l.stream == names[s]);
                    for (l, seqs) in &got {
                        if replaced.contains(l) {
                            for &seq in seqs {
                                let id = BatchId {
                                    log: l.clone(),
                                    first_seq: seq,
                                };
                                let x = w
                                    .iter()
                                    .find(|x| &x.0 == l && x.1 == seq)
                                    .map(|x| x.2.clone());
                                prop_assert_eq!(node.store.get(&id).map(|x| x.bytes), x);
                            }
                            continue;
                        }
                        let all = next[l];
                        let first = all - seqs.len() as u64;
                        prop_assert_eq!(
                            seqs,
                            &(first..all).collect::<Vec<_>>(),
                            "{:?}: the newest, no hole",
                            l
                        );
                        for (wl, seq, b) in w.iter().filter(|x| &x.0 == l && x.1 >= first) {
                            let id = BatchId {
                                log: wl.clone(),
                                first_seq: *seq,
                            };
                            prop_assert_eq!(node.store.get(&id).map(|x| x.bytes), Some(b.clone()));
                        }
                        held += seqs.len();
                        held_bytes += w
                            .iter()
                            .filter(|x| &x.0 == l && x.1 >= first)
                            .map(|x| x.2.len() as u64)
                            .sum::<u64>();
                    }
                    if !whole {
                        continue;
                    }
                    prop_assert_eq!(
                        node.store.read(names[s], 0, 1 << 20).unwrap().0.len(),
                        held,
                        "once each"
                    );
                    if s < 2 {
                        // within the stream's own retention, and (unless the cap ever cut it)
                        // within one batch of it: it forgets oldest first only while over
                        let total: u64 = w.iter().map(|x| x.2.len() as u64).sum();
                        let most = w.iter().map(|x| x.2.len() as u64).max().unwrap_or(0);
                        prop_assert!(
                            held_bytes <= own[s].max(total.min(own[s])),
                            "{} over its own",
                            names[s]
                        );
                        if !cut.contains(keys[s]) {
                            if total <= own[s] {
                                prop_assert_eq!(held, w.len(), "{} keeps all", names[s]);
                            } else {
                                prop_assert!(
                                    held_bytes + most > own[s],
                                    "{} keeps its own retention",
                                    names[s]
                                );
                            }
                        }
                    }
                }
                for (s, w) in written.iter().enumerate() {
                    // a live feed from the start: what it is served is what was written
                    let (bs, _) = node.store.tail(0, Some(names[s]), 1 << 20).unwrap();
                    for b in bs {
                        let x = w.iter().find(|x| x.0 == b.id.log && x.1 == b.id.first_seq);
                        prop_assert_eq!(x.map(|x| &x.2), Some(&b.bytes), "{:?}", b.id);
                    }
                }
                let (_, live) = node.store.live_start(None);
                // (a log reading as a gap at its start after a restart joins at the gap, as above)
                let whole: Vec<LogId> = node
                    .store
                    .frontiers(None)
                    .into_iter()
                    .filter(|f| f.contiguous == f.high)
                    .map(|f| f.log)
                    .collect();
                for (l, n) in &next {
                    if live.contains_key(l) && whole.contains(l) {
                        prop_assert_eq!(live[l], *n, "a feed joins {:?} after its last batch", l);
                    }
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod props_classes {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why (an earlier change's review): a connection before times cannot read a `TimedBatches` answer,
        /// and an error on it would close the connection with every request on it. Such a
        /// connection is sent a timed answer's batches alone, byte for byte as a plain read's,
        /// on its request; one whose times do not read is an error on that request, never the
        /// bytes as they were; any other answer, and any answer to a connection with times, is
        /// sent as it is.
        #[test]
        fn a_connection_before_times_is_sent_a_timed_answer_s_batches_alone(
            times in prop::collection::vec(any::<u64>(), 0..4),
            junk in prop::collection::vec(any::<u8>(), 0..16),
            req in any::<u64>(),
        ) {
            let batches: Vec<u8> = times.iter().flat_map(|_| [1, 0, 0, 0, 7]).collect();
            let timed = Frame::new(Kind::TimedBatches, req, encode_timed_batches(&times, &batches));
            let f = untimed_answer(timed.clone(), false);
            prop_assert_eq!((f.kind, f.req_id, &f.body[..]), (Kind::Batches, req, &batches[..]));
            let f = untimed_answer(timed.clone(), true);
            prop_assert_eq!((f.kind, &f.body), (Kind::TimedBatches, &timed.body));
            let plain = Frame::new(Kind::Batches, req, Bytes::from(junk.clone()));
            prop_assert_eq!(&untimed_answer(plain.clone(), false).body, &plain.body);
            if decode_timed_batches(Bytes::from(junk.clone())).is_err() {
                let f = untimed_answer(Frame::new(Kind::TimedBatches, req, junk.into()), false);
                prop_assert_eq!((f.kind, f.req_id), (Kind::Error, req));
            }
        }
    }

    /// Why: the bound is a half, and a node at it is not warned: the sizing rule an operator
    /// is given (twice what the streams may retain) must not itself draw the warning.
    #[test]
    fn a_node_at_twice_what_its_streams_retain_is_not_warned() {
        let with = |stream: u64| {
            let mut c = NodeConfig::single(0, "a", "/tmp/x".into(), "t".into());
            c.retention_bytes = Some(1_000);
            let s = StreamConfig {
                retention_bytes: Some(stream),
                ..Default::default()
            };
            c.streams.insert("s".into(), s);
            c.retained_share_warning()
        };
        assert_eq!(with(500), None);
        assert!(with(501).is_some_and(|w| w.contains("50% of the node's cap")));
    }

    proptest! {
        /// Why: what streams retain of a dropped segment is written again, so the share of
        /// the node's cap they may retain says how much a node at its cap rewrites (issue
        /// an earlier change: 8 GB copied for a 1 GB log at a share of 0.9). The share an operator is
        /// warned by must be that of the streams the cleaner copies for: those with a byte
        /// cap of their own, not compacted ones, and none without a node cap.
        #[test]
        fn the_share_of_the_cap_streams_may_retain_counts_the_streams_copied_forward(
            caps in prop::collection::vec((prop::option::of(0u64..2_000), any::<bool>()), 0..6),
            node in prop::option::of(1u64..4_000),
        ) {
            let mut c = NodeConfig::single(0, "a", "/tmp/x".into(), "t".into());
            c.retention_bytes = node;
            let mut sum = 0;
            for (i, &(retention_bytes, compacted)) in caps.iter().enumerate() {
                let s = StreamConfig { retention_bytes, compacted, ..Default::default() };
                c.streams.insert(format!("s{i}"), s);
                sum += retention_bytes.filter(|_| !compacted).unwrap_or(0);
            }
            let share = node.map(|n| sum as f64 / n as f64);
            prop_assert_eq!(c.retained_share(), share);
            let warned = c.retained_share_warning();
            prop_assert_eq!(warned.is_some(), share.is_some_and(|s| s > 0.5), "{:?}", warned);
            if let (Some(w), Some(s)) = (warned, share) {
                let pct = format!("{}% of the node's cap", (s * 100.0).round());
                prop_assert!(w.contains(&pct), "{}", w);
            }
        }
    }

    proptest! {
        /// Why: every part of the node (the passes, the cleaner, the reads) asks one function
        /// which retention a stream has. Against the rule spelled out: its own entry, else the
        /// class with the longest prefix it starts with, else none.
        #[test]
        fn a_stream_s_config_is_its_own_entry_else_its_longest_class(
            keys in prop::collection::btree_set("[a_/]{0,3}\\*?", 0..8),
            name in "[a_/]{0,5}\\*?",
        ) {
            let mut c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
            for (i, k) in keys.iter().enumerate() {
                let own = StreamConfig { retention_bytes: Some(i as u64), ..Default::default() };
                c.streams.insert(k.clone(), own);
            }
            let class = keys
                .iter()
                .filter(|k| k.ends_with('*') && name.starts_with(&k[..k.len() - 1]))
                .filter(|_| !name.starts_with("__"))
                .max_by_key(|k| k.len());
            let want = keys.get(&name).or(class);
            let got = c.stream(&name).map(|(k, s)| (k.to_string(), s.retention_bytes));
            let at = |k: &String| keys.iter().position(|x| x == k).map(|i| i as u64);
            prop_assert_eq!(got, want.map(|k| (k.clone(), at(k))));
        }
    }

    proptest! {
        /// Why: what keeps a stream (its retention, its copies, the series its readers' lag is
        /// counted under) is decided once (`classed`), so the appends, the passes, the
        /// listing and the scrape cannot disagree: the config's own entry, else its longest
        /// class, else its tenant's class in the control plane, under `<tenant>/*`. A stream's
        /// own entry is no class: its readers keep series of their own; every class, the
        /// config's or a tenant's, is one series however many streams it covers.
        #[test]
        fn a_stream_is_kept_by_the_config_first_then_its_tenant_s_class(
            keys in prop::collection::btree_set("[a_/]{0,3}\\*?", 0..8),
            name in "[a_/]{0,5}",
            tenant in prop::option::of(0u64..100),
        ) {
            let mut c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
            for (i, k) in keys.iter().enumerate() {
                let own = StreamConfig { retention_bytes: Some(i as u64), ..Default::default() };
                c.streams.insert(k.clone(), own);
            }
            let of_tenant = || tenant.map(|t| StreamConfig { retention_ms: Some(t), ..Default::default() });
            let got = classed(&c, &name, of_tenant);
            match c.stream(&name) {
                Some((k, own)) => {
                    let (key, kept) = got.clone().unwrap();
                    prop_assert_eq!((key, kept.retention_bytes), (ClassKey::Config(k), own.retention_bytes));
                    prop_assert_eq!(key.label(&name), Some(k.to_string()));
                    prop_assert_eq!(key.is_class(), k.ends_with('*'));
                }
                None => {
                    let (key, kept) = got.clone().unzip();
                    prop_assert_eq!(kept.and_then(|k| k.retention_ms), tenant);
                    prop_assert_eq!(key, tenant.map(|_| ClassKey::Tenant));
                    if let Some(key) = key {
                        let want = name.find('/').map(|at| format!("{}*", &name[..=at]));
                        prop_assert_eq!(key.label(&name), want);
                        prop_assert!(key.is_class());
                    }
                }
            }
        }
    }

    #[test]
    fn a_class_of_every_stream_leaves_the_node_s_own_alone() {
        // Why: reader groups' positions are a stream of the node's own (`__positions`). A
        // catch-all class with a short age limit would trim their batches before repair has
        // spread them; only an entry that names such a stream configures it.
        let mut c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
        c.streams.insert("*".into(), Default::default());
        assert_eq!(c.stream("any").map(|x| x.0), Some("*"));
        assert_eq!(c.stream("_one").map(|x| x.0), Some("*"));
        assert!(c.stream(POSITIONS).is_none());
        c.streams.insert(POSITIONS.into(), Default::default());
        assert_eq!(c.stream(POSITIONS).map(|x| x.0), Some(POSITIONS));
    }

    /// Why: a node whose storage is fenced (a fatal error; a plane without `agents` stopped at a
    /// class it cannot keep) changes nothing on its disk until it restarts: a retention pass
    /// would trim and drop by what it can no longer tell is kept, and a fsync it cannot trust.
    #[tokio::test]
    async fn a_fenced_node_runs_no_retention_pass() {
        let d = tempfile::tempdir().unwrap();
        let class = StreamConfig {
            retention_ms: Some(1),
            ..Default::default()
        };
        let node = Node::open(config(&d, &[("s", class)])).await.unwrap();
        for seq in 0..3 {
            write(&node, "s", seq, 64).await;
        }
        let held = node.store.stream_bytes("s");
        assert!(held > 0);
        node.wal.fatal.store(true, Ordering::Release);
        node.apply_retention_at(u64::MAX / 2).await.unwrap();
        assert_eq!(node.store.stream_bytes("s"), held);
    }

    /// Why: a fence set while a pass runs (a plane without `agents` stops from another task) holds
    /// the pass's drop: the segments it would have dropped stay on disk.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_fenced_while_its_retention_pass_runs_drops_no_segment() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(&d, &[]);
        c.retention_ms = Some(1);
        let disk = Arc::new(std::sync::Mutex::new(()));
        c.storage_failpoints.hold_checkpoint = Some(disk.clone());
        let node = Node::open(c).await.unwrap();
        for seq in 0..40 {
            write(&node, "s", seq, 2000).await;
        }
        let before = node.status().segments;
        assert!(before > 2, "{before} segments");
        // (the disk held on a thread of its own, as a stalled one holds it)
        let ((held, holding), (go, release)) =
            (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        let hold = std::thread::spawn(move || {
            let _g = disk.lock().unwrap();
            held.send(()).unwrap();
            let _ = release.recv();
        });
        holding.recv().unwrap();
        let n = node.clone();
        let pass = tokio::spawn(async move { n.apply_retention_at(u64::MAX / 2).await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        node.wal.fatal.store(true, Ordering::Release);
        go.send(()).unwrap();
        hold.join().unwrap();
        let _ = pass.await.unwrap();
        assert_eq!(node.status().segments, before);
    }

    /// Why: a pass's drop is queued and runs later on the WAL thread, past the pass's own look
    /// at the fence: a fence set while the drop waits there holds it too (an earlier change's review: 8
    /// segments to 1 on a fenced node). Every slow step (copy, drop, seal, scrub) reads it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_fenced_while_its_drop_waits_on_the_wal_drops_no_segment() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(&d, &[]);
        c.retention_ms = Some(1);
        let node = Node::open(c).await.unwrap();
        for seq in 0..40 {
            write(&node, "s", seq, 2000).await;
        }
        let before = node.status().segments;
        assert!(before > 2, "{before} segments");
        // (the WAL thread's slow steps held on a thread of its own)
        let ((held, holding), (go, release)) =
            (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        let n = node.clone();
        let hold = std::thread::spawn(move || {
            let _g = n.wal.stats.step.lock();
            held.send(()).unwrap();
            let _ = release.recv();
        });
        holding.recv().unwrap();
        let n = node.clone();
        let pass = tokio::spawn(async move { n.apply_retention_at(u64::MAX / 2).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        node.wal.fatal.store(true, Ordering::Release);
        go.send(()).unwrap();
        hold.join().unwrap();
        let _ = pass.await.unwrap();
        assert_eq!(node.status().segments, before);
    }

    /// Why: an extents event is answered as batches, by `serve_control`; `control` answers
    /// what fits a `ControlResp`, and one sent there is a caller's bug, never an answer
    /// taken for another.
    #[cfg(feature = "agents")]
    #[tokio::test]
    #[should_panic(expected = "unreachable")]
    async fn an_event_read_is_never_answered_as_a_control_response() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(&d, &[])).await.unwrap();
        let read = Control::ReadEvent {
            log: log("s"),
            seq: 0,
        };
        let _ = node.control(read, Ident::Client).await;
    }

    /// Why: without `agents` no extents class reaches retention (`open_with` and the control
    /// plane refuse one); were one to, its stream is kept whole, never trimmed as a plain
    /// stream's mid-arena.
    #[cfg(not(feature = "agents"))]
    #[tokio::test]
    async fn a_node_without_agents_trims_nothing_of_an_extents_class() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(&d, &[])).await.unwrap();
        write(&node, "s", 0, 64).await;
        let class = StreamConfig {
            retention_ms: Some(1),
            extents: true,
            ..Default::default()
        };
        assert_eq!(trim(&node.store, "s", &class, u64::MAX / 2), 0);
    }

    /// Why: a node built without `agents` (the design notes §4.3) has no extents
    /// class. Run as a plain class, its streams would be trimmed mid-arena and their events
    /// never rebuilt: the setting is refused by name at startup, before the data directory
    /// is touched.
    #[tokio::test]
    async fn a_node_without_agents_refuses_an_extents_class_before_touching_its_data() {
        let d = tempfile::tempdir().unwrap();
        let class = StreamConfig {
            retention_ms: Some(60_000),
            extents: true,
            ..Default::default()
        };
        let opened = Node::open(config(&d, &[("acme/*", class)])).await;
        #[cfg(feature = "agents")]
        opened.unwrap();
        #[cfg(not(feature = "agents"))]
        {
            let e = opened.err().unwrap().to_string();
            assert!(e.contains("\"acme/*\"") && e.contains("extents"), "{e}");
            assert_eq!(std::fs::read_dir(d.path()).unwrap().count(), 0);
        }
    }

    pub(super) fn config(dir: &tempfile::TempDir, streams: &[(&str, StreamConfig)]) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
        c.segment_size = 16 << 10;
        for (k, s) in streams {
            c.streams.insert(k.to_string(), s.clone());
        }
        c
    }

    pub(super) fn log(stream: &str) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        }
    }

    pub(super) async fn write(node: &Arc<Node>, stream: &str, seq: u64, size: usize) {
        let b = Batch::encode(&log(stream), seq, &[(seq, &vec![seq as u8; size][..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }

    /// The first sequences of the batches a control request is answered with.
    async fn batches(node: &Arc<Node>, c: &Control) -> Vec<u64> {
        let body = Bytes::from(serde_json::to_vec(c).unwrap());
        let f = node
            .handle(Frame::new(Kind::Control, 1, body), Ident::Client)
            .await
            .unwrap();
        assert_eq!(f.kind, Kind::Batches);
        let (mut b, mut out) = (f.body, vec![]);
        while !b.is_empty() {
            let len = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            out.push(Batch::parse(b.slice(4..4 + len)).unwrap().id.first_seq);
            b = b.slice(4 + len..);
        }
        out
    }

    /// Why (an earlier change's review): a reader's dedup window goes by when the node took each batch,
    /// not by its own clock: a read that asks for times gets each batch's, in the node's order,
    /// beside the batches as a plain read gives them. One taken later reads later. A read that
    /// does not ask is answered as ever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_that_asks_for_times_gets_when_the_node_took_each_batch() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(&d, &[])).await.unwrap();
        let before = crate::store::now_ms();
        write(&node, "s", 0, 10).await;
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        write(&node, "s", 1, 10).await;
        let after = crate::store::now_ms();
        let read = |times| Control::ReadCursor {
            stream: "s".into(),
            cursor: Default::default(),
            max_bytes: 1 << 20,
            times,
        };
        let body = Bytes::from(serde_json::to_vec(&read(true)).unwrap());
        let f = node
            .handle(Frame::new(Kind::Control, 1, body), Ident::Client)
            .await
            .unwrap();
        assert_eq!(f.kind, Kind::TimedBatches);
        let (times, rest) = decode_timed_batches(f.body).unwrap();
        assert_eq!(times.len(), 2);
        assert!(
            before <= times[0] && times[0] + 30 <= times[1] && times[1] <= after,
            "{times:?}"
        );
        let plain = Bytes::from(serde_json::to_vec(&read(false)).unwrap());
        let f = node
            .handle(Frame::new(Kind::Control, 2, plain), Ident::Client)
            .await
            .unwrap();
        assert_eq!((f.kind, f.body), (Kind::Batches, rest));
    }

    /// Why (an earlier change's review): a node or a gateway of a version before times relays a client's
    /// read to the stream's holder as it came, and cannot read a `TimedBatches` answer: the
    /// error would close its connection to the holder, and every request on it. A node answers
    /// with times only on a connection whose hello says a protocol that has them; on any other
    /// it answers the read's batches as a plain read gives them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_with_times_is_answered_without_them_to_a_connection_before_them() {
        use tokio::io::AsyncWriteExt;
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(&d, &[])).await.unwrap();
        write(&node, "s", 0, 10).await;
        let read = Control::ReadCursor {
            stream: "s".into(),
            cursor: Default::default(),
            max_bytes: 1 << 20,
            times: true,
        };
        let ask = |protocol: Option<u32>| {
            let (node, read) = (node.clone(), read.clone());
            async move {
                let (client, server) = tokio::io::duplex(1 << 20);
                let (sr, sw) = tokio::io::split(server);
                tokio::spawn(node.serve_conn(Box::new(sr), Box::new(sw)));
                let (mut cr, mut cw) = tokio::io::split(client);
                let hello = Hello {
                    token: "tok".into(),
                    node_id: None,
                    incarnation: None,
                    protocol,
                };
                let mut out = BytesMut::new();
                Frame::new(Kind::Hello, 1, serde_json::to_vec(&hello).unwrap().into())
                    .encode_into(&mut out);
                Frame::new(Kind::Control, 2, serde_json::to_vec(&read).unwrap().into())
                    .encode_into(&mut out);
                cw.write_all(&out).await.unwrap();
                let mut buf = BytesMut::new();
                loop {
                    let f = crate::rpc::read_frame(&mut cr, &mut buf)
                        .await
                        .unwrap()
                        .unwrap();
                    if f.req_id == 2 {
                        return f;
                    }
                }
            }
        };
        let timed = ask(Some(PEER_PROTOCOL)).await;
        assert_eq!(timed.kind, Kind::TimedBatches);
        let (_, batches) = decode_timed_batches(timed.body).unwrap();
        for protocol in [None, Some(6)] {
            let f = ask(protocol).await;
            assert_eq!((f.kind, &f.body), (Kind::Batches, &batches), "{protocol:?}");
        }
    }

    /// Why: what streams retain in the segments the cap drops is written again at the head,
    /// and comes round to be written again. A stream that may retain most of the cap had the
    /// node rewrite its log many times over (an earlier change: 8 GB copied for a 1 GB log, the
    /// volume doubling every few minutes), with appends waiting behind the copies. The node
    /// copies no more than it takes in and cuts the rest, with `copy_ratio` unset too (a
    /// ratio of 1: staging left it unset at 0.9 of the cap, issues an earlier change and an earlier change); a stream
    /// that retains a quarter of the cap is cut nothing; and with a ratio past any stretch's
    /// copies the copies pass what was taken in.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_at_its_cap_copies_no_more_than_it_takes_in() {
        let (segment, cap) = (16u64 << 10, 128u64 << 10);
        let cases = [
            (Some(1.0), 0.9),
            (Some(0.5), 0.9),
            (None, 0.9),
            (Some(1e300), 0.9),
            (Some(1.0), 0.25),
        ];
        for (ratio, share) in cases {
            let d = tempfile::tempdir().unwrap();
            let low = StreamConfig {
                retention_bytes: Some((share * cap as f64) as u64),
                ..Default::default()
            };
            let mut c = config(&d, &[("low", low)]);
            (c.retention_bytes, c.copy_ratio) = (Some(cap), ratio);
            let node = Node::open(c).await.unwrap();
            // two bytes in three to a stream with no retention of its own; a pass every 8 KiB
            for i in 0..1_200u64 {
                write(&node, "high", 2 * i, 1_000).await;
                write(&node, "high", 2 * i + 1, 1_000).await;
                write(&node, "low", i, 1_000).await;
                if i % 3 == 2 {
                    node.apply_retention().await.unwrap();
                }
            }
            let copied = node.copied_bytes.load(Ordering::Relaxed);
            let taken = node.wal.stats.bytes.load(Ordering::Relaxed) - copied;
            let forced = node.forced.lock().get("low").copied().unwrap_or(0);
            let said = format!(
                "ratio {ratio:?}, share {share}: copied {copied}, taken {taken}, forced {forced}"
            );
            match (ratio.unwrap_or(1.0), share < 0.5) {
                (r, _) if r > 1e9 => assert!(copied > 2 * taken, "{said}"),
                (r, false) => {
                    // (a cap's worth in hand, and a group's headers)
                    let most = r * taken as f64 + (cap + segment) as f64;
                    assert!(copied as f64 <= most, "{said}");
                    assert!(forced > 0, "{said}");
                }
                (_, true) => {
                    assert_eq!(forced, 0, "{said}");
                    assert!(copied > 0, "{said}");
                    let kept = node.store.stream_bytes("low");
                    assert!(
                        kept as f64 >= 0.8 * share * cap as f64,
                        "kept {kept}, {said}"
                    );
                }
            }
        }
    }

    /// Why: a delete's rewrite copies what every stream holds in the segments it dooms, past
    /// the cap's rule (none of it is the cap's to drop: the Followed model in crates/models/src/deletes.rs). Counted as
    /// copies the bound spent, a large one left the node no credit, and the passes after it
    /// cut a stream that fits. The rewrite spends none of the credit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_s_rewrite_spends_none_of_the_copy_credit() {
        let cap = 128u64 << 10;
        let d = tempfile::tempdir().unwrap();
        let low = StreamConfig {
            retention_bytes: Some(cap * 2 / 5),
            ..Default::default()
        };
        let mut c = config(&d, &[("low", low)]);
        (c.retention_bytes, c.copy_ratio, c.delete_within_ms) = (Some(cap), Some(1.0), 0);
        let node = Node::open(c).await.unwrap();
        // (room on the volume for the rewrite, whatever the machine has)
        node.free_seen.store(u64::MAX - 1, Ordering::Relaxed);
        for i in 0..30 {
            write(&node, "low", i, 1_000).await;
        }
        for i in 0..20 {
            write(&node, "high", i, 1_000).await;
        }
        for i in 0..10 {
            write(&node, "gone", i, 1_000).await;
        }
        node.delete_stream("gone").await.unwrap();
        // (the first pass seals the segment the delete's bytes are in, the next rewrites)
        node.apply_retention().await.unwrap();
        node.apply_retention().await.unwrap();
        let copied = node.copied_bytes.load(Ordering::Relaxed);
        assert!(copied > 45_000, "the rewrite copied the others: {copied}");
        assert_eq!(node.copy_room(), cap, "the rewrite spent credit");
        for i in 20..400 {
            write(&node, "high", i, 1_000).await;
            if i % 4 == 0 {
                node.apply_retention().await.unwrap();
            }
        }
        let forced = node.forced.lock().get("low").copied().unwrap_or(0);
        assert_eq!(forced, 0, "a stream that fits was cut");
        let read = Control::ReadCursor {
            stream: "low".into(),
            cursor: Default::default(),
            max_bytes: 1 << 20,
            times: false,
        };
        assert_eq!(batches(&node, &read).await.len(), 30, "the stream is whole");
    }

    /// Why: the bound must take nothing of a stream that fits, whatever the node has been
    /// through. A stream of a quarter of the cap that was written and went quiet lies
    /// together at the log's old end; the cap reaches it just after a restart, and its copies
    /// need more than the node has taken in since. A credit counted since the start cut it
    /// there, on every replica an upgrade restarts (`store/MC_copybound_restart`): a
    /// node starts with the whole credit instead. And a ratio that is no ratio is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restart_costs_a_stream_that_fits_nothing_under_the_bound() {
        let cap = 128u64 << 10;
        let d = tempfile::tempdir().unwrap();
        let quiet = StreamConfig {
            retention_bytes: Some(cap / 4),
            ..Default::default()
        };
        let mut c = config(&d, &[("quiet", quiet)]);
        (c.retention_bytes, c.copy_ratio) = (Some(cap), Some(1.0));
        let node = Node::open(c.clone()).await.unwrap();
        // the stream's quarter of the cap, then others' appends to just short of the cap
        for i in 0..25 {
            write(&node, "quiet", i, 1_000).await;
        }
        for i in 0..40 {
            write(&node, "high", i, 1_000).await;
        }
        node.apply_retention().await.unwrap();
        assert_eq!(
            node.copied_bytes.load(Ordering::Relaxed),
            0,
            "not at the cap yet"
        );
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(node);
        let node = Node::open(c.clone()).await.unwrap();
        // the cap comes round to the stream's run while the node has taken in little
        for i in 40..400 {
            write(&node, "high", i, 1_000).await;
            if i % 4 == 0 {
                node.apply_retention().await.unwrap();
            }
        }
        let forced = node.forced.lock().get("quiet").copied().unwrap_or(0);
        assert_eq!(forced, 0, "cut after the restart");
        assert!(
            node.copied_bytes.load(Ordering::Relaxed) >= 25_000,
            "it was copied"
        );
        let read = Control::ReadCursor {
            stream: "quiet".into(),
            cursor: Default::default(),
            max_bytes: 1 << 20,
            times: false,
        };
        assert_eq!(batches(&node, &read).await.len(), 25, "the stream is whole");
    }

    /// Why: `copy_ratio` is an operator's number. One that is no ratio must stop the node,
    /// not be read as some bound; 0 is one (copy a cap's worth, then nothing); and the
    /// warning about what streams may retain must go by the ratio set, or a node told to
    /// copy a quarter of what it takes in is warned of nothing until its streams are cut.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_ratio_is_a_number_of_zero_or_more_and_moves_the_warning() {
        for bad in [-1.0, -0.001, f64::NAN, f64::INFINITY] {
            let d = tempfile::tempdir().unwrap();
            let mut c = config(&d, &[]);
            c.copy_ratio = Some(bad);
            let e = Node::open(c).await.err().expect("refused");
            assert!(e.to_string().contains("copy_ratio"), "{e}");
        }
        for ok in [0.0, 0.25, 1e300] {
            let d = tempfile::tempdir().unwrap();
            let mut c = config(&d, &[]);
            (c.copy_ratio, c.retention_bytes) = (Some(ok), Some(1 << 20));
            let node = Node::open(c).await.unwrap();
            // (a ratio past any stretch's copies is no bound: not even a cap's worth a pass)
            let room = node.copy_room();
            assert_eq!(room == u64::MAX, ok == 1e300, "{ok}: {room}");
        }
        let d = tempfile::tempdir().unwrap();
        let third = StreamConfig {
            retention_bytes: Some(300),
            ..Default::default()
        };
        let mut c = config(&d, &[("s", third)]);
        c.retention_bytes = Some(1_000);
        assert_eq!(
            (c.retained_share_fits(), c.retained_share_warning()),
            (0.5, None)
        );
        c.copy_ratio = Some(1.0);
        assert_eq!(
            (c.retained_share_fits(), c.retained_share_warning()),
            (0.5, None)
        );
        // a quarter of what it takes in: a fifth of the cap fits, and 30% does not
        c.copy_ratio = Some(0.25);
        assert_eq!(c.retained_share_fits(), 0.2);
        let w = c.retained_share_warning().expect("warned");
        assert!(
            w.contains("30% of the node's cap") && w.contains("under 20%"),
            "{w}"
        );
        c.copy_ratio = Some(0.0);
        assert_eq!(c.retained_share_fits(), 0.0);
        // no bound: past half of the cap it rewrites more than it takes in, and is told so
        c.copy_ratio = Some(1e300);
        c.streams.get_mut("s").unwrap().retention_bytes = Some(600);
        assert_eq!(c.retained_share_fits(), 0.5);
        let w = c.retained_share_warning().expect("warned");
        assert!(
            w.contains("60% of the node's cap") && w.contains("rewrites"),
            "{w}"
        );
    }

    /// Why: the bound is on a stretch, not on the node's life. A node that takes in for long
    /// with nothing to copy must not bank the right to rewrite its log many times over once
    /// a stream comes to retain most of the cap: its credit is never more than a cap's worth
    /// (`store/MC_copybound_hoard`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_long_quiet_stretch_banks_no_more_credit_than_a_cap_s_worth() {
        let (segment, cap) = (16u64 << 10, 128u64 << 10);
        let d = tempfile::tempdir().unwrap();
        let low = StreamConfig {
            retention_bytes: Some(cap * 9 / 10),
            ..Default::default()
        };
        let mut c = config(&d, &[("low", low)]);
        (c.retention_bytes, c.copy_ratio) = (Some(cap), Some(1.0));
        let node = Node::open(c).await.unwrap();
        // eight caps' worth taken in with nothing to copy
        for i in 0..1_000u64 {
            write(&node, "high", i, 1_000).await;
            if i % 8 == 7 {
                node.apply_retention().await.unwrap();
            }
        }
        let counted = |n: &Node| {
            let copied = n.copied_bytes.load(Ordering::Relaxed);
            (copied, n.wal.stats.bytes.load(Ordering::Relaxed) - copied)
        };
        let (copied0, taken0) = counted(&node);
        assert_eq!(copied0, 0);
        // then a stream that may retain most of the cap
        for i in 0..600u64 {
            write(&node, "high", 1_000 + 2 * i, 1_000).await;
            write(&node, "high", 1_001 + 2 * i, 1_000).await;
            write(&node, "low", i, 1_000).await;
            if i % 3 == 2 {
                node.apply_retention().await.unwrap();
            }
        }
        let (copied, taken) = counted(&node);
        let (copied, taken) = (copied - copied0, taken - taken0);
        assert!(
            copied <= taken + cap + segment,
            "copied {copied} in a stretch that took in {taken}"
        );
        assert!(
            copied > taken / 2,
            "the bound was reached: {copied} of {taken}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_class_cannot_be_compacted() {
        // Why: a compacted stream's newest values live in RAM per configured name; a class of
        // them would be accepted and then compact nothing.
        let d = tempfile::tempdir().unwrap();
        let compacted = StreamConfig {
            compacted: true,
            ..Default::default()
        };
        let e = Node::open(config(&d, &[("state/*", compacted.clone())])).await;
        assert!(e.err().unwrap().to_string().contains("state/*"));
        // a stream named so, and a class that is not compacted beside a compacted stream
        let ok = [("state", compacted), ("s/*", Default::default())];
        Node::open(config(&d, &ok)).await.unwrap();
    }

    /// Why: a list names the streams with its prefix after `after`, in order, at most `limit`
    /// and whether there are more; a stream in RAM whose every batch is past its age is
    /// trimmed then, as a read of it would be, and not named. A list trims only the streams it
    /// could name: another stream is left to its own reads and the passes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_names_the_streams_it_asks_for_and_none_past_its_age() {
        let d = tempfile::tempdir().unwrap();
        let old = StreamConfig {
            retention_ms: Some(50),
            ..Default::default()
        };
        let node = Node::open(config(&d, &[("old/*", old)])).await.unwrap();
        for s in ["new/1", "new/2", "new/3", "old/1", "other"] {
            write(&node, s, 0, 100).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let names = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let held = node.store.totals();
        let page = node.streams_here("new/", "", 2).unwrap();
        assert_eq!(page, (names(&["new/1", "new/2"]), true));
        assert_eq!(node.store.totals(), held, "old/1 trimmed by a list of new/");
        let page = node.streams_here("new/", "new/1", 10).unwrap();
        assert_eq!(page, (names(&["new/2", "new/3"]), false));
        assert_eq!(node.streams_here("old/", "", 10).unwrap(), (vec![], false));
        assert_ne!(node.store.totals(), held, "old/1 trimmed by a list of old/");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_read_serves_what_is_past_a_stream_s_age_limit_though_no_pass_ran() {
        // Why: the passes trim the streams in RAM. A stream idle on disk is not walked by them
        // (there may be millions), so every read of a stream applies its retention first:
        // nothing past its age limit is served, whether its retention is its own or a class's.
        let d = tempfile::tempdir().unwrap();
        // (the limit is on the wall clock: long enough that writing the streams and a pass
        // fit well within it on a busy machine)
        let limit = Duration::from_secs(4);
        let old = StreamConfig {
            retention_ms: Some(limit.as_millis() as u64),
            ..Default::default()
        };
        let mut c = config(&d, &[("s/*", old.clone()), ("named", old)]);
        (c.dormant_after_ms, c.hot_streams_bytes) = (0, 0);
        let node = Node::open(c).await.unwrap();
        let streams = ["s/1", "s/2", "s/3", "s/4", "s/5", "s/6", "named", "free"];
        let started = crate::clock::now();
        for s in streams {
            write(&node, s, 0, 100).await;
        }
        // (the limit runs from each batch's own append: the wait below is from the last one)
        let written = crate::clock::now();
        // sealed, absorbed and out of RAM, as a session stream is a while after its last event
        for seq in 0..8 {
            write(&node, "filler", seq, 5_000).await;
        }
        node.apply_retention().await.unwrap();
        assert_eq!(
            node.store.streams_in_ram(),
            ["filler"],
            "the others idle on disk"
        );
        // the pass forgot nothing, and nothing does while they are idle: what follows is the
        // reads' doing. (Unless the machine took most of the limit to get here: then the pass
        // may have trimmed, and the reads below are still held to serving nothing.)
        let in_time = crate::clock::elapsed(started) < limit / 2;
        if in_time {
            assert_eq!(
                node.store.totals().0,
                streams.len() as u64 + 8,
                "all retained"
            );
        }
        tokio::time::sleep(
            (limit + Duration::from_millis(100)).saturating_sub(crate::clock::elapsed(written)),
        )
        .await;
        if in_time {
            assert_eq!(
                node.store.totals().0,
                streams.len() as u64 + 8,
                "idle: nothing trims them"
            );
        }
        let by_id = Control::Fetch {
            ids: vec![BatchId {
                log: log("s/6"),
                first_seq: 0,
            }],
        };
        assert_eq!(batches(&node, &by_id).await, [0u64; 0]);
        let cursor = |stream: &str| Control::ReadCursor {
            stream: stream.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let fetch = |stream: &str| Control::FetchLog {
            log: log(stream),
            from_seq: 0,
            max_bytes: 1 << 20,
            times: false,
        };
        assert_eq!(batches(&node, &cursor("s/1")).await, [0u64; 0]);
        assert_eq!(batches(&node, &fetch("s/2")).await, [0u64; 0]);
        let read = Control::Read {
            stream: "s/3".into(),
            from_time_us: 0,
            limit: 10,
        };
        match node.control(read, Ident::Client).await.unwrap() {
            ControlResp::Read { events, .. } => assert!(events.is_empty()),
            r => panic!("{r:?}"),
        }
        // a seek to the stream's oldest finds its log already past the batch
        let at = Control::CursorAt {
            stream: "s/4".into(),
            time_ms: 0,
        };
        match node.control(at, Ident::Client).await.unwrap() {
            ControlResp::Cursor { cursor } => assert_eq!(cursor.unwrap(), [("w".into(), 1, 1)]),
            r => panic!("{r:?}"),
        }
        // a live feed of the stream from its start
        let (tx, mut rx) = mpsc::channel(8);
        let sub = Subscribe {
            stream: "s/5".into(),
            cursor: vec![],
        };
        let body = Bytes::from(serde_json::to_vec(&sub).unwrap());
        let feed = tokio::spawn(node.clone().push_loop(
            Frame::new(Kind::Subscribe, 7, body),
            Ident::Client,
            tx,
        ));
        assert!(rx.recv().await.unwrap().body.is_empty(), "the feed's start");
        write(&node, "s/5", 1, 100).await;
        let pushed = Batch::parse(rx.recv().await.unwrap().body).unwrap();
        assert_eq!(pushed.id.first_seq, 1, "not the batch past its age limit");
        drop(rx);
        feed.await.unwrap();
        // a stream's own retention holds for a read just the same, and none means all is kept
        assert_eq!(batches(&node, &cursor("named")).await, [0u64; 0]);
        assert_eq!(batches(&node, &cursor("free")).await, [0]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_trims_a_class_s_streams_in_ram_and_loads_no_idle_one() {
        // Why: a class may have millions of streams, most of them idle on disk. A pass must
        // cost nothing per idle stream, and still hold every stream being written to its
        // class's bytes.
        let d = tempfile::tempdir().unwrap();
        let small = StreamConfig {
            retention_bytes: Some(1_000),
            ..Default::default()
        };
        let mut c = config(&d, &[("s/*", small)]);
        (c.dormant_after_ms, c.hot_streams_bytes) = (0, 0);
        let node = Node::open(c).await.unwrap();
        write(&node, "s/idle", 0, 100).await;
        for seq in 0..8 {
            write(&node, "filler", seq, 5_000).await;
        }
        node.apply_retention().await.unwrap();
        let loads = node.store.hot_stats().loads;
        for seq in 0..4 {
            write(&node, "s/busy", seq, 400).await;
        }
        node.apply_retention().await.unwrap();
        assert_eq!(
            node.store.hot_stats().loads,
            loads,
            "the idle stream stayed on disk"
        );
        let held = node.store.stream_bytes("s/busy");
        assert!(
            held <= 1_000 && held > 400,
            "within its class's bytes: {held}"
        );
        let idle = Batch::encode(&log("s/idle"), 0, &[(0, &[0u8; 100][..])]).unwrap();
        assert_eq!(node.store.stream_bytes("s/idle"), idle.len() as u64, "kept");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_segment_whose_index_does_not_read_goes_with_the_cap_as_before_classes() {
        // Why: the cap protects the disk. The cleaner reads a segment's index for the class
        // streams in it; an index that does not read must not fail the pass (every later pass
        // would fail at it too): what that segment holds is not copied and goes with it.
        let d = tempfile::tempdir().unwrap();
        let all = StreamConfig {
            retention_bytes: Some(1 << 30),
            ..Default::default()
        };
        let mut c = config(&d, &[("s/*", all)]);
        let cap = 3 * (16 << 10);
        (c.retention_bytes, c.tail_cache_bytes) = (Some(cap), 0);
        let node = Node::open(c).await.unwrap();
        for seq in 0..40 {
            write(&node, "s/1", seq, 3_000).await;
        }
        node.wal.wait_index();
        for e in std::fs::read_dir(d.path().join("log")).unwrap() {
            let p = e.unwrap().path();
            if p.extension().is_some_and(|x| x == "idx") {
                std::fs::File::options()
                    .write(true)
                    .open(p)
                    .unwrap()
                    .set_len(0)
                    .unwrap();
            }
        }
        for _ in 0..2 {
            node.apply_retention().await.unwrap();
        }
        let bytes = node.wal.stats.log_bytes.load(Ordering::Relaxed);
        assert!(bytes <= cap, "log {bytes} over the cap {cap}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_cap_cuts_no_owned_stream_past_its_checkpoint_and_goes_on_to_others() {
        // Why: a checkpoint suspends its stream's own retention, so an owned stream grows until
        // it is the node's biggest; the cap's cut that then took its checkpoint would leave the
        // node's copy advertising one it no longer holds (F1-4, model rule `keep_checkpoint`).
        // The cut stops at the checkpoint and goes on to the other streams.
        let d = tempfile::tempdir().unwrap();
        let all = StreamConfig {
            retention_bytes: Some(1 << 30),
            ..Default::default()
        };
        let mut c = config(&d, &[("own", all.clone()), ("other", all)]);
        c.retention_bytes = Some(4 * (16 << 10));
        let node = Node::open(c).await.unwrap();
        node.store.keep("own", Some(10));
        for seq in 0..40 {
            for s in ["own", "other"] {
                write(&node, s, seq, 3_000).await;
            }
            node.apply_retention().await.unwrap();
        }
        let first = |s| node.store.ids(&log(s), 0, 1).unwrap()[0].0;
        assert_eq!(first("own"), 10, "the cut stopped at the checkpoint");
        assert!(
            first("other") > 10,
            "and cut the other stream: from {}",
            first("other")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn in_one_pass_the_cap_goes_on_past_an_owned_stream_it_cannot_cut() {
        // Why: an owned stream whose checkpoint keeps all it holds stays the node's biggest
        // after the cap has cut what it may; the pass goes on to the next stream then, not
        // stop (a mutant of the fall-through that broke off the pass was missed: the test above
        // spreads its cuts over 40 passes).
        let d = tempfile::tempdir().unwrap();
        let all = StreamConfig {
            retention_bytes: Some(1 << 30),
            ..Default::default()
        };
        let mut c = config(&d, &[("own", all.clone()), ("other", all)]);
        c.retention_bytes = Some(4 * (16 << 10));
        let node = Node::open(c).await.unwrap();
        node.store.keep("own", Some(0));
        for seq in 0..40 {
            write(&node, "own", seq, 3_000).await;
        }
        for seq in 0..16 {
            write(&node, "other", seq, 3_000).await;
        }
        node.apply_retention().await.unwrap();
        let first = |s| node.store.ids(&log(s), 0, 1).unwrap().first().map(|x| x.0);
        assert_eq!(first("own"), Some(0), "the checkpoint keeps it whole");
        assert_ne!(
            first("other"),
            Some(0),
            "the same pass cut the other stream"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_cap_s_forced_cuts_of_a_class_are_one_series() {
        // Why: a metric labelled by stream grows without bound with a stream per session. What
        // the node cap cuts from streams that still retained it is counted under their class.
        let d = tempfile::tempdir().unwrap();
        let all = StreamConfig {
            retention_bytes: Some(1 << 30),
            ..Default::default()
        };
        let mut c = config(&d, &[("s/*", all.clone()), ("named", all)]);
        c.retention_bytes = Some(4 * (16 << 10));
        let node = Node::open(c).await.unwrap();
        for seq in 0..40 {
            for s in ["s/1", "s/2", "named"] {
                write(&node, s, seq, 3_000).await;
            }
            node.apply_retention().await.unwrap();
        }
        let forced: Vec<String> = node.forced.lock().keys().cloned().collect();
        assert_eq!(forced, ["named", "s/*"]);
        assert!(node.forced.lock().values().all(|&n| n > 0 && n < 120));
        assert!(
            node.metrics()
                .contains("icecore_retention_forced_total{stream=\"s/*\"}")
        );
    }
}

#[cfg(test)]
mod props_delete {
    // Most of these tests are of the Enterprise edition; its helpers go unused without it.
    #![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]

    use super::*;

    use proptest::prelude::*;

    proptest! {
        /// Why: a delete deletes the writer logs below its floor, so the floor must be above
        /// every one the nodes asked hold (or an acknowledged batch survives its delete), and
        /// no lower than the floor the stream has here (a second delete never returns less
        /// than the first deleted). The lowest such, and no clock: a writer's epoch is its
        /// own choice (a clock in seconds, a counter), and a floor at the node's clock in
        /// nanoseconds would shut every such writer out of the name for good.
        #[test]
        fn a_delete_s_floor_is_just_above_every_writer_log_and_never_below_the_last(
            held in prop_oneof![Just(0), any::<u64>()],
            epochs in prop::collection::vec(prop_oneof![0u64..9, any::<u64>()], 0..5),
            last: bool,
        ) {
            let epochs: Vec<u64> = epochs.into_iter().chain(last.then_some(u64::MAX)).collect();
            match delete_floor(held, &epochs) {
                Ok(f) => {
                    prop_assert!(!last && f >= held && epochs.iter().all(|&e| e < f));
                    prop_assert!(f == held || epochs.contains(&(f - 1)), "the lowest such");
                }
                Err(_) => prop_assert!(epochs.contains(&u64::MAX)),
            }
        }
    }

    fn batch(stream: &str, epoch: u64, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    fn seqs(node: &Node, stream: &str) -> Vec<(u64, u64)> {
        let (bs, _) = node
            .store
            .read_cursor(stream, &Cursor::new(), 1 << 20)
            .unwrap();
        (bs.into_iter().map(|b| Batch::parse(b).unwrap().id))
            .map(|id| (id.log.epoch, id.first_seq))
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_client_appends_to_the_node_s_own_streams() {
        // Why: the floors' stream and the readers' positions are the node's own records, and
        // a delete applies when its record is durable, whoever wrote it. A client that could
        // append there (the unscoped token could) deleted any stream below any epoch, the
        // last one included (a name no writer can use again), thousands a batch, past every
        // check `Control::Delete` makes. Only the node writes them.
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let node = Node::open(c).await.unwrap();
        assert!(node.append(1, batch("s", 1, 0)).await.is_success());
        let floors = LogId {
            stream: FLOORS.into(),
            writer: "x".into(),
            epoch: 1,
        };
        let forged = Batch::encode(&floors, 0, &[(0, &encode_floor("s", u64::MAX)[..])]).unwrap();
        for b in [forged, batch(POSITIONS, 1, 0), batch("__anything", 1, 0)] {
            for ident in [Ident::Client, Ident::Peer(1, 0)] {
                let f = Frame::new(Kind::Append, 1, encode_append(1, &b));
                let ack = parse_frame_ack(&node.handle(f, ident).await.unwrap()).unwrap();
                assert_eq!(ack.status, AckStatus::Rejected, "{ident:?}");
            }
        }
        assert_eq!((node.store.floor("s"), seqs(&node, "s")), (0, vec![(1, 0)]));
        assert!(node.store.lsns(FLOORS).is_empty() && node.store.lsns("__anything").is_empty());
        // a name that only looks alike is a stream as any other, and a batch too short to
        // name one is refused as ever
        let f = Frame::new(Kind::Append, 1, encode_append(1, &batch("_s", 1, 0)));
        let ack = parse_frame_ack(&node.handle(f, Ident::Client).await.unwrap()).unwrap();
        assert!(ack.is_success());
        for short in [&b"PCB2"[..], b"PCB2\x09", b"PCB2\x02\x00_"] {
            let f = Frame::new(
                Kind::Append,
                1,
                encode_append(1, &Bytes::from_static(short)),
            );
            let ack = parse_frame_ack(&node.handle(f, Ident::Client).await.unwrap()).unwrap();
            assert_eq!(ack.status, AckStatus::Rejected);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_takes_a_compacted_stream_s_values_and_the_stream_s_dedup_ids() {
        // Why: what the node keeps of a stream outside its log is deleted with it. A compacted
        // stream's newest values were still served (`latest`), from RAM and after a restart
        // from the snapshot, and a deleted value with a later event time hid the new
        // writer's. The stream's dedup ids were kept, so an event written again to the new
        // stream of the name within the window was acknowledged and dropped; a restart
        // rebuilt them from the deleted records still in the log.
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        c.dedup_window_ms = Some(300_000); // (off unless configured: the stream's ids go too)
        let compacted = StreamConfig {
            compacted: true,
            ..Default::default()
        };
        c.streams.insert("kv".into(), compacted);
        let keyed = |stream: &str, epoch, seq, time, v: &[u8]| {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch,
            };
            Batch::encode_keyed(&log, seq, &[(time, b"k", v)]).unwrap()
        };
        let dropped = |node: &Node| node.dedup_dropped.load(Ordering::Relaxed);
        let node = Node::open(c.clone()).await.unwrap();
        for stream in ["kv", "ev", "ev2"] {
            assert!(
                node.append(1, keyed(stream, 1, 0, 900, b"old"))
                    .await
                    .is_success()
            );
        }
        // (its ids are known: the same event again is dropped)
        node.append(1, keyed("ev", 1, 1, 900, b"old")).await;
        assert_eq!(dropped(&node), 1);
        node.apply_retention().await.unwrap(); // the snapshot holds the value
        for stream in ["kv", "ev", "ev2"] {
            assert_eq!(node.delete_stream(stream).await.unwrap(), 2);
        }
        assert_eq!(node.latest("kv"), vec![]);
        // new writers: an earlier event time than the deleted value's, and the same id
        assert!(
            node.append(1, keyed("kv", 5, 0, 1, b"new"))
                .await
                .is_success()
        );
        let new = vec![(b"k".to_vec(), Bytes::from_static(b"new"))];
        assert_eq!(node.latest("kv"), new);
        // (a writer at the floor's own epoch is the new stream's)
        assert!(
            node.append(1, keyed("ev", 2, 0, 1, b"new"))
                .await
                .is_success()
        );
        assert_eq!((seqs(&node, "ev"), dropped(&node)), (vec![(2, 0)], 1));
        // a batch of the deleted writer, durable after the delete, changes no value
        node.compacted_durable(&Batch::parse(keyed("kv", 1, 1, 950, b"late")).unwrap(), 0);
        assert_eq!(node.latest("kv"), new);
        // across a restart, with the snapshot from before the delete and the deleted records
        // still in the log
        drop(node);
        tokio::time::sleep(Duration::from_millis(300)).await; // the WAL thread releases its lock
        let node = Node::open(c).await.unwrap();
        assert_eq!(node.latest("kv"), new);
        assert!(
            node.append(1, keyed("ev2", 5, 0, 1, b"new"))
                .await
                .is_success()
        );
        assert_eq!((seqs(&node, "ev2"), dropped(&node)), (vec![(5, 0)], 0));
        // and the new stream's ids are known again: its event sent twice is dropped
        node.append(1, keyed("ev", 2, 1, 1, b"new")).await;
        assert_eq!(dropped(&node), 1);
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_deleted_stream_is_gone_for_good_and_a_new_one_of_its_name_works() {
        // Why: a delete on request (a user's session, erased) must leave nothing of the stream
        // readable and take nothing of it back, across a restart, while the name stays usable
        // for writers that start after it and other streams are untouched.
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        (c.segment_size, c.peer_token) = (1 << 20, Some("peers".into()));
        c.tokens = vec![TokenConfig {
            token: "acme".into(),
            prefixes: vec!["acme/".into()],
            read: true,
            write: true,
            append_bytes_per_s: None,
        }];
        let node = Node::open(c.clone()).await.unwrap();
        // (writer "w" starts again at epoch 2 once epoch 1 is done: a writer name is one
        // producer at a time, the CursorBound model in crates/models/src/cursor.rs, Fence)
        for epoch in [1, 2] {
            for seq in 0..3 {
                assert!(
                    node.append(1, batch("acme/s", epoch, seq))
                        .await
                        .is_success()
                );
            }
        }
        for seq in 0..3 {
            assert!(
                node.append(1, batch("acme/other", 1, seq))
                    .await
                    .is_success()
            );
        }
        // a tenant deletes its own streams and no one else's; the node's own and names that
        // are no stream's are refused
        assert!(delete(&node, Ident::Scoped(0), "beta/s").await.is_err());
        let long = "x".repeat(MAX_NAME + 1);
        for bad in ["", "__positions", FLOORS, &long] {
            let e = delete(&node, Ident::Client, bad)
                .await
                .err()
                .unwrap()
                .to_string();
            assert!(e.contains("cannot delete"), "{bad:?}: {e}");
        }
        assert_eq!(seqs(&node, "acme/s").len(), 6);
        let floor = delete(&node, Ident::Scoped(0), "acme/s").await.unwrap();
        assert_eq!(floor, 3, "just above its writers' epochs, 1 and 2");
        assert_eq!(node.store.floor("acme/s"), floor);
        assert_eq!(seqs(&node, "acme/s"), []);
        assert_eq!(seqs(&node, "acme/other").len(), 3);
        // a retry of what it held, and more of its writers: refused, nothing stored
        for b in [
            batch("acme/s", 1, 0),
            batch("acme/s", 2, 3),
            batch("acme/s", floor - 1, 0),
        ] {
            assert!(!node.append(1, b).await.is_success());
        }
        assert_eq!(seqs(&node, "acme/s"), []);
        // a writer with an epoch at the floor or above writes a new stream of the name: one
        // whose epoch is a counter, and one whose epoch is its clock
        let (new, max) = (now_ns(), "y".repeat(MAX_NAME));
        assert!(node.append(1, batch("acme/s", floor, 0)).await.is_success());
        assert!(node.append(1, batch("acme/s", new, 0)).await.is_success());
        assert_eq!(seqs(&node, "acme/s"), [(floor, 0), (new, 0)]);
        // a second delete takes those too, with a floor above them, and one more changes
        // nothing; a stream nobody wrote has nothing to delete, whatever its name's length
        let again = delete(&node, Ident::Client, "acme/s").await.unwrap();
        assert_eq!(again, new + 1);
        assert_eq!(seqs(&node, "acme/s"), []);
        assert_eq!(delete(&node, Ident::Client, "acme/s").await.unwrap(), again);
        for never in [&max[..], "never"] {
            assert_eq!(delete(&node, Ident::Client, never).await.unwrap(), 0);
            assert!(node.append(1, batch(never, 0, 0)).await.is_success());
        }
        let records = node.store.lsns(FLOORS).len();
        assert_eq!(
            records, 3,
            "one per delete that deleted, or may have elsewhere"
        );
        // across a restart: the floors, what they deleted, and what they did not
        node.apply_retention().await.unwrap();
        assert!(node.append(1, batch("acme/s", again, 0)).await.is_success());
        drop(node);
        tokio::time::sleep(Duration::from_millis(300)).await; // the WAL thread releases its lock
        let node = Node::open(c).await.unwrap();
        assert_eq!(node.store.floor("acme/s"), again);
        assert_eq!(seqs(&node, "acme/s"), [(again, 0)]);
        assert_eq!(seqs(&node, "acme/other").len(), 3);
        assert!(!node.append(1, batch("acme/s", 2, 9)).await.is_success());
        assert_eq!(seqs(&node, "never"), [(0, 0)]);
    }

    async fn delete(node: &Arc<Node>, ident: Ident, stream: &str) -> Result<u64> {
        let c = Control::Delete {
            stream: stream.into(),
        };
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        let f = node
            .handle(Frame::new(Kind::Control, 1, body), ident)
            .await?;
        match serde_json::from_slice(&f.body)? {
            ControlResp::Deleted { epoch } => Ok(epoch),
            r => bail!("{r:?}"),
        }
    }
}

#[cfg(test)]
mod props_snapshot {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_latest_answer_gives_each_value_s_order() {
        // Why: a put is acknowledged on two of three nodes, so a client reads the newest
        // values of more than one node (crates/models/src/latest.rs, `NewestAcked`), and keeps
        // each key's newest only by the order the node keeps it by: (time, writer, epoch, seq).
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let compacted = StreamConfig {
            compacted: true,
            ..Default::default()
        };
        c.streams.insert("kv".into(), compacted);
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "kv".into(),
            writer: "w".into(),
            epoch: 7,
        };
        let b = Batch::encode_keyed(&log, 0, &[(900, b"a", b"1"), (5, b"b", b"2")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let r = node
            .control(
                Control::Latest {
                    stream: "kv".into(),
                },
                Ident::Client,
            )
            .await;
        let ControlResp::Latest {
            entries,
            order,
            floor,
        } = r.unwrap()
        else {
            panic!("not latest");
        };
        assert_eq!(
            entries,
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"2".to_vec())
            ]
        );
        assert_eq!(order, vec![(900, "w".into(), 7, 0), (5, "w".into(), 7, 1)]);
        assert_eq!(floor, 0);
        // and its floor: a value below another node's floor is a deleted one, which a node that
        // has not heard of the delete still gives (crates/models/src/latest.rs, `floors`)
        let deleted = node.delete_stream("kv").await.unwrap();
        let r = node
            .control(
                Control::Latest {
                    stream: "kv".into(),
                },
                Ident::Client,
            )
            .await;
        let ControlResp::Latest { entries, floor, .. } = r.unwrap() else {
            panic!("not latest");
        };
        assert_eq!((entries, floor), (vec![], deleted));
        assert!(deleted > 7);
    }

    #[test]
    fn a_format_1_snapshot_is_refused_naming_its_format() {
        // Why: format 1 (PCS1, no read order) was written only before read-order compaction
        //, by no release kept since (features/upgrade.feature). It is refused loudly,
        // naming what it is and what this node reads, never read as format 2.
        let mut b = b"PCS1".to_vec();
        b.extend_from_slice(&1u64.to_le_bytes());
        b.extend_from_slice(&1u16.to_le_bytes());
        b.extend_from_slice(b"k");
        b.extend_from_slice(&42u64.to_le_bytes()); // lsn
        b.extend_from_slice(&3u32.to_le_bytes());
        b.extend_from_slice(b"old");
        let c = crc32c::crc32c(&b);
        b.extend_from_slice(&c.to_le_bytes());
        let e = decode_snapshot(&b).unwrap_err().to_string();
        assert!(
            e.contains("format 1 (PCS1)") && e.contains("reads format 2"),
            "{e}"
        );
        let mut bad = b.clone();
        bad[0] = b'X';
        assert!(
            decode_snapshot(&bad).is_err(),
            "an unknown format is refused"
        );
    }
}

#[cfg(test)]
mod props_restart {
    use super::*;

    use proptest::prelude::*;

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    }

    fn config(dir: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.segment_size = 8 << 10;
        c.target_copies = 1;
        c.dormant_after_ms = 0;
        c
    }

    /// Why: dedup is the operator's choice. A config that does not set `dedup_window_ms`
    /// stores a keyed duplicate, holds no ids, and so has no window to rebuild at a restart
    /// (the rebuild of an earlier change).
    #[test]
    fn a_config_without_a_dedup_window_stores_a_keyed_duplicate() {
        let d = tempfile::tempdir().unwrap();
        rt().block_on(async {
            let node = Node::open(config(d.path())).await.unwrap();
            for w in ["a", "b"] {
                let log = LogId {
                    stream: "raw".into(),
                    writer: w.into(),
                    epoch: 1,
                };
                let b = Batch::encode_keyed(&log, 0, &[(0, &b"t1"[..], &b"x"[..])]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
            assert!(node.dedup.lock().is_none());
            assert_eq!(node.store.totals().1, 2, "both events stored");
        });
    }

    /// Why: a node shut down for a restart in the process is still held by its listeners'
    /// tasks: `shutdown` frees its log's directory and its port whoever holds it (`stop`, then
    /// `Wal::close`), and it takes no write after.
    #[test]
    fn a_node_shut_down_lets_its_log_and_port_go_while_it_is_still_held() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        c.listen_tcp = Some(free.local_addr().unwrap());
        drop(free);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = |seq| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
        rt().block_on(async {
            let node = Node::start(c.clone()).await.unwrap();
            assert!(node.append(1, b(0)).await.is_success());
            assert!(Arc::strong_count(&node) > 1, "its listener holds it");
            node.shutdown().await;
            let wal = open_wal(c.storage(), Duration::ZERO).await.unwrap();
            assert_eq!(wal.reader.next_lsn(), 1);
            assert!(!node.append(1, b(1)).await.is_success());
            let addr = c.listen_tcp.unwrap();
            let mut bound = std::net::TcpListener::bind(addr);
            for _ in 0..50 {
                if bound.is_ok() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
                bound = std::net::TcpListener::bind(addr);
            }
            assert!(bound.is_ok(), "{addr} is still bound");
        });
    }

    /// Why: two nodes on one data directory would both write its log (the codebase audit of
    /// 2026-11-27, finding 2). A second node's start refuses while the first holds it, saying
    /// so, and the first goes on taking appends; a node opened again in one process waits for
    /// the one before to let go.
    #[test]
    fn a_second_node_on_a_data_directory_waits_for_the_first_or_refuses() {
        let d = tempfile::tempdir().unwrap();
        let c = config(d.path());
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = |seq| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
        rt().block_on(async {
            let node = Node::open(c.clone()).await.unwrap();
            assert!(node.append(1, b(0)).await.is_success());
            let e = open_wal(c.storage(), Duration::ZERO).await.err().unwrap();
            assert!(format!("{e:#}").contains("another node holds"), "{e:#}");
            // (and only that: a log that does not open for another reason says so)
            let other = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(other.path().join("log")).unwrap();
            std::fs::write(other.path().join("log/MANIFEST"), b"not a manifest").unwrap();
            let e = open_wal(config(other.path()).storage(), Duration::ZERO).await;
            let e = format!("{:#}", e.err().unwrap());
            assert!(
                e.contains("corrupt") && !e.contains("another node holds"),
                "{e}"
            );
            assert!(node.append(1, b(1)).await.is_success());
            // let go a little later: the next waits for it
            let gone = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                drop(node);
            });
            // (the first lets go once its WAL thread has flushed and closed its log, an fsync:
            // on a loaded runner that took longer than the 10 s a node's start waits,
            // `WAL_PATIENCE`, "another node holds this data directory"; the test asks that the
            // next waits for it, not how soon it goes)
            let wal = open_wal(c.storage(), Duration::from_secs(120))
                .await
                .unwrap();
            gone.await.unwrap();
            assert_eq!(wal.reader.next_lsn(), 2);
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]

        /// Why: a compacted stream keeps its newest value per key through restarts: its snapshot,
        /// then what the log holds of it, read back through the store even while it is dormant.
        #[test]
        fn a_compacted_stream_keeps_its_newest_values_through_restarts(
            writes in prop::collection::vec((0u8..4, any::<u8>(), any::<bool>()), 1..24),
        ) {
            let d = tempfile::tempdir().unwrap();
            let mut c = config(d.path());
            c.streams.insert("c".into(), StreamConfig { compacted: true, ..Default::default() });
            let log = LogId { stream: "c".into(), writer: "w".into(), epoch: 1 };
            rt().block_on(async {
                let mut node = Node::open(c.clone()).await.unwrap();
                let mut newest = BTreeMap::new();
                for (seq, (k, v, pass)) in writes.into_iter().enumerate() {
                    let seq = seq as u64;
                    let b = Batch::encode_keyed(&log, seq, &[(seq, &[k][..], &[v; 300][..])]).unwrap();
                    prop_assert!(node.append(1, b).await.is_success());
                    newest.insert(vec![k], vec![v; 300]);
                    if pass {
                        node.apply_retention().await.unwrap();
                        drop(node);
                        node = Node::open(c.clone()).await.unwrap();
                    }
                }
                drop(node);
                let node = Node::open(c.clone()).await.unwrap();
                let got: BTreeMap<Vec<u8>, Vec<u8>> =
                    node.latest("c").into_iter().map(|(k, v)| (k, v.to_vec())).collect();
                prop_assert_eq!(got, newest);
                Ok(())
            })?;
        }

        /// Why: a restart looked up a dormant stream's floor in its summary for every batch of
        /// the dedup window, each read decoding every writer log of it: a stream of 300,000
        /// writer logs kept the node from answering for minutes (the `@stress` scenario "One
        /// stream of very many writer logs").
        #[test]
        fn a_restart_reads_a_dormant_stream_s_summary_once_for_the_dedup_window(n in 8u64..40) {
            let d = tempfile::tempdir().unwrap();
            let mut c = config(d.path());
            c.segment_size = 16 << 10;
            rt().block_on(async {
                let node = Node::open(c.clone()).await.unwrap();
                for w in 0..n {
                    let log = LogId { stream: "one".into(), writer: format!("w{w}"), epoch: 1 };
                    let b = Batch::encode(&log, 0, &[(0, &[1u8; 100][..])]).unwrap();
                    prop_assert!(node.append(1, b).await.is_success());
                }
                // another stream seals the segment, and the pass takes "one" out of RAM
                let filler = LogId { stream: "filler".into(), writer: "f".into(), epoch: 1 };
                for seq in 0..3 {
                    let b = Batch::encode(&filler, seq, &[(seq, &[0u8; 9000][..])]).unwrap();
                    prop_assert!(node.append(1, b).await.is_success());
                }
                node.apply_retention().await.unwrap();
                prop_assert!(!node.store.in_ram("one"), "the stream is dormant");
                while Arc::strong_count(&node) > 1 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                drop(node);
                // (a handle of its own: the node's shares it)
                let db = crate::summary::Db::open(&d.path().join("streams.redb"), 1 << 20).unwrap();
                let before = db.reads();
                let node = Node::open(c.clone()).await.unwrap();
                // (a few for the node's own state, whatever the stream holds: not one a batch)
                let reads = db.reads() - before;
                prop_assert!((1..n).contains(&reads), "{} summaries read by the restart", reads);
                prop_assert_eq!(node.store.floor("one"), 0);
                Ok(())
            })?;
        }

        /// Why: a restart rebuilds the dedup window from every record logged within it, and
        /// looking at a record wakes its stream. A node of a million streams written within the
        /// window woke all of them and kept them, and gave each an index even with no id to
        /// hold: it ran in 262 MiB and was killed restarting under 1 GiB. The streams it
        /// wakes leave RAM as a pass's do, only a stream with ids gets an index, and those ids
        /// still drop their duplicates after it.
        #[test]
        fn a_restart_within_the_dedup_window_holds_the_budget_and_indexes_only_ids(
            keyed in prop::collection::vec(any::<bool>(), 40..120),
        ) {
            let d = tempfile::tempdir().unwrap();
            let mut c = config(d.path());
            c.segment_size = 16 << 10;
            c.hot_streams_bytes = 8 << 10;
            c.dedup_window_ms = Some(300_000); // (off unless configured: its window is rebuilt)
            let log = |i: usize| LogId { stream: format!("s{i:04}"), writer: "w".into(), epoch: 1 };
            let batch = |i: usize, seq: u64| match keyed[i] {
                true => Batch::encode_keyed(&log(i), seq, &[(seq, &b"k"[..], &[1u8; 100][..])]),
                false => Batch::encode(&log(i), seq, &[(seq, &[1u8; 100][..])]),
            };
            rt().block_on(async {
                let node = Node::open(c.clone()).await.unwrap();
                for i in 0..keyed.len() {
                    prop_assert!(node.append(1, batch(i, 0).unwrap()).await.is_success());
                }
                // another stream seals the segment, and the pass takes them out of RAM
                let filler = LogId { stream: "filler".into(), writer: "f".into(), epoch: 1 };
                for seq in 0..3 {
                    let b = Batch::encode(&filler, seq, &[(seq, &[0u8; 9000][..])]).unwrap();
                    prop_assert!(node.append(1, b).await.is_success());
                }
                node.apply_retention().await.unwrap();
                while Arc::strong_count(&node) > 1 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                drop(node);
                let node = Node::open(c.clone()).await.unwrap();
                let budget = c.hot_streams_bytes as usize;
                let hot = node.store.hot_bytes();
                prop_assert!(hot <= relief_due(budget, 0), "{} B of streams in RAM", hot);
                let ids = keyed.iter().filter(|&&k| k).count();
                let indexed = node.dedup.lock().as_ref().map(Streams::streams);
                prop_assert_eq!(indexed, Some(ids));
                // the same id again, in a batch of its own: dropped
                for i in (0..keyed.len()).filter(|&i| keyed[i]) {
                    prop_assert!(node.append(1, batch(i, 1).unwrap()).await.is_success());
                }
                prop_assert_eq!(node.dedup_dropped.load(Ordering::Relaxed), ids as u64);
                Ok(())
            })?;
        }

        /// Why: the dedup window's rebuild wakes each record's stream and relieves RAM after it
        ///. One stream of more writer logs than the budget holds was woken by each of its
        /// records and evicted straight after, its whole summary decoded each time: a restart
        /// of 300k logs did not finish in an hour. It is woken once.
        #[test]
        fn a_restart_wakes_a_stream_over_the_budget_once(writers in 40usize..120) {
            let d = tempfile::tempdir().unwrap();
            let mut c = config(d.path());
            c.segment_size = 16 << 10;
            c.hot_streams_bytes = 8 << 10; // 16 logs: each writer is one
            c.dedup_window_ms = Some(300_000); // (off unless configured: its window is rebuilt)
            rt().block_on(async {
                let node = Node::open(c.clone()).await.unwrap();
                for w in 0..writers {
                    let log = LogId { stream: "big".into(), writer: format!("w{w}"), epoch: 1 };
                    let b = Batch::encode_keyed(&log, 0, &[(0, &b"k"[..], &[1u8; 100][..])]).unwrap();
                    prop_assert!(node.append(1, b).await.is_success());
                }
                // another stream seals the segment, and the pass takes "big" out of RAM
                let filler = LogId { stream: "filler".into(), writer: "f".into(), epoch: 1 };
                for seq in 0..3 {
                    let b = Batch::encode(&filler, seq, &[(seq, &[0u8; 9000][..])]).unwrap();
                    prop_assert!(node.append(1, b).await.is_success());
                }
                node.apply_retention().await.unwrap();
                while Arc::strong_count(&node) > 1 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                drop(node);
                let node = Node::open(c.clone()).await.unwrap();
                // (a few for the node's own streams and the filler, whatever "big" holds)
                let loads = node.store.hot_stats().loads;
                prop_assert!(loads <= 4, "{} summaries loaded by the restart", loads);
                prop_assert_eq!(node.dedup.lock().as_ref().map(Streams::streams), Some(1));
                Ok(())
            })?;
        }
    }

    /// Why: a data directory of a node before the streams database has only
    /// `<data_dir>/floors` (PCF1) for what its streams' retention forgot, which no release kept
    /// since writes (features/upgrade.feature). A rebuild from the log next to one is refused,
    /// naming it, not started as if retention had forgotten nothing; without it, it starts.
    #[test]
    fn a_rebuild_beside_a_floors_file_is_refused_naming_it() {
        let d = tempfile::tempdir().unwrap();
        let c = config(d.path());
        let log = LogId {
            stream: "r".into(),
            writer: "w".into(),
            epoch: 1,
        };
        rt().block_on(async {
            let node = Node::open(c.clone()).await.unwrap();
            let b = Batch::encode(&log, 0, &[(0, &[1u8; 100][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            // the last reference: the database closes with it (an append's task may hold one)
            while Arc::strong_count(&node) > 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(node);
            std::fs::remove_file(d.path().join("streams.redb")).unwrap();
            let floors = BTreeMap::from([("r".to_string(), (0, 0, 0))]);
            std::fs::write(d.path().join("floors"), encode_floors(&floors)).unwrap();
            let e = format!("{:#}", Node::open(c.clone()).await.err().unwrap());
            assert!(e.contains("floors") && e.contains("PCF1"), "{e}");
            std::fs::remove_file(d.path().join("floors")).unwrap();
            let node = Node::open(c.clone()).await.unwrap();
            let c0 = node.store.cursor_at("r", 0);
            assert_eq!(
                node.store.read_cursor("r", &c0, 1 << 20).unwrap().0.len(),
                1
            );
        });
    }

    /// A restart's work with `n` dormant streams: (summaries it read, streams it loaded,
    /// streams in RAM after it).
    fn restart_with(n: u64) -> (u64, u64, u64) {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.segment_size = 256 << 10;
        // their batches past the dedup window, as on a node whose streams leave RAM only past
        // it (`dormant_after_ms`): the window's replay reads each of its streams' summaries
        // once (`a_restart_reads_a_dormant_stream_s_summary_once_for_the_dedup_window`)
        c.dedup_window_ms = None;
        rt().block_on(async {
            let node = Node::open(c.clone()).await.unwrap();
            let log = |s: &str| LogId {
                stream: s.into(),
                writer: "w".into(),
                epoch: 1,
            };
            for i in 0..n {
                let b = Batch::encode(&log(&format!("x{i:06}")), 0, &[(0, &[1u8; 500][..])]);
                assert!(node.append(1, b.unwrap()).await.is_success());
            }
            // the same tail for every n: a sealed segment's worth of one stream after them
            for seq in 0..30 {
                let b = Batch::encode(&log("tail"), seq, &[(seq, &[0u8; 9000][..])]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
            node.apply_retention().await.unwrap();
            assert!(
                node.store.hot_stats().dormant >= n,
                "out of RAM before the restart"
            );
            while Arc::strong_count(&node) > 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(node);
            // (a handle of its own: the node's shares it)
            let db = crate::summary::Db::open(&d.path().join("streams.redb"), 1 << 20).unwrap();
            let before = db.reads();
            let node = Node::open(c).await.unwrap();
            let (reads, h) = (db.reads() - before, node.store.hot_stats());
            // and every stream is still there
            let last = log(&format!("x{:06}", n - 1));
            assert_eq!(node.store.frontier(&last).contiguous, 1);
            (reads, h.loads, h.hot)
        })
    }

    /// Why: a node of millions of streams must restart in time independent of their number
    /// (the design notes, S5): it reads its checkpoint and replays the log past it, and a
    /// dormant stream stays a summary on disk until something uses it. Counted, not timed: a
    /// clock beside other builds says more for the same work.
    #[test]
    fn a_restart_does_not_rebuild_dormant_streams_so_it_costs_the_same_for_more_of_them() {
        let (few, many) = (restart_with(500), restart_with(4000));
        assert_eq!(few, many, "summaries read, streams loaded, streams in RAM");
        assert!(many.2 <= 2, "only the log's tail in RAM: {many:?}");
    }

    /// Why: a retention pass writes the compacted streams' snapshots durably, every pass and
    /// `__positions` on every node, and it fsynced them on the runtime's own thread. A disk
    /// slow under load held the worker for as long, and a node of two workers held both
    /// answered nothing for seconds: CI saw a deleted tenant's key neither taken nor refused
    /// for 15 s, only rpc timeouts. A pass stalled on its disk holds a blocking thread: the
    /// node goes on meanwhile. (The disk: the snapshot's file is a FIFO nobody reads until
    /// the runtime says it went on, or for 5 s.)
    #[test]
    fn a_retention_pass_stalled_on_its_disk_holds_no_worker() {
        let d = tempfile::tempdir().unwrap();
        let c = config(d.path());
        let tmp = snapshot_path(&c.data_dir, POSITIONS).with_extension("tmp");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let node = Node::open(c).await.unwrap();
            std::fs::create_dir_all(tmp.parent().unwrap()).unwrap();
            assert!(
                std::process::Command::new("mkfifo")
                    .arg(&tmp)
                    .status()
                    .unwrap()
                    .success()
            );
            let (went_on, ran) = std::sync::mpsc::channel();
            let reader = std::thread::spawn(move || {
                let stood = ran.recv_timeout(Duration::from_secs(5)).is_err();
                (stood, std::fs::read(&tmp).unwrap())
            });
            let pass = tokio::spawn(async move { node.apply_retention().await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = went_on.send(());
            // (it fails then: a FIFO takes no fsync)
            let _ = pass.await.unwrap();
            let (stood, written) = reader.join().unwrap();
            assert!(!written.is_empty(), "the pass wrote its snapshot");
            assert!(
                !stood,
                "the runtime stood while the pass waited on its disk"
            );
        });
    }

    /// Why: a checkpoint commits the store's summary database (redb: its fsyncs), after every
    /// retention pass that changed a stream and every relief of a node over its RAM budget,
    /// and it did so on the runtime's own thread. Under a loaded disk a commit takes seconds:
    /// in-process clusters of two workers stopped answering appends (CI's `append outcome
    /// unknown after 20 attempts`). A checkpoint stalled on its disk holds a blocking thread:
    /// the node goes on meanwhile. (The disk: a lock the commit waits for, held until the
    /// runtime says it went on, or for 5 s.)
    #[test]
    fn a_checkpoint_stalled_on_its_disk_holds_no_worker() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        let disk = Arc::new(std::sync::Mutex::new(()));
        c.storage_failpoints.hold_checkpoint = Some(disk.clone());
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let node = Node::open(c).await.unwrap();
            let b = Batch::encode(&log, 0, &[(1, b"e")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            let (went_on, ran) = std::sync::mpsc::channel();
            let (held, holding) = std::sync::mpsc::channel();
            let stalled = std::thread::spawn(move || {
                let _g = disk.lock().unwrap();
                held.send(()).unwrap();
                ran.recv_timeout(Duration::from_secs(5)).is_err()
            });
            holding.recv().unwrap();
            let checkpoint = tokio::spawn(async move { node.checkpoint().await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = went_on.send(());
            assert!(
                !stalled.join().unwrap(),
                "the runtime stood while the checkpoint waited on its disk"
            );
            checkpoint.await.unwrap().unwrap();
        });
    }

    /// Why: a checkpoint takes every changed stream's summary under the store's lock
    /// (`begin_checkpoint`), and it did so on the runtime's own thread: at 50k streams each
    /// pass held a node's appends for 80-110 ms every 10 s. It is taken on a blocking thread:
    /// while it holds the lock the runtime goes on, and only what needs the lock waits. (The
    /// section: the store's lock, held by another thread until the runtime says it went on,
    /// or for 5 s.)
    #[test]
    fn a_checkpoint_waiting_for_the_store_s_lock_holds_no_worker() {
        let d = tempfile::tempdir().unwrap();
        let c = config(d.path());
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let node = Node::open(c).await.unwrap();
            let b = Batch::encode(&log, 0, &[(1, b"e")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            let (went_on, ran) = std::sync::mpsc::channel();
            let (held, holding) = std::sync::mpsc::channel();
            let store = node.store.clone();
            let stalled = std::thread::spawn(move || {
                store.locked(|| {
                    held.send(()).unwrap();
                    ran.recv_timeout(Duration::from_secs(5)).is_err()
                })
            });
            holding.recv().unwrap();
            let n = node.clone();
            let checkpoint = tokio::spawn(async move { n.checkpoint().await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = went_on.send(());
            assert!(
                !stalled.join().unwrap(),
                "the runtime stood while the checkpoint waited for the store's lock"
            );
            checkpoint.await.unwrap().unwrap();
            assert_eq!(node.store.frontier(&log).contiguous, 1);
        });
    }

    /// Why: before the cap drops segments it vacates them (`Store::vacate`: the index runs of
    /// the logs there that need it, and the segments' index for streams out of RAM: 0.3 to
    /// 0.9 s a pass at 50,000 streams), and after the drop it trims the store (`Store::trim`,
    /// a sweep of the streams under the store's lock: 0.2 to 0.4 s). Both ran on the runtime's
    /// thread, which serves the node's requests (the default runtime has one): every append
    /// stood meanwhile. Waiting for the store's lock, each holds a blocking thread, and the
    /// node goes on.
    #[test]
    fn the_cap_s_vacate_and_trim_hold_no_worker() {
        let d = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let node = Node::open(config(d.path())).await.unwrap();
            for step in ["vacate", "trim"] {
                let (went_on, ran) = std::sync::mpsc::channel();
                let (held, holding) = std::sync::mpsc::channel();
                let store = node.store.clone();
                let stalled = std::thread::spawn(move || {
                    store.locked(|| {
                        held.send(()).unwrap();
                        ran.recv_timeout(Duration::from_secs(5)).is_err()
                    })
                });
                holding.recv().unwrap();
                let n = node.clone();
                let task = tokio::spawn(async move {
                    match step {
                        "vacate" => n.vacate(vec![]).await.map(drop),
                        _ => n.trim(0).await,
                    }
                });
                tokio::time::sleep(Duration::from_millis(50)).await;
                let _ = went_on.send(());
                assert!(
                    !stalled.join().unwrap(),
                    "the runtime stood while the cap's {step} waited for the store's lock"
                );
                task.await.unwrap().unwrap();
            }
        });
    }

    /// Why: a retention pass moves the batches of sealed segments out of RAM (`absorb`), a
    /// slice at a time so that appends take the store's lock between two; and before that it
    /// waits for the last sealed segment's index. It did both on the runtime's own thread,
    /// where the appends it let in are served: at 50k streams a pass held a node's appends
    /// for 200 ms every 10 s (p999 ack 200 ms). A pass waiting on a segment's index, or
    /// absorbing it, holds a blocking thread: the node goes on meanwhile. (The disk: a lock
    /// the index write waits for, held until the runtime says it went on, or for 5 s.)
    #[test]
    fn a_retention_pass_absorbing_a_segment_holds_no_worker() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.segment_size = 64 << 10;
        let disk = Arc::new(std::sync::Mutex::new(()));
        c.storage_failpoints.hold_index = Some(disk.clone());
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let node = Node::open(c).await.unwrap();
            let (went_on, ran) = std::sync::mpsc::channel();
            let (held, holding) = std::sync::mpsc::channel();
            let stalled = std::thread::spawn(move || {
                let _g = disk.lock().unwrap();
                held.send(()).unwrap();
                ran.recv_timeout(Duration::from_secs(5)).is_err()
            });
            holding.recv().unwrap();
            // one sealed segment, its index held (a second roll would wait for it)
            for seq in 0..3 {
                let b = Batch::encode(&log, seq, &[(seq, &[7u8; 24 << 10][..])]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
            assert!(node.wal.stats.segments.load(Ordering::Relaxed) > 1);
            let n = node.clone();
            let pass = tokio::spawn(async move { n.apply_retention().await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = went_on.send(());
            assert!(
                !stalled.join().unwrap(),
                "the runtime stood while the pass waited on a segment's index"
            );
            pass.await.unwrap().unwrap();
            assert_eq!(node.store.frontier(&log).contiguous, 3);
        });
    }
}

#[cfg(test)]
mod props_memory {
    use super::*;
    use proptest::prelude::*;

    fn batch(log: &LogId, seq: u64) -> Bytes {
        Batch::encode(log, seq, &[(seq, &[seq as u8; 30][..])]).unwrap()
    }

    /// Why: a live feed sends each writer log in sequence, so a batch that lands before its
    /// predecessor waits. It used to wait as the batch itself, in every feed of its stream; now
    /// a feed holds its sequences and names what is due. Whatever order a log's batches land
    /// in, before the feed began or after, the feed must name each batch from where it joined
    /// exactly once, in sequence, as soon as its predecessors are here, and nothing below
    /// where it joined: a batch named twice is a duplicate on the client, one never named
    /// stalls its log there for good.
    fn run(order: Vec<usize>, before: usize, again: Vec<usize>) -> Result<(), TestCaseError> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
            c.segment_size = 1 << 20;
            let node = Node::open(c).await.unwrap();
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let n = order.len();
            let before = before.min(n);
            for &seq in &order[..before] {
                prop_assert!(node.append(1, batch(&log, seq as u64)).await.is_success());
            }
            // the feed begins: it joins the log at the end of what is here in sequence
            let (start, mut next) = node.store.live_start(Some("s"));
            let joined = next.get(&log).copied().unwrap_or(0);
            let mut held = HashMap::new();
            let (mut here, mut sent) = (vec![false; n], vec![]);
            for &seq in &order[..before] {
                here[seq] = true;
            }
            let mut offer = |seq: usize, sent: &mut Vec<u64>| {
                let b = Batch::parse(batch(&log, seq as u64)).unwrap();
                let end = b.end_seq();
                let (b, then) = node.in_log_order(
                    start,
                    &mut next,
                    &mut held,
                    b.id.log,
                    b.id.first_seq,
                    end,
                    b.bytes,
                );
                sent.extend(b.iter().map(|_| seq as u64));
                sent.extend(then.iter().map(|id| id.first_seq));
                // what it names is in the log to be read
                for id in then {
                    assert!(node.store.get(&id).is_some(), "{id:?}");
                }
            };
            for (i, &seq) in order[before..].iter().enumerate() {
                prop_assert!(node.append(1, batch(&log, seq as u64)).await.is_success());
                here[seq] = true;
                offer(seq, &mut sent);
                // (a batch the log holds twice, or copied forward, comes by again)
                if let Some(&old) = again.get(i).filter(|&&old| here[old % n]) {
                    offer(old % n, &mut sent);
                }
                // the reference: from where it joined, as far as the log is in sequence
                let upto = (joined as usize..n).find(|&s| !here[s]).unwrap_or(n) as u64;
                // (a batch that landed again while held is named once it is due, once)
                let want: Vec<u64> = (joined..upto.max(joined)).collect();
                prop_assert_eq!(&sent, &want, "after {} landed", seq);
            }
            // nothing is held once the log is whole
            prop_assert!(held.is_empty(), "{:?}", held);
            Ok(())
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]

        #[test]
        fn a_live_feed_names_each_batch_once_in_sequence_whatever_order_they_land_in(
            order in Just((0..7usize).collect::<Vec<_>>()).prop_shuffle(),
            before in 0usize..7,
            again in prop::collection::vec(0usize..7, 0..7),
        ) {
            run(order, before, again)?;
        }
    }

    /// The paths the shuffles reach now and then: nothing before the feed, a gap before it, a
    /// batch below where it joined, and the whole log in reverse.
    #[test]
    fn the_feed_s_rare_orders() {
        run(vec![0, 1, 2, 3], 0, vec![]).unwrap();
        run(vec![2, 0, 1, 3], 1, vec![]).unwrap();
        run(vec![0, 1, 2, 3], 2, vec![0, 1, 0]).unwrap();
        run(vec![6, 5, 4, 3, 2, 1, 0], 3, vec![6, 5]).unwrap();
    }

    /// Why: a connection's room is what a reader that stops reading costs, and what its
    /// requests share while it reads. Two of the largest answers and a feed's read-ahead fit in
    /// it at once (a smaller one would serve a connection's reads one by one), and a hello is
    /// far below a frame.
    #[test]
    fn a_connection_s_room_fits_two_of_the_largest_answers_and_a_feed_s_read() {
        let largest = [
            Control::Status,
            Control::Fetch { ids: vec![] },
            Control::ReadCursor {
                stream: "s".into(),
                cursor: vec![],
                max_bytes: u32::MAX,
                times: false,
            },
        ];
        let largest = largest.iter().map(answer_bound).max().unwrap();
        assert_eq!(largest, MAX_FRAME_BYTES);
        assert!(CONN_OUT_BYTES >= 2 * largest + FEED_READ);
        assert!(CONN_OUT_BYTES >= 2 * largest + CURSOR_FEED_READ);
        assert_eq!(CONN_OUT_BYTES, 64 << 20, "what a stalled reader costs");
        assert_eq!(FEED_READ, (1 << 20) + MAX_BATCH_BYTES);
        assert_eq!(CURSOR_FEED_CHUNK, 4 << 20);
        assert_eq!(CURSOR_FEED_READ, CURSOR_FEED_CHUNK + MAX_BATCH_BYTES);
        assert_eq!(MAX_HELLO_BYTES, 64 << 10);
        // a small read reserves what it asks for and the one batch that may pass it
        let small = Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 1000,
            times: false,
        };
        assert_eq!(answer_bound(&small), 1000 + MAX_BATCH_BYTES);
        let commit = Control::Commit {
            group: "g".into(),
            stream: "s".into(),
            cursor: vec![],
        };
        assert_eq!(answer_bound(&commit), 0);
        // within a pass: an eighth over the budget, or over what could not leave last time
        assert_eq!(relief_due(80, 0), 90);
        assert_eq!(relief_due(80, 200), 210);
        assert_eq!(relief_due(0, 0), 0);
        // between passes: every 100 ms, every second once none could leave
        assert_eq!([None, Some(0), Some(3)].map(relief_wait), [100, 1000, 100]);
    }

    /// Why: `relieve` writes a checkpoint, and so does a retention pass: two at once could
    /// write the older one last. While a pass is under way `relieve` leaves it alone (the pass
    /// ends with an eviction of its own), and looks once it is over.
    #[tokio::test]
    async fn relief_leaves_a_pass_under_way_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
        c.hot_streams_bytes = 0;
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        assert!(node.append(1, batch(&log, 0)).await.is_success());
        let pass = node.pass.lock().await;
        assert_eq!(node.relieve().await.unwrap(), None);
        drop(pass);
        // over the budget, and its one stream cannot leave: its batch is in the active
        // segment, which holds too little to be worth sealing
        assert_eq!(node.relieve().await.unwrap(), Some(0));
        assert_eq!(node.store.hot_stats().hot, 1);
    }

    /// Why: a stream stays in RAM while a batch of it is in the active segment, and the
    /// segment fills only with appends. A node that takes one small batch for each of many
    /// new streams held them all, whatever its budget said, until the segment was full
    /// (docs/MEMORY.md, finding 5): a tenant could run a node out of memory with a few
    /// megabytes. Over the budget, the node seals the segment early, so the streams leave;
    /// every batch is still served, and a segment that holds little is left alone.
    /// Why: relief writes the store's checkpoint and moves streams out of RAM by it; a fenced
    /// node changes nothing on its disk until it restarts (an earlier change's review), its streams stay.
    #[tokio::test]
    async fn a_fenced_node_s_relief_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
        (c.segment_size, c.hot_streams_bytes) = (1 << 20, 64 << 10);
        let node = Node::open(c).await.unwrap();
        for i in 0..400 {
            let log = LogId {
                stream: format!("tenant/session-{i}"),
                writer: "w".into(),
                epoch: 1,
            };
            assert!(node.append(1, batch(&log, 0)).await.is_success());
        }
        let hot = node.store.hot_bytes();
        node.wal.fatal.store(true, Ordering::Release);
        assert_eq!(node.relieve().await.unwrap(), None);
        assert_eq!(node.store.hot_bytes(), hot);
    }

    #[tokio::test]
    async fn relief_seals_the_active_segment_so_that_its_streams_can_leave() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
        (c.segment_size, c.hot_streams_bytes) = (1 << 20, 64 << 10);
        let node = Node::open(c).await.unwrap();
        let log = |i: usize| LogId {
            stream: format!("tenant/session-{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        // one batch each: 400 streams cost about ten times the budget
        for i in 0..400 {
            assert!(node.append(1, batch(&log(i), 0)).await.is_success());
        }
        let segments = node.wal.stats.segments.load(Ordering::Relaxed);
        assert!(
            node.store.over(8 * (64 << 10)),
            "{}",
            node.store.hot_bytes()
        );
        let left = node.relieve().await.unwrap();
        assert!(left.is_some_and(|n| n > 300), "{left:?}");
        assert!(!node.store.over(64 << 10), "{}", node.store.hot_bytes());
        assert_eq!(
            node.wal.stats.segments.load(Ordering::Relaxed),
            segments + 1
        );
        assert_eq!(node.relieve().await.unwrap(), None, "under the budget");
        for i in 0..400 {
            assert_eq!(
                node.store.ids(&log(i), 0, 10).unwrap().len(),
                1,
                "stream {i}"
            );
        }
        // the next streams go into the new segment, and leave the same way
        for i in 400..800 {
            assert!(node.append(1, batch(&log(i), 0)).await.is_success());
        }
        assert!(node.relieve().await.unwrap().is_some_and(|n| n > 300));
        assert_eq!(
            node.wal.stats.segments.load(Ordering::Relaxed),
            segments + 2
        );
    }

    /// Why: an early seal makes a segment, and a log holds a bounded number of them (its
    /// manifest). A seal for every few batches would run a node to that bound on a trickle of
    /// new streams: the active segment is sealed early only once it holds a 64th of a segment
    /// (at most 16 MiB).
    #[tokio::test]
    async fn relief_leaves_an_active_segment_that_holds_little_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
        (c.segment_size, c.hot_streams_bytes) = (1 << 20, 0);
        let node = Node::open(c).await.unwrap();
        let log = |i: usize| LogId {
            stream: format!("tenant/session-{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        for i in 0..10 {
            assert!(node.append(1, batch(&log(i), 0)).await.is_success());
        }
        assert!(node.wal.active_bytes() < (1 << 20) / 64);
        // (a seal waits for a spare segment: one is ready, so only the size keeps it unsealed.
        // It is made in the background, and waited for without a bound: a loaded runner's disk
        // took over 5 s, `sealed`)
        while !node.wal.spare_ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let segments = node.wal.stats.segments.load(Ordering::Relaxed);
        assert_eq!(node.relieve().await.unwrap(), Some(0));
        let now = node.wal.stats.segments.load(Ordering::Relaxed);
        assert_eq!(now, segments, "not sealed");
    }

    /// Why: early seals make segments, and a log holds a bounded number of them (its
    /// manifest). At that bound the node cannot make room by sealing, so it stops taking
    /// streams it would have to bring into RAM, with the answer a client retries, and goes
    /// on taking appends to the streams it has in RAM: nothing acknowledged is at risk, and
    /// the node is not killed for a tenant's new streams.
    #[tokio::test]
    async fn at_the_bound_of_early_seals_new_streams_wait_and_streams_in_ram_are_served() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
        (c.segment_size, c.hot_streams_bytes) = (1 << 20, 64 << 10);
        let node = Node::open(c).await.unwrap();
        node.early_seals.store(0, Ordering::Relaxed);
        let log = |i: usize| LogId {
            stream: format!("tenant/session-{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        for i in 0..400 {
            assert!(node.append(1, batch(&log(i), 0)).await.is_success());
        }
        let segments = node.wal.stats.segments.load(Ordering::Relaxed);
        assert_eq!(node.relieve().await.unwrap(), Some(0));
        assert_eq!(
            node.wal.stats.segments.load(Ordering::Relaxed),
            segments,
            "not sealed"
        );
        let append = |l: LogId, seq| {
            let body = encode_append(1, &batch(&l, seq));
            let node = node.clone();
            async move {
                let f = Frame::new(Kind::Append, 1, body);
                let r = node.handle(f, Ident::Client).await;
                parse_frame_ack(&r.unwrap()).unwrap().status
            }
        };
        assert_eq!(
            append(log(1000), 0).await,
            AckStatus::Unknown,
            "a new stream"
        );
        assert!(node.store.ids(&log(1000), 0, 10).unwrap().is_empty());
        assert_eq!(append(log(7), 1).await, AckStatus::Ok, "a stream in RAM");
        // once there is room again, new streams are taken
        node.early_seals.store(1000, Ordering::Relaxed);
        assert!(node.relieve().await.unwrap().is_some_and(|n| n > 300));
        assert_eq!(append(log(1000), 0).await, AckStatus::Ok);
    }

    /// Why: the node stops taking new streams only while it is over its budget with no room
    /// to make. Once it is under the budget again, by a retention pass or anything else, a
    /// relief that finds nothing to do must say so, or new streams wait for ever.
    #[tokio::test]
    async fn new_streams_are_taken_again_once_the_node_is_under_its_budget() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
        (c.segment_size, c.hot_streams_bytes) = (1 << 20, 64 << 10);
        let node = Node::open(c).await.unwrap();
        node.early_seals.store(0, Ordering::Relaxed);
        let log = |i: usize| LogId {
            stream: format!("tenant/session-{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        for i in 0..400 {
            assert!(node.append(1, batch(&log(i), 0)).await.is_success());
        }
        assert_eq!(node.relieve().await.unwrap(), Some(0));
        assert!(node.metrics().contains("icecore_streams_crowded 1\n"));
        // room made without a relief: the segment sealed, then a retention pass
        node.wal.seal_when_ready().await.unwrap();
        node.retention_pass(crate::store::now_ms()).await.unwrap();
        assert_eq!(node.relieve().await.unwrap(), None, "under the budget");
        assert!(node.metrics().contains("icecore_streams_crowded 0\n"));
        let body = encode_append(1, &batch(&log(1001), 0));
        let r = node
            .handle(Frame::new(Kind::Append, 1, body), Ident::Client)
            .await;
        assert_eq!(parse_frame_ack(&r.unwrap()).unwrap().status, AckStatus::Ok);
    }
}

#[cfg(test)]
mod props_recovery {
    use super::*;
    use crate::test_util::{Buf, field, logged};
    use std::io::{Read, Write};

    fn config(dir: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.segment_size = 8 << 10;
        c.target_copies = 1;
        let compacted = StreamConfig {
            compacted: true,
            ..Default::default()
        };
        c.streams.insert("c".into(), compacted);
        c
    }

    fn rt() -> tokio::runtime::Runtime {
        // (one thread: what the node logs while it opens is this thread's to capture)
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// A probe's request: the status and the body, or None if nothing answers.
    fn get(addr: SocketAddr, path: &str) -> Option<(u16, String)> {
        let mut s = std::net::TcpStream::connect(addr).ok()?;
        // (a port nobody answers on is no answer, not a test that hangs)
        s.set_read_timeout(Some(Duration::from_secs(10))).ok()?;
        s.write_all(format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes())
            .ok()?;
        let mut out = String::new();
        s.read_to_string(&mut out).ok()?;
        let code = out.split(' ').nth(1)?.parse().ok()?;
        Some((code, out.split("\r\n\r\n").nth(1)?.to_string()))
    }

    /// The (phase, steps, unit) of each phase a start logged as done, in order.
    fn phases(said: &str) -> Vec<(String, u64, String)> {
        (said.lines())
            .filter(|l| l.contains(" recovered ") && field(l, "phase").is_some())
            .map(|l| {
                let f = |name| field(l, name).unwrap().to_string();
                assert!(f("ms").parse::<u64>().is_ok(), "{l}");
                (f("phase"), f("steps").parse().unwrap(), f("unit"))
            })
            .collect()
    }

    /// Why: a start of a large log takes minutes, and an operator (or whoever sizes a
    /// startup probe) must be able to tell what it is doing and how much of it is left
    /// (an earlier change: 15 minutes at one core without a line). Each phase says how many steps
    /// it took: the log's segments, the index records replayed (all of them without a
    /// checkpoint, those past it with one), the compacted streams' batches, the records of
    /// the dedup window. Once the node is open the recovery is in no phase.
    #[test]
    fn a_start_logs_each_phase_of_its_recovery_and_how_many_steps_it_took() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.dedup_window_ms = Some(300_000); // (off unless configured: the window is a phase)
        let log = |stream: &str| LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let rt = rt();
        let (records, segments) = rt.block_on(async {
            let node = Node::open(c.clone()).await.unwrap();
            for seq in 0..30u64 {
                let key = [seq as u8 % 7];
                let b = Batch::encode_keyed(&log("c"), seq, &[(seq, &key[..], &[1u8; 300][..])]);
                assert!(node.append(1, b.unwrap()).await.is_success());
            }
            for seq in 0..40u64 {
                let key = seq.to_le_bytes();
                let b = Batch::encode_keyed(&log("s"), seq, &[(seq, &key[..], &[2u8; 300][..])]);
                assert!(node.append(1, b.unwrap()).await.is_success());
            }
            let segments = node.wal.stats.segments.load(Ordering::Relaxed);
            while Arc::strong_count(&node) > 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            (node.wal.reader.next_lsn(), segments)
        });
        assert_eq!(records, 70);
        // without a checkpoint: the whole log's index
        std::fs::remove_file(d.path().join("streams.redb")).unwrap();
        let rec = Arc::<Recovery>::default();
        let (node, said) = logged(|| {
            rt.block_on(Node::open_with(
                c.clone(),
                rec.clone(),
                cfg!(feature = "enterprise"),
            ))
        });
        let node = node.unwrap();
        let unit =
            |phase: &str, steps: u64, unit: &str| (phase.to_string(), steps, unit.to_string());
        assert_eq!(
            phases(&said),
            [
                unit("log segments", segments, "segments"),
                unit("streams database", 0, "databases"),
                unit("index replay", 70, "records"),
                unit("deletes", 0, "records"),
                unit("compacted replay", 30, "batches"),
                unit("dedup window", 70, "records"),
            ],
            "{said}"
        );
        assert!(
            said.lines().last().unwrap().contains("recovered log"),
            "{said}"
        );
        assert_eq!(rec.status(), None, "open: in no phase");
        assert_eq!(node.latest("c").len(), 7);
        // with one: the records past the segments it had absorbed
        let absorbed = node.store.absorbed_end();
        assert!(absorbed > 0 && absorbed < 70, "{absorbed}");
        rt.block_on(async {
            while Arc::strong_count(&node) > 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        drop(node);
        let (node, said) = logged(|| rt.block_on(Node::open(c.clone())));
        assert_eq!(
            phases(&said)[2],
            unit("index replay", 70 - absorbed, "records")
        );
        let node = node.unwrap();
        assert_eq!(node.store.totals().0, 70);
        // a dedup window that begins inside the log: its records are counted from there
        // (the window starts on a whole second: what is before must be over a second older)
        let mut short = c.clone();
        short.dedup_window_ms = Some(2000);
        rt.block_on(async {
            tokio::time::sleep(Duration::from_millis(3100)).await;
            for seq in 40..50u64 {
                let key = seq.to_le_bytes();
                let b = Batch::encode_keyed(&log("s"), seq, &[(seq, &key[..], &[2u8; 300][..])]);
                assert!(node.append(1, b.unwrap()).await.is_success());
            }
            while Arc::strong_count(&node) > 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        drop(node);
        let rec = Arc::<Recovery>::default();
        let (node, said) = logged(|| {
            rt.block_on(Node::open_with(
                short,
                rec.clone(),
                cfg!(feature = "enterprise"),
            ))
        });
        assert_eq!(node.unwrap().store.totals().0, 80);
        let (far, total) = (
            rec.steps.done.load(Ordering::Relaxed),
            rec.steps.total.load(Ordering::Relaxed),
        );
        // (the window starts after the last segment wholly older than it: how many records
        // that leaves depends on where the segments end and how long the restart took)
        assert!(
            (1..80).contains(&total),
            "{total} records in the window: {said}"
        );
        assert_eq!(far, total, "{said}");
        assert_eq!(phases(&said)[5], unit("dedup window", total, "records"));
    }

    /// Why: a phase of minutes says how far it is on the way, not only when it is done: a
    /// line every `recovery_progress_ms` with the phase, its position, its end and its rate,
    /// from a thread of its own (the recovery does not stop to write them), and no more once
    /// the recovery is over.
    #[test]
    fn a_recovery_under_way_is_logged_every_interval_until_it_is_over() {
        static LOG: std::sync::OnceLock<Buf> = std::sync::OnceLock::new();
        let buf = LOG.get_or_init(|| {
            let buf = Buf::default();
            let sub = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(buf.clone());
            tracing::subscriber::set_global_default(sub.finish()).unwrap();
            buf
        });
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.recovery_progress_ms = 1;
        let rec = Arc::<Recovery>::default();
        rec.phase("a phase of this test", "steps", 9);
        rec.at(4);
        let lines = || {
            let said = buf.text();
            let mine = |l: &&str| field(l, "phase") == Some("a phase of this test");
            said.lines()
                .filter(mine)
                .map(String::from)
                .collect::<Vec<_>>()
        };
        let reporting = c.report(&rec);
        let deadline = crate::clock::now() + Duration::from_secs(20);
        while lines().len() < 3 {
            assert!(crate::clock::now() < deadline, "{:?}", lines());
            std::thread::sleep(Duration::from_millis(1));
        }
        let l = lines()[0].clone();
        assert!(l.contains(" recovering "), "{l}");
        assert_eq!(
            (field(&l, "done"), field(&l, "total")),
            (Some("4"), Some("9")),
            "{l}"
        );
        assert_eq!(field(&l, "unit"), Some("steps"), "{l}");
        assert!(field(&l, "per_s").unwrap().parse::<u64>().is_ok(), "{l}");
        // over: the thread ends, and nothing more is logged
        drop(reporting);
        std::thread::sleep(Duration::from_millis(50));
        let n = lines().len();
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(lines().len(), n);
        // and an interval of seconds logs nothing in a start of milliseconds, nor does none
        for ms in [60_000, 0] {
            c.recovery_progress_ms = ms;
            let reporting = c.report(&rec);
            std::thread::sleep(Duration::from_millis(50));
            drop(reporting);
            assert_eq!(lines().len(), n, "every {ms} ms");
        }
        // every 5 s unless the config says otherwise, as an operator writes it
        assert_eq!(config(d.path()).recovery_progress_ms, 5_000);
        let json = serde_json::to_value(&c).unwrap();
        let mut json = json.as_object().unwrap().clone();
        assert_eq!(json.remove("recovery_progress_ms"), Some(0.into()));
        let c: NodeConfig = serde_json::from_value(json.into()).unwrap();
        assert_eq!(c.recovery_progress_ms, 5_000);
    }

    /// Why: a node that recovers for minutes was killed by its liveness probe, which could
    /// not tell it from a dead one: nothing listened until the recovery was over (an earlier change).
    /// While it recovers the metrics port answers `/live` with 200 (alive: leave it be) and
    /// everything else with 503 (not serving: no traffic, no scrape), both saying how far
    /// the recovery is; a client that sends nothing does not keep the port from the next.
    #[test]
    fn a_recovering_node_answers_that_it_is_alive_and_not_serving_and_how_far_it_is() {
        let rec = Arc::<Recovery>::default();
        let (_held, addr) = crate::test_util::reserve();
        let early = Recovering::listen(addr, rec.clone()).unwrap();
        assert_eq!(
            get(addr, "/live"),
            Some((200, "recovering: starting\n".into()))
        );
        rec.phase("index replay", "records", 500);
        rec.at(120);
        let at = "recovering: index replay: 120 of 500 records\n";
        assert_eq!(get(addr, "/live"), Some((200, at.into())));
        assert_eq!(get(addr, "/health"), Some((503, at.into())));
        assert_eq!(get(addr, "/metrics"), Some((503, at.into())));
        // silent, then closed without a request; too long a request; not a request at all
        let silent = std::net::TcpStream::connect(addr).unwrap();
        drop(std::net::TcpStream::connect(addr).unwrap());
        let mut long = std::net::TcpStream::connect(addr).unwrap();
        let _ = long.write_all(&[b'a'; 4096]);
        let mut odd = std::net::TcpStream::connect(addr).unwrap();
        odd.write_all(&[0xff, 0xfe, b'\r', b'\n', b'\r', b'\n'])
            .unwrap();
        assert_eq!(get(addr, "/live"), Some((200, at.into())));
        let mut none = String::new();
        let _ = long.read_to_string(&mut none);
        let _ = odd.read_to_string(&mut none);
        assert_eq!(none, "", "no answer to what is no request");
        drop(silent);
        // one that sends a byte now and then holds the port no longer than a silent one
        let mut slow = std::net::TcpStream::connect(addr).unwrap();
        let trickle = std::thread::spawn(move || {
            for _ in 0..40 {
                if slow.write_all(b"G").is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        std::thread::sleep(Duration::from_millis(50));
        let asked = crate::clock::now();
        assert_eq!(get(addr, "/live"), Some((200, at.into())));
        assert!(
            crate::clock::elapsed(asked) < Duration::from_millis(2_000),
            "{:?}",
            crate::clock::elapsed(asked)
        );
        trickle.join().unwrap();
        // the node takes the listener over: whoever connects from here on waits for it
        let l = early.stop();
        assert_eq!(l.local_addr().unwrap(), addr);
        let mut waiting = std::net::TcpStream::connect(addr).unwrap();
        waiting
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        waiting.write_all(b"GET /live HTTP/1.1\r\n\r\n").unwrap();
        assert!(
            waiting.read(&mut [0u8; 1]).is_err(),
            "nobody answers meanwhile"
        );
    }

    /// Why: the metrics port takes no token. A client that connected and sent nothing held a
    /// task for as long as it liked, and as many as it opened: it is let go after
    /// `METRICS_WAIT`, and the port answers others meanwhile.
    #[test]
    fn a_metrics_client_that_sends_nothing_is_let_go_and_others_are_answered() {
        use std::io::{Read, Write};
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        let (_held, addr) = crate::test_util::reserve();
        c.listen_metrics = Some(addr);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let _node = rt.block_on(Node::start(c)).unwrap();
        let connect = || {
            let s = std::net::TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(METRICS_WAIT + Duration::from_secs(5)))
                .unwrap();
            s
        };
        let mut silent = connect();
        assert_eq!(
            get(addr, "/live"),
            Some((200, "ok\n".into())),
            "answered meanwhile"
        );
        // a request too large to read is let go at once
        let mut large = connect();
        let _ = large.write_all(&[b'x'; 9000]);
        assert_eq!(large.read(&mut [0u8; 1]).unwrap_or(0), 0, "closed");
        // past the bound a connection is closed at once, not held
        let held: Vec<_> = (1..METRICS_CONNS).map(|_| connect()).collect();
        std::thread::sleep(Duration::from_millis(200));
        let t = crate::clock::now();
        let mut over = connect();
        assert_eq!(over.read(&mut [0u8; 1]).unwrap_or(0), 0, "closed");
        assert!(crate::clock::elapsed(t) < METRICS_WAIT, "held, not closed");
        // and the silent one is let go after `METRICS_WAIT`
        let t = crate::clock::now();
        assert_eq!(silent.read(&mut [0u8; 1]).unwrap(), 0, "closed");
        let took = crate::clock::elapsed(t);
        assert!(took < METRICS_WAIT + Duration::from_secs(4), "{took:?}");
        drop(held);
    }

    /// Why: `icecore-node serve` starts a node this way. Its metrics port answers through the
    /// recovery and after it without a gap (the same listener), `/health` and `/live` then say
    /// the node serves, and a start that fails gives the port back.
    #[test]
    fn a_started_node_answers_its_probes_as_serving_and_a_failed_start_frees_the_port() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        let (_held, addr) = crate::test_util::reserve();
        c.listen_metrics = Some(addr);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        // a start that fails: a stream config the node refuses, after the port was open
        let mut bad = c.clone();
        bad.token = String::new();
        assert!(rt.block_on(Node::start(bad)).is_err());
        assert_eq!(get(addr, "/live"), None, "nothing listens");
        let node = rt.block_on(Node::start(c.clone())).unwrap();
        assert_eq!(get(addr, "/live"), Some((200, "ok\n".into())));
        assert_eq!(get(addr, "/health"), Some((200, "ok\n".into())));
        assert_eq!(get(addr, "/started").map(|a| a.0), Some(404));
        assert!(
            get(addr, "/metrics")
                .unwrap()
                .1
                .contains("icecore_build_info")
        );
        // fenced: neither alive nor serving (it exits and restarts)
        node.wal.fatal.store(true, Ordering::Release);
        assert_eq!(get(addr, "/live"), Some((503, "storage fenced\n".into())));
        assert_eq!(get(addr, "/health"), Some((503, "storage fenced\n".into())));
        // a node opened and then told to listen (the tests' way) opens the port itself
        drop(node);
        let d2 = tempfile::tempdir().unwrap();
        let mut c2 = config(d2.path());
        let (_held2, addr2) = crate::test_util::reserve();
        c2.listen_metrics = Some(addr2);
        let node = rt.block_on(async {
            let node = Node::open(c2.clone()).await.unwrap();
            node.spawn_listeners().await.unwrap();
            node
        });
        let at = c2.listen_metrics.unwrap();
        assert_eq!(get(at, "/live"), Some((200, "ok\n".into())));
        // without a metrics port a start opens none
        drop(node);
        let d = tempfile::tempdir().unwrap();
        let c = config(d.path());
        let node = rt.block_on(Node::start(c)).unwrap();
        assert_eq!(node.cfg.listen_metrics, None);
    }

    /// Why: the Community binary serves for as long as `until_fault` runs and exits (70) when
    /// it returns. A healthy node must go on serving across its retention passes, and one
    /// whose storage is fenced must stop, so that it restarts and recovers.
    #[tokio::test]
    async fn a_node_serves_until_its_storage_faults_and_no_longer() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.retention_interval_ms = 10;
        let node = Node::open(c).await.unwrap();
        let serving = tokio::spawn({
            let node = node.clone();
            async move { node.until_fault().await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!serving.is_finished(), "a healthy node stopped serving");
        node.wal.fatal.store(true, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(5), serving)
            .await
            .expect("a fenced node went on serving")
            .unwrap();
    }
}

/// Deletes followed to the node's disk (docs/ARCHITECTURE.md, "Deletes followed to every
/// copy"; the Followed model in crates/models/src/deletes.rs): a node given batches of a few streams, deletes of them
/// (as their records reach it), passes of the cleaner at a clock of the test's, and restarts,
/// against a reference of what each stream holds and what each delete doomed.
#[cfg(test)]
mod model_followed {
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
}

/// How a node reserves its spare segments, as an operator writes it and as the log gets it.
#[cfg(test)]
mod props_spare_fill {
    use super::*;

    /// Why: a group commit over a `fallocate`d extent converts it, which journals metadata:
    /// a 4 KiB durable write took 0.16-0.23 ms there against 0.13 over written space, and at
    /// high throughput that is most of the cost (bench/compare, 3 nodes at 1 CPU, one
    /// NVMe, fsync per group: 277-284k records/s with `fallocate` against 349-357k zero-filled).
    /// Zero-filling's own writes cost a shared disk of many small streams instead (the many-streams
    /// benchmark: 1.17-1.35x appends/s with `fallocate`). A config that does not name it
    /// zero-fills spares; one that sets it true reserves them with `fallocate`, in the log's
    /// config.
    #[test]
    fn a_config_that_does_not_name_the_spare_fill_zero_fills_spares() {
        let json =
            r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#;
        let c: NodeConfig = serde_json::from_str(json).unwrap();
        assert!(!c.storage().fallocate_spares);
        let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
        v["fallocate_spares"] = true.into();
        let c: NodeConfig = serde_json::from_value(v).unwrap();
        assert!(c.storage().fallocate_spares);
    }

    /// Why: zeros make a later fsync cheaper, which pays only where an ack waits for the
    /// fsync. Under write caching (`flush_delay_ms` > 0) none does, and the zeros cost: a roll
    /// that found no spare wrote a segment of them on the WAL thread, every node at once, and
    /// acks stalled 1.3-2.2 s (an earlier change's default). So a config that does not name the fill gets
    /// `fallocate` with write caching and zeros without; one that names it gets what it says.
    #[test]
    fn the_spare_fill_a_config_does_not_name_goes_by_write_caching_and_a_named_one_wins() {
        use proptest::prelude::*;
        proptest!(|(flush in prop_oneof![Just(0u64), 1u64..10_000], named in proptest::option::of(any::<bool>()))| {
            let mut v: serde_json::Value = serde_json::from_str(
                r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#,
            ).unwrap();
            v["flush_delay_ms"] = flush.into();
            if let Some(b) = named {
                v["fallocate_spares"] = b.into();
            }
            let c: NodeConfig = serde_json::from_value(v).unwrap();
            prop_assert_eq!(c.storage().fallocate_spares, named.unwrap_or(flush > 0));
            // (a config written back, as `init` writes one, names the fill only if it was named)
            let back = serde_json::to_value(&c).unwrap();
            prop_assert_eq!(back.get("fallocate_spares").and_then(|b| b.as_bool()), named);
        });
    }

    /// Why: main's `init` wrote `"fallocate_spares": false` into every config it made, so a
    /// write-caching node upgraded with that config keeps zero-filling its spares, the zeros
    /// landing between its deferred fsyncs: it is told at the start, by name, and only then.
    #[test]
    fn a_write_caching_node_whose_config_names_zeros_is_warned_and_no_other() {
        use proptest::prelude::*;
        proptest!(|(flush in prop_oneof![Just(0u64), 1u64..10_000], named in proptest::option::of(any::<bool>()))| {
            let mut c = NodeConfig::single(0, "a", "/x".into(), "t".into());
            (c.flush_delay_ms, c.fallocate_spares) = (flush, named);
            let w = c.spare_fill_warning();
            prop_assert_eq!(w.is_some(), flush > 0 && named == Some(false), "{:?}", w);
            if let Some(w) = w {
                for said in ["fallocate_spares", "flush_delay_ms", "icecore_spares_zeroed_total", "remove"] {
                    prop_assert!(w.contains(said), "{said:?} not in {w:?}");
                }
            }
        });
    }
}

/// The commit delay as an operator writes it in the node's config, and as the WAL gets it.
#[cfg(test)]
mod props_commit_delay {
    use super::*;

    /// Why: the many-streams benchmark's appends/s rose 1.13-1.18x at 1,000 streams on a shared disk
    /// with a 4 ms commit delay, and no lower at 4 writers or on tmpfs, where the wait is
    /// capped by the fsync before (`wal::model::the_wait_is_the_delay_capped_by_the_fsync_before_once_a_
    /// group_held_commit_siblings`): a config that does not name it gets it. One that does gets what it names, in
    /// the WAL's config.
    #[test]
    fn a_config_that_does_not_name_the_commit_delay_waits_up_to_4_ms_after_groups_of_4() {
        let json =
            r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#;
        let c: NodeConfig = serde_json::from_str(json).unwrap();
        let s = c.storage();
        assert_eq!((s.commit_delay_us, s.commit_siblings), (4000, 4));
        let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
        (v["commit_delay_us"], v["commit_siblings"]) = (0.into(), 9.into());
        let s = serde_json::from_value::<NodeConfig>(v).unwrap().storage();
        assert_eq!((s.commit_delay_us, s.commit_siblings), (0, 9));
    }
}

/// The control plane's timing as an operator writes it in the node's config.
#[cfg(test)]
mod props_control_timing {
    use super::*;

    /// Why: an election is two commits of a vote at least, each an fsync of the control
    /// plane's log. A config that does not name the timing gets elections long enough for a
    /// loaded disk (`consensus::model::a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout`);
    /// one that names it gets what it names; and one whose elections are not above its
    /// heartbeat, or do not rise, cannot elect a leader that stays, and does not start.
    #[tokio::test]
    async fn the_control_plane_s_timing_is_the_config_s_and_a_bad_one_is_refused() {
        let json =
            r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#;
        let c: NodeConfig = serde_json::from_str(json).unwrap();
        assert_eq!(
            (c.control_heartbeat_ms, c.control_election_ms),
            (250, (1000, 2000))
        );
        let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
        v["control_heartbeat_ms"] = 300.into();
        v["control_election_ms"] = serde_json::json!([1500, 3000]);
        let c: NodeConfig = serde_json::from_value(v).unwrap();
        assert_eq!(
            (c.control_heartbeat_ms, c.control_election_ms),
            (300, (1500, 3000))
        );
        let d = tempfile::tempdir().unwrap();
        for (heartbeat, election) in [(300, (300, 600)), (300, (200, 400)), (100, (900, 900))] {
            let mut c = NodeConfig::single(0, "a", d.path().join("n"), "t".into());
            (c.control_heartbeat_ms, c.control_election_ms) = (heartbeat, election);
            let e = LocalNode::open(c).await.err().unwrap().to_string();
            assert!(
                e.contains("control_election_ms") && e.contains("control_heartbeat_ms"),
                "{heartbeat} {election:?}: {e}"
            );
            assert!(
                !d.path().join("n").exists(),
                "a refused start wrote its directory"
            );
        }
    }
}

/// `encrypted_volume` against a reference, on sysfs trees made up of devices stacked on each
/// other, some dm-crypt.
#[cfg(test)]
mod props_volume {
    use super::*;
    use proptest::prelude::*;
    use std::os::unix::fs::symlink;

    proptest! {
        /// Why: an operator sets `require_encrypted_volume` so that no tenant's byte reaches a
        /// disk in the clear. A data directory on a stack of devices with dm-crypt on every
        /// path down is encrypted (LUKS under LVM, LVM under LUKS, an aggregate of encrypted
        /// disks); with a path down that has none, it is not, and the node must not start
        /// there.
        #[test]
        fn a_volume_is_encrypted_exactly_when_dm_crypt_is_below_it(
            crypt in prop::collection::vec(any::<bool>(), 1..6),
            under in prop::collection::vec(prop::collection::vec(any::<bool>(), 6), 6),
        ) {
            let sys = tempfile::tempdir().unwrap();
            let n = crypt.len();
            // device i may sit on any device j > i (a stack, no cycle)
            let on = |i: usize, j: usize| j > i && j < n && under[i][j];
            for (i, c) in crypt.iter().enumerate() {
                let d = sys.path().join(format!("devices/dm-{i}"));
                std::fs::create_dir_all(d.join("dm")).unwrap();
                std::fs::create_dir_all(d.join("slaves")).unwrap();
                let uuid = if *c { "CRYPT-LUKS2-0123-dm" } else { "LVM-abcdef" };
                std::fs::write(d.join("dm/uuid"), format!("{uuid}\n")).unwrap();
                for j in (0..n).filter(|&j| on(i, j)) {
                    symlink(format!("../../dm-{j}"), d.join(format!("slaves/dm-{j}"))).unwrap();
                }
            }
            // dm-crypt on every path down: a device on several (an aggregate of disks) is
            // encrypted only if each of them is (one plain disk of an aggregate
            // takes tenants' bytes in the clear)
            fn reference(i: usize, crypt: &[bool], on: &dyn Fn(usize, usize) -> bool) -> bool {
                let below: Vec<usize> = (0..crypt.len()).filter(|&j| on(i, j)).collect();
                crypt[i] || (!below.is_empty() && below.iter().all(|&j| reference(j, crypt, on)))
            }
            // the data directory's own device is device 0
            let data = tempfile::tempdir().unwrap();
            use std::os::unix::fs::MetadataExt;
            let dev = std::fs::metadata(data.path()).unwrap().dev();
            std::fs::create_dir_all(sys.path().join("dev/block")).unwrap();
            let entry = sys.path().join(format!("dev/block/{}:{}", libc::major(dev), libc::minor(dev)));
            symlink("../../devices/dm-0", &entry).unwrap();
            prop_assert_eq!(encrypted_volume(sys.path(), data.path()).unwrap(), reference(0, &crypt, &on));
            // a device with no dm/uuid (a disk, a partition) and nothing below is not
            std::fs::remove_file(&entry).unwrap();
            std::fs::create_dir_all(sys.path().join("devices/sda")).unwrap();
            symlink("../../devices/sda", &entry).unwrap();
            prop_assert!(!encrypted_volume(sys.path(), data.path()).unwrap());
        }
    }

    /// Why: an aggregate of disks (RAID, an LVM volume over two disks) writes to each. One
    /// encrypted disk and one plain one passed the check, and tenants' bytes went to the plain
    /// one in the clear: every device below must be encrypted, and a device whose
    /// devices below do not read is not.
    #[test]
    fn an_aggregate_is_encrypted_only_if_every_device_below_it_is() {
        for (below, encrypted) in [
            (vec![true, false], false),
            (vec![true, true], true),
            (vec![], false),
        ] {
            let sys = tempfile::tempdir().unwrap();
            let agg = sys.path().join("devices/md0");
            std::fs::create_dir_all(agg.join("slaves")).unwrap();
            for (i, crypt) in below.iter().enumerate() {
                let d = sys.path().join(format!("devices/dm-{i}"));
                std::fs::create_dir_all(d.join("dm")).unwrap();
                let uuid = if *crypt {
                    "CRYPT-LUKS2-0-dm"
                } else {
                    "LVM-abc"
                };
                std::fs::write(d.join("dm/uuid"), uuid).unwrap();
                symlink(format!("../../dm-{i}"), agg.join(format!("slaves/dm-{i}"))).unwrap();
            }
            assert_eq!(crypt_below(&agg, 0), encrypted, "{below:?}");
        }
    }

    /// Why: the walk down a device's stack stops 8 layers below the data directory's device, so
    /// a loop of `slaves` links cannot hang a start; dm-crypt 8 layers down is found, 9 is not.
    #[test]
    fn dm_crypt_is_looked_for_8_layers_down_and_no_further() {
        for (layers, found) in [(8, true), (9, false)] {
            let sys = tempfile::tempdir().unwrap();
            for i in 0..=layers {
                let d = sys.path().join(format!("devices/dm-{i}"));
                std::fs::create_dir_all(d.join("dm")).unwrap();
                std::fs::create_dir_all(d.join("slaves")).unwrap();
                let uuid = if i == layers {
                    "CRYPT-LUKS2-0123-dm"
                } else {
                    "LVM-abcdef"
                };
                std::fs::write(d.join("dm/uuid"), format!("{uuid}\n")).unwrap();
                if i < layers {
                    let below = format!("../../dm-{}", i + 1);
                    symlink(below, d.join(format!("slaves/dm-{}", i + 1))).unwrap();
                }
            }
            let data = tempfile::tempdir().unwrap();
            use std::os::unix::fs::MetadataExt;
            let dev = std::fs::metadata(data.path()).unwrap().dev();
            std::fs::create_dir_all(sys.path().join("dev/block")).unwrap();
            let entry = (sys.path()).join(format!(
                "dev/block/{}:{}",
                libc::major(dev),
                libc::minor(dev)
            ));
            symlink("../../devices/dm-0", &entry).unwrap();
            assert_eq!(
                encrypted_volume(sys.path(), data.path()).unwrap(),
                found,
                "{layers} layers"
            );
        }
    }

    /// Why: the check is what an operator relies on to keep a node off a plain disk. On this
    /// machine's own volume the node starts with the flag exactly when that volume is
    /// dm-crypt, says why when it does not, and writes nothing first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_requires_an_encrypted_volume_starts_only_on_one() {
        let d = tempfile::tempdir().unwrap();
        let data = d.path().join("data");
        let mut c = NodeConfig::single(0, "a", data.clone(), "admin".into());
        c.require_encrypted_volume = true;
        let encrypted = encrypted_volume(std::path::Path::new("/sys"), d.path()).unwrap();
        match Node::open(c).await {
            Ok(_) => assert!(encrypted),
            Err(e) => {
                assert!(!encrypted, "{e}");
                assert!(
                    e.to_string().contains("is not on an encrypted volume"),
                    "{e}"
                );
                assert!(!data.exists(), "the node wrote its directory first");
            }
        }
    }
}

#[cfg(test)]
mod props_damage {
    use super::*;
    use std::os::unix::fs::FileExt;

    fn payload(seq: u64) -> Vec<u8> {
        format!("the payload of batch {seq:04}, and of no other batch of the log").into_bytes()
    }

    fn batch(seq: u64) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &payload(seq)[..])]).unwrap()
    }

    /// A node of one, with no tail cache: every read reads its disk.
    async fn node(d: &tempfile::TempDir) -> Arc<Node> {
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        (c.target_copies, c.tail_cache_bytes) = (1, 0);
        Node::open(c).await.unwrap()
    }

    /// A live feed of stream "s" from now (`many_feed`, of the one stream), past the answer to
    /// its add: its task, its frames, and the sender of its changes, which keeps it open.
    async fn live(
        node: &Arc<Node>,
        room: usize,
    ) -> (
        tokio::task::JoinHandle<()>,
        mpsc::Receiver<Frame>,
        mpsc::Sender<Frame>,
    ) {
        let (tx, mut rx) = mpsc::channel(room);
        let (changes, changes_rx) = mpsc::channel(16);
        let add = SubscribeMany {
            add: vec!["s".into()],
            remove: vec![],
        };
        let f = Frame::new(
            Kind::SubscribeMany,
            7,
            serde_json::to_vec(&add).unwrap().into(),
        );
        let feed = node
            .clone()
            .many_feed(f, Ident::Client, tx.into(), changes_rx);
        let feed = tokio::spawn(feed);
        let answer = rx.recv().await.unwrap();
        assert_eq!(answer.kind, Kind::ControlResp, "the add's answer first");
        (feed, rx, changes)
    }

    /// Why: an owned stream's owner logs go to a feed by the log by sequence (`owner_due`), as
    /// a writer's go by the log: a batch of one that does not read ends the feed with the
    /// error, and nothing past it is sent; and a feed whose reader has gone ends at its next
    /// send, the backlog of an owner log too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_ends_at_an_owner_batch_that_does_not_read_or_a_reader_gone() {
        let d = tempfile::tempdir().unwrap();
        let node = node(&d).await;
        let s = || "s".to_string();
        let log = LogId {
            stream: s(),
            writer: OWNER.into(),
            epoch: 1,
        };
        let own = |seq, acked| Control::Own {
            stream: s(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: Some(
                Batch::encode(&log, seq, &[(seq, &payload(seq)[..])])
                    .unwrap()
                    .to_vec(),
            ),
            acked,
            gone: 0,
            ckpt: None,
        };
        node.owned_control(Control::Promise {
            stream: s(),
            epoch: 1,
        })
        .await
        .unwrap();
        for seq in 0..3 {
            node.owned_control(own(seq, 0)).await.unwrap();
        }
        let feed = async |rx_room| live(&node, rx_room).await;
        let tell = |acked| {
            let mut t = own(2, acked);
            if let Control::Own { batch, .. } = &mut t {
                *batch = None;
            }
            t
        };
        let (done, mut rx, _changes) = feed(8).await;
        // (the feed reads the node's log past the three, none of them readable yet)
        tokio::time::sleep(Duration::from_millis(300)).await;
        // the mark at 1: batch 0, and not batch 1, past it
        node.owned_control(tell(1)).await.unwrap();
        let f = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
        assert_eq!(
            Batch::parse(f.unwrap().unwrap().body).unwrap().id.first_seq,
            0
        );
        // batch 1 goes bad on the disk, and the mark at 3 frees it: the error, and nothing of
        // batch 2
        damage(&d, 1);
        node.owned_control(tell(3)).await.unwrap();
        let mut kinds = vec![];
        while let Some(f) = rx.recv().await {
            kinds.push(f.kind);
        }
        done.await.unwrap();
        assert_eq!(
            kinds,
            [Kind::Error],
            "nothing past the batch that does not read"
        );
        // a reader gone: the feed ends at its next send
        let (done, rx, _changes) = feed(1).await;
        drop(rx);
        tokio::time::timeout(Duration::from_secs(5), done)
            .await
            .unwrap()
            .unwrap();
    }

    /// Flips a byte of batch `seq`'s payload in the node's segment, in place.
    fn damage(d: &tempfile::TempDir, seq: u64) {
        let want = payload(seq);
        for e in std::fs::read_dir(d.path().join("log")).unwrap() {
            let p = e.unwrap().path();
            let n = p.file_name().unwrap().to_string_lossy().to_string();
            if !(n.starts_with("seg-") && n.ends_with(".log")) {
                continue;
            }
            let b = std::fs::read(&p).unwrap();
            if let Some(at) = b.windows(want.len()).position(|w| w == &want[..]) {
                let f = std::fs::File::options().write(true).open(&p).unwrap();
                f.write_all_at(&[b[at + 4] ^ 0x20], (at + 4) as u64)
                    .unwrap();
                return;
            }
        }
        panic!("batch {seq} not found");
    }

    /// A feed's frames until it ends (an error frame, or its sender gone).
    async fn frames(mut rx: mpsc::Receiver<Frame>) -> Vec<Frame> {
        let mut v = vec![];
        while let Ok(Some(f)) = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await {
            let end = f.kind == Kind::Error;
            v.push(f);
            if end {
                break;
            }
        }
        v
    }

    /// Why: a feed with no position to resume from (log mode: every stream on the node, or one
    /// stream from its start or from now) walks the node's whole log, and of every stream it is
    /// every tenant's. It is refused, loudly, with what a feed needs, never served or closed
    /// silently, an old client's request (`from_start`) too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_without_a_stream_and_a_cursor_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let node = node(&d).await;
        assert!(node.append(1, batch(0)).await.is_success());
        for body in [
            r#"{"stream":null,"from_start":true}"#,
            r#"{"stream":null,"from_start":false}"#,
            r#"{"stream":"s","from_start":true}"#,
            r#"{"stream":"s","from_start":false,"cursor":null}"#,
            r#"{"cursor":[]}"#,
            r#"{"stream":null,"from_start":false,"cursor":[]}"#,
        ] {
            let (tx, rx) = mpsc::channel(8);
            let f = Frame::new(Kind::Subscribe, 7, Bytes::from_static(body.as_bytes()));
            node.clone().push_loop(f, Ident::Client, tx).await;
            let got = frames(rx).await;
            assert_eq!(got.len(), 1, "{body}: nothing but the refusal");
            assert_eq!(got[0].kind, Kind::Error, "{body}");
            let e = String::from_utf8_lossy(&got[0].body);
            assert!(
                e.contains("a feed is of one stream from a cursor"),
                "{body}: {e}"
            );
        }
    }

    /// A node of one whose batches 0 and 1 are in a sealed segment and 2 in the active one,
    /// closed: its config, to open it again. (Sealed: the active segment's recovery fails
    /// closed on damage before a later group.)
    async fn sealed(d: &tempfile::TempDir) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.dedup_window_ms = Some(300_000); // (off unless configured: its window is rebuilt)
        (c.target_copies, c.tail_cache_bytes, c.segment_size) = (1, 0, 1 << 20);
        let node = Node::open(c.clone()).await.unwrap();
        for seq in 0..2 {
            assert!(node.append(1, batch(seq)).await.is_success());
        }
        node.wal.seal_when_ready().await.unwrap();
        assert!(node.append(1, batch(2)).await.is_success());
        c
    }

    /// Why: only damage is skipped (a record that fails validation). Any other error of the
    /// read, a disk's I/O error here (the sealed segment cut short), still refuses the start:
    /// a dying disk would otherwise leave the window nearly empty and retries stored twice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restart_refuses_a_dedup_window_it_cannot_read_for_an_io_error() {
        let d = tempfile::tempdir().unwrap();
        let c = sealed(&d).await;
        let want = payload(0);
        let mut segs: Vec<_> = (std::fs::read_dir(d.path().join("log")).unwrap())
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "log"))
            .collect();
        segs.sort();
        let b = std::fs::read(&segs[0]).unwrap();
        let at = b.windows(want.len()).position(|w| w == &want[..]).unwrap();
        let f = std::fs::File::options().write(true).open(&segs[0]).unwrap();
        f.set_len(at as u64).unwrap();
        let e = Node::open(c)
            .await
            .err()
            .expect("a start that cannot read its window");
        assert!(
            matches!(e.downcast_ref(), Some(icecore_storage::Error::Io(_))),
            "{e:#}"
        );
    }

    /// Why: a restart rebuilds the dedup window by reading every record logged within it. One
    /// that does not read (a byte flipped on disk) made the node refuse to start, down until an
    /// operator wiped it. The rebuild skips and counts it; the node starts, and its reads of the
    /// batch still fail (Scrub model, `rebuild_skips_unread`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restart_skips_a_batch_of_its_dedup_window_that_does_not_read() {
        let d = tempfile::tempdir().unwrap();
        let c = sealed(&d).await;
        damage(&d, 0);
        let node = Node::open(c).await.unwrap();
        assert!(
            node.metrics()
                .contains("\nicecore_dedup_rebuild_unread_total 1\n"),
            "{}",
            node.metrics()
        );
        let id = |seq| Batch::parse(batch(seq)).unwrap().id;
        assert!(node.store.try_get(&id(0)).is_err(), "never served");
        for seq in 1..3 {
            assert!(node.store.try_get(&id(seq)).unwrap().is_some());
        }
    }

    /// Why: a node alone has no peer to restore a damaged batch from. Its scrub counts the
    /// batch and says why it is not restored, rather than fail or say nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_scrub_alone_says_why_it_restores_no_damaged_batch() {
        let d = tempfile::tempdir().unwrap();
        let node = node(&d).await;
        for seq in 0..2 {
            assert!(node.append(1, batch(seq)).await.is_success());
        }
        damage(&d, 0);
        let (checked, damaged, restored, errors) = node.scrub().await.unwrap();
        assert_eq!((checked, damaged, restored), (2, 1, 0));
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].contains("no peer holds the bytes"), "{errors:?}");
    }

    /// Why: a damaged batch a peer gives back is counted restored, and is no error of the
    /// scrub's (`Ext::restore`, here `fake_ext::Fake`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_scrub_counts_a_damaged_batch_a_peer_restores() {
        let d = tempfile::tempdir().unwrap();
        let node = node(&d).await;
        for seq in 0..2 {
            assert!(node.append(1, batch(seq)).await.is_success());
        }
        damage(&d, 0);
        let _x = crate::node::fake_ext::Fake {
            restores: true,
            ..Default::default()
        }
        .attach(&node);
        let (checked, damaged, restored, errors) = node.scrub().await.unwrap();
        assert_eq!((checked, damaged, restored), (2, 1, 1));
        assert!(errors.is_empty(), "{errors:?}");
    }

    /// Why: a damaged batch is replaced only by the bytes this node acknowledged (Scrub.tla,
    /// Restore: `same_ident`), logged anew; then it reads, here and after a restart. The
    /// damaged record in the active segment is sealed first, or the next start's recovery of
    /// the log would stop at it. Other bytes under its identity restore nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_damaged_batch_is_restored_only_with_the_bytes_this_node_acknowledged() {
        let d = tempfile::tempdir().unwrap();
        let node = node(&d).await;
        // (a sealed segment before the one the damaged batch begins: the active segment is
        // told from it by where the batch is, not by there being none)
        let other = LogId {
            stream: "other".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let filler = Batch::encode(&other, 0, &[(0, b"filler")]).unwrap();
        assert!(node.append(1, filler).await.is_success());
        node.wal.seal_when_ready().await.unwrap();
        for seq in 0..2 {
            assert!(node.append(1, batch(seq)).await.is_success());
        }
        damage(&d, 0);
        let (_, damaged) = node.damaged().unwrap();
        let [(id, lsn)] = &damaged[..] else {
            panic!("{damaged:?}")
        };
        let at = |r: &icecore_storage::Reader| {
            (r.sealed().iter()).any(|&(base, end)| base <= *lsn && *lsn < end)
        };
        assert!(!at(&node.wal.reader), "in the active segment");
        let log = Batch::parse(batch(0)).unwrap().id.log;
        let other = Batch::encode(&log, 0, &[(0, b"other bytes")]).unwrap();
        let other = Batch::parse(other).unwrap();
        assert!(!node.restore_with(*lsn, other).await.unwrap());
        assert!(node.store.try_get(id).is_err(), "still damaged");
        // (a seal takes a spare segment, made in the background: `Wal::seal_when_ready`)
        while !node.wal.spare_ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let ours = Batch::parse(batch(0)).unwrap();
        assert!(node.restore_with(*lsn, ours).await.unwrap());
        assert!(at(&node.wal.reader), "sealed first");
        assert!(node.store.try_get(id).unwrap().is_some());
        drop(node);
        let node = self::node(&d).await;
        for seq in 0..2 {
            let id = Batch::parse(batch(seq)).unwrap().id;
            assert!(
                node.store.try_get(&id).unwrap().is_some(),
                "{seq} after a restart"
            );
        }
    }

    /// Why: a feed that met a batch whose record does not read went past it (the codebase
    /// audit of 2026-11-27, finding 1). A feed from a cursor at the start ends with the
    /// error and sends nothing past it: its reader asks again from where it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_ends_with_the_error_at_a_batch_that_does_not_read() {
        {
            let d = tempfile::tempdir().unwrap();
            let node = node(&d).await;
            for seq in 0..2 {
                assert!(node.append(1, batch(seq)).await.is_success());
            }
            damage(&d, 0);
            let (tx, rx) = mpsc::channel(8);
            let sub = Subscribe {
                stream: "s".into(),
                cursor: vec![],
            };
            let body = Bytes::from(serde_json::to_vec(&sub).unwrap());
            let f = Frame::new(Kind::Subscribe, 7, body);
            let feed = tokio::spawn(node.clone().push_loop(f, Ident::Client, tx));
            let got = frames(rx).await;
            let kinds: Vec<_> = got.iter().map(|f| (f.kind, f.body.is_empty())).collect();
            // (a feed confirms itself with an empty push first)
            let want = [(Kind::Push, true), (Kind::Error, false)];
            assert_eq!(kinds, want);
            feed.await.unwrap();
        }
    }

    /// Why: a live feed's read (`feed_read`, `Store::tail_raw` of its stream) that passes over
    /// another stream's LSNs and stops at a batch of its own that does not read returns
    /// nothing but a position further on. The feed must read again at once and end with the
    /// error, not wait for a wake-up that never comes (`TailWatch`, rule `retry_on_advance`).
    /// The linger holds the read until both batches are in and the feed's is damaged.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_live_feed_does_not_park_when_a_read_moves_past_another_stream_to_damage() {
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        (c.target_copies, c.tail_cache_bytes, c.feed_wake_batch_ms) = (1, 0, 1_000);
        // (1 MiB segments: `damage` reads its segment whole, and at the default 1 GiB that took
        // ~0.8 s of the 1 s linger, so under load the feed read batch 0 intact first)
        c.segment_size = 1 << 20;
        let node = Node::open(c).await.unwrap();
        let (feed, rx, _changes) = live(&node, 8).await;
        let other = LogId {
            stream: "other".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let other = Batch::encode(&other, 0, &[(0, b"other-stream".as_slice())]).unwrap();
        assert!(node.append(1, other).await.is_success());
        assert!(node.append(1, batch(0)).await.is_success());
        damage(&d, 0);
        let got = tokio::time::timeout(Duration::from_secs(5), frames(rx))
            .await
            .expect("the feed parked at a read that moved to a batch that does not read");
        assert_eq!(got.last().map(|f| f.kind), Some(Kind::Error), "{got:?}");
        feed.await.unwrap();
    }

    /// Why: a live feed (`many_feed`) holds a batch that came before its log's earlier one,
    /// and sends it once that one is there. Held, it may stop reading meanwhile: the feed ends
    /// with the error, not past it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_ends_with_the_error_at_a_held_batch_that_stopped_reading() {
        let d = tempfile::tempdir().unwrap();
        let node = node(&d).await;
        let (feed, rx, _changes) = live(&node, 8).await;
        // (the feed from now: the first batch it sees starts its logs' order)
        tokio::time::sleep(Duration::from_millis(200)).await;
        for seq in [0, 2] {
            assert!(node.append(1, batch(seq)).await.is_success());
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        damage(&d, 2);
        assert!(node.append(1, batch(1)).await.is_success());
        let got = frames(rx).await;
        let pushed = |f: &&Frame| f.kind == Kind::Push && !f.body.is_empty();
        let seqs: Vec<_> = (got.iter().filter(pushed))
            .map(|f| Batch::parse(f.body.clone()).unwrap().id.first_seq)
            .collect();
        assert_eq!(seqs, [0, 1], "nothing past the batch that does not read");
        assert_eq!(got.last().map(|f| f.kind), Some(Kind::Error));
        feed.await.unwrap();
    }

    /// Why: an event read of a batch whose record does not read is an error, not an event
    /// retention took (`gone`): a reader told it is gone passes over it.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_event_read_of_a_batch_that_does_not_read_fails() {
        let d = tempfile::tempdir().unwrap();
        let node = node(&d).await;
        for seq in 0..2 {
            assert!(node.append(1, batch(seq)).await.is_success());
        }
        let log = Batch::parse(batch(0)).unwrap().id.log;
        damage(&d, 0);
        // (the record's error, not what the event is: an event of no extents arena)
        let e = node.read_event(&log, 0, None).unwrap_err();
        assert!(format!("{e:#}").contains("reading lsn"), "{e:#}");
    }
}

#[cfg(test)]
mod props_many_feed {
    use super::*;
    use proptest::prelude::*;

    const NAMES: [&str; 3] = ["a", "b", "c"];

    #[derive(Clone, Debug)]
    enum Op {
        Write(usize),
        Add(usize),
        Remove(usize),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                5 => (0..NAMES.len()).prop_map(Op::Write),
                2 => (0..NAMES.len()).prop_map(Op::Add),
                1 => (0..NAMES.len()).prop_map(Op::Remove),
            ],
            1..30,
        )
    }

    fn log(stream: &str) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        }
    }

    /// What the reader has seen of one stream: the periods it was a member (each the sequences
    /// written then, and those delivered then), and whether it is one now.
    #[derive(Default)]
    struct Seen {
        periods: Vec<(Vec<u64>, Vec<u64>)>,
        member: bool,
    }

    /// Takes the feed's frames until the answer to a change: pushes into the periods open.
    async fn until_answer(
        rx: &mut mpsc::Receiver<Frame>,
        seen: &mut [Seen; 3],
    ) -> Result<FeedChanged, TestCaseError> {
        loop {
            let f = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
            let f = f
                .map_err(|_| TestCaseError::fail("no answer"))?
                .expect("the feed");
            match f.kind {
                Kind::ControlResp => return Ok(serde_json::from_slice(&f.body).unwrap()),
                Kind::Push => push(f, seen)?,
                k => return Err(TestCaseError::fail(format!("{k:?}: {:?}", f.body))),
            }
        }
    }

    fn push(f: Frame, seen: &mut [Seen; 3]) -> Result<(), TestCaseError> {
        let b = Batch::parse(f.body).unwrap();
        let i = NAMES.iter().position(|n| *n == b.id.log.stream).unwrap();
        prop_assert!(seen[i].member, "{} pushed while no member", NAMES[i]);
        seen[i].periods.last_mut().unwrap().1.push(b.id.first_seq);
        Ok(())
    }

    fn change(add: &[&str], remove: &[&str]) -> Frame {
        let c = SubscribeMany {
            add: add.iter().map(|s| s.to_string()).collect(),
            remove: remove.iter().map(|s| s.to_string()).collect(),
        };
        Frame::new(
            Kind::SubscribeMany,
            7,
            Bytes::from(serde_json::to_vec(&c).unwrap()),
        )
    }

    async fn next(rx: &mut mpsc::Receiver<Frame>) -> Frame {
        let f = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        f.expect("a frame within 10 s").expect("the feed's frames")
    }

    fn answer(f: Frame) -> FeedChanged {
        assert_eq!(f.kind, Kind::ControlResp, "{:?}", f.body);
        serde_json::from_slice(&f.body).unwrap()
    }

    /// Why: a member's owner log goes out a read's worth at a time (`owner_due`); a feed of
    /// several streams that took a member's read as all it had left the rest of a backlog the
    /// mark freed at once until the next wake-up (an earlier change's review, finding 1, for `many_feed`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_of_several_sends_an_owner_log_s_backlog_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
        c.target_copies = 1;
        let node = Node::open(c).await.unwrap();
        let owner = LogId {
            stream: "o".into(),
            writer: OWNER.into(),
            epoch: 1,
        };
        let own = |batch: Option<Bytes>, acked| Control::Own {
            stream: "o".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: batch.map(|b| b.to_vec()),
            gone: 0,
            acked,
            ckpt: None,
        };
        node.owned_control(Control::Promise {
            stream: "o".into(),
            epoch: 1,
        })
        .await
        .unwrap();
        for seq in 0..10 {
            let b = Batch::encode(&owner, seq, &[(seq, &vec![1u8; 200_000][..])]).unwrap();
            node.owned_control(own(Some(b), 0)).await.unwrap();
        }
        let (tx, mut rx) = mpsc::channel(64);
        let (changes, changes_rx) = mpsc::channel(16);
        let feed = tokio::spawn(node.clone().many_feed(
            change(&["o"], &[]),
            Ident::Client,
            tx.into(),
            changes_rx,
        ));
        assert_eq!(answer(next(&mut rx).await).added, ["o"]);
        node.owned_control(own(None, 10)).await.unwrap();
        let mut got = vec![];
        for _ in 0..10 {
            got.push(Batch::parse(next(&mut rx).await.body).unwrap().id.first_seq);
        }
        assert_eq!(got, (0..10).collect::<Vec<_>>());
        drop(changes);
        feed.await.unwrap();
    }

    /// An owned stream `o` on a fresh node, its owner's batches 0..3 written and none
    /// acknowledged yet.
    async fn owned_backlog(dir: &std::path::Path) -> Arc<Node> {
        let mut c = NodeConfig::single(0, "a", dir.into(), "t".into());
        c.target_copies = 1;
        let node = Node::open(c).await.unwrap();
        let promise = Control::Promise {
            stream: "o".into(),
            epoch: 1,
        };
        node.owned_control(promise).await.unwrap();
        for seq in 0..3 {
            let b = Batch::encode(&owner_log(), seq, &[(seq, b"x")]).unwrap();
            node.owned_control(own(Some(b), 0)).await.unwrap();
        }
        node
    }

    fn owner_log() -> LogId {
        LogId {
            stream: "o".into(),
            writer: OWNER.into(),
            epoch: 1,
        }
    }

    fn own(batch: Option<Bytes>, acked: u64) -> Control {
        Control::Own {
            stream: "o".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: batch.map(|b| b.to_vec()),
            gone: 0,
            acked,
            ckpt: None,
        }
    }

    /// Opens a live feed with `open` on a channel the test has filled, so its first frame (the
    /// feed's answer or start) waits for room after the feed has joined and before its first
    /// read; then the owner acknowledges the backlog, and the test takes its frame and the
    /// feed's: the feed's first frame, then the batches it sent.
    async fn joined_then_acked<F: std::future::Future<Output = ()> + Send + 'static>(
        node: &Arc<Node>,
        open: impl FnOnce(Out) -> F,
    ) -> (Frame, Vec<u64>) {
        let (tx, mut rx) = mpsc::channel(1);
        tx.send(Frame::new(Kind::Push, 0, Bytes::new()))
            .await
            .unwrap();
        let joined = node.requests[SUBSCRIBE][0].load(Ordering::Relaxed);
        let feed = tokio::spawn(open(tx.into()));
        while node.requests[SUBSCRIBE][0].load(Ordering::Relaxed) == joined {
            tokio::task::yield_now().await;
        }
        node.owned_control(own(None, 3)).await.unwrap();
        assert_eq!(rx.recv().await.unwrap().req_id, 0, "the test's frame");
        let first = next(&mut rx).await;
        let mut got = vec![];
        for _ in 0..3 {
            got.push(Batch::parse(next(&mut rx).await.body).unwrap().id.first_seq);
        }
        feed.abort();
        (first, got)
    }

    /// Why: a live feed sends what an owner's mark frees after it joined, however late its
    /// first read: it took where it stands in an owner log at that read, so a mark moved
    /// between the add and the read (an owner that acknowledges once the add is answered, on
    /// a loaded runner: CI's "a frame within 10 s" in
    /// `a_feed_of_several_sends_an_owner_log_s_backlog_at_once`) was taken as where it joined,
    /// and the backlog it freed was never sent. Here the answer waits for room, so the owner
    /// acknowledges after the add and before the first read, every run.
    #[tokio::test]
    async fn a_feed_of_several_sends_what_a_mark_moved_before_its_first_read_frees() {
        let dir = tempfile::tempdir().unwrap();
        let node = owned_backlog(dir.path()).await;
        let (_changes, changes_rx) = mpsc::channel(16);
        let (first, got) = joined_then_acked(&node, |tx| {
            node.clone()
                .many_feed(change(&["o"], &[]), Ident::Client, tx, changes_rx)
        })
        .await;
        assert_eq!(answer(first).added, ["o"]);
        assert_eq!(got, [0, 1, 2]);
    }

    /// Why: a feed of many streams with one batch each now and then is woken once a batch and
    /// reads, and writes, a member at a time: per batch, a wake, a read and a send of its own
    /// (at 50,000 streams with 2 subscribers, a 3 ms linger gave 8% more appends/s and
    /// a tenth off node CPU). With `feed_wake_batch_ms` a feed woken from idle waits that long
    /// before it reads, so the members that wake meanwhile go in the same pass: here `a`
    /// wakes it, and nothing is pushed before `b` comes 100 ms later, within its 300 ms. `a` is
    /// written once the feed is idle: the add wakes it, and a batch that lands during the read
    /// the add starts goes out with it (CI: a push within the linger, on a loaded runner). The
    /// linger is the runtime's clock, paused once the feed is idle: a runner that stalls the
    /// test between the wake and the look within the linger moves none of it (CI on an earlier change: an
    /// append that took the linger to return to the test, which then saw the push).
    #[tokio::test(flavor = "current_thread")]
    async fn a_feed_woken_from_idle_waits_its_linger_and_reads_what_woke_meanwhile() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
        c.feed_wake_batch_ms = 300;
        let node = Node::open(c).await.unwrap();
        let write = |stream: &'static str| {
            let node = node.clone();
            async move {
                let b = Batch::encode(&log(stream), 0, &[(0, b"x")]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
        };
        let (tx, mut rx) = mpsc::channel(64);
        let (changes, changes_rx) = mpsc::channel(16);
        let feed = tokio::spawn(node.clone().many_feed(
            change(&["a", "b"], &[]),
            Ident::Client,
            tx.into(),
            changes_rx,
        ));
        assert_eq!(answer(next(&mut rx).await).added, ["a", "b"]);
        // (once it is parked: the add wakes it, and a batch that lands during the read that
        // follows goes out with that read, no linger. Its first idle is not parked yet: the
        // add's wake is still pending and lingers once more (CI: a write that landed in that
        // linger went out with it), so it is parked once no idle comes for longer than one)
        let deadline = crate::clock::tokio_now() + Duration::from_secs(30);
        let mut idles = 0;
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let now = node.feed_idles.load(Ordering::Relaxed);
            if now > 0 && now == idles {
                break;
            }
            idles = now;
            assert!(
                crate::clock::tokio_now() < deadline,
                "the feed never parked"
            );
        }
        tokio::time::pause();
        write("a").await;
        let early = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
        assert!(early.is_err(), "pushed within the linger: {early:?}");
        write("b").await;
        let mut got = vec![];
        for _ in 0..2 {
            let f = next(&mut rx).await;
            assert_eq!(f.kind, Kind::Push);
            got.push(Batch::parse(f.body).unwrap().id.log.stream);
        }
        got.sort();
        assert_eq!(got, ["a", "b"]);
        drop(changes);
        feed.await.unwrap();
    }

    /// Why: what a feed of several streams does at its edges, each as a feed of one stream
    /// does: a member added twice is one member and a stream removed that was none is answered
    /// all the same; a reader whose key the node cannot check is refused the member, not the
    /// feed; a change that is no change ends the feed with why; a wake-up with nothing of a
    /// member to read (the node's log moved past other streams' batches) reads on and waits; and
    /// the feed ends when its reader goes, or its changes do.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_edges_of_a_feed_of_several_streams() {
        let dir = tempfile::tempdir().unwrap();
        let node = Node::open(NodeConfig::single(0, "a", dir.path().into(), "t".into()))
            .await
            .unwrap();
        let write = |stream: &'static str, seq: u64| {
            let node = node.clone();
            async move {
                let b = Batch::encode(&log(stream), seq, &[(seq, b"x")]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
        };
        let open = |ident: Ident| {
            let (tx, rx) = mpsc::channel(64);
            let (changes, changes_rx) = mpsc::channel(16);
            let feed = tokio::spawn(node.clone().many_feed(
                change(&[], &[]),
                ident,
                tx.into(),
                changes_rx,
            ));
            (feed, rx, changes)
        };
        let (feed, mut rx, changes) = open(Ident::Client);
        assert_eq!(answer(next(&mut rx).await), FeedChanged::default());
        changes.send(change(&["a", "a"], &["b"])).await.unwrap();
        let done = answer(next(&mut rx).await);
        assert_eq!(done.added, ["a", "a"]);
        assert_eq!(done.removed, ["b"]);
        // a member's wake-up past another stream's batch only: it reads on, and sends nothing
        write("b", 0).await;
        node.store.wake_watchers();
        write("a", 0).await;
        let f = next(&mut rx).await;
        assert_eq!(f.kind, Kind::Push);
        assert_eq!(Batch::parse(f.body).unwrap().id.log.stream, "a");
        // no change at all: the feed ends with why
        changes
            .send(Frame::new(Kind::SubscribeMany, 7, Bytes::from_static(b"{")))
            .await
            .unwrap();
        let f = next(&mut rx).await;
        assert_eq!(f.kind, Kind::Error);
        feed.await.unwrap();
        // a key this node cannot check (it keeps no control plane) opens no member
        let key = Presented {
            tenant: ([0; 32], 0),
            key: ([0; 32], 0),
            digest: [0; 32],
        };
        let (feed, mut rx, changes) = open(Ident::Key(key));
        answer(next(&mut rx).await);
        changes.send(change(&["a"], &[])).await.unwrap();
        let done = answer(next(&mut rx).await);
        assert!(done.added.is_empty(), "{done:?}");
        assert_eq!(done.refused.len(), 1, "{done:?}");
        // its changes gone (its connection's reader), the feed ends
        drop(changes);
        feed.await.unwrap();
        // its reader gone, the feed ends at its next send (or as it waits: it may have gone
        // before the change came)
        let (feed, rx, changes) = open(Ident::Client);
        drop(rx);
        let _ = changes.send(change(&["a"], &[])).await;
        feed.await.unwrap();
        // and so it does when it goes while the feed waits to send a member's batches (more
        // than its connection holds)
        let (feed, mut rx, changes) = open(Ident::Client);
        answer(next(&mut rx).await);
        changes.send(change(&["c"], &[])).await.unwrap();
        answer(next(&mut rx).await);
        for seq in 0..100 {
            write("c", seq).await;
        }
        let f = next(&mut rx).await;
        assert_eq!(f.kind, Kind::Push);
        tokio::time::sleep(Duration::from_millis(200)).await; // (the feed waits on the full wire)
        drop(rx);
        feed.await.unwrap();
        drop(changes);
        // a connection takes as many feeds of several streams as of one, and refuses more
        let (client, server) = tokio::io::duplex(1 << 20);
        let (sr, sw) = tokio::io::split(server);
        let serving = tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw)));
        let (mut cr, mut cw) = tokio::io::split(client);
        use tokio::io::AsyncWriteExt;
        let mut out = BytesMut::new();
        let hello = Hello {
            token: "t".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        Frame::new(
            Kind::Hello,
            1,
            Bytes::from(serde_json::to_vec(&hello).unwrap()),
        )
        .encode_into(&mut out);
        for id in 0..=MAX_FEEDS_PER_CONN as u64 {
            let mut f = change(&[], &[]);
            f.req_id = 100 + id;
            f.encode_into(&mut out);
        }
        cw.write_all(&out).await.unwrap();
        let mut buf = BytesMut::new();
        let refused = loop {
            let f = crate::rpc::read_frame(&mut cr, &mut buf)
                .await
                .unwrap()
                .unwrap();
            if f.kind == Kind::Error {
                break f;
            }
        };
        assert_eq!(refused.req_id, 100 + MAX_FEEDS_PER_CONN as u64);
        drop((cr, cw));
        serving.await.unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]

        /// Why: a feed of several streams (`MultiFeed` in `crates/models`) must give each
        /// member what a live feed of it alone would: what is written while it is a member,
        /// each batch once and in sequence (`InOrder`), from its live start at the add, nothing
        /// of it once its remove is answered (`NoneAfterRemove`), and, waited for, all of it
        /// (`NothingMissed`). Members are added and removed while their batches arrive.
        ///
        /// With `feed_wake_batch_ms` too: a feed woken from idle waits before it reads, so one
        /// pass takes every member that woke meanwhile; it must lose no wake.
        #[test]
        fn a_feed_of_several_streams_gives_each_member_what_a_feed_of_it_would(
            ops in ops(),
            wake_ms in prop::option::of(1u64..20),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let dir = tempfile::tempdir().unwrap();
                let mut c = NodeConfig::single(0, "a", dir.path().into(), "t".into());
                c.feed_wake_batch_ms = wake_ms.unwrap_or(0);
                let node = Node::open(c).await.unwrap();
                // a client's connection: its hello, then the feed's frames on one req_id
                let (client, server) = tokio::io::duplex(1 << 20);
                let (sr, sw) = tokio::io::split(server);
                let serving = tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw)));
                let (mut cr, mut cw) = tokio::io::split(client);
                let send = |f: Frame| {
                    let mut out = BytesMut::new();
                    f.encode_into(&mut out);
                    out.freeze()
                };
                let hello = Hello { token: "t".into(), node_id: None, incarnation: None, protocol: None };
                let hello = Frame::new(Kind::Hello, 1, Bytes::from(serde_json::to_vec(&hello).unwrap()));
                use tokio::io::AsyncWriteExt;
                cw.write_all(&send(hello)).await.unwrap();
                let (tx, mut rx) = mpsc::channel(64);
                let reading = tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut cr, &mut buf).await {
                        if tx.send(f).await.is_err() {
                            break;
                        }
                    }
                });
                let ack = rx.recv().await.unwrap();
                prop_assert_eq!(ack.kind, Kind::Ack);
                let change = |add: &[usize], remove: &[usize]| {
                    let c = SubscribeMany {
                        add: add.iter().map(|&i| NAMES[i].into()).collect(),
                        remove: remove.iter().map(|&i| NAMES[i].into()).collect(),
                    };
                    Frame::new(Kind::SubscribeMany, 7, Bytes::from(serde_json::to_vec(&c).unwrap()))
                };
                cw.write_all(&send(change(&[], &[]))).await.unwrap();
                let mut seen: [Seen; 3] = Default::default();
                until_answer(&mut rx, &mut seen).await?;
                let mut next = [0u64; 3];
                for op in ops {
                    match op {
                        Op::Write(i) => {
                            let b = Batch::encode(&log(NAMES[i]), next[i], &[(next[i], b"x")]).unwrap();
                            prop_assert!(node.append(1, b).await.is_success());
                            if seen[i].member {
                                seen[i].periods.last_mut().unwrap().0.push(next[i]);
                            }
                            next[i] += 1;
                        }
                        Op::Add(i) | Op::Remove(i) => {
                            let add = matches!(op, Op::Add(_));
                            let f = if add { change(&[i], &[]) } else { change(&[], &[i]) };
                            cw.write_all(&send(f)).await.unwrap();
                            let done = until_answer(&mut rx, &mut seen).await?;
                            if add {
                                prop_assert_eq!(&done.added, &vec![NAMES[i].to_string()]);
                                if !seen[i].member {
                                    seen[i].periods.push(Default::default());
                                }
                            } else {
                                prop_assert_eq!(&done.removed, &vec![NAMES[i].to_string()]);
                            }
                            seen[i].member = add;
                        }
                    }
                }
                // what is still owed, waited for: every open period delivered whole
                let owed = |seen: &[Seen; 3]| {
                    seen.iter().any(|s| s.member && s.periods.last().is_some_and(|p| p.1.len() < p.0.len()))
                };
                while owed(&seen) {
                    let f = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
                    let f = f.map_err(|_| TestCaseError::fail("NothingMissed: a member's batch never came"))?;
                    push(f.unwrap(), &mut seen)?;
                }
                for (i, s) in seen.iter().enumerate() {
                    for (written, delivered) in &s.periods {
                        prop_assert!(
                            written.starts_with(delivered),
                            "{}: delivered {delivered:?} of {written:?}",
                            NAMES[i]
                        );
                    }
                }
                // (the connection closes once both of its halves are gone)
                reading.abort();
                let _ = reading.await;
                drop(cw);
                serving.await.unwrap();
                Ok(())
            })?;
        }
    }
}

#[cfg(test)]
mod props_metrics {
    use super::*;

    use proptest::prelude::*;

    use std::collections::BTreeSet;

    fn config(dir: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        (c.segment_size, c.peer_token) = (16 << 10, Some("peers".into()));
        let age = |ms| StreamConfig {
            retention_ms: ms,
            ..Default::default()
        };
        c.streams.insert("s/*".into(), age(Some(5_000)));
        c.streams.insert("s/long/*".into(), age(None));
        c.streams.insert("named".into(), age(Some(10_000)));
        // Scoped tokens are the Enterprise edition's; the other metrics hold without them.
        #[cfg(feature = "enterprise")]
        {
            let token = |token: &str, prefixes: &[&str]| TokenConfig {
                token: token.into(),
                prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
                read: true,
                write: true,
                append_bytes_per_s: None,
            };
            c.tokens = vec![
                token("t0", &["s/"]),
                token("t1", &["x/", "y/"]),
                token("t2", &["s/"]),
            ];
        }
        c
    }

    fn log(stream: &str) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        }
    }

    async fn write(node: &Arc<Node>, stream: &str, n: u64) {
        for seq in 0..n {
            let b = Batch::encode(&log(stream), seq, &[(seq, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
    }

    async fn commit(node: &Arc<Node>, group: &str, stream: &str, at: u64) {
        let pos: Cursor = [(log(stream), at)].into_iter().collect();
        node.commit_position(group, stream, &pos).await.unwrap();
    }

    /// The series of a metric, by their labels.
    fn series(m: &str, name: &str) -> BTreeMap<String, u64> {
        (m.lines()
            .filter_map(|l| l.strip_prefix(name)?.strip_prefix('{')))
        .map(|l| {
            let (labels, v) = l.rsplit_once("} ").unwrap();
            (labels.to_string(), v.parse().unwrap())
        })
        .collect()
    }

    const STREAMS: [&str; 6] = ["named", "free", "s/1", "s/2", "s/long/1", "s/long/2"];

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(12))]

        /// Why: with a stream per session, a series per reader group and stream grows without
        /// bound, and so does every scrape. The series of a scrape are those of the rule
        /// spelled out here: a position on a class's stream is counted under its class (one
        /// series a class, however many streams and groups), with the events its readers lag
        /// by; a stream the config names keeps a series per group, as an operator's alerts on
        /// it expect, and so does a stream no config covers (as before classes).
        #[test]
        fn a_scrape_s_reader_series_are_per_class_except_for_streams_named_or_uncovered(
            commits in prop::collection::vec((0usize..3, 0usize..6, 0u64..4), 0..12),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            let d = tempfile::tempdir().unwrap();
            let m = rt.block_on(async {
                let node = Node::open(config(d.path())).await.unwrap();
                for stream in STREAMS {
                    write(&node, stream, 4).await;
                }
                for &(g, s, at) in &commits {
                    commit(&node, &format!("g{g}"), STREAMS[s], at).await;
                }
                node.metrics()
            });
            // the reference: the last commit of each (group, stream)
            let last: BTreeMap<(usize, usize), u64> = commits.iter().map(|&(g, s, at)| ((g, s), at)).collect();
            let (mut own, mut count, mut lag) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
            for (&(g, s), &at) in &last {
                let class = match STREAMS[s] {
                    x if x.starts_with("s/long/") => "s/long/*",
                    x if x.starts_with("s/") => "s/*",
                    _ => {
                        own.insert(format!("group=\"g{g}\",stream=\"{}\"", STREAMS[s]), 4 - at);
                        continue;
                    }
                };
                *count.entry(format!("stream=\"{class}\"")).or_insert(0) += 1;
                *lag.entry(format!("stream=\"{class}\"")).or_insert(0) += 4 - at;
            }
            for class in ["s/*", "s/long/*"] {
                // (a class without positions has its series all the same: a count of 0)
                count.entry(format!("stream=\"{class}\"")).or_insert(0);
                lag.entry(format!("stream=\"{class}\"")).or_insert(0);
            }
            prop_assert_eq!(series(&m, "icecore_group_lag_events"), own.clone());
            prop_assert_eq!(series(&m, "icecore_group_commit_age_seconds").len(), own.len());
            prop_assert_eq!(series(&m, "icecore_class_positions"), count);
            prop_assert_eq!(series(&m, "icecore_class_lag_events"), lag);
        }

        /// Why: a reader's position is kept in RAM and in a snapshot, one per group and stream,
        /// and with a stream per session they would pile up for good. A position older than
        /// its stream's age limit points at nothing the stream still holds (everything at or
        /// before it has expired), so a retention pass drops it, and a reader that comes back
        /// later starts where the stream now starts. Others stay: of a stream without an age
        /// limit, and younger ones. After a restart the log may give an expired one back; the
        /// next pass drops it again.
        #[test]
        fn a_position_expires_with_its_stream_s_age_limit_and_no_sooner(
            ops in prop::collection::vec(prop_oneof![
                4 => (0usize..2, 0usize..6).prop_map(|(g, s)| (g, s, 0)),
                // a pass, this many seconds from now (ages are 5 s and 10 s); a restart
                2 => prop_oneof![Just(0u64), Just(2), Just(7), Just(30)].prop_map(|t| (9, 0, t)),
                1 => Just((8, 0, 0)),
            ], 1..14),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            let d = tempfile::tempdir().unwrap();
            rt.block_on(async {
                let mut node = Node::open(config(d.path())).await.unwrap();
                for stream in STREAMS {
                    write(&node, stream, 1).await;
                }
                // the reference: each position's commit time, as the node recorded it
                let mut held = BTreeMap::new();
                let mut later = 0;
                for (g, s, t) in ops {
                    match g {
                        9 => later = later.max(t), // (time does not go back)
                        8 => {
                            drop(node);
                            tokio::time::sleep(Duration::from_millis(300)).await; // the WAL thread releases its lock
                            node = Node::open(config(d.path())).await.unwrap();
                        }
                        _ => {
                            let group = format!("g{g}");
                            commit(&node, &group, STREAMS[s], 1).await;
                            let key = position_key(&group, STREAMS[s]);
                            let at_us = node.compact.lock()[POSITIONS][&key].0.0;
                            held.insert((g, s), at_us / 1000);
                            continue;
                        }
                    }
                    // (the clock the test runs on moves too: restarts take a while)
                    let now = crate::store::now_ms() + later * 1000;
                    node.expire_positions(now);
                    let limit = |s: usize| match STREAMS[s] {
                        "named" => Some(10_000),
                        "s/1" | "s/2" => Some(5_000),
                        _ => None,
                    };
                    held.retain(|&(_, s), at| limit(s).is_none_or(|l| now - *at <= l));
                    let got: BTreeSet<(usize, usize)> = (0..2)
                        .flat_map(|g| (0..6).map(move |s| (g, s)))
                        .filter(|&(g, s)| node.position(&format!("g{g}"), STREAMS[s]).is_some())
                        .collect();
                    let want: BTreeSet<(usize, usize)> = held.keys().copied().collect();
                    assert_eq!(got, want, "{later} s later");
                }
            });
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn as_many_series_at_ten_sessions_as_at_seventy_and_a_scrape_loads_no_idle_stream() {
        // Why: `/metrics` is read every few seconds. Its size must not grow with the sessions,
        // and counting a class's lag must not load its idle streams from disk, or a scrape
        // costs what the node holds: the class's lag is that of its streams in RAM, and its
        // positions are counted without their streams.
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        (c.dormant_after_ms, c.hot_streams_bytes) = (0, 0);
        let node = Node::open(c).await.unwrap();
        let mut lines = vec![];
        for round in [10usize, 60] {
            for i in 0..round {
                let stream = format!("s/{round}-{i}");
                write(&node, &stream, 4).await;
                commit(&node, &format!("g{i}"), &stream, 1).await;
                // and a stream no config covers: its ingest is counted under `*`
                write(&node, &format!("free/{round}-{i}"), 1).await;
            }
            lines.push(node.metrics().lines().count());
        }
        assert_eq!(lines[0], lines[1], "as many series at 10 streams as at 70");
        let class = r#"stream="s/*""#.to_string();
        let m = node.metrics();
        assert_eq!(series(&m, "icecore_class_positions")[&class], 70);
        assert_eq!(series(&m, "icecore_class_lag_events")[&class], 70 * 3);
        // sealed, absorbed and out of RAM
        for seq in 0..8 {
            let b = Batch::encode(&log("filler"), seq, &[(seq, &[0u8; 5_000][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.apply_retention().await.unwrap();
        let in_ram = node.store.streams_in_ram();
        assert!(!in_ram.iter().any(|s| s.starts_with("s/")), "{in_ram:?}");
        let loads = node.store.hot_stats().loads;
        let m = node.metrics();
        assert_eq!(node.store.hot_stats().loads, loads, "no stream loaded");
        assert_eq!(series(&m, "icecore_class_positions")[&class], 70);
        assert_eq!(series(&m, "icecore_class_lag_events")[&class], 0);
        // one of them written to again: in RAM, and its readers' lag counted
        let b = Batch::encode(&log("s/10-3"), 4, &[(4, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        assert_eq!(
            series(&node.metrics(), "icecore_class_lag_events")[&class],
            4
        );
    }

    #[test]
    fn a_path_gone_since_it_was_listed_holds_nothing_and_has_no_volume() {
        let gone = std::path::Path::new("/nonexistent/icecore");
        assert_eq!(du(gone), 0);
        assert_eq!(volume(gone), None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retention_pass_is_timed() {
        // Why: the first time a node reaches its cap, copy-forward starts (about 4.5 h into a
        // staging run): how often passes run and how long they take shows it.
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let count = |n: &Node| value(&n.metrics(), "icecore_retention_seconds_count").unwrap();
        assert_eq!(count(&node), 0.0);
        node.apply_retention().await.unwrap();
        node.apply_retention().await.unwrap();
        assert_eq!(count(&node), 2.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn trims_and_deletes_are_counted() {
        // Why: retention by class and deletes act without anyone asking. An operator needs to
        // see them happen (or not): batches trimmed, by class or by the stream's own name,
        // and the deletes this node accepted.
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        for stream in ["named", "s/1", "s/2", "free"] {
            write(&node, stream, 3).await;
        }
        let later = crate::store::now_ms() + 7_000;
        for stream in ["named", "s/1", "s/2", "free"] {
            node.expire(stream, later);
        }
        node.delete_stream("free").await.unwrap();
        node.delete_stream("nothing").await.unwrap();
        let m = node.metrics();
        // (a delete is the node's own record: counted under its stream's own name)
        assert_eq!(
            series(&m, "icecore_appended_events_total")[r#"stream="__floors""#],
            1
        );
        let trimmed = series(&m, "icecore_retention_trimmed_batches_total");
        assert_eq!(trimmed, [(r#"stream="s/*""#.to_string(), 6)].into());
        assert!(
            m.lines().any(|l| l == "icecore_stream_deletes_total 1"),
            "{m}"
        );
    }

    /// The value of an unlabelled series.
    fn value(m: &str, name: &str) -> Option<f64> {
        m.lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
    }

    fn keyed(stream: &str, writer: usize, seq: u64, variant: u8, key: u8) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: format!("w{writer}"),
            epoch: 1,
        };
        let payload = vec![variant; 10 + variant as usize];
        Batch::encode_keyed(&log, seq, &[(seq, &[key], &payload)]).unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_index_s_entries_are_counted_by_kind() {
        // Why: a node's memory crept at a capped log and nothing said which part of its index
        // grew. Each kind is what the store holds of it now: here two writer logs
        // on each of two streams, with sealed segments absorbed and a batch in RAM.
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        // (two writers, not two epochs of one: a writer's older epoch is closed once a newer
        // one is stored, the CursorBound model in crates/models/src/cursor.rs, Fence)
        for seq in 0..40 {
            for (stream, writer) in [("free", "w"), ("free", "v"), ("named", "w"), ("named", "v")] {
                let b = Batch::encode(
                    &LogId {
                        writer: writer.into(),
                        ..log(stream)
                    },
                    seq,
                    &[(seq, &[7; 500])],
                );
                assert!(node.append(1, b.unwrap()).await.is_success());
            }
        }
        node.apply_retention().await.unwrap();
        let x = node.store.index_stats();
        let sealed = node.wal.reader.sealed().len() as u64;
        assert!(sealed > 2, "{sealed} sealed segments");
        // every log and stream has batches in every sealed segment, and in RAM
        assert_eq!(
            (x.logs, x.log_segments, x.stream_segments),
            (4, 4 * sealed, 2 * sealed)
        );
        assert!(x.batches > 0 && x.batches < 160, "{x:?}");
        let want: BTreeMap<String, u64> = [
            ("writer_log", 4),
            ("log_segment", x.log_segments),
            ("stream_segment", x.stream_segments),
            ("batch", x.batches),
            ("pending", 0),
            ("dead", 0),
        ]
        .map(|(k, n)| (format!("kind=\"{k}\""), n))
        .into();
        assert_eq!(series(&node.metrics(), "icecore_index_entries"), want);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_the_node_cannot_take_is_timed_as_rejected_or_an_error() {
        // Why: a client told "unknown" retries elsewhere, one told "rejected" gives up; an
        // operator tells a sick node (errors) from bad requests (rejections).
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let b = keyed("free", 0, 0, 0, 0);
        assert_eq!(node.append(2, b.clone()).await.status, AckStatus::Rejected); // 2 of 1 node
        assert_eq!(
            node.append(1, Bytes::from_static(b"junk")).await.status,
            AckStatus::Rejected
        );
        node.wal.fatal.store(true, Ordering::Release);
        assert_eq!(node.append(1, b).await.status, AckStatus::Unknown);
        let n = series(&node.metrics(), "icecore_append_seconds_count");
        let want: BTreeMap<String, u64> =
            [("duplicate", 0), ("error", 1), ("ok", 0), ("rejected", 2)]
                .map(|(o, n)| (format!("outcome=\"{o}\""), n))
                .into();
        assert_eq!(n, want);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn each_group_commit_is_timed_with_its_bytes_with_write_caching_or_without() {
        // Why: a slow disk (contention with Redpanda on a shared local-path volume) shows as slow
        // group commits before it shows anywhere else; their bytes show whether group commit
        // groups at all. Each fsync is one observation, and its bytes are what it made durable.
        // Write caching is the Enterprise edition's; a Community node is timed without it.
        let delays: &[u64] = if cfg!(feature = "enterprise") {
            &[0, 20]
        } else {
            &[0]
        };
        for &delay in delays {
            let d = tempfile::tempdir().unwrap();
            let mut c = config(d.path());
            c.flush_delay_ms = delay;
            let node = Node::open(c).await.unwrap();
            let m = node.metrics();
            let (syncs0, bytes0) = (
                value(&m, "icecore_fsyncs_total").unwrap(),
                value(&m, "icecore_log_bytes").unwrap(),
            );
            let seconds0 = value(&m, "icecore_fsync_seconds_count").unwrap();
            for seq in 0..5 {
                let b = Batch::encode(&log("free"), seq, &[(seq, &[7u8; 900][..])]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
            if delay > 0 {
                node.wal.sync().await.unwrap();
            }
            let m = node.metrics();
            let syncs = value(&m, "icecore_fsyncs_total").unwrap() - syncs0;
            assert!(syncs >= 1.0, "{m}");
            assert_eq!(
                value(&m, "icecore_fsync_seconds_count").unwrap() - seconds0,
                syncs,
                "{m}"
            );
            assert_eq!(
                value(&m, "icecore_fsync_batch_bytes_count").unwrap() - seconds0,
                syncs,
                "{m}"
            );
            if delay == 0 {
                assert_eq!(syncs, 5.0, "one group commit an append: {m}");
            }
            let grew = value(&m, "icecore_log_bytes").unwrap() - bytes0;
            assert!(grew > 5.0 * 900.0, "{m}");
            assert_eq!(
                value(&m, "icecore_fsync_batch_bytes_sum").unwrap(),
                grew,
                "{m}"
            );
            let bucket = |le: &str| {
                m.lines()
                    .find_map(|l| {
                        l.strip_prefix(&format!("icecore_fsync_seconds_bucket{{le=\"{le}\"}} "))
                    })
                    .map(|v| v.parse::<f64>().unwrap())
            };
            assert_eq!(bucket("+Inf"), value(&m, "icecore_fsync_seconds_count"));
        }
    }

    /// What `du` says the directory holds, in bytes.
    fn du_says(dir: &std::path::Path) -> u64 {
        let out = std::process::Command::new("du")
            .args(["-s", "--block-size=1"])
            .arg(dir)
            .output()
            .unwrap();
        String::from_utf8(out.stdout)
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_data_directory_s_bytes_are_what_du_counts_and_its_volume_what_statvfs_says() {
        // Why: on local-path, the kubelet's volume stats are the whole node filesystem, shared
        // with Redpanda's volume: Icecore's own growth was a `du` in the pod. The gauge is that
        // `du`, and the volume's free and total bytes are statvfs's, beside the node's cap.
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.retention_bytes = Some(1 << 30);
        let node = Node::open(c).await.unwrap();
        write(&node, "free", 40).await;
        // (the preallocator may be making a spare: wait for a quiet directory)
        let t = crate::clock::now();
        loop {
            let a = value(&node.metrics(), "icecore_data_dir_bytes").unwrap() as u64;
            let want = du_says(d.path());
            let b = value(&node.metrics(), "icecore_data_dir_bytes").unwrap() as u64;
            if a == want && b == want {
                break;
            }
            assert!(
                crate::clock::elapsed(t) < Duration::from_secs(10),
                "{a} {b} != du {want}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let m = node.metrics();
        assert!(
            value(&m, "icecore_data_dir_bytes").unwrap() > 16.0 * 1024.0,
            "{m}"
        );
        let (free, cap) = (
            value(&m, "icecore_data_dir_free_bytes").unwrap(),
            value(&m, "icecore_data_dir_capacity_bytes").unwrap(),
        );
        let df = std::process::Command::new("df")
            .args(["--block-size=1", "--output=size,avail"])
            .arg(d.path())
            .output()
            .unwrap();
        let df = String::from_utf8(df.stdout).unwrap();
        let v: Vec<f64> = df
            .lines()
            .nth(1)
            .unwrap()
            .split_whitespace()
            .map(|x| x.parse().unwrap())
            .collect();
        assert_eq!(cap, v[0], "{df}");
        assert!(
            free > 0.0 && free <= cap && (free - v[1]).abs() < (256 << 20) as f64,
            "{free} {df}"
        );
        assert_eq!(
            value(&m, "icecore_retention_bytes_limit"),
            Some((1u64 << 30) as f64)
        );
    }

    /// Why: `process_cpu_seconds_total` is user plus system time. With both nonzero (the
    /// syscalls make system time), any other combination of the two fields reads far off.
    #[test]
    fn process_cpu_is_user_plus_system_time() {
        let t = crate::clock::now();
        let mut x = 0u64;
        while crate::clock::elapsed(t) < Duration::from_millis(400) {
            x = x.wrapping_add(std::fs::metadata("/proc/self").map_or(1, |m| m.len()));
        }
        std::hint::black_box(x);
        // SAFETY: rusage is plain integers: all zeroes is a value of it
        #[allow(unsafe_code)]
        let mut u: libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: getrusage writes the struct it is given, and nothing else
        #[allow(unsafe_code)]
        let got = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
        assert_eq!(got, 0);
        let tv = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
        let used = tv(u.ru_utime) + tv(u.ru_stime);
        let (cpu, ..) = process().unwrap();
        assert!(
            (cpu - used).abs() < 0.05,
            "{cpu} against getrusage's {used}"
        );
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_subscription_is_counted_by_how_it_went() {
        // Why: a feed is a request that never ends, so it is counted when it starts; a token
        // refused a stream, and a body that is no subscription, are the failures an operator
        // looks for (a client misconfigured after a rotation).
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let sub = |ident: Ident, body: Vec<u8>| {
            let (node, (tx, rx)) = (node.clone(), mpsc::channel(8));
            let f = Frame::new(Kind::Subscribe, 7, Bytes::from(body));
            (tokio::spawn(node.push_loop(f, ident, tx)), rx)
        };
        let body = |stream: &str| {
            serde_json::to_vec(&Subscribe {
                stream: stream.into(),
                cursor: vec![],
            })
            .unwrap()
        };
        // refused: outside the token's prefixes; no subscription at all
        let (a, mut ra) = sub(Ident::Scoped(1), body("s/1"));
        let (b, mut rb) = sub(Ident::Client, b"not json".to_vec());
        for (task, rx) in [(a, &mut ra), (b, &mut rb)] {
            assert_eq!(rx.recv().await.unwrap().kind, Kind::Error);
            task.await.unwrap();
        }
        // accepted: confirmed by an empty push, and counted
        let (c, mut rc) = sub(Ident::Scoped(0), body("s/1"));
        assert_eq!(rc.recv().await.unwrap().kind, Kind::Push);
        let (d2, mut rd) = sub(Ident::Client, body("free"));
        assert_eq!(rd.recv().await.unwrap().kind, Kind::Push);
        let m = node.metrics();
        let n = |outcome: &str| {
            series(&m, "icecore_requests_total")
                [&format!("kind=\"subscribe\",outcome=\"{outcome}\"")]
        };
        assert_eq!((n("ok"), n("forbidden"), n("error")), (2, 1, 1), "{m}");
        c.abort();
        d2.abort();
    }
}

#[cfg(test)]
mod props_tokens {
    // Most of these tests are of the Enterprise edition; its helpers go unused without it.
    #![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]

    use super::*;

    use proptest::prelude::*;

    fn token(token: &str, prefixes: &[&str], read: bool, write: bool) -> TokenConfig {
        TokenConfig {
            token: token.into(),
            prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
            read,
            write,
            append_bytes_per_s: None,
        }
    }

    proptest! {
        /// Why: a tenant's token must reach its own streams and nothing else. Against the rule
        /// spelled out: only a read or a write, only if the token has that, only of a stream
        /// under one of its prefixes, at a boundary (`/`, `.`, the name's end, or a prefix
        /// that ends in one: P1), never of the node's own streams.
        #[test]
        fn a_scoped_token_reaches_only_its_prefixes_to_read_or_write(
            prefixes in prop::collection::vec(prop_oneof!["[a_/]{0,3}", Just("_".to_string()), Just("_usage/".to_string())], 0..4),
            read: bool, write: bool,
            stream in prop_oneof!["[a_/]{0,5}", "_usage/[a/]{0,3}"], kind in 0..4,
        ) {
            let t = TokenConfig { append_bytes_per_s: None, token: "t".into(), prefixes: prefixes.clone(), read, write };
            let under = prefixes.iter().any(|p| {
                stream.len() >= p.len() && stream[..p.len()] == p[..]
                    && (p.is_empty() || p.ends_with('/') || stream.len() == p.len() || stream.as_bytes()[p.len()] == b'/')
            });
            // (the node's own streams, and the usage ledgers: an earlier change)
            let own = (stream.len() >= 2 && &stream[..2] == "__") || stream.starts_with("_usage/");
            let (need, want) = match kind {
                0 => (Need::Read(&stream), read && under && !own),
                1 => (Need::Write(&stream), write && under && !own),
                2 => (Need::Reach(&stream), (read || write) && under && !own),
                _ => (Need::All, false),
            };
            prop_assert_eq!(t.allows(need), want);
            if let Some(prefix) = prefixes.first() {
                let s = Scope { prefix: prefix.clone(), read, write, class: Default::default() };
                let one = TokenConfig { prefixes: vec![prefix.clone()], ..t };
                prop_assert_eq!(key_allows(&s, need), one.allows(need));
            }
        }

        #[test]
        fn constant_time_eq_agrees_with_slice_equality(
            a in prop::collection::vec(any::<u8>(), 0..32),
            b in prop::collection::vec(any::<u8>(), 0..32),
            flip in 1u8..=255,
        ) {
            prop_assert!(constant_time_eq(&a, &a));
            prop_assert_eq!(constant_time_eq(&a, &b), a == b);
            // (a secret and a longer one it starts with: lengths are compared as digests)
            prop_assert!(!constant_time_eq(&a, &[&a[..], &b[..], &[flip]].concat()));
            if !a.is_empty() {
                let mut one = a.clone();
                one[0] ^= flip;
                prop_assert!(!constant_time_eq(&a, &one));
            }
            if a.len() >= 2 {
                let mut two = a.clone();
                two[0] ^= flip;
                two[1] ^= flip;
                prop_assert!(!constant_time_eq(&a, &two));
            }
        }
    }

    #[test]
    fn every_request_about_one_stream_needs_that_stream_and_the_others_everything() {
        // Why: a request classified wrongly is a hole in every tenant's wall. Each kind of
        // control request, with what it must need (a new kind does not compile until `need`
        // names it).
        let (s, log) = ("acme/1".to_string(), || LogId {
            stream: "acme/1".into(),
            writer: "w".into(),
            epoch: 1,
        });
        let read = Need::Read("acme/1");
        let cases = [
            (
                Control::Read {
                    stream: s.clone(),
                    from_time_us: 0,
                    limit: 1,
                },
                read,
            ),
            (
                Control::ReadCursor {
                    stream: s.clone(),
                    cursor: vec![],
                    max_bytes: 1,
                    times: false,
                },
                read,
            ),
            (
                Control::CursorAt {
                    stream: s.clone(),
                    time_ms: 0,
                },
                read,
            ),
            (
                Control::Commit {
                    group: "g".into(),
                    stream: s.clone(),
                    cursor: vec![],
                },
                read,
            ),
            (
                Control::Position {
                    group: "g".into(),
                    stream: s.clone(),
                },
                read,
            ),
            (Control::Latest { stream: s.clone() }, read),
            (Control::Delete { stream: s.clone() }, Need::Write("acme/1")),
            (
                Control::DeleteOwned {
                    stream: s.clone(),
                    epoch: 1,
                },
                Need::Write("acme/1"),
            ),
            (Control::Nodes { stream: s.clone() }, Need::Reach("acme/1")),
            (
                Control::Streams {
                    prefix: s.clone(),
                    after: String::new(),
                    limit: 1,
                    local: false,
                },
                // (a list: every name the prefix can give, at a boundary)
                Need::List("acme/1"),
            ),
            (
                Control::FetchLog {
                    log: log(),
                    from_seq: 0,
                    max_bytes: 1,
                    times: false,
                },
                read,
            ),
            (Control::Status, Need::All),
            (Control::Repair, Need::All),
            (Control::Scrub, Need::All),
            (Control::Tenants, Need::All),
            (Control::Scope { token: s.clone() }, Need::All),
            (
                Control::Fetch {
                    ids: vec![BatchId {
                        log: log(),
                        first_seq: 0,
                    }],
                },
                Need::All,
            ),
            (
                Control::Inventory {
                    from: 0,
                    max: 1,
                    incarnation: 0,
                    format: 0,
                    asker: 0,
                },
                Need::All,
            ),
        ];
        for (c, want) in &cases {
            assert_eq!(need(c), *want, "{c:?}");
        }
    }

    #[test]
    fn a_token_reads_and_writes_unless_its_config_says_otherwise_and_an_older_config_still_reads() {
        // Why: a config is written by hand. Leaving `read` and `write` out must not make a
        // token that can do nothing, and a node config from before tokens must still load.
        let t: TokenConfig = serde_json::from_str(r#"{"token":"t","prefixes":["a/"]}"#).unwrap();
        assert_eq!(t, token("t", &["a/"], true, true));
        let t: TokenConfig =
            serde_json::from_str(r#"{"token":"t","prefixes":["a/"],"write":false}"#).unwrap();
        assert_eq!(t, token("t", &["a/"], true, false));
        let c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
        let mut v = serde_json::to_value(&c).unwrap();
        for field in ["tokens", "peer_token"] {
            assert!(v.as_object_mut().unwrap().remove(field).is_some());
        }
        let c: NodeConfig = serde_json::from_value(v).unwrap();
        assert_eq!((c.tokens, c.peer_token), (vec![], None));
    }

    /// A label's value as a Prometheus parser reads it back, and what follows its closing quote.
    fn unescape(s: &str) -> Option<(String, &str)> {
        let (mut out, mut it) = (String::new(), s.char_indices());
        while let Some((i, c)) = it.next() {
            match c {
                '"' => return Some((out, &s[i + 1..])),
                '\\' => out.push(match it.next()?.1 {
                    'n' => '\n',
                    c @ ('\\' | '"') => c,
                    _ => return None,
                }),
                '\n' => return None,
                c => out.push(c),
            }
        }
        None
    }

    proptest! {
        /// Why: a reader group's name is a tenant's to choose, and it is a label in `/metrics`,
        /// which every tenant's operator reads. Whatever the name, the label reads back as
        /// that name and the line ends where it should: a quote or a newline in a name must
        /// not end the label and start a series of the tenant's own making.
        #[test]
        fn a_label_reads_back_as_the_name_it_was_given(name in "[a\"\\\\\n}{ =1]{0,12}") {
            let line = format!("m{{l=\"{}\"}} 1", label(&name));
            prop_assert!(!line.contains('\n'), "one line");
            let (got, rest) = unescape(line.strip_prefix("m{l=\"").unwrap()).unwrap();
            prop_assert_eq!((got.as_str(), rest), (name.as_str(), "} 1"));
        }
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_commit_leaves_no_hole_in_the_node_s_log_of_positions() {
        // Why: the node numbers its own commits. A commit refused after its number was taken
        // left a sequence nobody wrote: every live feed of that log then held each later
        // commit for ever, waiting for it, and repair fetched the log again at every pass.
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(alone(d.path())).await.unwrap();
        assert!(
            append(&node, Ident::Client, batch("acme/1", 0))
                .await
                .is_success()
        );
        let c = || cursor_of("acme/1", "w", 1, 1);
        let huge: WireCursor = (0..40_000).map(|i| ("w".repeat(250), i, 1)).collect();
        assert!(
            commit(&node, Ident::Client, "g", &"s".repeat(2_000), c())
                .await
                .is_err()
        );
        assert!(
            commit(&node, Ident::Client, "g", "acme/1", huge)
                .await
                .is_err()
        );
        commit(&node, Ident::Client, "g", "acme/1", c())
            .await
            .unwrap();
        commit(&node, Ident::Client, "h", "acme/1", c())
            .await
            .unwrap();
        let f = node.store.frontier(&node.pos_log);
        assert_eq!(
            (f.contiguous, f.high),
            (2, 2),
            "two commits, numbered 0 and 1"
        );
    }

    fn config(dir: &std::path::Path, peer_token: Option<&str>) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "admin".into());
        c.peer_token = peer_token.map(Into::into);
        c.tokens = vec![
            token("acme", &["acme/"], true, true),
            token("reader", &["acme/", "beta/"], true, false),
        ];
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: "tcp://127.0.0.1:1".parse().unwrap(),
        }];
        c.rpc_timeout_ms = 50; // nobody listens there
        c
    }

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    async fn append(node: &Arc<Node>, ident: Ident, batch: Bytes) -> Ack {
        let f = Frame::new(Kind::Append, 1, encode_append(1, &batch));
        parse_frame_ack(&node.handle(f, ident).await.unwrap()).unwrap()
    }

    async fn control(node: &Arc<Node>, ident: Ident, c: &Control) -> Result<Frame> {
        let body = Bytes::from(serde_json::to_vec(c).unwrap());
        node.handle(Frame::new(Kind::Control, 1, body), ident).await
    }

    /// The tokens' node with no peer: what it commits is acknowledged by itself.
    fn alone(dir: &std::path::Path) -> NodeConfig {
        let mut c = config(dir, Some("peers"));
        c.peers = vec![];
        c
    }

    fn cursor_of(stream: &str, writer: &str, epoch: u64, next: u64) -> WireCursor {
        let _ = stream;
        vec![(writer.into(), epoch, next)]
    }

    async fn commit(
        node: &Arc<Node>,
        ident: Ident,
        group: &str,
        stream: &str,
        c: WireCursor,
    ) -> Result<Frame> {
        let c = Control::Commit {
            group: group.into(),
            stream: stream.into(),
            cursor: c,
        };
        control(node, ident, &c).await
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_scoped_token_that_is_another_token_is_refused_at_the_open() {
        // Why: a tenant's token equal to the unscoped or the peers' token would be read as
        // that one, or the other way round: not confined, or not working.
        let d = tempfile::tempdir().unwrap();
        for (dup, why) in [
            ("admin", "twice"),
            ("peers", "twice"),
            ("acme", "twice"),
            ("", "empty"),
        ] {
            let mut c = config(d.path(), Some("peers"));
            c.tokens.push(token(dup, &["x/"], true, true));
            let e = Node::open(c).await.err().unwrap().to_string();
            assert!(e.contains(why), "{dup:?}: {e}");
        }
        Node::open(config(d.path(), Some("peers"))).await.unwrap();
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_config_that_would_not_confine_a_token_is_refused_at_the_open() {
        // Why: a config is written by hand, and its mistakes must fail closed. Each of these
        // read as a working config and gave a token, or anyone, more than was meant.
        let d = tempfile::tempdir().unwrap();
        let base = || config(d.path(), Some("peers"));
        type Change = Box<dyn Fn(&mut NodeConfig)>;
        let cases: Vec<(&str, Change)> = vec![
            (
                "an empty peers' token: anyone is a peer",
                Box::new(|c| c.peer_token = Some(String::new())),
            ),
            (
                "the peers' token is the clients': no separation",
                Box::new(|c| c.peer_token = Some(c.token.clone())),
            ),
            (
                "scoped tokens and no peers' token: the unscoped one makes a peer",
                Box::new(|c| c.peer_token = None),
            ),
            (
                "an empty unscoped token",
                Box::new(|c| c.token = String::new()),
            ),
            (
                "an empty prefix: every stream",
                Box::new(|c| c.tokens[0].prefixes = vec![String::new()]),
            ),
            (
                "a prefix that reaches the usage ledgers: every tenant's meter",
                Box::new(|c| c.tokens[0].prefixes = vec!["_".into()]),
            ),
            (
                "a prefix under the usage ledgers",
                Box::new(|c| c.tokens[0].prefixes = vec!["_usage/acme/".into()]),
            ),
        ];
        for (why, change) in cases {
            let mut c = base();
            change(&mut c);
            assert!(Node::open(c).await.is_err(), "{why}");
        }
        // a field's name mistyped: not a token that reads and writes after all
        let typo = r#"{"token":"t","prefixes":["a/"],"writes":false}"#;
        assert!(serde_json::from_str::<TokenConfig>(typo).is_err());
        // without scoped tokens the one shared token is the peers' too, as before
        let mut c = base();
        (c.tokens, c.peer_token) = (vec![], None);
        Node::open(c).await.unwrap();
    }
}

/// A node alone, with no cluster attached: what it says of itself, and how it refuses.
#[cfg(test)]
mod props_alone {
    use super::*;

    fn config(d: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(3, "z", d.into(), "tok".into());
        c.target_copies = 1;
        c
    }

    fn batch(epoch: u64, seq: u64) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    /// Why: a client asks a node which nodes hold a stream, and a gateway what a key opens. A
    /// node alone holds every stream and keeps no control plane: it names itself, and takes
    /// no key, rather than refuse either. It says its dedup window too, by which a consumer
    /// skips a later copy of an id.
    #[tokio::test]
    async fn a_node_alone_names_itself_for_every_stream_and_takes_no_key() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        (c.dedup_window_ms, c.dedup_max_entries) = (Some(60_000), 7);
        let node = Node::open(c).await.unwrap();
        let scope = Control::Scope { token: "k".into() };
        let said = node.control(scope, Ident::Client).await.unwrap();
        assert!(
            matches!(said, ControlResp::Scope { scope: None }),
            "{said:?}"
        );
        let nodes = Control::Nodes { stream: "s".into() };
        let ControlResp::Nodes { nodes, dedup } = node.control(nodes, Ident::Client).await.unwrap()
        else {
            panic!("not a list of nodes");
        };
        let me = Member {
            id: 3,
            domain: "z".into(),
            addr: String::new(),
        };
        assert_eq!((nodes, dedup), (vec![me], Some((60_000, 7))));
    }

    /// Why: a client told "rejected" gives up and one told "unknown" retries. A node alone
    /// rejects what its copy can never take (too short to carry a CRC, or of a writer's epoch
    /// it has closed), and answers "unknown" when its log failed to sync the batch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_alone_is_rejected_or_unknown_by_what_its_copy_says() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let short = node.append(1, Bytes::from_static(b"ab")).await;
        assert_eq!((short.status, short.crc), (AckStatus::Rejected, 0));
        assert!(node.append(1, batch(2, 0)).await.is_success());
        let closed = node.append(1, batch(1, 0)).await;
        assert_eq!(
            closed.status,
            AckStatus::Rejected,
            "epoch 1 of the writer is closed"
        );
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.storage_failpoints.fail_data_sync_after = Some(0);
        let node = Node::open(c).await.unwrap();
        assert_eq!(node.append(1, batch(1, 0)).await.status, AckStatus::Unknown);
    }

    /// Why: a retry that finds its batch's first write pending waits for that write (batch
    /// identity: a byte-identical retry is a duplicate). If the write fails, nothing holds the
    /// batch: the retry writes it itself, never acknowledged as a duplicate of bytes no log has
    /// (ack means durable), and on a log that can no longer sync it is refused as well.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retry_waiting_on_a_write_that_fails_is_not_a_duplicate() {
        for sync_fails in [false, true] {
            let d = tempfile::tempdir().unwrap();
            let mut c = config(d.path());
            if sync_fails {
                c.storage_failpoints.fail_data_sync_after = Some(0);
            }
            let node = Node::open(c).await.unwrap();
            let b = Batch::parse(batch(1, 0)).unwrap();
            // the first attempt's write, out
            assert!(matches!(node.store.reserve(&b), Reserve::New));
            let mut retry = Box::pin(node.store_local(&b, true));
            let waits = tokio::time::timeout(Duration::ZERO, &mut retry).await;
            assert!(waits.is_err(), "the retry waits on the pending write");
            node.store.mark_failed(&b.id);
            match retry.await {
                Ok(Local::Stored) => assert!(!sync_fails, "stored on a log that cannot sync"),
                Err(_) => assert!(sync_fails, "refused on a log that syncs"),
                Ok(_) => panic!("a duplicate or a refusal: not written by the retry"),
            }
            assert_eq!(node.store.has(&b.id, b.ident), !sync_fails);
        }
    }
}

/// The rate limit alone (`Limiter`): the cluster's tests of rates on nodes are the cluster
/// crate's `model_limiter`.
#[cfg(test)]
mod model_limiter {
    use super::*;
    use proptest::prelude::*;

    const S: u64 = 1_000_000_000;

    proptest! {
        /// Why: a rate limit that lets more through than its rate protects no neighbour, and
        /// one that delays or refuses a token within its rate breaks a tenant that did nothing
        /// wrong. For any appends at any times: those admitted, at the times they go ahead,
        /// carry no more bytes over any stretch than the rate allows for it plus one burst;
        /// none waits longer than the bound; a refusal charges nothing; and an append that
        /// finds the token's earlier bytes paid for goes ahead at once.
        #[test]
        fn admitted_appends_keep_to_the_rate_and_the_patient_are_not_held(
            rate in prop_oneof![1u64..2_000, 1_000u64..50_000_000],
            appends in prop::collection::vec((0u64..3 * S, 1u64..9_000_000), 1..60),
        ) {
            let l = Limiter::new(rate);
            let (mut now, mut went) = (0u64, Vec::<(u64, u64)>::new());
            for (gap, bytes) in appends {
                now += gap;
                let before = l.paid.lock().1;
                match l.admit(bytes, now) {
                    Some(wait) => {
                        prop_assert!(wait <= LIMIT_MAX_WAIT_NS);
                        // nothing owed: no wait
                        prop_assert!(before > now || wait == 0, "{} {} {}", before, now, wait);
                        prop_assert_eq!(wait, before.saturating_sub(now));
                        went.push((now + wait, bytes));
                    }
                    None => {
                        prop_assert!(before - now > LIMIT_MAX_WAIT_NS);
                        prop_assert_eq!(l.paid.lock().1, before, "a refusal charges nothing");
                    }
                }
            }
            // every stretch from one admitted append to a later one
            for i in 0..went.len() {
                let mut bytes = 0u128;
                for j in i + 1..went.len() {
                    bytes += went[j - 1].1 as u128;
                    let stretch = (went[j].0 - went[i].0 + LIMIT_BURST_NS) as u128;
                    // (each append's time at the rate is rounded down by under a nanosecond)
                    let allowed = rate as u128 * (stretch + (j - i) as u128);
                    prop_assert!(bytes * S as u128 <= allowed, "{} bytes in {} ns", bytes, stretch);
                }
            }
        }

        /// Why: a writer that sends at its rate, however it cuts its bytes into batches, must
        /// never wait and never be refused: the limit is for the writer over its rate.
        #[test]
        fn a_writer_at_its_rate_never_waits(rate in 1_000u64..50_000_000, sizes in prop::collection::vec(1u64..4_000_000, 1..80)) {
            let l = Limiter::new(rate);
            let mut now = 5 * S;
            for bytes in sizes {
                prop_assert_eq!(l.admit(bytes, now), Some(0));
                // the next one no sooner than this one's bytes take at the rate
                now += (bytes as u128 * S as u128).div_ceil(rate as u128) as u64;
            }
        }
    }

    /// Why: two gateways may ask with different rates (configs that differ, a class just
    /// changed), and a counter started again at each change grants a fresh burst each time,
    /// which is no rate (crates/models/src/rate.rs, `keep_on_rate`). What was counted stays
    /// counted, at the new rate from then.
    #[test]
    fn a_rate_changed_keeps_what_was_counted() {
        let l = Limiter::new(1_000);
        assert_eq!(l.admit_at(500, 0, 1_000), Some(0));
        // the 500 bytes owed, at twice the rate: a quarter second (a fresh counter would let
        // this through at once; one that kept the half second owed at the old rate would
        // hold a raised rate back as long as the old one did)
        assert_eq!(l.admit_at(1, 0, 2_000), Some(250_000_000));
        assert_eq!(l.admit(1, 0), Some(250_500_000));
        // lowered again: what is owed is twice as long at half the rate, past the bound
        assert_eq!(l.admit_at(1, 0, 1_000), None, "a refusal charges nothing");
        assert_eq!(l.admit(1, 0), None);
    }

    #[test]
    fn a_rate_changed_late_turns_what_is_owed_into_what_it_takes_at_the_new_rate() {
        const T: u64 = 10 * S;
        let l = Limiter::new(1_000);
        // a second paid for at once, then half a second more: owed, at T
        assert_eq!(l.admit_at(1_000, T, 1_000), Some(0));
        assert_eq!(l.admit_at(500, T, 1_000), Some(0));
        assert_eq!(l.admit_at(1, T, 2_000), Some(250_000_000));
        // and what was saved up (here, none owed: a quiet second) stays saved
        let q = Limiter::new(1_000);
        assert_eq!(q.admit_at(500, T, 1_000), Some(0));
        assert_eq!(q.admit_at(1, T, 2_000), Some(0));
    }

    #[test]
    fn an_append_waits_up_to_the_bound_and_is_refused_just_past_it() {
        // Why: the bound is what a client's RPC timeout is set against: an append that would
        // wait exactly that long still goes ahead, and one a millisecond later does not.
        let l = Limiter::new(1_000);
        let half = LIMIT_MAX_WAIT_NS / 1_000_000; // bytes that take the bound to pay for
        // (at time 0 a token has saved nothing up)
        assert_eq!(l.admit(half, 0), Some(0));
        assert_eq!(l.admit(1, 0), Some(LIMIT_MAX_WAIT_NS));
        assert_eq!(l.admit(1, 0), None);
    }
}

#[cfg(test)]
mod props_edition {
    use super::*;

    fn community(d: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", d.join("n"), "tok".into());
        c.target_copies = 1;
        c
    }

    #[tokio::test]
    async fn a_node_on_its_own_refuses_what_only_a_cluster_keeps() {
        // Why: a tenant's destination is icecore-cluster's (`Archive`), so a node on its own
        // (the Community binary, `LocalNode::start`) would take one and put nothing there: an
        // operator would believe the tenant's log is kept where its record says. It is refused
        // before anything is written, whatever the build's edition.
        let d = tempfile::tempdir().unwrap();
        let mut c = community(d.path());
        let o = r#"{"url":"file:///a","destinations":{"eu":{"url":"file:///b"}}}"#;
        c.object_store = Some(serde_json::from_str(o).unwrap());
        let e = LocalNode::start(c.clone()).await.err().expect("refused");
        let e = e.to_string();
        assert!(e.contains("object_store.destinations"), "{e}");
        assert!(!c.data_dir.exists());
        c.object_store = None;
        // Why: a workspace build unifies icecore-cluster's `enterprise` into this crate, and the
        // Community binary with it; a node alone must still refuse write caching on one copy
        // (an ack before fsync, lost to a power cut: lostwrites.feature), whatever the build
        c.flush_delay_ms = 5;
        let e = LocalNode::start(c.clone()).await.err().expect("refused");
        assert!(e.to_string().contains("flush_delay_ms"), "{e}");
        assert!(!c.data_dir.exists());
        c.flush_delay_ms = 0;
        assert!(LocalNode::start(c).await.is_ok());
    }

    #[tokio::test]
    async fn a_node_on_its_own_serves_as_the_community_edition_whatever_the_build() {
        // Why: the binary picks the edition, not the build's features. A workspace build
        // unifies icecore-cluster's `enterprise` into this crate, and the Community binary
        // with it; its node must still answer an Enterprise-only request by saying so.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let f = Frame::new(Kind::Replicate, 1, Bytes::new());
        let e = node.handle(f, Ident::Client).await.unwrap_err().to_string();
        assert!(e.contains("needs the Enterprise edition"), "{e}");
    }

    #[tokio::test]
    async fn a_node_keeps_an_owned_stream_s_checkpoint_through_retention() {
        // Why: a claim is handed the stream's checkpoint and reads its body (F1-4): retention
        // keeps the log from the checkpoint its owner told (model rule `keep_checkpoint`),
        // across a restart, and a takeover is handed it; a checkpoint retention took before
        // the tell came is not the node's (rule `ckpt_held`, the model's
        // `MC_owned_checkpoint_trimmed_first`), nor one past the mark (rule `ckpt_acked`).
        let d = tempfile::tempdir().unwrap();
        let ask = async |node: &Arc<LocalNode>, c: Control| match node.owned_control(c).await {
            Ok(ControlResp::Copy {
                held,
                refused: None,
                ckpt,
                ..
            }) => (held, ckpt),
            r => panic!("{r:?}"),
        };
        let owner = |s: &str| LogId {
            stream: s.into(),
            writer: OWNER.into(),
            epoch: 1,
        };
        let own = |s: &str, seq: Option<u64>, acked, ckpt| Control::Own {
            stream: s.into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: seq.map(|q| {
                let b = Batch::encode(&owner(s), q, &[(q, &b"e"[..])]).unwrap();
                b.to_vec()
            }),
            gone: 0,
            acked,
            ckpt,
        };
        let first = |node: &Arc<LocalNode>, s: &str| node.store.ids(&owner(s), 0, 1).unwrap()[0].0;
        let node = LocalNode::start(community(d.path())).await.unwrap();
        for s in ["s", "t"] {
            let promise = Control::Promise {
                stream: s.into(),
                epoch: 1,
            };
            ask(&node, promise).await;
            for q in 0..4 {
                ask(&node, own(s, Some(q), q, None)).await;
            }
        }
        // the checkpoint at 2 told with the mark, then retention: 0 and 1 go, 2 on stay
        assert_eq!(ask(&node, own("s", None, 4, Some(2))).await, (4, Some(2)));
        assert_eq!(node.store.trim_stream("s", Some(0), None, 0), 2);
        assert_eq!(first(&node, "s"), 2);
        // `t`'s retention takes all before its owner's tell names 1: not the node's; and one at
        // the mark is not taken
        assert_eq!(node.store.trim_stream("t", Some(0), None, 0), 4);
        assert_eq!(ask(&node, own("t", None, 4, Some(1))).await.1, None);
        assert_eq!(ask(&node, own("t", None, 4, Some(4))).await.1, None);
        node.shutdown().await;
        drop(node);
        // (what the trim took is written with the next checkpoint: the restart may take it
        // again, never past the checkpoint)
        let node = LocalNode::start(community(d.path())).await.unwrap();
        node.store.trim_stream("s", Some(0), None, 0);
        assert_eq!(first(&node, "s"), 2);
        let promise = Control::Promise {
            stream: "s".into(),
            epoch: 2,
        };
        assert_eq!(ask(&node, promise).await, (4, Some(2)));
    }

    #[tokio::test]
    async fn a_promise_hands_the_runs_the_node_holds_to() {
        // Why (model rule `rank_held`): a node that took owner 2's runs and holds less than
        // their inherited prefix (owner 2's catch-up lost its source) ranks by the run it
        // holds to; a promise hands the runs cut there, so that an owner of any release,
        // which ranks a copy by its last run, ranks it as `best` does, below an older copy
        // holding what this one lacks. So does the read of a copy (`Owned`: a fork's look,
        // the owner command); an owner's request (`Own`, whose catch-up goes by what it
        // holds) is answered the runs whole.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let s = || "session".to_string();
        let log1 = LogId {
            stream: s(),
            writer: OWNER.into(),
            epoch: 1,
        };
        let own = |epoch, log: Vec<(u64, u64)>, batch: Option<Bytes>| Control::Own {
            stream: s(),
            epoch,
            log,
            batch: batch.map(|b| b.to_vec()),
            acked: 0,
            gone: 0,
            ckpt: None,
        };
        let copy = async |c| match node.owned_control(c).await.unwrap() {
            ControlResp::Copy { log, held, .. } => (log, held),
            r => panic!("{r:?}"),
        };
        let promise = |epoch| Control::Promise { stream: s(), epoch };
        copy(promise(1)).await;
        let b = Batch::encode(&log1, 0, &[(1, &b"a"[..])]).unwrap();
        assert_eq!(copy(own(1, vec![(1, 0)], Some(b))).await.1, 1);
        copy(promise(2)).await;
        let runs = vec![(1, 0), (2, 2)];
        assert_eq!(copy(own(2, runs.clone(), None)).await, (runs.clone(), 1));
        assert_eq!(copy(promise(3)).await, (vec![(1, 0)], 1));
        let owned = Control::Owned { stream: s() };
        assert_eq!(copy(owned).await, (vec![(1, 0)], 1));
        assert_eq!(copy(own(2, runs.clone(), None)).await, (runs, 1));
    }

    #[tokio::test]
    async fn an_owner_s_write_holds_no_worker_while_the_disk_is_slow() {
        // Why: a copy's write ends in an fsync, and on the current-thread runtime one
        // that waits on the disk in the worker stops every request of the node. Here another
        // write holds the copies (`Copies::writes`) for half a second: a promise waits on it
        // off the runtime's one thread, which keeps ticking meanwhile.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let (owned, (tx, rx)) = (node.owned.clone(), std::sync::mpsc::channel());
        let slow = std::thread::spawn(move || {
            let _w = owned.writes.lock();
            tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(500));
        });
        rx.recv().unwrap();
        let done = std::sync::atomic::AtomicBool::new(false);
        let promise = async {
            let promise = Control::Promise {
                stream: "s".into(),
                epoch: 1,
            };
            let r = node.owned_control(promise).await;
            done.store(true, Ordering::Relaxed);
            r
        };
        let ticks = async {
            let mut n = 0;
            while !done.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(10)).await;
                n += 1;
            }
            n
        };
        let (r, n) = tokio::join!(promise, ticks);
        r.unwrap();
        slow.join().unwrap();
        assert!(n >= 10, "the worker ticked {n} times in the write's wait");
    }

    #[tokio::test]
    async fn an_owner_is_refused_a_stream_whose_class_retention_cuts_another_way() {
        // Why: a pack, extents or compacted class trims by its own path (`Packs::trim`,
        // `trim_arenas`, compaction), none of which keeps an owned stream's checkpoint or its
        // numbering (F1-2, F1-4): an owner there would be told a checkpoint retention then took.
        // Such a stream is refused an owner, saying so; a plain class's is not.
        let d = tempfile::tempdir().unwrap();
        let mut c = community(d.path());
        let class = |f: fn(&mut StreamConfig)| {
            let mut s = StreamConfig {
                retention_ms: Some(60_000),
                ..Default::default()
            };
            f(&mut s);
            s
        };
        // (extents only in a build with agents: Fiber's has none)
        #[cfg(feature = "agents")]
        c.streams
            .insert("ext/*".into(), class(|s| s.extents = true));
        c.streams.insert(
            "kv".into(),
            StreamConfig {
                compacted: true,
                ..Default::default()
            },
        );
        c.streams.insert("plain/*".into(), class(|_| {}));
        let node = LocalNode::start(c).await.unwrap();
        // (a statement, not `cfg!`: the Fiber export strips gated items, never a macro's body)
        #[allow(unused_mut)]
        let mut refused = vec!["kv"];
        #[cfg(feature = "agents")]
        refused.push("ext/s");
        for s in refused {
            let promise = Control::Promise {
                stream: s.into(),
                epoch: 1,
            };
            let e = node.owned_control(promise).await.unwrap_err().to_string();
            assert!(e.contains("forbidden") && e.contains("owned"), "{s}: {e}");
            let own = Control::Own {
                stream: s.into(),
                epoch: 1,
                log: vec![(1, 0)],
                batch: None,
                gone: 0,
                acked: 0,
                ckpt: None,
            };
            assert!(node.owned_control(own).await.is_err(), "{s}");
            assert_eq!(node.owned.get(s).unwrap(), crate::owned::Copy::default());
        }
        let promise = Control::Promise {
            stream: "plain/s".into(),
            epoch: 1,
        };
        assert!(node.owned_control(promise).await.is_ok());
    }

    #[tokio::test]
    async fn a_node_on_its_own_serves_an_owner() {
        // Why: owned streams are in both editions (the design notes, decision 4), so
        // one node is a majority of 1: it promises, takes an owner's log and its batches,
        // fences a superseded owner, keeps the fence across a restart, and takes no plain
        // append to an owner log (only `Control::Own` writes one).
        let d = tempfile::tempdir().unwrap();
        let ask = async |node: &Arc<LocalNode>, c: Control| {
            let body = Bytes::from(serde_json::to_vec(&c).unwrap());
            let f = node.handle(Frame::new(Kind::Control, 1, body), Ident::Client);
            match serde_json::from_slice(&f.await.unwrap().body).unwrap() {
                ControlResp::Copy {
                    fence,
                    log,
                    held,
                    refused,
                    ..
                } => (fence, log, held, refused),
                r => panic!("{r:?}"),
            }
        };
        let s = || "session".to_string();
        let owner = |epoch| LogId {
            stream: s(),
            writer: OWNER.into(),
            epoch,
        };
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let promise = |epoch| Control::Promise { stream: s(), epoch };
        assert_eq!(ask(&node, promise(3)).await, (3, vec![], 0, None));
        let b = Batch::encode(&owner(3), 0, &[(1, &b"a"[..]), (2, b"b")]).unwrap();
        let own = |epoch, batch: Option<&Bytes>| Control::Own {
            stream: s(),
            epoch,
            log: vec![(epoch, 0)],
            batch: batch.map(|b| b.to_vec()),
            gone: 0,
            acked: 0,
            ckpt: None,
        };
        assert_eq!(
            ask(&node, own(3, Some(&b))).await,
            (3, vec![(3, 0)], 2, None)
        );
        assert_eq!(node.append(1, b.clone()).await.status, AckStatus::Rejected);
        // the next batch of the run, past its first number (the run's end bounds it, not its
        // start: a mutant of `own_batch`'s run end the diff's mutants found missed)
        let next = Batch::encode(&owner(3), 2, &[(3, &b"c"[..])]).unwrap();
        assert_eq!(
            ask(&node, own(3, Some(&next))).await,
            (3, vec![(3, 0)], 3, None)
        );
        // what is not a batch of the log at its numbers, or other bytes where it holds one
        let other = Batch::encode(&owner(3), 0, &[(1, &b"x"[..])]).unwrap();
        let foreign = Batch::encode(&owner(2), 2, &[(1, &b"y"[..])]).unwrap();
        for bad in [Bytes::from_static(b"not a batch"), foreign, other] {
            let r = ask(&node, own(3, Some(&bad))).await;
            assert_eq!(r, (3, vec![(3, 0)], 3, Some(Refused::Malformed)));
        }
        assert!(node.owned_control(Control::Status).await.is_err());
        assert_eq!(ask(&node, promise(5)).await.3, None);
        let late = Batch::encode(&owner(3), 2, &[(3, &b"c"[..])]).unwrap();
        assert_eq!(
            ask(&node, own(3, Some(&late))).await.3,
            Some(Refused::Fenced(5))
        );
        node.shutdown().await;
        drop(node);
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let owned = Control::Owned { stream: s() };
        assert_eq!(ask(&node, owned).await, (5, vec![(3, 0)], 3, None));
        assert_eq!(ask(&node, promise(4)).await.3, Some(Refused::Fenced(5)));
        // a delete of a stream an owner took over and wrote nothing to deletes it for that
        // owner: the floor is above the epoch it promised (a node's own fence counts, as in a
        // cluster: owned::Copy, rule delete_refuses; a mutant that dropped it was missed)
        let other = || "other".to_string();
        ask(
            &node,
            Control::Promise {
                stream: other(),
                epoch: 7,
            },
        )
        .await;
        assert!(node.delete_stream(&other()).await.unwrap() > 7);
        let own7 = Control::Own {
            stream: other(),
            epoch: 7,
            log: vec![(7, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
        };
        assert!(matches!(
            ask(&node, own7).await.3,
            Some(Refused::Deleted(_))
        ));
    }

    // An owned stream's reads, as the tests below drive them.
    fn session() -> String {
        "session".into()
    }
    fn owner(epoch: u64) -> LogId {
        LogId {
            stream: session(),
            writer: OWNER.into(),
            epoch,
        }
    }
    /// A batch of one event of `size` bytes, at `seq` of owner log `epoch`.
    fn obatch(epoch: u64, seq: u64, size: usize) -> Bytes {
        Batch::encode(
            &owner(epoch),
            seq,
            &[(seq + 1, &vec![epoch as u8; size][..])],
        )
        .unwrap()
    }
    fn own(epoch: u64, log: &[(u64, u64)], b: Option<&Bytes>, acked: u64) -> Control {
        Control::Own {
            stream: session(),
            epoch,
            log: log.to_vec(),
            batch: b.map(|b| b.to_vec()),
            gone: 0,
            acked,
            ckpt: None,
        }
    }
    async fn ask_as(node: &Arc<LocalNode>, c: &Control, ident: Ident) -> Result<Frame> {
        let body = Bytes::from(serde_json::to_vec(c).unwrap());
        node.handle(Frame::new(Kind::Control, 1, body), ident).await
    }
    async fn ask(node: &Arc<LocalNode>, c: Control) -> Frame {
        ask_as(node, &c, Ident::Client).await.unwrap()
    }
    /// (epoch, seq) of each batch of a frame of batches.
    fn ids(mut b: Bytes) -> Vec<(u64, u64)> {
        let mut out = vec![];
        while !b.is_empty() {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let x = Batch::parse(b.slice(4..4 + n)).unwrap();
            out.push((x.id.log.epoch, x.id.first_seq));
            b = b.slice(4 + n..);
        }
        out
    }
    /// What one cursor read from `cursor` reads, at most about `max` bytes.
    async fn read_from(node: &Arc<LocalNode>, cursor: WireCursor, max: u32) -> Vec<(u64, u64)> {
        let c = Control::ReadCursor {
            stream: session(),
            cursor,
            max_bytes: max,
            times: false,
        };
        ids(ask(node, c).await.body)
    }
    /// A feed of the stream from `cursor` (empty: its start).
    async fn feed(node: &Arc<LocalNode>, cursor: WireCursor) -> mpsc::Receiver<Frame> {
        let (tx, mut rx) = mpsc::channel(64);
        let sub = Subscribe {
            stream: session(),
            cursor,
        };
        let f = Frame::new(
            Kind::Subscribe,
            7,
            Bytes::from(serde_json::to_vec(&sub).unwrap()),
        );
        tokio::spawn(node.clone().push_loop(f, Ident::Client, tx));
        assert!(rx.recv().await.unwrap().body.is_empty(), "the feed's start");
        rx
    }
    /// The (epoch, seq) of the next `n` batches a feed pushes, each within a few seconds.
    async fn pushed(rx: &mut mpsc::Receiver<Frame>, n: usize) -> Vec<(u64, u64)> {
        let mut out = vec![];
        for _ in 0..n {
            let f = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
            let f = f
                .unwrap_or_else(|_| panic!("pushed {out:?}, then nothing"))
                .unwrap();
            let x = Batch::parse(f.body).unwrap();
            out.push((x.id.log.epoch, x.id.first_seq));
        }
        out
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_sends_a_backlog_the_owner_says_is_acknowledged_at_once() {
        // Why: after a restart or a takeover the mark jumps, and more than one read's worth
        // becomes readable with no batch landing: a feed that read a part of it and then
        // waited for the next wake-up stalled with the rest (an earlier change's review, finding 1).
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let mut rx = feed(&node, vec![]).await;
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 1,
            },
        )
        .await;
        for seq in 0..10 {
            ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 200_000)), 0)).await;
        }
        ask(&node, own(1, &[(1, 0)], None, 10)).await;
        let want: Vec<_> = (0..10).map(|s| (1, s)).collect();
        assert_eq!(pushed(&mut rx, 10).await, want);
        // (and counted as read, as a writer's batches are, under the streams no config names:
        // `/metrics`)
        let read = node.per_stream.lock()["*"].read_bytes;
        assert!(read >= 10 * 200_000, "{read}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reader_reads_on_past_a_superseded_batch_larger_than_its_read() {
        // Why: a superseded owner's batch past its run's end is never read, so it must not
        // take a read's room: a cursor read, or a feed, whose room it filled read nothing for
        // good (an earlier change's review, finding 2).
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 1,
            },
        )
        .await;
        for seq in 0..2 {
            ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq)).await;
        }
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 2, 50_000)), 2)).await;
        let two = [(1, 0), (2, 2)];
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 2,
            },
        )
        .await;
        ask(&node, own(2, &two, Some(&obatch(2, 2, 10)), 2)).await;
        ask(&node, own(2, &two, None, 3)).await;
        let past = vec![(OWNER.to_string(), 1, 2)];
        assert_eq!(read_from(&node, past.clone(), 10_000).await, [(2, 2)]);
        assert_eq!(
            read_from(&node, vec![], 10_000).await,
            [(1, 0), (1, 1), (2, 2)]
        );
        let mut rx = feed(&node, past).await;
        assert_eq!(pushed(&mut rx, 1).await, [(2, 2)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_fenced_at_an_owner_s_epoch_deletes_nothing_once_a_newer_owner_is_promised() {
        // Why: a Durable Streams gateway deletes an expired stream as the owner it took over
        // as. Another gateway that took the stream over since, and was acknowledged a write,
        // must keep it: the delete is refused past a newer owner, and deletes nothing
        // (`Control::DeleteOwned`; the review of an earlier change).
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let promise = |epoch| Control::Promise {
            stream: session(),
            epoch,
        };
        let delete = |epoch| Control::DeleteOwned {
            stream: session(),
            epoch,
        };
        ask(&node, promise(1)).await;
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 0, 10)), 1)).await;
        ask(&node, promise(2)).await;
        ask(&node, own(2, &[(1, 0), (2, 1)], Some(&obatch(2, 1, 10)), 2)).await;
        let e = ask_as(&node, &delete(1), Ident::Client).await.unwrap_err();
        assert!(format!("{e:#}").contains("fenced"), "{e:#}");
        assert_eq!(node.store.floor(&session()), 0);
        assert_eq!(read_from(&node, vec![], 1 << 20).await, [(1, 0), (2, 1)]);
        let f = ask(&node, delete(2)).await;
        let r: ControlResp = serde_json::from_slice(&f.body).unwrap();
        assert!(r.deleted().unwrap() > 2, "{r:?}");
        assert_eq!(read_from(&node, vec![], 1 << 20).await, []);
        assert_eq!(fenced(None, &[9]).ok(), Some(()));
        assert!(fenced(Some(9), &[9, 3]).is_ok() && fenced(Some(8), &[9]).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_takeover_hides_nothing_acknowledged_and_a_restart_keeps_the_mark() {
        // Why: an owner taking over says nothing is acknowledged of its log until a majority
        // holds it, and may never get there; a node that took its log and forgot the old mark
        // hid the whole stream, for good if the takeover failed, and a restart did the same to
        // a stream whose owner had gone (an earlier change's review, finding 5). The mark carries over to a
        // log that holds what it covered (every later owner holds an acknowledged entry at its
        // number), and is on disk; it does not carry over to a new stream of the name after a
        // delete.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 1,
            },
        )
        .await;
        for seq in 0..3 {
            ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq)).await;
        }
        ask(&node, own(1, &[(1, 0)], None, 3)).await;
        let all = [(1, 0), (1, 1), (1, 2)];
        assert_eq!(read_from(&node, vec![], 1 << 20).await, all);
        // owner 2 takes over at 3, and says nothing yet
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 2,
            },
        )
        .await;
        ask(&node, own(2, &[(1, 0), (2, 3)], None, 0)).await;
        assert_eq!(read_from(&node, vec![], 1 << 20).await, all);
        node.shutdown().await;
        drop(node);
        let node = LocalNode::start(community(d.path())).await.unwrap();
        assert_eq!(
            read_from(&node, vec![], 1 << 20).await,
            all,
            "after a restart"
        );
        // a delete, and a new stream of the name: none of the old mark
        let floor = node.delete_stream(&session()).await.unwrap();
        let e = floor + 1;
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: e,
            },
        )
        .await;
        ask(&node, own(e, &[(e, 0)], Some(&obatch(e, 0, 10)), 0)).await;
        assert_eq!(read_from(&node, vec![], 1 << 20).await, []);
        ask(&node, own(e, &[(e, 0)], None, 1)).await;
        assert_eq!(read_from(&node, vec![], 1 << 20).await, [(e, 0)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_fetches_what_readers_do_not_read_yet() {
        // Why: a peer fetches a batch to yield to a majority, to restore and to scrub: what
        // readers do not read yet is no less its to copy (an earlier change's review, finding 6). Reading an
        // owner log by its sequence (`FetchLog`) is an owner's or a peer's, never a reader's
        // (finding 3).
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 1,
            },
        )
        .await;
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 0, 10)), 0)).await;
        let fetch = Control::Fetch {
            ids: vec![BatchId {
                log: owner(1),
                first_seq: 0,
            }],
        };
        assert_eq!(ids(ask(&node, fetch.clone()).await.body), []);
        let peer = ask_as(&node, &fetch, Ident::Peer(1, 0)).await.unwrap();
        assert_eq!(ids(peer.body), [(1, 0)]);
        // once the owner says it is acknowledged, a reader fetches it
        ask(&node, own(1, &[(1, 0)], None, 1)).await;
        assert_eq!(ids(ask(&node, fetch.clone()).await.body), [(1, 0)]);
        let by_seq = Control::FetchLog {
            log: owner(1),
            from_seq: 0,
            max_bytes: 1 << 20,
            times: false,
        };
        assert!(matches!(need(&by_seq), Need::Write("session")));
        let plain = Control::FetchLog {
            log: LogId {
                writer: "w".into(),
                ..owner(1)
            },
            from_seq: 0,
            max_bytes: 1 << 20,
            times: false,
        };
        assert!(matches!(need(&plain), Need::Read("session")));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_after_a_restart_sends_what_the_owner_last_told() {
        // Why: a node restarted with its owner gone has the mark on disk, and a read reads by
        // it; a feed that knew only the marks told since the start sent nothing of the stream,
        // for good (an earlier change's second review, finding 1).
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 1,
            },
        )
        .await;
        for seq in 0..3 {
            ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq)).await;
        }
        ask(&node, own(1, &[(1, 0)], None, 3)).await;
        node.shutdown().await;
        drop(node);
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let mut rx = feed(&node, vec![]).await;
        assert_eq!(pushed(&mut rx, 3).await, [(1, 0), (1, 1), (1, 2)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_live_feed_joined_past_the_mark_sends_what_the_mark_then_frees() {
        // Why: a feed joins each log where it ends now, and an owner log holds batches past its
        // mark; a feed that joined past them never sent them once the mark freed them (an earlier change's
        // second review, finding 2). It joins an owner log no further than its mark.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 1,
            },
        )
        .await;
        for seq in 0..3 {
            ask(
                &node,
                own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq.min(2)),
            )
            .await;
        }
        // (the mark at 2: batch 2 held past it; a live feed from now, `many_feed`)
        let (tx, mut rx) = mpsc::channel(64);
        let (_changes, changes_rx) = mpsc::channel(16);
        let add = SubscribeMany {
            add: vec![session()],
            remove: vec![],
        };
        let f = Frame::new(
            Kind::SubscribeMany,
            7,
            serde_json::to_vec(&add).unwrap().into(),
        );
        tokio::spawn(
            node.clone()
                .many_feed(f, Ident::Client, tx.into(), changes_rx),
        );
        assert_eq!(
            rx.recv().await.unwrap().kind,
            Kind::ControlResp,
            "the add's answer"
        );
        ask(&node, own(1, &[(1, 0)], None, 3)).await;
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 3, 10)), 3)).await;
        ask(&node, own(1, &[(1, 0)], None, 4)).await;
        assert_eq!(pushed(&mut rx, 2).await, [(1, 2), (1, 3)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_by_time_reads_on_past_a_superseded_event() {
        // Why: a read by time takes the first `limit` events; one superseded or not yet
        // acknowledged that took the room hid every event past it from every page (an earlier change's
        // second review, finding 3). What readers do not read takes no room.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 1,
            },
        )
        .await;
        for seq in 0..3 {
            ask(
                &node,
                own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), seq.min(2)),
            )
            .await;
        }
        let two = [(1, 0), (2, 2)];
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 2,
            },
        )
        .await;
        ask(&node, own(2, &two, Some(&obatch(2, 2, 10)), 2)).await;
        ask(&node, own(2, &two, None, 3)).await;
        // (owner 1's seq 2 and owner 2's are both at time 3)
        let read = Control::Read {
            stream: session(),
            from_time_us: 3,
            limit: 1,
        };
        match serde_json::from_slice(&ask(&node, read).await.body).unwrap() {
            ControlResp::Read { events, .. } => {
                let got: Vec<_> = events.iter().map(|e| (e.epoch, e.seq)).collect();
                assert_eq!(got, [(2, 2)]);
            }
            r => panic!("{r:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_by_the_log_waits_at_a_gap_in_an_owner_log() {
        // Why: a node behind holds an owner log's batch past a gap (the append that found it
        // behind sent it, `own_batch`); a feed that sent it before what lies in the gap would
        // give its reader the log out of order, or skip numbers for good. Only what retention
        // took is passed over; any other gap waits.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let mut rx = feed(&node, vec![]).await;
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 1,
            },
        )
        .await;
        for seq in [0, 2] {
            ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 10)), 0)).await;
        }
        ask(&node, own(1, &[(1, 0)], None, 3)).await;
        assert_eq!(pushed(&mut rx, 1).await, [(1, 0)]);
        let early = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await;
        assert!(early.is_err(), "seq 2 sent past the gap at 1");
        ask(&node, own(1, &[(1, 0)], Some(&obatch(1, 1, 10)), 3)).await;
        assert_eq!(pushed(&mut rx, 2).await, [(1, 1), (1, 2)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_by_the_log_reads_an_owner_log_past_what_retention_took() {
        // Why: retention takes an owned stream's oldest batches (F1-2); a feed that waited
        // for the first of them at the gap sent nothing of the log again (an earlier change's review,
        // finding 7).
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        ask(
            &node,
            Control::Promise {
                stream: session(),
                epoch: 1,
            },
        )
        .await;
        for seq in 0..4 {
            ask(&node, own(1, &[(1, 0)], Some(&obatch(1, seq, 1000)), seq)).await;
        }
        ask(&node, own(1, &[(1, 0)], None, 4)).await;
        let one = obatch(1, 0, 1000).len() as u64;
        assert_eq!(
            node.store.trim_stream(&session(), Some(2 * one), None, 0),
            2
        );
        let mut rx = feed(&node, vec![]).await;
        assert_eq!(pushed(&mut rx, 2).await, [(1, 2), (1, 3)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn readers_read_an_owned_stream_only_as_far_as_its_owner_said() {
        // Why: a reader of a node must read only what a majority holds and every later owner
        // keeps (F1-1, the model's `ReadsOnlyLog` with `reads_committed`): never a superseded
        // owner's batch past where a newer owner's run starts, nor one a majority may not hold
        // yet. Each read path (a cursor read, a feed from a cursor and one by the log, a read
        // by time, a fetch of a batch, of an event) reads an owner log only as far as its
        // owner last said was acknowledged, on its runs, and a restart keeps what it last told.
        let d = tempfile::tempdir().unwrap();
        let s = || "session".to_string();
        let owner = |epoch| LogId {
            stream: s(),
            writer: OWNER.into(),
            epoch,
        };
        let ask = async |node: &Arc<LocalNode>, c: Control| {
            let body = Bytes::from(serde_json::to_vec(&c).unwrap());
            let f = node.handle(Frame::new(Kind::Control, 1, body), Ident::Client);
            f.await.unwrap()
        };
        let own = |epoch, log: &[(u64, u64)], b: Option<&Bytes>, acked| Control::Own {
            stream: s(),
            epoch,
            log: log.to_vec(),
            batch: b.map(|b| b.to_vec()),
            gone: 0,
            acked,
            ckpt: None,
        };
        let batch = |epoch, seq| {
            Batch::encode(&owner(epoch), seq, &[(seq + 1, &[epoch as u8][..])]).unwrap()
        };
        // what a cursor read from the start reads, as (epoch, seq)
        let read = async |node: &Arc<LocalNode>| {
            let c = Control::ReadCursor {
                stream: s(),
                cursor: vec![],
                max_bytes: 1 << 20,
                times: false,
            };
            let (mut b, mut out) = (ask(node, c).await.body, vec![]);
            while !b.is_empty() {
                let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                let x = Batch::parse(b.slice(4..4 + n)).unwrap();
                out.push((x.id.log.epoch, x.id.first_seq));
                b = b.slice(4 + n..);
            }
            out
        };
        let pushed = |f: Frame| {
            let x = Batch::parse(f.body).unwrap();
            (x.id.log.epoch, x.id.first_seq)
        };
        let node = LocalNode::start(community(d.path())).await.unwrap();
        // a feed of the stream from a cursor
        let mut feeds = vec![];
        {
            let (tx, mut rx) = mpsc::channel(16);
            let sub = Subscribe {
                stream: s(),
                cursor: vec![],
            };
            let body = Bytes::from(serde_json::to_vec(&sub).unwrap());
            let f = Frame::new(Kind::Subscribe, 7, body);
            tokio::spawn(node.clone().push_loop(f, Ident::Client, tx));
            assert!(rx.recv().await.unwrap().body.is_empty(), "the feed's start");
            feeds.push(rx);
        }
        let one = [(1, 0)];
        ask(
            &node,
            Control::Promise {
                stream: s(),
                epoch: 1,
            },
        )
        .await;
        ask(&node, own(1, &one, Some(&batch(1, 0)), 0)).await;
        assert_eq!(read(&node).await, []);
        ask(&node, own(1, &one, Some(&batch(1, 1)), 1)).await;
        assert_eq!(read(&node).await, [(1, 0)]);
        // (a request with no batch tells it too)
        ask(&node, own(1, &one, None, 2)).await;
        assert_eq!(read(&node).await, [(1, 0), (1, 1)]);
        for rx in &mut feeds {
            assert_eq!(pushed(rx.recv().await.unwrap()), (1, 0));
            assert_eq!(pushed(rx.recv().await.unwrap()), (1, 1));
        }
        // owner 1 writes seq 2, which a majority never takes: owner 2 takes over at 2
        ask(&node, own(1, &one, Some(&batch(1, 2)), 2)).await;
        let two = [(1, 0), (2, 2)];
        ask(
            &node,
            Control::Promise {
                stream: s(),
                epoch: 2,
            },
        )
        .await;
        ask(&node, own(2, &two, Some(&batch(2, 2)), 2)).await;
        assert_eq!(read(&node).await, [(1, 0), (1, 1)]);
        ask(&node, own(2, &two, None, 3)).await;
        assert_eq!(read(&node).await, [(1, 0), (1, 1), (2, 2)]);
        for rx in &mut feeds {
            assert_eq!(
                pushed(rx.recv().await.unwrap()),
                (2, 2),
                "owner 2's, not owner 1's"
            );
        }
        let by_time = Control::Read {
            stream: s(),
            from_time_us: 0,
            limit: 10,
        };
        let events = match serde_json::from_slice(&ask(&node, by_time.clone()).await.body).unwrap()
        {
            ControlResp::Read { events, coverage } => {
                let c: Vec<_> = coverage.iter().map(|f| (f.log.epoch, f.high)).collect();
                assert!(c.iter().all(|&(e, h)| h <= 2 || e == 2), "{c:?}");
                events.iter().map(|e| (e.epoch, e.seq)).collect::<Vec<_>>()
            }
            r => panic!("{r:?}"),
        };
        assert_eq!(events, [(1, 0), (1, 1), (2, 2)]);
        let loser = BatchId {
            log: owner(1),
            first_seq: 2,
        };
        let fetch = Control::Fetch {
            ids: vec![loser.clone()],
        };
        assert!(ask(&node, fetch).await.body.is_empty(), "owner 1's seq 2");
        #[cfg(feature = "agents")]
        {
            let event = Control::ReadEvent {
                log: owner(1),
                seq: 2,
            };
            let body = Bytes::from(serde_json::to_vec(&event).unwrap());
            let f = node
                .handle(Frame::new(Kind::Control, 1, body), Ident::Client)
                .await;
            assert!(f.is_err(), "owner 1's seq 2");
        }
        // a restart keeps what the owner last told (a tell's mark is on disk)
        drop(feeds);
        node.shutdown().await;
        drop(node);
        let node = LocalNode::start(community(d.path())).await.unwrap();
        assert_eq!(read(&node).await, [(1, 0), (1, 1), (2, 2)]);
    }

    #[tokio::test]
    async fn an_owned_stream_numbers_on_past_what_retention_took() {
        // Why: retention takes an owned stream's oldest batches like any stream's (F1-2), but
        // a node that then counted its log held from 0 would hand a takeover a copy of length
        // 0, and the next owner would number from 0 again: every acknowledged number reused.
        // What retention took is held, as far as it took each run's log.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let ask = async |c: Control| {
            let body = Bytes::from(serde_json::to_vec(&c).unwrap());
            let f = node.handle(Frame::new(Kind::Control, 1, body), Ident::Client);
            match serde_json::from_slice(&f.await.unwrap().body).unwrap() {
                ControlResp::Copy { held, refused, .. } => (held, refused),
                r => panic!("{r:?}"),
            }
        };
        let s = || "session".to_string();
        let owner = |epoch| LogId {
            stream: s(),
            writer: OWNER.into(),
            epoch,
        };
        let own = |epoch, log: Vec<(u64, u64)>, b: &Bytes| Control::Own {
            stream: s(),
            epoch,
            log,
            batch: Some(b.to_vec()),
            acked: 0,
            gone: 0,
            ckpt: None,
        };
        ask(Control::Promise {
            stream: s(),
            epoch: 1,
        })
        .await;
        for seq in 0..3 {
            let b = Batch::encode(&owner(1), seq, &[(seq + 1, &b"a"[..])]).unwrap();
            assert_eq!(ask(own(1, vec![(1, 0)], &b)).await, (seq + 1, None));
        }
        // owner 2 takes over at 3 and writes 3 and 4
        ask(Control::Promise {
            stream: s(),
            epoch: 2,
        })
        .await;
        for seq in 3..5 {
            let b = Batch::encode(&owner(2), seq, &[(seq + 1, &b"b"[..])]).unwrap();
            assert_eq!(ask(own(2, vec![(1, 0), (2, 3)], &b)).await, (seq + 1, None));
        }
        let gone = node.store.trim_stream(&s(), None, Some(0), u64::MAX / 2);
        assert_eq!(gone, 5);
        node.held.lock().clear();
        assert_eq!(ask(Control::Owned { stream: s() }).await, (5, None));
        // and numbers on from there
        let b = Batch::encode(&owner(2), 5, &[(6, &b"c"[..])]).unwrap();
        assert_eq!(ask(own(2, vec![(1, 0), (2, 3)], &b)).await, (6, None));
    }

    #[tokio::test]
    async fn a_node_counts_a_new_log_held_afresh_not_from_where_it_held_the_last() {
        // Why: a node remembers how far it held its log to count on from there (`held_copy`),
        // and a new owner's log cuts the old run short of that; counted on from the old place,
        // the node said it held batches the new log does not (a loser's), and an owner would
        // take its numbers as acknowledged (a mutant of the diff that only the cluster's tests
        // caught).
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let s = || "session".to_string();
        let ask = async |c: Control| {
            let body = Bytes::from(serde_json::to_vec(&c).unwrap());
            let f = node.handle(Frame::new(Kind::Control, 1, body), Ident::Client);
            match serde_json::from_slice(&f.await.unwrap().body).unwrap() {
                ControlResp::Copy { held, refused, .. } => (held, refused),
                r => panic!("{r:?}"),
            }
        };
        let owner = LogId {
            stream: s(),
            writer: OWNER.into(),
            epoch: 1,
        };
        let own = |epoch, log: Vec<(u64, u64)>, batch: Option<Vec<u8>>| Control::Own {
            stream: s(),
            epoch,
            log,
            batch,
            acked: 0,
            gone: 0,
            ckpt: None,
        };
        ask(Control::Promise {
            stream: s(),
            epoch: 1,
        })
        .await;
        for seq in 0..3 {
            let b = Batch::encode(&owner, seq, &[(seq + 1, &b"a"[..])]).unwrap();
            assert_eq!(
                ask(own(1, vec![(1, 0)], Some(b.to_vec()))).await,
                (seq + 1, None)
            );
        }
        // owner 2 took over from a copy that held seq 0 alone: owner 1's 1 and 2 are losers
        ask(Control::Promise {
            stream: s(),
            epoch: 2,
        })
        .await;
        assert_eq!(ask(own(2, vec![(1, 0), (2, 1)], None)).await, (1, None));
    }

    /// The node, an `ask` of a control that answers a copy, and owner 1's batch at `seq`.
    async fn owned_node(
        d: &std::path::Path,
    ) -> (
        Arc<LocalNode>,
        impl Fn(u64) -> Bytes,
        impl Fn(Option<&Bytes>, u64) -> Control,
    ) {
        let node = LocalNode::start(community(d)).await.unwrap();
        let owner = LogId {
            stream: "session".into(),
            writer: OWNER.into(),
            epoch: 1,
        };
        let batch = move |seq| Batch::encode(&owner, seq, &[(seq + 1, &b"a"[..])]).unwrap();
        let own = |b: Option<&Bytes>, gone| Control::Own {
            stream: "session".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: b.map(|b| b.to_vec()),
            // (an owner says gone only what it knows acknowledged, or inherited)
            acked: gone,
            gone,
            ckpt: None,
        };
        (node, batch, own)
    }

    async fn ask_copy(node: &Arc<LocalNode>, c: Control) -> (u64, Option<Refused>) {
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        let f = node.handle(Frame::new(Kind::Control, 1, body), Ident::Client);
        match serde_json::from_slice(&f.await.unwrap().body).unwrap() {
            ControlResp::Copy { held, refused, .. } => (held, refused),
            r => panic!("{r:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_a_node_answers_it_holds_survives_a_crash_during_a_catch_up() {
        // Why: a takeover's promise answered while a catch-up's gap was seen and not yet on disk
        // counted the gap as held; a crash then forgot it, and the next takeover ranked this
        // copy of the newest owner's log, holding less, above older ones (the review of an earlier change,
        // the model's `MC_owned_retention_gone_unpersisted`). Whatever the node answered it
        // holds, it still holds after a crash, here one while its checkpoints are held up.
        let d = tempfile::tempdir().unwrap();
        let hold = Arc::new(std::sync::Mutex::new(()));
        let mut c = community(d.path());
        c.storage_failpoints.hold_checkpoint = Some(hold.clone());
        let node = LocalNode::start(c).await.unwrap();
        let owner = LogId {
            stream: "session".into(),
            writer: OWNER.into(),
            epoch: 1,
        };
        let batch = |seq| Batch::encode(&owner, seq, &[(seq + 1, &b"a"[..])]).unwrap();
        let own = |b: Option<&Bytes>, gone| Control::Own {
            stream: "session".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: b.map(|b| b.to_vec()),
            acked: gone,
            gone,
            ckpt: None,
        };
        let owned = || Control::Owned {
            stream: "session".into(),
        };
        let promise = Control::Promise {
            stream: "session".into(),
            epoch: 1,
        };
        ask_copy(&node, promise).await;
        ask_copy(&node, own(Some(&batch(0)), 0)).await;
        ask_copy(&node, own(Some(&batch(3)), 0)).await;
        // (held on a thread of its own until the end: the node's checkpoints wait for it)
        let (locked, release) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        std::thread::spawn(move || {
            let _held = hold.lock().unwrap();
            locked.0.send(()).unwrap();
            let _ = release.1.recv();
        });
        locked.1.recv().unwrap();
        let catch_up = {
            let (node, c) = (node.clone(), own(None, 3));
            tokio::spawn(async move { ask_copy(&node, c).await })
        };
        // (until the node answers it holds the gap: the catch-up's copy is written and synced
        // on a blocking thread first, which a loaded disk took past the 300 ms this waited, and
        // the node rightly answered 1, CI on an earlier change)
        let until = crate::clock::now() + Duration::from_secs(60);
        let mut seen = ask_copy(&node, owned()).await.0;
        while seen < 4 && crate::clock::now() < until {
            tokio::time::sleep(Duration::from_millis(10)).await;
            seen = ask_copy(&node, owned()).await.0;
        }
        // the crash: the node dropped, its checkpoints still held up
        catch_up.abort();
        drop(node);
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let after = ask_copy(&node, owned()).await.0;
        release.0.send(()).unwrap();
        assert!(
            after >= seen,
            "answered {seen} held, {after} after the crash"
        );
        assert_eq!(seen, 4, "the catch-up's gap, and the batch past it");
    }

    #[tokio::test]
    async fn a_node_behind_holds_what_the_source_s_retention_took_as_gone() {
        // Why: a node down while the others' retention took what it lacks can be brought up
        // from no node (the model's `CatchUp`), and a takeover that needs it never finishes.
        // The owner says where retention left the log at its source (`gone`): what the node
        // lacks below is gone here too, held as retention's, and it takes the next batch.
        let d = tempfile::tempdir().unwrap();
        let (node, batch, own) = owned_node(d.path()).await;
        let promise = Control::Promise {
            stream: "session".into(),
            epoch: 1,
        };
        ask_copy(&node, promise).await;
        assert_eq!(ask_copy(&node, own(Some(&batch(0)), 0)).await, (1, None));
        // 1 and 2 went at the source; the node holds 3, which an append sent it past its gap
        assert_eq!(ask_copy(&node, own(Some(&batch(3)), 0)).await, (1, None));
        assert_eq!(ask_copy(&node, own(None, 3)).await, (4, None));
        assert_eq!(ask_copy(&node, own(Some(&batch(4)), 0)).await, (5, None));
        // and counted so again from the store, not from what the node remembered
        node.held.lock().clear();
        assert_eq!(
            ask_copy(
                &node,
                Control::Owned {
                    stream: "session".into()
                }
            )
            .await,
            (5, None)
        );
        // and a reader of the node reads past the gap (the store holds it as retention's)
        let read = |node: &Arc<LocalNode>| {
            let (bs, _) = (node.store)
                .read_cursor("session", &Cursor::new(), 1 << 20)
                .unwrap();
            (bs.into_iter())
                .map(|b| Batch::parse(b).unwrap().id.first_seq)
                .collect::<Vec<_>>()
        };
        assert_eq!(read(&node), [0, 3, 4]);
        // what the node then took as gone is on disk before it answered, and read again after
        // a restart with no checkpoint of its own since (CI's case of `model_owner`, the model's
        // `MC_owned_retention_gone_forgotten`: forgotten, the node's copy of the newest owner's
        // log held less than the older ones, and a takeover that ranked it first numbered below
        // what was acknowledged): a crash, the node dropped with no shutdown and no checkpoint
        // (`MC_owned_retention_gone_unpersisted`: nothing it answered with is lost to one)
        drop(node);
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let owned = Control::Owned {
            stream: "session".into(),
        };
        assert_eq!(ask_copy(&node, owned).await, (5, None));
        // and after it, from the copy's record
        assert_eq!(read(&node), [0, 3, 4]);
    }

    #[tokio::test]
    async fn a_gone_past_what_the_owner_inherited_or_knows_acknowledged_is_refused() {
        // Why (review of F1-2): a node takes what it lacks below `gone` as gone on the owner's
        // word, and an owner may say gone only what it inherited at its takeover (below its
        // own run) or knows acknowledged. Past that, a buggy or dishonest owner's `gone` (up
        // to u64::MAX) made the node say it held numbers no node had, refuse every later
        // batch below it, and hand the next takeover that length for good; or skip committed
        // batches it lacked, which repair then never fetched.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(community(d.path())).await.unwrap();
        let s = || "session".to_string();
        let own = |log: Vec<(u64, u64)>, acked, gone| Control::Own {
            stream: s(),
            epoch: 2,
            log,
            batch: None,
            acked,
            gone,
            ckpt: None,
        };
        let promise = Control::Promise {
            stream: s(),
            epoch: 2,
        };
        ask_copy(&node, promise).await;
        let log = vec![(1, 0), (2, 3)];
        let malformed = Some(Refused::Malformed);
        assert_eq!(
            ask_copy(&node, own(log.clone(), 0, u64::MAX)).await,
            (0, malformed)
        );
        assert_eq!(
            ask_copy(&node, own(log.clone(), 4, 5)).await,
            (0, malformed)
        );
        // and a refused one changes nothing: not even the log the request named is taken
        // (`Copy::go` refuses in the update that would have stored it)
        let promised = crate::owned::Copy {
            fence: 2,
            ..Default::default()
        };
        assert_eq!(node.owned.get(&s()).unwrap(), promised);
        // what the owner inherited (below its run at 3), or knows acknowledged
        assert_eq!(ask_copy(&node, own(log.clone(), 0, 3)).await, (3, None));
        assert_eq!(ask_copy(&node, own(log, 5, 5)).await, (5, None));
    }

    #[tokio::test]
    async fn a_batch_a_node_never_held_below_what_retention_took_is_not_held() {
        // Why (review of F1-2): retention takes batches oldest by when the node took them,
        // not by number, so a node that took 2 past its gap before 0 can lose 2 and keep 0:
        // its log's trim is then 3 with 1 never held. Counted held from the trim, the node
        // said it held 1, and an owner would take it as acknowledged there.
        let d = tempfile::tempdir().unwrap();
        let (node, batch, own) = owned_node(d.path()).await;
        let promise = Control::Promise {
            stream: "session".into(),
            epoch: 1,
        };
        ask_copy(&node, promise).await;
        assert_eq!(ask_copy(&node, own(Some(&batch(2)), 0)).await, (0, None));
        assert_eq!(ask_copy(&node, own(Some(&batch(0)), 0)).await, (1, None));
        let one = batch(0).len() as u64;
        assert_eq!(node.store.trim_stream("session", Some(one), None, 0), 1);
        node.held.lock().clear();
        assert_eq!(
            ask_copy(
                &node,
                Control::Owned {
                    stream: "session".into()
                }
            )
            .await,
            (1, None)
        );
    }

    proptest::proptest! {
        /// Why: a config that does not say how many copies takes its binary's edition's
        /// default (three for Enterprise, one for Community), whatever the build's features:
        /// a Community binary of a workspace build took three and refused to start. One that
        /// says takes what it says, and the rest of the file reads as it would.
        #[test]
        fn a_config_without_copies_takes_its_binary_s_default(
            enterprise: bool,
            copies in proptest::option::of(1u8..=5),
        ) {
            let mut v = serde_json::json!({"id": 0, "domain": "a", "data_dir": "/x",
                "token": "t", "listen_tcp": null, "peers": [], "segment_size": 4096});
            if let Some(n) = copies {
                v["target_copies"] = n.into();
            }
            let c = NodeConfig::parse(&serde_json::to_vec(&v).unwrap(), enterprise).unwrap();
            let want = copies.unwrap_or(if enterprise { 3 } else { 1 });
            proptest::prop_assert_eq!((c.target_copies, c.segment_size), (want, 4096));
            let damaged = NodeConfig::parse(b"{not json", enterprise);
            proptest::prop_assert!(damaged.is_err());
        }
    }

    #[test]
    fn a_community_command_line_refuses_more_nodes_and_a_tenant_s_restore() {
        // Why: `init --nodes 3` would write configs a Community node then refuses to serve, and
        // `restore --tenant` gives back one tenant's streams, a tenants' feature (step G).
        for enterprise in [false, true] {
            assert!(edition_command(1, false, enterprise).is_ok());
            let more = edition_command(3, false, enterprise);
            let tenant = edition_command(1, true, enterprise);
            assert_eq!(more.is_ok(), enterprise);
            assert_eq!(tenant.is_ok(), enterprise);
            if !enterprise {
                let said = format!("{:#} {:#}", more.unwrap_err(), tenant.unwrap_err());
                assert!(
                    said.contains("--nodes 3 needs the Enterprise edition"),
                    "{said}"
                );
                assert!(
                    said.contains("--tenant needs the Enterprise edition"),
                    "{said}"
                );
            }
        }
    }

    #[test]
    fn a_community_build_refuses_each_enterprise_setting_by_name() {
        // Why: Community is one node, one copy and no control plane (the design notes,
        // step G). A config that asks for more would otherwise run without it, and write caching
        // with one copy loses acknowledged batches to a power cut (lostwrites.feature).
        let d = tempfile::tempdir().unwrap();
        let base = community(d.path());
        assert!(edition(&base, false).is_ok());
        // a stream that asks for one copy is the Community's own
        let mut one = community(d.path());
        let s = StreamConfig {
            copies: Some(1),
            ..Default::default()
        };
        one.streams.insert("s".into(), s);
        assert!(edition(&one, false).is_ok());
        let store = |o: &str| Some(serde_json::from_str(o).unwrap());
        type Change = Box<dyn Fn(&mut NodeConfig)>;
        let cases: Vec<(&str, Change)> = vec![
            (
                "peers",
                Box::new(|c| {
                    c.peers.push(PeerConfig {
                        id: 1,
                        domain: "b".into(),
                        addr: "tcp://127.0.0.1:1".into(),
                    })
                }),
            ),
            ("target_copies", Box::new(|c| c.target_copies = 2)),
            (
                "copies",
                Box::new(|c| {
                    let s = StreamConfig {
                        copies: Some(2),
                        ..Default::default()
                    };
                    c.streams.insert("s".into(), s);
                }),
            ),
            ("control", Box::new(|c| c.control = true)),
            (
                "tokens",
                Box::new(|c| {
                    c.tokens.push(TokenConfig {
                        token: "t".into(),
                        prefixes: vec!["p/".into()],
                        read: true,
                        write: true,
                        append_bytes_per_s: None,
                    })
                }),
            ),
            (
                "object_store.destinations",
                Box::new(move |c| {
                    c.object_store =
                        store(r#"{"url":"file:///a","destinations":{"t":{"url":"file:///b"}}}"#)
                }),
            ),
            (
                "object_store.takeover_ms",
                Box::new(move |c| {
                    c.object_store = store(r#"{"url":"file:///a","takeover_ms":9000}"#)
                }),
            ),
            ("flush_delay_ms", Box::new(|c| c.flush_delay_ms = 5)),
        ];
        for (name, set) in cases {
            let mut c = base.clone();
            set(&mut c);
            let e = edition(&c, false).expect_err(name).to_string();
            assert!(
                e.contains(name) && e.contains("needs the Enterprise edition"),
                "{e}"
            );
            assert!(edition(&c, true).is_ok(), "{name}: Enterprise takes it");
        }
    }

    #[test]
    fn a_community_build_refuses_a_directory_with_enterprise_state() {
        // Why: a multi-node or multi-tenant directory is never opened in place as a standalone
        // node (the design notes): its Raft state and placement would be ignored.
        for f in ["control", "placement.json"] {
            let d = tempfile::tempdir().unwrap();
            let c = community(d.path());
            std::fs::create_dir_all(c.data_dir.join(f)).unwrap();
            let e = edition(&c, false).unwrap_err().to_string();
            assert!(
                e.contains(f) && e.contains("needs the Enterprise edition"),
                "{e}"
            );
            assert!(edition(&c, true).is_ok());
        }
    }

    #[test]
    fn a_community_node_answers_a_request_that_needs_the_enterprise_edition_by_saying_so() {
        // Why: a Community node has no peers, no control plane and no tenants. A request for
        // them (an operator's tenant command, a peer's replicate, repair, placement) is told
        // why it is refused, not "no control plane" or a hang (the design notes, step G).
        let log = r#"{"stream":"s","writer":"w","epoch":0}"#;
        let control = |j: String| serde_json::from_str::<Control>(&j).unwrap();
        let refused = [
            r#"{"op":"tenant","command":{"op":"create_tenant","id":"acme"}}"#.to_string(),
            r#"{"op":"tenants"}"#.into(),
            r#"{"op":"repair"}"#.into(),
            r#"{"op":"placement"}"#.into(),
            r#"{"op":"place","version":1,"nodes":[],"scheme":1,"target_copies":1}"#.into(),
            format!(r#"{{"op":"lacks","log":{log},"batches":[]}}"#),
            r#"{"op":"inventory","from":0,"max":1,"incarnation":0}"#.into(),
        ];
        let served = [
            r#"{"op":"status"}"#.to_string(),
            r#"{"op":"scope","token":"k"}"#.into(),
            r#"{"op":"nodes","stream":"s"}"#.into(),
            r#"{"op":"ends","stream":"s"}"#.into(),
            r#"{"op":"fetch","ids":[]}"#.into(),
            format!(r#"{{"op":"fetch_log","log":{log},"from_seq":0,"max_bytes":1}}"#),
        ];
        for c in refused.map(control) {
            let e = edition_serves(Kind::Control, Some(&c), false).unwrap_err();
            assert!(
                e.to_string().contains("needs the Enterprise edition"),
                "{c:?}: {e}"
            );
            assert!(edition_serves(Kind::Control, Some(&c), true).is_ok());
        }
        for c in served.map(control) {
            assert!(
                edition_serves(Kind::Control, Some(&c), false).is_ok(),
                "{c:?}"
            );
        }
        for k in [
            Kind::Replicate,
            Kind::ReplicateMany,
            Kind::ReplicateTimed,
            Kind::Raft,
        ] {
            let e = edition_serves(k, None, false).unwrap_err();
            assert!(
                e.to_string().contains("needs the Enterprise edition"),
                "{k:?}: {e}"
            );
            assert!(edition_serves(k, None, true).is_ok());
        }
        assert!(edition_serves(Kind::Append, None, false).is_ok());
    }

    #[test]
    fn the_default_copies_are_the_editions() {
        // Why: a Community node has no peers, so a default of three copies could never be met.
        let want = if cfg!(feature = "enterprise") { 3 } else { 1 };
        let d = tempfile::tempdir().unwrap();
        assert_eq!(
            NodeConfig::single(0, "a", d.path().into(), "t".into()).target_copies,
            want
        );
        let json =
            r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#;
        assert_eq!(
            serde_json::from_str::<NodeConfig>(json)
                .unwrap()
                .target_copies,
            want
        );
    }

    #[cfg(not(feature = "enterprise"))]
    #[tokio::test]
    async fn a_community_node_refuses_before_it_writes_anything() {
        // Why: a refused start leaves the directory as it found it, so an Enterprise build can
        // still open it, and a mistyped config creates nothing.
        let d = tempfile::tempdir().unwrap();
        let mut c = community(d.path());
        c.target_copies = 3;
        let e = Node::open(c.clone()).await.err().unwrap().to_string();
        assert!(e.contains("needs the Enterprise edition"), "{e}");
        assert!(!c.data_dir.exists());
        std::fs::create_dir_all(c.data_dir.join("control")).unwrap();
        c.target_copies = 1;
        assert!(Node::open(c.clone()).await.is_err());
        let left: Vec<_> = std::fs::read_dir(&c.data_dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name())
            .collect();
        assert_eq!(left, ["control"]);
        std::fs::remove_dir(c.data_dir.join("control")).unwrap();
        Node::open(c).await.unwrap();
    }

    #[test]
    fn every_control_command_and_frame_kind_names_the_edition_it_needs() {
        // Why: a command added without its edition would be served by a Community node that
        // cannot answer it. The descriptor names each, and this table is today's behaviour.
        use Edition::*;
        let log = r#"{"stream":"s","writer":"w","epoch":0}"#;
        let (tenants, repair, placement) = (
            Enterprise("the tenants' control plane"),
            Enterprise("repair between nodes"),
            Enterprise("the cluster's placement"),
        );
        let table = [
            (r#"{"op":"status"}"#.to_string(), Community),
            (
                r#"{"op":"read","stream":"s","from_time_us":0,"limit":1}"#.into(),
                Community,
            ),
            (
                format!(r#"{{"op":"fetch_log","log":{log},"from_seq":0,"max_bytes":1}}"#),
                Community,
            ),
            (r#"{"op":"fetch","ids":[]}"#.into(), Community),
            (r#"{"op":"repair"}"#.into(), repair),
            (r#"{"op":"scrub"}"#.into(), Community),
            (
                r#"{"op":"read_cursor","stream":"s","cursor":[],"max_bytes":1}"#.into(),
                Community,
            ),
            (r#"{"op":"ends","stream":"s"}"#.into(), Community),
            (
                r#"{"op":"cursor_at","stream":"s","time_ms":0}"#.into(),
                Community,
            ),
            (
                r#"{"op":"commit","group":"g","stream":"s","cursor":[]}"#.into(),
                Community,
            ),
            (
                r#"{"op":"position","group":"g","stream":"s"}"#.into(),
                Community,
            ),
            (r#"{"op":"latest","stream":"s"}"#.into(), Community),
            (
                format!(r#"{{"op":"read_event","log":{log},"seq":0}}"#),
                Community,
            ),
            (r#"{"op":"delete","stream":"s"}"#.into(), Community),
            (
                r#"{"op":"streams","prefix":"","limit":1}"#.into(),
                Community,
            ),
            (r#"{"op":"stored","prefix":""}"#.into(), Community),
            (
                r#"{"op":"tenant","command":{"op":"create_tenant","id":"a"}}"#.into(),
                tenants,
            ),
            (r#"{"op":"tenants"}"#.into(), tenants),
            (r#"{"op":"scope","token":"k"}"#.into(), Community),
            (r#"{"op":"nodes","stream":"s"}"#.into(), Community),
            (r#"{"op":"placement"}"#.into(), placement),
            (
                r#"{"op":"place","version":1,"nodes":[],"scheme":1,"target_copies":1}"#.into(),
                placement,
            ),
            (
                format!(r#"{{"op":"lacks","log":{log},"batches":[]}}"#),
                repair,
            ),
            (
                r#"{"op":"inventory","from":0,"max":1,"incarnation":0}"#.into(),
                repair,
            ),
            (
                r#"{"op":"admit","key":"k","rate":1,"bytes":1}"#.into(),
                Enterprise("a tenant's rate across the cluster"),
            ),
        ];
        for (j, want) in table {
            let Ok(c) = serde_json::from_str::<Control>(&j) else {
                // (without `agents` such a request is an unknown one)
                #[cfg(not(feature = "agents"))]
                if j.contains("read_event") {
                    continue;
                }
                panic!("{j}");
            };
            assert_eq!(control_edition(&c), want, "{c:?}");
            let served = edition_serves(Kind::Control, Some(&c), false);
            match want {
                Community => assert!(served.is_ok(), "{c:?}"),
                Enterprise(what) => assert_eq!(
                    served.unwrap_err().to_string(),
                    format!(
                        "{what} needs the Enterprise edition: a Community node runs alone with \
                         one copy"
                    )
                ),
            }
        }
        let kinds = [
            (Kind::Hello, Community),
            (Kind::Append, Community),
            (Kind::Replicate, Enterprise("a peer's replicate")),
            (Kind::Ack, Community),
            (Kind::Control, Community),
            (Kind::ControlResp, Community),
            (Kind::Error, Community),
            (Kind::Batches, Community),
            (Kind::Subscribe, Community),
            (Kind::Push, Community),
            (Kind::Raft, Enterprise("a message of the control plane")),
            (Kind::SubscribeMany, Community),
            (Kind::ReplicateMany, Enterprise("a peer's replicate")),
            (Kind::ReplicateTimed, Enterprise("a peer's replicate")),
            (Kind::TimedBatches, Community),
        ];
        for (k, want) in kinds {
            assert_eq!(kind_edition(k), want, "{k:?}");
        }
        // a refused kind is said before a refused command it carries
        let t = serde_json::from_str::<Control>(r#"{"op":"tenants"}"#).unwrap();
        let said = edition_serves(Kind::Replicate, Some(&t), false).unwrap_err();
        assert!(said.to_string().starts_with("a peer's replicate"), "{said}");
    }
}

#[cfg(test)]
mod props {
    use super::*;

    proptest::proptest! {
        /// Why: a token's prefix is its tenant's boundary (P1: `acme` reached `acme-corp/...`).
        /// A prefix reaches a stream as a reference spells it: the name starts with it, and
        /// the prefix ends in `/` or `.`, or the name ends there or goes on with one. A list
        /// a prefix reaches names only streams it reaches, whatever follows (a list of `acme`
        /// would name `acme-corp`). And a token and a key of the same prefix agree.
        #[test]
        fn a_prefix_reaches_a_stream_only_at_a_boundary(
            prefix in "[a/.-]{0,4}",
            stream in "[a/.-]{0,6}",
            more in "[a/.-]{0,3}",
            read in proptest::bool::ANY,
        ) {
            let sep = |c: Option<char>| matches!(c, Some('/' | '.'));
            let want = stream.starts_with(&prefix)
                && (prefix.is_empty()
                    || sep(prefix.chars().last())
                    || stream.len() == prefix.len()
                    || sep(stream[prefix.len()..].chars().next()));
            proptest::prop_assert_eq!(reaches(&prefix, &stream, false), want);
            if reaches(&prefix, &stream, true) {
                let longer = stream.clone() + &more;
                proptest::prop_assert!(reaches(&prefix, &longer, false), "{}", longer);
            }
            let t = TokenConfig {
                token: "t".into(),
                prefixes: vec![prefix.clone()],
                read,
                write: true,
                append_bytes_per_s: None,
            };
            let key = Scope { prefix: prefix.clone(), read, write: true, class: Default::default() };
            for need in [Need::Read(&stream), Need::Write(&stream), Need::Reach(&stream), Need::List(&stream)] {
                proptest::prop_assert_eq!(t.allows(need), key_allows(&key, need));
            }
            let own = stream.starts_with("__") || stream.starts_with(crate::keys::LEDGER);
            proptest::prop_assert_eq!(t.reads(&stream), read && want && !own);
        }
    }

    /// Why: a prefix that ends in neither `/` nor `.` reached past its name (`acme` reached
    /// `acme-corp/...`) and now stops at a boundary (P1): a config that has one is warned of
    /// at the start, as what it reaches changed; one that ends in either, or reaches
    /// everything (empty), is not.
    #[test]
    fn a_prefix_that_reaches_past_its_name_is_warned_of() {
        let t = |p: &str| TokenConfig {
            token: "t".into(),
            prefixes: vec![p.into()],
            read: true,
            write: true,
            append_bytes_per_s: None,
        };
        for p in ["acme", "acme/team", "a-"] {
            assert!(open_prefix(p), "{p}");
            let (mine, other) = (format!("{p}/s"), format!("{p}x/s"));
            assert!(
                t(p).reads(&mine) && !t(p).reads(&other),
                "what the warning says"
            );
        }
        for p in ["acme/", "acme.", ""] {
            assert!(!open_prefix(p), "{p}");
        }
        // (warned of at the start, as `NodeConfig::parse` and the gateway's doors do)
        warn_unbounded(&[t("acme"), t("acme/")]);
    }

    /// Why: a cursor reads a writer log only as far as it goes on without a gap, so a
    /// log held at a gap for long is a writer whose later batches no reader gets (a writer that
    /// left the gap, or a node whose repair does not come). `icecore_logs_held_at_gap` counts
    /// the logs this node holds past a gap for at least `gap_held_ms`, and lets go of one once
    /// its gap fills.
    #[tokio::test]
    async fn a_log_held_at_a_gap_for_long_is_counted_until_it_fills() {
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        // (a config that does not name it waits 5 minutes: repair fills a node's gaps first)
        let v = serde_json::to_value(&c).unwrap();
        let mut named = v.as_object().unwrap().clone();
        named.remove("gap_held_ms");
        let unnamed: NodeConfig = serde_json::from_value(named.into()).unwrap();
        assert_eq!((c.gap_held_ms, unnamed.gap_held_ms), (300_000, 300_000));
        c.gap_held_ms = 200;
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let held = |node: &Node| {
            let m = node.metrics();
            let line = m
                .lines()
                .find(|l| l.starts_with("icecore_logs_held_at_gap "));
            line.and_then(|l| l.rsplit(' ').next()?.parse::<u64>().ok())
        };
        let batch = |seq: u64| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
        assert!(node.append(1, batch(1)).await.is_success());
        assert_eq!(held(&node), Some(0), "not yet for long");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(held(&node), Some(1), "held at the gap below seq 1");
        assert!(node.append(1, batch(0)).await.is_success());
        assert_eq!(held(&node), Some(0), "the gap filled");
    }

    use proptest::prelude::*;

    proptest! {
        /// Why: a batch's identity is `(stream, writer, epoch, first_seq)` and its CRC
        /// (findings 10 and 11). A client's batch under the last epoch (`u64::MAX`)
        /// could never be deleted (a delete's floor is an epoch above the writer's), and one
        /// whose header names a CRC other than its own as its identity is taken by every node
        /// for a retry of that batch, or a conflict with it. A client's batch is refused for
        /// either, as for a block that does not decompress, with its identity; a peer's is
        /// not (it was checked where a client sent it), and a client's other batches pass.
        #[test]
        fn a_client_s_batch_is_refused_under_the_last_epoch_or_another_s_identity(
            epoch in prop_oneof![Just(u64::MAX), Just(u64::MAX - 1), 0u64..1000],
            forged in proptest::option::of(1u32..),
            compressed: bool,
        ) {
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch };
            let b = match compressed {
                true => Batch::encode_compressed(&log, 0, &[(1, &b"k"[..], &[7u8; 64][..])]),
                false => Batch::encode_keyed(&log, 0, &[(1, &b"k"[..], &b"x"[..])]),
            }
            .unwrap();
            // its header's identity (after the magic, two names of one byte, epoch, sequence,
            // count) set, and its CRC made good again
            let b = match forged {
                None => b,
                Some(id) => {
                    let mut f = b[..b.len() - 4].to_vec();
                    f[30..34].copy_from_slice(&id.to_le_bytes());
                    let crc = crc32c::crc32c(&f);
                    f.extend_from_slice(&crc.to_le_bytes());
                    Bytes::from(f)
                }
            };
            prop_assume!(forged != Some(batch_crc(&b)));
            let ident = Batch::parse(b.clone()).unwrap().ident;
            let refused = epoch == u64::MAX || forged.is_some();
            prop_assert_eq!(client_refuses(Ident::Client, &b).map(|r| r.0), refused.then_some(ident));
            prop_assert_eq!(client_refuses(Ident::Peer(1, 0), &b), None);
        }
    }

    /// Why: a client's compressed batch whose block does not decompress was acknowledged and
    /// never read. `client_refuses` names it for a client, and only for a client: a
    /// peer's was checked where a client sent it; a good batch, and bytes that are no batch
    /// (refused where they are parsed), are not its.
    #[test]
    fn a_client_s_batch_that_does_not_decompress_is_unreadable() {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let good = Batch::encode_compressed(&log, 0, &[(1, &b"k"[..], &[7u8; 64][..])]).unwrap();
        let body = &good[..good.len() - 4];
        let len = |at: usize| u32::from_le_bytes(body[at - 4..at].try_into().unwrap()) as usize;
        let off = (8..body.len())
            .find(|&at| len(at) == body.len() - at)
            .unwrap();
        // (its block's bytes all 0xff: a literal run longer than the block, no decompression)
        let mut bad = body.to_vec();
        bad[off..].fill(0xff);
        let crc = crc32c::crc32c(&bad);
        bad.extend_from_slice(&crc.to_le_bytes());
        let bad = Bytes::from(bad);
        let ident = Batch::parse(bad.clone()).unwrap().ident;
        assert_eq!(
            client_refuses(Ident::Client, &bad).map(|r| r.0),
            Some(ident)
        );
        assert_eq!(client_refuses(Ident::Peer(1, 0), &bad), None);
        assert_eq!(client_refuses(Ident::Client, &good), None);
        assert_eq!(
            client_refuses(Ident::Client, &Bytes::from_static(b"no batch")),
            None
        );
    }

    /// Why: an operator who leaves a node's timings out gets a peer a second to answer, a
    /// repair pass every second, and 10 s for a drain (a supervisor's grace is longer).
    #[test]
    fn a_config_without_its_timings_waits_a_second_for_a_peer_and_between_repairs() {
        let c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
        let mut v = serde_json::to_value(&c).unwrap();
        for field in ["rpc_timeout_ms", "repair_interval_ms", "drain_timeout_ms"] {
            assert!(v.as_object_mut().unwrap().remove(field).is_some());
        }
        let c: NodeConfig = serde_json::from_value(v).unwrap();
        assert_eq!((c.rpc_timeout_ms, c.repair_interval_ms), (1000, 1000));
        assert_eq!(c.drain_timeout_ms, 10_000);
    }

    proptest! {
        /// A compacted-stream snapshot (read at every start) round-trips, and any bytes under a
        /// matching checksum decode or are refused, never a panic.
        #[test]
        fn snapshots_round_trip_and_damaged_ones_are_refused(
            m in prop::collection::btree_map(
                prop::collection::vec(any::<u8>(), 0..4),
                ((any::<u64>(), "[a-z0-9-]{0,6}", any::<u64>(), any::<u64>()), any::<u64>(),
                 prop::collection::vec(any::<u8>(), 0..4)),
                0..4,
            ),
            at in any::<prop::sample::Index>(), v: u8, cut in any::<prop::sample::Index>(),
        ) {
            let m: Compacted = m.into_iter().map(|(k, (o, l, p))| (k, (o, l, Bytes::from(p)))).collect();
            let b = encode_snapshot(&m);
            prop_assert_eq!(decode_snapshot(&b).unwrap(), m);
            let mut body = b[..b.len() - 4].to_vec();
            let i = at.index(body.len());
            body[i] = v;
            body.truncate(cut.index(body.len() + 1));
            let c = crc32c::crc32c(&body);
            body.extend_from_slice(&c.to_le_bytes());
            let _ = decode_snapshot(&body);
        }

        /// Why: `Node::answer` counts ack outcomes on the hot path by inspecting the frame's
        /// status byte directly instead of decoding the full 10-byte `Ack`. It must agree with
        /// `parse_frame_ack(f).is_ok_and(|a| a.is_success())` for every kind and body.
        #[test]
        fn ack_frame_is_success_matches_parse_frame_ack(
            status in 0u8..8,
            copies: u8,
            nodes: u32,
            crc: u32,
            is_ack: bool,
            junk in prop::collection::vec(any::<u8>(), 0..16),
        ) {
            let kind = if is_ack { Kind::Ack } else { Kind::Push };
            let mut body = vec![status, copies];
            body.extend_from_slice(&nodes.to_le_bytes());
            body.extend_from_slice(&crc.to_le_bytes());
            let f = Frame::new(kind, 1, Bytes::from(body));
            prop_assert_eq!(
                ack_frame_is_success(&f),
                parse_frame_ack(&f).is_ok_and(|a| a.is_success())
            );
            let fj = Frame::new(kind, 1, Bytes::from(junk));
            prop_assert_eq!(
                ack_frame_is_success(&fj),
                parse_frame_ack(&fj).is_ok_and(|a| a.is_success())
            );
        }
    }
}

/// A node's side of `Kind::AppendMany` (crates/models/src/append_many.rs) against a reference
/// node sent each append alone, as an `Append`, one after another.
#[cfg(test)]
mod model_append_many {
    use super::*;
    use proptest::prelude::*;

    /// An append's body: `0`, `1` a tenant's streams, `2` another tenant's, `3` the node's own;
    /// `other`: other bytes under the same identity; `junk`: no batch at all.
    fn append(stream: u8, seq: u8, other: bool, junk: bool) -> Bytes {
        if junk {
            return Bytes::from_static(&[1]);
        }
        let stream = ["t/0", "t/1", "u/0", "__x"][stream as usize];
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let payload: &[u8] = if other { b"y" } else { b"x" };
        encode_append(
            1,
            &Batch::encode(&log, seq as u64, &[(0, payload)]).unwrap(),
        )
    }

    async fn node(d: &std::path::Path) -> Arc<Node> {
        let mut c = NodeConfig::single(0, "a", d.into(), "tok".into());
        (c.segment_size, c.peer_token) = (1 << 20, Some("peers".into()));
        // (a tenant's scoped token is the Enterprise edition's)
        if cfg!(feature = "enterprise") {
            c.tokens = vec![TokenConfig {
                token: "acme".into(),
                prefixes: vec!["t/".into()],
                read: true,
                write: true,
                append_bytes_per_s: None,
            }];
        }
        Node::open(c).await.unwrap()
    }

    fn appends(m: &str) -> Vec<&str> {
        m.lines()
            .filter(|l| l.starts_with("icecore_requests_total{kind=\"append\""))
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_s_hello_is_answered_with_the_protocol_and_a_frame_of_appends_with_its_acks() {
        // Why: a client takes only a node whose hello answer says this protocol (a node of a
        // version before it closes the connection on `AppendMany`, failing every request on
        // it), and a frame on a connection is answered on its req_id, one ack per append.
        let d = tempfile::tempdir().unwrap();
        let node = node(d.path()).await;
        let (client, server) = tokio::io::duplex(1 << 20);
        let (sr, sw) = tokio::io::split(server);
        tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw)));
        let (mut cr, mut cw) = tokio::io::split(client);
        let mut buf = BytesMut::new();
        let mut ask = async |f: Frame| {
            let mut out = BytesMut::new();
            f.encode_into(&mut out);
            tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
                .await
                .unwrap();
            crate::rpc::read_frame(&mut cr, &mut buf)
                .await
                .unwrap()
                .unwrap()
        };
        let hello = Hello {
            token: "tok".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        let hello = Bytes::from(serde_json::to_vec(&hello).unwrap());
        let answer = ask(Frame::new(Kind::Hello, 1, hello)).await;
        assert_eq!(peer_protocol(&answer.body).unwrap(), PEER_PROTOCOL);
        let parts = [append(0, 0, false, false), append(3, 0, false, false)];
        let answer = ask(Frame::new(Kind::AppendMany, 7, encode_append_many(&parts))).await;
        assert_eq!((answer.kind, answer.req_id), (Kind::Ack, 7));
        let acks = decode_acks(answer.body, 2).unwrap();
        let status: Vec<_> = acks.iter().map(|a| a.status).collect();
        assert_eq!(status, [AckStatus::Ok, AckStatus::Rejected]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stopped_node_answers_nothing_on_a_connection_it_took_before() {
        // Why: `stop` aborts the listeners, and their connections' tasks go when the runtime
        // gets to them, after `shutdown` has returned: a reader that asked a node it had shut
        // down was answered by it (sdk.rs `model_poll`, CI on an earlier change). A request read on a
        // connection once the node stopped is not answered: the connection closes.
        let d = tempfile::tempdir().unwrap();
        let node = node(d.path()).await;
        let (client, server) = tokio::io::duplex(1 << 20);
        let (sr, sw) = tokio::io::split(server);
        tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw)));
        let (mut cr, mut cw) = tokio::io::split(client);
        let mut buf = BytesMut::new();
        let mut send = async |f: Frame| {
            let mut out = BytesMut::new();
            f.encode_into(&mut out);
            tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
                .await
                .unwrap();
        };
        let hello = Hello {
            token: "tok".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        send(Frame::new(
            Kind::Hello,
            1,
            serde_json::to_vec(&hello).unwrap().into(),
        ))
        .await;
        let answer = crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap();
        assert_eq!(answer.map(|f| f.req_id), Some(1));
        node.stop();
        let read = Control::ReadCursor {
            stream: "raw.x".into(),
            cursor: vec![],
            max_bytes: 1 << 10,
            times: false,
        };
        send(Frame::new(
            Kind::Control,
            2,
            serde_json::to_vec(&read).unwrap().into(),
        ))
        .await;
        let answer = crate::rpc::read_frame(&mut cr, &mut buf).await;
        assert!(
            answer.is_err() || answer.as_ref().is_ok_and(|f| f.is_none()),
            "{answer:?}"
        );
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_audit_stream_in_a_frame_is_written_by_peers_alone() {
        // Why: a tenant's audit stream (`<tenant>/_audit`) is the cluster's record of what its
        // keys did, written by the control plane's leader through its peers; a client's append to
        // it, in a frame as alone, would forge that record. In one frame from a client, the audit
        // stream's append is refused and an ordinary stream's taken; from a peer, both are taken.
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        (c.segment_size, c.control, c.audit) = (1 << 20, true, true);
        let node = Node::open(c).await.unwrap();
        let log = |stream: &str| LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let frame = |seq| {
            let parts: Vec<Bytes> = ["acme/_audit", "acme/s"]
                .iter()
                .map(|s| encode_append(1, &Batch::encode(&log(s), seq, &[(0, &b"x"[..])]).unwrap()))
                .collect();
            Frame::new(Kind::AppendMany, 1, encode_append_many(&parts))
        };
        let status = |f: Frame| -> Vec<AckStatus> {
            decode_acks(f.body, 2)
                .unwrap()
                .iter()
                .map(|a| a.status)
                .collect()
        };
        let client = node.handle(frame(0), Ident::Client).await.unwrap();
        assert_eq!(status(client), [AckStatus::Rejected, AckStatus::Ok]);
        let peer = node.handle(frame(1), Ident::Peer(1, 0)).await.unwrap();
        let peer = status(peer);
        assert!(peer.iter().all(|s| *s != AckStatus::Rejected), "{peer:?}");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]

        /// Why: one frame carries many streams' appends, and the client settles append i from
        /// ack i alone; each must meet every check an `Append` meets (the node's own streams, a
        /// scoped token's prefix, dedup) and be stored as one. A node that answered an append
        /// with another's outcome, left an erring one out, let a frame past a check its appends
        /// would not pass alone, or took a byte-identical copy in the same frame for a conflict,
        /// would lose an acknowledged append or let a tenant write where it may not. Each ack's
        /// status is the reference's (an append the reference errs on: `Unknown`, in its place),
        /// the node holds what the reference does, counts each append as the reference counts
        /// it, and the frames; a frame that does not parse is refused whole.
        #[test]
        fn each_append_of_a_frame_is_answered_as_its_own_append_in_order(
            scoped: bool,
            frames in prop::collection::vec(
                prop::collection::vec(
                    (0u8..4, 0u8..3, prop::bool::weighted(0.15), prop::bool::weighted(0.1)),
                    1..6,
                ),
                1..5,
            ),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let (d, e) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let (many, one) = (node(d.path()).await, node(e.path()).await);
                let who = match scoped && cfg!(feature = "enterprise") {
                    true => Ident::Scoped(0),
                    false => Ident::Client,
                };
                for f in &frames {
                    let parts: Vec<Bytes> = f.iter().map(|&(s, q, o, j)| append(s, q, o, j)).collect();
                    let body = encode_append_many(&parts);
                    let cut = Frame::new(Kind::AppendMany, 1, body.slice(..body.len() - 1));
                    prop_assert!(many.handle(cut, who).await.is_err());
                    // (refused whole, it counts once, as an `Append` that does not parse)
                    let empty = Frame::new(Kind::Append, 1, Bytes::new());
                    prop_assert!(one.handle(empty, who).await.is_err());
                    let answer = many.handle(Frame::new(Kind::AppendMany, 1, body), who).await.unwrap();
                    prop_assert_eq!(answer.kind, Kind::Ack);
                    let acks = decode_acks(answer.body, parts.len()).unwrap();
                    for (p, a) in parts.iter().zip(&acks) {
                        let alone = one.handle(Frame::new(Kind::Append, 1, p.clone()), who).await;
                        let want = alone.map_or(AckStatus::Unknown, |f| parse_frame_ack(&f).unwrap().status);
                        prop_assert_eq!(a.status, want, "{:?}", p);
                    }
                }
                let (m, r) = (many.metrics(), one.metrics());
                prop_assert_eq!(appends(&m), appends(&r));
                // (each append counted once as one, and each frame refused whole once)
                let counted: u64 = appends(&m).iter().map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap()).sum();
                let sent: usize = frames.iter().map(|f| f.len() + 1).sum();
                prop_assert_eq!(counted, sent as u64);
                // (and no append, alone or in a frame, as a token's control request)
                let control = m.lines().filter(|l| l.starts_with("icecore_token_requests_total"));
                for l in control {
                    prop_assert!(l.ends_with(" 0"), "{}", l);
                }
                let line = format!("icecore_append_frames_total {}\n", frames.len());
                prop_assert!(m.contains(&line), "{}", line);
                for s in ["t/0", "t/1", "u/0", "__x"] {
                    let held = |n: &Node| {
                        let (bs, _) = n.store.read_cursor(s, &Cursor::new(), 1 << 20).unwrap();
                        bs
                    };
                    prop_assert_eq!(held(&many), held(&one), "{}", s);
                }
                Ok(())
            })?;
        }
    }
}

#[cfg(test)]
mod props_private {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// Why: `init` writes the cluster's token into its directory. A rerun over a
    /// directory and files others can read leaves them the operator's alone, and a link at a
    /// file's name is replaced, not written through to what it points at.
    #[test]
    fn init_s_files_are_the_operator_s_alone_and_never_written_through_a_link() {
        let root = tempfile::tempdir().unwrap();
        let (dir, file) = (root.path().join("d"), root.path().join("d/c.json"));
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        private_dir(&dir).unwrap();
        private_file(&file, b"one").unwrap();
        assert_eq!((mode(&dir), mode(&file)), (0o700, 0o600));
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        private_dir(&dir).unwrap();
        private_file(&file, b"two").unwrap();
        assert_eq!((mode(&dir), mode(&file)), (0o700, 0o600));
        assert_eq!(std::fs::read(&file).unwrap(), b"two");
        let other = root.path().join("other");
        std::fs::write(&other, b"theirs").unwrap();
        std::fs::remove_file(&file).unwrap();
        std::os::unix::fs::symlink(&other, &file).unwrap();
        private_file(&file, b"three").unwrap();
        assert_eq!(std::fs::read(&other).unwrap(), b"theirs");
        assert!(!std::fs::symlink_metadata(&file).unwrap().is_symlink());
        assert_eq!(
            (mode(&file), std::fs::read(&file).unwrap()),
            (0o600, b"three".to_vec())
        );
    }
}

/// A standby collector's hash-only append (frame kind 15), removed in peer protocol 4.
#[cfg(test)]
mod props_hash_only {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8))]

        /// Why: an A/B standby of a release before it sends its events as hashes alone (frame
        /// kind 15); the node keeps no index for them, so it refuses the frame by name with an
        /// error on its req_id, never takes it for an append, and stores nothing.
        #[test]
        fn a_hash_only_append_is_refused_by_name_and_stores_nothing(
            body in prop::collection::vec(any::<u8>(), 0..64),
            req_id in any::<u64>(),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let d = tempfile::tempdir().unwrap();
                let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
                c.dedup_window_ms = Some(300_000);
                let node = Node::open(c).await.unwrap();
                let kind = Kind::from_u8(15).unwrap();
                let e = node.handle(Frame::new(kind, req_id, body.into()), Ident::Client).await;
                let e = e.unwrap_err().to_string();
                prop_assert!(e.contains("hash-only append") && e.contains("removed"), "{}", e);
                prop_assert!(node.store.streams_in_ram().is_empty());
                // (counted as its own kind, refused: not as a control request that failed)
                let k = KINDS.iter().position(|k| *k == "hash_only").expect("a kind of its own");
                prop_assert_eq!(node.requests[k][1].load(Ordering::Relaxed), 1);
                Ok(())
            })?;
        }
    }
}

/// Why: a tenant's audit stream is the cluster's to write (the Audit model): a peer's write of it
/// (a replicate) is let through, whatever incarnation its hello said, and no client's is.
/// (The audit stream needs the control plane, which needs the Enterprise edition.)
#[cfg(all(test, feature = "enterprise"))]
mod props_ident {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8))]
        #[test]
        fn only_a_peer_writes_an_audit_stream(id in 1u32..32, inc in any::<u64>()) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async {
                let d = tempfile::tempdir().unwrap();
                let mut c = NodeConfig::single(0, "a", d.path().into(), "t".into());
                (c.audit, c.control) = (true, true);
                let node = LocalNode::open(c).await.unwrap();
                let w = Need::Write("acme/_audit");
                prop_assert!(node.permit(Ident::Peer(id, inc), w).is_ok());
                prop_assert!(node.permit(Ident::Client, w).is_err());
                prop_assert!(node.permit(Ident::Peer(id, inc), Need::Write("acme/x")).is_ok());
                Ok(())
            })?;
        }
    }
}

/// Why: under write caching (`flush_delay_ms > 0`) an append that takes the unsynced bytes past
/// `2 * flush_bytes` fsyncs at once, under the log's lock, every append behind it (an earlier change):
/// a copy group as large as `COPY_CHUNK` did so every time. A copy group stays within what the
/// flush budget leaves it; a group fits a segment whatever the config; a log that fsyncs every
/// group keeps its large groups.
#[cfg(test)]
mod props_copy_limit {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn a_copy_group_fits_the_flush_budget_under_write_caching_and_a_segment_always(
            caching in any::<bool>(),
            flush_bytes in 4096u64..=(8 << 20),
            seg_kib in 64u64..=8192,
        ) {
            let mut c = NodeConfig::single(0, "a", std::path::PathBuf::from("/tmp"), "t".into());
            c.segment_size = seg_kib << 10;
            c.flush_delay_ms = if caching { 100 } else { 0 };
            c.flush_bytes = flush_bytes;
            let (limit, room) = (copy_limit_for(&c), c.segment_size - icecore_storage::SEG_HEADER);
            prop_assert!(limit > 0 && limit <= room, "a group fits a segment: {limit} of {room}");
            if !caching {
                prop_assert_eq!(limit, COPY_CHUNK.min(room), "fsync per group: large groups");
            } else if flush_bytes >= 32 << 10 {
                prop_assert!(limit <= 2 * flush_bytes, "{limit} past twice {flush_bytes}");
            }
        }
    }
}

/// The config's own answers: what an operator's file means for the node (a formal check of
/// the pure functions only icecore-cluster's tests ran: step M of the design notes).
#[cfg(test)]
mod props_config {
    use super::*;

    fn peer(id: u32) -> PeerConfig {
        PeerConfig {
            id,
            domain: format!("d{id}"),
            addr: format!("tcp://127.0.0.1:{}", 7000 + id).parse().unwrap(),
        }
    }

    /// Why: one ConfigMap serves a whole StatefulSet: each pod takes its id from its hostname's
    /// ordinal, then its own entry of the peer list (its domain), and keeps the others as its
    /// peers. A wrong ordinal or entry is a node that answers for another.
    #[test]
    fn a_member_takes_its_ordinal_and_its_own_entry_of_the_peer_list() {
        assert_eq!(ordinal("icecore-2").unwrap(), 2);
        assert_eq!(ordinal("icecore-node-12").unwrap(), 12);
        assert!(ordinal("icecore").is_err());
        assert!(ordinal("icecore-x").is_err());
        let mut c = NodeConfig::single(0, "", "/tmp/x".into(), "tok".into());
        c.peers = (0..3).map(peer).collect();
        let m = c.clone().for_member(1).unwrap();
        assert_eq!((m.id, m.domain.as_str()), (1, "d1"));
        assert_eq!(m.peers.iter().map(|p| p.id).collect::<Vec<_>>(), [0, 2]);
        assert!(c.for_member(5).is_err(), "not in the list");
    }

    /// Why: the list places streams by the config's rules: its target copies, and the copies
    /// of each stream or class that names them. A rule left out places a class on the wrong
    /// number of nodes.
    #[test]
    fn the_rules_are_the_target_copies_and_each_class_s_own() {
        let mut c = NodeConfig::single(0, "", "/tmp/x".into(), "tok".into());
        c.target_copies = 3;
        let two = StreamConfig {
            copies: Some(2),
            ..Default::default()
        };
        c.streams.insert("acme/*".into(), two);
        c.streams.insert("free".into(), StreamConfig::default());
        let r = c.rules();
        assert_eq!((r.scheme, r.target_copies), (PLACEMENT_SCHEME, 3));
        assert_eq!(r.copies, BTreeMap::from([("acme/*".to_string(), 2)]));
    }

    /// Why: a token with `read` alone reads its prefixes and writes nothing; one with both does
    /// both, and neither reaches past its prefixes. Its rate is counted under its digest (sent
    /// about the cluster in place of the token): the same for one token, another for another.
    #[test]
    fn a_token_reads_and_writes_as_it_says_and_is_counted_under_its_digest() {
        let token = |read, write| TokenConfig {
            token: "t".into(),
            prefixes: vec!["acme/".into()],
            read,
            write,
            append_bytes_per_s: None,
        };
        let (reader, writer) = (token(true, false), token(true, true));
        assert!(reader.reads("acme/s") && !reader.writes("acme/s"));
        assert!(writer.reads("acme/s") && writer.writes("acme/s"));
        assert!(!writer.reads("beta/s") && !writer.writes("beta/s"));
        let key = rate_key("secret");
        assert_eq!(key, rate_key("secret"));
        assert_ne!(key, rate_key("other"));
        assert!(!key.contains("secret"), "{key}");
        let hex = key.strip_prefix("token/").unwrap();
        assert!(
            hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_hexdigit()),
            "{key}"
        );
    }

    /// Why: a position a scoped token or a key commits names writer logs; one that names a log
    /// the stream does not have on its nodes, or any log of a stream with none, is refused, not
    /// stored as a reader's place in another stream's logs.
    #[test]
    fn a_position_names_only_writer_logs_the_stream_has() {
        let has = HashSet::from([("w".to_string(), 1)]);
        let at = |w: &str, e| vec![(w.to_string(), e, 5)];
        assert!(names_its_writers("s", &at("w", 1), &has).is_ok());
        assert!(names_its_writers("s", &at("w", 2), &has).is_err());
        assert!(names_its_writers("s", &[], &HashSet::new()).is_err());
    }

    /// Why: a timed read of a tier stream once it left the disk comes from the object
    /// store, whose batches carry no time a reader is given: each batch's is 0 (none known; a
    /// reader goes by the node's), beside the batches as a plain read gives them; and so from a
    /// node that held none of the stream and finds it in the store (`Uploader::adopted`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_timed_read_of_a_tier_stream_from_the_store_says_no_time_for_its_batches() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let age = 60_000;
        let config = |data: &std::path::Path| {
            let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
            let o = serde_json::json!({ "url": format!("file://{}", store.path().display()) });
            c.object_store = Some(serde_json::from_value(o).unwrap());
            let class = StreamConfig {
                retention_ms: Some(age),
                tier: true,
                ..Default::default()
            };
            c.streams.insert("s".into(), class);
            c
        };
        let node = Node::open(config(d.path())).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut want = vec![];
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
            assert!(node.append(1, b.clone()).await.is_success());
            want.extend_from_slice(&(b.len() as u32).to_le_bytes());
            want.extend_from_slice(&b);
        }
        node.upload_pass().await.unwrap();
        (node.apply_retention_at(crate::store::now_ms() + 2 * age))
            .await
            .unwrap();
        assert!(node.store.trimmed(&log, 2), "off the disk");
        let read = |node: Arc<Node>, times| async move {
            let c = Control::ReadCursor {
                stream: "s".into(),
                cursor: Default::default(),
                max_bytes: 1 << 20,
                times,
            };
            let body = Bytes::from(serde_json::to_vec(&c).unwrap());
            let f = node.handle(Frame::new(Kind::Control, 1, body), Ident::Client);
            f.await.unwrap()
        };
        let f = read(node.clone(), true).await;
        assert_eq!(f.kind, Kind::TimedBatches);
        assert_eq!(
            decode_timed_batches(f.body).unwrap(),
            (vec![0; 3], want.clone().into())
        );
        let plain = read(node.clone(), false).await;
        assert_eq!((plain.kind, &plain.body[..]), (Kind::Batches, &want[..]));
        drop(node);
        // (a node that held none of it: the store's, found by the read)
        let other = tempfile::tempdir().unwrap();
        let node = Node::open(config(other.path())).await.unwrap();
        let f = read(node, true).await;
        assert_eq!(
            decode_timed_batches(f.body).unwrap(),
            (vec![0; 3], want.into())
        );
    }

    /// Why: a tier class's events leave the node once the object store holds them, so nothing
    /// else may drop them first: it takes an age limit and the node's object store, and
    /// neither a byte limit nor compaction (each drops what the store does not hold yet), nor
    /// the node's own age limit. A class that is not tiered is held to none of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tier_class_takes_an_age_limit_and_a_store_and_nothing_that_drops_first() {
        let d = tempfile::tempdir().unwrap();
        let tier = StreamConfig {
            retention_ms: Some(60_000),
            tier: true,
            ..Default::default()
        };
        let o = format!("file://{}", d.path().join("store").display());
        let object_store: crate::tier::ObjectStoreConfig =
            serde_json::from_value(serde_json::json!({ "url": o })).unwrap();
        let config = |class: StreamConfig, store: bool| {
            let mut c = NodeConfig::single(0, "a", d.path().join("n"), "tok".into());
            // (a stream named, not a class: a compacted class is refused for that alone)
            c.streams.insert("s".into(), class);
            c.object_store = store.then(|| object_store.clone());
            c
        };
        let open = |c: NodeConfig| async move {
            Node::open(c).await.map(drop).map_err(|e| format!("{e:#}"))
        };
        let opens = |class: StreamConfig, store: bool| open(config(class, store));
        assert_eq!(opens(tier.clone(), true).await, Ok(()));
        // (nor with the node's own age limit, which drops what the store does not hold yet)
        let mut c = config(tier.clone(), true);
        c.retention_ms = Some(60_000);
        let e = open(c).await.unwrap_err();
        assert!(
            e.contains("object_store and the node's retention_ms"),
            "{e}"
        );
        // (a class that is not tiered, with none of it)
        assert_eq!(opens(StreamConfig::default(), false).await, Ok(()));
        let refused = [
            (
                StreamConfig {
                    retention_ms: None,
                    ..tier.clone()
                },
                true,
            ),
            (
                StreamConfig {
                    retention_bytes: Some(1 << 20),
                    ..tier.clone()
                },
                true,
            ),
            (
                StreamConfig {
                    compacted: true,
                    ..tier.clone()
                },
                true,
            ),
            (tier.clone(), false),
        ];
        for (class, store) in refused {
            let e = opens(class.clone(), store).await.unwrap_err();
            assert!(
                e.contains("tier: that takes retention_ms and the node's object_store"),
                "{class:?} {store}: {e}"
            );
        }
        // (how long the store keeps a stream it does not tier says nothing: refused, not
        // taken as said)
        let kept = StreamConfig {
            retention_ms: Some(60_000),
            remote_retention_ms: Some(60_000),
            ..Default::default()
        };
        let e = opens(kept, true).await.unwrap_err();
        assert!(e.contains("remote_retention_ms takes tier"), "{e}");
    }

    /// Why (O3, U6): the PCPK packs store is gone. A config written for it (`packs`, or a
    /// class that says `pack`) would start a node that keeps none of it, its classes held on
    /// disk or dropped by age with no store: it is refused, naming what to change, never read
    /// as a config without it. What asks for nothing (`null`, `pack: false`, as the release
    /// before's `init` writes every field) is no store: read as absent, or a rolling upgrade
    /// stops at its first node (upgrade.feature).
    #[test]
    fn a_config_that_still_names_the_packs_store_is_refused_by_name() {
        let v = serde_json::json!({"id": 0, "domain": "a", "data_dir": "/x",
            "token": "t", "listen_tcp": null, "peers": []});
        let mut packs = v.clone();
        packs["packs"] = serde_json::json!({ "url": "file:///p" });
        let mut pack = v.clone();
        pack["streams"] = serde_json::json!({ "s/*": { "retention_ms": 1000, "pack": true } });
        let mut none = v.clone();
        none["packs"] = serde_json::Value::Null;
        none["archive"] = serde_json::Value::Null;
        none["streams"] = serde_json::json!({ "s/*": { "retention_ms": 1000, "pack": false } });
        for enterprise in [false, true] {
            for ok in [&v, &none] {
                let c = NodeConfig::parse(&serde_json::to_vec(ok).unwrap(), enterprise);
                assert!(c.unwrap().object_store.is_none());
            }
            for (c, name) in [(&packs, "packs"), (&pack, "streams.s/*.pack")] {
                let e = NodeConfig::parse(&serde_json::to_vec(c).unwrap(), enterprise);
                let e = format!("{:#}", e.unwrap_err());
                assert!(e.contains(name) && e.contains("object_store"), "{e}");
            }
        }
    }

    proptest::proptest! {
        /// Why (U5, N-1): `archive` merged into `object_store`, and a rolling upgrade restarts
        /// nodes on the config the release before ran. For one release an `archive` section is
        /// read as the `object_store` it now is, field for field (its `pack` dropped: the store
        /// always packs), so the node archives what it did; the next release refuses it. Both
        /// named at once are two stores for one: refused by name, never one of them dropped. A
        /// Community node refuses what a cluster adds under the old name as under the new.
        #[test]
        fn an_archive_of_the_release_before_is_read_as_its_object_store(
            takeover in proptest::option::of(1u64..100_000),
            dests in proptest::collection::btree_map("[a-z0-9-]{1,8}", "[a-z]{1,6}", 0..3),
            timeout in proptest::option::of(1u64..100_000),
            interval in proptest::option::of(1u64..100_000),
            live in proptest::option::of(0u8..=100),
            pack in proptest::option::of(proptest::bool::ANY),
            opts in proptest::collection::btree_map("[a-z_]{1,8}", "[a-z]{1,6}", 0..3),
        ) {
            let mut a = serde_json::json!({ "url": "file:///s", "options": opts });
            for (k, x) in [("takeover_ms", takeover), ("timeout_ms", timeout),
                ("interval_ms", interval), ("pack_live_percent", live.map(u64::from))] {
                if let Some(x) = x {
                    a[k] = x.into();
                }
            }
            for (name, dir) in &dests {
                a["destinations"][name] = serde_json::json!({ "url": format!("file:///{dir}") });
            }
            let mut store = a.clone();
            if let Some(p) = pack {
                a["pack"] = p.into();
            }
            let v = serde_json::json!({"id": 0, "domain": "a", "data_dir": "/nonexistent/x",
                "token": "t", "listen_tcp": null, "peers": []});
            let (mut old, mut new, mut both) = (v.clone(), v.clone(), v);
            old["archive"] = a.clone();
            new["object_store"] = store.clone();
            both["archive"] = a;
            both["object_store"] = store.take();
            let parse = |c: &serde_json::Value, e| NodeConfig::parse(&serde_json::to_vec(c).unwrap(), e);
            for enterprise in [false, true] {
                let (old, new) = (parse(&old, enterprise).unwrap(), parse(&new, enterprise).unwrap());
                proptest::prop_assert!(old.object_store.is_some());
                proptest::prop_assert_eq!(&old.object_store, &new.object_store);
                let (o, n) = (edition(&old, enterprise), edition(&new, enterprise));
                proptest::prop_assert_eq!(o.is_ok(), enterprise || (takeover.is_none() && dests.is_empty()));
                proptest::prop_assert_eq!(o.map_err(|e| e.to_string()), n.map_err(|e| e.to_string()));
                let e = format!("{:#}", parse(&both, enterprise).unwrap_err());
                proptest::prop_assert!(e.contains("archive") && e.contains("object_store"), "{}", e);
            }
        }
    }

    /// Why: the entitlement file is read again every `reload_ms`; a config that leaves it out
    /// reads it every minute, not in a loop, and not never. A tenant's audit stream is
    /// `<tenant>/_audit`, and is the one `is_audit` knows.
    #[test]
    fn the_defaults_an_operator_leaves_out_and_the_audit_stream_s_name() {
        let e: EntitlementConfig = serde_json::from_str(r#"{"path": "/e"}"#).unwrap();
        assert_eq!(e.reload_ms, 60_000);
        let audit = crate::keys::audit_stream("acme");
        assert_eq!(audit, "acme/_audit");
        assert!(crate::keys::is_audit(audit.as_bytes()));
    }
}

/// A cluster for the node's own tests (`ext::Ext`): what icecore-cluster's `Node` answers, as
/// the test sets it, so the code a cluster reaches in this crate is run by this crate's tests
/// (step M of the design notes). What a test does not set answers as a node alone would.
#[cfg(test)]
pub(crate) mod fake_ext {
    use super::*;

    #[derive(Default)]
    pub(crate) struct Fake {
        /// A token's rate: the wait `admit_rate` gives (ns), or none, refused.
        pub wait: Option<u64>,
        /// Every stream waits for the tenants' classes (`class_unknown`).
        pub unknown: bool,
        /// What a key may do (`scope`).
        pub scope: Option<Scope>,
        /// A restore from a peer succeeds.
        pub restores: bool,
        /// The replicates it was given: whether each was fenced, and from whom.
        pub replicated: parking_lot::Mutex<Vec<(bool, (u32, u64))>>,
        /// Streams the other nodes hold (`streams`): put after this node's page.
        pub elsewhere: Vec<String>,
        /// Streams another node carries a feed of (`passes_on`).
        pub carried: Vec<String>,
        /// The relays of a feed of several streams opened (`relay_many`), and the changes each
        /// was sent.
        pub relays: Arc<parking_lot::Mutex<Vec<Vec<SubscribeMany>>>>,
        /// A relay ends its part at its first change, saying this.
        pub relay_ends: Option<String>,
    }

    impl Fake {
        /// `self` as the node's cluster, which it holds as long as the returned handle.
        pub(crate) fn attach(self, node: &LocalNode) -> Arc<Fake> {
            let f = Arc::new(self);
            let x: Arc<dyn ext::Ext> = f.clone();
            node.ext.set(Arc::downgrade(&x)).expect("one cluster");
            f
        }
    }

    fn ok() -> Ack {
        Ack {
            status: AckStatus::Ok,
            copies: 1,
            nodes: 1,
            crc: 0,
        }
    }

    impl ext::Ext for Fake {
        fn domain(&self) -> String {
            "a".into()
        }
        fn holds(&self, _: &str) -> bool {
            true
        }
        fn majority(&self) -> u8 {
            1
        }
        fn append(self: Arc<Self>, _: u8, _: Bytes) -> BoxFuture<'static, Ack> {
            Box::pin(async { ok() })
        }
        fn streams(
            self: Arc<Self>,
            _: (String, String, u32),
            (mut names, more): (Vec<String>, bool),
        ) -> BoxFuture<'static, Result<(Vec<String>, bool)>> {
            names.extend(self.elsewhere.iter().cloned());
            Box::pin(async move { Ok((names, more)) })
        }
        fn durable(&self, _: &Batch) {}
        fn retained(&self) {}
        fn class(&self, _: &str) -> Option<StreamConfig> {
            None
        }
        fn class_unknown(&self, _: &str) -> bool {
            self.unknown
        }
        fn passes_on(&self, _: Ident, stream: &str) -> bool {
            self.carried.iter().any(|c| c == stream)
        }
        fn forward(
            self: Arc<Self>,
            _: String,
            _: Kind,
            _: Bytes,
            _: bool,
        ) -> BoxFuture<'static, Result<Frame>> {
            Box::pin(async { bail!("no other node") })
        }
        fn relay_feed(
            self: Arc<Self>,
            _: String,
            _: Frame,
            _: Ident,
            _: Out,
        ) -> BoxFuture<'static, ()> {
            Box::pin(async {})
        }
        fn relay_many(
            self: Arc<Self>,
            _: u64,
            _: Ident,
            _: Out,
            mut changes: mpsc::Receiver<SubscribeMany>,
        ) -> BoxFuture<'static, Option<String>> {
            let (relays, ends) = (self.relays.clone(), self.relay_ends.clone());
            let i = {
                let mut r = relays.lock();
                r.push(vec![]);
                r.len() - 1
            };
            Box::pin(async move {
                while let Some(c) = changes.recv().await {
                    relays.lock()[i].push(c);
                    if ends.is_some() {
                        return ends;
                    }
                }
                None
            })
        }
        fn key(&self, _: &str) -> Option<Ident> {
            None
        }
        fn scope(&self, _: &Presented) -> Option<Scope> {
            self.scope.clone()
        }
        fn admit_rate(
            self: Arc<Self>,
            _: String,
            _: u64,
            _: u64,
        ) -> BoxFuture<'static, Option<u64>> {
            Box::pin(async move { self.wait })
        }
        fn replicate(
            self: Arc<Self>,
            _: Bytes,
            fenced: bool,
            from: (u32, u64),
            _: Option<u64>,
        ) -> BoxFuture<'static, Ack> {
            self.replicated.lock().push((fenced, from));
            Box::pin(async { ok() })
        }
        fn raft(self: Arc<Self>, _: u32, _: Bytes) -> BoxFuture<'static, Result<Bytes>> {
            Box::pin(async { bail!("no control plane") })
        }
        fn control(
            self: Arc<Self>,
            _: Control,
            _: Ident,
        ) -> BoxFuture<'static, Result<ControlResp>> {
            Box::pin(async { bail!("no control plane") })
        }
        fn restore(self: Arc<Self>, _: BatchId, _: u64) -> BoxFuture<'static, Result<()>> {
            Box::pin(async move {
                anyhow::ensure!(self.restores, "no peer holds it");
                Ok(())
            })
        }
        fn replaced(&self, _: &LogId, _: u64) {}
        fn metrics(&self, _: &mut String) {}
        fn peer_metrics(&self, _: &mut String) {}
        fn oldest_deleted(&self) -> Option<u64> {
            None
        }
    }
}

/// What the node does with what its cluster says (`ext::Ext`, here `fake_ext::Fake`): the code
/// a cluster reaches in this crate, run by this crate's tests (step M of the design notes).
#[cfg(test)]
mod props_cluster_hooks {
    use super::fake_ext::Fake;
    use super::*;
    use icecore_wire::proto::encode_append;

    fn config(dir: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.peer_token = Some("peers".into());
        c
    }

    /// `config` with a scoped token of a rate (the Enterprise edition's).
    #[cfg(feature = "enterprise")]
    fn with_token(dir: &std::path::Path) -> NodeConfig {
        let mut c = config(dir);
        c.tokens = vec![TokenConfig {
            token: "acme".into(),
            prefixes: vec!["acme/".into()],
            read: true,
            write: true,
            append_bytes_per_s: Some(1_000),
        }];
        c
    }

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    async fn control(node: &Arc<Node>, ident: Ident, c: &Control) -> Result<Frame> {
        let body = Bytes::from(serde_json::to_vec(c).unwrap());
        node.handle(Frame::new(Kind::Control, 1, body), ident).await
    }

    async fn append(node: &Arc<Node>, ident: Ident, b: Bytes) -> AckStatus {
        let f = Frame::new(Kind::Append, 1, encode_append(1, &b));
        parse_frame_ack(&node.handle(f, ident).await.unwrap())
            .unwrap()
            .status
    }

    fn read(stream: &str) -> Control {
        Control::ReadCursor {
            stream: stream.into(),
            cursor: vec![],
            max_bytes: 1 << 10,
            times: false,
        }
    }

    /// Why: a tenant's key opens what its scope says at every request, as a token of its
    /// prefix does: reads under its prefix, and no write if the scope takes none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_does_what_its_scope_says_at_each_request() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let scope = Scope {
            prefix: "acme/".into(),
            read: true,
            write: false,
            class: Default::default(),
        };
        let _x = Fake {
            scope: Some(scope),
            ..Default::default()
        }
        .attach(&node);
        let key = Ident::Key(Presented::of("acme", "k1", [7; 32]).unwrap());
        assert!(control(&node, key, &read("acme/s")).await.is_ok());
        let e = control(&node, key, &read("beta/s")).await.unwrap_err();
        assert!(e.to_string().starts_with("forbidden"), "{e:#}");
        assert_eq!(
            append(&node, key, batch("acme/s", 0)).await,
            AckStatus::Rejected
        );
    }

    /// Why: a token's append rate is the cluster's to count (`Ext::admit_rate`): an append
    /// waits the turn it is given, counted in microseconds, or is refused with the answer a
    /// client retries, counted as over its rate.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_waits_the_turn_its_token_s_rate_gives_or_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(with_token(d.path())).await.unwrap();
        let _x = Fake {
            wait: Some(3_000_000),
            ..Default::default()
        }
        .attach(&node);
        let acme = Ident::Scoped(0);
        assert_eq!(append(&node, acme, batch("acme/s", 0)).await, AckStatus::Ok);
        let t = node.traffic(acme).unwrap();
        assert_eq!(t.rate_wait_us.load(Ordering::Relaxed), 3_000);
        assert_eq!(t.over_rate.load(Ordering::Relaxed), 0);
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(with_token(d.path())).await.unwrap();
        let _x = Fake::default().attach(&node);
        let status = append(&node, acme, batch("acme/s", 0)).await;
        assert_eq!(status, AckStatus::Unknown, "refused, to be retried");
        assert_eq!(
            node.traffic(acme)
                .unwrap()
                .over_rate
                .load(Ordering::Relaxed),
            1
        );
    }

    /// Why: a replicate is taken only from the peer it says it is from (`origin`), and a
    /// hand-off's copy (its origin's `HANDOFF` bit) is not fenced by the stream's epoch as a
    /// copy of an append is. A frame of replicates is each one's, from that peer, and counted
    /// as a frame.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replicate_is_a_peer_s_own_and_a_hand_off_s_copy_is_not_fenced() {
        use icecore_wire::proto::{encode_replicate, encode_replicate_many};
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let x = Fake::default().attach(&node);
        let peer = Ident::Peer(1, 7);
        let b = batch("s", 0);
        let replicate = |origin| Frame::new(Kind::Replicate, 1, encode_replicate(origin, &b));
        assert!(node.handle(replicate(1), peer).await.is_ok());
        assert!(node.handle(replicate(1 | HANDOFF), peer).await.is_ok());
        assert!(node.handle(replicate(2), peer).await.is_err(), "another's");
        assert!(node.handle(replicate(1), Ident::Client).await.is_err());
        assert_eq!(*x.replicated.lock(), [(true, (1, 7)), (false, (1, 7))]);
        x.replicated.lock().clear();
        let many = encode_replicate_many(1, [&b, &batch("s", 1)]);
        let f = node.handle(Frame::new(Kind::ReplicateMany, 1, many), peer);
        assert!(f.await.is_ok());
        assert_eq!(*x.replicated.lock(), [(true, (1, 7)), (true, (1, 7))]);
        assert_eq!(node.replicate_frames.load(Ordering::Relaxed), 1);
    }

    /// Why: while a node has not confirmed its copy of the tenants' classes, a client's request
    /// of a stream waits; a peer's repair is answered with what is here whatever it knows of
    /// them, or the copies of a tenant's streams would wait for the control plane's leader.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_s_repair_does_not_wait_for_the_tenants_classes() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let _x = Fake {
            unknown: true,
            ..Default::default()
        }
        .attach(&node);
        let fetch = Control::FetchLog {
            log: Batch::parse(batch("s", 0)).unwrap().id.log,
            from_seq: 0,
            max_bytes: 1 << 10,
            times: false,
        };
        assert!(control(&node, Ident::Peer(1, 7), &fetch).await.is_ok());
        let e = control(&node, Ident::Client, &fetch).await.unwrap_err();
        assert!(e.to_string().contains("waits"), "{e:#}");
    }

    /// Why: a list names the streams every node holds (`Ext::streams`), unless it asks for
    /// this node's alone (`local`, what a node asks its peers).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_is_every_node_s_unless_it_asks_for_this_one_s() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        assert_eq!(
            append(&node, Ident::Client, batch("acme/1", 0)).await,
            AckStatus::Ok
        );
        let _x = Fake {
            elsewhere: vec!["acme/2".into()],
            ..Default::default()
        }
        .attach(&node);
        let all = node.streams("acme/", "", 10, false).await.unwrap();
        assert_eq!(all, (vec!["acme/1".to_string(), "acme/2".into()], false));
        let here = node.streams("acme/", "", 10, true).await.unwrap();
        assert_eq!(here, (vec!["acme/1".to_string()], false));
    }

    fn change(add: &[&str]) -> Frame {
        let c = SubscribeMany {
            add: add.iter().map(|s| s.to_string()).collect(),
            remove: vec![],
        };
        Frame::new(
            Kind::SubscribeMany,
            7,
            serde_json::to_vec(&c).unwrap().into(),
        )
    }

    async fn next(rx: &mut mpsc::Receiver<Frame>) -> Frame {
        let f = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        f.expect("a frame within 10 s").expect("the feed's frames")
    }

    /// Why: the members of a feed of several streams another node carries go to one relay
    /// (`Ext::relay_many`), opened once for the feed, not once a change; a change of carried
    /// members alone is the relay's to answer, one with a member here is answered here too;
    /// and a relay that ends its part ends the feed, saying why.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_s_carried_members_go_to_one_relay_which_can_end_it() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let x = Fake {
            carried: vec!["far/1".into(), "far/2".into()],
            ..Default::default()
        }
        .attach(&node);
        let (tx, mut rx) = mpsc::channel(64);
        let (changes, changes_rx) = mpsc::channel(16);
        let feed = tokio::spawn(node.clone().many_feed(
            change(&["far/1"]),
            Ident::Client,
            tx.into(),
            changes_rx,
        ));
        changes.send(change(&["far/2", "near"])).await.unwrap();
        let f = next(&mut rx).await;
        assert_eq!(f.kind, Kind::ControlResp, "{:?}", f.body);
        let done: FeedChanged = serde_json::from_slice(&f.body).unwrap();
        assert_eq!(done.added, ["near"], "the member here, answered here");
        let until = crate::clock::now() + Duration::from_secs(10);
        while x.relays.lock().iter().map(Vec::len).sum::<usize>() < 2 {
            assert!(crate::clock::now() < until, "{:?}", x.relays.lock());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let relays = x.relays.lock().clone();
        let added: Vec<Vec<String>> = relays[0].iter().map(|c| c.add.clone()).collect();
        assert_eq!(
            (relays.len(), added),
            (1, vec![vec!["far/1".to_string()], vec!["far/2".into()]])
        );
        drop(changes);
        feed.await.unwrap();
        // a relay that ends its part: the feed ends, saying why
        let x2 = tempfile::tempdir().unwrap();
        let node = Node::open(config(x2.path())).await.unwrap();
        let _x = Fake {
            carried: vec!["far/1".into()],
            relay_ends: Some("its node went".into()),
            ..Default::default()
        }
        .attach(&node);
        let (tx, mut rx) = mpsc::channel(64);
        let (_changes, changes_rx) = mpsc::channel(16);
        let feed = tokio::spawn(node.clone().many_feed(
            change(&["far/1"]),
            Ident::Client,
            tx.into(),
            changes_rx,
        ));
        let f = next(&mut rx).await;
        assert_eq!((f.kind, &f.body[..]), (Kind::Error, &b"its node went"[..]));
        tokio::time::timeout(Duration::from_secs(10), feed)
            .await
            .expect("the feed ended")
            .unwrap();
    }

    /// Why: a peer presents the peer token, or the node's own where none is set; the fence a
    /// cluster sets stops the node's writes until it restarts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_s_peer_token_and_its_fence() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        assert_eq!(node.peer_token(), "peers");
        assert!(!node.is_fatal());
        node.fence().store(true, Ordering::Release);
        assert!(node.is_fatal());
        drop(node);
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.peer_token = None;
        assert_eq!(Node::open(c).await.unwrap().peer_token(), "tok");
    }

    /// Why: the bytes of requests held in memory are counted apart for clients and peers
    /// (`admitted_bytes`), from when a frame's length is read until it is answered: a frame
    /// whose body is on its way holds its room.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_bytes_a_frame_on_its_way_holds_are_counted_by_whose_it_is() {
        use tokio::io::AsyncWriteExt;
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let mut held = vec![];
        for (token, node_id, len) in [("tok", None, 1_000u32), ("peers", Some(1), 2_000)] {
            let (client, server) = tokio::io::duplex(1 << 20);
            let (sr, sw) = tokio::io::split(server);
            tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw)));
            let (mut cr, mut cw) = tokio::io::split(client);
            let hello = Hello {
                token: token.into(),
                node_id,
                incarnation: node_id.map(|_| 7),
                protocol: None,
            };
            let mut out = BytesMut::new();
            Frame::new(Kind::Hello, 1, serde_json::to_vec(&hello).unwrap().into())
                .encode_into(&mut out);
            cw.write_all(&out).await.unwrap();
            let mut buf = BytesMut::new();
            crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap();
            // a frame's length, and a little of its body
            cw.write_all(&len.to_le_bytes()).await.unwrap();
            cw.write_all(&[0; 10]).await.unwrap();
            held.push((cr, cw));
        }
        let until = crate::clock::now() + Duration::from_secs(10);
        while node.admitted_bytes() != (1_004, 2_004) && crate::clock::now() < until {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(node.admitted_bytes(), (1_004, 2_004));
    }
}

/// A tier class's sessions on a node alone with an object store (`tier`, the Tiered model in
/// crates/models/src/tiered.rs, with extents: the design notes, 8), and where a
/// restore says a log begins.
#[cfg(test)]
#[cfg(feature = "agents")]
mod model_tier_events {
    use super::*;
    use crate::extents::{Encoder, Extents};

    /// The class's age limit.
    const AGE: u64 = 3_600_000;

    fn log(w: usize) -> LogId {
        LogId {
            stream: format!("acme/s{w}"),
            writer: "agent".into(),
            epoch: 1,
        }
    }

    fn request(w: usize, i: usize) -> Vec<u8> {
        let head = format!("{{\"session\":{w},\"call\":{i},\"messages\":[");
        let body: Vec<u8> = (0..i * 300 + 200).map(|j| (j * 7 + w) as u8).collect();
        [head.as_bytes(), &body, b"]}"].concat()
    }

    async fn ask(node: &Arc<Node>, c: &Control) -> Result<Frame> {
        let body = Bytes::from(serde_json::to_vec(c).unwrap());
        node.handle(Frame::new(Kind::Control, 1, body), Ident::Client)
            .await
    }

    /// Why (the Tiered model, `reads`, with extents: the design notes, 8): an event
    /// of a tier session off the node's disk is rebuilt from its log's chunks in the object
    /// store, from its arena's start, byte for byte; with the store away it is refused, to be
    /// asked again, never answered as gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tier_session_s_events_are_rebuilt_from_the_object_store() {
        let (data, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        let o = serde_json::json!({ "url": format!("file://{}", store.path().display()) });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        let class = StreamConfig {
            retention_ms: Some(AGE),
            extents: true,
            tier: true,
            ..Default::default()
        };
        c.streams.insert("acme/*".into(), class);
        let node = Node::open(c).await.unwrap();
        let mut enc = Encoder::new(Extents {
            reset_events: 5,
            ..Default::default()
        });
        let mut events = vec![];
        for seq in 0..8u64 {
            let event = request(0, seq as usize);
            let stored = enc.encode(seq, &event).unwrap();
            let chunk: Vec<_> =
                crate::chunks::chunks(&stored, crate::chunks::CHUNK_BYTES).collect();
            let b = Batch::encode(&log(0), seq, &[(seq, &chunk[0][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            events.push(event);
        }
        node.upload_pass().await.unwrap();
        // held whole on the node, an event asks the store nothing
        node.uploader.as_ref().unwrap().faults.lock().get_down = true;
        let f = ask(
            &node,
            &Control::ReadEvent {
                log: log(0),
                seq: 7,
            },
        )
        .await
        .unwrap();
        assert!(f.body[..] == events[7][..]);
        node.uploader.as_ref().unwrap().faults.lock().get_down = false;
        node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
            .await
            .unwrap();
        assert!(node.store.trimmed(&log(0), 7), "off the disk");
        for seq in [0, 6, 7] {
            let f = ask(&node, &Control::ReadEvent { log: log(0), seq })
                .await
                .unwrap();
            assert_eq!(f.kind, Kind::Batches, "{seq}: {:?}", f.body);
            assert!(f.body[..] == events[seq as usize][..], "{seq}");
        }
        node.uploader.as_ref().unwrap().faults.lock().down = true;
        let e = ask(
            &node,
            &Control::ReadEvent {
                log: log(0),
                seq: 6,
            },
        )
        .await
        .unwrap_err();
        assert!(format!("{e:#}").contains("try again"), "{e:#}");
        // deleted, it is gone, and the store is not asked (its packs may be gone already)
        node.delete_stream("acme/s0").await.unwrap_err();
        node.uploader.as_ref().unwrap().faults.lock().down = false;
        node.delete_stream("acme/s0").await.unwrap();
        node.uploader.as_ref().unwrap().faults.lock().get_down = true;
        let f = ask(
            &node,
            &Control::ReadEvent {
                log: log(0),
                seq: 6,
            },
        )
        .await
        .unwrap();
        assert_eq!(f.kind, Kind::ControlResp, "{:?}", f.body);
        // a log at the floor's epoch is not deleted (`Store::floor`: below it): its events
        // off the disk are read from the store
        node.uploader.as_ref().unwrap().faults.lock().get_down = false;
        let floor = node.delete_stream("acme/s0").await.unwrap();
        let after = LogId {
            epoch: floor,
            ..log(0)
        };
        let event = request(0, 0);
        let stored = Encoder::new(Extents::default()).encode(0, &event).unwrap();
        let chunk: Vec<_> = crate::chunks::chunks(&stored, crate::chunks::CHUNK_BYTES).collect();
        let b = Batch::encode(&after, 0, &[(0, &chunk[0][..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.upload_pass().await.unwrap();
        node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
            .await
            .unwrap();
        assert!(node.store.trimmed(&after, 0), "off the disk");
        let f = ask(&node, &Control::ReadEvent { log: after, seq: 0 })
            .await
            .unwrap();
        assert_eq!(f.kind, Kind::Batches, "{:?}", f.body);
        assert!(f.body[..] == event[..]);
    }

    /// Why: a restore says where a log begins (`begin_at`): the log's floor is raised there,
    /// once; at sequence 0 a log begins where it does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_says_where_a_log_begins_once() {
        let data = tempfile::tempdir().unwrap();
        let node = Node::open(NodeConfig::single(0, "a", data.path().into(), "tok".into()))
            .await
            .unwrap();
        let b = Batch::encode(&log(0), 10, &[(10, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        assert!(!node.begin_at(&log(0), 0).await.unwrap());
        assert!(node.begin_at(&log(0), 10).await.unwrap());
        assert!(node.store.trimmed(&log(0), 9), "begins at 10");
        assert!(!node.begin_at(&log(0), 10).await.unwrap(), "once");
        // before it, with no store to read, an event is gone
        let f = ask(
            &node,
            &Control::ReadEvent {
                log: log(0),
                seq: 5,
            },
        )
        .await
        .unwrap();
        assert_eq!(f.kind, Kind::ControlResp, "{:?}", f.body);
    }
}

#[cfg(test)]
mod props_inflight {
    use super::*;
    use proptest::prelude::*;

    fn zeros(writer: &str, raw: usize) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch: 1,
        };
        Batch::encode_compressed(&log, 0, &[(0, b"", &vec![0; raw][..])]).unwrap()
    }

    proptest! {
        /// Why: a client's compressed batches are decompressed before they are acknowledged
        /// (`client_refuses`), so its append is charged their raw lengths, in one batch or a
        /// frame of them; a peer's are not decompressed, and nothing else is charged.
        #[test]
        fn a_client_s_append_is_charged_its_compressed_batches_raw_lengths(
            raws in prop::collection::vec((0usize..5000, any::<bool>()), 1..4),
            peer in any::<bool>(),
        ) {
            let batches: Vec<Bytes> = (raws.iter().enumerate())
                .map(|(i, &(raw, z))| match z {
                    true => zeros(&format!("w{i}"), raw),
                    false => batch("s", &format!("w{i}"), 0, raw.max(1)),
                })
                .collect();
            let ident = if peer { Ident::Peer(1, 0) } else { Ident::Client };
            let raw = |n: usize| if peer { 0 } else { n };
            let all: usize = raws.iter().filter(|r| r.1).map(|r| r.0).sum();
            let one = Frame::new(Kind::Append, 1, encode_append(1, &batches[0]));
            prop_assert_eq!(decompressed_bytes(&one, ident), raw(if raws[0].1 { raws[0].0 } else { 0 }));
            let appends: Vec<Bytes> = batches.iter().map(|b| encode_append(1, b)).collect();
            let many = Frame::new(Kind::AppendMany, 1, encode_append_many(&appends));
            prop_assert_eq!(decompressed_bytes(&many, ident), raw(all));
            let other = Frame::new(Kind::Replicate, 1, encode_replicate(1, &batches[0]));
            prop_assert_eq!(decompressed_bytes(&other, ident), 0);
        }
    }

    fn batch(stream: &str, writer: &str, seq: u64, size: usize) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &vec![1; size][..])]).unwrap()
    }

    /// Why: as `props_memory::compressed_appends_in_flight_are_charged_their_raw_length`
    /// (icecore-cluster) over TCP, on one connection: while its fsync waits, a client's
    /// compressed append holds its frame and what its block decompresses to, and gives it all
    /// back once answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compressed_append_holds_its_frame_and_its_raw_length_until_answered() {
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        (c.segment_size, c.inflight_bytes) = (4 << 20, 8 << 20);
        let hold = Arc::new(std::sync::Mutex::new(()));
        c.storage_failpoints.hold_data_sync = Some(hold.clone());
        let node = Node::open(c).await.unwrap();
        let (client, server) = tokio::io::duplex(1 << 20);
        let (sr, sw) = tokio::io::split(server);
        tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw)));
        let (mut cr, mut cw) = tokio::io::split(client);
        let mut send = async |f: Frame| {
            let mut out = BytesMut::new();
            f.encode_into(&mut out);
            tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
                .await
                .unwrap();
        };
        let hello = Hello {
            token: "tok".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        let hello = serde_json::to_vec(&hello).unwrap().into();
        send(Frame::new(Kind::Hello, 1, hello)).await;
        let mut buf = BytesMut::new();
        crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap();
        // (a batch that is not compressed holds its frame alone, and is answered)
        send(Frame::new(
            Kind::Append,
            2,
            encode_append(1, &batch("s", "v", 0, 64)),
        ))
        .await;
        let f = crate::rpc::read_frame(&mut cr, &mut buf)
            .await
            .unwrap()
            .unwrap();
        assert!(Ack::decode(f.body).unwrap().is_success());
        // (the syncs held on a thread of their own until the test lets go)
        let (go, gone) = std::sync::mpsc::channel::<()>();
        let (held, holding) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _g = hold.lock().unwrap();
            held.send(()).unwrap();
            let _ = gone.recv();
        });
        holding.recv().unwrap();
        let raw = 1 << 20;
        let body = encode_append(1, &zeros("w", raw));
        let want = 13 + body.len() + raw;
        send(Frame::new(Kind::Append, 3, body)).await;
        let until = |want: (usize, usize)| {
            let node = node.clone();
            tokio::time::timeout(Duration::from_secs(10), async move {
                while node.admitted_bytes() != want {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
        };
        let _ = until((want, 0)).await;
        assert_eq!(node.admitted_bytes(), (want, 0));
        go.send(()).unwrap();
        holder.join().unwrap();
        let f = crate::rpc::read_frame(&mut cr, &mut buf)
            .await
            .unwrap()
            .unwrap();
        assert!(Ack::decode(f.body).unwrap().is_success());
        let _ = until((0, 0)).await;
        assert_eq!(node.admitted_bytes(), (0, 0), "all of it is given back");
    }
}

/// The drain (SIGTERM: `LocalNode::drain`) against its rule: every request a connection took
/// before the node drains is answered, and written, before the connection closes; the node
/// takes no connection after; and the drain ends once its connections have.
#[cfg(test)]
mod model_drain {
    use super::*;

    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig { cases: 6, ..ProptestConfig::default() })]

        /// Why: SIGTERM failed every request in flight (`_exit(0)`, the pre-release audit's
        /// P1): a client then retried what may have been stored, or gave up on it.
        #[test]
        fn every_request_taken_before_a_drain_is_answered_before_its_connection_closes(
            taken in 1u64..5,
        ) {
            let d = tempfile::tempdir().unwrap();
            let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
            c.target_copies = 1;
            let (free, addr) = crate::test_util::reserve();
            c.listen_tcp = Some(addr);
            let hold = Arc::new(std::sync::Mutex::new(()));
            c.storage_failpoints.hold_data_sync = Some(hold.clone());
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let node = Node::start(c).await.unwrap();
                drop(free);
                let s = tokio::net::TcpStream::connect(addr).await.unwrap();
                let (mut cr, mut cw) = s.into_split();
                let mut buf = BytesMut::new();
                let mut send = async |f: Frame| {
                    let mut out = BytesMut::new();
                    f.encode_into(&mut out);
                    tokio::io::AsyncWriteExt::write_all(&mut cw, &out).await.unwrap();
                };
                let hello = Hello {
                    token: "tok".into(),
                    node_id: None,
                    incarnation: None,
                    protocol: None,
                };
                send(Frame::new(Kind::Hello, 1, serde_json::to_vec(&hello).unwrap().into()))
                    .await;
                crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap().unwrap();
                // (the appends wait in the log's sync, held on a thread of its own)
                let (go, gone) = std::sync::mpsc::channel::<()>();
                let (held, holding) = std::sync::mpsc::channel();
                let holder = std::thread::spawn(move || {
                    let _g = hold.lock().unwrap();
                    held.send(()).unwrap();
                    let _ = gone.recv();
                });
                holding.recv().unwrap();
                let log = LogId {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch: 1,
                };
                let mut want = 0;
                for seq in 0..taken {
                    let b = Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
                    let body = encode_append(1, &b);
                    want += 13 + body.len();
                    send(Frame::new(Kind::Append, 10 + seq, body)).await;
                }
                for _ in 0..2000 {
                    if node.admitted_bytes().0 == want {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                prop_assert_eq!(node.admitted_bytes().0, want, "taken, all of them");
                let drained = tokio::spawn({
                    let node = node.clone();
                    async move { node.drain().await }
                });
                // (a connection after the drain began is refused: the listener is gone)
                let mut refused = false;
                for _ in 0..100 {
                    if tokio::net::TcpStream::connect(addr).await.is_err() {
                        refused = true;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                prop_assert!(refused, "a connection was taken while the node drained");
                prop_assert!(!drained.is_finished(), "drained with requests in flight");
                // (a request sent once the drain began is not taken: never answered)
                let late = Batch::encode(&log, taken, &[(taken, &b"x"[..])]).unwrap();
                send(Frame::new(Kind::Append, 10 + taken, encode_append(1, &late))).await;
                go.send(()).unwrap();
                holder.join().unwrap();
                let mut answered = std::collections::BTreeSet::new();
                for _ in 0..taken {
                    let f = crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap().unwrap();
                    prop_assert!(Ack::decode(f.body).unwrap().is_success());
                    answered.insert(f.req_id);
                }
                prop_assert_eq!(answered, (10..10 + taken).collect::<std::collections::BTreeSet<_>>());
                // (and the connection ends there, at the end of a frame: not reset)
                let after = crate::rpc::read_frame(&mut cr, &mut buf).await;
                prop_assert!(matches!(after, Ok(None)), "{:?}", after);
                let ended = tokio::time::timeout(Duration::from_secs(10), drained).await;
                prop_assert!(ended.is_ok(), "the drain did not end with its connections");
                Ok(())
            })?;
        }
    }

    /// Why: a socket closed with bytes it has not read is reset, and the reset throws away
    /// what it had not yet sent: a client that sent a frame once the drain began, and reads
    /// its answer only after (its socket's window smaller than the answer), lost the end of an
    /// answer the node wrote.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_that_reads_its_answer_after_the_drain_gets_it_whole() {
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.target_copies = 1;
        let (free, addr) = crate::test_util::reserve();
        let (free_metrics, metrics) = crate::test_util::reserve();
        (c.listen_tcp, c.listen_metrics) = (Some(addr), Some(metrics));
        let node = Node::start(c).await.unwrap();
        drop((free, free_metrics));
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        // (an answer larger than the client's window, smaller than the node's buffer)
        let b = Batch::encode(&log, 0, &[(0, &[7; 12 << 10][..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let s = tokio::net::TcpSocket::new_v4().unwrap();
        s.set_recv_buffer_size(4 << 10).unwrap();
        let (mut cr, mut cw) = s.connect(addr).await.unwrap().into_split();
        let mut send = async |f: Frame| {
            let mut out = BytesMut::new();
            f.encode_into(&mut out);
            tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
                .await
                .unwrap();
        };
        let hello = Hello {
            token: "tok".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        send(Frame::new(
            Kind::Hello,
            1,
            serde_json::to_vec(&hello).unwrap().into(),
        ))
        .await;
        let mut buf = BytesMut::new();
        crate::rpc::read_frame(&mut cr, &mut buf)
            .await
            .unwrap()
            .unwrap();
        let read = Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let read = || Bytes::from(serde_json::to_vec(&read).unwrap());
        send(Frame::new(Kind::Control, 2, read())).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let drained = tokio::spawn({
            let node = node.clone();
            async move { node.drain().await }
        });
        while tokio::net::TcpStream::connect(addr).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // (a frame once the drain began: not taken)
        send(Frame::new(Kind::Control, 3, read())).await;
        let synced = tokio::time::timeout(Duration::from_secs(10), drained)
            .await
            .expect("drained")
            .unwrap();
        assert!(synced.is_ok(), "{synced:?}");
        // (the metrics port closes with the rest)
        assert!(tokio::net::TcpStream::connect(metrics).await.is_err());
        let f = crate::rpc::read_frame(&mut cr, &mut buf).await;
        let f = f.expect("the answer, whole").expect("an answer");
        assert_eq!((f.kind, f.req_id), (Kind::Batches, 2));
        let after = crate::rpc::read_frame(&mut cr, &mut buf).await;
        assert!(matches!(after, Ok(None)), "{after:?}");
    }

    /// Why: the drain's last step syncs the log, so that what write caching acknowledged is on
    /// the node's disk too; a sync that fails is a storage fault (the node exits 70 and
    /// recovers), not a clean stop.
    #[tokio::test]
    async fn a_drain_whose_log_does_not_sync_says_so() {
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.target_copies = 1;
        c.storage_failpoints.fail_data_sync_after = Some(0);
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
        assert!(!node.append(1, b).await.is_success(), "its sync failed");
        assert!(node.drain().await.is_err());
    }
}
