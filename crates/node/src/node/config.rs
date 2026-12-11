//! The node's config (`NodeConfig`, `TokenConfig`, `StreamConfig`), its defaults and the memory plan, and the edition's rules.

use super::*;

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
    /// How long a client of the native port (`listen_tcp`) may take none of its answers'
    /// bytes, the socket's buffers full, before the node drops its connection
    /// (`stalled::Stalled`): one that reads nothing gives back what its answers hold. A
    /// connection with nothing to write (an idle feed) is kept, and so is a slow reader; a
    /// consumer that pauses its feed this long is dropped, and reopens it from its cursor
    /// (default 5 minutes).
    #[serde(default = "write_timeout_ms")]
    pub write_timeout_ms: u64,
    /// Connections the native port serves at once: past it a new one is closed at once. A
    /// peer's connection gives its place back once its hello says it is one, so the bound is
    /// the clients'. The metrics port has its own (`METRICS_CONNS`).
    #[serde(default = "max_conns")]
    pub max_conns: usize,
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
    /// At most this many dedup ids across every stream: past it every stream's window
    /// shortens (its oldest quarter goes), as one stream's does at `dedup_max_entries`. Unset:
    /// an eighth of the cgroup's memory limit at ~28 bytes an id (the memory plan,
    /// docs/MEMORY.md), or 32,000,000 (~900 MB) without one.
    #[serde(default = "dedup_max_total_entries")]
    pub dedup_max_total_entries: usize,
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
    /// The most writer logs one stream may hold that a client's append opens on this node
    /// (`LocalNode::logs_full`, docs/MEMORY.md finding 8): an append that would open one more is
    /// refused (`Rejected`), before any side effect. A log the stream holds, a retry of a batch
    /// stored, a peer's copy and repair are never refused, so nothing acknowledged is dropped,
    /// and a log that holds nothing any more leaves the count. A stream in RAM is whole or not
    /// at all, so this bounds what one stream costs. Limitation: the count is this node's; copies
    /// of logs other nodes accepted are not refused, so a node may hold up to the cap from each.
    #[serde(default = "max_writer_logs_per_stream")]
    pub max_writer_logs_per_stream: u64,
    /// The most bytes of keys and newest values one compacted stream's map may hold
    /// (`LocalNode::compacted_full`, docs/MEMORY.md finding 10): a client's put that would grow
    /// the map past it is refused (`Rejected`), before any side effect, and logged. A put that
    /// does not grow it, a retry, a peer's copy and repair are never refused, so a map already
    /// past it (from before the cap, or a copy's) still serves, and only shrinks or holds. The
    /// map is in RAM whole, and its snapshot is encoded whole beside it every retention pass:
    /// at the default, 64 MiB of keys and values, about 140 MiB a stream at its peak (the map,
    /// about 100 B more a key, and the snapshot's 64 MiB). Limitation: a value pins the batch it
    /// came in, which this does not count (up to `MAX_BATCH_BYTES` a batch).
    #[serde(default = "compacted_stream_bytes_max")]
    pub compacted_stream_bytes_max: u64,
    /// The most batches a live feed holds behind gaps in its writer logs (the sequences of
    /// batches that landed before their predecessor, 16 bytes each: docs/MEMORY.md finding 9).
    /// Past it the feed ends with an error, logged; its client opens it again from its cursor,
    /// so nothing is lost, and a writer that never fills its gap costs a feed at most this.
    #[serde(default = "max_held_batches_per_feed")]
    pub max_held_batches_per_feed: u64,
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
    /// peers' replication has as much again, and an Enterprise node's copies that go on after
    /// their append's ack as much again (`Node::tail`). Past it a connection is not read until there is
    /// room, so its sender waits (docs/MEMORY.md).
    #[serde(default = "inflight_bytes")]
    pub inflight_bytes: usize,
    /// The write gate (`crate::gate`; docs/ARCHITECTURE.md, "The write gate"): while the data
    /// directory's volume has less than this free, less what writes admitted and not yet
    /// written will take, the node refuses clients' appends and peers' fresh replicates with
    /// the answer a client retries (`Unknown`, no copy); repair and hand-offs wait under half
    /// of it; retention and deletes always run, and free what reopens it. Unset: two segments
    /// (`segment_size`), what a roll that finds no spare ready, its seal's index and the
    /// checkpoints take. 0: no gate, and a full disk is fatal (the node exits, status 70).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_reserve_bytes: Option<u64>,
    /// The gate's memory half: while the memory available (the cgroup's limit less what the
    /// node holds resident; with no limit the machine's `MemAvailable`) is under this, clients'
    /// appends and fresh replicates are refused as above. Unset: a tenth of the cgroup's
    /// limit, none without one. 0: no memory gate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_reserve_bytes: Option<u64>,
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
    /// For tests: the node's checkpoint (the commit of its summary database) waits for this lock
    /// first, so a test that holds it holds that commit as a slow disk would.
    #[serde(skip)]
    pub hold_checkpoint: Option<Arc<std::sync::Mutex<()>>>,
    /// For tests: every commit of the control plane's log (`icecore-cluster`'s consensus) waits
    /// for this lock first, so a test that holds it holds the control plane as a slow disk would.
    #[serde(skip)]
    pub hold_control_commit: Option<Arc<std::sync::Mutex<()>>>,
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
pub(super) fn unbounded(ratio: f64) -> bool {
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
    /// A node's config file: one that does not say how many copies takes the lesser of three
    /// and its nodes (`copies_of`), whatever this build's features (a workspace build unifies
    /// icecore-cluster's `enterprise` into this crate, and the Community binary with it).
    pub fn parse(bytes: &[u8]) -> Result<NodeConfig> {
        let mut v: serde_json::Value = serde_json::from_slice(bytes)?;
        #[cfg(not(feature = "export"))]
        anyhow::ensure!(
            v.get("export").is_none(),
            "export: this build has no Parquet export (the `export` feature)"
        );
        archive_read_as_object_store(&mut v)?;
        packs_gone(&v)?;
        let nodes = 1 + v
            .get("peers")
            .and_then(|p| p.as_array())
            .map_or(0, Vec::len);
        if let Some(m) = v.as_object_mut() {
            m.entry("target_copies").or_insert(copies_of(nodes).into());
        }
        let cfg: NodeConfig = serde_json::from_value(v)?;
        warn_unbounded(&cfg.tokens);
        Ok(cfg)
    }

    /// The write gate's disk reserve: `disk_reserve_bytes`, or two segments.
    pub fn disk_reserve(&self) -> u64 {
        (self.disk_reserve_bytes).unwrap_or(self.segment_size.saturating_mul(2))
    }

    /// The write gate's memory reserve: `memory_reserve_bytes`, or a tenth of the cgroup's
    /// limit (none without one).
    pub fn memory_reserve(&self) -> u64 {
        (self.memory_reserve_bytes).unwrap_or_else(|| tenth_of(crate::gate::cgroup_limit()))
    }

    /// The config as `init` writes it: without the budgets the memory plan sizes (`PLANNED`),
    /// which the node's start sizes in the cgroup it runs in, not `init`'s.
    pub fn as_written(&self) -> serde_json::Value {
        let mut v = serde_json::to_value(self).expect("a config is JSON");
        if let Some(m) = v.as_object_mut() {
            PLANNED.iter().for_each(|k| _ = m.remove(*k));
        }
        v
    }

    /// The memory plan at the start (docs/MEMORY.md): under a cgroup limit, what the budgets
    /// come to, and a warning if they add up to more than the limit.
    pub(super) fn say_plan(&self) {
        self.say_plan_at(crate::gate::cgroup_limit())
    }

    pub(super) fn say_plan_at(&self, limit: Option<u64>) {
        let (said, over) = self.plan_said(limit);
        match over {
            true => tracing::warn!("{said}"),
            false => tracing::info!("{said}"),
        }
    }

    /// `say_plan`'s line under `limit`, and whether the budgets pass it.
    pub(super) fn plan_said(&self, limit: Option<u64>) -> (String, bool) {
        let Some(limit) = limit else {
            return (
                "memory plan: no cgroup memory limit, the fixed budgets".into(),
                false,
            );
        };
        let dedup = (self.dedup_window_ms)
            .map_or(0, |_| self.dedup_max_total_entries as u64 * DEDUP_ID_BYTES);
        let parts = [
            self.tail_cache_bytes as u64,
            3 * self.inflight_bytes as u64,
            self.hot_streams_bytes,
            self.summary_cache_bytes,
            dedup,
            self.memory_reserve(),
        ];
        let sum: u64 = parts.iter().sum();
        let [tail, flight, hot, summaries, ids, reserve] = parts.map(|b| b >> 20);
        let said = format!(
            "memory plan: limit {} MiB; tail cache {tail}, requests in flight {flight} (clients, \
             peers, copies after an ack), streams in RAM {hot}, summaries {summaries}, dedup ids {ids}, write gate \
             reserve {reserve}: {} MiB in all",
            limit >> 20,
            sum >> 20,
        );
        (said, sum > limit)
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
            write_timeout_ms: write_timeout_ms(),
            max_conns: max_conns(),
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
            max_writer_logs_per_stream: max_writer_logs_per_stream(),
            compacted_stream_bytes_max: compacted_stream_bytes_max(),
            max_held_batches_per_feed: max_held_batches_per_feed(),
            control: false,
            audit: false,
            replace_after_ms: None,
            control_heartbeat_ms: control_heartbeat_ms(),
            control_election_ms: control_election_ms(),
            require_encrypted_volume: false,
            summary_cache_bytes: summary_cache_bytes(),
            dedup_max_entries: dedup_max_entries(),
            dedup_max_total_entries: dedup_max_total_entries(),
            gap_held_ms: gap_held_ms(),
            tail_cache_bytes: tail_cache_bytes(),
            recovery_progress_ms: recovery_progress_ms(),
            inflight_bytes: inflight_bytes(),
            disk_reserve_bytes: None,
            memory_reserve_bytes: None,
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
            hold_checkpoint: None,
            hold_control_commit: None,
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

    /// The WAL's commit delay (`commit_delay_us`, `commit_siblings`).
    pub fn commit_delay(&self) -> crate::wal::Delay {
        crate::wal::Delay {
            wait: Duration::from_micros(self.commit_delay_us),
            siblings: self.commit_siblings,
        }
    }

    pub fn storage(&self) -> icecore_storage::Config {
        let mut c = icecore_storage::Config::new(self.data_dir.join("log"));
        c.segment_size = self.segment_size;
        c.tail_cache_bytes = self.tail_cache_bytes;
        c.flush_delay_ms = self.flush_delay_ms;
        c.flush_bytes = self.flush_bytes;
        c.fallocate_spares = self.fallocate_spares.unwrap_or(self.flush_delay_ms > 0);
        c.failpoints = self.storage_failpoints.clone();
        c
    }

    /// Logs how far `rec` is every `recovery_progress_ms` (0: never), until what it returns is
    /// dropped.
    pub(super) fn report(&self, rec: &Arc<Recovery>) -> std::sync::mpsc::Sender<()> {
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
    8 << 20 // node-wide shared WAL (256 KiB per-partition caps a node WAL at ~128 MB/s)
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

pub(super) fn allows_need<'p>(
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

/// The memory plan (docs/MEMORY.md, "The memory plan"): with a cgroup memory limit, a budget the
/// config leaves unset is a part of it (`1 / part`), at most its fixed default (a big limit
/// raised a tail cache to 854 MiB a node, and the node's CPU a message 8% under the perf gate);
/// without one, its fixed default.
fn plan(part: u64, fixed: u64) -> u64 {
    plan_of(crate::gate::cgroup_limit(), part, fixed)
}

/// The write gate's memory reserve under `limit`: a tenth of it, none without one.
pub(super) fn tenth_of(limit: Option<u64>) -> u64 {
    limit.map_or(0, |l| l / 10)
}

pub(super) fn plan_of(limit: Option<u64>, part: u64, fixed: u64) -> u64 {
    limit.map_or(fixed, |l| (l / part).min(fixed))
}

/// The budgets the memory plan sizes when the config leaves them unset.
pub(super) const PLANNED: [&str; 3] = [
    "tail_cache_bytes",
    "inflight_bytes",
    "dedup_max_total_entries",
];

/// What a dedup id costs where its stream is accepted, about (docs/MEMORY.md).
pub(super) const DEDUP_ID_BYTES: u64 = 28;

pub(super) fn dedup_max_total_entries() -> usize {
    (plan(8, 32_000_000 * DEDUP_ID_BYTES) / DEDUP_ID_BYTES) as usize
}

fn dormant_after_ms() -> u64 {
    600_000
}

fn hot_streams_bytes() -> u64 {
    256 << 20
}

fn max_writer_logs_per_stream() -> u64 {
    1_000_000
}

fn compacted_stream_bytes_max() -> u64 {
    64 << 20
}

fn max_held_batches_per_feed() -> u64 {
    65_536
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

pub(super) fn inflight_bytes() -> usize {
    plan(16, 256 << 20) as usize
}

fn gap_held_ms() -> u64 {
    300_000
}

pub(super) fn tail_cache_bytes() -> usize {
    plan(16, 64 << 20) as usize
}

/// Three copies, or fewer where there are fewer nodes: a node with no peers holds the only one.
pub fn copies_of(nodes: usize) -> u8 {
    nodes.min(3) as u8
}

/// This build's: a config read by serde alone, `NodeConfig::single` (a convenience of tests and
/// the dev gateway: a binary reads its file with `NodeConfig::parse`, which counts the nodes).
fn copies() -> u8 {
    if cfg!(feature = "enterprise") { 3 } else { 1 }
}

/// What a node on its own refuses (`cluster` false: the one-node binary; the design notes,
/// "Clustering in Core"): a config that needs more than one node or the control plane, write
/// caching (with one copy a power cut loses what it acknowledged: lostwrites.feature), and a
/// data directory a cluster kept, before the node writes anything there. Static scoped tokens
/// are Core's, one node's too.
pub fn edition(cfg: &NodeConfig, cluster: bool) -> Result<()> {
    if cluster {
        return Ok(());
    }
    let copies = (cfg.streams.iter()).find(|(_, c)| c.copies.is_some_and(|n| n > 1));
    let asked = [
        (!cfg.peers.is_empty()).then(|| format!("peers ({} given)", cfg.peers.len())),
        (cfg.target_copies > 1).then(|| format!("target_copies = {}", cfg.target_copies)),
        copies.map(|(k, c)| format!("streams.{k}.copies = {}", c.copies.unwrap())),
        cfg.control.then(|| "control = true".into()),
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
        return Err(one_node(what));
    }
    for kept in ["control", "placement.json"] {
        let p = cfg.data_dir.join(kept);
        anyhow::ensure!(
            !p.exists(),
            "{} is a cluster's (its control plane or placement): {ONE_NODE}",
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

/// What a Community `icecore-node` refuses on its command line, before it writes: `init --nodes`
/// for more than one node (a cluster is `icecore-node`'s), and `restore --tenant`, a tenants'
/// feature (Enterprise's, and a node without tenants has none whichever binary).
pub fn edition_command(nodes: u32, tenant: bool, cluster: bool) -> Result<()> {
    match () {
        _ if nodes > 1 && !cluster => Err(one_node(format!("--nodes {nodes}"))),
        _ if tenant && !cluster => Err(needs_enterprise("--tenant")),
        _ => Ok(()),
    }
}

/// What a Community node refuses to serve (`enterprise` false; the design notes, step G):
/// a request only a cluster or its tenants make, answered by saying so. A request of the frame
/// `kind`, or the control request `c` once it is parsed. (`Scope` is answered: no key is taken,
/// which a gateway tells its client as a bad key.)
pub fn edition_serves(kind: Kind, c: Option<&Control>, cluster: bool) -> Result<()> {
    if cluster {
        return Ok(());
    }
    match (kind_edition(kind), c.map(control_edition)) {
        (Edition::Cluster(what), _) | (_, Some(Edition::Cluster(what))) => Err(one_node(what)),
        (Edition::Enterprise(what), _) | (_, Some(Edition::Enterprise(what))) => {
            Err(needs_enterprise(what))
        }
        _ => Ok(()),
    }
}
