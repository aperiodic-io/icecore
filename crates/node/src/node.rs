//! The local node (`LocalNode`): accepts appends for *any* writer log and stores them in its
//! group-commit WAL; a cluster (`icecore-cluster`'s `Node`, through `ext::Ext`) replicates them
//! directly to peers in other failure domains and acknowledges once `copies` distinct
//! domains hold a durable copy.
//!
//! There is no leader and no per-partition consensus on the data path:
//! every writer log has exactly one writer, so the order inside a log is fixed
//! by the writer's sequence numbers, and logs never have to be ordered relative
//! to each other at write time. Readers merge logs by event time.

mod config;
#[cfg(feature = "agents")]
mod extents;
pub use config::*;
mod start;
pub use start::*;
mod append;
mod delete;
mod feed;
mod feeds;
pub use feeds::Feeds;
mod listen;
mod metrics;
mod ownership;
mod read;
mod repair;
mod retention;
mod rpc;
mod status;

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

/// What serves a request: any node, one of a cluster (a node on its own refuses it: docs
/// "Clustering in Core"), or a tenants' one (Enterprise), with what the request is for (what a
/// refusal says).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Edition {
    Community,
    Cluster(&'static str),
    Enterprise(&'static str),
}

/// What a binary that runs one node says of a cluster's setting or request.
pub const ONE_NODE: &str =
    "this binary runs one node; for a cluster run icecore-node (Core), see /editions/ in the docs";

/// Why a node on its own refuses `what` of a cluster (`config::edition`, `edition_serves`).
pub fn one_node(what: impl std::fmt::Display) -> anyhow::Error {
    anyhow::anyhow!("{what}: {ONE_NODE}")
}

/// Why a node without tenants refuses `what` of the tenants' (Enterprise edition's).
pub fn needs_enterprise(what: impl std::fmt::Display) -> anyhow::Error {
    anyhow::anyhow!("{what} needs the Enterprise edition (tenants)")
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
            Edition::Cluster("a peer's replicate")
        }
        Kind::Raft => Edition::Cluster("a message of the control plane"),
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
        | Kind::Owner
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
            Edition::Cluster("repair between nodes")
        }
        Control::Placement | Control::Place { .. } => {
            Edition::Cluster("the cluster's placement")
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

/// Five minutes, ten times the gateway's HTTP door's: an SDK feed (`tail`, `subscribe_many`)
/// stops reading while its app works on a batch, and one cut short can miss what comes
/// meanwhile (`subscribe_many` has no position).
fn write_timeout_ms() -> u64 {
    300_000
}

/// As the gateway's frames door's (`icecore_gateway::frames::MAX_CONNS`).
fn max_conns() -> usize {
    16_384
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

/// The hooks a cluster adds (`ext::Ext`): the one way the local node reaches the cluster, which
/// reaches it back through `Node::local` alone (the design notes §6.3). Called on
/// the `dyn Ext` alone.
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
        /// Why the node is not ready (`/health` answers 503 with it, `/live` does not): the
        /// cluster's control plane stopped for good on this node.
        fn unready(&self) -> Option<&'static str> {
            None
        }
        /// The class a stream the config does not name is kept by: its tenant's (under the
        /// key `<tenant>/*`, which `LocalNode::class` makes: an append reads no key).
        fn class(&self, stream: &str) -> Option<StreamConfig>;
        /// Whether the stream's requests wait for the node's first copy of the tenants' classes.
        fn class_unknown(&self, stream: &str) -> bool;
        /// Whether a request of `ident` for the stream goes to one of the stream's nodes.
        fn passes_on(&self, ident: Ident, stream: &str) -> bool;
        /// Whether the node is new to the stream since it last settled (Placement rule
        /// `gained_unheard`): its read answer with nothing past the cursor says nothing.
        fn unsettled(&self, _stream: &str) -> bool {
            false
        }
        /// Asks the peers' lists once the node started (Placement rule `restart_looks`):
        /// whether a majority of its list answered.
        fn look(self: Arc<Self>) -> BoxFuture<'static, bool> {
            Box::pin(async { true })
        }
        /// Whether peer `peer` is one of the stream's nodes.
        fn peer_holds(&self, peer: u32, stream: &str) -> bool;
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
        /// The cluster's nodes by its list, this one among them: those an owner on this node
        /// asks (`owner::Mesh`).
        fn members(&self) -> Vec<u32>;
        /// Peer `id`'s answer to an owner's request `c` (`owner::Mesh::call`): a
        /// `Control::Own` with its batch in binary to a peer that speaks `OWNER_PROTOCOL`
        /// (`OwnerReq::Peer`), else in JSON. An error that is `NotSent`: the peer could not be
        /// dialled, and was sent nothing.
        fn peer_owner(self: Arc<Self>, id: u32, c: Control) -> BoxFuture<'static, Result<Frame>>;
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
    /// What an idle limit saves up, and the longest a request waits (past it, refused).
    burst_ns: u64,
    max_wait_ns: u64,
}

impl Limiter {
    /// A tenant's: a second's burst, half a second's wait at most.
    pub fn new(bytes_per_s: u64) -> Limiter {
        Limiter {
            paid: parking_lot::Mutex::new((bytes_per_s, 0)),
            burst_ns: LIMIT_BURST_NS,
            max_wait_ns: LIMIT_MAX_WAIT_NS,
        }
    }

    /// The uploads' (`ObjectStoreConfig::upload_bytes_per_sec`): `burst` bytes saved up while
    /// idle, and no request refused, however long it waits.
    pub fn with(bytes_per_s: u64, burst: u64) -> Limiter {
        let rate = bytes_per_s.max(1) as u128;
        Limiter {
            paid: parking_lot::Mutex::new((bytes_per_s, 0)),
            burst_ns: (burst as u128 * 1_000_000_000 / rate).min(u64::MAX as u128) as u64,
            max_wait_ns: u64::MAX,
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
        let start = paid.1.max(now_ns.saturating_sub(self.burst_ns));
        let wait = start.saturating_sub(now_ns);
        if wait > self.max_wait_ns {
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
    /// The admin reads under way (`ADMIN_READS`): `Control::Status` and `/metrics`, which walk
    /// every stream under the store's lock, each on a blocking thread. A client that floods
    /// them holds these, not the workers and blocking threads the data reads take.
    pub admin: Arc<Semaphore>,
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
    pub compact: parking_lot::Mutex<HashMap<String, Compact>>,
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
    /// The times a live feed found nothing to read and waited (`many_feed`, and `cursor_feed`
    /// caught up on its ring), for a test that writes once one is idle.
    feed_idles: AtomicU64,
    /// What the rewrite for a delete copies a pass, at most (`DOOM_PASS_BYTES`), and the
    /// volume's free bytes as it sees them (`u64::MAX`: what `statvfs` says): tests set less.
    pub doom_pass: AtomicU64,
    pub free_seen: AtomicU64,
    /// Held by `look`: a look that read the volume before a test set `free_seen` stores before
    /// the test's own look reads it again, never after (CI's slower runner showed the relief
    /// loop's stale look overwrite a test's).
    looking: parking_lot::Mutex<()>,
    /// The write gate (`crate::gate`, `disk_reserve_bytes`, `memory_reserve_bytes`).
    pub gate: crate::gate::Gate,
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
    /// Whether the node serves a cluster's requests (`edition_serves`): false for the binary that
    /// runs one node.
    pub cluster: bool,
    /// The node's copies of its owned streams (`owned`), and how far it last found each held
    /// its log (`held_copy`). Limitation: an entry a stream owned since the node started; drop
    /// a stream's when it leaves RAM if many owned streams go idle.
    pub owned: Arc<crate::owned::Copies>,
    held: parking_lot::Mutex<HashMap<String, (crate::owned::Copy, u64)>>,
    /// Per owned stream, the log its owner last wrote with and what it said was acknowledged
    /// of it (`Control::Own`'s `acked`): readers read that far (F1-1, `owner_end`). The newest
    /// mark, in RAM; the copy's record has it as of the owner's last tell (`mark_of`).
    committed: parking_lot::Mutex<HashMap<String, Committed>>,
    /// Batches this node holds whose identity a peer holds other bytes under, until a majority
    /// settles which (the Replication model's `contested_hidden`, crates/models/src/mesh_a.rs):
    /// per log, each one's first sequence and identity. Readers stop at a log's first
    /// (`owner_ends`). Limitation: in RAM, so a restart serves them again; a per-log content
    /// digest in repair would find them (`repair_compares`, spec/README.md).
    /// Each entry also says whether readers are kept from it (`hidden`: its node learned of
    /// the conflict from a peer's answer; a replica that answered Conflict only settles it,
    /// `settle_due`).
    contested: parking_lot::Mutex<HashMap<LogId, Contested>>,
    /// How many of `contested`'s entries are hidden, changed under its lock: 0, the normal
    /// state, lets a read skip the lock (`hidden_end`, `owner_ends`).
    hidden: AtomicUsize,
    /// The owners of owned streams this node runs for clients (`Kind::Owner`, `owner`).
    pub owners: crate::owner::Owners,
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

    /// The nodes an owner on this node asks (`owner::Mesh`): the cluster's, or this one alone.
    pub(crate) fn members(&self) -> Vec<u32> {
        self.ext()
            .map_or_else(|| vec![self.cfg.id], |x| x.members())
    }

    /// Node `id`'s answer to an owner's request (`owner::Mesh::call`): this node's own, as a
    /// peer's request is answered, or a peer's.
    pub(crate) async fn owner_call(self: &Arc<Self>, id: u32, c: Control) -> Result<Frame> {
        if id == self.cfg.id {
            return self
                .serve_control(c, 0, Ident::Peer(id, self.incarnation))
                .await;
        }
        // (no peers: nothing was sent)
        let x = (self.ext()).ok_or_else(|| {
            icecore_wire::client::NotSent(anyhow::anyhow!("this node has no peers"))
        })?;
        x.peer_owner(id, c).await
    }

    /// What a reader of this node reads (`c`, a read: a fork's, `owner::fork`).
    #[cfg(feature = "agents")]
    pub(crate) async fn owner_read(self: &Arc<Self>, c: Control) -> Result<Frame> {
        self.serve_control(c, 0, Ident::Client).await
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
pub async fn open_wal(
    cfg: icecore_storage::Config,
    delay: crate::wal::Delay,
    patience: Duration,
) -> Result<Wal> {
    let until = crate::clock::tokio_now() + patience;
    loop {
        match Wal::open_with(cfg.clone(), delay) {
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

/// The format of a `__positions` record's payload that says its generation (the Resume model's
/// rule A, crates/models/src/consumers.rs `MC_resume_max_merge` and `ResumeLogs`' `LogFloor`).
/// Format 0, the cursor's entries alone (a node or a client before it), reads as generation 0;
/// another format is refused.
pub const POSITION_FORMAT: u8 = 1;

/// A position's record, format 1: the group's generation (a rewind raises it) and its cursor's
/// (writer, epoch, seq).
#[derive(Serialize, Deserialize)]
struct Ranked {
    v: u8,
    generation: u64,
    cursor: Vec<(String, u64, u64)>,
}

pub use icecore_wire::cursor::Position;

pub fn encode_position(generation: u64, cursor: &[(String, u64, u64)]) -> Vec<u8> {
    let r = Ranked {
        v: POSITION_FORMAT,
        generation,
        cursor: cursor.to_vec(),
    };
    serde_json::to_vec(&r).expect("a position encodes")
}

/// A position record's `Position`, of format 1. One of format 0 (a bare cursor, written by a
/// node or a client before rule A) is refused, naming it: until 1.0 a node reads the
/// formats of its release and the one before alone.
pub fn decode_position(p: &[u8]) -> Result<Position> {
    anyhow::ensure!(
        serde_json::from_slice::<Vec<(String, u64, u64)>>(p).is_err(),
        "a position of format 0 (a cursor alone, before an earlier change): this node reads format \
         {POSITION_FORMAT}; commit the group's position again through a node of this release"
    );
    let r: Ranked = serde_json::from_slice(p)?;
    anyhow::ensure!(
        r.v == POSITION_FORMAT,
        "a position of format {}, not {POSITION_FORMAT}",
        r.v
    );
    Ok((r.generation, r.cursor))
}

/// Where an event stands in read order: (event time, writer, epoch, seq).
pub type Order = (u64, String, u64, u64);

/// A log's contested batches (`LocalNode::contest`): first sequence -> (identity, hidden).
type Contested = BTreeMap<u64, (u64, bool)>;

/// A compacted stream: key -> (its newest event's place in read order, LSN here, payload).
/// The newest is the last in read order, not the last logged here: replication and repair bring
/// batches to each node in its own order, and every node must pick the same value (crates/models/src/consumers.rs).
pub type Compacted = BTreeMap<Vec<u8>, (Order, u64, Bytes)>;

/// A compacted stream's map and the bytes of its keys and values, kept as it changes
/// (`compacted_stream_bytes_max`): read through `Deref`, changed only by `apply` and
/// `retain`, so the count never misses a change.
#[derive(Default)]
pub struct Compact {
    map: Compacted,
    bytes: u64,
}

impl Compact {
    pub fn new(map: Compacted) -> Compact {
        let bytes = map.iter().map(|(k, (.., p))| size(k, p)).sum();
        Compact { map, bytes }
    }

    /// The bytes of its keys and newest values.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// What a client's batch would add to `bytes` if it were applied as it is written, each
    /// put taking its key's place (0 if it does not grow the map). Limitation: an event older
    /// than its key's (by read order) is counted as if it took the place, a few bytes high.
    pub fn growth(&self, kvs: &[Keyed]) -> u64 {
        let mut now: HashMap<&[u8], u64> = HashMap::new();
        let mut grown = 0i64;
        for (_, _, k, p) in kvs {
            let was = now
                .get(k.as_slice())
                .copied()
                .or_else(|| self.map.get(k).map(|(.., v)| size(k, v)))
                .unwrap_or(0);
            let is = size(k, p);
            grown += is as i64 - was as i64;
            now.insert(k, is);
        }
        grown.max(0) as u64
    }

    fn insert(&mut self, k: Vec<u8>, v: (Order, u64, Bytes)) {
        let is = size(&k, &v.2);
        if let Some((.., old)) = self.map.insert(k.clone(), v) {
            self.bytes -= size(&k, &old);
        }
        self.bytes += is;
    }

    /// Empties it (a stream given up).
    pub fn clear(&mut self) {
        *self = Compact::default();
    }

    /// `BTreeMap::retain`, the bytes counted again.
    pub fn retain(&mut self, f: impl FnMut(&Vec<u8>, &mut (Order, u64, Bytes)) -> bool) {
        self.map.retain(f);
        *self = Compact::new(std::mem::take(&mut self.map));
    }
}

impl std::ops::Deref for Compact {
    type Target = Compacted;
    fn deref(&self) -> &Compacted {
        &self.map
    }
}

fn size(k: &[u8], v: &[u8]) -> u64 {
    (k.len() + v.len()) as u64
}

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

/// Each of `names`' snapshots (empty where none was written), from `db` (streams.redb 12), with
/// the file a node before kept each in (`snapshot_path`, PCS2) carried into it first, once
/// (`Db::carry`). A file that does not read or decode is refused, and kept: once retention
/// dropped the segments of a key, it is the only copy of its newest value.
pub(crate) fn load_snapshots<'a>(
    db: &crate::summary::Db,
    dir: &std::path::Path,
    names: impl Iterator<Item = &'a str>,
) -> Result<HashMap<String, Compacted>> {
    let mut out = HashMap::new();
    for name in names {
        let p = snapshot_path(dir, name);
        if p.try_exists()? {
            let b = std::fs::read(&p).with_context(|| format!("{}", p.display()))?;
            decode_snapshot(&b).with_context(|| format!("{}", p.display()))?;
            db.carry_snapshot(&p, name, &b)?;
        }
        let m = match db.snapshot(name)? {
            Some(b) => decode_snapshot(&b)
                .with_context(|| format!("streams.redb: stream {name:?}'s snapshot"))?,
            None => Compacted::new(),
        };
        out.insert(name.to_string(), m);
    }
    Ok(out)
}

fn snapshot_path(dir: &std::path::Path, stream: &str) -> PathBuf {
    dir.join("compact")
        .join(format!("{}.snap", hex_encode(stream.as_bytes())))
}

/// The digests of a batch's keyed events, with their positions, by this node's secret
/// (`dedup::stream_seed`).
pub fn digests(batch: &Batch) -> Vec<(usize, u64)> {
    let seed = dedup::stream_seed(&batch.id.log.stream);
    batch
        .keys()
        .enumerate()
        .filter_map(|(i, k)| Some((i, dedup::digest(seed, k?))))
        .collect()
}

/// Applies a durable batch at `lsn` to a compacted stream's newest values (by read order).
fn apply_compacted(m: &mut Compact, batch: &Batch, lsn: u64) {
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
    let positions = log.stream == POSITIONS;
    for (seq, time, k, p) in kvs {
        let order = (time, log.writer.clone(), log.epoch, seq);
        // (a position's records by rule A: their join, under the newest order and LSN; one that
        // does not read is logged and left out)
        if positions && let Some((o, at, old)) = m.get(&k) {
            let joined = match (decode_position(old), decode_position(&p)) {
                (Ok(a), Ok(b)) => icecore_wire::cursor::join_positions(a, b),
                (Ok(a), Err(e)) | (Err(e), Ok(a)) => {
                    tracing::error!("{POSITIONS}: a record that does not read: {e:#}");
                    a
                }
                (Err(e), Err(_)) => {
                    tracing::error!("{POSITIONS}: a record that does not read: {e:#}");
                    continue;
                }
            };
            let p = Bytes::from(encode_position(joined.0, &joined.1));
            let v = (o.clone().max(order), (*at).max(lsn), p);
            m.insert(k, v);
            continue;
        }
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
/// - Naming an identity other than its own (finding 11): every node would take it for a retry
///   of the batch of that identity, or a conflict with it. A client's identity is 0 (parsed as
///   its own, `batch_ident`); another is the dedup's rewrite of a stored batch, a node's.
/// - A compressed block that does not decompress to its length (finding 12): parsing does not
///   look, and one stored would be acknowledged and never read.
///
/// Limitation: a client's compressed batch is decompressed once more here; a check in
/// `Batch::parse` if the copy shows in the perf gate.
pub fn client_refuses(ident: Ident, batch: &Bytes) -> Option<(u64, &'static str)> {
    if matches!(ident, Ident::Peer(..)) {
        return None;
    }
    let b = Batch::parse(batch.clone()).ok()?;
    let why = if b.id.log.epoch == u64::MAX {
        "its writer's epoch is the last (u64::MAX), which no delete reaches"
    } else if b.names_another() {
        "its identity names another batch"
    } else if b.readable().is_err() {
        "its compressed block does not decompress"
    } else {
        return None;
    };
    Some((b.ident(), why))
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

/// Admin reads served at once (`LocalNode::admin`): a scrape and an operator's status.
const ADMIN_READS: usize = 2;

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
    volume_of(v.f_bavail, v.f_blocks, v.f_frsize as u64)
}

/// A volume's (free, size) in bytes from statvfs's blocks; None for a volume of no size (a
/// filesystem with no statfs, as some FUSE ones: taken as 0 bytes free, it closed the write
/// gate for good, found by the Jepsen suite on LazyFS).
pub fn volume_of(avail: u64, blocks: u64, unit: u64) -> Option<(u64, u64)> {
    let bytes = |blocks: u64| blocks.saturating_mul(unit);
    (blocks > 0).then(|| (bytes(avail), bytes(blocks)))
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
mod model_compacted_cap;
#[cfg(test)]
mod model_position_groups;
#[cfg(test)]
mod model_positions;
#[cfg(test)]
mod model_writer_logs;
#[cfg(test)]
mod props_cleaner;

#[cfg(test)]
mod props_classes;

#[cfg(test)]
mod props_delete;

#[cfg(test)]
mod props_snapshot;

#[cfg(test)]
mod props_restart;

#[cfg(test)]
mod props_memory;

#[cfg(test)]
mod props_recovery;

/// Deletes followed to the node's disk (docs/ARCHITECTURE.md, "Deletes followed to every
/// copy"; the Followed model in crates/models/src/deletes.rs): a node given batches of a few streams, deletes of them
/// (as their records reach it), passes of the cleaner at a clock of the test's, and restarts,
/// against a reference of what each stream holds and what each delete doomed.
#[cfg(test)]
mod model_followed;

#[cfg(test)]
mod model_live_feed;

/// How a node reserves its spare segments, as an operator writes it and as the log gets it.
#[cfg(test)]
mod props_spare_fill;

/// The commit delay as an operator writes it in the node's config, and as the WAL gets it.
#[cfg(test)]
mod props_commit_delay;

/// The control plane's timing as an operator writes it in the node's config.
#[cfg(test)]
mod props_control_timing;

/// `encrypted_volume` against a reference, on sysfs trees made up of devices stacked on each
/// other, some dm-crypt.
#[cfg(test)]
mod props_volume;

#[cfg(test)]
mod props_damage;

#[cfg(test)]
mod props_contested;
#[cfg(test)]
mod props_many_feed;

#[cfg(test)]
mod props_metrics;

#[cfg(test)]
mod props_tokens;

/// A node alone, with no cluster attached: what it says of itself, and how it refuses.
#[cfg(test)]
mod props_alone;

/// The rate limit alone (`Limiter`): the cluster's tests of rates on nodes are the cluster
/// crate's `model_limiter`.
#[cfg(test)]
mod model_limiter;

#[cfg(test)]
mod props_edition;

#[cfg(test)]
mod props;

/// A node's side of `Kind::AppendMany` (crates/models/src/append_many.rs) against a reference
/// node sent each append alone, as an `Append`, one after another.
#[cfg(test)]
mod model_append_many;

#[cfg(test)]
mod props_private;

/// A standby collector's hash-only append (frame kind 15), removed in peer protocol 4.
#[cfg(test)]
mod props_hash_only;

/// Why: a tenant's audit stream is the cluster's to write (the Audit model): a peer's write of it
/// (a replicate) is let through, whatever incarnation its hello said, and no client's is.
/// (The audit stream needs the control plane, which needs the Enterprise edition.)
#[cfg(all(test, feature = "enterprise"))]
mod props_ident;

/// Why: under write caching (`flush_delay_ms > 0`) an append that takes the unsynced bytes past
/// `2 * flush_bytes` fsyncs at once, under the log's lock, every append behind it (an earlier change):
/// a copy group as large as `COPY_CHUNK` did so every time. A copy group stays within what the
/// flush budget leaves it; a group fits a segment whatever the config; a log that fsyncs every
/// group keeps its large groups.
#[cfg(test)]
mod props_copy_limit;

/// The config's own answers: what an operator's file means for the node (a formal check of
/// the pure functions only icecore-cluster's tests ran: step M of the design notes).
#[cfg(test)]
mod props_config;

/// A cluster for the node's own tests (`ext::Ext`): what icecore-cluster's `Node` answers, as
/// the test sets it, so the code a cluster reaches in this crate is run by this crate's tests
/// (step M of the design notes). What a test does not set answers as a node alone would.
#[cfg(test)]
pub(crate) mod fake_ext;

/// What the node does with what its cluster says (`ext::Ext`, here `fake_ext::Fake`): the code
/// a cluster reaches in this crate, run by this crate's tests (step M of the design notes).
#[cfg(test)]
mod props_cluster_hooks;

/// A tier class's sessions on a node alone with an object store (`tier`, the Tiered model in
/// crates/models/src/tiered.rs, with extents: the design notes, 8), and where a
/// restore says a log begins.
#[cfg(test)]
#[cfg(feature = "agents")]
mod model_tier_events;

#[cfg(test)]
mod props_inflight;

/// The drain (SIGTERM: `LocalNode::drain`) against its rule: every request a connection took
/// before the node drains is answered, and written, before the connection closes; the node
/// takes no connection after; and the drain ends once its connections have.
#[cfg(test)]
mod model_drain;

/// The native port's connections, and the admin reads beside the data reads (the audit's
/// 2.3 and 2.4, the design notes): a client that takes nothing, one of too many,
/// or one that floods the admin reads holds nothing the others need.
#[cfg(test)]
mod model_conns;

/// The write gate where a client's append arrives (crates/models/src/gate.rs, `Admit`).
#[cfg(test)]
mod props_gate;

/// an earlier change against the `DedupGap` model (crates/models/src/dedup_gap.rs): writer `p`'s `y` stored
/// past the gap at seq 0 of its epoch 1, which no reader crosses, and resent in its epoch 2
/// under its dedup id (the producer told it refused); writer `q`, a second feed of `y`.
#[cfg(test)]
mod model_dedup_gap;
