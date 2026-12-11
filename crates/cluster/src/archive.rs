//! The off-site archive and a restore (docs/ARCHITECTURE.md, "The off-site archive";
//! the Archive model in crates/models/src/archive.rs).
//!
//! A stream's batches are in the archive once. One of the stream's nodes archives it: the
//! first of the stream's list whose heartbeat in the store is fresh. Another takes over
//! when that heartbeat is older than `takeover_ms`, and goes on from what the store holds:
//! there is no failure detector but the store. A pass puts the new chunks of every log of a
//! scope in one object, a pack (`encode_pack`), with marks of what it decided (a log's delete,
//! its retention floor, a replaced batch's generation), named for when, by whom and how long,
//! `<url>/<scope>/pack/<ms>-<node>-<n>.<bytes>`, where `<scope>` is the stream's tenant, or `_`. A tenant's streams go to the destination its record names
//! (`Command::SetArchive`), under its own prefix, with its keys and class beside them
//! (`<scope>/tenant`): no object holds two tenants' data, and a tenant is restored alone or
//! with the others. A restore reads the store alone (`Archive::restore`).
//!
//! The model's rules, and the function that keeps each:
//!
//!   Confirm  `Packer::put_pack` (icecore-node's `tier`): a pack's chunks are known only by the
//!            store's answer
//!   Reads    `Packer::put_pack` reads the pack back; a listing takes a pack of another size
//!            than its name says for nothing (`Dest::parse`)
//!   First    `Dest::pass`: a node archives a stream only while no node before it in the
//!            stream's list has a fresh heartbeat
//!   Resume   `Dest::sweep`: a log's chunks are known from the packs' indexes, taken into the
//!            node's `REMOTE` table (icecore-node's `Uploader::take`) before anything is put
//!            (an earlier change's rule: a node behind its peers puts none of what the store holds), and a
//!            PUT that failed sends the node to look at everything again (`Dest::flush`)
//!   Lapse    `Dest::beat`: so does a node whose own heartbeat went stale
//!   Yield    `Dest::beat`: and one that saw the heartbeat of a node that was not fresh
//!   Begin    `encode_chunk`, `Dest::restore_log`: a chunk says where its log began, and
//!            a restore takes the run of chunks that reaches the log's newest sequence
//!   Lowest   `Dest::archive_log`: trimmed chunks go the lowest first
//!   Verify   `decode_chunk`: nothing is taken from a chunk that does not read whole
//!   Gone     `Dest::archive_log`, `Dest::pass`: a deleted log's chunks are said dead by a
//!            tomb, and `Dest::compact` removes their bytes
//!   Handover `Dest::beat`, and `waiting` in `Dest::pass`: a node new to the heartbeats
//!            archives nothing of its own until each other fresh node has beaten again
//!   Deadline `Dest::within`: a call that puts or removes is made only if its deadline
//!            ends while the look holds (from before the heartbeat's PUT, three quarters
//!            of `takeover_ms`)
//!   Settle   `Archive::leave`, `Archive::pass`: a node that drains (SIGTERM) removes its
//!            heartbeat (Leave) only once its pass in flight is over, and passes no more
//!
//! What the store holds of each log is the node's `REMOTE` table in `streams.redb`, as for a
//! node alone (icecore-node's `tier`): a pack is recorded there once it reads back
//! (`Uploader::record`), compaction moves its rows (`Uploader::moved`) and removes the old pack
//! `compact_grace_ms` later, and a look at everything takes what other nodes put
//! (`Uploader::take`), of the logs this node archives and of the tier logs it holds: those it
//! then trims and serves cold reads of (`Uploader::read_cold`). Nothing of the store is held in
//! memory between passes but the scopes of nodes gone (`Pass::away`).
//!
//! Every call to the store has a deadline (`ObjectStoreConfig::timeout_ms`), and none is made
//! on the append path.

use crate::node::Node;
use crate::obj::{self, Bucket};
use crate::proto::{Batch, LogId};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, PutMode};
use icecore_node::node::LocalNode;
use icecore_node::tier::{
    Owner, Sync, Uploader, first_seen, live_permille, of_stream, owner_of, pack_of, reap_doomed,
};
use icecore_storage::Lsn;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

pub use icecore_node::archive::{
    CHUNK, Chunk, Entry, Held, Item, Name, PACK_HEAD, Stored, VERSION, decode_chunk, encode_chunk,
    encode_pack, pack_index, pack_index_len, rewrite_items, scope,
};
#[cfg(test)]
use icecore_node::tier::CHUNK_BYTES;
#[cfg(all(test, feature = "enterprise"))]
pub(crate) use icecore_node::tier::Gate;
#[cfg(test)]
use icecore_node::tier::lost;
pub use icecore_node::tier::{Destination, ObjectStoreConfig, Stats};
use icecore_node::tier::MAX_OBJECT;
#[cfg(test)]
pub(crate) use icecore_node::tier::{Faults, MAX_PACK, gate};
pub(crate) use icecore_node::tier::{Hooks, Pack};
use icecore_node::tier::{Packer, Packs, passed};

/// The default destination's name.
pub const DEFAULT: &str = "default";
/// A node looks at all a destination holds of its streams this often, whatever it knows:
/// chunks of logs that were trimmed while nothing was appended to them go then.
// Limitation: one listing of the destination an hour a node, and at every change of which
// nodes are up; a listing per stream if a destination holds more than that should read
const SWEEP: Duration = Duration::from_secs(3600);
/// Another node takes over from one whose heartbeat is older than this
/// (`ObjectStoreConfig::takeover_ms`).
const TAKEOVER_MS: u64 = 30_000;
/// The control plane's state is put again this often though it did not change.
const REFRESH: Duration = Duration::from_secs(60);
/// What the archive asks of the edition's tenants (the design notes, "Clustering in
/// Core"): where each tenant's streams go, which tenants are deleted, and the parts of their
/// state to put beside their streams. A cluster without tenants (Core's) answers none: every
/// stream goes to the default destination and nothing is put beside it. `tenants` implements
/// it for a node (its copy of the control plane's state).
pub(crate) trait Scopes {
    /// Each tenant that names a destination, with it, and the deleted tenants' ids: when they
    /// change, a destination's pass looks at everything again.
    fn routes(&self) -> (Vec<(String, String)>, Vec<String>);
    /// Whether the tenant was deleted.
    fn is_deleted(&self, scope: &str) -> bool;
    /// Whether the node's copy is confirmed, and knows the scope as a tenant (or a deleted
    /// one): an empty cluster's knows none.
    fn knows(&self, scope: &str) -> bool;
    /// Whether the node has a copy of the tenants at all.
    fn has_copy(&self) -> bool;
    /// The parts of the state to put, by the copy confirmed within the lease: each tenant's,
    /// and under "" the deleted ids'. Never an empty part (a cluster started again on empty
    /// disks would put it over what it lost). None: no copy is confirmed.
    fn parts(&self) -> Option<Vec<(String, Vec<u8>)>>;
}

/// What a restore learned of the tenants from the archive (`Archive::tenants`): none in a
/// cluster without them.
#[derive(Debug, Default)]
pub(crate) struct Homes {
    /// The tenants the archive holds a part of, and the destination each names.
    pub(crate) named: BTreeMap<String, Option<String>>,
    pub(crate) deleted: BTreeSet<String>,
}

/// A cluster without tenants (Core's) answers the archive none of them: every stream goes to
/// the default destination, and nothing is put beside its packs (`tenants` is the Enterprise
/// edition's answer).
impl Scopes for Node {
    fn routes(&self) -> (Vec<(String, String)>, Vec<String>) {
        (vec![], vec![])
    }
    fn is_deleted(&self, _: &str) -> bool {
        false
    }
    fn knows(&self, _: &str) -> bool {
        false
    }
    fn has_copy(&self) -> bool {
        false
    }
    fn parts(&self) -> Option<Vec<(String, Vec<u8>)>> {
        None
    }
}

impl Archive {
    /// None: a cluster without tenants has deleted none.
    pub async fn deleted(&self) -> Result<BTreeSet<String>> {
        Ok(BTreeSet::new())
    }

    /// None known: a restore takes every scope as it is.
    pub(crate) async fn homes(&self, _: Option<&str>, _: bool) -> Result<Homes> {
        Ok(Homes::default())
    }
}

/// What a restore did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Restored {
    /// Writer logs this node took, and the chunks read for them.
    pub logs: u64,
    pub chunks: u64,
    /// Logs told that they begin past their first batch.
    pub starts: u64,
    /// Chunks passed over because they lie below where their log begins.
    pub below: u64,
    /// `lossy`: what did not read or is missing, and was passed over.
    pub unread: Vec<String>,
    /// `lossy`: batches refused because the node held other bytes under their identity.
    pub conflicts: Vec<String>,
    /// The most bytes of chunks a log held in memory at once.
    pub held: u64,
}

/// A call to the store, given up at the deadline (and a test's faults).
#[cfg_attr(not(test), allow(unused_variables))]
async fn call<T>(
    deadline: Duration,
    f: impl Future<Output = object_store::Result<T>>,
    faults: &Hooks,
) -> object_store::Result<T> {
    #[cfg(test)]
    if faults.lock().down {
        return Err(lost());
    }
    // (a test's latency comes before the deadline starts: it makes a pass take at least so
    // long, and never a call fail because a loaded machine ran the call late)
    #[cfg(test)]
    let latency = {
        let mut f = faults.lock();
        // (a lag passes on the look's clock alone: nothing waits)
        if let Some(lag) = f.lag {
            f.skew += lag;
        }
        f.latency
    };
    #[cfg(test)]
    if let Some(latency) = latency {
        tokio::time::sleep(latency).await;
    }
    // (a test's store is a local directory: a call there outlasts its deadline only on a
    // stalled machine, as CI an earlier change's runner froze for minutes. A test's calls are never given
    // up: an answer lost is a fault's (`Faults`), never the clock's, and a hang is a test
    // that does not end. The look's arithmetic keeps the configured deadline (`Dest::within`,
    // the room a pass leaves its listing))
    #[cfg(test)]
    let deadline = deadline.max(Duration::MAX);
    obj::bounded(&obj::BACKGROUND, deadline, f).await
}

/// What a listing shows: the packs, a tenant's part of the control plane's state, the
/// heartbeats.
#[derive(Default)]
struct Listing {
    /// Packs whose size is not what their name says: never confirmed, or cut short since.
    short: Vec<Path>,
    /// (the tenant, or "" for the cluster's; the object; when it was put).
    states: Vec<(String, Path, i64)>,
    beats: BTreeMap<u32, i64>,
    /// Tenants that this destination's chunks are not the archive of any more: their
    /// record named another destination since (`Dest::remove_stale`).
    moved: BTreeMap<String, Path>,
    /// Packs that read whole by their size, with it; and those cut short (in `short` too).
    packs: Vec<(Path, u64)>,
    torn_packs: Vec<Path>,
    other: Vec<Path>,
}

/// One destination: its store, and this node's pass over the streams that go to it.
pub struct Dest {
    pub name: String,
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    deadline: Duration,
    pass: tokio::sync::Mutex<Pass>,
    /// Streams deleted since this destination's pass looked at them, each with when its
    /// oldest delete not yet looked at was made (ms): `icecore_deleted_oldest_seconds`.
    pub(crate) deleted: icecore_node::tier::Dirty<String>,
    /// Logs with a batch replaced, each from the lowest sequence replaced: their chunks
    /// from there are put again here.
    again: parking_lot::Mutex<BTreeMap<LogId, u64>>,
    /// The packs this node named so far.
    named: AtomicU64,
    /// `ObjectStoreConfig::pack_live_percent`.
    live_percent: u64,
    /// `ObjectStoreConfig::compact_grace_ms`.
    grace: Duration,
    /// `ObjectStoreConfig::split_stream_bytes`.
    split: u64,
    /// The node's upload limit (`Archive::share`).
    uploads: Option<Arc<obj::Uploads>>,
    pub stats: Stats,
    pub(crate) faults: Hooks,
    /// The last look's fresh nodes, and whether this node waits (Handover): what the export
    /// goes by between passes (`Dest::first`, `Node::export_route`).
    look: parking_lot::Mutex<(BTreeSet<u32>, bool, Option<std::time::Instant>)>,
}

#[derive(Default)]
struct Pass {
    /// The heartbeats as this node last saw them (by the store's clock, ms), and which of
    /// them were fresh.
    seen: BTreeMap<u32, i64>,
    fresh: BTreeSet<u32>,
    /// The parts of the control plane's state as last put.
    control: BTreeMap<String, Vec<u8>>,
    swept: Option<std::time::Instant>,
    /// When the control plane's state was last put whether it changed or not.
    refreshed: Option<std::time::Instant>,
    /// Which destination each tenant named when this node last looked at everything.
    routes: (Vec<(String, String)>, Vec<String>),
    /// Parts of the control state here that their tenant's record no longer names here:
    /// removed once the destination it names holds this node's (`Archive::pass`).
    stale: Vec<(String, Path)>,
    /// Logs whose archiving failed at the pass before: looked at again.
    retry: BTreeSet<LogId>,
    /// The scopes that held packs of a node not fresh at the look at everything: the first
    /// fresh node, which compacts them, looks at them at each pass (`refresh_stale`).
    away: BTreeSet<String>,
    /// The packs compaction put again, removed once `compact_grace_ms` is out (`reap`): a cold
    /// read of one meanwhile still finds it.
    doomed: Vec<(Instant, Path)>,
    /// Tier logs this node holds and another puts, appended to since `REMOTE` named all it
    /// holds of them: their scopes are looked at each pass (`refresh_tier`), and what the
    /// other node put taken, so this node trims them and serves their cold reads too.
    tier: BTreeSet<LogId>,
    /// Per log, the sequence below which nothing is unaccounted for here: where the store's
    /// chunks of it ended as this node last knew, or where the node held the log from when
    /// it first looked at it; and whether that is known (false: the node had trimmed part of
    /// the log by then, so what lay below may or may not have been archived).
    // Limitation: an entry per log this node looked at since it started
    since: BTreeMap<LogId, (u64, bool)>,
    /// Bumped whenever what this node may go by changes (a takeover, its own lapse, the
    /// end of a Handover's wait): a listing begun before is of no use.
    epoch: u64,
    /// The look at everything's listing in flight, and the epoch it began in.
    listing: Option<(
        u64,
        tokio::task::JoinHandle<object_store::Result<Vec<ObjectMeta>>>,
    )>,
    /// Handover: the nodes this one waits for a heartbeat of, by the one it saw last.
    wait: BTreeMap<u32, i64>,
    /// Deadline: when this node's look stops holding.
    until: Option<std::time::Instant>,
    /// Per stream with a dedup window, the ids of the keyed events the archive holds.
    ids: BTreeMap<String, Ids>,
}

/// Rules `index` and `identity` (crates/models/src/dedup_read.rs): the ids of a stream's keyed
/// events the archive holds within the window, each with the copy it holds (its log and
/// sequence), so that a copy of another batch is skipped and its own is put again as it was
/// (a retry after a failed put). Rule `from_archive`: built from the archive's own chunks
/// at the first pass of an archive epoch that looks at the stream (`Dest::index`).
// Limitation: an entry per id in memory (about 40 B), up to `dedup_max_entries` per stream
struct Ids {
    epoch: u64,
    /// Each id's copies it kept, each with when it came in the node's time (ms: when a node
    /// took its batch, never when the archive puts it). Two, or more, only for an id sent
    /// again a window or more after a kept copy (an event of its own).
    held: std::collections::HashMap<u64, Vec<(CopyId, u64)>>,
    /// The copies in the order held, with when each came, to let go of: the oldest quarter
    /// at the cap, and those more than two windows older than the newest met.
    order: std::collections::VecDeque<(u64, CopyId)>,
    newest: u64,
}

/// The copy an event is: its log (hashed) and its sequence.
type CopyId = (u64, u64);

/// The copy an event of `log` at `seq` is.
fn copy_of(log: &LogId, seq: u64) -> CopyId {
    let w = xxhash_rust::xxh3::xxh3_64_with_seed(log.writer.as_bytes(), log.epoch);
    (w, seq)
}

impl Ids {
    fn new(epoch: u64) -> Ids {
        Ids {
            epoch,
            held: Default::default(),
            order: Default::default(),
            newest: 0,
        }
    }

    /// Lets go of the copy `copy` of id `id` held (at the cap, or past the horizon).
    fn forget(&mut self, id: u64, copy: CopyId) {
        if let Some(copies) = self.held.get_mut(&id) {
            copies.retain(|c| c.0 != copy);
            if copies.is_empty() {
                self.held.remove(&id);
            }
        }
    }

    /// Rules `gap` and `identity`: whether the event under `key`, copy `copy`, that came at
    /// `came` (ms), is another copy of an id held, within the window of a copy it kept,
    /// whichever came first: it is skipped. A pass takes a stream's logs one after another,
    /// so it meets copies in no order of time, and only the times say
    /// (crates/models/src/dedup_read.rs, `MC_dedup_read_index_by_now`: by how long ago the held
    /// one came, an event a window later is lost). A copy it kept is its own (a retry after a
    /// failed put), never skipped, whatever it kept since. Otherwise it is held. With no time
    /// known it is neither skipped nor held (put as it is: at worst a copy kept). A copy is let
    /// go when it came more than two windows before the newest met (at worst a copy kept, for
    /// a log met later that goes back further), and at `cap` the oldest quarter, counted in
    /// `dropped`.
    fn other(
        &mut self,
        key: &[u8],
        copy: CopyId,
        came: Option<u64>,
        (window, cap): (Duration, usize),
        dropped: &AtomicU64,
    ) -> bool {
        let Some(came) = came else { return false };
        let w = window.as_millis() as u64;
        self.newest = self.newest.max(came);
        while let Some(&(id, c)) = self.order.front() {
            let at = self.held.get(&id).and_then(|v| v.iter().find(|h| h.0 == c));
            if at.is_some_and(|h| h.1 + 2 * w >= self.newest) {
                break;
            }
            self.order.pop_front();
            self.forget(id, c);
        }
        let id = crate::proto::id_digest(key);
        let copies = self.held.entry(id).or_default();
        if copies.iter().any(|h| h.0 == copy) {
            return false;
        }
        if copies.iter().any(|h| came.abs_diff(h.1) < w) {
            return true;
        }
        copies.push((copy, came));
        self.order.push_back((id, copy));
        if self.order.len() > cap.max(1) {
            let n = (self.order.len() / 4).max(1);
            for (id, c) in self.order.drain(..n).collect::<Vec<_>>() {
                self.forget(id, c);
            }
            dropped.fetch_add(n as u64, Relaxed);
        }
        false
    }
}

/// A destination's store and deadline, owned: the look at everything's listing runs as a task
/// of its own (`Dest::list_all`), through `Bucket::list_objects` as every listing does.
struct Lister {
    store: Arc<dyn ObjectStore>,
    deadline: Duration,
    faults: Hooks,
}

impl Bucket for Lister {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    async fn call<T: Send>(
        &self,
        _: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> object_store::Result<T> {
        call(self.deadline, f, &self.faults).await
    }
}

impl Bucket for Dest {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    #[cfg_attr(not(test), allow(unused_variables))]
    async fn call<T: Send>(
        &self,
        what: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> object_store::Result<T> {
        #[cfg(test)]
        if what == "DELETE" && self.faults.lock().refuse_deletes {
            return Err(lost());
        }
        call(self.deadline, f, &self.faults).await
    }

    fn uploads(&self) -> Option<&obj::Uploads> {
        self.uploads.as_deref()
    }
}

impl Packer for Dest {
    fn prefix(&self) -> &Path {
        &self.prefix
    }
    fn named(&self) -> &AtomicU64 {
        &self.named
    }
    fn faults(&self) -> &Hooks {
        &self.faults
    }
    fn stats(&self) -> &Stats {
        &self.stats
    }
    fn live_percent(&self) -> u64 {
        self.live_percent
    }
    fn dest(&self) -> &str {
        match &*self.name {
            DEFAULT => "",
            name => name,
        }
    }
    fn grace(&self) -> Duration {
        self.grace
    }
    fn split_bytes(&self) -> u64 {
        self.split
    }
    fn may_write(&self, until: Option<std::time::Instant>) -> Result<()> {
        self.within(until)
    }
}

/// The node's uploader: its `REMOTE` table, which the archive writes through.
fn up(node: &Node) -> &Uploader {
    let up = node.local.uploader.as_ref();
    up.expect("a node with an archive has its object store's uploader")
}

impl Dest {
    fn open(name: &str, d: &Destination, cfg: &ObjectStoreConfig) -> Result<Dest> {
        let (store, prefix) = icecore_node::obj::open_store(&d.url, &d.options)?;
        Ok(Dest {
            name: name.to_string(),
            store,
            prefix,
            deadline: Duration::from_millis(cfg.timeout_ms),
            pass: Default::default(),
            deleted: Default::default(),
            again: Default::default(),
            named: AtomicU64::new(0),
            live_percent: cfg.pack_live_percent as u64,
            grace: Duration::from_millis(cfg.compact_grace_ms),
            split: cfg.split_stream_bytes,
            uploads: None,
            stats: Stats::default(),
            faults: Default::default(),
            look: Default::default(),
        })
    }

    /// The scope an object is under: a tenant's id, or `_`.
    fn scope_of(&self, path: &Path) -> Option<String> {
        let mut parts = path.prefix_match(&self.prefix).into_iter().flatten();
        parts.next().map(|t| t.as_ref().to_string())
    }

    fn beat_path(&self, node: u32) -> Path {
        (self.prefix.clone().join("_").join("nodes")).join(node.to_string().as_str())
    }

    /// A tenant's part of the state, or under "" the cluster's (the deleted tenants' ids).
    fn state_path(&self, tenant: &str) -> Path {
        match tenant {
            "" => self.prefix.clone().join("_").join("control"),
            id => self.prefix.clone().join(id).join("tenant"),
        }
    }

    /// Now, by the clock a look is held by (a test's lag moves it on: `Faults::lag`).
    fn now(&self) -> std::time::Instant {
        let now = crate::clock::now();
        #[cfg(test)]
        let now = now + self.faults.lock().skew;
        now
    }

    /// The whole destination listed, page by page, by a task of its own: a listing takes
    /// as long as the destination is large, and passes go on beating and archiving what
    /// they know of meanwhile (`Dest::pass`).
    fn list_all(&self) -> tokio::task::JoinHandle<object_store::Result<Vec<ObjectMeta>>> {
        let (store, prefix, deadline) = (self.store.clone(), self.prefix.clone(), self.deadline);
        let faults = self.faults.clone();
        tokio::spawn(async move {
            #[cfg(test)]
            if faults.lock().sweep_down {
                return Err(lost());
            }
            #[cfg(test)]
            let held = faults.lock().held.clone();
            #[cfg(test)]
            if let Some(held) = held {
                held.notified().await;
            }
            let lister = Lister {
                store,
                deadline,
                faults,
            };
            lister.list_objects(&prefix).await
        })
    }

    /// The object at `path`, whole; None: the store holds none. Nothing larger than a chunk
    /// is read into memory.
    #[cfg_attr(not(test), allow(dead_code))] // (the tenants' restore reads their parts with it)
    async fn get(&self, path: &Path) -> Result<Option<Bytes>> {
        Ok(self.get_at(path).await?.map(|got| got.1))
    }

    /// An object, and when it was put by the store's clock (ms).
    #[cfg_attr(not(test), allow(dead_code))] // (the tenants' restore reads their parts with it)
    async fn get_at(&self, path: &Path) -> Result<Option<(i64, Bytes)>> {
        let got = self.get_object(path, MAX_OBJECT).await?;
        Ok(got.map(|(m, bytes)| (m.last_modified.timestamp_millis(), bytes)))
    }


    /// All the store holds under `dir` (the whole destination: the prefix), by what each
    /// object's name says it is.
    async fn list(&self, dir: &Path) -> Result<Listing> {
        let all = self.list_objects(dir).await?;
        self.parse(all)
    }

    /// Objects listed, by what they are.
    fn parse(&self, all: Vec<ObjectMeta>) -> Result<Listing> {
        let mut out = Listing::default();
        for m in all {
            let parts = m.location.prefix_match(&self.prefix).into_iter().flatten();
            let parts: Vec<String> = parts.map(|p| p.as_ref().to_string()).collect();
            let parts: Vec<&str> = parts.iter().map(|p| &**p).collect();
            let at = m.last_modified.timestamp_millis();
            #[cfg(test)]
            let at = at + self.faults.lock().ahead.as_millis() as i64;
            match &parts[..] {
                ["_", "nodes", node] if node.parse::<u32>().is_ok() => {
                    out.beats.insert(node.parse()?, at);
                }
                ["_", "control"] => out.states.push((String::new(), m.location, at)),
                [tenant, "tenant"] => out.states.push((tenant.to_string(), m.location, at)),
                [tenant, "moved"] if crate::control::is_id(tenant) => {
                    drop(out.moved.insert(tenant.to_string(), m.location))
                }
                // (a pack is named for when and by whom it was put, and its length)
                [of, "pack", file] if *of == "_" || crate::control::is_id(of) => {
                    match file.rsplit_once('.').map(|(_, len)| len.parse::<u64>()) {
                        Some(Ok(len)) if len == m.size => out.packs.push((m.location, m.size)),
                        Some(Ok(_)) => {
                            out.torn_packs.push(m.location.clone());
                            out.short.push(m.location)
                        }
                        _ => out.other.push(m.location),
                    }
                }
                _ => out.other.push(m.location),
            }
        }
        Ok(out)
    }

    /// Whether this node compacts a pack put by `owner` (icecore-models `archive_pack`,
    /// `owners`): one it put, or, as the first fresh node, one of a node that is not fresh (or
    /// names none).
    fn compacts(me: u32, p: &Pass, owner: Option<u32>) -> bool {
        match owner {
            Some(owner) if owner == me => true,
            owner => p.fresh.first() == Some(&me) && owner.is_none_or(|o| !p.fresh.contains(&o)),
        }
    }

    /// While a node that put packs is not fresh, the first fresh node, which compacts them
    /// (`compacts`), looks at their scopes' packs at each pass, not only at the look at
    /// everything: a delete another node marked since reaches the gone node's packs within a
    /// pass (the deletion bound), not at the next look.
    // Limitation: a LIST and every pack's index of each such scope a pass, while a node is away
    async fn refresh_stale(&self, node: &Node, me: u32, p: &mut Pass) -> Result<()> {
        // (Handover: a node that waits for the others' heartbeats compacts nothing)
        if p.fresh.first() != Some(&me) || !p.wait.is_empty() {
            return Ok(());
        }
        for scope in p.away.clone() {
            let dir = self.prefix.clone().join(scope.as_str()).join("pack");
            let listing = self.parse(self.list_objects(&dir).await?)?;
            let mut view = Packs::default();
            for (path, size) in listing.packs {
                if let Some(index) = passed(self.read_index(&path, size).await, true)? {
                    view.add(path, size, index);
                }
            }
            let tombed: BTreeSet<LogId> = (view.view.iter())
                .filter(|(_, s)| s.tomb())
                .map(|(log, _)| log.clone())
                .collect();
            let ids = (0..view.all.len())
                .filter(|&id| {
                    view.all[id].as_ref().is_some_and(|pack| {
                        Self::compacts(me, p, pack.owner)
                            && pack.entries.iter().any(|e| tombed.contains(&e.0))
                    })
                })
                .collect();
            self.compact_view(node, me, p, &mut view, ids, false)
                .await?;
        }
        Ok(())
    }

    /// The tier logs this node holds and another node puts (`Pass::tier`): their scopes'
    /// packs listed, those `PACK_NAMES` does not name read, and what they hold of those logs
    /// taken into `REMOTE` (`Uploader::take`), until it names all the node holds of each.
    // Limitation: a LIST of each such scope a pass, and a GET of each chunk the other node put
    async fn refresh_tier(&self, node: &Node, p: &mut Pass) -> Result<()> {
        let db = node.local.store.db();
        let names: BTreeSet<String> = (db.pack_names().map_err(anyhow::Error::msg)?)
            .into_iter()
            .map(|n| n.1)
            .collect();
        let scopes: BTreeSet<&str> = p.tier.iter().map(|l| scope(&l.stream)).collect();
        for scope in scopes {
            let dir = self.prefix.clone().join(scope).join("pack");
            let listing = self.parse(self.list_objects(&dir).await?)?;
            let mut view = Packs::default();
            for (path, size) in listing.packs {
                // (one named: what it holds is taken, but it is found)
                if names.contains(&icecore_node::tier::pack_key(self.dest(), &path)) {
                    view.add(path, size, (vec![], false));
                } else if let Some(index) = passed(self.read_index(&path, size).await, true)? {
                    view.add(path, size, index);
                }
            }
            up(node)
                .take(self, &node.local, &view, |l| p.tier.contains(l))
                .await?;
        }
        let behind = |l: &LogId| -> Result<bool> {
            let ends = db.remote_ends(l).map_err(anyhow::Error::msg)?;
            Ok(ends.is_none_or(|e| e.1 < node.local.store.frontier(l).high))
        };
        let mut left = BTreeSet::new();
        for log in std::mem::take(&mut p.tier) {
            if log.epoch >= node.local.store.begins(&log).1 && behind(&log)? {
                left.insert(log);
            }
        }
        p.tier = left;
        Ok(())
    }

    /// Compacts packs `ids` of `view` (`Packer::compact`: one with nothing kept is removed; one
    /// that drops a deleted log's chunk, or keeps fewer live bytes than
    /// `ObjectStoreConfig::pack_live_percent` of its size, is put again with what it keeps, read
    /// back whole, `compact_confirms`), `REMOTE` moved (`Uploader::moved`), and the old packs
    /// removed once their grace is out (`reap_doomed`).
    async fn compact_view(
        &self,
        node: &Node,
        me: u32,
        p: &mut Pass,
        view: &mut Packs,
        ids: Vec<usize>,
        whole: bool,
    ) -> Result<()> {
        let moved = Packer::compact(self, me, view, ids, whole, p.until).await?;
        up(node)
            .moved(self, node.local.store.db(), view, moved)
            .await?;
        p.doomed.append(&mut view.doomed);
        reap_doomed(&mut self.owner(node, p)).await
    }

    /// Puts this node's heartbeat and reads the others' (the Archive model: Beat, Expire): which
    /// nodes are fresh, by the store's clock alone, and whether this node may still go by
    /// what it knew of the store (Lapse, Yield).
    async fn beat(&self, node: u32, takeover_ms: i64, p: &mut Pass) -> Result<()> {
        // (the look holds from before its heartbeat is put: the store's time of it is later)
        let began = self.now();
        let path = self.beat_path(node);
        (self.put_now(&path, node.to_string().into(), PutMode::Overwrite)).await?;
        #[cfg(test)]
        gate(&self.faults, "beat").await;
        let dir = self.prefix.clone().join("_").join("nodes");
        let beats = self.list(&dir).await?.beats;
        let mine = *beats
            .get(&node)
            .context("this node's heartbeat is not listed")?;
        let fresh: BTreeSet<u32> = (beats.iter())
            .filter(|b| mine - *b.1 <= takeover_ms)
            .map(|b| *b.0)
            .collect();
        // Lapse: this node's own heartbeat was stale meanwhile, and another went on
        let lapsed = (p.seen.get(&node)).is_some_and(|was| mine - was > takeover_ms);
        #[cfg(test)]
        let lapsed = std::mem::take(&mut self.faults.lock().away) || lapsed;
        // Yield: a node that was not fresh has put a heartbeat since: it may have been
        // the archiver of a stream of this node's in between, fresh now or not
        let came = |(n, at): (&u32, &i64)| !p.fresh.contains(n) && p.seen.get(n) != Some(at);
        if lapsed || beats.iter().any(came) || fresh != p.fresh {
            if !p.seen.is_empty() {
                self.stats.takeovers.fetch_add(1, Relaxed);
            }
            (p.control, p.swept) = Default::default();
            // (and a listing begun before is not this look's: every wait for a Handover
            // begins here, and no listing begins while a node waits)
            p.epoch += 1;
        }
        // Handover: a node new to the heartbeats (its first look, or its own lapsed)
        // waits for each other fresh node to beat again: one may be in a pass by a look
        // that did not have this node, and put below what this one would prune
        let others = |b: &(&u32, &i64)| *b.0 != node && fresh.contains(b.0);
        if p.seen.is_empty() || lapsed {
            p.wait = beats.iter().filter(others).map(|b| (*b.0, *b.1)).collect();
        } else {
            p.wait
                .retain(|n, at| fresh.contains(n) && beats.get(n) == Some(at));
        }
        // Deadline: the look holds while this node's heartbeat is fresh, with a margin
        // of a quarter for the store's clock against this one's
        let holds = Duration::from_millis(takeover_ms as u64 * 3 / 4);
        p.until = Some(began + holds);
        *self.look.lock() = (fresh.clone(), !p.wait.is_empty(), p.until);
        (p.seen, p.fresh) = (beats, fresh);
        Ok(())
    }

    /// First, by the last look: whether `me` is the first fresh node of `list`, waiting for no
    /// Handover, while the look holds (`within`: a node whose heartbeats stopped landing goes
    /// by none, as another may be first since; review of an earlier change) (the stream's archiver, and its
    /// exporter: the ExportTakeover model's `lease`).
    #[cfg(feature = "export")]
    pub(crate) fn first(&self, me: u32, list: &[u32]) -> bool {
        let look = self.look.lock();
        let holds = look.2.is_some() && self.within(look.2).is_ok();
        holds && !look.1 && list.iter().find(|n| look.0.contains(n)) == Some(&me)
    }

    /// Deadline: a call that puts or removes is made only if it ends, its deadline
    /// whole, before the look stops holding (None: a test's call, outside a pass).
    fn within(&self, until: Option<std::time::Instant>) -> Result<()> {
        let ends = self.now() + self.deadline;
        ensure!(
            until.is_none_or(|until| ends < until),
            "the pass outlived its look (three quarters of the takeover bound after its \
             heartbeat, less a call's deadline): it goes on at the next"
        );
        Ok(())
    }

    /// Where `REMOTE`'s chunks of `log` end, the first and the last, as this destination's:
    /// rows naming another destination's packs (its tenant named this one since, and they
    /// are not its archive here) go first.
    async fn ends(&self, node: &Node, log: &LogId) -> Result<Option<(u64, u64)>> {
        let db = node.local.store.db();
        let ends = db.remote_ends(log).map_err(anyhow::Error::msg)?;
        let dest = |pack: u32| -> Result<bool> {
            let name = db.pack_name(pack).map_err(anyhow::Error::msg)?;
            Ok(pack_of(&name.unwrap_or_default()).0 == self.dest())
        };
        let Some((_, last)) = ends else {
            return Ok(None);
        };
        let row = db.remote_row(log, last).map_err(anyhow::Error::msg)?;
        if row.is_none_or(|r| dest(r.pack).unwrap_or(false)) {
            return Ok(ends);
        }
        let mut rows = vec![];
        for (to, r) in db.remote_rows(log).map_err(anyhow::Error::msg)? {
            if !dest(r.pack)? {
                rows.push((log.clone(), to, None));
            }
        }
        up(node).commit(db, self.dest(), vec![], rows, None).await?;
        db.remote_ends(log).map_err(anyhow::Error::msg)
    }

    /// Rule `from_archive`: the ids of the stream's keyed events in the chunks the archive
    /// holds, each with its copy: those `REMOTE` names here (a pass has looked at everything
    /// first), put within three windows (by the putters' clocks: two, and one for the skew
    /// between theirs and this node's). Each held from when this node took its batch (its
    /// record), never when it was put: one this node holds no record of is not held (at worst
    /// a copy kept, rule `gap`). A chunk that does not read is passed over.
    // Limitation: reads back three windows of chunks whole at each archive epoch (a takeover, a
    // change of a tenant's destination); keys alone, in an index object of its own, if that
    // costs
    async fn index(
        &self,
        node: &Node,
        stream: &str,
        d: (Duration, usize),
        p: &Pass,
    ) -> Result<Ids> {
        let mut ids = Ids::new(p.epoch);
        let since = crate::store::now_ms() as i64 - 3 * d.0.as_millis() as i64;
        let db = node.local.store.db();
        let mut chunks: Vec<(LogId, Name, Path, u64)> = vec![];
        for log in db
            .remote_logs(&of_stream(stream))
            .map_err(anyhow::Error::msg)?
        {
            for (to, r) in db.remote_rows(&log).map_err(anyhow::Error::msg)? {
                let name = db.pack_name(r.pack).map_err(anyhow::Error::msg)?;
                let name = name.unwrap_or_default();
                let (dest, path) = pack_of(&name);
                let file = path.filename().unwrap_or_default();
                let put = file.split('-').next().and_then(|t| t.parse::<i64>().ok());
                if dest != self.dest() || put.is_none_or(|t| t < since) {
                    continue;
                }
                let (from, len) = (r.from, r.len);
                chunks.push((log.clone(), Name { from, to, len }, path, r.off));
            }
        }
        for (log, name, path, off) in chunks {
            let read = self.get_packed(&log, &name, &path, off).await;
            let Some(chunk) = passed(read, true)? else {
                continue;
            };
            for bytes in chunk.batches {
                let Ok(b) = Batch::parse(bytes) else { continue };
                let came = node.local.store.time_of_batch(&b.id);
                for (i, k) in b.keys().enumerate() {
                    if let Some(k) = k {
                        let copy = copy_of(&log, b.id.first_seq + i as u64);
                        ids.other(k, copy, came, d, &self.stats.ids_dropped);
                    }
                }
            }
        }
        Ok(ids)
    }

    /// This node's pass over the destination: its heartbeat, then the logs of `work` that
    /// are this node's to archive here (and all of them, by the store's listing and the
    /// node's own logs, when which nodes are fresh has changed, or an hour has passed),
    /// then the control plane's state. Returns the logs of `work` that are done with, as
    /// archived or as another node's.
    async fn pass(&self, node: &Node, takeover_ms: i64, work: &Noted) -> Result<Vec<LogId>> {
        let mut p = self.pass.lock().await;
        let p = &mut *p;
        let me = node.local.cfg.id;
        // (a tenant that names another destination than it did: what the nodes hold of
        // its streams goes there, and is found by looking at everything)
        let routes = node.routes();
        if routes != p.routes {
            (p.routes, p.swept) = (routes, None);
            // (a listing begun before is of the store as the old routes left it)
            p.epoch += 1;
            // (and what lay below a log here is another destination's)
            p.since.clear();
        }
        // Where each log that goes here begins as this node first sees it, whether the store
        // answers or not: what the node drops above it before a chunk holds it is counted
        for log in &work.logs {
            if node.archive_dest(&log.stream).as_deref() == Some(&*self.name) {
                let since = || first_seen(node.local.store.begins(log).0);
                p.since.entry(log.clone()).or_insert_with(since);
            }
        }
        self.beat(me, takeover_ms, p).await?;
        // Handover: nothing of its own until every other fresh node has looked again
        // (its logs wait; another's are done with as before)
        let waiting = !p.wait.is_empty();
        // First: of a stream's list, the first node with a fresh heartbeat archives it
        let fresh = p.fresh.clone();
        let first = |stream: &str| {
            let list = node.archive_list(stream);
            list.into_iter().find(|n| fresh.contains(n)) == Some(me)
                && node.archive_dest(stream).as_deref() == Some(&*self.name)
        };
        let mine = |stream: &str| !waiting && first(stream);
        // (and those that failed at a pass before, which nothing else remembers)
        let retry = std::mem::take(&mut p.retry);
        let mut todo: BTreeSet<LogId> = (work.logs.iter().chain(&retry))
            .filter(|l| mine(&l.stream))
            .cloned()
            .collect();
        // The look at everything: its listing is a task of its own, begun after a beat at
        // which this node does not wait (it lists what the others' last PUTs left), and
        // used by the first pass after it ends whose look began in the same epoch; it is
        // waited for while the look leaves room. A listing that fails is taken again at
        // the next pass, and the logs this node knows of are archived meanwhile.
        let mut swept = Ok(());
        if !waiting
            && p.listing.is_none()
            && p.swept.is_none_or(|at| crate::clock::elapsed(at) >= SWEEP)
        {
            p.listing = Some((p.epoch, self.list_all()));
        }
        let room = p.until.map(|u| u.saturating_duration_since(self.now()));
        let room = room.unwrap_or_default().saturating_sub(self.deadline * 2);
        // (a test's listing that is held outlives any room the look leaves)
        #[cfg(test)]
        let room = match self.faults.lock().held.is_some() {
            true => Duration::ZERO,
            false => room,
        };
        if let Some((epoch, task)) = p.listing.as_mut() {
            let epoch = *epoch;
            if let Ok(listed) = tokio::time::timeout(room, task).await {
                p.listing = None;
                let listed = listed.map_err(anyhow::Error::from).and_then(|l| Ok(l?));
                swept = match listed {
                    Ok(all) if epoch == p.epoch && !waiting => {
                        let listing = self.parse(all)?;
                        self.sweep(node, me, &mine, &mut todo, p, listing).await
                    }
                    Ok(_) => Ok(()),
                    Err(e) => Err(e),
                };
            }
        }
        // (a log is archived here only by what a look at everything told of the store since
        // this node last forgot it; until then its logs wait)
        if p.swept.is_none() {
            p.retry.extend(std::mem::take(&mut todo));
        }
        // (a delete reaches the logs this node archives of the stream, and puts a tomb for
        // those whose chunks are in packs it compacts: one that archived the log before keeps
        // its chunks in its packs, and the archiver's tomb reaches them only at its next look
        // at everything, past the bound. It puts the tomb itself: compaction judges from the
        // store's marks alone, icecore-models `archive_pack` `by_record`, and the flush that
        // puts it compacts once it reads back. One that waits keeps the deletes for its next
        // pass)
        let deleted = match waiting || p.swept.is_none() {
            true => Default::default(),
            false => self.deleted.noted(),
        };
        let db = node.local.store.db();
        let here = |s: &str| node.archive_dest(s).as_deref() == Some(&*self.name);
        let (mut gone, mut nowhere) = (vec![], vec![]);
        for stream in deleted.1.keys() {
            for log in db
                .remote_logs(&of_stream(stream))
                .map_err(anyhow::Error::msg)?
            {
                let deleted = log.epoch < node.local.store.begins(&log).1;
                if mine(&log.stream) {
                    todo.insert(log);
                } else if deleted && !here(&log.stream) {
                    // (a deleted tenant's: its packs went whole, `sweep`. Only the rows of
                    // this destination's packs: a moved tenant's log has rows of the one it
                    // names now, whose tomb `archive_log` puts only while they are there)
                    for (to, r) in db.remote_rows(&log).map_err(anyhow::Error::msg)? {
                        let name = db.pack_name(r.pack).map_err(anyhow::Error::msg)?;
                        if pack_of(name.as_deref().unwrap_or_default()).0 == self.dest() {
                            nowhere.push((log.clone(), to, None));
                        }
                    }
                } else if deleted && self.owns(node, &log, p)? {
                    gone.push(log);
                }
            }
        }
        up(node)
            .commit(db, self.dest(), vec![], nowhere, None)
            .await?;
        let tier = |l: &&LogId| here(&l.stream) && node.local.tier_class(&l.stream);
        p.tier.extend(
            work.logs
                .iter()
                .filter(tier)
                .filter(|l| !first(&l.stream))
                .cloned(),
        );
        let again = self.again.lock().clone();
        // (what goes here and is another node's to archive is done with)
        let mut done: Vec<LogId> = (work.logs.iter())
            .filter(|l| !todo.contains(*l) && here(&l.stream) && !first(&l.stream))
            .cloned()
            .collect();
        // (another node archives those: it puts them again itself)
        self.again.lock().retain(|l, _| !done.contains(l));
        let mut sync = Sync::new(&node.local, up(node), work.synced, crate::store::now_ms());
        let mut o = Own {
            again,
            ..self.owner(node, p)
        };
        let ran = sync.run(&mut o, todo).await;
        o.p.retry.extend(ran.retry);
        // (the node lacks part of those logs: they wait for repair, and for a pass)
        for log in &ran.held {
            if let Some(archive) = &node.archive {
                archive.note(log);
            }
        }
        done.extend(ran.done);
        let failed = match ran.error {
            Some(e) if ran.stopped => return Err(e),
            failed => failed,
        };
        if o.p.wait.is_empty() {
            for log in gone {
                sync.pend(&mut o, &log, Item::Tomb).await?;
            }
        }
        sync.flush(&mut o).await?;
        sync.finish(&mut o).await?;
        self.refresh_stale(node, me, p).await?;
        self.refresh_tier(node, p).await?;
        // the control plane's state, by the first node that is fresh here
        if !waiting
            && fresh.first() == Some(&me)
            && let Some(parts) = node.parts()
        {
            self.put_control(node, parts, p).await?;
        }
        // (once the node has looked at everything since it started: before, it does not
        // know which logs of a stream deleted meanwhile the store holds; the
        // Followed model, Sweep)
        if failed.is_none() && p.swept.is_some() {
            self.deleted.settle(deleted.1.keys(), &deleted);
        }
        swept?;
        failed.map_or(Ok(done), Err)
    }

    /// Whether a pack this node compacts (`compacts`) holds a chunk of `log`, as `REMOTE`
    /// names it.
    fn owns(&self, node: &Node, log: &LogId, p: &Pass) -> Result<bool> {
        let db = node.local.store.db();
        for (_, r) in db.remote_rows(log).map_err(anyhow::Error::msg)? {
            let name = db.pack_name(r.pack).map_err(anyhow::Error::msg)?;
            let (dest, path) = pack_of(name.as_deref().unwrap_or_default());
            if dest == self.dest() && Self::compacts(node.local.cfg.id, p, owner_of(&path)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The look at everything a destination holds (`Dest::pass`): packs cut short go; a
    /// deleted tenant's packs go (Gone, for every log under its scope); a tenant's part that
    /// its record names elsewhere is noted stale; what the packs' indexes say is taken into
    /// `REMOTE` (Resume) for the logs this node archives here and the tier logs it holds; and
    /// the packs this node compacts are compacted on the whole view, which then goes.
    async fn sweep(
        &self,
        node: &Node,
        me: u32,
        mine: &impl Fn(&str) -> bool,
        todo: &mut BTreeSet<LogId>,
        p: &mut Pass,
        mut listing: Listing,
    ) -> Result<()> {
        for path in &listing.short {
            self.within(p.until)?;
            self.delete_object(path).await?;
        }
        // (by the first node that is fresh, and only of tenants the node's copy knows: an
        // empty cluster's knows none)
        let first = p.fresh.first() == Some(&me) && node.has_copy();
        let known = |t: &str| node.knows(t);
        // (a scope holds one tenant's packs alone: a deleted tenant's go whole)
        let mut packs = vec![];
        for (path, size) in std::mem::take(&mut listing.packs) {
            if first && self.scope_of(&path).is_some_and(|t| node.is_deleted(&t)) {
                self.within(p.until)?;
                self.delete_object(&path).await?;
                self.stats.compacted.fetch_add(1, Relaxed);
            } else {
                packs.push((path, size));
            }
        }
        // (a tenant whose record names this destination again: its chunks here are its)
        for (tenant, path) in listing.moved.iter().filter(|_| first) {
            if node.archive_dest(&format!("{tenant}/")).as_deref() == Some(&*self.name) {
                self.within(p.until)?;
                self.delete_object(path).await?;
            }
        }
        p.stale = (listing.states.iter())
            .filter(|(tenant, _, _)| first && known(tenant))
            .filter(|(tenant, _, _)| {
                let dest = node.archive_dest(&format!("{tenant}/"));
                dest.is_some_and(|d| d != *self.name)
            })
            .map(|(tenant, path, _)| (tenant.clone(), path.clone()))
            .collect();
        // (each pack's index: what the store holds of the logs in it, and their marks; a pack
        // whose index does not read names nothing, and its logs' chunks are put again)
        let mut view = up(node).view(self, &node.local, packs).await?;
        let fresh = &p.fresh;
        p.away = (view.all.iter().flatten())
            .filter(|pack| pack.owner.is_none_or(|o| !fresh.contains(&o)))
            .filter_map(|pack| pack.entries.first().map(|e| scope(&e.0.stream).to_string()))
            .collect();
        let here = |s: &str| node.archive_dest(s).as_deref() == Some(&*self.name);
        let keep = |l: &LogId| {
            mine(&l.stream)
                || (here(&l.stream) && node.local.tier_class(&l.stream) && node.holds(&l.stream))
        };
        up(node).take(self, &node.local, &view, keep).await?;
        // (how much of the packs' bytes is live: what compaction leaves, `pack_live_percent`)
        self.stats
            .live_permille
            .store(live_permille(me, &view), Relaxed);
        let ids = (0..view.all.len())
            .filter(|&id| {
                view.all[id]
                    .as_ref()
                    .is_some_and(|k| Self::compacts(me, p, k.owner))
            })
            .collect();
        let logs: Vec<LogId> = view
            .view
            .keys()
            .filter(|l| mine(&l.stream))
            .cloned()
            .collect();
        self.compact_view(node, me, p, &mut view, ids, true).await?;
        let held = node.local.store.frontiers(None).into_iter().map(|f| f.log);
        todo.extend(held.filter(|l| mine(&l.stream)));
        todo.extend(logs);
        p.swept = Some(crate::clock::now());
        self.stats.sweeps.fetch_add(1, Relaxed);
        Ok(())
    }

    /// A tenant's parts here that its record names another destination for, once that
    /// destination holds this node's part of it (or the tenant is deleted): removed. Not
    /// before: while the new destination is away the old part is all the archive holds.
    async fn remove_stale(&self, node: &Node, archive: &Archive) -> Result<()> {
        let (stale, until) = {
            let mut p = self.pass.lock().await;
            (std::mem::take(&mut p.stale), p.until)
        };
        let (mut kept, mut failed) = (vec![], Ok(()));
        for (tenant, path) in stale {
            let dest = node.archive_dest(&format!("{tenant}/"));
            let home = dest.as_deref().and_then(|d| archive.dests.get(d));
            let there = match home {
                None => dest.as_deref() == Some(""),
                Some(home) => home.pass.lock().await.control.contains_key(&tenant),
            };
            // (one that is not removed now, for any reason, is kept for the next pass)
            if !(there && failed.is_ok() && self.within(until).is_ok()) {
                kept.push((tenant, path));
                continue;
            }
            // (and its chunks here are said not to be its archive any more: a restore of
            // this store alone, by url, does not take them)
            let moved = self.prefix.clone().join(tenant.as_str()).join("moved");
            let mark = async {
                let named = Bytes::from(dest.clone().unwrap_or_default());
                self.put_now(&moved, named, PutMode::Overwrite).await?;
                self.delete_object(&path).await
            };
            match mark.await {
                // (nor does this destination hold the part any more: one that names it
                // again puts it again)
                Ok(()) => drop(self.pass.lock().await.control.remove(&tenant)),
                Err(e) => (failed, kept) = (Err(e), [kept, vec![(tenant, path)]].concat()),
            }
        }
        self.pass.lock().await.stale.extend(kept);
        failed
    }

    /// A test's hour gone by since this node last looked at everything.
    #[cfg(all(test, feature = "enterprise"))]
    pub(crate) async fn age_sweep(&self) {
        let ago = crate::clock::now().checked_sub(SWEEP);
        self.pass.lock().await.swept = ago;
    }


    /// Puts the parts of the control plane's state that go to this destination and are not
    /// what this node put last (`Scopes::parts`): each tenant's beside its streams, the
    /// deleted tenants' ids in the default destination.
    async fn put_control(
        &self,
        node: &Node,
        parts: Vec<(String, Vec<u8>)>,
        p: &mut Pass,
    ) -> Result<()> {
        // (and all of it once a minute, changed or not: a node taken for gone may have put
        // an older state after this one's, and died)
        if p.refreshed
            .is_none_or(|at| crate::clock::elapsed(at) >= REFRESH)
        {
            (p.control, p.refreshed) = (Default::default(), Some(crate::clock::now()));
        }
        for (tenant, object) in parts {
            let dest = match &*tenant {
                "" => Some(DEFAULT.to_string()),
                id => node.archive_dest(&format!("{id}/")),
            };
            let same = p.control.get(&tenant) == Some(&object);
            if dest.as_deref() != Some(&*self.name) || same {
                continue;
            }
            let path = self.state_path(&tenant);
            self.within(p.until)?;
            (self.put_now(&path, object.clone().into(), PutMode::Overwrite)).await?;
            p.control.insert(tenant, object);
        }
        Ok(())
    }

    /// A chunk of a restore, from its pack.
    async fn read_src(&self, log: &LogId, c: &(Name, Src)) -> Result<Chunk> {
        self.get_packed(log, &c.0, &c.1.at.0, c.1.at.1).await
    }

    /// One writer log of a restore (`Archive::restore`).
    async fn restore_log(
        &self,
        node: &Node,
        log: &LogId,
        chunks: &[(Name, Src)],
        view: &Stored,
        lossy: bool,
        out: &mut Restored,
    ) -> Result<()> {
        let hole = |from: u64, to: u64, out: &mut Restored| {
            let what = format!(
                "{:?} of {:?} epoch {}: sequences {from}..{to} are in no chunk that reads",
                log.writer, log.stream, log.epoch
            );
            ensure!(
                lossy,
                "{what}: an object is missing or damaged, and the restore stops here (a \
                 node that holds anything is emptied before it runs again). --lossy \
                 restores all that reads and lists what does not"
            );
            out.unread.push(what);
            Ok(())
        };
        // (a chunk a mark or a newer generation says is dead is none of the log's,
        // icecore-models `archive_pack` `chosen`; and of the others, only what no newer
        // generation holds is taken)
        let names: Vec<&(Name, Src)> = (chunks.iter())
            .filter(|c| !view.dead(&c.1.held(&c.0)))
            .collect();
        // the run of names that reaches the newest sequence
        let top = names.iter().map(|n| n.0.to).max().unwrap_or(0);
        let mut bottom = top;
        for n in names.iter().rev() {
            if n.0.to >= bottom {
                bottom = bottom.min(n.0.from);
            }
        }
        let run: Vec<&(Name, Src)> = names
            .iter()
            .copied()
            .filter(|n| n.0.from >= bottom)
            .collect();
        out.below += (chunks.len() - run.len()) as u64;
        // Begin: the newest chunk that reads says where the log begins now (it is read
        // here, and again below: one chunk is held at a time)
        let mut newest: Option<(u64, u64)> = None;
        let mut by_to = run.clone();
        by_to.sort_by_key(|n| std::cmp::Reverse(n.0.to));
        for c in by_to {
            let name = &c.0;
            if newest.is_some_and(|(to, _)| name.to < to) {
                break;
            }
            // (one that does not read is said and passed over here, `lossy` or not:
            // another chunk may hold its sequences, and the hole, if there is one, is
            // met below)
            if let Some(chunk) = passed(self.read_src(log, c).await, true)? {
                let begin = newest.map_or(chunk.begin, |n| n.1.max(chunk.begin));
                newest = Some((name.to, begin));
            }
        }
        let begin = newest.map_or(bottom, |n| n.1.max(bottom)).max(view.base());
        let (mut reach, mut first_taken, mut under) = (bottom, None, false);
        for c in &run {
            let name = &c.0;
            let Some(chunk) = passed(self.read_src(log, c).await, true)? else {
                continue;
            };
            let taken = view.taken(&c.1.held(name));
            let size = chunk.batches.iter().map(|b| b.len() as u64).sum();
            out.held = out.held.max(size);
            // the lowest of the run says whether the log went on below it when it was put
            if name.from == bottom && chunk.begin < bottom && run.len() < names.len() && !under {
                under = true;
                hole(chunk.begin, bottom, out)?;
            }
            if name.from > reach {
                hole(reach, name.from, out)?;
            }
            reach = reach.max(name.to);
            let batches: Vec<Batch> = (chunk.parsed()?.into_iter())
                .filter(|b| b.id.first_seq >= begin)
                .filter(|b| taken.iter().any(|r| r.contains(&b.id.first_seq)))
                .collect();
            for (b, held) in batches.iter().zip(node.local.take(&batches).await?) {
                match held {
                    // (stored, or held already from another chunk)
                    Ok(_) => {
                        let first = first_taken.get_or_insert(b.id.first_seq);
                        *first = b.id.first_seq.min(*first);
                    }
                    // Batch identity: chunks that hold other bytes under one identity
                    // (around a takeover, by a node that held what no majority did)
                    Err(e) => {
                        ensure!(
                            lossy,
                            "{e}: the archive holds other bytes under one identity, and \
                             does not say which were acknowledged. The node holds what \
                             was restored so far: empty its data directory, and --lossy \
                             keeps the bytes read first and lists the others"
                        );
                        out.conflicts.push(e);
                    }
                }
            }
            out.chunks += 1;
        }
        if reach < top {
            hole(reach, top, out)?;
        }
        // The log begins at the first batch taken of it: told so, it reads from there
        // (untold, a reader from the start and every repair would wait for what no node
        // holds).
        if let Some(first) = first_taken {
            out.logs += 1;
            out.starts += node.local.begin_at(log, first).await? as u64;
        }
        Ok(())
    }
}

/// A destination's part of the one sync loop (icecore-node's `tier::Sync`, the SyncLoop model):
/// the streams it is first fresh node of within its look (`deadline`), a takeover's look first
/// (`look_first`: `Dest::pass` runs no log until `sweep`), and a copy of a dedup id the archive
/// holds put with its event dropped.
struct Own<'a> {
    d: &'a Dest,
    node: &'a Node,
    p: &'a mut Pass,
    /// The logs with a batch replaced as the pass began (`Dest::again`).
    again: BTreeMap<LogId, u64>,
    /// The log's dedup window and cap (`prepare`); None: nothing dropped.
    dedup: Option<(Duration, usize)>,
}

impl Dest {
    fn owner<'a>(&'a self, node: &'a Node, p: &'a mut Pass) -> Own<'a> {
        Own {
            d: self,
            node,
            p,
            again: BTreeMap::new(),
            dedup: None,
        }
    }
}

impl Owner for Own<'_> {
    type Packer = Dest;
    fn packer(&self) -> &Dest {
        self.d
    }
    fn until(&self) -> Option<Instant> {
        self.p.until
    }
    // Resume: a PUT not known put sends the node to look at everything again
    fn forget(&mut self) {
        self.p.swept = None;
    }
    fn compacts(&self, pack: &Pack) -> bool {
        Dest::compacts(self.node.local.cfg.id, self.p, pack.owner)
    }
    async fn ends(&mut self, _: &LocalNode, log: &LogId) -> Result<Option<(u64, u64)>> {
        self.d.ends(self.node, log).await
    }
    fn again(&mut self, log: &LogId) -> Option<u64> {
        let seq = *self.again.get(log)?;
        let mut again = self.d.again.lock();
        if again.get(log) == Some(&seq) {
            again.remove(log);
        }
        Some(seq)
    }
    fn since(&mut self) -> &mut BTreeMap<LogId, (u64, bool)> {
        &mut self.p.since
    }
    // (rule `index`: a stream with a dedup window has its ids indexed, `from_archive` at the
    // first look at it of this archive epoch; a tier stream's chunks are as the node holds
    // them, its cold reads' bytes, O4)
    async fn prepare(&mut self, _: &LocalNode, log: &LogId) -> Result<()> {
        let local = &self.node.local;
        let tier = local.tier_class(&log.stream);
        self.dedup = (local.cfg.dedup_window_ms)
            .filter(|_| !tier)
            .map(|w| (Duration::from_millis(w), local.cfg.dedup_max_entries));
        if let Some(d) = self.dedup
            && (self.p.ids.get(&log.stream)).is_none_or(|i| i.epoch != self.p.epoch)
        {
            let ids = self.d.index(self.node, &log.stream, d, self.p).await?;
            self.p.ids.insert(log.stream.clone(), ids);
        }
        Ok(())
    }
    // (a copy of an id the archive holds is put with its event dropped: identity and
    // sequences stay, `Batch::without`)
    fn bytes(&mut self, log: &LogId, b: Batch, came: Option<u64>) -> Result<Bytes> {
        let Some((d, ids)) = self.dedup.zip(self.p.ids.get_mut(&log.stream)) else {
            return Ok(b.bytes);
        };
        let stats = &self.d.stats;
        let first = b.id.first_seq;
        let copy = |i: usize| copy_of(log, first + i as u64);
        let drop: Vec<bool> = (b.keys().enumerate())
            .map(|(i, k)| k.is_some_and(|k| ids.other(k, copy(i), came, d, &stats.ids_dropped)))
            .collect();
        let n = drop.iter().filter(|&&x| x).count() as u64;
        stats.late_copies.fetch_add(n, Relaxed);
        b.without(&drop)
    }
    fn doomed(&mut self) -> &mut Vec<(Instant, Path)> {
        &mut self.p.doomed
    }
}

/// Where a restore reads a chunk: its pack and offset, with the generation the pack's index
/// gives it and where the log began when it was put.
#[derive(Clone)]
struct Src {
    era: u32,
    begin: u64,
    at: (Path, u64),
}

impl Src {
    /// The chunk as the judge of what is live takes it (`Stored`).
    fn held(&self, name: &Name) -> Held {
        Held {
            from: name.from,
            to: name.to,
            begin: self.begin,
            era: self.era,
            at: usize::MAX,
        }
    }
}

/// What a pass is to look at, beside what it finds by itself: the logs with something
/// appended since the last pass.
#[derive(Default)]
struct Noted {
    logs: BTreeSet<LogId>,
    /// The WAL's end at the pass's sync: what lies below it is fsynced.
    synced: Lsn,
}

/// The node's archive: its destinations, and what is waiting for a pass.
pub struct Archive {
    pub interval: Duration,
    takeover_ms: i64,
    pub dests: BTreeMap<String, Dest>,
    /// Passes that found a tenant naming a destination this node's config lacks.
    pub unconfigured: AtomicU64,
    /// Logs appended to since a pass archived them.
    pub dirty: icecore_node::tier::Dirty,
    /// Deleted tenants' ids a restore knows of beside what its stores hold: those of the
    /// config's archive, for a restore from a store given by url (`restore --from`).
    pub also_deleted: BTreeSet<String>,
    /// Settle: whether the node left (`leave`), held by each pass for as long as it runs.
    left: tokio::sync::Mutex<bool>,
}

impl Archive {
    pub fn open(cfg: &ObjectStoreConfig) -> Result<Archive> {
        let takeover_ms = cfg.takeover_ms.unwrap_or(TAKEOVER_MS);
        // Deadline: a pass's look holds three quarters of `takeover_ms` after its heartbeat,
        // and a call that puts is made only if its deadline ends within it; the heartbeat
        // and its listing take two calls of their own
        ensure!(
            2 * cfg.timeout_ms < takeover_ms * 3 / 4 && cfg.interval_ms < takeover_ms,
            "object_store: takeover_ms ({takeover_ms}) must be longer than interval_ms ({}), \
             and three quarters of it longer than two of timeout_ms ({})",
            cfg.interval_ms,
            cfg.timeout_ms
        );
        let default = Destination {
            url: cfg.url.clone(),
            options: cfg.options.clone(),
        };
        let mut dests = BTreeMap::new();
        let named = cfg.destinations.iter().map(|(n, d)| (&**n, d));
        for (name, d) in std::iter::once((DEFAULT, &default)).chain(named) {
            ensure!(
                crate::control::is_id(name) && (dests.is_empty() || name != DEFAULT),
                "object_store: a destination's name is 1 to 32 of a-z, 0-9 and -, and not \
                 {DEFAULT:?}: {name:?}"
            );
            dests.insert(name.to_string(), Dest::open(name, d, cfg)?);
        }
        Ok(Archive {
            interval: Duration::from_millis(cfg.interval_ms.max(1)),
            takeover_ms: takeover_ms as i64,
            dests,
            unconfigured: AtomicU64::new(0),
            dirty: Default::default(),
            also_deleted: Default::default(),
            left: Default::default(),
        })
    }

    /// The Archive model's Leave (SIGTERM's drain, `Node::drain`): the pass in flight ends
    /// first and none begins after (Settle), then this node's heartbeat goes from each
    /// destination, so that the next fresh node of each stream's list archives and exports it
    /// from its next look rather than `takeover_ms` later. One not removed lapses as a
    /// crashed node's does.
    pub async fn leave(&self, me: u32) -> Result<()> {
        *self.left.lock().await = true;
        let mut first = Ok(());
        for d in self.dests.values() {
            // (the export goes by the look: no stream is this node's from here)
            *d.look.lock() = Default::default();
            first = first.and(d.delete_object(&d.beat_path(me)).await);
        }
        first
    }

    /// Every destination's PUTs wait for the node's upload limit (`obj::Uploads`), the one its
    /// uploader and export share.
    pub fn share(&mut self, uploads: Option<Arc<obj::Uploads>>) {
        for d in self.dests.values_mut() {
            d.uploads = uploads.clone();
        }
    }

    /// A batch of `log` is durable here (`Node::durable`): the next pass looks at the log.
    pub fn note(&self, log: &LogId) {
        self.dirty.note(log);
    }

    /// The stream was deleted here below some epoch, at `at` (ms): the next pass looks at
    /// its logs.
    pub fn note_deleted(&self, stream: &str, at: u64) {
        for d in self.dests.values() {
            d.deleted.note_at(&stream.to_string(), at);
        }
    }

    /// The batch of `log` at `seq` was replaced by other bytes (`Node::replace_with`): in
    /// each destination, the log's chunks from the one that holds it are put again.
    pub fn note_replaced(&self, log: &LogId, seq: u64) {
        for d in self.dests.values() {
            let mut again = d.again.lock();
            let at = again.entry(log.clone()).or_insert(seq);
            *at = (*at).min(seq);
        }
        self.note(log);
    }

    /// One pass: every destination by itself, so that one that does not answer holds up
    /// no other. The first error of any is returned, and counted where it was.
    pub async fn pass(&self, node: &Node) -> Result<()> {
        // (Settle: none once the node left, and `leave` waits for this one)
        let left = self.left.lock().await;
        if *left {
            return Ok(());
        }
        // Synced: nothing a chunk holds can be taken back by a crash, as no chunk holds what
        // was logged past the sync (the Archive model, Bound)
        let synced = node.local.wal.sync().await?;
        let noted = self.dirty.noted();
        up(node).lift(&node.local);
        let work = Noted {
            logs: noted.1.keys().cloned().collect(),
            synced,
        };
        // a tenant that names a destination this node's config lacks is archived nowhere,
        // and never in another's place
        let nowhere = |l: &&LogId| {
            let dest = node.archive_dest(&l.stream);
            dest.is_some_and(|d| !d.is_empty() && !self.dests.contains_key(&d))
        };
        // (a deleted tenant's streams, and a node's own, go nowhere: they wait for nothing)
        let none = |l: &&LogId| node.archive_dest(&l.stream).is_some_and(|d| d.is_empty());
        self.dirty.settle(work.logs.iter().filter(none), &noted);
        let mut first = None;
        if let Some(log) = work.logs.iter().find(nowhere) {
            self.unconfigured.fetch_add(1, Relaxed);
            first = Some(anyhow::anyhow!(
                "{:?}: its tenant names an archive destination that this node's config \
                 lacks; it is not archived",
                log.stream
            ));
        }
        let passes = self.dests.values().map(|d| async {
            let passed = d.pass(node, self.takeover_ms, &work).await;
            if passed.is_err() {
                d.stats.failures.fetch_add(1, Relaxed);
            }
            self.dirty.settle(passed.iter().flatten(), &noted);
            let named = |e: anyhow::Error| e.context(format!("destination {:?}", d.name));
            passed.map(|_| ()).map_err(named)
        });
        for passed in futures::future::join_all(passes).await {
            first = first.or(passed.err());
        }
        // (every destination looked at everything: `REMOTE` names what the store holds of the
        // tier logs the node holds, a restart's too, `Uploader::adopted`)
        let mut swept = first.is_none();
        for d in self.dests.values() {
            swept &= d.pass.lock().await.swept.is_some();
        }
        if swept {
            node.local
                .store
                .db()
                .set_adopted()
                .map_err(anyhow::Error::msg)?;
        }
        for d in self.dests.values() {
            if let Err(e) = d.remove_stale(node, self).await {
                d.stats.failures.fetch_add(1, Relaxed);
                first = first.or(Some(e.context(format!("destination {:?}", d.name))));
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// The archive's series (the design notes), one sample a destination.
    pub fn metrics(&self, node: &Node, out: &mut String) {
        let now = crate::store::now_ms();
        type Of = fn(&Stats) -> &AtomicU64;
        let series: [(&str, Of); 12] = [
            ("chunks", |s| &s.chunks),
            ("bytes", |s| &s.bytes),
            ("skipped", |s| &s.skipped),
            ("unknown_starts", |s| &s.unknown_starts),
            ("late_copies", |s| &s.late_copies),
            ("ids_dropped", |s| &s.ids_dropped),
            ("pruned_chunks", |s| &s.pruned),
            ("failures", |s| &s.failures),
            ("takeovers", |s| &s.takeovers),
            ("sweeps", |s| &s.sweeps),
            ("packs", |s| &s.packs),
            ("compacted_packs", |s| &s.compacted),
        ];
        for (name, of) in series {
            out.push_str(&format!("# TYPE icecore_archive_{name}_total counter\n"));
            for d in self.dests.values() {
                let (dest, v) = (&d.name, of(&d.stats).load(Relaxed));
                let sample = format!("icecore_archive_{name}_total{{destination=\"{dest}\"}} {v}\n");
                out.push_str(&sample);
            }
        }
        // the recovery point: how long ago the oldest batch was logged that this node has
        // not yet archived, or found to be another node's to archive (a stream whose
        // destination the node cannot say yet waits under the default's)
        let mut oldest: BTreeMap<String, u64> = BTreeMap::new();
        for (log, at) in self.dirty.all() {
            let dest = node.archive_dest(&log.stream);
            let since = oldest.entry(dest.unwrap_or(DEFAULT.into())).or_insert(at);
            *since = (*since).min(at);
        }
        out.push_str("# TYPE icecore_archive_lag_seconds gauge\n");
        for d in self.dests.values() {
            let lag = match oldest.get(&d.name) {
                None => 0.0,
                Some(since) => now.saturating_sub(*since).max(1) as f64 / 1000.0,
            };
            let dest = &d.name;
            let sample = format!("icecore_archive_lag_seconds{{destination=\"{dest}\"}} {lag}\n");
            out.push_str(&sample);
        }
        out.push_str("# TYPE icecore_archive_pack_live_ratio gauge\n");
        for d in self.dests.values() {
            let ratio = d.stats.live_permille.load(Relaxed) as f64 / 1000.0;
            let dest = &d.name;
            out.push_str(&format!(
                "icecore_archive_pack_live_ratio{{destination=\"{dest}\"}} {ratio}\n"
            ));
        }
        if let Some(u) = node
            .local
            .uploader
            .as_ref()
            .and_then(|u| u.uploads.as_ref())
        {
            u.metrics(out);
        }
        let unconfigured = self.unconfigured.load(Relaxed);
        out.push_str(&format!(
            "# TYPE icecore_archive_unconfigured_total counter\n\
             icecore_archive_unconfigured_total {unconfigured}\n"
        ));
    }

    /// When the oldest delete was made that a destination's pass has yet to look at (ms).
    pub fn oldest_deleted(&self) -> Option<u64> {
        let each = self
            .dests
            .values()
            .map(|d| d.deleted.all().into_iter().map(|d| d.1).min());
        each.flatten().min()
    }

    /// Restores an empty `node` from the archive (the Archive model, Restore): every writer log
    /// of the streams that are the node's by its list (and of `tenant` alone, if given),
    /// from every destination, each under its identity as a repair's batches are
    /// (`Node::take`), and each told where it begins (`Node::begin_at`).
    ///
    /// Begin, Verify: of a log the run of chunks that reaches its newest sequence is
    /// taken, from where the newest chunk says the log begins. A chunk of that run that
    /// does not read, with no other that holds its sequences, fails the restore; so does
    /// a run whose lowest chunk says the log began below it while the store lists chunks
    /// under the hole (an object is missing). `lossy`: it goes on, and `Restored::unread`
    /// lists what it passed over. An error that is the store's own fails it either way.
    pub async fn restore(
        &self,
        node: &Node,
        tenant: Option<&str>,
        lossy: bool,
    ) -> Result<Restored> {
        let mut out = Restored::default();
        ensure!(
            node.local.store.durable_len() == 0,
            "node {}'s data directory is not empty: a restore is into an empty node (empty \
             the directory to run one again)",
            node.local.cfg.id
        );
        // What the restored state says (`Archive::tenants`): a deleted tenant's streams are
        // not restored, and a tenant's from the destination its record names alone (one it
        // named before keeps what it held then: a stream deleted or trimmed since would
        // come back). A scope of no tenant the state knows is taken where it is.
        // A store given by url alone (`restore --from`) is the destination of whatever it
        // holds. A scope no tenant has is a stream of no tenant's (a client's token may
        // name `<id>/...` for any id), and is taken; a deleted tenant's never.
        let homes = self.homes(tenant, lossy).await?;
        // (`homes.deleted` holds the config's too: `Archive::tenants`)
        let gone = |t: &str| homes.deleted.contains(t);
        let from = |d: &Dest, log: &LogId, moved: &BTreeMap<String, Path>| match scope(&log.stream)
        {
            "_" => true,
            t if gone(t) => false,
            // (a `moved` mark is honoured only where the record does not name this
            // destination: one moved back keeps it until a look at everything removes it)
            t if homes.named.contains_key(t) => {
                let named = homes.named[t].as_deref().unwrap_or(DEFAULT);
                named == d.name || (!self.dests.contains_key(named) && !moved.contains_key(t))
            }
            t => !moved.contains_key(t),
        };
        for d in self.dests.values() {
            let dir = match tenant {
                Some(t) => d.prefix.clone().join(t),
                None => d.prefix.clone(),
            };
            let listing = d.list(&dir).await?;
            // (a name the archive did not write is not passed over: it may be a chunk
            // someone renamed, and a restore without it would be short without a word)
            if let Some(path) = listing.other.first() {
                anyhow::bail!("{path}: not the archive's");
            }
            // (a pack cut short holds sequences no index names: a restore without them may be
            // short, and says so)
            if let Some(path) = listing.torn_packs.first() {
                let what = format!("{path}: a pack cut short, whose logs' chunks are not read");
                ensure!(lossy, "{what}; --lossy restores what reads without it");
                out.unread.push(what);
            }
            // (each pack's index names its logs' chunks and marks; a log whose delete it holds
            // is not restored, and of each sequence the newest generation is taken,
            // icecore-models `archive_pack` `gone_filter`, `era_wins`)
            let mut views: BTreeMap<LogId, (Stored, Vec<(Name, Src)>)> = BTreeMap::new();
            for (i, (path, size)) in listing.packs.iter().enumerate() {
                let Some(index) = passed(d.read_index(path, *size).await, lossy)? else {
                    out.unread
                        .push(format!("{path}: a pack whose index does not read"));
                    continue;
                };
                for (log, entry) in index.0 {
                    // (no object holds two tenants' data: a pack that names a log of another
                    // scope than its own is not the archive's)
                    if d.scope_of(path).as_deref() != Some(scope(&log.stream)) {
                        anyhow::bail!("{path}: not the archive's (it names {:?})", log.stream);
                    }
                    let (view, chunks) = views.entry(log).or_default();
                    match entry {
                        Entry::Chunk {
                            from,
                            to,
                            begin,
                            era,
                            off,
                            len,
                        } => {
                            view.chunks.push(Held {
                                from,
                                to,
                                begin,
                                era,
                                at: i,
                            });
                            let at = (path.clone(), off);
                            chunks.push((Name { from, to, len }, Src { era, begin, at }));
                        }
                        Entry::Floor(floor) => view.floors.push((floor, i)),
                        Entry::Tomb => view.tombs.push(i),
                    }
                }
            }
            for (log, (view, mut chunks)) in views {
                // (of two chunks of the same sequences, the longer first: one may hold a batch
                // with a copy's event dropped, the other the batch whole, an earlier change's review)
                let longer = |c: &(Name, Src)| (c.0.from, c.0.to, std::cmp::Reverse(c.0.len));
                chunks.sort_by_key(longer);
                if node.holds(&log.stream) && !view.tomb() && from(d, &log, &listing.moved) {
                    d.restore_log(node, &log, &chunks, &view, lossy, &mut out)
                        .await?;
                }
            }
        }
        node.local.checkpoint().await?;
        Ok(out)
    }
}

/// A destination's calls, on a `file://` store.
#[cfg(test)]
mod model {
    use super::*;


    /// Why (the Archive model's Leave, rule Settle): a node told to stop (SIGTERM) held its
    /// streams' archive and export for `takeover_ms` after it was gone, until its heartbeat
    /// lapsed. Draining, it waits for its pass in flight, removes its heartbeat, and passes
    /// no more: the next node of each list goes on at its next look.
    #[cfg(all(feature = "enterprise", feature = "export"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_drains_hands_its_streams_on_at_the_next_look() {
        let (data, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = icecore_node::test_util::single(0, "a", data.path().into(), "t".into());
        c.peers = vec![crate::node::PeerConfig {
            id: 1,
            domain: "d1".into(),
            addr: "tcp://127.0.0.1:7001".parse().unwrap(),
        }];
        let o = serde_json::json!({ "url": format!("file://{}", store.path().display()) });
        let o: ObjectStoreConfig = serde_json::from_value(o).unwrap();
        c.object_store = Some(o.clone());
        let node = Node::open(c).await.unwrap();
        let beat = store.path().join("_/nodes/0");
        let _ = node.archive_pass().await;
        assert!(beat.exists(), "its heartbeat");
        let other = Archive::open(&o).unwrap();
        let (d1, mut p1) = (&other.dests[DEFAULT], Pass::default());
        d1.beat(1, 30_000, &mut p1).await.unwrap();
        assert!(!d1.first(1, &[0, 1]), "node 0 is first");
        // Settle: a pass in flight (held after its heartbeat) ends before the heartbeat goes
        let d0 = &node.archive.as_ref().unwrap().dests[DEFAULT];
        let gate = Gate::default();
        d0.faults.lock().gates.insert("beat", gate.clone());
        let passing = tokio::spawn({
            let node = node.clone();
            async move { node.archive_pass().await }
        });
        gate.reached.notified().await;
        let leaving = tokio::spawn({
            let node = node.clone();
            async move { node.drain().await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!leaving.is_finished(), "left with its pass in flight");
        assert!(beat.exists());
        gate.go.notify_one();
        let _ = passing.await.unwrap();
        leaving.await.unwrap().unwrap();
        assert!(!beat.exists(), "its heartbeat is gone");
        // (and it passes no more: its heartbeat stays gone)
        let _ = node.archive_pass().await;
        assert!(!beat.exists(), "a pass after the drain beat again");
        // the next node is first at its next look, well before `takeover_ms` (its look holds
        // 3/4 of the bound less a call's 10 s deadline: at 30 s, a runner that stalls this
        // test 12.5 s found the look lapsed, holding 0 ns more, on CI)
        d1.beat(1, 600_000, &mut p1).await.unwrap();
        // (with the look: who is fresh, whether it waits for a handover, and how long it still
        // holds less a call's deadline; it failed once on CI with the codes alone)
        let look = d1.look.lock().clone();
        let left = look
            .2
            .map(|u| u.saturating_duration_since(d1.now() + d1.deadline));
        assert!(
            d1.first(1, &[0, 1]),
            "node 1 took over at its next look: fresh {:?}, waits {}, holds {left:?} more",
            look.0,
            look.1
        );
    }

    /// Why: a drain that cannot remove its heartbeat (the store refuses) still drains: the
    /// heartbeat lapses as a crashed node's does, and the next node takes over by the bound.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_whose_heartbeat_is_not_removed_still_drains() {
        let (data, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = icecore_node::test_util::single(0, "a", data.path().into(), "t".into());
        c.peers = vec![crate::node::PeerConfig {
            id: 1,
            domain: "d1".into(),
            addr: "tcp://127.0.0.1:7001".parse().unwrap(),
        }];
        let o = serde_json::json!({ "url": format!("file://{}", store.path().display()) });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        let node = Node::open(c).await.unwrap();
        let _ = node.archive_pass().await;
        let archive = node.archive.as_ref().unwrap();
        archive.dests[DEFAULT].faults.lock().refuse_deletes = true;
        assert!(archive.leave(0).await.is_err(), "the store refused");
        let drained = tokio::time::timeout(Duration::from_secs(10), node.drain()).await;
        assert!(matches!(drained, Ok(Ok(()))), "{drained:?}");
        assert!(store.path().join("_/nodes/0").exists(), "left to lapse");
    }

    /// Why: in a test, an answer is lost only by a test's fault (`Faults`). A local store
    /// answers late only when the machine stalls: CI an earlier change's runner froze ~2 minutes, a
    /// call outlived the 120 s guard, and model_archive took the late answer for a lost one.
    /// A real hang is still seen, as a test that never ends.
    #[tokio::test(start_paused = true)]
    async fn a_test_s_store_that_answers_late_has_answered() {
        let late = async {
            tokio::time::sleep(Duration::from_secs(600)).await;
            Ok(7)
        };
        let answer = call(Duration::from_millis(50), late, &Hooks::default()).await;
        assert_eq!(answer.ok(), Some(7));
    }

    /// A store's config with `timeout_ms`, and compaction's old packs removed at once.
    fn timed(timeout_ms: u64) -> ObjectStoreConfig {
        let c = serde_json::json!({
            "url": "memory:///", "timeout_ms": timeout_ms, "compact_grace_ms": 0,
        });
        serde_json::from_value(c).unwrap()
    }

    fn chunk(log: &LogId, payload: &[u8]) -> (Name, Bytes) {
        let batch = Batch::encode(log, 0, &[(0, payload)]).unwrap();
        let bytes = encode_chunk(log, 0, 1, 0, &[batch], &[0]);
        let name = Name {
            from: 0,
            to: 1,
            len: bytes.len() as u64,
        };
        (name, bytes.into())
    }



    /// Why: a restore reads a chunk whole into memory. It takes nothing larger than a
    /// chunk can be (`CHUNK_BYTES` and the batch that ends past it, at most a frame),
    /// whatever lies under a name, and refuses nothing a chunk can be.
    #[tokio::test]
    async fn an_object_is_read_up_to_the_largest_a_chunk_can_be_and_no_larger() {
        let dir = tempfile::tempdir().unwrap();
        let d = Destination {
            url: format!("file://{}", dir.path().display()),
            options: Default::default(),
        };
        let dest = Dest::open(DEFAULT, &d, &timed(10_000)).unwrap();
        let largest = (CHUNK_BYTES + 2 * crate::proto::MAX_FRAME_BYTES) as u64;
        for (size, read) in [(largest, true), (largest + 1, false)] {
            let file = std::fs::File::create(dir.path().join("x")).unwrap();
            file.set_len(size).unwrap();
            let got = dest.get(&dest.prefix.clone().join("x")).await;
            assert_eq!(got.is_ok(), read, "{size}");
            if read {
                assert_eq!(got.unwrap().unwrap().len() as u64, size);
            }
        }
    }

    /// Why (the SyncLoop model's `deadline`, the review's find): a pack's PUT may wait its
    /// turn under the upload limit, so the look is asked once the turn comes, not before: a
    /// PUT whose turn comes after the look stops holding is not made (another node may archive
    /// the stream by then), however long the wait.
    #[tokio::test]
    async fn a_pack_whose_turn_comes_after_the_look_is_not_put() {
        let dir = tempfile::tempdir().unwrap();
        let d = Destination {
            url: format!("file://{}", dir.path().display()),
            options: Default::default(),
        };
        let mut dest = Dest::open(DEFAULT, &d, &timed(100)).unwrap();
        dest.uploads = obj::Uploads::new(Some(2_000), 0);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let noise: Vec<u8> = (0..2_000).map(|_| rand::random()).collect();
        let (name, bytes) = chunk(&log, &noise);
        let item = Item::Chunk {
            from: name.from,
            to: name.to,
            begin: 0,
            era: 0,
            bytes,
        };
        let items = [(log, item)];
        let until = Some(crate::clock::now() + Duration::from_millis(500));
        // (the first goes at once, and leaves a second of the limit's to pay)
        dest.put_pack(1, "_", (&items, false), until).await.unwrap();
        assert!(dest.put_pack(1, "_", (&items, false), until).await.is_err());
        let packs = std::fs::read_dir(dir.path().join("_/pack"))
            .unwrap()
            .count();
        assert_eq!(packs, 1, "the late one is not put");
    }

    /// Why: a call that puts or removes may last its whole deadline, so it is made only
    /// if now plus that deadline ends before the look stops holding: a look that holds
    /// for less than a deadline more refuses it, one that holds well past it does not,
    /// and a test's call outside a pass is always made (Deadline).
    #[test]
    fn a_call_is_made_only_if_its_whole_deadline_ends_before_the_look_stops_holding() {
        let d = Destination {
            url: "memory:///".into(),
            options: Default::default(),
        };
        let dest = Dest::open(DEFAULT, &d, &timed(60_000)).unwrap();
        let now = crate::clock::now();
        let minute = Duration::from_secs(60);
        assert!(dest.within(None).is_ok());
        assert!(dest.within(Some(now + minute / 2)).is_err());
        assert!(dest.within(Some(now + minute * 3)).is_ok());
    }

    /// Why: compaction judges from what the packs it knows hold (`Packs::view`): a pack removed
    /// takes its chunks and its marks with it, or a tomb or a floor of a pack that is gone would
    /// go on deciding what is dead.
    #[test]
    fn a_pack_removed_takes_its_chunks_and_marks_out_of_the_view() {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let chunk = Entry::Chunk {
            from: 0,
            to: 2,
            begin: 0,
            era: 0,
            off: 0,
            len: 1,
        };
        let mut packs = Packs::default();
        let marks = vec![(log.clone(), Entry::Tomb), (log.clone(), Entry::Floor(1))];
        let a = packs.add(Path::from("_/pack/1-0-0.9"), 9, (marks, false));
        let b = packs.add(
            Path::from("_/pack/2-0-1.9"),
            9,
            (vec![(log.clone(), chunk)], false),
        );
        let v = &packs.view[&log];
        assert!(v.tomb() && v.floors.len() == 1 && v.chunks.len() == 1);
        packs.remove(a);
        let v = &packs.view[&log];
        assert!(!v.tomb() && v.floors.is_empty() && v.chunks.len() == 1);
        packs.remove(b);
        assert!(packs.view[&log].chunks.is_empty());
    }

    /// Why: the deletion bound with a node gone (icecore-models `archive_pack`, `owners`). Its
    /// packs are the first fresh node's to compact, and a tomb another node puts after that
    /// node's look at everything reaches them at its next pass: it looks at their scopes' packs,
    /// finds the tomb, and puts the gone node's pack again without the log (the tomb's own pack
    /// is its fresh owner's). A node that is not the first fresh one does not look.
    #[tokio::test]
    async fn the_first_fresh_node_finds_a_tomb_for_a_gone_node_s_pack_within_a_pass() {
        let dir = tempfile::tempdir().unwrap();
        let d = Destination {
            url: format!("file://{}", dir.path().display()),
            options: Default::default(),
        };
        let dest = Dest::open(DEFAULT, &d, &timed(2_000)).unwrap();
        let log = |w: &str| LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        };
        let item = |log: &LogId| {
            let (name, bytes) = chunk(log, b"bytes");
            let (from, to) = (name.from, name.to);
            Item::Chunk {
                from,
                to,
                begin: 0,
                era: 0,
                bytes,
            }
        };
        let (gone, kept) = (log("gone"), log("kept"));
        // node 7 put the pack, and is gone; this node (0) looked at it
        let pack = vec![(gone.clone(), item(&gone)), (kept.clone(), item(&kept))];
        let (path, _) = dest.put_pack(7, "_", (&pack, false), None).await.unwrap();
        let data = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", data.path().into(), "t".into());
        let o = serde_json::json!({ "url": d.url, "compact_grace_ms": 0 });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        let node = Node::open(c).await.unwrap();
        let mut p = Pass {
            away: ["_".to_string()].into(),
            ..Default::default()
        };
        // then another node puts the log's tomb
        let (tomb, _) = dest
            .put_pack(1, "_", (&[(gone.clone(), Item::Tomb)], false), None)
            .await
            .unwrap();
        let listed = || async {
            let all = dest.list_objects(&dest.prefix.clone().join("_")).await;
            all.unwrap()
                .into_iter()
                .map(|m| m.location)
                .collect::<Vec<Path>>()
        };
        p.fresh = [0, 1].into();
        dest.refresh_stale(&node, 1, &mut p).await.unwrap();
        assert_eq!(listed().await.len(), 2, "not the first fresh: no look");
        p.wait = [(1, 0)].into();
        dest.refresh_stale(&node, 0, &mut p).await.unwrap();
        assert_eq!(listed().await.len(), 2, "waiting (Handover): no look");
        p.wait.clear();
        dest.refresh_stale(&node, 0, &mut p).await.unwrap();
        let left = listed().await;
        assert!(!left.contains(&path), "the gone node's pack is put again");
        // (the tomb's pack is node 1's, which is fresh: it is its to compact)
        assert!(left.contains(&tomb));
        assert_eq!(left.len(), 2, "{left:?}");
        let new = left.iter().find(|l| **l != tomb).unwrap();
        let again = dest.get_object(new, MAX_PACK).await.unwrap().unwrap().1;
        let index = pack_index(&again, again.len() as u64).unwrap();
        assert_eq!(index.len(), 1);
        assert_eq!(index[0].0, kept);
    }

    /// Why: a crash between a rewrite's put and the old pack's delete leaves the old pack's
    /// live chunks in both, and its next rewrite puts them a third time (icecore-models
    /// `archive_pack`, `dedupe`). Compaction drops a chunk a later pack of this node's holds as
    /// it is, so one copy stays; never for a copy in another node's pack, which that node may
    /// drop meanwhile.
    #[tokio::test]
    async fn a_chunk_a_later_pack_of_the_node_s_holds_is_compacted_away() {
        let dir = tempfile::tempdir().unwrap();
        let d = Destination {
            url: format!("file://{}", dir.path().display()),
            options: Default::default(),
        };
        let dest = Dest::open(DEFAULT, &d, &timed(2_000)).unwrap();
        let log = |w: &str| LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        };
        let item = |log: &LogId| {
            let (name, bytes) = chunk(log, b"bytes");
            let (from, to) = (name.from, name.to);
            let (begin, era) = (0, 0);
            (
                log.clone(),
                Item::Chunk {
                    from,
                    to,
                    begin,
                    era,
                    bytes,
                },
            )
        };
        let (x, y, z) = (log("x"), log("y"), log("z"));
        let mut view = Packs::default();
        let mut packs = vec![];
        for (node, items) in [
            (0, vec![item(&x), item(&y)]),
            (0, vec![item(&x)]),
            // (z's copy is node 7's: not this node's to judge by)
            (0, vec![item(&z)]),
            (7, vec![item(&z)]),
        ] {
            let (path, bytes) = dest
                .put_pack(node, "_", (&items, false), None)
                .await
                .unwrap();
            view.note(path.clone(), &bytes).unwrap();
            packs.push(path);
        }
        // (node 0's own: node 7 is fresh)
        let ids = (0..3).collect();
        Packer::compact(&dest, 0, &mut view, ids, true, None)
            .await
            .unwrap();
        dest.reap(&mut view, None).await.unwrap();
        let left: Vec<Path> = (dest.list_objects(&dest.prefix.clone().join("_")).await)
            .unwrap()
            .into_iter()
            .map(|m| m.location)
            .collect();
        assert!(!left.contains(&packs[0]), "x is in a later pack: put again");
        assert!(packs[1..].iter().all(|p| left.contains(p)), "{left:?}");
        assert_eq!(left.len(), 4, "{left:?}");
        let new = left.iter().find(|l| !packs.contains(l)).unwrap();
        let again = dest.get_object(new, MAX_PACK).await.unwrap().unwrap().1;
        let index = pack_index(&again, again.len() as u64).unwrap();
        let logs: Vec<LogId> = index.into_iter().map(|e| e.0).collect();
        assert_eq!(logs, [y]);
    }
}

/// The archive's formats: what was encoded is what decodes, and nothing else does.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;




    proptest! {
        /// Why: a restore told to go on past what does not read (`lossy`) must still stop
        /// when the store itself does not answer: that says nothing of what it holds.
        #[test]
        fn a_store_that_does_not_answer_is_never_passed_over(lossy: bool, x: u8) {
            prop_assert_eq!(passed(Ok(x), lossy).unwrap(), Some(x));
            let object = || Err::<u8, _>(anyhow::anyhow!("checksum mismatch"));
            prop_assert_eq!(passed(object(), lossy).ok(), lossy.then_some(None));
            let store = || Err::<u8, _>(anyhow::Error::from(lost()));
            prop_assert!(passed(store(), lossy).is_err());
        }
    }
}

#[cfg(kani)]
mod proofs {
    use icecore_node::archive::{Entry, walk_index};

    /// `walk_index` on `b`: never a panic, and what it accepts says chunks in order from `end`,
    /// within the pack, the last ending at its end, each of a sequence at least and begun no
    /// later than its first.
    fn holds(b: &[u8], end: u64, size: u64) {
        let mut at = end;
        let walked = walk_index(b, end, size, |_, _, _, e| {
            if let Entry::Chunk {
                from,
                to,
                begin,
                off,
                len,
                ..
            } = e
            {
                assert!(begin <= from && from < to);
                assert!(off == at && off + len <= size);
                at = off + len;
            }
        });
        if walked.is_some() {
            assert!(at == size);
        }
    }

    /// Any bytes past the index's checksum, up to an index of a chunk of a log with names of a
    /// byte each, or of several marks.
    #[kani::proof]
    #[kani::unwind(8)]
    fn any_index_is_refused_or_holds() {
        let b: [u8; 56] = kani::any();
        let (n, end, size): (usize, u64, u64) = (kani::any(), kani::any(), kani::any());
        kani::assume(n <= b.len());
        holds(&b[..n], end, size);
    }
}

/// The archive's index of ids (`Ids`) against a reference that keeps them in order.
#[cfg(test)]
mod props_ids {
    use super::*;
    use proptest::prelude::*;

    /// Why: the index's cap bounds its memory: an id it let go (counted) is held no more, so a
    /// later copy of it is archived again rather than skipped (`MC_dedup_read_index_expired`),
    /// and one let go past two windows from the newest met likewise.
    #[test]
    fn an_id_let_go_is_held_no_more() {
        let (mut ids, dropped) = (Ids::new(0), AtomicU64::new(0));
        let d = (Duration::from_millis(100), 1);
        assert!(!ids.other(b"x", (1, 0), Some(0), d, &dropped));
        assert!(!ids.other(b"y", (1, 1), Some(0), d, &dropped));
        assert_eq!(dropped.load(Relaxed), 1);
        assert!(
            !ids.other(b"x", (2, 0), Some(0), d, &dropped),
            "x was let go at the cap"
        );
        let mut ids = Ids::new(0);
        let d = (Duration::from_millis(100), 100);
        assert!(!ids.other(b"x", (1, 0), Some(1_000), d, &dropped));
        assert!(!ids.other(b"y", (1, 1), Some(1_201), d, &dropped));
        assert!(
            !ids.other(b"x", (2, 0), Some(1_050), d, &dropped),
            "x was let go past the horizon"
        );
        assert!(ids.held.len() <= 2);
        // (within two windows of the newest it is held: a copy of it is skipped)
        let mut ids = Ids::new(0);
        assert!(!ids.other(b"x", (1, 0), Some(1_000), d, &dropped));
        assert!(!ids.other(b"y", (1, 1), Some(1_150), d, &dropped));
        assert!(
            ids.other(b"x", (2, 0), Some(1_050), d, &dropped),
            "x still held"
        );
        // (and exactly a window apart, two events: neither is a copy of the other)
        assert!(
            !ids.other(b"x", (3, 0), Some(1_100), d, &dropped),
            "a window after x"
        );
        assert!(
            !ids.other(b"x", (4, 0), Some(900), d, &dropped),
            "a window before x"
        );
    }

    proptest! {
        /// Why (rules `index`, `identity` and `gap`; an earlier change's review): over copies met in
        /// any order of time (a pass takes logs one after another), the index never skips an
        /// event that is no copy: what it skips lies within the window of a copy of another
        /// batch it kept (a retry of a copy it let go at the cap may be skipped for one such:
        /// the event is archived). One of no known time is never skipped. And met in time
        /// order, under the cap, a copy within the window of the held one is skipped: exact
        /// there.
        #[test]
        fn the_index_skips_only_a_copy_within_the_window_of_one_it_kept(
            // (an id, its copy, when it came: `None`, not known)
            ops in prop::collection::vec(
                (0u8..4, 0u64..3, prop::option::of(0u64..5000)), 1..80),
            window_ms in 1u64..2000,
            cap in 1usize..8,
            sorted in any::<bool>(),
        ) {
            // (a copy came once: met again, a retry, it is at the same time)
            let mut first: std::collections::HashMap<(u8, u64), Option<u64>> = Default::default();
            let mut ops: Vec<_> = (ops.into_iter())
                .map(|(k, c, t)| (k, c, *first.entry((k, c)).or_insert(t)))
                .collect();
            if sorted {
                ops.sort_by_key(|o| o.2);
            }
            let (mut ids, dropped) = (Ids::new(0), AtomicU64::new(0));
            let d = (Duration::from_millis(window_ms), cap);
            let mut kept: Vec<(u8, u64, u64)> = vec![];
            for (k, copy, came) in ops {
                let skipped = ids.other(&[k], (7, copy), came, d, &dropped);
                let Some(t) = came else {
                    prop_assert!(!skipped, "no time known");
                    continue;
                };
                if skipped {
                    let of = kept.iter().any(|&(x, c, at)| x == k && c != copy && t.abs_diff(at) < window_ms);
                    prop_assert!(of, "skipped {} copy {} at {}: no kept copy within the window", k, copy, t);
                } else {
                    // (in time order, under the cap: a copy within the window of the last kept
                    // copy of its id is skipped)
                    let last = kept.iter().rev().find(|h| h.0 == k);
                    if sorted && dropped.load(Relaxed) == 0 && let Some(&(_, c, at)) = last {
                        prop_assert!(c == copy || t.abs_diff(at) >= window_ms,
                            "kept {} copy {} at {} within the window of copy {} at {}", k, copy, t, c, at);
                    }
                    kept.push((k, copy, t));
                }
            }
        }
    }
}
