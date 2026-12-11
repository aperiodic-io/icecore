//! The node's index over its segment log.
//!
//! Every writer log `(stream, writer, epoch)` is an independent sequence space. Batches occupy
//! non-overlapping sequence ranges; an exact retry is idempotent, any other overlap is a
//! conflict. A batch becomes visible (reads, inventory, subscriptions) only once the segment
//! log has made it durable. Payloads are read back through the log's index and tail cache.
//!
//! Two tiers keep RAM independent of retention (a node retains tens of millions of small
//! batches). Batches in the active segment (and pending ones) are in RAM. Once a segment is
//! sealed and every batch in it durable, `absorb` drops its batches from RAM: what stays is per
//! writer log its frontier and, per sealed segment holding its batches, their sequence range;
//! per stream and segment its totals. Their batches are then read from the segment's index file
//! (`Reader::by_key`: one read of the log's run in it), only for the segments whose range
//! covers what is asked.
//!
//! A third keeps RAM independent of the number of streams: a stream with no batch in RAM, unused
//! for a while (`Store::evict`), leaves RAM whole and is a summary on disk (`crate::summary`).
//! Any operation on it puts it back (`Inner::wake`: one read of the summary, no index read).
//! The summaries and a checkpoint are written once per retention pass (`Store::begin_checkpoint`),
//! and a restart replays only the log past the checkpoint (`Store::open`).
//!
//! A consumer replaying retention (`read_cursor`, `cursor_at`, the event-time `read`) reads
//! absorbed segments' indexes on a copy of their metadata, without the store's lock, which
//! every append takes.
//!
//! Limitation: other old lookups (a late retry's `reserve`, `has`/`get`, repair's `log_batches`,
//! retention, `tail`'s chunk of at most 1024 entries) read under the lock: each reads a few
//! segments' runs; waking a dormant stream reads its summary under it. Move them onto a view too
//! if they measurably stall appends.

use crate::proto::{
    Batch, BatchId, Event, Frontier, LogId, decode_log_key, decode_record_key, encode_log_key,
    encode_replacing_key,
};
use crate::smallmap::SmallMap;
use crate::summary::{Checkpoint, Db, LogSum, StreamSum, encode_checkpoint};
use anyhow::Context;
#[cfg(all(test, shuttle))]
use model_shuttle::sync::Mutex;
#[cfg(not(all(test, shuttle)))]
use parking_lot::Mutex;
use icecore_storage::record::Meta;
use icecore_storage::{Lsn, Reader};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use tokio::sync::watch;

mod checkpoint;
mod frontier;
mod inner;
mod memory;
mod read;
mod replay;
mod retention;
mod write;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Pending,
    Durable,
    Failed,
}

/// An entry's LSN until the segment log has made it durable.
const PENDING: Lsn = Lsn::MAX;

/// A batch, keyed by its writer log and first sequence. Its length, count and checksum decide
/// duplicates; its LSN is where its payload is.
#[derive(Clone, Copy, Debug)]
struct Entry {
    lsn: Lsn,
    count: u32,
    /// The batch's identity (`Batch::ident`).
    crc: u64,
    len: u32,
}

impl Entry {
    fn durable(&self) -> bool {
        self.lsn != PENDING
    }
}

/// A durable batch as a stream read sees it.
#[derive(Clone, Copy)]
struct Rec {
    lsn: Lsn,
    ix: u32,
    first: u64,
    e: Entry,
    time: u64,
}

/// A log's batches in one sealed segment: their sequences lie in `lo..hi`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cold {
    pub base: Lsn,
    pub lo: u64,
    pub hi: u64,
}

/// One writer log. Its frontier outlives its batches: once it holds nothing it leaves RAM for a
/// record of its own, and comes back from it when something names it (`Inner::restore`).
struct Log {
    id: LogId,
    /// Its batches in RAM: pending ones and durable ones not yet absorbed.
    batches: SmallMap<u64, Entry>,
    /// The sealed segments holding its other batches, oldest first.
    cold: Vec<Cold>,
    /// The end of the highest batch it forgot (retention, the cap): what an extents arena goes
    /// by (`Store::trimmed`).
    trimmed: u64,
    /// The ranges of sequences it forgot below `trimmed`, ascending and apart (empty: all of
    /// `0..trimmed`): what `reserve` refuses and a cursor passes over. A batch held or never
    /// held between them is not forgotten: one that landed late (a repair, a retry) is read,
    /// and one that never came is taken (the LogFloor model in crates/models/src/store.rs, NeverHeldNotGone). In its
    /// stream's summary (version 6).
    gone: Vec<(u64, u64)>,
    /// Every sequence below this is durable here or gone (kept as batches arrive, so
    /// frontiers, and with them repair, cost O(logs) instead of O(batches)).
    contig: u64,
    /// The end of its furthest durable batch.
    high: u64,
    /// Some of its batches are later in this node's order than ones after them in sequence
    /// (copied forward, or landed late: a repair, a recovered log holding either).
    ooo: bool,
    /// The highest LSN of a record of it (0: not known, a log that left RAM in order or
    /// before summaries kept it): what a delete of it dooms, wherever its trimmed records lie
    /// (`Inner::set_floor`). Its summary keeps it for a log out of order (`LogSum::top`), and
    /// any record indexed since is later than every one before.
    top: Lsn,
    /// At least the append time (ms) of each batch it holds (0: none): a seek to a later time
    /// has nothing to find in it (`Store::cursor_at`). In its stream's summary
    /// (`LogSum::newest`).
    newest: u64,
    /// When it last had news (`Inner::stamp`; 0: none since it came to RAM).
    stamp: u64,
}

impl Log {
    /// From `at`, past a range it forgot that holds `at` (its ranges are apart: one is all).
    fn past_gone(&self, at: u64) -> u64 {
        if self.gone.is_empty() {
            return at.max(self.trimmed);
        }
        let i = self.gone.partition_point(|r| r.1 <= at);
        match self.gone.get(i) {
            Some(&(lo, hi)) if lo <= at => hi,
            _ => at,
        }
    }

    /// Its batches in RAM inside a range it forgot, from `from` on (late ones, copies).
    fn held_in_gone(&self, from: u64) -> impl Iterator<Item = (u64, Entry)> + '_ {
        // (none kept once all from 0 went: `Log::forget`)
        let all = self.gone.is_empty().then_some((0, self.trimmed));
        // (each from `from`: one that ends below it is empty)
        (self.gone.iter().copied().chain(all))
            .flat_map(move |(lo, hi)| {
                let lo = lo.max(from);
                self.batches.range(lo..hi.max(lo))
            })
            .map(|(&s, &e)| (s, e))
    }

    /// Whether it forgot any of `lo..hi`.
    fn went(&self, lo: u64, hi: u64) -> bool {
        if self.gone.is_empty() {
            return lo < self.trimmed;
        }
        let i = self.gone.partition_point(|r| r.1 <= lo);
        self.gone.get(i).is_some_and(|r| r.0 < hi)
    }

    /// The end of its contiguous run: every sequence below is durable here or gone.
    fn contiguous(&self) -> u64 {
        self.past_gone(self.contig)
    }

    /// Forgets `lo..hi`: joined to the ranges it touches, and none kept once all from 0 went.
    fn forget(&mut self, lo: u64, hi: u64) {
        if lo >= hi {
            return;
        }
        if self.gone.is_empty() && self.trimmed > 0 {
            self.gone.push((0, self.trimmed));
        }
        let (i, j) = (
            self.gone.partition_point(|r| r.1 < lo),
            self.gone.partition_point(|r| r.0 <= hi),
        );
        let joined = (self.gone[i..j].iter()).fold((lo, hi), |a, r| (a.0.min(r.0), a.1.max(r.1)));
        self.gone.splice(i..j, [joined]);
        self.trimmed = self.trimmed.max(joined.1);
        if self.gone[0].0 == 0 && self.gone.len() == 1 {
            self.gone = Vec::new();
        }
    }

    /// No batch in RAM, no range in a sealed segment: its frontier is all there is of it, and
    /// it may retire.
    fn holds_nothing(&self) -> bool {
        self.batches.is_empty() && self.cold.is_empty()
    }

    /// Drops its range at `i` and, with its last one, their room: a log that holds nothing in
    /// a sealed segment any more keeps only its frontier until it retires (`tests/capped_memory.rs`).
    fn uncold(&mut self, i: usize) -> Cold {
        let c = self.cold.remove(i);
        if self.cold.is_empty() {
            self.cold = Vec::new();
        }
        c
    }
}

/// The logs in RAM by index: an index is free again once its stream is dormant (`Inner::put`).
#[derive(Default)]
struct Logs(HashMap<u32, Log>);

impl std::ops::Index<usize> for Logs {
    type Output = Log;
    fn index(&self, i: usize) -> &Log {
        &self.0[&(i as u32)]
    }
}

impl std::ops::IndexMut<usize> for Logs {
    fn index_mut(&mut self, i: usize) -> &mut Log {
        self.0.get_mut(&(i as u32)).expect("a log in RAM")
    }
}

impl Logs {
    /// Adds a log at the next index (a view's logs, from 0).
    fn push(&mut self, l: Log) {
        self.0.insert(self.0.len() as u32, l);
    }
}

impl std::ops::Deref for Logs {
    type Target = HashMap<u32, Log>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for Logs {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// A log id's hash, for `Inner::fast`. (Tests keep 2 bits of it: their logs clash often.)
fn log_hash(id: &LogId) -> u64 {
    // (two one-shot hashes, the writer's seeded by the stream's and the epoch: a streaming
    // hasher's state cost more than the names)
    use xxhash_rust::xxh3::{xxh3_64, xxh3_64_with_seed};
    let h = xxh3_64_with_seed(
        id.writer.as_bytes(),
        xxh3_64(id.stream.as_bytes()) ^ id.epoch,
    );
    if cfg!(test) { h % 4 } else { h }
}

/// A hasher of a hash (`log_hash`): `fast` hashes nothing again.
#[derive(Default)]
struct IdHash(u64);

impl std::hash::Hasher for IdHash {
    fn finish(&self) -> u64 {
        self.0
    }
    // (a u64's 8 bytes, as `write_u64` gives them: the hash again, its bytes in order)
    fn write(&mut self, b: &[u8]) {
        for &x in b {
            self.0 = self.0.rotate_left(8) ^ x as u64;
        }
    }
}

/// Writer logs are interned: a batch refers to its log by index, so no map holds a copy of its
/// stream and writer names per batch.
#[derive(Default)]
struct Inner {
    logs: Logs,
    /// Owned streams' checkpoints (F1-4, `owned::Copy::ckpt`; `Store::keep`, `Store::pin`):
    /// retention, its own (`trim_stream`) and the node's cut (`cut`), keeps each one's log from
    /// the batch that holds it (model rule `keep_checkpoint`). Under this lock, which those
    /// trims hold as they trim: a pin and the check that the node holds it are one step with
    /// respect to them (rule `ckpt_held`).
    keep: HashMap<String, u64>,
    /// While a restart replays its log (the batches in RAM at its checkpoint, then those logged
    /// after it): the logs whose trim waits for them to find the lowest batch each holds
    /// (`Inner::below_held`).
    held_back: Option<BTreeSet<u32>>,
    /// Indexes freed by dormant streams, and the next never used.
    free: Vec<u32>,
    next_ix: u32,
    /// Ordered, so a writer's logs of a stream are one range (`Inner::newest`).
    ix: BTreeMap<LogId, u32>,
    /// The same logs by their ids' hash (`log_hash`), for a lookup of one: a search of `ix`
    /// compared names at each of its levels (memcmp was a tenth of a node's CPU at 50k
    /// streams). Each log in `ix` is here unless its hash is another's: `ix` has more only
    /// while hashes clash, and a lookup that misses here asks it then (`Inner::ix_of`).
    fast: HashMap<u64, u32, std::hash::BuildHasherDefault<IdHash>>,
    /// The streams in RAM; the others are dormant, summaries in the database.
    streams: HashMap<String, StreamLog>,
    /// Durable batches in RAM by LSN: (log, len, first seq).
    order: BTreeMap<Lsn, (u32, u32, u64)>,
    /// The batches not yet durable, each with what waits on it (a concurrent duplicate), made
    /// when the first one asks: a watch woken on every batch, though none waits on most, was
    /// 4-7% of a node's CPU under single-record batches. Dropped once durable or failed, as a
    /// later duplicate needs no wait.
    pending: HashMap<(u32, u64), Option<watch::Sender<State>>>,
    /// Every LSN below this is durable and indexed (or trimmed). Subscriptions read only below
    /// it: batches are marked durable in any order, but a reader must never skip one.
    contiguous: Lsn,
    /// LSNs below this are in absorbed segments: their batches are read from disk.
    cold_end: Lsn,
    /// `trim` forgot every batch below this.
    floor: Lsn,
    /// Second copies of a batch logged twice (a repair raced a replicate), and absorbed batches
    /// a replacement took the place of: never served. Shared with the copies `view` and
    /// `asleep` take, written through `Arc::make_mut` (a copy each took a page of a
    /// peer's inventory past its peers' deadlines).
    dead: Arc<BTreeSet<Lsn>>,
    /// LSNs past `contiguous` of batches replaced or forgotten in RAM: durable, so
    /// `contiguous` steps over them.
    superseded: BTreeSet<Lsn>,
    /// Batches copied forward (`Store::moved`) to LSNs at or past `contiguous`: not new, so a
    /// live feed starting now does not join their logs at them.
    copied: BTreeSet<Lsn>,
    /// Index reads of absorbed segments (`Reader::by_key`) so far, made under the store's lock.
    reads: std::cell::Cell<u64>,
    /// Logs `Inner::newest` looked at so far: a writer's lookup is of its own logs.
    #[cfg(test)]
    newest_visits: std::cell::Cell<u64>,
    /// While the log is replayed (`Store::replay`; empty otherwise): what it has met of each
    /// log. A sequence clear of that is in no batch, in RAM or on disk, known without a read
    /// of an index: a log whose batches arrived out of sequence (a repair) has them in
    /// segments whose ranges (`Cold`) say nothing of the gaps. Here, not a local of the replay
    /// as `Ran` is: `advance`, under every `index`, asks it (`clear`).
    seen: HashMap<u32, Met>,
    batches: u64,
    events: u64,
    bytes: u64,
    /// Per absorbed segment (base): its end, and what every stream, dormant ones too, retains in
    /// it. Dropping it subtracts these from the totals without waking anyone.
    segs: BTreeMap<Lsn, (Lsn, Totals)>,
    /// The clock of the last eviction pass (ms): a use marks a stream with it.
    now: u64,
    /// Dormant streams woken, and the time it took.
    loads: u64,
    load_ns: u64,
    evictions: u64,
    /// What deletes doom (docs/ARCHITECTURE.md, "Deletes followed to every copy";
    /// the Followed model in crates/models/src/deletes.rs): the log up to each LSN holds bytes of a stream deleted at
    /// that time (ms), which the cleaner rewrites within the bound (`Node::retain_segments`).
    /// A staircase: the LSNs rise and the times with them (`Inner::doom`). In the checkpoint
    /// (Persist): a restart finds the floor in the summary and applies nothing again.
    doomed: BTreeMap<Lsn, u64>,
    /// When the oldest delete was made since the spares and the active segment's tail were
    /// last scrubbed (ms): a file that was a segment holds what it held, a deleted stream's
    /// bytes among them, until a roll writes over it (`Log::scrub`; the Followed model, Residue).
    /// Not trimmed with the steps: only a scrub ends it. In the checkpoint.
    residue: Option<u64>,
    /// The last stamp a log's news took (`Inner::stamp`).
    stamp: u64,
}

/// The feeds that wait until their stream has a batch to read (`Store::watch`), a wake-up per
/// stream, with the count of its feeds: a feed parked on an idle stream costs this entry and
/// nothing per append. Under a lock of its own (`Store::watchers`): a feed registers and ends
/// without the store's, and whatever makes a stream readable wakes it under the store's lock,
/// after the change (the CursorFeed model in crates/models/src/livefeed.rs, ArmFirst and WakeOnReadable: a feed armed
/// before its read, which takes the store's lock, is woken by any change after that read).
type Watchers = HashMap<String, Watched>;

/// Capacity of a watched stream's direct-multicast broadcast ring (`Watched::live`).
/// A caught-up single-stream feed (`cursor_feed`) receives newly contiguous batches straight
/// from `Store::mark_durable` without re-locking `Store::inner` or reading the tail cache; a
/// slow subscriber that falls further behind gets `RecvError::Lagged` and catches up from
/// `Store` without blocking ingest.
pub const LIVE_BROADCAST_CAP: usize = 256;

/// A newly contiguous batch multicast directly to caught-up single-stream feeds (`Watch::live`).
#[derive(Clone, Debug)]
pub struct LiveBatch {
    pub log: LogId,
    pub first_seq: u64,
    pub end_seq: u64,
    pub bytes: bytes::Bytes,
}

/// A stream's feeds: those of it alone (`Store::watch`, counted, and their ring while there
/// are any) and the feeds of several streams it is a member of (`Store::watch_many`).
#[derive(Default)]
struct Watched {
    notify: Arc<tokio::sync::Notify>,
    live: Option<tokio::sync::broadcast::Sender<LiveBatch>>,
    feeds: usize,
    many: Vec<Arc<ManyWake>>,
}

impl Watched {
    /// Wakes the stream's feeds: those of it alone, and each feed of several streams it is a
    /// member of, with the stream marked ready there.
    fn fire(&self, stream: &str) {
        self.notify.notify_waiters();
        for m in &self.many {
            m.ready(stream);
        }
    }

    /// Multicasts a newly contiguous batch directly to caught-up single-stream feeds, and marks
    /// multi-stream feeds ready. Does not fire `notify`, so caught-up feeds stay on `live`
    /// without re-reading `Store`.
    fn push(&self, stream: &str, batch: LiveBatch) {
        if let Some(live) = &self.live {
            let _ = live.send(batch);
        }
        for m in &self.many {
            m.ready(stream);
        }
    }
}

/// The wake-up of a feed of several streams (`MultiFeed` in `crates/models`): the members
/// that may have something to read since the feed last took them, and one wake-up. A member is
/// marked when anything would wake a feed of it alone, and when it joins (`MultiFeed`'s
/// `wake_on_add`). The mark is kept until the feed takes it, and the wake-up is a permit
/// (`Notify::notify_one`), so one that comes while the feed reads is not lost (`arm_first`:
/// the feed is registered on a member before it reads it).
#[derive(Default)]
pub struct ManyWake {
    ready: Mutex<std::collections::BTreeSet<String>>,
    pub notify: tokio::sync::Notify,
}

impl ManyWake {
    fn ready(&self, stream: &str) {
        self.ready.lock().insert(stream.into());
        self.notify.notify_one();
    }
}

/// What the node keeps of its peers' logs and its own boots, with the checkpoint, under a lock
/// of its own (`Store::peers`): nothing else in the store changes with it.
#[derive(Default)]
struct PeerState {
    /// Repair's position in each peer's log: (its incarnation, the next LSN to ask for).
    peers: BTreeMap<u32, (u64, u64)>,
    /// This node's boots, oldest first: (incarnation, where its log ended at the open).
    boots: Vec<(u64, Lsn)>,
}

#[derive(Default)]
struct StreamLog {
    /// The stream's writer logs.
    logs: BTreeSet<u32>,
    /// Its durable batches in RAM by LSN: append time ms, for its own retention.
    order: SmallMap<Lsn, u64>,
    /// At most the append time of the oldest of them (`hold`, `Inner::trim_while`): whether an
    /// age limit has anything to forget is known without walking them. A copy forward keeps
    /// its old time at a later LSN, so the first of them is not the oldest.
    ram_oldest: u64,
    /// Its batches per absorbed segment: a sorted vector, as a stream is in few of them and
    /// they are added newest last (a `BTreeMap` leaf costs ~800 B for its first one).
    cold: litemap::LiteMap<Lsn, ColdStream>,
    /// At least the LSN of its newest batch absorbed into `cold` (exact once absorbed here;
    /// woken from its summary, its last segment's end): a feed past it has none of its
    /// absorbed batches to read (`tail_picks`). In RAM only.
    cold_last: Lsn,
    /// Its own retention forgot every one of its batches below this: it trims oldest first.
    floor: Age,
    /// The stream is deleted below this epoch (`Inner::set_floor`): a writer log of it with a
    /// lower epoch holds nothing here and takes nothing, for good. With its totals in its
    /// summary, so a restart finds both or neither.
    epoch_floor: u64,
    /// The node gave the stream up when its log ended here (`Inner::release`: the stream moved
    /// to other nodes): its records below this LSN are never served again, and its batches
    /// are taken again, whole, if the stream comes back.
    since: Lsn,
    bytes: u64,
    /// Some of its writer logs are retired: out of RAM and out of its summary, each in a record
    /// of its own (`summary::Db::retired`), valid while `since` is what it was then.
    retired: bool,
    /// When it was last used (`Inner::now`); 0 if only retention or repair woke it.
    used: u64,
    /// When its last delete was made (ms; 0: none since it came to RAM): a batch of a log it
    /// deleted that is durable later is doomed from then (the Followed model, LateDeleteTime).
    deleted_at: u64,
    /// Per writer looked up since it woke, the newest epoch it holds a durable batch of
    /// (`Inner::newest`).
    newest: HashMap<String, u64>,
    /// Per writer, the newest epoch whose arrival released its older epochs' stranded dedup
    /// ids (`Store::stranded_by`): once, though `newest` counts only durable batches and more
    /// of the epoch may arrive before one is.
    released: HashMap<String, u64>,
    /// Its logs by the stamp of their last news (`Inner::stamp`): what a live feed looks at
    /// again (`Store::news`). Kept once a feed asks (`fed`): a stream no feed reads, which is
    /// most of a node's (a restart wakes them all), keeps none (`tests/restart_memory.rs`).
    news: BTreeMap<u64, u32>,
    fed: bool,
    /// The stamp when it came to RAM: a feed that asked before reads all its logs again.
    woke: u64,
    /// Changed since its summary was last written.
    dirty: bool,
}

impl StreamLog {
    fn floors(&self) -> Floors {
        (self.floor, self.epoch_floor, self.since)
    }

    /// A durable batch enters RAM at `lsn`, logged at `time`.
    fn hold(&mut self, lsn: Lsn, time: u64) {
        self.ram_oldest = match self.order.is_empty() {
            true => time,
            false => self.ram_oldest.min(time),
        };
        self.order.insert(lsn, time);
    }
}

/// Where a read moved a cursor: each log it read, and its place past it (`Store::read_logs`).
pub type Moved = Vec<(LogId, u64)>;

/// A live feed's place in its stream's news (`Store::news`): the last stamp it looked at, and
/// the logs it was behind in then.
#[derive(Debug, Default)]
pub struct News {
    mark: u64,
    behind: Vec<LogId>,
}

/// A stream's batches still retained in one absorbed segment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColdStream {
    pub end: Lsn,
    pub batches: u64,
    pub events: u64,
    pub bytes: u64,
    pub max_time: u64,
    /// At most the age of its oldest batch (exact when absorbed).
    pub min: Age,
}

/// The order a stream trims in, oldest first: (append time, first sequence, LSN). A copy forward
/// keeps its time and sequence; append times tie (milliseconds), and the sequence then keeps a
/// log's batches in order where the copy's later LSN would not. The LSN only orders other logs.
pub type Age = (u64, u64, Lsn);

/// A stream's own floors: its retention's, the epoch it is deleted below, and the LSN it was
/// given up below (`StreamLog`).
type Floors = (Age, u64, Lsn);

/// A batch the cleaner may copy forward (`Store::retained`): where it is, its append time and
/// at most the bytes it adds to the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Kept {
    pub lsn: Lsn,
    pub time: u64,
    pub cost: u64,
}

/// The node's own stream of deletes: each event is a stream and the epoch it is deleted below
/// (`encode_floor`). It replicates and is repaired as any stream is; every node applies an
/// event when its batch becomes durable there (`Inner::settle`).
pub const FLOORS: &str = "__floors";

/// The version of an event of the floors' stream (its first byte).
const FLOOR_VERSION: u8 = 1;

/// An event of the floors' stream: its version, the epoch, then the stream's name.
pub fn encode_floor(stream: &str, epoch: u64) -> Vec<u8> {
    [
        &[FLOOR_VERSION][..],
        &epoch.to_le_bytes(),
        stream.as_bytes(),
    ]
    .concat()
}

/// The floors a batch of the floors' stream names, each with the time of its delete (ms: the
/// event's time, which `Node::delete_stream` sets; now for a record of a release before). An
/// event that is not one (another version, too short, a name that is no stream's or the
/// node's own) is passed over, and logged: a newer node's record deletes nothing here until
/// this node knows its version.
pub fn floors_in(b: &Batch) -> Vec<(String, u64, u64)> {
    b.events()
        .filter_map(|e| {
            let floor = e.payload.split_first().filter(|x| *x.0 == FLOOR_VERSION);
            if floor.is_none() {
                tracing::error!("{:?}: an event of the floors' stream is not a floor", b.id);
            }
            let (epoch, name) = floor?.1.split_first_chunk::<8>()?;
            let name = std::str::from_utf8(name).ok()?;
            let ok =
                !name.is_empty() && name.len() <= crate::proto::MAX_NAME && !name.starts_with("__");
            // (no later than this node's clock: one ahead where the delete was made would
            // postpone its rewrite here; the Followed model, Clamp)
            let at = match e.event_time_us / 1000 {
                0 => now_ms(),
                at => at.min(now_ms()),
            };
            ok.then(|| (name.to_string(), u64::from_le_bytes(*epoch), at))
        })
        .collect()
}

pub enum Reserve {
    /// New range reserved; the caller writes it to the log, then calls `mark_durable` or
    /// `mark_failed`.
    New,
    /// Identical batch already present or pending; wait for its state.
    Duplicate(watch::Receiver<State>),
    /// Range overlaps different content.
    Conflict(String),
    /// Its epoch is below the newest of its writer here (`Store::reserve_fenced`): refused,
    /// before any side effect, and no copy if it is held.
    Closed(String),
    /// The range lies below this node's retention floor for that writer log.
    Expired,
    /// The index could not be read: the outcome is unknown (retry).
    Error(String),
}

/// A reader's position in a stream, valid on every node: per writer log, the next sequence to
/// read. A log missing from it is read from its start, or not at all under a fold (`position`).
pub use icecore_wire::cursor::{
    Cursor, Ends, FOLDED, cursor_from_wire, cursor_to_wire, now_ms, position,
};

type Res<T> = icecore_storage::Result<T>;

/// Batches a pass moves out of RAM in one hold of the store's lock (`Store::absorb`); a few
/// in tests, so that every test that absorbs does it in slices.
const ABSORB_SLICE: usize = if cfg!(test) { 3 } else { 4096 };

/// The log's records in the sealed segment at `base` (two index reads; no lock of the store's).
fn read_run(r: &Reader, id: &LogId, base: Lsn) -> Res<Vec<icecore_storage::Entry>> {
    read_run_from(r, id, base, 0)
}

/// Like `read_run`, starting at `from_seq` via binary search inside each key's sorted index run.
fn read_run_from(
    r: &Reader,
    id: &LogId,
    base: Lsn,
    from_seq: u64,
) -> Res<Vec<icecore_storage::Entry>> {
    // a replacement is logged under the log's replacing key (its own run)
    let mut v = r.by_key_from(base, &encode_log_key(id), from_seq)?;
    v.extend(r.by_key_from(base, &encode_replacing_key(id), from_seq)?);
    Ok(v)
}

/// Retained (batches, events, bytes).
type Totals = (u64, u64, u64);

/// Boots a node keeps: a follower of an older one follows its log from the start again.
const BOOTS: usize = 64;

/// Where a peer that followed this node's log up to `from` in the boot `theirs` goes on from,
/// given its `boots` (oldest first; the last is this one): no later than where the log ended at
/// the open of any boot after `theirs` (a crash may have lost an unsynced tail, and other
/// records were logged at those LSNs since); from the start for a boot it no longer knows
/// (the Inventory model in crates/models/src/mesh_a.rs: one boot back is not enough, `MC_inventory_lastboot`).
pub fn rejoin(from: Lsn, theirs: u64, boots: &[(u64, Lsn)]) -> Lsn {
    match boots.iter().rposition(|b| b.0 == theirs) {
        Some(i) => boots[i + 1..].iter().fold(from, |m, b| m.min(b.1)),
        None => 0,
    }
}

/// While the log is replayed (`Store::replay`, a local of it): the absorbed segments' runs a
/// batch that is not clear of its log was checked against (`Inner::replay_overlap`), by (log,
/// base); `Inner::absorb` evicts a run whose segment it adds to. Limitation: holds every run the
/// replay's overlaps read, at most the index entries of the originals of the pass that died
/// (docs/MEMORY.md); one run a log if that grows.
type Ran = HashMap<(u32, Lsn), BTreeMap<u64, Entry>>;

/// What a replay has met of a log (`Inner::seen`): every batch of the log lies in these.
#[derive(Default)]
struct Met {
    /// The sequences of its batches, as runs.
    runs: Vec<(u64, u64)>,
    /// Its absorbed segments whose index the replay has not read: their batches lie somewhere
    /// in their ranges.
    parts: Vec<Cold>,
}

/// Adds `lo..hi` to runs of sequences kept sorted and merged.
fn cover(runs: &mut Vec<(u64, u64)>, lo: u64, hi: u64) {
    if lo >= hi {
        return;
    }
    let i = runs.partition_point(|r| r.1 < lo);
    let j = runs.partition_point(|r| r.0 <= hi);
    let run = runs[i..j]
        .iter()
        .fold((lo, hi), |a, r| (a.0.min(r.0), a.1.max(r.1)));
    runs.splice(i..j, [run]);
}

/// Whether none of the runs reaches into `lo..hi`.
fn clear_of(runs: &[(u64, u64)], lo: u64, hi: u64) -> bool {
    let i = runs.partition_point(|r| r.1 <= lo);
    runs.get(i).is_none_or(|r| r.0 >= hi)
}

fn corrupt(e: String) -> icecore_storage::Error {
    icecore_storage::Error::Corrupt(e)
}

/// Takes the stream's totals of the segment at `base` (it went), and their room once most of
/// it is free: a sorted vector keeps it, which the hot budget does not count (as `Log::uncold`).
fn drop_cold(s: &mut StreamLog, base: Lsn) -> Option<ColdStream> {
    let cs = s.cold.remove(&base)?;
    let mut v = std::mem::take(&mut s.cold).into_tuple_vec();
    if v.len() * 4 <= v.capacity() {
        v.shrink_to_fit();
    }
    s.cold = litemap::LiteMap::from_sorted_store_unchecked(v);
    Some(cs)
}

/// Takes the stream's absorbed batch at `lsn`, of `n` events and `len` bytes, off its
/// segment's totals: the stream's and the node's.
fn uncold(s: &mut StreamLog, segs: &mut BTreeMap<Lsn, (Lsn, Totals)>, lsn: Lsn, n: u64, len: u64) {
    let at = match s.cold.find_index(&lsn) {
        Ok(i) => Some(i),
        Err(i) => i.checked_sub(1),
    };
    if let Some((&base, cs)) = at.and_then(|i| s.cold.iter_mut().nth(i)) {
        (cs.batches, cs.events, cs.bytes) = (cs.batches - 1, cs.events - n, cs.bytes - len);
        if let Some((_, t)) = segs.get_mut(&base) {
            (t.0, t.1, t.2) = (t.0 - 1, t.1 - n, t.2 - len);
        }
    }
}

/// The bytes a stream out of RAM retains, by its summary: the node has dropped the absorbed
/// segments below its `floor` since (what `Inner::reconcile` takes off when the stream wakes).
fn retained(s: &StreamSum, floor: Lsn) -> u64 {
    let gone = s.cold.iter().filter(|(_, c)| c.end <= floor);
    s.bytes - gone.map(|(_, c)| c.bytes).sum::<u64>()
}

/// Whether every batch a stream out of RAM retains is older than `age` at `now_ms`, by its
/// summary: each absorbed segment's newest append time of the stream (at least that of
/// what it still retains there). What its own retention would take whole when the stream
/// is next loaded (`trim_stream`, `node::extents::trim_arenas`), known without loading it.
fn expired(s: &StreamSum, floor: Lsn, age: Option<u64>, now_ms: u64) -> bool {
    let kept = s
        .cold
        .iter()
        .filter(|(_, c)| c.end > floor && c.batches > 0);
    let newest = kept.map(|(_, c)| c.max_time).max();
    age.is_some_and(|a| newest.is_some_and(|t| now_ms.saturating_sub(t) > a))
}

/// Whether a log of a stream out of RAM, by its summary, holds batches outside the segments at
/// `bases` below the end of its range in one of them: copies the cleaner made out of it, or
/// batches that landed late. Only such a stream needs `vacate` to wake it: any other log's
/// range there is all that goes with the segment (`Inner::reconcile`), and a gap it never held
/// inside the range has nothing held below it then, so it goes too (`Inner::trim_log`).
fn unsure(s: &StreamSum, bases: &[Lsn]) -> bool {
    s.logs
        .iter()
        .any(|l| unsure_ranges(&l.cold, bases, |_| false))
}

/// `unsure` of a log in RAM, whose batches in RAM are outside the segments too: only such a
/// log's run there is read (the LogFloor model in crates/models/src/store.rs, `RamVacate::Unsure`).
fn unsure_log(l: &Log, bases: &[Lsn]) -> bool {
    unsure_ranges(&l.cold, bases, |hi| l.batches.range(..hi).next().is_some())
}

/// Whether a log with these ranges holds a batch outside the segments at `bases` below the end
/// of its range in one of them: in another range there, or where `held_below` says.
fn unsure_ranges(cold: &[Cold], bases: &[Lsn], held_below: impl Fn(u64) -> bool) -> bool {
    let out = |c: &Cold| cold.iter().any(|d| !bases.contains(&d.base) && d.lo < c.hi);
    (cold.iter())
        .filter(|c| bases.contains(&c.base))
        .any(|c| out(c) || held_below(c.hi))
}

/// What a stream in RAM costs, about (bytes): what `Store::evict` holds to its budget. Its
/// batches in RAM are not counted (a stream with any stays), nor its segments' entries.
fn cost(s: &StreamLog) -> usize {
    STREAM_COST + LOG_COST * s.logs.len()
}

/// A stream's summary: what its dormant copy on disk holds, less its logs `out` (retired).
/// The stream's summary, of its writer logs `logs` (those it keeps in it).
fn summary(s: &StreamLog, logs: Vec<LogSum>) -> StreamSum {
    StreamSum {
        floor: s.floor,
        bytes: s.bytes,
        epoch_floor: s.epoch_floor,
        since: s.since,
        retired: s.retired,
        cold: s.cold.iter().map(|(&b, &c)| (b, c)).collect(),
        logs,
    }
}

fn log_sum(l: &Log) -> LogSum {
    LogSum {
        writer: l.id.writer.clone(),
        epoch: l.id.epoch,
        cold: l.cold.clone(),
        trimmed: l.trimmed,
        contig: l.contig,
        high: l.high,
        ooo: l.ooo,
        gone: l.gone.clone(),
        // (only out of order is it needed: else what the log holds says where it was)
        top: if l.ooo { l.top } else { 0 },
        newest: l.newest,
    }
}

/// The key its stream's retired logs begin with (`proto::encode_log_key`).
fn retired_prefix(stream: &str) -> Vec<u8> {
    let mut v = (stream.len() as u16).to_le_bytes().to_vec();
    v.extend_from_slice(stream.as_bytes());
    v
}

/// A stream's and a writer log's metadata in RAM, measured (`tests/dormant_memory.rs`: ~1.6 KB
/// for a stream of one log, names included).
const STREAM_COST: usize = 1024;
const LOG_COST: usize = 512;

/// A log of `stream` that names no writer: `Store::asleep` of the stream alone (a retired log
/// of it is restored by name only).
fn any_log(stream: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: String::new(),
        epoch: 0,
    }
}

/// A dormant stream's log as RAM holds it (no batch in RAM).
fn log_of(stream: &str, l: LogSum) -> Log {
    Log {
        id: LogId {
            stream: stream.into(),
            writer: l.writer,
            epoch: l.epoch,
        },
        batches: SmallMap::new(),
        cold: l.cold,
        trimmed: l.trimmed,
        gone: l.gone,
        contig: l.contig,
        high: l.high,
        ooo: l.ooo,
        top: l.top,
        newest: l.newest,
        stamp: 0,
    }
}

/// Most payload bytes an event-time read (`Store::read`) keeps and answers with: an answer is
/// JSON (a payload byte is up to six there) and must fit a frame.
pub const READ_BYTES: usize = crate::proto::MAX_FRAME_BYTES / 8;
const _: () = assert!(
    READ_BYTES * 6 < crate::proto::MAX_FRAME_BYTES,
    "an answer of payload bytes at six each fits a frame"
);

/// An event's place in read order.
type Place = (u64, String, u64, u64);

fn place(e: &Event) -> Place {
    (e.event_time_us, e.writer.clone(), e.epoch, e.seq)
}

/// The first events in read order of those offered, in any order: as many as are within
/// `limit` events and `max_bytes` of payload (the first one whatever its size). It holds no
/// more than that plus the event being offered, however many are offered: an event-time read
/// costs its answer, not its stream.
struct First {
    limit: usize,
    max_bytes: usize,
    kept: BTreeMap<Place, Event>,
    bytes: usize,
    /// The first event left out: nothing at or after it is kept (the answer has no holes).
    cut: Option<Place>,
}

impl First {
    fn new(limit: usize, max_bytes: usize) -> First {
        First {
            limit,
            max_bytes,
            kept: BTreeMap::new(),
            bytes: 0,
            cut: None,
        }
    }

    fn offer(&mut self, e: Event) {
        let at = place(&e);
        if self.cut.as_ref().is_some_and(|c| at >= *c) {
            return;
        }
        // (copied: a slice of its batch would keep the whole batch, or its decompressed block)
        let payload = bytes::Bytes::copy_from_slice(&e.payload);
        self.bytes += payload.len();
        self.kept.insert(at, Event { payload, ..e });
        while self.kept.len() > self.limit || self.kept.len() > 1 && self.bytes > self.max_bytes {
            let (last, e) = self.kept.pop_last().expect("more than one");
            self.bytes -= e.payload.len();
            self.cut = Some(last);
        }
    }

    fn into_events(self) -> Vec<Event> {
        self.kept.into_values().collect()
    }
}

/// Streams that left RAM, and their logs.
type Evicted = (Vec<(String, StreamLog)>, Vec<(u32, Log)>);

/// How long a stream may go unused before it leaves RAM, and what the streams in RAM may cost.
#[derive(Clone, Copy, Debug)]
pub struct Dormancy {
    pub idle_ms: u64,
    pub budget: usize,
}

/// What the index holds in RAM, in entries: what a node's memory grows with besides its dedup
/// ids and its caches (docs/MEMORY.md, finding 16, has what each costs).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IndexStats {
    /// Writer logs in RAM, of the streams in RAM: one that holds nothing retires at the next
    /// checkpoint (`Inner::retire`).
    pub logs: u64,
    /// The logs' ranges per absorbed segment (`Cold`): they go with the segment.
    pub log_segments: u64,
    /// The streams' totals per absorbed segment (`ColdStream`): they go with the segment.
    pub stream_segments: u64,
    /// Durable batches in RAM: the active segment's, and sealed ones' not yet absorbed.
    pub batches: u64,
    /// Batches reserved and not yet durable.
    pub pending: u64,
    /// LSNs never served again (`dead`, `superseded`, `copied`), until the log drops them.
    pub dead: u64,
}

/// Counters of the hot set (metrics).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HotStats {
    /// Streams in RAM.
    pub hot: u64,
    /// Streams with a summary on disk and not in RAM.
    pub dormant: u64,
    pub loads: u64,
    pub load_ns: u64,
    pub evictions: u64,
}

/// Where a start's recovery is: its phase and how far that is, for the node's log and its
/// health endpoints (docs/ARCHITECTURE.md, "Recovery").
#[derive(Default)]
pub struct Recovery {
    /// The phase the recovery is in: its name, what it counts, and when it began.
    phase: Mutex<Option<(&'static str, &'static str, std::time::Instant)>>,
    /// How far the phase is, and its end (`Log::open` counts its segments here itself).
    pub steps: Arc<icecore_storage::Progress>,
}

impl Recovery {
    /// Begins a phase of `total` steps (each one `unit`); the phase before it is done.
    pub fn phase(&self, phase: &'static str, unit: &'static str, total: u64) {
        self.done();
        // under the lock the readers hold: none sees one phase's position with another's end
        let mut at = self.phase.lock();
        self.steps.done.store(0, Relaxed);
        self.steps.total.store(total, Relaxed);
        *at = Some((phase, unit, crate::clock::now()));
    }

    /// The phase the recovery is in, with how far it is and its end, read together.
    fn read(&self) -> Option<(&'static str, &'static str, std::time::Instant, u64, u64)> {
        let at = self.phase.lock();
        let (phase, unit, began) = (*at)?;
        let (done, total) = (
            self.steps.done.load(Relaxed),
            self.steps.total.load(Relaxed),
        );
        Some((phase, unit, began, done, total))
    }

    /// The phase is `done` steps far.
    pub fn at(&self, done: u64) {
        self.steps.done.store(done, Relaxed);
    }

    /// Ends the phase the recovery is in, with a line of what it took.
    pub fn done(&self) {
        if let Some((phase, unit, began)) = self.phase.lock().take() {
            let (steps, ms) = (
                self.steps.done.load(Relaxed),
                crate::clock::elapsed(began).as_millis(),
            );
            tracing::info!(phase, steps, unit, ms = ms as u64, "recovered");
        }
    }

    /// Where the recovery is ("index replay: 1200 of 5000 records"); None: in no phase.
    pub fn status(&self) -> Option<String> {
        let (phase, unit, _, done, total) = self.read()?;
        Some(format!("{phase}: {done} of {total} {unit}"))
    }

    /// A line of where the recovery is, with its rate since the line before (`last`: that
    /// line's phase, position and time) or since the phase began.
    pub fn log(&self, last: &mut Option<(&'static str, u64, std::time::Instant)>) {
        let Some((phase, unit, began, done, total)) = self.read() else {
            return;
        };
        let now = crate::clock::now();
        let (d0, t0) = match *last {
            Some((p, d, t)) if p == phase => (d, t),
            _ => (0, began),
        };
        let per_s = done.saturating_sub(d0) as f64 / (now - t0).as_secs_f64().max(1e-9);
        tracing::info!(phase, done, total, unit, per_s = per_s as u64, "recovering");
        *last = Some((phase, done, now));
    }
}

/// A checkpoint taken under the store's lock, to be written once the log has synced what it
/// covers (`Store::end_checkpoint`).
pub struct Pending {
    cp: Checkpoint,
    streams: Vec<(String, Vec<u8>)>,
    /// The retired logs' records (key, value), and what each was (`Inner::retire`).
    retired: Vec<(Vec<u8>, Vec<u8>)>,
    out: Vec<(LogId, LogSum, Lsn)>,
    enc: Vec<u8>,
}

/// A feed's registration for its stream's wake-up (`Store::watch`).
pub struct Watch<'a> {
    store: &'a Store,
    stream: String,
    pub notify: Arc<tokio::sync::Notify>,
    pub live: tokio::sync::broadcast::Receiver<LiveBatch>,
}

impl Drop for Watch<'_> {
    fn drop(&mut self) {
        let mut g = self.store.watchers.lock();
        // the stream's feeds are counted in the map, under this lock (not by the handles
        // held: a feed lets go of its own after the lock, and two that ended together each
        // saw the other's)
        if let Some(w) = g.get_mut(&self.stream) {
            w.feeds -= 1;
            if w.feeds == 0 {
                w.live = None;
                if w.many.is_empty() {
                    g.remove(&self.stream);
                }
            }
        }
    }
}

/// The wake-up of a feed of several streams, registered on each member (`Store::watch_many`):
/// what has a member woken since the feed last looked.
pub struct WatchMany<'a> {
    store: &'a Store,
    wake: Arc<ManyWake>,
    members: std::collections::BTreeSet<String>,
}

impl WatchMany<'_> {
    /// Makes `stream` a member, marked ready: the feed reads it once now (`wake_on_add`).
    pub fn add(&mut self, stream: &str) {
        if self.members.insert(stream.into()) {
            let mut g = self.store.watchers.lock();
            g.entry(stream.into())
                .or_default()
                .many
                .push(self.wake.clone());
        }
        self.wake.ready(stream);
    }

    /// Takes `stream` out: nothing wakes the feed for it any more, and a mark it had goes.
    pub fn remove(&mut self, stream: &str) {
        if self.members.remove(stream) {
            unregister(self.store, stream, &self.wake);
        }
        self.wake.ready.lock().remove(stream);
    }

    /// The members marked since the last call, and their marks taken.
    pub fn take_ready(&self) -> Vec<String> {
        std::mem::take(&mut *self.wake.ready.lock())
            .into_iter()
            .collect()
    }

    /// Marks a member again: the feed stopped reading it with more to read (its read's budget),
    /// to read the other members first.
    pub fn again(&self, stream: &str) {
        if self.members.contains(stream) {
            self.wake.ready(stream);
        }
    }

    /// The feed's wake-up: a permit once a member is marked, kept until it is waited for.
    pub fn notify(&self) -> &tokio::sync::Notify {
        &self.wake.notify
    }
}

fn unregister(store: &Store, stream: &str, wake: &Arc<ManyWake>) {
    let mut g = store.watchers.lock();
    if let Some(w) = g.get_mut(stream) {
        w.many.retain(|m| !Arc::ptr_eq(m, wake));
        if w.feeds == 0 && w.many.is_empty() {
            g.remove(stream);
        }
    }
}

impl Drop for WatchMany<'_> {
    fn drop(&mut self) {
        for stream in &self.members {
            unregister(self.store, stream, &self.wake);
        }
    }
}

/// One raw batch returned by [`Store::tail_raw`]: `(log_id, first_seq, end_seq, raw_bytes)`.
pub type RawTailItem = (LogId, u64, u64, bytes::Bytes);
type TailPick = (Lsn, LogId, u64, u64);

pub struct Store {
    inner: Mutex<Inner>,
    /// Taken alone, or after `inner` (a checkpoint), never before it.
    peers: Mutex<PeerState>,
    /// Taken alone, or after `inner` (a wake-up), never before it.
    watchers: Mutex<Watchers>,
    reader: Reader,
    db: Db,
    /// One checkpoint at a time: the database's view moves only forward. Holds the checkpoint
    /// on disk, encoded.
    writing: Mutex<Vec<u8>>,
    /// Checkpoints taken and not yet written: their streams count as written, so none leaves
    /// RAM meanwhile (the Dormant model in crates/models/src/store.rs, `MC_dormant_evict_in_flight`).
    in_flight: AtomicU64,
    /// Streams with a summary on disk (after the last checkpoint).
    known: AtomicU64,
    /// Index reads of absorbed segments made without the lock (`Inner::reads`: under it).
    unlocked_reads: std::sync::atomic::AtomicU64,
    /// The logs stream reads have looked at (`Inner::view`).
    viewed: std::sync::atomic::AtomicU64,
}

impl Store {
    /// Wakes the feeds of `stream`, and the feeds of every stream: something outside the store
    /// made more of it readable (an owned stream's acknowledged mark, `LocalNode::owned_control`).
    pub fn fire_feeds(&self, stream: &str) {
        if let Some(w) = self.watchers.lock().get(stream) {
            w.fire(stream);
        }
    }

    /// Registers a feed of `stream`: its `notify` fires whenever the stream may have more for
    /// a cursor read than it had (a batch of it became readable, or retention moved its
    /// start). Register, then read, then wait: a batch readable after the read has then
    /// fired the wake-up (the CursorFeed model in crates/models/src/livefeed.rs, ArmFirst). Dropping the `Watch`
    /// forgets the stream's entry with its last feed.
    pub fn watch(&self, stream: &str) -> Watch<'_> {
        let mut g = self.watchers.lock();
        let w = g.entry(stream.into()).or_default();
        w.feeds += 1;
        let notify = w.notify.clone();
        let live = (w.live)
            .get_or_insert_with(|| tokio::sync::broadcast::channel(LIVE_BROADCAST_CAP).0)
            .subscribe();
        Watch {
            store: self,
            stream: stream.into(),
            notify,
            live,
        }
    }

    /// Wakes every feed: what a feed checks besides its stream's batches may have changed
    /// (the node's list of nodes, `Node::adopt_list`).
    pub fn wake_watchers(&self) {
        self.watchers.lock().iter().for_each(|(s, w)| w.fire(s));
    }

    /// The streams that have a feed waiting on them.
    pub fn watched(&self) -> usize {
        self.watchers.lock().len()
    }

    /// A feed of several streams' wake-up: no member yet.
    pub fn watch_many(&self) -> WatchMany<'_> {
        WatchMany {
            store: self,
            wake: Arc::default(),
            members: std::collections::BTreeSet::new(),
        }
    }

    /// The summaries' database (the `REMOTE` table's: `tier`).
    pub fn db(&self) -> &Db {
        &self.db
    }

    /// The store's summaries, for a test that restarts a store on them.
    #[cfg(any(test, feature = "test-util"))]
    pub fn db_for_test(&self) -> Db {
        self.db.share()
    }

    /// The names of the streams in RAM.
    /// Whether the stream is in RAM (an append to one that is not brings it there).
    pub fn in_ram(&self, stream: &str) -> bool {
        self.inner.lock().streams.contains_key(stream)
    }

    pub fn streams_in_ram(&self) -> Vec<String> {
        self.inner.lock().streams.keys().cloned().collect()
    }

    /// The end of the absorbed segments: the cleaner works only on those.
    pub fn absorbed_end(&self) -> Lsn {
        self.inner.lock().cold_end
    }

    /// The bytes of the stream's batches this node retains.
    pub fn stream_bytes(&self, stream: &str) -> u64 {
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, false);
        g.streams.get(stream).map_or(0, |s| s.bytes)
    }

    /// The durable batches and bytes the stream holds here (`Inner::held`). None: a write of
    /// it is in flight, or nothing is known of it.
    pub fn held(&self, stream: &str) -> Option<(u64, u64)> {
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, false);
        g.held(stream)
    }

    /// Gives the stream up if it holds what `expect` says and no write of it is in flight
    /// (`Inner::release`).
    pub fn release(&self, stream: &str, expect: (u64, u64)) -> bool {
        let mut g = self.inner.lock();
        let at = self.reader.next_lsn();
        let gone = g.release(&self.db, &self.reader, stream, expect, at);
        // (a feed of it has nothing more to read here: it looks, and ends)
        if let Some(w) = self.watchers.lock().get(stream).filter(|_| gone) {
            w.fire(stream);
        }
        gone
    }

    /// The log's durable batches from sequence `from`, at most `max`: (first sequence, events,
    /// identity), in sequence order. An error: its index did not read, and what it holds is
    /// not known (a node that hands the stream off must not take a part for the whole).
    pub fn ids(&self, log: &LogId, from: u64, max: usize) -> Result<Vec<(u64, u32, u64)>, String> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        let mut out = vec![];
        let Some((ix, _)) = g.log(log) else {
            return Ok(out);
        };
        let read = g.log_from(&self.reader, ix, (from, u64::MAX), |seq, e| {
            if e.durable() && seq >= from {
                out.push((seq, e.count, e.crc));
            }
            out.len() < max
        });
        read.map(|()| out)
            .map_err(|e| format!("reading the index of {log:?}: {e}"))
    }

    /// What `streams` still retain (not forgotten, not a dead copy) in the absorbed segments at
    /// `bases`, logged at or after `min_time`, by stream: what the cleaner copies forward before
    /// the log drops those segments.
    pub fn retained(
        &self,
        bases: &[Lsn],
        streams: &[&str],
        min_time: u64,
    ) -> HashMap<String, Vec<Kept>> {
        // (never an error: what does not read is taken for nothing retained)
        (self.retained_with(bases, streams, min_time, false)).unwrap_or_default()
    }

    /// `retained`, for a rewrite a delete dooms: a summary or an index that does not read is
    /// an error (the Followed model, Abort), where `retained` takes it for nothing retained (the
    /// cap drops it all the same). What the segments hold is within retention: any of it the
    /// rewrite did not copy would be a batch lost.
    pub fn retained_whole(
        &self,
        bases: &[Lsn],
        streams: &[&str],
        min_time: u64,
    ) -> Res<HashMap<String, Vec<Kept>>> {
        self.retained_with(bases, streams, min_time, true)
    }

    fn retained_with(
        &self,
        bases: &[Lsn],
        streams: &[&str],
        min_time: u64,
        whole: bool,
    ) -> Res<HashMap<String, Vec<Kept>>> {
        let mut out: HashMap<String, Vec<Kept>> = HashMap::new();
        for &name in streams {
            let logs = {
                let mut g = self.inner.lock();
                match whole {
                    true => g.wake(&self.db, &self.reader, name, false)?,
                    false => drop(self.wake(&mut g, name, false)),
                }
                let Some(s) = g.streams.get(name) else {
                    continue;
                };
                g.runs(s.logs.iter().copied(), bases)
            };
            let kept = out.entry(name.to_string()).or_default();
            for (id, base) in logs {
                let read = self.with_run(&id, base, |_, _, v| {
                    // a replacement's key is the longer one
                    let k = encode_replacing_key(&id).len();
                    kept.extend(v.iter().filter(|x| x.time >= min_time).map(|x| Kept {
                        lsn: x.lsn,
                        time: x.time,
                        cost: icecore_storage::record::encoded_len(k, x.e.len as usize) as u64,
                    }));
                });
                if whole {
                    read?;
                }
            }
        }
        Ok(out)
    }

    /// Gives `f` what log `id` retains in the absorbed segment at `base` (`Inner::run`), under
    /// the store's lock, the index read before it is taken: an append, which takes the lock,
    /// never waits for the cleaner's reads (an earlier change: a segment's worth of them a pass).
    /// Nothing is given for a log whose index does not read (its batches there are then not
    /// copied: retention drops them, as it did before copying), nor for one that left RAM
    /// meanwhile (none does under the cleaner: streams leave RAM in a pass, and it is the pass).
    /// Limitation: a log's run in a segment is filtered in one hold (no I/O); slice it if a
    /// single log's batches by the hundred thousand a segment show in an append's wait.
    fn with_run(
        &self,
        id: &LogId,
        base: Lsn,
        f: impl FnOnce(&mut Inner, u32, Vec<Rec>),
    ) -> Res<()> {
        self.unlocked_reads.fetch_add(1, Relaxed);
        let run = read_run(&self.reader, id, base)
            .inspect_err(|e| tracing::error!("reading the index of segment at {base}: {e}"))?;
        let mut g = self.inner.lock();
        if let Some(&ix) = g.ix.get(id) {
            let v = g.kept(ix, run);
            f(&mut g, ix, v)
        }
        Ok(())
    }

    /// Cuts the stream's oldest batches (as its own retention does, oldest first) while `f`
    /// (its bytes, the batch's LSN) says so. Returns how many.
    pub fn cut(&self, stream: &str, mut f: impl FnMut(u64, Lsn) -> bool) -> usize {
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, false);
        // (never an owned stream's checkpoint, nor what follows it: `trim_stream`'s bound)
        let keep = g.kept_from(stream);
        g.trim_while(&self.reader, stream, |bytes, x| {
            x.first + x.e.count as u64 <= keep && f(bytes, x.lsn)
        })
    }

    /// The stream the record with key `key` belongs to, awake.
    fn wake_key(&self, g: &mut Inner, key: &[u8]) {
        if let Ok((l, _)) = decode_record_key(key) {
            self.wake_log(g, &l, false);
        }
    }

    /// Whether the batch logged at `lsn` (`m`) is still retained here (not forgotten, replaced
    /// or copied since): what the cleaner may copy.
    pub fn retains(&self, lsn: Lsn, m: &Meta) -> bool {
        let mut g = self.inner.lock();
        self.wake_key(&mut g, &m.key);
        g.live(lsn, m).is_some()
    }

    /// Batches the cleaner copied forward: each (old LSN, new LSN, its record's metadata,
    /// payload length), each of a batch it saw `retains` before it wrote the copy. A copy keeps
    /// the batch's identity and bytes and takes its place; the old record is never served
    /// again. A batch forgotten in between has no place to take: its copy is dead.
    /// It may run after the cleaner's `clean` lock is gone (`copy_forward` runs it on a blocking
    /// thread, which a cancel at shutdown does not stop): `live` keeps that safe, as a batch
    /// replaced meanwhile is not live, and its copy is recorded dead, never over the replacement.
    pub fn moved<'a>(&self, copies: impl IntoIterator<Item = (Lsn, Lsn, &'a Meta, u32)>) {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        let mut new = vec![];
        for (old, lsn, m, len) in copies {
            self.wake_key(inner, &m.key);
            // forgotten since the cleaner checked, while it awaited the copy's write (a read's
            // trim of its stream, from another task): the copy is in the log and is never
            // served, and `contiguous` steps over it (the Cleaner model in crates/models/src/store.rs, Tolerant)
            let Some(ix) = inner.live(old, m) else {
                Arc::make_mut(&mut inner.dead).insert(lsn);
                inner.superseded.insert(lsn);
                continue;
            };
            Arc::make_mut(&mut inner.dead).insert(old);
            let l = &mut inner.logs[ix as usize];
            let s = inner.streams.get_mut(&l.id.stream).unwrap();
            s.dirty = true;
            uncold(s, &mut inner.segs, old, m.count as u64, len as u64);
            s.hold(lsn, m.time_ms);
            let e = Entry {
                lsn,
                count: m.count,
                crc: m.tag,
                len,
            };
            l.batches.insert(m.first_seq, e);
            // (a copy is later in the log than batches after it in sequence: a read of the
            // log goes by sequence, not by LSN, from here on)
            l.ooo = true;
            l.top = l.top.max(lsn);
            inner.order.insert(lsn, (ix, len, m.first_seq));
            new.push(lsn);
        }
        inner.advance_contiguous(&self.watchers, None);
        let c = inner.contiguous;
        inner.copied.extend(new.into_iter().filter(|&l| l >= c));
    }

    /// Before the log drops the absorbed segments at `bases`: a log keeps a segment's range only
    /// up to the end of the batches of it still retained there (they go with it), so dropping
    /// it raises the log's floor no further than what went: not past the batches copied out of
    /// it, which would refuse for good a sequence the log never held there (one a repair would
    /// bring) and pass over it as gone. The logs in RAM; then each stream out of RAM the
    /// segments' index names whose summary is `unsure` (this pass's copies or an earlier
    /// pass's, whatever its retention is now), woken at a hold of the lock of its own; the
    /// index, the summaries and the runs are read without the lock (the LogFloor model in crates/models/src/store.rs,
    /// Vacate). A summary that does not read is the pass's error (`Node::retain_segments` drops
    /// nothing then, and the next pass does all of it again); a damaged index or run goes with
    /// its segment as before copying (the cap holds whatever damage the segments take). Limitation: a summary read per stream out of RAM in the
    /// segments, each pass; a segment's key table would name each log once.
    pub fn vacate(&self, bases: &[Lsn]) -> Res<()> {
        let out = self.vacate_ram(bases);
        self.vacate_asleep(bases, &out)
    }

    /// `vacate` of the logs in RAM: the streams out of RAM its segments name, for
    /// `vacate_asleep` (a few hundred a call: the node relieves RAM between, or a pass of a
    /// class's 200,000 streams held all of them at once).
    pub fn vacate_ram(&self, bases: &[Lsn]) -> Vec<String> {
        let (logs, ram) = {
            let g = self.inner.lock();
            let ram: BTreeSet<String> = g.streams.keys().cloned().collect();
            let unsure = |&ix: &u32| unsure_log(&g.logs[ix as usize], bases);
            (g.runs(g.logs.keys().copied().filter(unsure), bases), ram)
        };
        self.vacate_runs(logs);
        // each dropped segment's keys, a chunk at a time (its index's key section): its entries,
        // a key copied for each, were half the scan at 50k streams. Only the dropped segments:
        // the old chunks could run into the next segment and name its streams too
        let mut out = BTreeSet::new();
        let dropped = self
            .reader
            .sealed()
            .into_iter()
            .filter(|s| bases.contains(&s.0));
        for (base, _) in dropped {
            // (a damaged index names none of its streams: the cap wins over it, as before
            // copying, logged)
            let read = self.reader.segment_keys(base, |keys| {
                let names = keys.iter().filter_map(|k| decode_record_key(k).ok());
                out.extend(names.map(|l| l.0.stream).filter(|s| !ram.contains(s)));
            });
            read.unwrap_or_else(|e| tracing::error!("vacate: index at {base}: {e}"));
        }
        out.into_iter().collect()
    }

    /// `vacate` of these streams out of RAM (`vacate_ram`'s): each whose summary is `unsure`
    /// is woken and vacated.
    pub fn vacate_asleep(&self, bases: &[Lsn], streams: &[String]) -> Res<()> {
        for stream in streams {
            let sum = self
                .db
                .stream(stream)
                .map_err(|e| corrupt(format!("{e:#}")))?;
            if !sum.is_some_and(|s| unsure(&s, bases)) {
                continue;
            }
            let logs = {
                let mut g = self.inner.lock();
                // (or woken since: in RAM now, it is vacated as any)
                g.wake(&self.db, &self.reader, stream, false)?;
                let s = g.streams.get(stream);
                s.map_or(vec![], |s| g.runs(s.logs.iter().copied(), bases))
            };
            self.vacate_runs(logs);
        }
        Ok(())
    }

    /// `vacate` of each log's range in the segment at its base: its run read without the lock.
    fn vacate_runs(&self, logs: Vec<(LogId, Lsn)>) {
        for (id, base) in logs {
            // (a run that does not read goes with its segment, as before copying: logged)
            let _ = self.with_run(&id, base, |inner, ix, v| {
                let lo = v.iter().map(|x| x.first).min();
                let hi = v.iter().map(|x| x.first + x.e.count as u64).max();
                inner.stream_mut(ix).dirty = true;
                let l = &mut inner.logs[ix as usize];
                // (the range `runs` found: only this pass's drop, after this, takes one away)
                // Limitation: from the lowest batch left to the highest: a sequence the log never
                // held between two of them goes with the range (spec/README.md, Not verified);
                // pieces of a range per segment if a gap inside one turns out to matter
                if let Ok(i) = l.cold.binary_search_by_key(&base, |c| c.base) {
                    match lo.zip(hi) {
                        Some(r) => (l.cold[i].lo, l.cold[i].hi) = r,
                        None => drop(l.uncold(i)),
                    }
                }
            });
        }
    }
}

#[cfg(test)]
mod model_log_index;

#[cfg(test)]
mod tests;

/// Model-based test: random reserves (retries, overlaps, conflicting contents), durable marks
/// and failures against a reference model of the per-node rules the Replication model in crates/models/src/mesh_a.rs
/// assumes (identity, overlap = conflict, durable-only visibility) and of frontier arithmetic.
#[cfg(test)]
mod props_rejoin;

#[cfg(test)]
mod props_ooo;

#[cfg(test)]
mod model;

/// Model-based test of deleting a stream (`Store::set_floor`, the Delete model in crates/models/src/mesh_a.rs) against a
/// reference: the batches reserved and durable, and the floor.
#[cfg(test)]
pub(crate) mod props_recovery;

#[cfg(test)]
mod model_replay;

#[cfg(test)]
mod model_delete;

/// Model-based test of giving a stream up (`Store::release`, the Placement model in crates/models/src/mesh_b.rs) against a
/// reference: the batches reserved and durable, at the last checkpoint and since.
#[cfg(test)]
mod model_release;

/// Model-based test of a stream's own retention (`Store::trim_stream`) against a reference: its
/// batches oldest first, and what an age limit or a byte limit forgets of them.
#[cfg(test)]
mod model_trim;

/// Model-based test of dormant streams: two stores over two logs written alike, one of them
/// putting its streams out of RAM, failing checkpoints and reads, and crashing back to its last
/// checkpoint; after every step both answer every query alike (docs/ARCHITECTURE.md, "Dormant
/// streams"; the Dormant model in crates/models/src/store.rs).
#[cfg(test)]
mod model_dormant;

#[cfg(test)]
mod props_read;

/// Model-based test of the list of streams (`Store::streams`) against a reference: the names
/// of the streams that hold a batch, whatever is in RAM, absorbed or only in a summary.
#[cfg(test)]
mod model_late;

#[cfg(test)]
mod props_expired;

#[cfg(test)]
mod props_progress;

#[cfg(test)]
mod model_list;

/// Model-based test of what a prefix stores (`Store::stored`) against its streams, one by one.
#[cfg(test)]
mod model_stored;

#[cfg(test)]
mod props_inventory;

/// Model-based test of a feed's wake-up (`Store::watch`) against cursor reads: whenever a
/// cursor read of the stream gains a batch, a feed registered before has been woken.
#[cfg(test)]
mod props_tail;

#[cfg(test)]
mod model_watch_many;

#[cfg(test)]
mod model_watch;

/// Model-based test of what the index holds at a capped log: writers replaced by new
/// writer logs, one stream kept through the cap by the cleaner's copies, the oldest segments
/// dropped, and a batch that becomes durable late. After every step the entries the store
/// counts are those of the batches a reference holds and of the segments the log still has,
/// never of what retention dropped. Only the writer logs count every log ever seen.
#[cfg(test)]
mod model_index;

/// Model-based test of a writer log whose batches arrive out of sequence (a late batch, a
/// retry, a repair's copy) while its stream's own retention and the node cap trim it, in RAM
/// and out of it: against a reference of what is held and what was forgotten
/// (the LogFloor model in crates/models/src/store.rs).
#[cfg(test)]
mod model_floor;

/// A log whose batches landed late (below a later one already logged) and that the cap then cut
/// at that later one: what the node answers of it, in RAM or out of it (the LogFloor model in crates/models/src/store.rs,
/// NeverHeldNotGone: the log keeps the ranges it dropped, not one floor).
#[cfg(test)]
mod late_below_floor;

/// What deletes doom (`Inner::doom`, `Store::doomed_to`; the Followed model in crates/models/src/deletes.rs), against
/// a reference that keeps every delete.
#[cfg(test)]
mod props_doomed;

#[cfg(test)]
mod props_damage;

/// Model test of what the store keeps of its peers' logs and its own boots (`PeerState`, under
/// a lock of its own): after every step it agrees with a reference, and a restart from a
/// checkpoint taken at any step finds what the reference held then.
#[cfg(test)]
mod model_peers;

#[cfg(test)]
mod model_news;

/// Retention against an owner's checkpoint under shuttle (`--cfg shuttle`, ci.yml's `shuttle`
/// job), on the real store: a retention pass (`trim_stream`, `cut`) on one thread, and on
/// another what `LocalNode::owned_control` does with a checkpoint an owner tells it (`pin`, the
/// copy written, `keep`). Model rule `ckpt_held` (crates/models/src/owned.rs): a node takes a
/// checkpoint only while its retention left it, and from then on retention keeps it. Whatever
/// the schedule, a checkpoint the node took is one it holds.
#[cfg(all(test, shuttle))]
mod model_shuttle;
