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
    crc: u32,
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
    /// What waits on a batch not yet durable (a concurrent duplicate); dropped once it is
    /// durable or failed, as a later duplicate needs no wait.
    pending: HashMap<(u32, u64), watch::Sender<State>>,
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

/// A stream's feeds: those of it alone (`Store::watch`, counted) and the feeds of several
/// streams it is a member of (`Store::watch_many`).
#[derive(Default)]
struct Watched {
    notify: Arc<tokio::sync::Notify>,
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

impl Inner {
    /// The newest epoch of `writer` in `stream` (awake) that this node holds a durable batch of,
    /// in RAM or retired (0: none): an older one takes no new batch here (the
    /// CursorBound model, Fence). Its logs' frontiers and records are on disk, so a restart
    /// gives the same; looked up once a wake, then raised by `index`.
    fn newest(&mut self, db: &Db, stream: &str, writer: &str) -> Res<u64> {
        let Some(s) = self.streams.get(stream) else {
            return Ok(0);
        };
        if let Some(&e) = s.newest.get(writer) {
            return Ok(e);
        }
        // (a deleted incarnation's epochs, below the floor, fence nothing: a restart forgets them)
        let floor = s.epoch_floor;
        let id = |epoch| LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch,
        };
        // (the writer's logs in RAM: a log in `ix` that is not its stream's holds nothing)
        let logs = self.ix.range(id(0)..=id(u64::MAX));
        let logs = logs.map(|(_, &ix)| &self.logs[ix as usize]);
        #[cfg(test)]
        let logs = logs.inspect(|_| self.newest_visits.set(self.newest_visits.get() + 1));
        let held = logs.filter(|l| l.high > 0 && l.id.epoch >= floor);
        let mut e = held.map(|l| l.id.epoch).max().unwrap_or(0);
        if s.retired {
            let mut prefix = retired_prefix(stream);
            prefix.extend_from_slice(&(writer.len() as u16).to_le_bytes());
            prefix.extend_from_slice(writer.as_bytes());
            for (_, l, at) in db.retired_from(&prefix).map_err(corrupt)? {
                if at == s.since && l.writer == writer && l.epoch >= floor {
                    e = e.max(l.epoch);
                }
            }
        }
        let s = self.streams.get_mut(stream).expect("awake");
        s.newest.insert(writer.into(), e);
        Ok(e)
    }

    /// The log's index, a new one if it is new to RAM. Its stream must be awake (`wake`).
    fn intern(&mut self, log: &LogId) -> u32 {
        if let Some(i) = self.ix_of(log) {
            return i;
        }
        let i = self.put(Log {
            id: log.clone(),
            batches: SmallMap::new(),
            cold: vec![],
            trimmed: 0,
            gone: vec![],
            contig: 0,
            high: 0,
            ooo: false,
            top: 0,
            newest: 0,
            stamp: 0,
        });
        self.ix_insert(log.clone(), i);
        i
    }

    /// A free index for `l`.
    fn put(&mut self, l: Log) -> u32 {
        let i = self.free.pop().unwrap_or(self.next_ix);
        self.next_ix = self.next_ix.max(i + 1);
        self.logs.insert(i, l);
        i
    }

    fn log(&self, log: &LogId) -> Option<(u32, &Log)> {
        self.ix_of(log).map(|i| (i, &self.logs[i as usize]))
    }

    /// The log's index, if it is in RAM: by its hash, then by `ix` only while hashes clash.
    fn ix_of(&self, log: &LogId) -> Option<u32> {
        match self.fast.get(&log_hash(log)) {
            Some(&i) if self.logs[i as usize].id == *log => Some(i),
            _ if self.ix.len() == self.fast.len() => None,
            _ => self.ix.get(log).copied(),
        }
    }

    /// `ix` and `fast` take a log in RAM (put in `logs` first).
    fn ix_insert(&mut self, log: LogId, i: u32) {
        let h = log_hash(&log);
        self.ix.insert(log, i);
        // (a log new to RAM: its hash another's, it is found in `ix`)
        self.fast.entry(h).or_insert(i);
    }

    /// `ix` and `fast` let the log go.
    fn ix_remove(&mut self, log: &LogId) {
        let i = self.ix.remove(log);
        let h = log_hash(log);
        if self.fast.get(&h) == i.as_ref() {
            self.fast.remove(&h);
        }
    }

    /// Puts a dormant stream back in RAM from its summary (one read of it; nothing if it is
    /// awake or unknown). `touch`: a use (an append, a read, a subscription), which keeps it
    /// in RAM for the idle time; retention and repair wake it without one.
    fn wake(&mut self, db: &Db, r: &Reader, stream: &str, touch: bool) -> Res<()> {
        if let Some(s) = self.streams.get_mut(stream) {
            if touch {
                s.used = self.now;
            }
            return Ok(());
        }
        let t = crate::clock::now();
        let Some(sum) = db.stream(stream).map_err(corrupt)? else {
            return Ok(());
        };
        let cold_last = sum
            .cold
            .iter()
            .map(|(_, c)| c.end.saturating_sub(1))
            .max()
            .unwrap_or(0);
        let mut s = StreamLog {
            cold: sum.cold.into_iter().collect(),
            cold_last,
            floor: sum.floor,
            epoch_floor: sum.epoch_floor,
            since: sum.since,
            bytes: sum.bytes,
            retired: sum.retired,
            used: if touch { self.now } else { 0 },
            ..Default::default()
        };
        for l in sum.logs {
            let l = log_of(stream, l);
            let id = l.id.clone();
            let ix = self.put(l);
            self.ix_insert(id, ix);
            s.logs.insert(ix);
        }
        // (news a feed had not read yet when the stream left RAM is news again: all of it)
        self.stamp += 1;
        s.woke = self.stamp;
        self.streams.insert(stream.into(), s);
        self.reconcile(r, stream);
        self.loads += 1;
        self.load_ns += crate::clock::elapsed(t).as_nanos() as u64;
        Ok(())
    }

    /// `wake`, and the log back in RAM if it is retired (`restore`): what anything that names
    /// a log does first.
    fn wake_log(&mut self, db: &Db, r: &Reader, log: &LogId, touch: bool) -> Res<()> {
        self.wake(db, r, &log.stream, touch)?;
        self.restore(db, log)
    }

    /// A retired log of a stream in RAM back in RAM, from its record (the Retire model in crates/models/src/store.rs,
    /// Answer): one read of it, none for a log in RAM or of a stream that retired none. A
    /// record from before the stream was given up is void (`BySince`): the stream's logs
    /// begin again then. The record stays: the summary omits the log until it changes.
    /// Limitation: a read for each lookup of a log the stream never had, once it retired one (a
    /// new writer's first batch, repair asking of a log it brings); a filter of the stream's
    /// retired keys if those reads show in a profile.
    fn restore(&mut self, db: &Db, log: &LogId) -> Res<()> {
        let Some(s) = self.streams.get(&log.stream) else {
            return Ok(());
        };
        if !s.retired || self.ix_of(log).is_some() {
            return Ok(());
        }
        let since = s.since;
        let Some((l, at)) = db.retired(&encode_log_key(log)).map_err(corrupt)? else {
            return Ok(());
        };
        if at == since {
            // (not a change: what it is in RAM is what its record says)
            let ix = self.put(log_of(&log.stream, l));
            self.ix_insert(log.clone(), ix);
            self.streams
                .get_mut(&log.stream)
                .expect("awake")
                .logs
                .insert(ix);
            // (a feed dropped it when it retired)
            self.stamp(ix);
        }
        Ok(())
    }

    /// The logs a checkpoint retired leave RAM, each that is still as it was then
    /// (the Retire model in crates/models/src/store.rs, Commit with `Unchanged`): one that took a batch since is in
    /// neither the summary written nor its record, and stays.
    fn retire(&mut self, out: &[(LogId, LogSum, Lsn)]) {
        // (a log is out of RAM only by `evict`, which waits for the checkpoint, or by this)
        let as_was = |(id, sum, since): &(LogId, LogSum, Lsn)| {
            let ix = self.ix_of(id)?;
            let l = &self.logs[ix as usize];
            let s = self.streams.get(&id.stream)?;
            (l.holds_nothing() && log_sum(l) == *sum && s.since == *since).then_some(ix)
        };
        let gone: Vec<(u32, &LogId)> = (out.iter())
            .filter_map(|x| Some((as_was(x)?, &x.0)))
            .collect();
        for (ix, id) in gone {
            self.ix_remove(id);
            let l = self.logs.remove(&ix).expect("a log in RAM");
            if let Some(s) = self.streams.get_mut(&id.stream) {
                s.logs.remove(&ix);
                s.news.remove(&l.stamp);
            }
            self.free.push(ix);
        }
    }

    /// A batch in RAM at the checkpoint, back in RAM (it is counted in the summaries already).
    fn put_back(&mut self, db: &Db, r: &Reader, e: &icecore_storage::Entry) -> Res<()> {
        let (log, _) = decode_record_key(&e.meta.key).map_err(|x| corrupt(x.to_string()))?;
        self.wake_log(db, r, &log, false)?;
        let ix = self.intern(&log);
        self.join(ix);
        let first = e.meta.first_seq;
        cover(&mut self.meet(ix).runs, first, first + e.meta.count as u64);
        let l = &mut self.logs[ix as usize];
        let new = Entry {
            lsn: e.lsn,
            count: e.meta.count,
            crc: e.meta.tag,
            len: e.payload_len,
        };
        l.batches.insert(first, new);
        l.top = l.top.max(e.lsn);
        l.newest = l.newest.max(e.meta.time_ms);
        // a segment dropped since may have trimmed the log up to it
        let at_contig = first == l.contiguous();
        self.order.insert(e.lsn, (ix, new.len, first));
        self.stream_mut(ix).hold(e.lsn, e.meta.time_ms);
        if at_contig {
            self.advance(r, ix);
        }
        Ok(())
    }

    /// What `trim` did to the streams in RAM while this one was dormant: the absorbed segments
    /// below the floor went (a floor inside one wakes every stream first: `Store::trim`).
    fn reconcile(&mut self, r: &Reader, stream: &str) {
        let floor = self.floor;
        let s = self.streams.get_mut(stream).expect("woken");
        let logs: Vec<u32> = s.logs.iter().copied().collect();
        // (one the floor cuts through was cut while the stream was in RAM: `Store::trim`)
        let gone = (s.cold.iter().take_while(|x| *x.0 < floor)).filter(|(_, c)| c.end <= floor);
        let dropped: Vec<Lsn> = gone.map(|x| *x.0).collect();
        for base in &dropped {
            let cs = drop_cold(s, *base).expect("listed");
            s.bytes -= cs.bytes;
            s.dirty = true;
        }
        for ix in logs {
            while let Some(c) = self.logs[ix as usize].cold.first().copied() {
                if !dropped.contains(&c.base) {
                    break;
                }
                // to the range's end, as `drop_segment` trims a log in RAM: what the cleaner
                // copied out of it, `vacate` took out of the range (waking the stream if need be).
                // Trimmed only to the oldest batch the log still holds elsewhere, a batch that
                // went with the segment above it would be taken again (a retry, a repair's):
                // stored and served below what the log forgot (`model_floor`).
                self.logs[ix as usize].uncold(0);
                self.trim_log(r, ix, c.lo, c.hi);
            }
            // (and its summary may keep a gap a batch held then, which failed since: a crash
            // before the next checkpoint, `Store::mark_failed`)
            self.trim_below_held(r, ix);
        }
    }

    /// The stream's summary: everything RAM holds of it but its batches in RAM.
    /// Whether `seq` of the log is below its trimmed floor: raised by `trim`, or by a segment
    /// the log already dropped (retention runs before `trim` hears of it).
    fn trimmed(&self, r: &Reader, log: &LogId, seq: u64) -> bool {
        let Some((_, l)) = self.log(log) else {
            return false;
        };
        let first = r.first_lsn();
        let gone = l.cold.iter().take_while(|c| c.base < first);
        seq < gone.fold(l.trimmed, |t, c| t.max(c.hi))
    }

    /// Whether the log forgot any of `lo..hi`: in a range it dropped (`Log::gone`), or in one
    /// of a segment it already dropped. What `reserve` refuses.
    fn went(&self, r: &Reader, log: &LogId, lo: u64, hi: u64) -> bool {
        let Some((_, l)) = self.log(log) else {
            return false;
        };
        let first = r.first_lsn();
        let mut gone = l.cold.iter().take_while(|c| c.base < first);
        l.went(lo, hi) || gone.any(|c| c.lo < hi && lo < c.hi)
    }

    /// The epoch floor of a stream in RAM (0: never deleted, or not in RAM).
    fn epoch_floor(&self, stream: &str) -> u64 {
        self.streams.get(stream).map_or(0, |s| s.epoch_floor)
    }

    fn stream_of(&self, ix: u32) -> &StreamLog {
        &self.streams[&self.logs[ix as usize].id.stream]
    }

    fn stream_mut(&mut self, ix: u32) -> &mut StreamLog {
        let name = &self.logs[ix as usize].id.stream;
        self.streams
            .get_mut(name)
            .expect("a log in RAM has its stream in RAM")
    }

    /// The log has news: its end or what it forgot moved, or it is back in RAM, and a live
    /// feed that read it to its end looks at it again (`Store::news`).
    /// Kept only for a stream a feed has asked of since it came to RAM (`StreamLog::fed`).
    fn stamp(&mut self, ix: u32) {
        self.stamp += 1;
        let l = &mut self.logs[ix as usize];
        let old = std::mem::replace(&mut l.stamp, self.stamp);
        let s = (self.streams.get_mut(&l.id.stream)).expect("a log in RAM has its stream in RAM");
        if s.fed {
            s.news.remove(&old);
            s.news.insert(self.stamp, ix);
        }
    }

    /// Adds the log to its stream's.
    fn join(&mut self, ix: u32) {
        let stream = &self.logs[ix as usize].id.stream;
        match self.streams.get_mut(stream) {
            Some(s) => {
                if s.logs.insert(ix) {
                    s.dirty = true;
                }
            }
            None => {
                self.stamp += 1;
                let s = StreamLog {
                    logs: BTreeSet::from([ix]),
                    used: self.now,
                    dirty: true,
                    woke: self.stamp,
                    ..Default::default()
                };
                self.streams.insert(stream.clone(), s);
            }
        }
    }

    /// A deleted log: nothing of it is served, by this rule and not by a list of what it held.
    fn deleted(&self, ix: u32) -> bool {
        let l = &self.logs[ix as usize];
        l.id.epoch < self.epoch_floor(&l.id.stream)
    }

    /// Of the logs `ixs`, each with every absorbed segment of `bases` it has a range in: the
    /// index runs the cleaner reads.
    fn runs(&self, ixs: impl Iterator<Item = u32>, bases: &[Lsn]) -> Vec<(LogId, Lsn)> {
        ixs.map(|ix| &self.logs[ix as usize])
            .flat_map(|l| {
                let has = |b: &&Lsn| l.cold.binary_search_by_key(*b, |c| c.base).is_ok();
                bases.iter().filter(has).map(|&b| (l.id.clone(), b))
            })
            .collect()
    }

    /// The log's batches retained in the absorbed segment at `base`, by sequence.
    fn run(&self, r: &Reader, ix: u32, base: Lsn) -> Res<Vec<Rec>> {
        self.run_from(r, ix, base, 0)
    }

    /// Like `run`, starting at `from_seq` via `Reader::by_key_from`.
    fn run_from(&self, r: &Reader, ix: u32, base: Lsn, from_seq: u64) -> Res<Vec<Rec>> {
        let l = &self.logs[ix as usize];
        self.reads.set(self.reads.get() + 1);
        Ok(self.kept(ix, read_run_from(r, &l.id, base, from_seq)?))
    }

    /// Of `run` (log `ix`'s records in an absorbed segment, `read_run`), what the log retains.
    fn kept(&self, ix: u32, run: Vec<icecore_storage::Entry>) -> Vec<Rec> {
        let (epoch, floors) = (self.logs[ix as usize].id.epoch, self.stream_of(ix).floors());
        run.into_iter()
            // (an absorb under way: the rest of its segment is in RAM yet)
            .filter(|e| e.lsn < self.cold_end && self.visible(e.lsn, &e.meta, epoch, floors))
            .map(|e| Rec {
                lsn: e.lsn,
                ix,
                first: e.meta.first_seq,
                e: Entry {
                    lsn: e.lsn,
                    count: e.meta.count,
                    crc: e.meta.tag,
                    len: e.payload_len,
                },
                time: e.meta.time_ms,
            })
            .collect()
    }

    /// Visits the log's batches (pending ones included) that end past `from`, by sequence,
    /// until `f` returns false. Reads only the absorbed segments whose range reaches past
    /// `from` and starts below `upto` (so a batch at or past `upto` may go unvisited).
    fn log_from(
        &self,
        r: &Reader,
        ix: u32,
        (from, upto): (u64, u64),
        mut f: impl FnMut(u64, Entry) -> bool,
    ) -> Res<()> {
        let l = &self.logs[ix as usize];
        // the RAM part from the batch before `from` (it may hold it), walked lazily
        let start = l
            .batches
            .range(..=from)
            .next_back()
            .map_or(from, |(&s, _)| s);
        let mut hot = l.batches.range(start..).map(|(&s, &e)| (s, e)).peekable();
        // by first sequence: the absorbed segments whose range reaches past `from`, and RAM
        // (which may hold a late batch below any of them: it overlaps all after it)
        let mut parts: Vec<(u64, u64, Option<Lsn>)> = l
            .cold
            .iter()
            .filter(|c| c.hi > from && c.lo < upto)
            .map(|c| (c.lo, c.hi, Some(c.base)))
            .collect();
        if let Some(&(lo, _)) = hot.peek() {
            parts.push((lo, u64::MAX, None));
        }
        parts.sort_by_key(|p| p.0);
        let mut i = 0;
        while i < parts.len() {
            // parts whose ranges overlap are read before any of them is visited; the next one
            // is read only if the visit gets that far
            let (mut j, mut hi, mut v, mut with_hot) = (i, 0, vec![], false);
            while j < parts.len() && (j == i || parts[j].0 < hi) {
                hi = hi.max(parts[j].1);
                match parts[j].2 {
                    Some(base) => v.extend(
                        self.run_from(r, ix, base, from)?
                            .iter()
                            .map(|x| (x.first, x.e)),
                    ),
                    None => with_hot = true,
                }
                j += 1;
            }
            v.sort_by_key(|x| x.0);
            let mut cold = v.into_iter().peekable();
            loop {
                // the lower first sequence of the two (RAM's only in its own group: the last)
                let next = match (cold.peek(), hot.peek().filter(|_| with_hot)) {
                    (Some(c), Some(h)) => match c.0.cmp(&h.0) {
                        std::cmp::Ordering::Less => cold.next(),
                        _ => hot.next(),
                    },
                    (Some(_), None) => cold.next(),
                    (None, Some(_)) => hot.next(),
                    (None, None) => None,
                };
                let Some((s, e)) = next else { break };
                if s + e.count as u64 > from && !f(s, e) {
                    return Ok(());
                }
            }
            i = j;
        }
        Ok(())
    }

    /// The log's batch starting at `seq`.
    fn find(&self, r: &Reader, ix: u32, seq: u64) -> Res<Option<Entry>> {
        let mut hit = None;
        self.log_from(r, ix, (seq, u64::MAX), |s, e| {
            hit = (s == seq).then_some(e);
            false
        })?;
        Ok(hit)
    }

    /// The first batch overlapping `first..end`: the one holding `first`, else the first one
    /// starting inside.
    fn overlap(&self, r: &Reader, ix: u32, first: u64, end: u64) -> Res<Option<(u64, Entry)>> {
        let mut hit = None;
        self.log_from(r, ix, (first, end), |s, e| {
            hit = (s < end).then_some((s, e));
            false
        })?;
        Ok(hit)
    }

    /// `overlap`, in a replay: the runs it reads stay in `ran` while it lasts. A pass
    /// logs its copies together, each a duplicate of its original until the pass drops it, so
    /// a replay of them reads the original's run once, not once a copy (an earlier change, part 2).
    fn replay_overlap(
        &self,
        ran: &mut Ran,
        r: &Reader,
        ix: u32,
        first: u64,
        end: u64,
    ) -> Res<Option<(u64, Entry)>> {
        // of batches by first sequence: the one that holds `first`, else the first inside
        let hit = |m: &mut dyn DoubleEndedIterator<Item = (&u64, &Entry)>| {
            (m.rev())
                .take_while(|(s, e)| **s + e.count as u64 > first)
                .last()
                .map(|(s, e)| (*s, *e))
        };
        let l = &self.logs[ix as usize];
        let mut hits = vec![hit(&mut l.batches.range(..end))];
        let bases: Vec<Lsn> = (l.cold.iter())
            .filter(|c| c.hi > first && c.lo < end)
            .map(|c| c.base)
            .collect();
        for base in bases {
            if let std::collections::hash_map::Entry::Vacant(e) = ran.entry((ix, base)) {
                let v = self.run(r, ix, base)?.into_iter().map(|x| (x.first, x.e));
                e.insert(v.collect());
            }
            hits.push(hit(&mut ran[&(ix, base)].range(..end)));
        }
        // the lowest first sequence (RAM's on a tie, as `log_from`'s: the first minimum)
        Ok(hits.into_iter().flatten().min_by_key(|h| h.0))
    }

    /// The stream's retained batches in the absorbed segment at `base`, by LSN.
    fn seg_recs(&self, r: &Reader, stream: &StreamLog, base: Lsn) -> Res<Vec<Rec>> {
        let mut v = vec![];
        for &ix in &stream.logs {
            let l = &self.logs[ix as usize];
            if l.cold.binary_search_by_key(&base, |c| c.base).is_ok() {
                v.extend(self.run(r, ix, base)?);
            }
        }
        v.sort_by_key(|x| x.lsn);
        Ok(v)
    }

    /// Visits the stream's durable batches at LSNs `from..upto`, in LSN order, until `f`
    /// returns false. Skips absorbed segments with nothing logged at or after `min_time`.
    fn stream_from(
        &self,
        r: &Reader,
        stream: &str,
        (from, upto): (Lsn, Lsn),
        min_time: u64,
        mut f: impl FnMut(Rec) -> bool,
    ) -> Res<()> {
        let Some(s) = self.streams.get(stream) else {
            return Ok(());
        };
        for (&base, cs) in &s.cold {
            if cs.end <= from || cs.batches == 0 || cs.max_time < min_time {
                continue;
            }
            for x in self.seg_recs(r, s, base)? {
                if x.lsn >= from && (x.lsn >= upto || !f(x)) {
                    return Ok(());
                }
            }
        }
        let lo = from.max(self.cold_end);
        for (&lsn, &time) in s.order.range(lo..upto.max(lo)) {
            let (ix, _, first) = self.order[&lsn];
            let e = self.logs[ix as usize].batches[&first];
            if !f(Rec {
                lsn,
                ix,
                first,
                e,
                time,
            }) {
                return Ok(());
            }
        }
        Ok(())
    }

    fn index(&mut self, r: &Reader, lsn: Lsn, ix: u32, first: u64, e: Entry, time_ms: u64) {
        self.order.insert(lsn, (ix, e.len, first));
        self.batches += 1;
        self.events += e.count as u64;
        self.bytes += e.len as u64;
        let l = &mut self.logs[ix as usize];
        l.top = l.top.max(lsn);
        l.newest = l.newest.max(time_ms);
        l.ooo |= first < l.high;
        // or its durable predecessor is later in the log: marked durable first (any earlier
        // batch later in the log than this one is later than that one, or the flag is up
        // already). Not its predecessor: one only reserved hides a durable one before it
        let pred = l.batches.range(..first).rev().find(|(_, p)| p.durable());
        // (a predecessor is another batch, never at `lsn`)
        l.ooo |= pred.is_some_and(|(_, p)| p.lsn.cmp(&lsn).is_gt());
        l.high = l.high.max(first + e.count as u64);
        let at_contig = first == l.contiguous();
        self.stamp(ix);
        let l = &self.logs[ix as usize];
        let s = self
            .streams
            .get_mut(&l.id.stream)
            .expect("a log joins its stream when reserved");
        s.hold(lsn, time_ms);
        s.bytes += e.len as u64;
        if let Some(n) = s.newest.get_mut(&l.id.writer) {
            *n = (*n).max(l.id.epoch);
        }
        s.dirty = true;
        // only a batch at the log's contiguous end can move it
        if at_contig {
            self.advance(r, ix);
        }
    }

    /// Meets the log in a replay: from here on `clear` knows what it holds. (A replay meets
    /// a log before it has a batch of it in RAM: its absorbed segments are all it holds.)
    fn meet(&mut self, ix: u32) -> &mut Met {
        let l = &self.logs[ix as usize];
        self.seen.entry(ix).or_insert_with(|| {
            debug_assert!(l.batches.is_empty(), "{:?} met late", l.id);
            Met {
                runs: vec![],
                parts: l.cold.clone(),
            }
        })
    }

    /// Whether a replay knows that no batch of the log reaches into `lo..hi` (false: one may,
    /// or the replay has not met the log). The absorbed segments whose range reaches into it
    /// are read for it, once a replay each.
    fn clear(&mut self, r: &Reader, ix: u32, lo: u64, hi: u64) -> Res<bool> {
        let Some(mut m) = self.seen.remove(&ix) else {
            return Ok(false);
        };
        let mut read = Ok(());
        m.parts.retain(|p| {
            if read.is_err() || p.hi <= lo || p.lo >= hi {
                return true;
            }
            match self.run(r, ix, p.base) {
                Ok(v) => {
                    (v.iter()).for_each(|x| cover(&mut m.runs, x.first, x.first + x.e.count as u64))
                }
                Err(e) => read = Err(e),
            }
            read.is_err()
        });
        let clear = clear_of(&m.runs, lo, hi);
        self.seen.insert(ix, m);
        read.map(|()| clear)
    }

    /// Moves the log's contiguous end past every durable batch that now follows it: the batch
    /// that starts there, in RAM or in an absorbed segment whose range holds the sequence (each
    /// read once, and none for a sequence a replay knows is in no batch).
    fn advance(&mut self, r: &Reader, ix: u32) {
        let mut c = self.logs[ix as usize].contig;
        // the absorbed segments read so far: (base, range end, batches by first sequence)
        let mut runs: Vec<(Lsn, u64, BTreeMap<u64, Entry>)> = vec![];
        let walked: Res<()> = (|| {
            loop {
                // (past what went)
                c = self.logs[ix as usize].past_gone(c);
                let mut next = self.logs[ix as usize].batches.get(&c).copied();
                if next.is_none() && !self.clear(r, ix, c, c + 1)? {
                    runs.retain(|x| x.1 > c);
                    let l = &self.logs[ix as usize];
                    for p in l.cold.iter().filter(|p| p.lo <= c && c < p.hi) {
                        if !runs.iter().any(|x| x.0 == p.base) {
                            let v = self.run(r, ix, p.base)?;
                            let v = v.into_iter().map(|x| (x.first, x.e)).collect();
                            runs.push((p.base, p.hi, v));
                        }
                    }
                    next = runs.iter().find_map(|x| x.2.get(&c).copied());
                }
                // (a batch of no events moves nothing)
                match next.filter(|e| e.durable() && e.count > 0) {
                    Some(e) => c += e.count as u64,
                    None => return Ok(()),
                }
            }
        })();
        if let Err(e) = walked {
            tracing::error!("reading the index of {:?}: {e}", self.logs[ix as usize].id);
        }
        self.logs[ix as usize].contig = c;
    }

    /// The log forgot `lo..end` (retention forgot a batch there, the cap its range in a
    /// segment): what `reserve` refuses from now on (`Log::forget`). Below the lowest batch the
    /// log holds (none: its floor), it forgot all below its floor: a gap there that it never
    /// held, no peer is bound to hold any longer than this node held what lies around it, and
    /// a cursor stopped at it would stop for good (the LogFloor model in crates/models/src/store.rs, Retire). A deleted
    /// log forgets all below: nothing of it is missing, so repair asks for none.
    /// Limitation: a lookup of the log's lowest batch per trim of a log with ranges apart.
    fn trim_log(&mut self, r: &Reader, ix: u32, lo: u64, end: u64) {
        self.stream_mut(ix).dirty = true;
        let lo = if self.deleted(ix) { 0 } else { lo };
        self.logs[ix as usize].forget(lo, end);
        self.stamp(ix);
        self.advance_past_gone(r, ix);
        self.trim_below_held(r, ix);
    }

    /// `below_held`, or once a restart's replay is done (`Inner::held_back`).
    fn trim_below_held(&mut self, r: &Reader, ix: u32) {
        match &mut self.held_back {
            Some(logs) => _ = logs.insert(ix),
            None => self.below_held(r, ix),
        }
    }

    /// `trim_log`'s gap below every batch the log holds: it goes with what the log forgot.
    fn below_held(&mut self, r: &Reader, ix: u32) {
        let l = &self.logs[ix as usize];
        let floor = l.trimmed;
        // (only a sequence below the floor that is neither held nor gone can go: none past the
        // contiguous end; and once the store dropped every segment the log did)
        if l.contiguous() < floor && l.cold.first().is_none_or(|c| c.base >= r.first_lsn()) {
            let mut low = floor;
            let read = self.log_from(r, ix, (0, floor), |s, _| {
                low = low.min(s);
                false
            });
            match read {
                Ok(()) => {
                    let l = &mut self.logs[ix as usize];
                    let was = (l.trimmed, l.gone.clone());
                    l.forget(0, low);
                    // (outside a trim, a wake's or a failed write's: the summary changes too)
                    if (l.trimmed, &l.gone) != (was.0, &was.1) {
                        self.stream_mut(ix).dirty = true;
                    }
                }
                Err(e) => {
                    tracing::error!("reading the index of {:?}: {e}", self.logs[ix as usize].id)
                }
            }
            self.advance_past_gone(r, ix);
        }
    }

    /// `advance`, if the log's contiguous end lies in a range it forgot.
    fn advance_past_gone(&mut self, r: &Reader, ix: u32) {
        let l = &self.logs[ix as usize];
        if l.contiguous() > l.contig {
            self.advance(r, ix);
        }
    }

    /// Drops the log's durable batch at `first` (a replacement takes its place): its LSN is
    /// never served again (its record stays in its segment's index file), and it leaves RAM.
    fn unindex(&mut self, r: &Reader, ix: u32, first: u64) -> Res<()> {
        let Some(e) = self.find(r, ix, first)?.filter(|e| e.durable()) else {
            return Ok(());
        };
        Arc::make_mut(&mut self.dead).insert(e.lsn);
        let l = &mut self.logs[ix as usize];
        let s = self.streams.get_mut(&l.id.stream).unwrap();
        s.dirty = true;
        if self.order.remove(&e.lsn).is_some() {
            l.batches.remove(&first);
            if s.order.remove(&e.lsn).is_some() {
                s.bytes -= e.len as u64;
            }
            // Limitation: one stays behind per replacement below `contiguous` (rare: a reused
            // identity)
            self.superseded.insert(e.lsn);
        } else {
            s.bytes -= e.len as u64;
            uncold(s, &mut self.segs, e.lsn, e.count as u64, e.len as u64);
        }
        self.batches -= 1;
        self.events -= e.count as u64;
        self.bytes -= e.len as u64;
        Ok(())
    }

    fn advance_contiguous(&mut self, watchers: &Mutex<Watchers>) {
        let w = watchers.lock();
        loop {
            // a cursor read serves what is below `contiguous`: a batch is readable when the
            // point passes it, which may be when another stream's batch before it becomes
            // durable. So its stream's feeds are woken here, not where it became durable
            // (the CursorFeed model in crates/models/src/livefeed.rs, WakeOnReadable).
            match self.order.get(&self.contiguous) {
                Some(&(ix, ..)) if !w.is_empty() => {
                    let stream = &self.logs[ix as usize].id.stream;
                    if let Some(n) = w.get(stream) {
                        n.fire(stream);
                    }
                }
                Some(_) => {}
                None if self.superseded.remove(&self.contiguous) => {}
                None => break,
            }
            self.contiguous += 1;
        }
        self.copied = self.copied.split_off(&self.contiguous);
    }

    /// Whether the stream's own retention may have something to forget: it is over its bytes,
    /// or the oldest it may hold is past the age limit. Known without reading an index, so a
    /// read can ask before it is served.
    fn due(
        &self,
        stream: &str,
        max_bytes: Option<u64>,
        max_age_ms: Option<u64>,
        now_ms: u64,
    ) -> bool {
        self.streams.get(stream).is_some_and(|s| {
            // the oldest it may hold: per absorbed segment, and of its batches in RAM
            let oldest = || {
                (s.cold.values().filter(|c| c.batches > 0).map(|c| c.min.0))
                    .chain((!s.order.is_empty()).then_some(s.ram_oldest))
                    .min()
            };
            max_bytes.is_some_and(|m| s.bytes > m)
                || max_age_ms
                    .is_some_and(|a| oldest().is_some_and(|t| now_ms.saturating_sub(t) > a))
        })
    }

    /// Deletes the stream below `epoch`: forgets what this node holds of its writer logs with
    /// a lower epoch, and from now on refuses what it is handed of them (`Store::reserve`) and
    /// drops what was reserved before (`settle`); a floor never goes down. Returns how many
    /// batches it forgot. The floor is the stream's state, in its summary with its totals: a
    /// restart finds both or neither, and then finds the floor's record in the log again.
    fn set_floor(&mut self, db: &Db, r: &Reader, stream: &str, epoch: u64, at: u64) -> usize {
        // a summary that does not read: nothing is known of the stream, so nothing is done (a
        // floor written over what the summary holds would lose its logs)
        if let Err(e) = self.wake(db, r, stream, false) {
            tracing::error!("stream {stream:?} is not deleted below {epoch} here: {e}");
            return 0;
        }
        if epoch <= self.epoch_floor(stream) {
            return 0;
        }
        // (a stream this node never held is known from now on, by its floor)
        let s = self.streams.entry(stream.into()).or_default();
        s.deleted_at = at;
        let (logs, retired) = (s.logs.clone(), s.retired);
        // what the log holds here is doomed (the cleaner rewrites the log past it), and so
        // are the records of it it trimmed (its own retention, its pack) that are still in
        // segments: up to its highest record (`top`: in RAM, or in its summary if it is out of
        // order); else below what it holds, if its records are in the order it took them; else
        // (a copy forward or a repair before summaries kept its top), and if it holds nothing
        // (trimmed whole, retired), anywhere in the log so far
        let end = r.next_lsn().saturating_sub(1);
        if retired {
            self.doom(end, at);
        }
        let mut n = 0;
        for ix in logs {
            if self.logs[ix as usize].id.epoch < epoch {
                let l = &self.logs[ix as usize];
                let hi = match (l.top, l.ooo) {
                    (0, false) => self.held_to(ix),
                    (0, true) => None,
                    (top, _) => Some(top),
                };
                self.doom(hi.unwrap_or(end), at);
                n += self.forget_log(r, ix);
            }
        }
        let s = self.streams.get_mut(stream).unwrap();
        (s.epoch_floor, s.dirty) = (epoch, true);
        s.newest.clear();
        n
    }

    /// The highest LSN the log may hold a record at: its last durable batch in RAM, or the
    /// end of the last absorbed segment it has a range in. None: it holds nothing here.
    fn held_to(&self, ix: u32) -> Option<Lsn> {
        let l = &self.logs[ix as usize];
        let ram = (l.batches.values().filter(|e| e.durable())).map(|e| e.lsn);
        let cold = (l.cold.iter()).filter_map(|c| self.segs.get(&c.base).map(|s| s.0 - 1));
        ram.chain(cold).max()
    }

    /// The log up to `hi` holds bytes of a stream deleted at `at`: one more step of the
    /// staircase, unless one already asks as much (as far, as soon), and those it asks more
    /// than go.
    fn doom(&mut self, hi: Lsn, at: u64) {
        self.residue = Some(self.residue.map_or(at, |r| r.min(at)));
        // (below the floor the log is off the disk: a stream deleted again after a pass
        // removed it dooms nothing there, as no segment is left to clear the step; Held)
        if hi < self.floor {
            return;
        }
        // (the times rise with the LSNs: the first step at or past `hi` is the earliest
        // there, and the steps below it that go are the last ones, so this is O(log n) and
        // what goes, under the store's lock)
        if self
            .doomed
            .range(hi..)
            .next()
            .is_some_and(|(_, &t)| t <= at)
        {
            return;
        }
        // (the step at `hi` itself, if any, is put over)
        while let Some((&l, &t)) = self.doomed.range(..hi).next_back()
            && t >= at
        {
            self.doomed.remove(&l);
        }
        self.doomed.insert(hi, at);
    }

    /// Forgets every durable batch of the log, while they are still visible: what it holds in
    /// RAM, then per absorbed segment (an index that does not read leaves its totals; nothing
    /// of it is served). Returns how many.
    fn forget_log(&mut self, r: &Reader, ix: u32) -> usize {
        let l = &self.logs[ix as usize];
        let ram: Vec<Lsn> = (l.batches.values().filter(|e| e.durable()).map(|e| e.lsn)).collect();
        let (bases, high): (Vec<Lsn>, u64) = (l.cold.iter().map(|c| c.base).collect(), l.high);
        let mut n = ram.len();
        for lsn in ram {
            self.forget(r, lsn);
        }
        for base in bases {
            match self.run(r, ix, base) {
                Ok(recs) => {
                    n += recs.len();
                    for x in recs {
                        self.forget_cold(r, x);
                    }
                }
                Err(e) => tracing::error!("reading the index of segment at {base}: {e}"),
            }
        }
        // its frontier: nothing is missing below what it held
        self.trim_log(r, ix, 0, high);
        n
    }

    /// The durable batches and bytes the stream holds here. None: a write of it is in flight,
    /// or nothing is known of it.
    fn held(&self, stream: &str) -> Option<(u64, u64)> {
        let s = self.streams.get(stream)?;
        let writing = |ix: &u32| {
            self.logs[*ix as usize]
                .batches
                .values()
                .any(|e| !e.durable())
        };
        let cold: u64 = s.cold.values().map(|c| c.batches).sum();
        (!s.logs.iter().any(writing)).then_some((s.order.len() as u64 + cold, s.bytes))
    }

    /// Gives the stream up (the Placement model in crates/models/src/mesh_b.rs, Release): forgets every batch this node
    /// holds of it and its writer logs' frontiers with them, as if it had never been handed
    /// any, so it takes them again whole if the stream comes back to it. Its records logged
    /// below `at` (the log's end now) are never served again; its epoch floor stays (a deleted
    /// stream stays deleted). `expect`: what the caller found it to hold when it began to hand
    /// it off (`held`). Anything else by now and nothing is given up: a batch taken since
    /// (Recompare), a write of it in flight (Quiesce).
    fn release(&mut self, db: &Db, r: &Reader, stream: &str, expect: (u64, u64), at: Lsn) -> bool {
        if let Err(e) = self.wake(db, r, stream, false) {
            tracing::error!("stream {stream:?} is not given up: {e}");
            return false;
        }
        if self.held(stream) != Some(expect) {
            return false;
        }
        let logs: Vec<u32> = self.streams[stream].logs.iter().copied().collect();
        for ix in logs {
            self.forget_log(r, ix);
            let l = &mut self.logs[ix as usize];
            (l.trimmed, l.contig, l.high, l.ooo) = (0, 0, 0, false);
            (l.cold, l.gone) = (Vec::new(), Vec::new());
        }
        let s = self.streams.get_mut(stream).unwrap();
        (s.since, s.dirty) = (at, true);
        true
    }

    /// A batch of `log` just indexed at `lsn` (it became durable, or a restart replayed it).
    /// One of a deleted log (reserved before its stream's floor arrived) is deleted with it,
    /// as if it had been durable when the floor came (the Delete model in crates/models/src/mesh_a.rs, Recheck); its
    /// record is never served (`run`, `live`, `tail`). So is one older than its stream's own
    /// retention floor (`trim_while`). One of the floors' stream raises the
    /// floors it names, under the lock it was indexed under, so no checkpoint has one without
    /// the other.
    fn settle(
        &mut self,
        db: &Db,
        r: &Reader,
        log: &LogId,
        lsn: Lsn,
        batch: impl FnOnce() -> Option<Batch>,
    ) {
        // or older than what its stream's own retention already forgot (written before that
        // trim and durable after it, or after it with an older age): gone with them now, as
        // `kept` would hide it once absorbed (the Dormant model in crates/models/src/store.rs, Mark with
        // ForgetBelowFloor)
        let old = self.order.get(&lsn).is_some_and(|&(ix, _, first)| {
            let s = self.stream_of(ix);
            (s.order.get(&lsn)).is_some_and(|&time| (time, first, lsn) < s.floor)
        });
        let deleted = log.epoch < self.epoch_floor(&log.stream);
        if deleted {
            // (a batch of a deleted log durable after its delete: doomed from the delete's
            // time, or, the stream out of RAM since, from the oldest delete still doomed;
            // the Followed model, LateDeleteTime)
            let at = (self.streams.get(&log.stream).map(|s| s.deleted_at))
                .filter(|&t| t > 0)
                .or(self.doomed.values().next().copied())
                .unwrap_or_else(now_ms);
            self.doom(lsn, at);
        }
        if old || deleted {
            self.forget(r, lsn);
        } else if log.stream == FLOORS
            && let Some(b) = batch()
        {
            for (stream, epoch, at) in floors_in(&b) {
                self.set_floor(db, r, &stream, epoch, at);
            }
        }
    }

    /// Forgets the durable batch at `lsn` in RAM (retention): later copies of it are `Expired`.
    fn forget(&mut self, r: &Reader, lsn: Lsn) {
        let Some((ix, len, first)) = self.order.remove(&lsn) else {
            return;
        };
        if lsn >= self.contiguous {
            self.superseded.insert(lsn); // in the log all the same: `contiguous` steps over it
        }
        let l = &mut self.logs[ix as usize];
        let count = l.batches.remove(&first).map_or(0, |e| e.count);
        self.batches -= 1;
        self.events -= count as u64;
        self.bytes -= len as u64;
        if let Some(s) = self.streams.get_mut(&l.id.stream)
            && s.order.remove(&lsn).is_some()
        {
            s.bytes -= len as u64;
        }
        self.trim_log(r, ix, first, first + count as u64);
    }

    /// Forgets an absorbed batch.
    fn forget_cold(&mut self, r: &Reader, x: Rec) {
        let s = self
            .streams
            .get_mut(&self.logs[x.ix as usize].id.stream)
            .unwrap();
        s.bytes -= x.e.len as u64;
        uncold(s, &mut self.segs, x.lsn, x.e.count as u64, x.e.len as u64);
        self.batches -= 1;
        self.events -= x.e.count as u64;
        self.bytes -= x.e.len as u64;
        self.trim_log(r, x.ix, x.first, x.first + x.e.count as u64);
    }

    /// Forgets the absorbed segment at `base` whole (the log dropped it): its totals, and what
    /// the streams in RAM hold of it (a dormant stream catches up when it wakes: `reconcile`).
    fn drop_segment(&mut self, r: &Reader, base: Lsn) {
        if let Some((_, t)) = self.segs.remove(&base) {
            self.batches -= t.0;
            self.events -= t.1;
            self.bytes -= t.2;
        }
        for s in self.streams.values_mut() {
            if let Some(cs) = drop_cold(s, base) {
                s.bytes -= cs.bytes;
                s.dirty = true;
            }
        }
        let ixs: Vec<u32> = self.logs.keys().copied().collect();
        for ix in ixs {
            let l = &mut self.logs[ix as usize];
            if let Ok(i) = l.cold.binary_search_by_key(&base, |c| c.base) {
                let c = l.uncold(i);
                self.trim_log(r, ix, c.lo, c.hi);
            }
        }
    }

    /// A copy of what reading the stream's absorbed segments takes (O(its logs and segments)):
    /// its logs, with only `hot(log)` of their RAM batches, their absorbed runs, the floors and
    /// the dead copies. Its index reads then need no lock.
    fn view(
        &self,
        stream: &str,
        hot: impl Fn(&Log) -> Vec<(u64, Entry)>,
        only: Option<&[LogId]>,
    ) -> Inner {
        let mut v = Inner {
            cold_end: self.cold_end,
            dead: self.dead.clone(),
            floor: self.floor,
            ..Default::default()
        };
        let Some(s) = self.streams.get(stream) else {
            return v;
        };
        let mut sl = StreamLog {
            cold: s.cold.clone(),
            // what `run` filters by, with the store's floor
            floor: s.floor,
            epoch_floor: s.epoch_floor,
            since: s.since,
            ..Default::default()
        };
        let ixs: Vec<u32> = match only {
            None => s.logs.iter().copied().collect(),
            Some(ids) => (ids.iter())
                .filter_map(|id| self.ix_of(id))
                .filter(|ix| s.logs.contains(ix))
                .collect(),
        };
        for ix in ixs {
            let l = &self.logs[ix as usize];
            sl.logs.insert(v.logs.len() as u32);
            v.logs.push(Log {
                id: l.id.clone(),
                batches: hot(l).into_iter().collect(),
                cold: l.cold.clone(),
                gone: l.gone.clone(),
                ..*l
            });
        }
        v.streams.insert(stream.into(), sl);
        v
    }

    /// Moves the batches of every sealed segment that ends at or below `upto` out of RAM, in
    /// LSN order, at most `max` of them: false if more are left. `cold_end` is then inside a
    /// segment, at its first batch still in RAM (`kept` serves the segment's index up to it).
    fn absorb(&mut self, r: &Reader, upto: Lsn, mut max: usize, ran: &mut Ran) -> bool {
        // (a segment whose index is still being written stays in RAM, `Store::absorb`)
        for (base, end) in r.indexed() {
            if end > upto {
                break;
            }
            if end <= self.cold_end {
                continue;
            }
            let mut left = self.order.range(base..end).map(|(&l, &v)| (l, v));
            let moved: Vec<(Lsn, (u32, u32, u64))> = left.by_ref().take(max).collect();
            let next = left.next().map(|x| x.0);
            max -= moved.len();
            for (lsn, (ix, len, first)) in moved {
                self.order.remove(&lsn);
                let l = &mut self.logs[ix as usize];
                let e = l
                    .batches
                    .remove(&first)
                    .expect("an indexed batch is in its log");
                // (an emptied BTreeMap keeps its nodes: ~400 B a log, until its next batch)
                if l.batches.is_empty() {
                    l.batches = SmallMap::new();
                }
                let hi = first + e.count as u64;
                // (a run a replay kept of this segment no longer holds all it has of the log)
                ran.remove(&(ix, base));
                match l.cold.last_mut().filter(|c| c.base == base) {
                    Some(c) => (c.lo, c.hi) = (c.lo.min(first), c.hi.max(hi)),
                    None => l.cold.push(Cold {
                        base,
                        lo: first,
                        hi,
                    }),
                }
                let (_, t) = self.segs.entry(base).or_insert((end, (0, 0, 0)));
                (t.0, t.1, t.2) = (t.0 + 1, t.1 + e.count as u64, t.2 + len as u64);
                let s = self.streams.get_mut(&l.id.stream).unwrap();
                s.dirty = true;
                let time = s.order.remove(&lsn).unwrap_or(0);
                if s.order.is_empty() {
                    s.order = SmallMap::new();
                }
                let cs = s.cold.entry(base).or_insert(ColdStream {
                    end,
                    min: (u64::MAX, u64::MAX, Lsn::MAX),
                    ..Default::default()
                });
                cs.batches += 1;
                cs.events += e.count as u64;
                cs.bytes += len as u64;
                cs.max_time = cs.max_time.max(time);
                cs.min = cs.min.min((time, first, lsn));
                s.cold_last = s.cold_last.max(lsn);
            }
            self.cold_end = next.unwrap_or(end);
            if next.is_some() {
                return false;
            }
        }
        true
    }

    /// The batch logged at `lsn` (`m`), if it is still retained here: its log. Its stream must
    /// be awake.
    fn live(&self, lsn: Lsn, m: &Meta) -> Option<u32> {
        let (l, _) = decode_record_key(&m.key).ok()?;
        let ix = self.ix_of(&l)?;
        (self.visible(lsn, m, l.epoch, self.stream_of(ix).floors())).then_some(ix)
    }

    /// Whether the record logged at `lsn` (`m`, of a writer log of `epoch`) is served here, by
    /// its stream's `floors` (`StreamLog::floors`): not below the node's floor or a floor of
    /// its stream, nor dead.
    fn visible(&self, lsn: Lsn, m: &Meta, epoch: u64, (own, epoch_floor, since): Floors) -> bool {
        lsn >= self.floor.max(since)
            && (m.time_ms, m.first_seq, lsn) >= own
            && epoch >= epoch_floor
            && !self.dead.contains(&lsn)
    }

    /// Forgets the stream's oldest batches while `over` (its bytes, the batch) says so, oldest
    /// first by `Age`: a batch copied forward keeps its append time, so it still
    /// goes first. Returns how many. Reads one absorbed segment's runs at a time: the one whose
    /// oldest may be the oldest (`ColdStream::min`), as long as it is.
    /// Limitation: scans the stream's RAM batches per segment visited; keep them by time if a
    /// stream with a large active segment trims often enough to matter.
    /// The sequence number retention keeps `stream` from (u64::MAX: anywhere).
    fn kept_from(&self, stream: &str) -> u64 {
        self.keep.get(stream).copied().unwrap_or(u64::MAX)
    }

    fn trim_while(
        &mut self,
        r: &Reader,
        stream: &str,
        mut over: impl FnMut(u64, &Rec) -> bool,
    ) -> usize {
        // a part that yields nothing (its totals disagree with its index) ends it: no spinning
        let (mut n, mut went) = (0, true);
        'parts: while went {
            let Some(s) = self.streams.get(stream) else {
                break 'parts;
            };
            // by the oldest each may hold: RAM (exact; None) and the absorbed segments
            let ram = s
                .order
                .iter()
                .map(|(&lsn, &time)| (time, self.order[&lsn].2, lsn))
                .min();
            // (exact from here: the bound `hold` keeps goes stale when the oldest are absorbed)
            if let Some(oldest) = ram {
                self.streams.get_mut(stream).unwrap().ram_oldest = oldest.0;
            }
            let s = &self.streams[stream];
            let mut parts: Vec<(Age, Option<Lsn>)> = s
                .cold
                .iter()
                .filter(|(_, cs)| cs.batches > 0)
                .map(|(&base, cs)| (cs.min, Some(base)))
                .chain(ram.map(|x| (x, None)))
                .collect();
            parts.sort_unstable();
            // the part to read, and the oldest any other part may hold
            let Some(&(_, base)) = parts.first() else {
                break 'parts;
            };
            let bound = parts.get(1).map(|p| p.0);
            let mut recs = match base {
                Some(base) => match self.seg_recs(r, s, base) {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::error!("reading the index of segment at {base}: {e}");
                        break 'parts;
                    }
                },
                None => s
                    .order
                    .iter()
                    .map(|(&lsn, &time)| {
                        let (ix, _, first) = self.order[&lsn];
                        let e = self.logs[ix as usize].batches[&first];
                        Rec {
                            lsn,
                            ix,
                            first,
                            e,
                            time,
                        }
                    })
                    .collect(),
            };
            recs.sort_unstable_by_key(|x| (x.time, x.first, x.lsn));
            let before = n;
            let mut raised = false;
            for x in recs {
                // where it stops, at another part's turn or at a batch within the limits, is
                // the oldest this part still holds: known from now on, so a trim with nothing
                // to forget does not read this part's index to find that out again
                let s = self.streams.get_mut(stream).unwrap();
                let (turn, age) = (
                    bound.is_some_and(|b| (x.time, x.first, x.lsn) >= b),
                    (x.time, x.first, x.lsn),
                );
                if turn || !over(s.bytes, &x) {
                    match base {
                        Some(base) => {
                            let min = &mut s.cold.get_mut(&base).unwrap().min;
                            raised = std::mem::replace(min, age) != age;
                            s.dirty = true;
                        }
                        None => s.ram_oldest = x.time,
                    }
                    if turn {
                        break;
                    }
                    break 'parts;
                }
                // forgotten oldest first: everything older is gone too
                let s = self.streams.get_mut(stream).unwrap();
                s.floor = s.floor.max((x.time, x.first, x.lsn + 1));
                s.dirty = true;
                match base {
                    Some(_) => self.forget_cold(r, x),
                    None => self.forget(r, x.lsn),
                }
                n += 1;
            }
            went = n > before || raised;
        }
        n
    }

    /// What the streams in RAM cost (`cost`, summed): every log in RAM is one of theirs.
    fn hot_bytes(&self) -> usize {
        STREAM_COST * self.streams.len() + LOG_COST * self.logs.len()
    }

    /// Puts dormant streams that are not used for `idle_ms` out of RAM, and the least recently
    /// used ones while the streams in RAM cost more than `budget` bytes. Only a stream whose
    /// summary is written (not `dirty`) and with no batch in RAM leaves. Returns what left, for
    /// the caller to free off the store's lock (freeing takes longer than the sweeps).
    /// `keep`: a stream that stays whatever it costs (`Store::relieve`).
    fn evict(&mut self, idle_ms: u64, budget: usize, keep: Option<&str>) -> Evicted {
        let logs = &self.logs;
        let idle = |n: &str, s: &StreamLog| {
            keep != Some(n)
                && !s.dirty
                && s.order.is_empty()
                && s.logs
                    .iter()
                    .all(|&ix| logs[ix as usize].batches.is_empty())
        };
        let mut held: usize = self.streams.values().map(cost).sum();
        let mut out: Vec<(u64, usize)> = self
            .streams
            .iter()
            .filter(|(n, s)| idle(n, s))
            .map(|(_, s)| (s.used, cost(s)))
            .collect();
        out.sort_unstable();
        // the newest use that leaves, and how many streams of that use do
        let (mut upto, mut ties, mut n) = (0, 0, 0);
        for (used, c) in out {
            if self.now.saturating_sub(used) < idle_ms && held <= budget {
                break;
            }
            held -= c;
            ties = if used == upto { ties + 1 } else { 1 };
            (upto, n) = (used, n + 1);
        }
        // one sweep of each map, not a lookup per stream: they are bigger than the caches
        let mut gone = vec![false; self.next_ix as usize];
        let streams: Vec<_> = self
            .streams
            .extract_if(|n, s| {
                let out = s.used < upto || s.used == upto && ties > 0;
                if !(out && idle(n, s)) {
                    return false;
                }
                ties -= (s.used == upto) as usize;
                for &ix in &s.logs {
                    gone[ix as usize] = true;
                }
                true
            })
            .collect();
        let logs: Vec<_> = self.logs.extract_if(|&ix, _| gone[ix as usize]).collect();
        self.ix.retain(|_, ix| !gone[*ix as usize]);
        self.fast.retain(|_, ix| !gone[*ix as usize]);
        self.free
            .extend((0..self.next_ix).filter(|&ix| gone[ix as usize]));
        // the maps keep their capacity: give it back once most of it is free
        self.streams.shrink_to_fit();
        self.logs.shrink_to_fit();
        self.free.shrink_to_fit();
        self.evictions += n as u64;
        (streams, logs)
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
}

impl Drop for Watch<'_> {
    fn drop(&mut self) {
        let mut g = self.store.watchers.lock();
        // the stream's feeds are counted in the map, under this lock (not by the handles
        // held: a feed lets go of its own after the lock, and two that ended together each
        // saw the other's)
        if let Some(w) = g.get_mut(&self.stream) {
            w.feeds -= 1;
            if w.feeds == 0 && w.many.is_empty() {
                g.remove(&self.stream);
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
    /// Rebuilds the index from the segment log, one chunk of its index at a time: the batches
    /// of sealed segments end up on disk, not in RAM. Its summaries are in RAM (no data
    /// directory: tests and tools).
    pub fn load(reader: Reader) -> anyhow::Result<Store> {
        Self::open(reader, Db::memory())
    }

    /// Opens the store over the segment log with the summaries in `db`: back to the last
    /// checkpoint, then the log past it replayed. Without a checkpoint (a new database) the whole
    /// log is replayed. Streams the replay does not touch stay dormant.
    pub fn open(reader: Reader, db: Db) -> anyhow::Result<Store> {
        Self::open_with(reader, db, &Recovery::default())
    }

    /// `open`, saying in `rec` how far it is.
    pub fn open_with(reader: Reader, db: Db, rec: &Recovery) -> anyhow::Result<Store> {
        // LSNs are dense: each chunk is the next 64k of them
        Self::replay(reader, db, 1 << 16, rec)
    }

    /// `open`, with the log's index read `chunk` records at a time; the sealed segments a
    /// chunk ends past leave RAM before the next is read.
    fn replay(reader: Reader, db: Db, chunk: usize, rec: &Recovery) -> anyhow::Result<Store> {
        reader.wait_indexed(); // (as `absorb` does; an open's segments are all indexed)
        let cp = db.checkpoint().map_err(anyhow::Error::msg)?;
        let known = AtomicU64::new(0);
        let s = Store {
            inner: Mutex::default(),
            peers: Mutex::default(),
            watchers: Mutex::default(),
            reader,
            db,
            writing: Mutex::new(cp.as_ref().map(encode_checkpoint).unwrap_or_default()),
            in_flight: AtomicU64::new(0),
            known,
            unlocked_reads: Default::default(),
            viewed: Default::default(),
        };
        {
            let r = &s.reader;
            let mut g = s.inner.lock();
            let inner = &mut *g;
            inner.now = now_ms();
            let (first, end) = (r.first_lsn(), r.next_lsn());
            let cp = cp.unwrap_or_default();
            anyhow::ensure!(
                cp.contiguous <= end,
                "the streams database covers the log up to lsn {}, but the log ends at {end}: \
                 remove streams.redb to rebuild it from the log",
                cp.contiguous
            );
            inner.floor = cp.floor.max(first);
            (inner.batches, inner.events, inner.bytes) = cp.totals;
            inner.segs = cp.segs.into_iter().map(|(b, e, t)| (b, (e, t))).collect();
            inner.dead = Arc::new(cp.dead.into_iter().filter(|&l| l >= first).collect());
            *s.peers.lock() = PeerState {
                peers: cp.peers.into_iter().map(|(p, i, n)| (p, (i, n))).collect(),
                boots: cp.boots,
            };
            inner.doomed = cp.doomed.into_iter().filter(|&(l, _)| l >= first).collect();
            inner.residue = Some(cp.residue).filter(|&t| t > 0);
            // (a log trimmed before the batches it held are back, those in RAM at the
            // checkpoint and those logged after it, would forget the gaps between them: its
            // trim waits for the replay)
            inner.held_back = Some(BTreeSet::new());
            let mut ran = Ran::new();
            // segments retention dropped after the checkpoint
            let gone: Vec<Lsn> = (inner.segs.iter())
                .filter(|(_, (end, _))| *end <= first)
                .map(|x| *x.0)
                .collect();
            for base in gone {
                inner.drop_segment(r, base);
            }
            let in_ram = |lsn: Lsn| {
                let i = cp.ram.partition_point(|&(a, _)| a <= lsn);
                i > 0 && lsn < cp.ram[i - 1].1
            };
            inner.contiguous = end; // everything recovered is durable
            let from = cp.cold_end.max(first);
            inner.cold_end = from;
            rec.phase("index replay", "records", end.saturating_sub(from));
            // the batches in RAM at the checkpoint first (counted already): a batch replayed as
            // new after them sees those later in the log than it
            for &(a, b) in &cp.ram {
                let b = b.min(end);
                for at in (a.max(from)..b).step_by(chunk) {
                    let es = r.entries(at, (b - at).min(chunk as u64) as usize)?;
                    anyhow::ensure!(!es.is_empty(), "the log's index ends at lsn {at}");
                    for e in es {
                        inner.put_back(&s.db, r, &e)?;
                    }
                }
            }
            for at in (from..end).step_by(chunk) {
                inner.absorb(r, at, usize::MAX, &mut ran); // what the chunks before replayed
                let es = r.entries(at, chunk)?;
                anyhow::ensure!(!es.is_empty(), "the log's index ends at lsn {at} of {end}");
                let next = at - from + es.len() as u64;
                for e in es {
                    let (log, replaces) = decode_record_key(&e.meta.key)?;
                    inner.wake(&s.db, r, &log.stream, false)?;
                    let first = e.meta.first_seq;
                    let new = Entry {
                        lsn: e.lsn,
                        count: e.meta.count,
                        crc: e.meta.tag,
                        len: e.payload_len,
                    };
                    if e.lsn < cp.contiguous || in_ram(e.lsn) {
                        continue; // indexed at the checkpoint (and back in RAM if it was there)
                    }
                    // forgotten in RAM past `contiguous` (retention), or superseded (`dead`),
                    // or of a stream given up after it was logged (`release`)
                    let since = inner.streams.get(&log.stream).map_or(0, |s| s.since);
                    if inner.dead.contains(&e.lsn) || e.lsn < since {
                        continue;
                    }
                    // (a retired log's batch: from its frontier, `RestoreOnReplay`)
                    inner.restore(&s.db, &log)?;
                    let ix = inner.intern(&log);
                    // (a batch clear of what the replay met of its log overlaps nothing)
                    let end = first + new.count as u64;
                    inner.meet(ix);
                    let hit = match inner.clear(r, ix, first, end)? {
                        true => None,
                        false => inner.replay_overlap(&mut ran, r, ix, first, end)?,
                    };
                    // the reference at every step of every replay a test runs: `overlap`,
                    // which keeps nothing (its reads not counted)
                    #[cfg(any(test, feature = "test-util"))]
                    {
                        let n = inner.reads.get();
                        let want = inner.overlap(r, ix, first, end)?;
                        inner.reads.set(n);
                        let key = |h: Option<(u64, Entry)>| h.map(|(s, e)| (s, e.lsn, e.crc));
                        assert_eq!(key(hit), key(want), "{log:?} {first}..{end}");
                    }
                    cover(&mut inner.meet(ix).runs, first, end);
                    if let Some((s0, x)) = hit {
                        let replacement = replaces && s0 == first && x.count == new.count;
                        // (a replacement of the same bytes is a scrub's restore: it takes the
                        // place of a copy that no longer reads, the Scrub model replay_keeps_replacement)
                        if !replacement && s0 == first && x.crc == new.crc && x.count == new.count {
                            Arc::make_mut(&mut inner.dead).insert(e.lsn); // logged twice (a repair raced a replicate): keep the first
                            continue;
                        }
                        if !replacement {
                            anyhow::bail!(
                                "conflicting batches in the log at lsn {}: {:?} seq {}",
                                e.lsn,
                                log,
                                first
                            );
                        }
                        // a node's bytes a majority did not hold, replaced with theirs
                        inner.unindex(r, ix, first)?;
                        ran.clear(); // (it took the batch out of its run)
                    }
                    inner.logs[ix as usize].batches.insert(first, new);
                    inner.join(ix);
                    inner.index(r, e.lsn, ix, first, new, e.meta.time_ms);
                    // as when it became durable: deleted with its log. (A floors' record is
                    // applied once the replay is done, with those below the checkpoint:
                    // `reapply_floors`; what it deletes of the batches replayed after it goes
                    // then.)
                    inner.settle(&s.db, r, &log, e.lsn, || None);
                }
                rec.at(next);
            }
            inner.absorb(r, end, usize::MAX, &mut ran);
            // (each log's batches are all back, those logged after the checkpoint too)
            for ix in inner.held_back.take().into_iter().flatten() {
                if inner.logs.contains_key(&ix) {
                    inner.below_held(r, ix);
                }
            }
            inner.seen = HashMap::new();
        }
        s.reapply_floors(rec)?;
        rec.done();
        s.count_known()?;
        Ok(s)
    }

    /// The batch of the floors' stream at `lsn`.
    fn floors_at(&self, lsn: Lsn) -> anyhow::Result<Batch> {
        let rec = self.reader.read(lsn)?;
        let rec = rec.with_context(|| format!("the floors' record at lsn {lsn} is gone"))?;
        Batch::parse(rec.payload)
    }

    /// Applies the floors' records the log still holds, again: one this node stored and did
    /// not apply (the stream's summary did not read then; a node of a version before deletes
    /// stores the record as any batch) lies below the checkpoint, where no replay finds it.
    /// Limitation: a summary read per delete the log retains, at every start; the checkpoint
    /// could hold the LSN they are applied up to if starts get slow.
    fn reapply_floors(&self, rec: &Recovery) -> anyhow::Result<()> {
        let mut seen = HashMap::new();
        let lsns = self.lsns(FLOORS);
        rec.phase("deletes", "records", lsns.len() as u64);
        for (i, lsn) in lsns.into_iter().enumerate() {
            rec.at(i as u64 + 1);
            for (stream, epoch, at) in floors_in(&self.floors_at(lsn)?) {
                let mut g = self.inner.lock();
                // (a stream out of RAM whose summary holds the floor stays there)
                let known = self.floor_of(&g, &stream, &mut seen);
                if known.is_ok_and(|f| f.1 < epoch) {
                    g.set_floor(&self.db, &self.reader, &stream, epoch, at);
                    seen.remove(&stream);
                }
            }
        }
        Ok(())
    }

    fn count_known(&self) -> anyhow::Result<()> {
        let n = self.db.streams().map_err(anyhow::Error::msg)?;
        self.known.store(n, Relaxed);
        Ok(())
    }

    /// Moves the batches of sealed segments out of RAM once each of them is durable.
    /// A slice at a time, the lock let go after each for as long as the slice held it: an
    /// append takes the lock twice, and whoever waits for it (the runtime's workers) has it
    /// half the time, not once a slice (an earlier change). It runs on a blocking thread.
    /// Limitation: half the lock's time; less if an absorb's length starts to matter.
    pub fn absorb(&self) {
        // (the index of the segment a roll sealed last is written after it: its batches stay
        // here till then, or each point lookup in it would scan it, an earlier change; waited for without
        // the lock, so appends go on)
        self.reader.wait_indexed();
        let mut g = self.inner.lock();
        let upto = g.contiguous;
        let mut t = crate::clock::now();
        while !g.absorb(&self.reader, upto, ABSORB_SLICE, &mut Ran::new()) {
            let held = crate::clock::elapsed(t);
            #[cfg(not(all(test, shuttle)))]
            parking_lot::MutexGuard::unlocked(&mut g, || std::thread::sleep(held));
            #[cfg(all(test, shuttle))]
            {
                drop(g);
                std::thread::sleep(held);
                g = self.inner.lock();
            }
            t = crate::clock::now();
        }
    }

    /// One slice of `absorb`, of at most `max` batches.
    #[cfg(test)]
    fn absorb_some(&self, max: usize) {
        self.reader.wait_indexed();
        let mut g = self.inner.lock();
        let upto = g.contiguous;
        g.absorb(&self.reader, upto, max, &mut Ran::new());
    }

    /// Wakes the stream (see `Inner::wake`), logging what fails.
    fn wake(&self, g: &mut Inner, stream: &str, touch: bool) -> bool {
        match g.wake(&self.db, &self.reader, stream, touch) {
            Ok(()) => true,
            Err(e) => {
                tracing::error!("waking stream {stream:?}: {e}");
                false
            }
        }
    }

    /// `Inner::wake_log`: the log's stream awake, and the log in RAM if it is retired.
    fn wake_log(&self, g: &mut Inner, log: &LogId, touch: bool) -> bool {
        match g.wake_log(&self.db, &self.reader, log, touch) {
            Ok(()) => true,
            Err(e) => {
                tracing::error!("waking {log:?}: {e}");
                false
            }
        }
    }

    pub fn reserve(&self, b: &Batch) -> Reserve {
        self.reserve_as(b, false)
    }

    /// `reserve` for a batch of a client or a peer's replication, not repair's: a batch new
    /// here of an epoch below the newest its writer has here is refused (the
    /// CursorBound model, Fence): a reader may have read that epoch to its end and folded it.
    pub fn reserve_fenced(&self, b: &Batch) -> Reserve {
        self.reserve_as(b, true)
    }

    fn reserve_as(&self, b: &Batch, fenced: bool) -> Reserve {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        if let Err(e) = inner.wake_log(&self.db, &self.reader, &b.id.log, true) {
            return Reserve::Error(format!("{:?}: waking its stream: {e}", b.id.log));
        }
        let first = b.id.first_seq;
        let end = b.end_seq();
        // of a deleted log (the Delete model in crates/models/src/mesh_a.rs, Refuse)
        if b.id.log.epoch < inner.epoch_floor(&b.id.log.stream) {
            return Reserve::Expired;
        }
        // of an epoch below its writer's newest here, new or held (the CursorBound model in crates/models/src/cursor.rs,
        // Fence and NoFencedCopy: a retry of one held is no copy either). Not the node's own
        // streams (`__`): no reader folds them, and a clock stepped back gives a restarted
        // node's own writer an older epoch than the last
        let log = &b.id.log;
        if fenced && !log.stream.starts_with("__") {
            match inner.newest(&self.db, &log.stream, &log.writer) {
                Ok(n) if log.epoch < n => {
                    return Reserve::Closed(format!(
                        "{log:?} is closed: epoch {n} of its writer is stored here"
                    ));
                }
                Err(e) => return Reserve::Error(format!("{log:?}: its writer's epochs: {e}")),
                Ok(_) => {}
            }
        }
        // in a range its log forgot: refused, unless it is the very batch the log still holds
        // there. A stream trims oldest first by append time, so a batch that arrived after a
        // later sequence of its log (a late one, a repair's) can outlive it, below the floor
        // its trim raised: its retry is a duplicate of what is stored, not expired. One the
        // log never held between what it forgot is taken (the LogFloor model in crates/models/src/store.rs, Refused).
        let below = inner.went(&self.reader, &b.id.log, first, end);
        let ix = inner.intern(&b.id.log);
        match inner.overlap(&self.reader, ix, first, end) {
            Ok(Some((s, e))) if s == first && e.crc == b.ident && e.count == b.count => {
                return Reserve::Duplicate(match inner.pending.get(&(ix, first)) {
                    Some(tx) => tx.subscribe(),
                    None => watch::channel(State::Durable).1,
                });
            }
            _ if below => return Reserve::Expired,
            Err(e) => return Reserve::Error(format!("{:?}: reading the index: {e}", b.id.log)),
            Ok(Some((s, e))) => {
                return Reserve::Conflict(format!(
                    "{:?} seq {first}..{end} overlaps stored {s}..{}",
                    b.id.log,
                    s + e.count as u64
                ));
            }
            Ok(None) => {}
        }
        inner.logs[ix as usize].batches.insert(
            first,
            Entry {
                lsn: PENDING,
                count: b.count,
                crc: b.ident,
                len: b.bytes.len() as u32,
            },
        );
        inner
            .pending
            .insert((ix, first), watch::channel(State::Pending).0);
        inner.join(ix);
        Reserve::New
    }

    /// `b` as written to the log at `lsn` (its bytes may be fewer than reserved: dedup).
    pub fn mark_durable(&self, b: &Batch, lsn: Lsn) {
        let id = &b.id;
        let time = self.time_of(lsn);
        let mut g = self.inner.lock();
        let inner = &mut *g;
        let Some(ix) = inner.ix_of(&id.log) else {
            return;
        };
        let first = id.first_seq;
        let Some(e) = inner.logs[ix as usize].batches.get_mut(&first) else {
            return;
        };
        if e.durable() {
            return;
        }
        e.lsn = lsn;
        e.len = b.bytes.len() as u32;
        let e = *e;
        if let Some(tx) = inner.pending.remove(&(ix, first)) {
            tx.send_replace(State::Durable);
        }
        inner.index(&self.reader, lsn, ix, first, e, time);
        inner.settle(&self.db, &self.reader, &id.log, lsn, || Some(b.clone()));
        inner.advance_contiguous(&self.watchers);
    }

    /// The append time the log gave the record at `lsn`: what retention by age, a seek by time
    /// and the stream's trim order go by, the same in RAM as once absorbed.
    fn time_of(&self, lsn: Lsn) -> u64 {
        // Limitation: `lsn` was just written (the active segment's index, in RAM); were it not
        // readable, now stands in, unlogged
        self.reader
            .time_ms(lsn)
            .ok()
            .flatten()
            .unwrap_or_else(now_ms)
    }

    /// Whether `b` can replace what this node holds under its identity: a durable batch with
    /// other bytes over exactly the same sequence range. Limitation: an overlap of another shape
    /// stays a logged conflict; replace those too if writers ever reuse identities that way.
    pub fn replaceable(&self, b: &Batch) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &b.id.log, false);
        self.durable_at(&g, &b.id.log, b.id.first_seq)
            .is_some_and(|e| e.count == b.count && e.crc != b.ident)
    }

    /// Whether `b` is the batch this node holds under its identity, as it acknowledged it: a
    /// durable batch of the same range and the same bytes. What a scrub's restore takes in the
    /// place of a copy that no longer reads (`Node::restore`; the Scrub model, same_ident).
    pub fn restorable(&self, b: &Batch) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &b.id.log, false);
        self.durable_at(&g, &b.id.log, b.id.first_seq)
            .is_some_and(|e| e.count == b.count && e.crc == b.ident)
    }

    /// `b`, logged at `lsn` with a replacing key, takes the place of the `replaceable` (or
    /// `restorable`) batch.
    pub fn replace(&self, b: &Batch, lsn: Lsn) {
        let time = self.time_of(lsn);
        let mut g = self.inner.lock();
        let inner = &mut *g;
        self.wake_log(inner, &b.id.log, false);
        let ix = inner.intern(&b.id.log);
        let first = b.id.first_seq;
        if let Err(e) = inner.unindex(&self.reader, ix, first) {
            tracing::error!("reading the index of {:?}: {e}", b.id.log);
        }
        let e = Entry {
            lsn,
            count: b.count,
            crc: b.ident,
            len: b.bytes.len() as u32,
        };
        inner.logs[ix as usize].batches.insert(first, e);
        inner.join(ix);
        inner.index(&self.reader, lsn, ix, first, e, time);
        // as any batch that becomes durable: its log may have been deleted since `replaceable`
        inner.settle(&self.db, &self.reader, &b.id.log, lsn, || Some(b.clone()));
        inner.advance_contiguous(&self.watchers);
    }

    pub fn mark_failed(&self, id: &BatchId) {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        if let Some(ix) = inner.ix_of(&id.log)
            && let Some(tx) = inner.pending.remove(&(ix, id.first_seq))
        {
            inner.logs[ix as usize].batches.remove(&id.first_seq);
            tx.send_replace(State::Failed);
            // (it may have been the lowest batch the log held below its floor: the gap below
            // what is left goes, as at a trim)
            inner.trim_below_held(&self.reader, ix);
        }
    }

    /// Forgets every batch below the log's new first LSN (retention).
    pub fn trim(&self, floor: Lsn) {
        let mut g = self.inner.lock();
        // (the node cap cuts any stream: every waiting feed looks again)
        self.watchers.lock().iter().for_each(|(s, w)| w.fire(s));
        let inner = &mut *g;
        let r = &self.reader;
        inner.contiguous = inner.contiguous.max(floor);
        // (what a delete doomed below the floor is off the disk)
        inner.doomed.retain(|&l, _| l >= floor);
        let mut bases: Vec<(Lsn, Lsn)> = inner
            .streams
            .values()
            .flat_map(|s| s.cold.iter().map(|(&b, cs)| (b, cs.end)))
            .filter(|&(b, _)| b < floor)
            .collect();
        // whole segments of dormant streams too: their totals go now
        bases.extend(inner.segs.range(..floor).map(|(&b, &(end, _))| (b, end)));
        bases.sort_unstable();
        bases.dedup();
        // a floor inside a segment (the node drops whole ones; tests) cuts dormant streams too
        if bases.iter().any(|&(_, end)| end > floor) {
            let mut names = vec![];
            let read = self.db.each(|n, _| names.push(n.to_string()));
            read.unwrap_or_else(|e| tracing::error!("{e}"));
            for name in names {
                self.wake(inner, &name, false);
            }
        }
        // a segment the floor cuts through: its batches below the floor, read at the old floor
        let mut cut = vec![];
        for &(base, _) in bases.iter().filter(|&&(_, end)| end > floor) {
            for s in inner
                .streams
                .values()
                .filter(|s| s.cold.contains_key(&base))
            {
                match inner.seg_recs(r, s, base) {
                    Ok(v) => cut.extend(v.into_iter().filter(|x| x.lsn < floor)),
                    Err(e) => tracing::error!("reading the index of segment at {base}: {e}"),
                }
            }
        }
        // then the floor, before anything is forgotten: a log's gap below what it holds goes
        // with what it forgot (`below_held`), which it reads at the floor, as a restart does
        // (`model_dormant`: one read below the new floor kept the gap the restart closed)
        inner.floor = inner.floor.max(floor);
        let gone: Vec<Lsn> = inner.order.range(..floor).map(|(&l, _)| l).collect();
        for lsn in gone {
            inner.forget(r, lsn);
        }
        for (base, end) in bases {
            if end <= floor {
                inner.drop_segment(r, base);
            }
        }
        for x in cut {
            inner.forget_cold(r, x);
        }
        let kept = Arc::make_mut(&mut inner.dead).split_off(&floor);
        inner.dead = Arc::new(kept);
    }

    /// One stream's own retention: drops its oldest batches while it holds more than
    /// `max_bytes`, or while they are older than `max_age_ms` at `now_ms`. Returns how many.
    pub fn trim_stream(
        &self,
        stream: &str,
        max_bytes: Option<u64>,
        max_age_ms: Option<u64>,
        now_ms: u64,
    ) -> usize {
        let mut g = self.inner.lock();
        // (a dormant stream with nothing due stays out of RAM: every fetch of a peer's
        // repair expires its stream first)
        let quiet = |v: &Inner| !v.due(stream, max_bytes, max_age_ms, now_ms);
        if self.asleep(&g, &any_log(stream)).is_some_and(|v| quiet(&v)) {
            return 0;
        }
        self.wake(&mut g, stream, false);
        if quiet(&g) {
            return 0;
        }
        // (an owned stream's checkpoint and what follows it stay: a batch that ends past it;
        // read under the lock the trim holds, so a pin made before it is seen)
        let keep = g.kept_from(stream);
        let n = g.trim_while(&self.reader, stream, |bytes, x| {
            let due = max_bytes.is_some_and(|m| bytes > m)
                || max_age_ms.is_some_and(|a| now_ms.saturating_sub(x.time) > a);
            due && x.first + x.e.count as u64 <= keep
        });
        // a feed that waited for a batch retention just took reads on from the trim
        if let Some(w) = self.watchers.lock().get(stream).filter(|_| n > 0) {
            w.fire(stream);
        }
        n
    }

    /// Owned stream `stream`'s checkpoint is at sequence number `ckpt` (None: it has none):
    /// its retention (`trim_stream`) keeps the log from the batch that holds it. Limitation: one
    /// number a stream, any of its logs (a writer log beside the owner's is kept the same);
    /// packs', extents' and compaction's retention do not look (`LocalNode::owned_control`
    /// refuses an owner on those classes).
    pub fn keep(&self, stream: &str, ckpt: Option<u64>) {
        let mut g = self.inner.lock();
        match ckpt {
            Some(c) => g.keep.insert(stream.into(), c),
            None => g.keep.remove(stream),
        };
    }

    /// Whether this node holds `log`'s sequence number `k` as retention left it (its first
    /// batch here starts at or before it), and if so retention keeps the stream from `k` on as
    /// well as from what it kept already: one step under the lock retention trims under (model
    /// rule `ckpt_held`), so a trim never takes `k` between the look and the pin. A node that
    /// never held `k` says no. `Store::keep` then sets what the copy took.
    pub fn pin(&self, log: &LogId, k: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        let mut first = None;
        let read = g.log(log).map(|(ix, _)| ix).map(|ix| {
            g.log_from(&self.reader, ix, (0, u64::MAX), |seq, e| {
                first = e.durable().then_some(seq);
                first.is_none()
            })
        });
        let held = matches!(read, Some(Ok(()))) && first.is_some_and(|f| f <= k);
        if held {
            let at = g.keep.entry(log.stream.clone()).or_insert(k);
            *at = (*at).min(k);
        }
        held
    }

    /// Where retention keeps owned stream `stream` from (`keep`, `pin`), if anywhere.
    pub fn kept(&self, stream: &str) -> Option<u64> {
        self.inner.lock().keep.get(stream).copied()
    }

    /// Deletes the stream below `epoch`: every writer log of it with a lower epoch, for good
    /// (see `Inner::set_floor`). Returns how many batches it forgot. A delete is a record of
    /// the floors' stream (`FLOORS`), which every node applies when it becomes durable there;
    /// the node that accepted it also calls this once the record is acknowledged, as its own
    /// copy may still be on its way to the log.
    pub fn set_floor(&self, stream: &str, epoch: u64) -> usize {
        (self.inner.lock()).set_floor(&self.db, &self.reader, stream, epoch, now_ms())
    }

    /// The highest LSN the log must be rewritten past by now: what deletes made at or before
    /// `before` (ms) doom (`Node::retain_segments`). None: nothing.
    pub fn doomed_to(&self, before: u64) -> Option<Lsn> {
        let g = self.inner.lock();
        if before == u64::MAX {
            return g.doomed.last_key_value().map(|x| *x.0);
        }
        (g.doomed.iter())
            .take_while(|x| *x.1 <= before)
            .last()
            .map(|x| *x.0)
    }

    /// When the oldest delete was made whose bytes this node's disk may still hold (ms): in
    /// its log, or in a spare or the active segment's tail not scrubbed since.
    pub fn oldest_doomed(&self) -> Option<u64> {
        let g = self.inner.lock();
        let step = g.doomed.values().next().copied();
        [step, g.residue].into_iter().flatten().min()
    }

    /// Since when the spares and the active segment's tail are to be scrubbed (ms).
    pub fn residue(&self) -> Option<u64> {
        self.inner.lock().residue
    }

    /// The spares and the active segment's tail were scrubbed (`Wal::scrub`) after the
    /// residue was `seen`: a delete made since is still to scrub for.
    pub fn scrubbed(&self, seen: Option<u64>) {
        let mut g = self.inner.lock();
        if g.residue == seen {
            g.residue = None;
        }
    }

    /// The deletes the log still holds a record of: each stream, the epoch it is deleted
    /// below and when (ms: `floors_in`), what `reapply_floors` applies again at a start.
    pub fn deletes(&self) -> anyhow::Result<Vec<(String, u64, u64)>> {
        let mut out = vec![];
        for lsn in self.lsns(FLOORS) {
            out.extend(floors_in(&self.floors_at(lsn)?));
        }
        Ok(out)
    }

    /// A restore says the log begins at `seq` (`archive::restore`: the archive holds nothing
    /// of it below, since the node that archived it had trimmed it to there): its trimmed
    /// floor is raised to `seq`, so a reader from the start begins there and no repair waits
    /// for what no node holds. Only where this node holds the log and nothing of it below
    /// `seq`: a batch another node's chunks brought stays, and its own trim says where the
    /// log begins. Not a deleted log. False: nothing changed.
    pub fn start_at(&self, log: &LogId, seq: u64) -> bool {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        // (a stream whose summary does not read is told nothing)
        let woke = inner.wake(&self.db, &self.reader, &log.stream, false);
        let Some((ix, l)) = inner.log(log).filter(|_| woke.is_ok()) else {
            return false;
        };
        let below = l.trimmed;
        if below >= seq
            || log.epoch < inner.epoch_floor(&log.stream)
            || !matches!(inner.overlap(&self.reader, ix, below, seq), Ok(None))
        {
            return false;
        }
        inner.trim_log(&self.reader, ix, 0, seq);
        true
    }

    /// An owner says retention took the log below `seq` at the node it fetches from (F1-2,
    /// `Control::Own`'s `gone`; model `skip_trimmed`): each range below `seq` this node lacks
    /// is gone here too, as if it had held those batches and dropped them, so the log is
    /// contiguous to `seq` and repair asks no peer for them. What it holds below stays; a
    /// deleted log is left as it is. It lasts as a trim does: in the stream's summary
    /// (`log_sum`) from its next checkpoint or eviction; a crash before that forgets it, and
    /// the node then says less than it holds (which no owner takes for more) until an owner
    /// tells it again.
    pub fn gone_below(&self, log: &LogId, seq: u64) {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        if inner.wake_log(&self.db, &self.reader, log, false).is_err()
            || log.epoch < inner.epoch_floor(&log.stream)
        {
            return;
        }
        let ix = inner.intern(log);
        inner.join(ix);
        loop {
            let lo = inner.logs[ix as usize].contiguous();
            // up to the next batch it holds (`trim_log` moves the log's end on past it); an
            // index that does not read: nothing more goes, and the node says what it holds
            let next = inner.overlap(&self.reader, ix, lo, seq);
            let hi = next.map_or(lo, |n| n.map_or(seq, |(first, _)| first));
            if hi <= lo {
                return;
            }
            inner.trim_log(&self.reader, ix, lo, hi);
        }
    }

    /// The epoch the stream is deleted below (0: never deleted, or its summary does not read).
    /// From its summary if it is out of RAM, where it stays.
    pub fn floor(&self, stream: &str) -> u64 {
        let g = self.inner.lock();
        (self.floor_of(&g, stream, &mut HashMap::new())).map_or(0, |f| f.1)
    }

    /// The names of the streams that hold something here and start with `prefix`, in order,
    /// after `after`: at most `limit`, and whether there are more. A deleted stream, one given
    /// up and one whose every batch retention took hold nothing and are not named. The node's
    /// own streams (`__...`) are named only under a prefix that says so.
    ///
    /// A stream out of RAM is named by its summary and is not loaded: one whose every batch
    /// is past its age limit (`age`: the limit of a stream's class, at `now_ms`) is not
    /// named; its own retention takes it when it is next loaded. (One over a size limit is
    /// named: what a trim would leave of it is not in its summary.)
    ///
    /// Not a snapshot: a stream created or deleted while a caller pages may or may not show.
    /// A stream is never missed for moving in or out of RAM meanwhile: the streams in RAM are
    /// looked at first, a stream leaves RAM only once its summary is written, and one that
    /// wakes keeps its summary. Limitation: looks at every stream in RAM a call (they are
    /// bounded by `hot_streams_bytes`), and decodes the summaries of streams that hold
    /// nothing or have expired on its way (one read each, no index and nothing kept); an
    /// ordered index of the names that hold something if a listing ever shows in a profile.
    pub fn streams(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
        age: impl Fn(&str) -> Option<u64>,
        now_ms: u64,
    ) -> anyhow::Result<(Vec<String>, bool)> {
        let wanted = |n: &str| {
            n > after && n.starts_with(prefix) && (prefix.starts_with("__") || !n.starts_with("__"))
        };
        let ram: BTreeMap<String, bool> = {
            let g = self.inner.lock();
            (g.streams.iter())
                .filter(|(n, _)| wanted(n))
                .map(|(n, s)| (n.clone(), s.bytes > 0))
                .collect()
        };
        let floor = self.inner.lock().floor;
        let mut names: BTreeSet<String> = (ram.iter())
            .filter(|(_, holds)| **holds)
            .map(|(n, _)| n.clone())
            .take(limit + 1)
            .collect();
        // the summaries, from the first name the prefix admits (no name before it has it)
        let mut found = 0;
        let mut visit = |n: &str, s: StreamSum| {
            let holds = retained(&s, floor) > 0 && !expired(&s, floor, age(n), now_ms);
            if wanted(n) && !ram.contains_key(n) && holds {
                names.insert(n.to_string());
                found += 1;
            }
            n.starts_with(prefix) && found <= limit
        };
        let from = if prefix > after {
            // the scan starts after `from`, and the prefix may itself be a stream's name
            if let Some(s) = self.db.stream(prefix).map_err(anyhow::Error::msg)? {
                visit(prefix, s);
            }
            prefix
        } else {
            after
        };
        self.db
            .after(from, &mut visit)
            .map_err(anyhow::Error::msg)?;
        let more = names.len() > limit;
        Ok((names.into_iter().take(limit).collect(), more))
    }

    /// The streams with `prefix` that hold something here, and the bytes of their batches.
    /// A sample for the usage meter: no stream is loaded for it. A stream out of RAM is read
    /// from its summary, less the segments the node dropped since (`retained`), and counts
    /// nothing once its every batch is past its age limit (`age`: its class's, at `now_ms`;
    /// `expired`): the passes trim only streams in RAM, and what an idle session holds past
    /// its limit is gone to every reader and is not a tenant's to pay for.
    /// Limitation: one read of each of the prefix's summaries a sample; keep a total per prefix
    /// and segment when a tenant's streams on a node make an hourly scan matter.
    pub fn stored(
        &self,
        prefix: &str,
        age: impl Fn(&str) -> Option<u64>,
        now_ms: u64,
    ) -> anyhow::Result<(u64, u64)> {
        let (ram, floor): (BTreeMap<String, u64>, Lsn) = {
            let g = self.inner.lock();
            let ram = g.streams.iter().filter(|(n, _)| n.starts_with(prefix));
            (ram.map(|(n, s)| (n.clone(), s.bytes)).collect(), g.floor)
        };
        let mut all: Vec<u64> = ram.values().copied().collect();
        let mut visit = |n: &str, s: StreamSum| {
            if n.starts_with(prefix) && !ram.contains_key(n) && !expired(&s, floor, age(n), now_ms)
            {
                all.push(retained(&s, floor));
            }
            n.starts_with(prefix)
        };
        // (the scan starts after the prefix, which may itself be a stream's name)
        if let Some(s) = self.db.stream(prefix).map_err(anyhow::Error::msg)? {
            visit(prefix, s);
        }
        self.db
            .after(prefix, &mut visit)
            .map_err(anyhow::Error::msg)?;
        let held = all.iter().filter(|b| **b > 0);
        Ok((held.count() as u64, all.iter().sum()))
    }

    /// Whether the stream may hold a batch past `max_age_ms` (`trim_stream`'s own first look).
    pub fn due(&self, stream: &str, max_age_ms: u64, now_ms: u64) -> bool {
        let mut g = self.inner.lock();
        // (a dormant stream's by its summary, where it stays: `trim_stream`)
        if let Some(v) = self.asleep(&g, &any_log(stream)) {
            return v.due(stream, None, Some(max_age_ms), now_ms);
        }
        self.wake(&mut g, stream, false);
        g.due(stream, None, Some(max_age_ms), now_ms)
    }

    /// `trim_stream` by age, but of each writer log only the batches that end at or before
    /// `below[log]` (a log `below` does not name keeps everything): retention on an extents
    /// stream, which cuts a log only where an arena starts (`node::extents::trim_arenas`). The
    /// batches go oldest first, and the first that stays ends the trim.
    pub fn trim_stream_below(
        &self,
        stream: &str,
        max_age_ms: u64,
        now_ms: u64,
        below: &BTreeMap<LogId, u64>,
    ) -> usize {
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, false);
        let below: HashMap<u32, u64> = (below.iter())
            .filter_map(|(log, seq)| Some((*g.ix.get(log)?, *seq)))
            .collect();
        let n = g.trim_while(&self.reader, stream, |_, x| {
            let end = x.first + x.e.count as u64;
            now_ms.saturating_sub(x.time) > max_age_ms
                && end <= below.get(&x.ix).copied().unwrap_or(0)
        });
        if let Some(w) = self.watchers.lock().get(stream).filter(|_| n > 0) {
            w.fire(stream);
        }
        n
    }

    /// When the newest batch of a writer log was appended here, if the node holds it in RAM
    /// (None: it holds none of the log in RAM, nothing of it, or the batches it holds in RAM
    /// are not the log's last: an old one the cleaner copied forward is back in RAM with its
    /// first append's time (`moved`) while the newest is in an absorbed segment).
    pub fn log_newest_ms(&self, log: &LogId) -> Option<u64> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        let l = &g.logs[*g.ix.get(log)? as usize];
        let (first, newest) = l.batches.iter().next_back()?;
        if first + newest.count as u64 != l.high {
            return None;
        }
        g.streams.get(&log.stream)?.order.get(&newest.lsn).copied()
    }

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
        Watch {
            store: self,
            stream: stream.into(),
            notify,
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
    pub fn ids(&self, log: &LogId, from: u64, max: usize) -> Result<Vec<(u64, u32, u32)>, String> {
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
        inner.advance_contiguous(&self.watchers);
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

    /// The log's durable batch starting at `seq`; an index read error counts as absent.
    fn durable_at(&self, g: &Inner, log: &LogId, seq: u64) -> Option<Entry> {
        let (ix, _) = g.log(log)?;
        match g.find(&self.reader, ix, seq) {
            Ok(e) => e.filter(|e| e.durable()),
            Err(e) => {
                tracing::error!("reading the index of {log:?}: {e}");
                None
            }
        }
    }

    /// When the batch of the record at `lsn` was accepted (ms, `Meta::accept_ms`: carried with
    /// it to every node, an earlier change; a record of format 1, its stamp); None if that does not read.
    pub fn time_at(&self, lsn: Lsn) -> Option<u64> {
        self.reader.accept_ms(lsn).ok().flatten()
    }

    /// When this node took the batch `id` (`time_at`); None if it holds no record of it.
    pub fn time_of_batch(&self, id: &BatchId) -> Option<u64> {
        let lsn = self
            .durable_at(&self.inner.lock(), &id.log, id.first_seq)?
            .lsn;
        self.time_at(lsn)
    }

    /// Durable copy with this exact checksum present (or aged out by retention)?
    pub fn has(&self, id: &BatchId, crc: u32) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, false);
        g.went(&self.reader, &id.log, id.first_seq, id.first_seq + 1)
            || self
                .durable_at(&g, &id.log, id.first_seq)
                .is_some_and(|e| e.crc == crc)
    }

    /// The batch at `lsn`. None: the log has dropped it since its index was read (retention,
    /// a trim confirmed meanwhile), and a read passes over it; `Err`: its record does not read
    /// (a disk read error, damage), and a read stops at it (the CursorFeed model in crates/models/src/livefeed.rs,
    /// StopAtDamage): passing over it would hand a reader the log with a hole.
    fn read_batch(&self, lsn: Lsn) -> Result<Option<Batch>, String> {
        let damaged = |e: String| {
            let e = format!("reading lsn {lsn}: {e}");
            tracing::error!("{e}");
            e
        };
        // (none: gone since; a record that does not read, or no batch: damage)
        let r = self.reader.read(lsn).map_err(|e| damaged(e.to_string()))?;
        // (with when it was accepted, its record's: a batch sent on from here carries it)
        let batch = |r: icecore_storage::Record| {
            let mut b = Batch::parse(r.payload)?;
            b.accept_ms = Some(r.meta.accept_ms);
            Ok::<_, anyhow::Error>(b)
        };
        r.map(batch).transpose().map_err(|e| damaged(e.to_string()))
    }

    /// Raw batch bytes for `lsns`, in order, without server-side `Batch::parse` (every disk read
    /// is still validated by `icecore_storage`'s per-record CRC-32C). Same `Ok(None)` vs `Err`
    /// contract as `read_batch`.
    fn read_raw_many(&self, lsns: &[Lsn]) -> Vec<Result<Option<bytes::Bytes>, String>> {
        self.reader
            .read_payload_many(lsns)
            .into_iter()
            .zip(lsns.iter().copied())
            .map(|(r, lsn)| {
                r.map_err(|e| {
                    let msg = format!("reading lsn {lsn}: {e}");
                    tracing::error!("{msg}");
                    msg
                })
            })
            .collect()
    }

    pub fn get(&self, id: &BatchId) -> Option<Batch> {
        self.try_get(id).ok().flatten()
    }

    /// `get`, with a batch that does not read told apart from one that is not here.
    pub fn try_get(&self, id: &BatchId) -> Result<Option<Batch>, String> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, true);
        let Some(e) = self.durable_at(&g, &id.log, id.first_seq) else {
            return Ok(None);
        };
        drop(g);
        self.read_batch(e.lsn)
    }

    /// Raw batch bytes for `id` without `Batch::parse`, keeping `try_get`'s `Ok(None)` vs `Err`
    /// contract (per-record CRC-32C still validated by `icecore_storage`).
    pub fn try_get_raw(&self, id: &BatchId) -> Result<Option<bytes::Bytes>, String> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, true);
        let Some(e) = self.durable_at(&g, &id.log, id.first_seq) else {
            return Ok(None);
        };
        drop(g);
        self.read_raw_many(&[e.lsn]).pop().unwrap()
    }

    /// A stream's own floors (its retention's, the epoch it is deleted below, and the LSN it
    /// was given up below), in RAM or
    /// from its summary, remembered in `seen` for the call. A summary that does not read is an
    /// error (logged), not a stream without floors: it may be deleted.
    fn floor_of(
        &self,
        g: &Inner,
        stream: &str,
        seen: &mut HashMap<String, Floors>,
    ) -> crate::summary::Result<Floors> {
        if let Some(s) = g.streams.get(stream) {
            return Ok(s.floors());
        }
        if let Some(&f) = seen.get(stream) {
            return Ok(f);
        }
        let sum = self.db.stream(stream);
        let sum = sum.inspect_err(|e| tracing::error!("the floors of {stream:?}: {e}"))?;
        let f = sum.map_or(((0, 0, 0), 0, 0), |s| (s.floor, s.epoch_floor, s.since));
        seen.insert(stream.to_string(), f);
        Ok(f)
    }

    /// Durable batches at LSNs `from..`, optionally only one stream, up to about `max_bytes`.
    /// Returns the batches and the next LSN to ask for: up to a batch that does not read, and
    /// `Err` if that is the one at `from`.
    pub fn tail(
        &self,
        from: u64,
        stream: Option<&str>,
        max_bytes: usize,
    ) -> Result<(Vec<Batch>, u64), String> {
        let (wanted, mut next) = self.tail_picks(from, stream, max_bytes)?;
        let mut out = vec![];
        for (lsn, _, _, _) in wanted {
            match self.read_batch(lsn) {
                Ok(b) => out.extend(b),
                // up to it, and the next position at it (`read_batch`); none: the error
                Err(e) if lsn == from => return Err(e),
                Err(_) => {
                    next = lsn;
                    break;
                }
            }
        }
        Ok((out, next))
    }

    /// Like `tail`, returning `(LogId, first_seq, end_seq, raw_bytes)` without server-side
    /// `Batch::parse` (every disk read is still validated by `icecore_storage`'s per-record
    /// CRC-32C) and stopping at any batch that does not read (`TailWatch`, `StopAtDamage`).
    pub fn tail_raw(
        &self,
        from: u64,
        stream: Option<&str>,
        max_bytes: usize,
    ) -> Result<(Vec<RawTailItem>, u64), String> {
        let (wanted, mut next) = self.tail_picks(from, stream, max_bytes)?;
        let lsns: Vec<Lsn> = wanted.iter().map(|x| x.0).collect();
        let mut out = Vec::with_capacity(wanted.len());
        for ((lsn, log, first_seq, end_seq), res) in
            wanted.into_iter().zip(self.read_raw_many(&lsns))
        {
            match res {
                Ok(b) => out.extend(b.map(|b| (log, first_seq, end_seq, b))),
                Err(e) if lsn == from => return Err(e),
                Err(_) => {
                    next = lsn;
                    break;
                }
            }
        }
        Ok((out, next))
    }

    fn tail_picks(
        &self,
        from: u64,
        stream: Option<&str>,
        max_bytes: usize,
    ) -> Result<(Vec<TailPick>, u64), String> {
        let mut g = self.inner.lock();
        if let Some(s) = stream {
            self.wake(&mut g, s, true);
        }
        let mut size = 0usize;
        let mut wanted = vec![];
        let mut last_seen = None;
        // absorbed segments first (a subscriber far behind), from their LSN index: what the
        // store does not serve is passed over. A dormant stream's floor comes from its summary.
        let mut at = from.max(self.reader.first_lsn());
        let n = g.cold_end.saturating_sub(at).min(1024) as usize;
        // A feed of one stream reads the entries of its stream's own records there (each log's
        // run in the segment, by key: `seg_recs`), not every stream's: a feed woken by its
        // stream's next batch is behind every segment absorbed since, and read them all, an
        // index read a key, to find its own (50k streams with a subscriber each: 100 events/s).
        // Each is then checked as any is, below.
        let own = match stream.and_then(|s| g.streams.get(s)) {
            // (past its newest absorbed batch: none of them to read, whatever segments end
            // past it, `a_feed_past_its_stream_s_absorbed_batches_reads_no_run_of_them`)
            Some(st) if at < g.cold_end && st.cold_last < at => Some((vec![], true)),
            Some(st) if at < g.cold_end => {
                let mut lsns = vec![];
                for (&base, cs) in st.cold.iter() {
                    if cs.end > at && cs.batches > 0 && lsns.len() <= n {
                        let recs = g
                            .seg_recs(&self.reader, st, base)
                            .map_err(|e| e.to_string());
                        lsns.extend(recs?.into_iter().map(|x| x.lsn).filter(|&l| l >= at));
                    }
                }
                lsns.retain(|&l| l < g.cold_end);
                // all of them, or the first `n` (and the feed reads on from the next)
                let all = lsns.len() <= n;
                lsns.truncate(n);
                Some((lsns, all))
            }
            _ => None,
        };
        let read = match &own {
            Some((lsns, _)) => (lsns.iter())
                .map(|&lsn| self.reader.entries(lsn, 1))
                .collect::<icecore_storage::Result<Vec<_>>>()
                .map(|v| v.concat()),
            None => self.reader.entries(at, n),
        };
        let es = match read {
            Ok(es) => es,
            Err(e) => {
                let e = format!("reading the log's index at lsn {at}: {e}");
                tracing::error!("{e}");
                return Err(e);
            }
        };
        let all_own = own.is_some_and(|(_, all)| all);
        let listed = es.len();
        let mut floors = HashMap::new();
        let mut checked = 0;
        for e in es {
            if size >= max_bytes {
                break;
            }
            // a record of a stream the feed is for, that the node still holds
            let l = decode_log_key(&e.meta.key).ok().filter(|l| {
                stream.is_none_or(|s| l.stream == s) && e.lsn >= g.floor && !g.dead.contains(&e.lsn)
            });
            // then its stream's own floors: one whose summary does not read may be
            // deleted, or not, so the feed waits at its record (neither served nor skipped)
            let want = match l
                .as_ref()
                .map(|l| (self.floor_of(&g, &l.stream, &mut floors), l.epoch))
            {
                Some((Err(_), _)) => break,
                Some((Ok(floors), epoch)) => g.visible(e.lsn, &e.meta, epoch, floors),
                None => false,
            };
            at = e.lsn + 1;
            last_seen = Some(e.lsn);
            checked += 1;
            if want && let Some(log) = l {
                size += e.payload_len as usize;
                wanted.push((
                    e.lsn,
                    log,
                    e.meta.first_seq,
                    e.meta.first_seq + e.meta.count as u64,
                ));
            }
        }
        // (a feed of one stream that took all its own entries there passes over the others')
        if all_own && checked == listed && at < g.cold_end && size < max_bytes {
            at = g.cold_end;
            last_seen = Some(at - 1);
        }
        // then RAM's, once past them. A feed of one stream walks the stream's own batches
        // (`StreamLog::order`, which holds every one of them `order` does), not every stream's:
        // with a feed per stream that walk was each append times the number of streams, under
        // the store's lock. The LSNs between them are other streams': it passes over them all.
        let upto = if at >= g.cold_end { g.contiguous } else { at };
        let end = upto.max(at);
        match stream.map(|s| g.streams.get(s)) {
            Some(own) => {
                let mut all = true;
                for (&lsn, _) in own.into_iter().flat_map(|x| x.order.range(at..end)) {
                    if size >= max_bytes {
                        all = false;
                        break;
                    }
                    last_seen = Some(lsn);
                    if let Some(&(ix, len, first)) = g.order.get(&lsn)
                        && let l = &g.logs[ix as usize]
                        && let Some(e) = l.batches.get(&first)
                    {
                        size += len as usize;
                        wanted.push((lsn, l.id.clone(), first, first + e.count as u64));
                    }
                }
                if all && end > at {
                    last_seen = Some(end - 1);
                }
            }
            None => {
                for (&lsn, &(ix, len, first)) in g.order.range(at..end) {
                    if size >= max_bytes {
                        break;
                    }
                    last_seen = Some(lsn);
                    let l = &g.logs[ix as usize];
                    if let Some(e) = l.batches.get(&first) {
                        size += len as usize;
                        wanted.push((lsn, l.id.clone(), first, first + e.count as u64));
                    }
                }
            }
        }
        Ok((wanted, last_seen.map_or(from, |lsn| lsn + 1)))
    }

    /// Visits the stream's durable batches in LSN order from the LSN `start` picks (on the
    /// view; None: nothing to visit), until `f` returns false: those in absorbed segments on a
    /// view of them, their index reads without the store's lock, then the rest under it (up to
    /// `contiguous` for a reader that must never skip one). Skips absorbed segments with nothing
    /// logged at or after `min_time`, and on the view the logs not in `only` (None: all).
    fn visit_stream(
        &self,
        stream: &str,
        hot: impl Fn(&Log) -> Vec<(u64, Entry)>,
        start: impl FnOnce(&Inner) -> Res<Option<Lsn>>,
        (contiguous, min_time): (bool, u64),
        only: Option<&[LogId]>,
        mut f: impl FnMut(&Inner, Rec) -> bool,
    ) -> Res<()> {
        let r = &self.reader;
        let v = {
            let mut g = self.inner.lock();
            g.wake(&self.db, r, stream, true)?;
            g.view(stream, hot, only)
        };
        (self.viewed).fetch_add(v.logs.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let mut done = false;
        let read = start(&v).and_then(|from| {
            let Some(from) = from else {
                done = true;
                return Ok(from);
            };
            v.stream_from(r, stream, (from, v.cold_end), min_time, |x| {
                done = !f(&v, x);
                !done
            })?;
            Ok(Some(from))
        });
        self.unlocked_reads
            .fetch_add(v.reads.get(), std::sync::atomic::Ordering::Relaxed);
        let from = read?;
        let Some(from) = from.filter(|_| !done) else {
            return Ok(());
        };
        let mut g = self.inner.lock();
        // it may have left RAM since: back for the rest
        g.wake(&self.db, r, stream, true)?;
        let upto = if contiguous { g.contiguous } else { Lsn::MAX };
        g.stream_from(r, stream, (from.max(v.cold_end), upto), min_time, |x| {
            f(&g, x)
        })
    }

    /// The stream's durable batches the cursor has not covered, in this node's order, up to about
    /// `max_bytes`, and the cursor past them. A writer's batch waits until its predecessor is
    /// here or gone (per-writer order): a read passes over what the log forgot (`Log::gone`)
    /// and stops at what never came; nothing else is skipped (only LSNs below `contiguous` are
    /// read). A batch that does not read ends them, the cursor at it, and is `Err` if it is the
    /// first (`read_batch`).
    pub fn read_cursor(
        &self,
        stream: &str,
        cursor: &Cursor,
        max_bytes: usize,
    ) -> Result<(Vec<bytes::Bytes>, Cursor), String> {
        let (bytes, moved) = self.read_logs(stream, cursor, max_bytes, None, &|_| u64::MAX)?;
        let mut next = cursor.clone();
        next.extend(moved);
        Ok((bytes, next))
    }

    /// The logs of the stream a live feed at `cursor` may read anything of: those with news
    /// since it last asked (`Inner::stamp`), and those it was behind in then. It read every
    /// other to its end, which only news moves, so a read of these reads what a read of every
    /// log does (`model_news`), at the cost of what changed and not of every log the stream
    /// had (crates/models/src/livefeed.rs, CursorNews: Behind and MarkAtPick).
    pub fn news(&self, stream: &str, cursor: &Cursor, news: &mut News) -> Vec<LogId> {
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, true);
        let g = &mut *g;
        let mut ixs: BTreeSet<u32> = (news.behind.iter())
            .filter_map(|id| g.ix.get(id).copied())
            .collect();
        match g.streams.get_mut(stream) {
            // (a feed that asked before the stream came to RAM, the first to ask since among
            // them: every log, and its news is kept from now on)
            Some(s) if news.mark < s.woke => {
                s.fed = true;
                ixs = s.logs.clone();
            }
            Some(s) => {
                use std::ops::Bound::{Excluded, Unbounded};
                let since = s.news.range((Excluded(news.mark), Unbounded));
                ixs.extend(since.map(|(_, &ix)| ix));
                ixs.retain(|ix| s.logs.contains(ix));
            }
            None => ixs.clear(),
        }
        let g = &*g;
        // (one read to its end and past what it forgot, below which the object store is read
        // (`read_cursor_cold`): only `Inner::index` and `forget` move either, and stamp it)
        let behind = |l: &&Log| position(cursor, &l.id).unwrap_or(0) < l.high.max(l.trimmed);
        news.mark = g.stamp;
        news.behind = (ixs.into_iter().map(|ix| &g.logs[ix as usize]))
            .filter(behind)
            .map(|l| l.id.clone())
            .collect();
        news.behind.clone()
    }

    /// `read_cursor` of the logs `only` names (None: all the stream's; another's batch may be
    /// read too), and where it moved the cursor: each log it read and its place past it, in
    /// the order to apply them. Of each log, only the batches that end at or before `cap` of
    /// it: one past it waits as one not yet here does, and takes none of the read's room (an
    /// owned stream's owner logs, read as far as their owner said: `LocalNode::owner_end`).
    pub fn read_logs(
        &self,
        stream: &str,
        cursor: &Cursor,
        max_bytes: usize,
        only: Option<&[LogId]>,
        cap: &dyn Fn(&LogId) -> u64,
    ) -> Result<(Vec<bytes::Bytes>, Moved), String> {
        let (read, moved) = self.read_logs_at(stream, cursor, max_bytes, only, cap)?;
        Ok((read.into_iter().map(|(b, _)| b).collect(), moved))
    }

    /// `read_logs`, each batch with when this node logged it (ms, its record's stamp, read by
    /// the LSN the batch was read at; 0 if that does not read): a reader's dedup window goes by
    /// these.
    pub fn read_logs_timed(
        &self,
        stream: &str,
        cursor: &Cursor,
        max_bytes: usize,
        only: Option<&[LogId]>,
        cap: &dyn Fn(&LogId) -> u64,
    ) -> Result<(Vec<(bytes::Bytes, u64)>, Moved), String> {
        let (read, moved) = self.read_logs_at(stream, cursor, max_bytes, only, cap)?;
        let timed = read
            .into_iter()
            .map(|(b, lsn)| (b, self.time_at(lsn).unwrap_or(0)));
        Ok((timed.collect(), moved))
    }

    fn read_logs_at(
        &self,
        stream: &str,
        cursor: &Cursor,
        max_bytes: usize,
        only: Option<&[LogId]>,
        cap: &dyn Fn(&LogId) -> u64,
    ) -> Result<(Vec<(bytes::Bytes, Lsn)>, Moved), String> {
        let r = &self.reader;
        // the cursor's entries it moved (`next`: the cursor with them)
        let mut moved: HashMap<LogId, u64> = HashMap::new();
        let pos = |moved: &HashMap<LogId, u64>, id: &LogId| {
            (moved.get(id).copied())
                .or_else(|| position(cursor, id))
                .unwrap_or(0)
        };
        // (a cursor in a range the log forgot reads on past it, to what it holds or never had;
        // a folded epoch is read to its end: `position`)
        let from = |l: &Log| position(cursor, &l.id).unwrap_or(0);
        // each log's first RAM batch past its cursor (the one holding it, else the next): an
        // unread batch in RAM may precede the log's absorbed ones. And those in a range the
        // log forgot past it: a read passes over what went, and would take them for gone
        let hot = |l: &Log| {
            use std::ops::Bound::{Excluded, Unbounded};
            let c = from(l);
            let at = l.batches.range(..=c).next_back();
            (at.into_iter())
                .chain(l.batches.range((Excluded(c), Unbounded)).next())
                .map(|(&s, &e)| (s, e))
                .chain(l.held_in_gone(c))
                .collect()
        };
        // start at the earliest LSN of an unread batch of any of the stream's logs
        let start = |v: &Inner| {
            let mut start: Option<Lsn> = None;
            for ix in 0..v.logs.len() as u32 {
                let (mut lsn, at) = (None, from(&v.logs[ix as usize]));
                if at == FOLDED {
                    continue;
                }
                v.log_from(r, ix, (at, u64::MAX), |_, e| {
                    lsn = e.durable().then_some(e.lsn);
                    false
                })?;
                if let Some(l) = lsn {
                    start = Some(start.map_or(l, |s| s.min(l)));
                }
            }
            Ok(start)
        };
        let (mut size, mut out, mut blocked) = (0usize, vec![], BTreeSet::new());
        let mut walk = Ok(());
        let read = self.visit_stream(stream, hot, start, (true, 0), only, |g, x| {
            if size >= max_bytes {
                return false;
            }
            let l = &g.logs[x.ix as usize];
            let c = pos(&moved, &l.id);
            if blocked.contains(&l.id) || x.first + x.e.count as u64 <= c {
                return true;
            }
            let cap = cap(&l.id);
            if x.first + x.e.count as u64 > cap {
                blocked.insert(l.id.clone());
                return true;
            }
            // the batch is next if only what the log forgot lies between, and none it holds: a
            // range it dropped with a segment may hold batches of it in others (copies, late ones)
            let held_before = || g.overlap(r, x.ix, c, x.first).map_or(true, |o| o.is_some());
            if x.first > l.past_gone(c) || x.first > c && held_before() {
                // its next batches may be later in this node's order (copied forward): take
                // them by sequence now, as far as the log goes on without a gap (what it forgot
                // is none). That is all of it this read takes: what follows lies past a gap (or
                // the read is full).
                let mut at = c;
                let walked = g.log_from(r, x.ix, (c, u64::MAX), |s, e| {
                    let due = size < max_bytes
                        && (at..=l.past_gone(at)).contains(&s)
                        && s + e.count as u64 <= cap
                        && e.durable();
                    if due {
                        at = s + e.count as u64;
                        size += e.len as usize;
                        out.push((e.lsn, l.id.clone(), at));
                    }
                    due
                });
                walk = std::mem::replace(&mut walk, Ok(())).and(walked); // logged with the read's
                if at > c {
                    moved.insert(l.id.clone(), at);
                }
                blocked.insert(l.id.clone());
                return true;
            }
            moved.insert(l.id.clone(), x.first + x.e.count as u64);
            size += x.e.len as usize;
            out.push((x.lsn, l.id.clone(), x.first + x.e.count as u64));
            true
        });
        let read = read.and(walk);
        if let Err(e) = read {
            tracing::error!("reading the index of stream {stream}: {e}");
        }
        // each batch read, with its log's place past it; a batch that does not read ends them
        let lsns: Vec<Lsn> = out.iter().map(|x| x.0).collect();
        let mut bytes = vec![];
        let mut past = vec![];
        for ((lsn, id, end), res) in out.into_iter().zip(self.read_raw_many(&lsns)) {
            match res {
                Ok(b) => {
                    bytes.extend(b.map(|b| (b, lsn)));
                    past.push((id, end));
                }
                Err(e) if past.is_empty() => return Err(e),
                // the cursor past what was read, and at the batch that does not (a log's
                // batches are read in sequence: its last is its furthest)
                Err(_) => return Ok((bytes, past)),
            }
        }
        Ok((bytes, moved.into_iter().collect()))
    }

    /// A cursor at the first batch this node logged at or after `time_ms`; `u64::MAX`: the end.
    pub fn cursor_at(&self, stream: &str, time_ms: u64) -> Cursor {
        let mut c = Cursor::new();
        // each log's end as the scan starts: a log the scan finds nothing in starts there,
        // not at its end once the scan is over, which a batch made durable meanwhile (a
        // peer's copy) is below, neither found nor read
        let ends = std::cell::RefCell::new(HashMap::new());
        // the end (u64::MAX) is polled often: no batch is at or after it, so skip the scan
        if time_ms != u64::MAX {
            // per log the lowest sequence logged at or after it: the first found, unless a log
            // has batches later in this node's order than ones after them (copied forward)
            let (logs, mut ooo) = (std::cell::Cell::new(0), false);
            let start = |v: &Inner| {
                // (a log whose batches are all older has nothing to find: the scan does not
                // wait for it, which read the stream to its end for a log that stopped)
                logs.set(v.logs.values().filter(|l| l.newest >= time_ms).count());
                let end = |l: &Log| (l.id.clone(), l.high.max(l.trimmed));
                *ends.borrow_mut() = v.logs.values().map(end).collect();
                Ok(Some(0))
            };
            let read = self.visit_stream(
                stream,
                |_| vec![],
                start,
                (false, time_ms),
                None,
                |g, x| {
                    let l = &g.logs[x.ix as usize];
                    if x.time >= time_ms {
                        let at = c.entry(l.id.clone()).or_insert(x.first);
                        *at = (*at).min(x.first);
                        ooo |= l.ooo;
                    }
                    ooo || c.len() < logs.get()
                },
            );
            if let Err(e) = read {
                tracing::error!("reading the index of stream {stream}: {e}");
            }
        }
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, true);
        for &ix in g.streams.get(stream).into_iter().flat_map(|s| &s.logs) {
            let l = &g.logs[ix as usize];
            if !c.contains_key(&l.id) {
                // (a log that came after the scan started: all of it came after it, so from
                // its start; the end is the end)
                let end = match time_ms {
                    u64::MAX => l.high.max(l.trimmed),
                    _ => ends.borrow().get(&l.id).copied().unwrap_or(l.trimmed),
                };
                c.insert(l.id.clone(), end);
            }
        }
        for l in self.retired_logs(&g, Some(stream), &HashMap::new()) {
            c.entry(l.id).or_insert(l.high.max(l.trimmed));
        }
        c
    }

    /// What a reader's fold asks each node (the CursorBound model in crates/models/src/cursor.rs, Ask): per writer log of
    /// the stream here, where retention took it to and one past the highest sequence it holds
    /// or has reserved (Pending: a reserved batch may be acknowledged after the fold), and per
    /// writer the newest epoch
    /// below which it takes no batch (`Inner::newest`). Under the lock `reserve_fenced` takes.
    pub fn ends(&self, stream: &str) -> Res<Ends> {
        let mut g = self.inner.lock();
        g.wake(&self.db, &self.reader, stream, true)?;
        // (trimmed, end): a reader past either is past the end here (TrimDone: what retention
        // took is read by no one, and a fold names no log it took all of)
        let mut ends = BTreeMap::new();
        for &ix in g.streams.get(stream).into_iter().flat_map(|s| &s.logs) {
            let l = &g.logs[ix as usize];
            let reserved = l
                .batches
                .iter()
                .next_back()
                .map_or(0, |(s, e)| s + e.count as u64);
            let end = l.high.max(l.trimmed).max(reserved);
            ends.insert(l.id.clone(), (l.trimmed, end));
        }
        for l in self.retired_logs(&g, Some(stream), &HashMap::new()) {
            let end = l.high.max(l.trimmed);
            ends.entry(l.id).or_insert((end, end));
        }
        let writers: BTreeSet<String> = ends.keys().map(|l| l.writer.clone()).collect();
        let mut newest = BTreeMap::new();
        for w in writers {
            let n = g.newest(&self.db, stream, &w)?;
            newest.insert(w, n);
        }
        Ok((ends, newest))
    }

    /// Where a live feed starting now joins: the LSN its tail starts at and, per log of the
    /// stream, the sequence it is next due (the end of the log's contiguous run below that
    /// LSN). Read under one lock, so no batch falls between the two. A feed of every stream
    /// (`None`) reads every dormant stream's summary for it.
    pub fn live_start(&self, stream: Option<&str>) -> (Lsn, HashMap<LogId, u64>) {
        let mut g = self.inner.lock();
        if let Some(s) = stream {
            self.wake(&mut g, s, true);
        }
        let (dormant, since) = self.dormant_logs(&mut g, stream);
        let retired = self.retired_logs(&g, stream, &since);
        let pos = g.contiguous;
        // batches durable at or past `pos` (out of LSN order; all in RAM) cut a log's run
        let mut cut: HashMap<u32, u64> = HashMap::new();
        // (one below what went is held there, a late one: it cuts the run too; one at or past
        // the run's end cuts nothing, `min(end)` below)
        for (_, &(ix, _, first)) in g.order.range(pos..).filter(|x| !g.copied.contains(x.0)) {
            let c = cut.entry(ix).or_insert(first);
            *c = (*c).min(first);
        }
        let mut next: HashMap<LogId, u64> = g
            .logs
            .iter()
            .filter(|(_, l)| stream.is_none_or(|s| l.id.stream == s))
            .map(|(ix, l)| {
                let end = l.contiguous();
                (l.id.clone(), cut.get(ix).map_or(end, |&c| c.min(end)))
            })
            .collect();
        // a dormant log has no batch in RAM: its run ends at its contiguous end; so does a
        // retired one (a dormant stream's summary may still list it)
        for l in dormant {
            let end = l.contiguous();
            next.insert(l.id, end);
        }
        for l in retired {
            next.entry(l.id).or_insert(l.contig.max(l.trimmed));
        }
        (pos, next)
    }

    /// The logs of every dormant stream (from their summaries): `stream` None. A stream whose
    /// summary predates segments retention dropped since is woken instead (`reconcile`): its
    /// logs are then in RAM. Any other `stream`: nothing. With the `since` of each of them
    /// that has retired logs (`retired_logs`).
    fn dormant_logs(
        &self,
        g: &mut Inner,
        stream: Option<&str>,
    ) -> (Vec<Log>, HashMap<String, Lsn>) {
        let (mut out, mut stale, mut since) = (vec![], vec![], HashMap::new());
        // (one stream is woken, in RAM: no summary is read for it, and none of the others')
        if stream.is_some() {
            return (out, since);
        }
        let floor = g.floor;
        let read = self.db.each(|name, s| {
            if g.streams.contains_key(name) {
                return;
            }
            // (and one with a gap below a log's floor: a write in flight at its checkpoint may
            // have held it, failed or lost in a crash since, and the wake takes it: as a
            // stream in RAM answers, `below_held`)
            let gap = s.logs.iter().any(|l| l.contig < l.trimmed);
            match gap || s.cold.first().is_some_and(|c| c.0 < floor) {
                true => stale.push(name.to_string()),
                false => {
                    if s.retired {
                        since.insert(name.to_string(), s.since);
                    }
                    out.extend(s.logs.into_iter().map(|l| log_of(name, l)))
                }
            }
        });
        if let Err(e) = read {
            tracing::error!("{e}");
        }
        for name in stale {
            self.wake(g, &name, false);
        }
        (out, since)
    }

    /// The retired logs of `stream` (None: of every stream), from their records: those their
    /// stream still goes by (`Inner::restore`). A stream must be in RAM, or dormant with its
    /// `since` in `dormant` (`dormant_logs`). A log in RAM is not one; a dormant stream's
    /// summary may list one too, and its entry is the one to go by.
    /// Limitation: a scan of the stream's records (of all of them for None) a listing; a count
    /// per stream, or records only of logs that cannot be woken, if listings show in a profile.
    fn retired_logs(
        &self,
        g: &Inner,
        stream: Option<&str>,
        dormant: &HashMap<String, Lsn>,
    ) -> Vec<Log> {
        let since = |name: &str| match g.streams.get(name) {
            Some(s) => s.retired.then_some(s.since),
            None => dormant.get(name).copied(),
        };
        if stream.is_some_and(|s| since(s).is_none()) {
            return vec![];
        }
        match self.db.retired_from(&stream.map_or(vec![], retired_prefix)) {
            Ok(v) => (v.into_iter())
                .filter(|(name, _, at)| since(name) == Some(*at))
                .map(|(name, l, _)| log_of(&name, l))
                .filter(|l| !g.ix.contains_key(&l.id))
                .collect(),
            Err(e) => {
                tracing::error!("{e}");
                vec![]
            }
        }
    }

    /// The end of the log's durable batch starting at `seq`, if its LSN is below `pos` (a tail
    /// from `pos` does not return it).
    pub fn durable_below(&self, log: &LogId, seq: u64, pos: Lsn) -> Option<u64> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, true);
        let e = self.durable_at(&g, log, seq)?;
        (e.lsn < pos).then_some(seq + e.count as u64)
    }

    /// The LSN a subscription "from now" starts at.
    pub fn durable_len(&self) -> u64 {
        self.inner.lock().contiguous
    }

    pub fn totals(&self) -> (u64, u64, u64) {
        let g = self.inner.lock();
        (g.batches, g.events, g.bytes)
    }

    /// (Contiguous past what went, not past the floor: a sequence never held below it is
    /// missing, and repair brings it.)
    fn frontier_of(l: &Log) -> Frontier {
        let contiguous = l.contiguous();
        Frontier {
            log: l.id.clone(),
            contiguous,
            high: l.high.max(contiguous),
        }
    }

    /// The first sequence of the log that retention has not forgotten here, and the epoch
    /// its stream is deleted below: what the archive goes by (`Archive::pass`).
    pub fn begins(&self, log: &LogId) -> (u64, u64) {
        let mut g = self.inner.lock();
        self.wake(&mut g, &log.stream, false);
        let first = self.reader.first_lsn();
        let floor = g.log(log).map_or(0, |(_, l)| {
            let gone = l.cold.iter().take_while(|c| c.base < first);
            gone.fold(l.trimmed, |t, c| t.max(c.hi))
        });
        (floor, g.epoch_floor(&log.stream))
    }

    /// Whether retention has forgotten sequence `seq` of the log here.
    pub fn trimmed(&self, log: &LogId, seq: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        g.trimmed(&self.reader, log, seq)
    }

    /// A log's durable batches from sequence `from` (one that starts before it included), up to
    /// about `max_bytes` (repair).
    /// `Err`: the first of them does not read (`read_batch`); one after the first that does
    /// not ends them.
    pub fn log_batches(
        &self,
        log: &LogId,
        from: u64,
        max_bytes: usize,
    ) -> Result<Vec<bytes::Bytes>, String> {
        let got = self.log_batches_below(log, from, max_bytes, Lsn::MAX)?;
        Ok(got.into_iter().map(|b| b.0).collect())
    }

    /// `log_batches`, up to the first batch logged at or past LSN `below` (an archive pass's
    /// sync: under write caching what was written after it may not be fsynced yet), each with
    /// its LSN (`time_at` says when this node took it).
    pub fn log_batches_below(
        &self,
        log: &LogId,
        from: u64,
        max_bytes: usize,
        below: Lsn,
    ) -> Result<Vec<(bytes::Bytes, Lsn)>, String> {
        let lsns: Vec<Lsn> = {
            let mut g = self.inner.lock();
            // (a dormant stream's from its summary: a peer's repair fetches every log)
            let v = self.asleep(&g, log);
            if v.is_none() {
                self.wake_log(&mut g, log, false);
            }
            let g = v.as_ref().unwrap_or(&g);
            let Some((ix, _)) = g.log(log) else {
                return Ok(vec![]);
            };
            let mut size = 0usize;
            let mut out = vec![];
            let read = g.log_from(&self.reader, ix, (from, u64::MAX), |_, e| {
                if size >= max_bytes || e.durable() && e.lsn >= below {
                    return false;
                }
                if e.durable() {
                    size += e.len as usize;
                    out.push(e.lsn);
                }
                true
            });
            if let Err(e) = read {
                tracing::error!("reading the index of {log:?}: {e}");
            }
            out
        };
        // up to a batch that does not read: what follows it is not the log's next
        let mut out = vec![];
        for (res, &lsn) in self.read_raw_many(&lsns).into_iter().zip(&lsns) {
            match res {
                Ok(b) => out.extend(b.map(|b| (b, lsn))),
                Err(e) if out.is_empty() => return Err(e),
                Err(_) => break,
            }
        }
        Ok(out)
    }

    /// The frontiers of the stream's logs, or of every log (`None`: dormant streams' from their
    /// summaries, a read of every one of them).
    /// The logs in memory this node holds past a gap (one not contiguous to its highest batch):
    /// a cursor reads each only as far as its gap. A dormant log's gap is not looked at:
    /// nothing is appended to it, and the walk stays a pass over what is in memory.
    pub fn gapped(&self) -> Vec<LogId> {
        let g = self.inner.lock();
        (g.logs.values())
            .filter(|l| l.contiguous() < l.high)
            .map(|l| l.id.clone())
            .collect()
    }

    pub fn frontiers(&self, stream: Option<&str>) -> Vec<Frontier> {
        let mut g = self.inner.lock();
        if let Some(s) = stream {
            self.wake(&mut g, s, false);
        }
        let (dormant, since) = self.dormant_logs(&mut g, stream);
        // (one stream's logs by its own index, not every log's: the archive asks this once a
        // log, and a walk of every log under the lock made its pass quadratic in streams)
        let mut v: Vec<_> = match stream {
            Some(s) => (g.streams.get(s).into_iter())
                .flat_map(|st| st.logs.iter().filter_map(|ix| g.logs.get(ix)))
                .map(Self::frontier_of)
                .collect(),
            None => g.logs.values().map(Self::frontier_of).collect(),
        };
        v.extend(dormant.iter().map(Self::frontier_of));
        let listed: std::collections::HashSet<&LogId> = dormant.iter().map(|l| &l.id).collect();
        let retired = self.retired_logs(&g, stream, &since);
        let retired = retired.iter().filter(|l| !listed.contains(&l.id));
        v.extend(retired.map(Self::frontier_of));
        v.retain(|f| f.high > 0);
        v.sort_by(|a, b| a.log.cmp(&b.log));
        v
    }

    /// Repair's view of this node's log from LSN `from`: the next LSN to ask for, the end of what
    /// is durable here now, and the frontier of every log with a batch logged in between (at most
    /// `max` records of it, naming at most `max_logs` logs). A peer that follows it compares
    /// only those logs, not every one. A page's work is a frontier per log it names, so it is
    /// cut by logs: cut by records, 256-record pages named ~256 logs each at 1k streams where
    /// 16k-record pages named ~1k (11% of 1k streams' throughput).
    /// An index that does not read is an error: an empty page at `from` would have the peer
    /// ask again at once, for as long as it does not read.
    pub fn inventory(
        &self,
        from: Lsn,
        max: usize,
        max_logs: usize,
        skip: impl Fn(&LogId, u64) -> bool,
    ) -> Result<(Lsn, Lsn, Vec<Frontier>), String> {
        let end = self.durable_len();
        let from = from.max(self.reader.first_lsn());
        let stop = end.min(from.saturating_add(max as u64));
        let (mut next, mut logs) = (from.max(end.min(from)), BTreeSet::new());
        // read a chunk at a time: a page of many streams ends after a few of its records, and
        // one whose logs reach `max_logs` at a chunk's end reads no further for a log it holds
        'page: while next < stop && logs.len() < max_logs.max(1) {
            let n = (stop - next).min(max_logs.max(1) as u64) as usize;
            // (none, below where the log is durable: an index that does not read either)
            let es = match self.reader.entries(next, n) {
                Ok(es) if !es.is_empty() => es,
                r => {
                    let why = r.err().map_or("no entries".into(), |e| e.to_string());
                    let e = format!("reading the log's index at lsn {next}: {why}");
                    tracing::error!("{e}");
                    return Err(e);
                }
            };
            for e in &es {
                // (a log `skip` says the asker holds up to this record's end: judged by the
                // page's own records, before its frontier is looked up, RepairSkip's
                // `skip_by_page`; a later record of it that the asker lacks names it)
                let end = e.meta.first_seq + e.meta.count as u64;
                if let Ok((log, _)) = decode_record_key(&e.meta.key)
                    && !logs.contains(&log)
                    && !skip(&log, end)
                {
                    // (it ends before the record of a log one too many: at least one log a page)
                    if logs.len() >= max_logs.max(1) {
                        next = e.lsn;
                        break 'page;
                    }
                    logs.insert(log);
                }
                next = e.lsn + 1;
            }
        }
        let mut g = self.inner.lock();
        let mut out = vec![];
        for log in logs {
            // a dormant stream's from its summary (`asleep`): woken, every stream a peer's
            // full repair named was in RAM at once
            let f = match self.asleep(&g, &log) {
                Some(v) => v.log(&log).map(|(_, l)| Self::frontier_of(l)),
                None => {
                    self.wake_log(&mut g, &log, false);
                    g.log(&log).map(|(_, l)| Self::frontier_of(l))
                }
            };
            // (one of a stream given up holds nothing: as one never seen, as `frontiers` lists)
            out.extend(f.filter(|f| f.high > 0));
        }
        Ok((next, end, out))
    }

    /// The log's stream as waking it would put it in RAM (`wake_log`, `reconcile` included),
    /// in an `Inner` of its own as `view` copies one: what a peer's repair reads of a dormant
    /// stream (inventory, fetches), which then stays out of RAM. None: the stream is in
    /// RAM, or its summary does not read (the caller's wake logs it).
    fn asleep(&self, g: &Inner, log: &LogId) -> Option<Inner> {
        if g.streams.contains_key(&log.stream) {
            return None;
        }
        let mut v = Inner {
            cold_end: g.cold_end,
            dead: g.dead.clone(),
            floor: g.floor,
            ..Default::default()
        };
        v.wake_log(&self.db, &self.reader, log, false).ok()?;
        Some(v)
    }

    /// The log's frontier here (contiguous 0 for a log this node has never seen).
    pub fn frontier(&self, log: &LogId) -> Frontier {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        g.log(log).map_or(
            Frontier {
                log: log.clone(),
                contiguous: 0,
                high: 0,
            },
            |(_, l)| Self::frontier_of(l),
        )
    }

    /// Repair's position in a peer's log (kept with the checkpoint): its incarnation and the next
    /// LSN to ask for.
    pub fn peer(&self, id: u32) -> Option<(u64, Lsn)> {
        self.peers.lock().peers.get(&id).copied()
    }

    pub fn set_peer(&self, id: u32, incarnation: u64, next: Lsn) {
        self.peers.lock().peers.insert(id, (incarnation, next));
    }

    /// Repair follows every peer's log from its start again, those of no list the node goes
    /// by now too: a position is good only for the lists it was reached under.
    pub fn forget_peers(&self) {
        self.peers.lock().peers.clear();
    }

    /// Sets the fault the summaries' database injects (tests: `summary::Db`).
    pub fn set_failpoint(&self, at: Option<&'static str>) {
        self.db.set_failpoint(at);
    }

    /// A boot of this node, `incarnation`, whose log ended at `recovered` when it opened. Kept
    /// with the checkpoint, at most `BOOTS` of them.
    pub fn boot(&self, incarnation: u64, recovered: Lsn) {
        let mut g = self.peers.lock();
        g.boots.push((incarnation, recovered));
        let n = g.boots.len().saturating_sub(BOOTS);
        g.boots.drain(..n);
    }

    /// Where a peer that followed this node's log up to `from` in its boot `theirs` goes on from
    /// (`rejoin`).
    pub fn rejoin(&self, from: Lsn, theirs: u64) -> Lsn {
        rejoin(from, theirs, &self.peers.lock().boots)
    }

    /// Every durable batch of the stream, by LSN (a compacted stream's replay at start).
    pub fn lsns(&self, stream: &str) -> Vec<Lsn> {
        let mut lsns = vec![];
        let read = self.visit_stream(
            stream,
            |_| vec![],
            |_| Ok(Some(0)),
            (false, 0),
            None,
            |_, x| {
                lsns.push(x.lsn);
                true
            },
        );
        if let Err(e) = read {
            tracing::error!("reading the index of stream {stream}: {e}");
        }
        lsns
    }

    /// Takes a checkpoint under the lock: every changed stream's summary and the store's other
    /// state. It blocks for as long as that takes (tens of ms at 50k changed streams): an async
    /// caller runs it on a blocking thread (`LocalNode::checkpoint`). The records it covers must
    /// be on stable storage before `end_checkpoint` writes it (write caching: sync the log in
    /// between), or a power loss could leave summaries counting batches the log lost.
    pub fn begin_checkpoint(&self) -> Pending {
        let mut g = self.inner.lock();
        self.in_flight.fetch_add(1, Relaxed);
        let inner = &mut *g;
        let (mut streams, mut retired, mut out) = (vec![], vec![], vec![]);
        for (n, s) in inner.streams.iter_mut().filter(|(_, s)| s.dirty) {
            s.dirty = false;
            // its logs that hold nothing: each a record in the summary's transaction
            // (the Retire model in crates/models/src/store.rs, Collect and `Atomic`); the others its summary's. One
            // pass over them: at 50k changed streams each log visited is a cache miss
            let mut kept = Vec::with_capacity(s.logs.len());
            for &ix in &s.logs {
                let l = &inner.logs[ix as usize];
                let sum = log_sum(l);
                if !l.holds_nothing() {
                    kept.push(sum);
                    continue;
                }
                let v = crate::summary::encode_retired(&sum, s.since);
                retired.push((encode_log_key(&l.id), v));
                out.push((l.id.clone(), sum, s.since));
            }
            s.retired |= kept.len() < s.logs.len();
            // (encoded as taken: holding every stream's summary until the lock is let go held
            // them all at once, ~80 MiB more steady at 50k streams,
            // `a_checkpoint_holds_one_stream_s_summary_at_a_time`)
            streams.push((n.clone(), crate::summary::encode_stream(&summary(s, kept))));
        }
        // the LSNs of the batches in RAM, as runs
        let mut ram: Vec<(Lsn, Lsn)> = vec![];
        for &lsn in inner.order.keys() {
            match ram.last_mut() {
                Some(r) if r.1 == lsn => r.1 += 1,
                _ => ram.push((lsn, lsn + 1)),
            }
        }
        let peers = self.peers.lock();
        let cp = Checkpoint {
            cold_end: inner.cold_end,
            contiguous: inner.contiguous,
            ram,
            floor: inner.floor,
            totals: (inner.batches, inner.events, inner.bytes),
            segs: inner.segs.iter().map(|(&b, &(e, t))| (b, e, t)).collect(),
            // what was forgotten in RAM past `contiguous` is never served again either
            dead: inner.dead.union(&inner.superseded).copied().collect(),
            peers: peers.peers.iter().map(|(&p, &(i, n))| (p, i, n)).collect(),
            boots: peers.boots.clone(),
            doomed: inner.doomed.iter().map(|(&l, &t)| (l, t)).collect(),
            residue: inner.residue.unwrap_or(0),
        };
        drop((peers, g));
        let enc = encode_checkpoint(&cp);
        Pending {
            cp,
            streams,
            retired,
            out,
            enc,
        }
    }

    /// Runs `f` holding the store's lock (a test's stand-in for a long section under it).
    #[cfg(test)]
    pub(crate) fn locked<R>(&self, f: impl FnOnce() -> R) -> R {
        let _g = self.inner.lock();
        f()
    }

    /// Nothing to write: no stream changed and the checkpoint is the one on disk (the log need
    /// not sync for it either).
    pub fn unchanged(&self, p: &Pending) -> bool {
        p.streams.is_empty() && *self.writing.lock() == p.enc
    }

    /// Writes a checkpoint durably once the log `synced` what it covers. On a failure (of either)
    /// its streams count as changed again.
    pub fn end_checkpoint(&self, p: Pending, synced: anyhow::Result<()>) -> anyhow::Result<()> {
        let mut w = self.writing.lock();
        if p.streams.is_empty() && *w == p.enc {
            self.in_flight.fetch_sub(1, Relaxed);
            return Ok(());
        }
        // in key order: the B-tree's inserts then share their pages (sorted off the store's lock)
        let mut streams = p.streams;
        streams.sort_unstable();
        let r = synced.and_then(|()| {
            (self.db.commit(&p.cp, &streams, &p.retired)).map_err(anyhow::Error::msg)
        });
        // (under the lock: an eviction after this sees the streams changed again, or written)
        let mut g = self.inner.lock();
        self.in_flight.fetch_sub(1, Relaxed);
        if let Err(e) = r {
            for (n, _) in &streams {
                if let Some(s) = g.streams.get_mut(n) {
                    s.dirty = true;
                }
            }
            anyhow::bail!(e);
        }
        g.retire(&p.out);
        drop(g);
        *w = p.enc;
        self.count_known()
    }

    /// `begin_checkpoint` and `end_checkpoint` at once, for a log that syncs every write.
    pub fn checkpoint(&self) -> anyhow::Result<()> {
        self.end_checkpoint(self.begin_checkpoint(), Ok(()))
    }

    /// Puts streams out of RAM (see `Inner::evict`), at time `now_ms`. Returns how many.
    pub fn evict(&self, d: Dormancy, now_ms: u64) -> usize {
        self.evict_but(d, now_ms, None)
    }

    fn evict_but(&self, d: Dormancy, now_ms: u64, keep: Option<&str>) -> usize {
        let mut g = self.inner.lock();
        let gone = match self.in_flight.load(Relaxed) {
            0 => g.evict(d.idle_ms, d.budget, keep),
            _ => Evicted::default(), // a checkpoint in flight counts its streams as written already
        };
        g.now = now_ms;
        drop(g);
        gone.0.len()
    }

    /// Whether the streams in RAM cost more than `budget`: an eviction is due before the next
    /// pass.
    pub fn over(&self, budget: usize) -> bool {
        self.hot_bytes() > budget
    }

    /// What the streams in RAM cost, about (`cost`).
    pub fn hot_bytes(&self) -> usize {
        self.inner.lock().hot_bytes()
    }

    /// Between passes: if the streams in RAM cost more than `budget` (`over`), puts the least
    /// recently used ones that can leave out of RAM until they do not, whatever their idle
    /// time. After it they cost at most `budget`, or only streams that cannot leave are in RAM
    /// (a batch in RAM, a summary not written, a checkpoint in flight). Returns how many left.
    /// `keep`: a stream that stays, whatever it costs (the dedup rebuild's current one).
    pub fn relieve(&self, budget: usize, now_ms: u64, keep: Option<&str>) -> usize {
        if !self.over(budget) {
            return 0;
        }
        let idle_ms = u64::MAX; // by the budget alone
        self.evict_but(Dormancy { idle_ms, budget }, now_ms, keep)
    }

    /// What the index holds in RAM (`IndexStats`), counted now.
    /// Limitation: walks the logs and streams in RAM under the store's lock, at each scrape
    /// (O(logs in RAM); no summary is read). Counts kept where they change if a node holds
    /// writer logs by the million.
    pub fn index_stats(&self) -> IndexStats {
        let g = self.inner.lock();
        IndexStats {
            logs: g.logs.len() as u64,
            log_segments: g.logs.values().map(|l| l.cold.len() as u64).sum(),
            stream_segments: g.streams.values().map(|s| s.cold.len() as u64).sum(),
            batches: g.order.len() as u64,
            pending: g.pending.len() as u64,
            dead: (g.dead.len() + g.superseded.len() + g.copied.len()) as u64,
        }
    }

    pub fn hot_stats(&self) -> HotStats {
        let g = self.inner.lock();
        HotStats {
            hot: g.streams.len() as u64,
            dormant: self
                .known
                .load(Relaxed)
                .saturating_sub(g.streams.len() as u64),
            loads: g.loads,
            load_ns: g.load_ns,
            evictions: g.evictions,
        }
    }

    /// Event-time ordered read of locally durable events of one stream with
    /// `event_time_us >= from`. Ties break on (writer, epoch, seq), so every node with the same
    /// content returns the same order.
    ///
    /// At most `limit` events and about `READ_BYTES` of them (`First`): the first in that order.
    ///
    /// Limitation: scans the whole stream (and lists its batches' LSNs, 8 bytes each); an
    /// event-time index per sealed segment replaces this when streams outgrow a scan.
    pub fn read(
        &self,
        stream: &str,
        from: u64,
        limit: usize,
    ) -> Result<(Vec<Event>, Vec<Frontier>), String> {
        self.read_kept(stream, from, limit, &|_| true)
    }

    /// `read` of the events `keep` keeps: one it does not takes none of the `limit` (an owned
    /// stream's events readers do not read yet: `LocalNode::owner_end`).
    pub fn read_kept(
        &self,
        stream: &str,
        from: u64,
        limit: usize,
        keep: &dyn Fn(&Event) -> bool,
    ) -> Result<(Vec<Event>, Vec<Frontier>), String> {
        // what the read covers, taken before it: batches durable meanwhile may be read too, but
        // are never claimed without being read
        let mut cov: Vec<Frontier> = {
            let mut g = self.inner.lock();
            self.wake(&mut g, stream, true);
            let logs = g.streams.get(stream).into_iter().flat_map(|s| &s.logs);
            logs.map(|&ix| Self::frontier_of(&g.logs[ix as usize]))
                .collect()
        };
        cov.sort_by(|a, b| a.log.cmp(&b.log));
        let mut lsns = vec![];
        let read = self.visit_stream(
            stream,
            |_| vec![],
            |_| Ok(Some(0)),
            (false, 0),
            None,
            |_, x| {
                lsns.push(x.lsn);
                true
            },
        );
        // (an index or a batch that does not read fails the read: its coverage claims every
        // batch of the stream, so one left out would be taken for none there: an earlier change)
        read.map_err(|e| format!("reading the index of stream {stream}: {e}"))?;
        // a batch at a time: the read holds one batch and the events it keeps, not the stream
        let mut first = First::new(limit, READ_BYTES);
        for l in lsns {
            if let Some(b) = self.read_batch(l)? {
                let events = b.try_events().map_err(|e| format!("{:?}: {e:#}", b.id))?;
                for ev in (events.into_iter()).filter(|ev| ev.event_time_us >= from && keep(ev)) {
                    first.offer(ev);
                }
            }
        }
        let out = first.into_events();
        Ok((out, cov))
    }
}

#[cfg(test)]
mod model_log_index {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: a log is found by its id's hash first (`Inner::fast`), and hashes clash (in tests
        /// most do: `log_hash` keeps 2 bits). After any interns and removes, each id ever named
        /// is found where a map of ids says, and only then: a clash never gives another's log.
        #[test]
        fn a_log_is_found_by_its_id_whatever_hashes_clash(
            ops in proptest::collection::vec((0u8..12, any::<bool>()), 1..80),
        ) {
            let mut g = Inner::default();
            let mut want: BTreeMap<LogId, u32> = BTreeMap::new();
            let id = |n: u8| LogId { stream: format!("s{}", n % 3), writer: format!("w{}", n / 3), epoch: 1 };
            for (n, add) in ops {
                let l = id(n);
                if add {
                    let i = g.intern(&l);
                    prop_assert_eq!(*want.entry(l.clone()).or_insert(i), i, "interned again: the same");
                } else if let Some(i) = want.remove(&l) {
                    g.ix_remove(&l);
                    g.logs.remove(&i);
                    g.free.push(i);
                }
                for n in 0..12 {
                    prop_assert_eq!(g.ix_of(&id(n)), want.get(&id(n)).copied(), "{:?}", id(n));
                }
                prop_assert!(g.fast.len() <= g.ix.len());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{batch_crc, encode_log_key};
    use bytes::Bytes;
    use icecore_storage::record::Meta;

    struct T {
        _dir: tempfile::TempDir,
        log: icecore_storage::Log,
        s: Store,
    }

    thread_local! {
        /// Run a test with tiny segments, absorbing after each batch: most of its batches are
        /// then read from disk (the `cold` module reruns every test so).
        static COLD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        /// And put every stream that can leave RAM out of it after each batch and before each
        /// query (the `dormant` module reruns every test so): its state is then the summary.
        static DOZE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// Under `DOZE`: a checkpoint, then every stream with no batch in RAM leaves it.
    fn doze(s: &Store) {
        if DOZE.get() {
            s.checkpoint().unwrap();
            s.evict(
                Dormancy {
                    idle_ms: 0,
                    budget: 0,
                },
                now_ms(),
            );
        }
    }

    fn store() -> T {
        store_with(if COLD.get() { TINY } else { 1 << 20 })
    }

    impl T {
        fn durable(&mut self, b: &Batch) {
            self.durable_at(b, now_ms());
        }

        /// `b` logged with append time `time_ms`.
        fn durable_at(&mut self, b: &Batch, time_ms: u64) -> Lsn {
            let m = Meta {
                key: encode_log_key(&b.id.log),
                first_seq: b.id.first_seq,
                count: b.count,
                tag: batch_crc(&b.bytes),
                time_ms,
                accept_ms: time_ms,
            };
            let lsn = self.log.append(&[(m, &b.bytes[..])]).unwrap();
            self.s.mark_durable(b, lsn);
            if COLD.get() {
                self.s.absorb();
            }
            doze(&self.s);
            lsn
        }
    }

    fn b(writer: &str, epoch: u64, seq: u64, evs: &[(u64, &[u8])]) -> Batch {
        let log = LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch,
        };
        Batch::parse(Batch::encode(&log, seq, evs).unwrap()).unwrap()
    }

    #[test]
    fn a_batch_logged_at_its_streams_retention_floor_is_kept() {
        // Why: the floor is the oldest age the stream still serves (`kept`), so a batch that
        // becomes durable at it is not below it: another log's batch of the same sequence,
        // logged right after the forgotten one in the same millisecond. Forgotten, it would be
        // an acknowledged batch lost.
        let mut t = store();
        let (x, y) = (b("a", 1, 0, &[(1, b"x")]), b("b", 1, 0, &[(1, b"y")]));
        assert!(matches!(t.s.reserve(&x), Reserve::New));
        t.durable_at(&x, 5);
        assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 1);
        assert!(matches!(t.s.reserve(&y), Reserve::New));
        t.durable_at(&y, 5);
        assert!(t.s.get(&y.id).is_some());
    }

    /// Why (an earlier change's review): the archive's dedup window goes by when this node took each
    /// batch (its record's stamp), by LSN as an archive pass reads it and by identity as a
    /// takeover's rebuild does; a batch it holds no record of has none (and is held not).
    #[test]
    fn a_batch_s_time_is_when_its_record_was_logged() {
        let mut t = store();
        let x = b("a", 1, 0, &[(1, b"x")]);
        assert!(matches!(t.s.reserve(&x), Reserve::New));
        let lsn = t.durable_at(&x, 4_242);
        let read =
            t.s.log_batches_below(&x.id.log, 0, 1 << 20, Lsn::MAX)
                .unwrap();
        assert_eq!(read, [(x.bytes.clone(), lsn)]);
        assert_eq!(t.s.time_at(lsn), Some(4_242));
        assert_eq!(t.s.time_of_batch(&x.id), Some(4_242));
        let other = b("b", 1, 0, &[(1, b"y")]);
        assert_eq!(t.s.time_of_batch(&other.id), None);
    }

    mod model_times {
        use super::*;

        /// Why (an earlier change's review): a read's batches go with when this node logged each, the times
        /// a reader's dedup window goes by. A time looked up again after the read, by identity,
        /// found none for a stream out of RAM, and the reader's window would go by its own
        /// clock for those: each batch's time is its record's, by the LSN it was read at, of a
        /// stream out of RAM too. The batches are a plain read's.
        #[test]
        fn a_read_s_times_are_its_records_though_its_stream_left_ram() {
            let mut t = store_with(TINY);
            // (then more of another: every batch of `s` is in a sealed segment, and it may go)
            let writes = (0..40).flat_map(|seq| [("s", seq), ("p", seq)]);
            for (i, (s, seq)) in writes.chain((40..80).map(|seq| ("p", seq))).enumerate() {
                let x = on(s, "w", seq);
                t.s.reserve(&x);
                t.durable_at(&x, 1_000 + i as u64);
            }
            t.s.absorb();
            t.s.checkpoint().unwrap();
            let out = Dormancy {
                idle_ms: 0,
                budget: 0,
            };
            t.s.evict(out, 0);
            assert!(!t.s.in_ram("s"));
            let (read, _) =
                (t.s.read_logs_timed("s", &Cursor::new(), 1 << 20, None, &|_| u64::MAX)).unwrap();
            let want: Vec<u64> = (0..40).map(|seq| 1_000 + 2 * seq).collect();
            assert_eq!(read.iter().map(|x| x.1).collect::<Vec<_>>(), want);
            let (plain, _) =
                (t.s.read_logs("s", &Cursor::new(), 1 << 20, None, &|_| u64::MAX)).unwrap();
            assert_eq!(read.into_iter().map(|x| x.0).collect::<Vec<_>>(), plain);
        }
    }

    #[test]
    fn duplicate_and_conflict() {
        let mut t = store();
        let a = b("w", 1, 0, &[(1, b"a"), (2, b"b")]);
        assert!(matches!(t.s.reserve(&a), Reserve::New));
        t.durable(&a);
        match t.s.reserve(&a) {
            Reserve::Duplicate(rx) => assert_eq!(*rx.borrow(), State::Durable),
            _ => panic!("expected duplicate"),
        }
        // same identity, different payload
        assert!(matches!(
            t.s.reserve(&b("w", 1, 0, &[(1, b"a"), (2, b"X")])),
            Reserve::Conflict(_)
        ));
        // same identity, different timestamp only: still a conflict
        assert!(matches!(
            t.s.reserve(&b("w", 1, 0, &[(9, b"a"), (2, b"b")])),
            Reserve::Conflict(_)
        ));
        // partial overlap from either side
        assert!(matches!(
            t.s.reserve(&b("w", 1, 1, &[(1, b"b")])),
            Reserve::Conflict(_)
        ));
        let c = b("w", 1, 5, &[(1, b"c")]);
        assert!(matches!(t.s.reserve(&c), Reserve::New));
        assert!(matches!(
            t.s.reserve(&b("w", 1, 3, &[(1, b"x"), (1, b"y"), (1, b"z")])),
            Reserve::Conflict(_)
        ));
        // different epoch is a different sequence space
        assert!(matches!(
            t.s.reserve(&b("w", 2, 0, &[(1, b"zz")])),
            Reserve::New
        ));
    }

    #[test]
    fn a_duplicate_of_a_pending_batch_learns_how_it_ends() {
        // a retry arriving while the first copy is still being written waits for that write:
        // it must hear the outcome, durable or failed, not hang or assume
        let mut t = store();
        let a = b("w", 1, 0, &[(1, b"a")]);
        let c = b("w", 1, 1, &[(1, b"c")]);
        for x in [&a, &c] {
            assert!(matches!(t.s.reserve(x), Reserve::New));
        }
        let (Reserve::Duplicate(mut ra), Reserve::Duplicate(mut rc)) =
            (t.s.reserve(&a), t.s.reserve(&c))
        else {
            panic!("expected duplicates");
        };
        assert_eq!(*ra.borrow_and_update(), State::Pending);
        t.durable(&a);
        assert_eq!(*ra.borrow(), State::Durable);
        t.s.mark_failed(&c.id);
        assert_eq!(*rc.borrow_and_update(), State::Failed);
        assert!(
            matches!(t.s.reserve(&c), Reserve::New),
            "a failed write is retried"
        );
        t.s.mark_failed(&a.id);
        assert!(
            t.s.has(&a.id, batch_crc(&a.bytes)),
            "a durable batch never fails"
        );
    }

    #[test]
    fn frontier_gaps() {
        let mut t = store();
        for seq in [0u64, 1, 3, 4] {
            let x = b("w", 1, seq, &[(seq, b"x")]);
            assert!(matches!(t.s.reserve(&x), Reserve::New));
            t.durable(&x);
        }
        let f = &t.s.frontiers(None)[0];
        assert_eq!((f.contiguous, f.high), (2, 5));
        let gap = b("w", 1, 2, &[(2, b"x")]);
        assert!(matches!(t.s.reserve(&gap), Reserve::New));
        assert_eq!(
            t.s.frontiers(None)[0].contiguous,
            2,
            "pending batch must not advance frontier"
        );
        t.durable(&gap);
        assert_eq!(t.s.frontiers(None)[0].contiguous, 5);
    }

    #[test]
    fn read_orders_by_event_time_with_deterministic_ties() {
        let mut t = store();
        for x in [
            b("w2", 1, 0, &[(30, b"c"), (10, b"a")]),
            b("w1", 1, 0, &[(10, b"tie"), (20, b"b")]),
        ] {
            t.s.reserve(&x);
            t.durable(&x);
        }
        let pending = b("w3", 1, 0, &[(0, b"invisible")]);
        t.s.reserve(&pending);
        let (ev, cov) = t.s.read("s", 0, 100).unwrap();
        let got: Vec<_> = ev
            .iter()
            .map(|e| (e.event_time_us, e.writer.as_str()))
            .collect();
        assert_eq!(got, vec![(10, "w1"), (10, "w2"), (20, "w1"), (30, "w2")]);
        assert_eq!(cov.len(), 3);
        let (ev, _) = t.s.read("s", 15, 1).unwrap();
        assert_eq!(ev[0].payload, Bytes::from_static(b"b"));
    }

    #[test]
    fn failed_reservation_is_released() {
        let t = store();
        let a = b("w", 1, 0, &[(1, b"a")]);
        t.s.reserve(&a);
        t.s.mark_failed(&a.id);
        assert!(matches!(t.s.reserve(&a), Reserve::New));
    }

    #[test]
    fn trim_forgets_old_batches_but_keeps_frontiers_and_refuses_reingest() {
        let mut t = store();
        let xs: Vec<Batch> = (0..6).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        t.s.trim(3);
        assert_eq!(t.s.totals().0, 3);
        assert!(t.s.get(&xs[1].id).is_none());
        assert!(t.s.get(&xs[4].id).is_some());
        let f = &t.s.frontiers(None)[0];
        assert_eq!((f.contiguous, f.high), (6, 6));
        assert!(matches!(t.s.reserve(&xs[0]), Reserve::Expired));
        assert!(
            t.s.has(&xs[0].id, 0),
            "repair must not fetch expired batches back"
        );
        // repair is served from after the trimmed prefix
        let served = t.s.log_batches(&xs[0].id.log, 0, 1 << 20).unwrap();
        assert_eq!(Batch::parse(served[0].clone()).unwrap().id.first_seq, 3);
        // and a subscriber from the start gets the first kept batch, the one at the floor
        let (got, _) = t.s.tail(0, None, 1 << 20).unwrap();
        let seqs: Vec<u64> = got.iter().map(|b| b.id.first_seq).collect();
        assert_eq!(seqs, [3, 4, 5]);
    }

    #[test]
    fn a_writer_log_that_holds_nothing_leaves_ram_and_keeps_its_frontier() {
        // Why: a producer that restarts begins a new writer log on every stream it writes; one
        // whose batches retention took holds nothing but its frontier, and kept in RAM for good
        // a node grows by every producer start. Out of RAM, its frontier must still
        // refuse a late retry or a repair of what retention forgot, after a restart too, and a
        // writer that goes on goes on from it.
        let mut t = store();
        let xs: Vec<Batch> = (0..3).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        t.s.trim(3);
        let (f, live) = (t.s.frontiers(None), t.s.live_start(Some("s")).1);
        t.s.checkpoint().unwrap();
        assert_eq!(
            t.s.index_stats().logs,
            0,
            "a log that holds nothing stays in RAM"
        );
        assert_eq!(t.s.frontiers(None), f);
        assert_eq!(t.s.live_start(Some("s")).1, live);
        assert!(matches!(t.s.reserve(&xs[0]), Reserve::Expired));
        assert_eq!(t.s.frontier(&xs[0].id.log), f[0]);
        let s = reopen(&t);
        assert_eq!(s.index_stats().logs, 0);
        assert_eq!(s.frontiers(None), f);
        assert!(matches!(s.reserve(&xs[2]), Reserve::Expired));
        assert!(matches!(
            s.reserve(&b("w", 1, 3, &[(3, b"x")])),
            Reserve::New
        ));
    }

    #[test]
    fn a_log_that_took_a_batch_while_it_retired_stays_with_its_newer_floor() {
        // Why: a checkpoint collects a log that holds nothing and writes its record later;
        // meanwhile the log can take a batch that retention takes again, holding nothing once
        // more with a higher floor (the Retire model in crates/models/src/store.rs, `Unchanged`). Out of RAM, it would
        // come back from the older record, and take that batch again as new.
        let mut t = store();
        let xs: Vec<Batch> = (0..4).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
        for x in &xs[..3] {
            t.s.reserve(x);
            t.durable(x);
        }
        t.s.trim(t.s.durable_len());
        let p = t.s.begin_checkpoint();
        assert!(matches!(t.s.reserve(&xs[3]), Reserve::New));
        t.durable(&xs[3]);
        t.s.trim(t.s.durable_len());
        t.s.end_checkpoint(p, Ok(())).unwrap();
        assert_eq!(
            t.s.index_stats().logs,
            1,
            "it changed since it was collected"
        );
        assert!(matches!(t.s.reserve(&xs[3]), Reserve::Expired));
    }

    #[test]
    fn a_log_of_a_stream_given_up_while_it_retired_stays() {
        // Why: the stream given up between the collect and the write voids the record (it holds
        // the stream's `since` then); a log written back to the same frontier since, and taken
        // by retention again, is as it was collected but for that (`BySince`). Out of RAM, it
        // would come back from nothing, and take its batches again as new.
        let mut t = store();
        let xs: Vec<Batch> = (0..3).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        t.s.trim(t.s.durable_len());
        let p = t.s.begin_checkpoint();
        let held = t.s.held("s").unwrap();
        assert!(t.s.release("s", held));
        for x in &xs {
            assert!(matches!(t.s.reserve(x), Reserve::New), "taken again whole");
            t.durable(x);
        }
        t.s.trim(t.s.durable_len());
        t.s.end_checkpoint(p, Ok(())).unwrap();
        assert_eq!(t.s.index_stats().logs, 1, "its stream was given up since");
        assert!(matches!(t.s.reserve(&xs[0]), Reserve::Expired));
    }

    #[test]
    fn tail_never_skips_a_batch_marked_durable_out_of_lsn_order() {
        // LSNs come from the log in order, but tasks mark batches durable in any order
        let mut t = store();
        let xs: Vec<Batch> = (0..3).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
        let mut lsns = vec![];
        for x in &xs {
            t.s.reserve(x);
            let m = Meta {
                key: encode_log_key(&x.id.log),
                first_seq: x.id.first_seq,
                count: 1,
                tag: batch_crc(&x.bytes),
                time_ms: 0,
                accept_ms: 0,
            };
            lsns.push(t.log.append(&[(m, &x.bytes[..])]).unwrap());
        }
        t.s.mark_durable(&xs[0], lsns[0]);
        t.s.mark_durable(&xs[2], lsns[2]); // lsn 2 before lsn 1
        let (got, next) = t.s.tail(0, None, 1 << 20).unwrap();
        assert_eq!(
            got.len(),
            1,
            "only the contiguous prefix is visible to subscribers"
        );
        t.s.mark_durable(&xs[1], lsns[1]);
        let (got, next2) = t.s.tail(next, None, 1 << 20).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(next2, 3);
        assert_eq!(t.s.durable_len(), 3);
    }

    /// Why: a batch of a log's run durable at or past the feed's start LSN (its LSN durable
    /// before an earlier one) is the feed's to send from its tail: the log is joined at it,
    /// not at its run's end, or the feed never sends it (`Store::live_start`).
    #[test]
    fn a_live_feed_joins_a_log_at_its_batch_durable_past_the_start() {
        let mut t = store();
        let xs: Vec<Batch> = (0..3).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
        let mut lsns = vec![];
        for i in [0, 2, 1] {
            let x = &xs[i];
            t.s.reserve(x);
            let m = Meta {
                key: encode_log_key(&x.id.log),
                first_seq: x.id.first_seq,
                count: 1,
                tag: batch_crc(&x.bytes),
                time_ms: 0,
                accept_ms: 0,
            };
            lsns.push((i, t.log.append(&[(m, &x.bytes[..])]).unwrap()));
        }
        // seq 0 (lsn 0) and seq 1 (lsn 2) durable; seq 2 (lsn 1) not yet: the start is lsn 1,
        // the log's run is 0..2, and seq 1 is past the start
        t.s.mark_durable(&xs[0], lsns[0].1);
        t.s.mark_durable(&xs[1], lsns[2].1);
        let (pos, next) = t.s.live_start(Some("s"));
        assert_eq!(pos, 1);
        assert_eq!(next, HashMap::from([(xs[0].id.log.clone(), 1)]));
    }

    #[test]
    fn a_live_feed_joins_each_log_after_its_run_below_the_start() {
        // the feed's start LSN and each log's next sequence are one snapshot: the log's run
        // stops at its gap (seq 2), even though seq 3 is already durable below the start
        let mut t = store();
        let xs: Vec<Batch> = (0..4).map(|i| b("w", 1, i, &[(i, b"x")])).collect();
        let mut lsns = vec![];
        for i in [0, 1, 3, 2] {
            let x = &xs[i];
            t.s.reserve(x);
            let m = Meta {
                key: encode_log_key(&x.id.log),
                first_seq: x.id.first_seq,
                count: 1,
                tag: batch_crc(&x.bytes),
                time_ms: 0,
                accept_ms: 0,
            };
            lsns.push((i, t.log.append(&[(m, &x.bytes[..])]).unwrap()));
        }
        for &(i, lsn) in &lsns[..3] {
            t.s.mark_durable(&xs[i], lsn); // seq 2 (lsn 3) is not durable yet
        }
        let (pos, next) = t.s.live_start(Some("s"));
        assert_eq!(pos, 3);
        assert_eq!(next, HashMap::from([(xs[0].id.log.clone(), 2)]));
        assert!(t.s.live_start(Some("other")).1.is_empty());
        let log = &xs[0].id.log;
        assert_eq!(
            t.s.durable_below(log, 3, pos),
            Some(4),
            "above the gap, below the start"
        );
        assert_eq!(
            t.s.durable_below(log, 3, 2),
            None,
            "the tail from 2 returns it"
        );
        assert_eq!(t.s.durable_below(log, 2, pos), None, "not durable");
    }

    #[test]
    fn load_rebuilds_from_the_log() {
        let mut t = store();
        let xs: Vec<Batch> = (0..4)
            .map(|i| b(&format!("w{}", i % 2), 1, i / 2, &[(i, b"payload")]))
            .collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        let r = t.log.reader();
        let s2 = Store::load(r.clone()).unwrap();
        assert_eq!(s2.totals(), t.s.totals());
        assert_eq!(s2.frontiers(None), t.s.frontiers(None));
        assert_eq!(s2.get(&xs[3].id).unwrap().bytes, xs[3].bytes);
    }

    impl T {
        fn log_only(&mut self, x: &Batch, crc: u32) {
            let m = Meta {
                key: encode_log_key(&x.id.log),
                first_seq: x.id.first_seq,
                count: x.count,
                tag: crc,
                time_ms: 0,
                accept_ms: 0,
            };
            self.log.append(&[(m, &x.bytes[..])]).unwrap();
        }
        fn reload(&self) -> anyhow::Result<Store> {
            let r = self.log.reader();
            Store::load(r.clone())
        }
    }

    #[test]
    fn load_keeps_a_batch_logged_twice_once_and_refuses_conflicting_ones() {
        let mut t = store();
        let a = b("w", 1, 0, &[(1, b"a"), (2, b"bb")]);
        let crc = batch_crc(&a.bytes);
        t.log_only(&a, crc);
        t.log_only(&a, crc); // a repair raced a replicate
        let s = t.reload().unwrap();
        assert_eq!(s.totals(), (1, 2, a.bytes.len() as u64));
        assert!(
            matches!(s.reserve(&a), Reserve::Duplicate(_)),
            "retry after restart"
        );
        assert!(s.has(&a.id, crc));
        // same first_seq, other content
        let mut t = store();
        t.log_only(&a, crc);
        t.log_only(&a, crc ^ 1);
        assert!(t.reload().is_err());
        // a later first_seq inside the stored batch
        let mut t = store();
        t.log_only(&a, crc);
        t.log_only(&b("w", 1, 1, &[(1, b"x")]), 7);
        assert!(t.reload().is_err());
        // adjacent batches are fine
        let mut t = store();
        t.log_only(&a, crc);
        let c = b("w", 1, 2, &[(1, b"x")]);
        t.log_only(&c, batch_crc(&c.bytes));
        assert_eq!(t.reload().unwrap().totals().0, 2);
    }

    #[test]
    fn a_replacing_record_takes_a_conflicting_batchs_place_at_load() {
        // Why: a node that held bytes a majority does not logs the majority's batch with a
        // replacing key; a restart must keep the replacement, not refuse the log
        let replacing = |t: &mut T, x: &Batch| {
            let m = Meta {
                key: crate::proto::encode_replacing_key(&x.id.log),
                first_seq: x.id.first_seq,
                count: x.count,
                tag: x.ident,
                time_ms: 0,
                accept_ms: 0,
            };
            t.log.append(&[(m, &x.bytes[..])]).unwrap();
        };
        let y = b("w", 1, 0, &[(1, b"y"), (2, b"yy")]);
        let x = b("w", 1, 0, &[(1, b"x"), (2, b"xx")]);
        let mut t = store();
        t.log_only(&y, y.ident);
        replacing(&mut t, &x);
        let s = t.reload().unwrap();
        assert_eq!(s.get(&x.id).unwrap().bytes, x.bytes);
        assert_eq!(s.totals(), (1, 2, x.bytes.len() as u64));
        assert!(matches!(s.reserve(&x), Reserve::Duplicate(_)));
        // a replacement over another range is still a conflict
        let mut t = store();
        t.log_only(&y, y.ident);
        replacing(&mut t, &b("w", 1, 0, &[(1, b"x")]));
        assert!(t.reload().is_err());
        // one whose original retention already dropped is an ordinary batch
        let mut t = store();
        replacing(&mut t, &x);
        assert_eq!(t.reload().unwrap().totals().0, 1);
    }

    #[test]
    fn a_replacement_takes_the_batchs_place_and_the_feed_steps_over_it() {
        let mut t = store();
        // an earlier batch still on its way to disk holds the feed back
        let p = b("v", 1, 0, &[(1, b"p")]);
        assert!(matches!(t.s.reserve(&p), Reserve::New));
        let p_lsn = t.log.append(&[(Meta::default(), &p.bytes[..])]).unwrap();
        let y = b("w", 1, 0, &[(1, b"y")]);
        t.s.reserve(&y);
        t.durable(&y);
        assert_eq!(t.s.durable_len(), 0);
        let x = b("w", 1, 0, &[(1, b"x")]);
        assert!(t.s.replaceable(&x));
        assert!(!t.s.replaceable(&y), "the same bytes");
        assert!(
            !t.s.replaceable(&b("w", 1, 0, &[(1, b"x"), (2, b"z")])),
            "another range"
        );
        assert!(
            !t.s.replaceable(&b("v", 1, 0, &[(1, b"q")])),
            "still pending"
        );
        assert!(
            !t.s.replaceable(&b("u", 1, 0, &[(1, b"q")])),
            "nothing there"
        );
        let lsn = t.log.append(&[(Meta::default(), &x.bytes[..])]).unwrap();
        t.s.replace(&x, lsn);
        assert_eq!(t.s.get(&x.id).unwrap().bytes, x.bytes);
        assert_eq!(t.s.totals(), (1, 1, x.bytes.len() as u64));
        t.s.mark_durable(&p, p_lsn);
        assert_eq!(t.s.durable_len(), lsn + 1, "past the replaced batch's LSN");
        let budget = (p.bytes.len() + x.bytes.len()) as u64;
        assert_eq!(
            t.s.trim_stream("s", Some(budget), None, 0),
            0,
            "the stream counts the replacement's bytes, not the old batch's"
        );
        let (fed, _) = t.s.tail(0, None, 1 << 20).unwrap();
        let fed: Vec<_> = fed.iter().map(|b| b.bytes.clone()).collect();
        assert_eq!(fed, [p.bytes.clone(), x.bytes.clone()]);
    }

    #[test]
    fn a_replacement_of_an_absorbed_batch_hides_it_on_disk_too() {
        // Why: an absorbed batch is read from its segment's index file, where its record stays.
        // Its replacement must hide it from every read and keep the totals exact, also after a
        // restart and once the replacement is absorbed too
        let mut t = store_with(TINY);
        let xs: Vec<Batch> = (0..6).map(|i| b("w", 1, i, &[(1, b"y")])).collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        t.s.absorb();
        assert!(!t.s.inner.lock().order.contains_key(&0), "absorbed");
        let before = t.s.totals();
        let x = b("w", 1, 0, &[(1, b"x")]);
        assert!(t.s.replaceable(&x));
        let m = Meta {
            key: crate::proto::encode_replacing_key(&x.id.log),
            first_seq: 0,
            count: 1,
            tag: x.ident,
            time_ms: now_ms(),
            accept_ms: now_ms(),
        };
        let lsn = t.log.append(&[(m, &x.bytes[..])]).unwrap();
        // what the stream holds in its absorbed segments loses the batch replaced, the events
        // of its totals too
        let cold = |s: &Store| {
            let g = s.inner.lock();
            let cold = g.streams.get("s").unwrap().cold.values();
            cold.fold((0, 0), |a, c| (a.0 + c.batches, a.1 + c.events))
        };
        let (n, e) = cold(&t.s);
        t.s.replace(&x, lsn);
        assert_eq!(cold(&t.s), (n - 1, e - 1));
        let check = |s: &Store, when: &str| {
            assert_eq!(s.get(&x.id).unwrap().bytes, x.bytes, "{when}");
            assert_eq!(s.totals(), before, "{when}");
            assert_eq!(drain(s, "s", Cursor::new(), 1 << 20).0.len(), 6, "{when}");
            let (first, _) = s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap();
            assert_eq!(
                first,
                std::slice::from_ref(&x.bytes),
                "{when}: seq 0 first, its replacement"
            );
            let (fed, _) = s.tail(0, None, 1 << 20).unwrap();
            assert_eq!(fed.len(), 6, "{when}");
            assert!(fed.iter().all(|b| b.bytes != xs[0].bytes), "{when}");
            assert_eq!(s.read("s", 0, 100).unwrap().0.len(), 6, "{when}");
            assert!(matches!(s.reserve(&x), Reserve::Duplicate(_)), "{when}");
        };
        check(&t.s, "replaced");
        check(&t.reload().unwrap(), "after a restart");
        // the stream's bytes are exact: one byte under its total trims its oldest batch only
        let one = xs[1].bytes.len() as u64;
        assert_eq!(t.s.trim_stream("s", Some(before.2 - 1), None, 0), 1);
        assert_eq!(t.s.totals(), (5, 5, before.2 - one));
        for i in 6..12 {
            let z = b("w", 1, i, &[(1, b"z")]);
            t.s.reserve(&z);
            t.durable(&z);
        }
        t.s.absorb();
        assert_eq!(t.s.trim_stream("s", Some(t.s.totals().2), None, 0), 0);
        // (seq 1 forgotten: a cursor passes over it, and reads seq 0, held below it)
        assert_eq!(drain(&t.s, "s", Cursor::new(), 1 << 20).0.len(), 11);
        assert!(t.s.get(&x.id).is_some_and(|b| b.bytes == x.bytes));
        // dropping the replaced batch's segment subtracts its segment's exact totals
        let floor = t.log.retain(Some(1), None).unwrap();
        assert!(floor > 1, "the replaced batch's segment dropped");
        t.s.trim(floor);
        assert_eq!(t.s.totals(), t.reload().unwrap().totals());
    }

    #[test]
    fn a_streams_totals_per_segment_give_their_room_back_as_the_segments_go() {
        // Why: a stream keeps its totals per sealed segment in a sorted vector, which keeps
        // its room when retention drops them: a warm stream once in many segments held it
        // while in RAM, which the hot budget does not count (`cost`), as a log's ranges did
        // before `Log::uncold` gave theirs back.
        let mut t = store_with(TINY);
        for i in 0..40 {
            let x = b("w", 1, i, &[(i, &[7u8; 300][..])]);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        let room = |s: &Store| {
            let mut g = s.inner.lock();
            let st = g.streams.get_mut("s").unwrap();
            let v = std::mem::take(&mut st.cold).into_tuple_vec();
            let r = (v.len(), v.capacity());
            st.cold = litemap::LiteMap::from_sorted_store_unchecked(v);
            r
        };
        let (n, cap) = room(&t.s);
        assert!(n >= 16, "the stream is in many segments");
        // (one segment's going leaves the room be: no new room each segment, and again at the
        // next one the stream is absorbed into, under the store's lock)
        t.s.trim(t.s.reader.sealed()[0].1);
        assert_eq!(room(&t.s), (n - 1, cap), "one segment went");
        let floor = t.log.retain(Some(2 * TINY), None).unwrap();
        t.s.trim(floor);
        let (n, cap) = room(&t.s);
        assert!(
            cap <= 4 * n,
            "the totals of {n} segments hold room for {cap}"
        );
    }

    #[test]
    fn a_seek_finds_a_batch_logged_at_exactly_the_time_asked() {
        // Why: a seek skips an absorbed segment whose newest batch is older than the time asked;
        // a batch logged at exactly that time (its segment's newest) is where the cursor starts
        let mut t = store_with(TINY);
        let xs: Vec<Batch> = (0..8).map(|i| on("s", "w", i)).collect();
        for (i, x) in xs.iter().enumerate() {
            let m = Meta {
                key: encode_log_key(&x.id.log),
                first_seq: x.id.first_seq,
                count: 1,
                tag: batch_crc(&x.bytes),
                time_ms: 1000 * (i as u64 + 1),
                accept_ms: 1000 * (i as u64 + 1),
            };
            t.log.append(&[(m, &x.bytes[..])]).unwrap();
        }
        let s = t.reload().unwrap();
        assert!(s.inner.lock().order.len() < xs.len(), "mostly absorbed");
        for (i, x) in xs.iter().enumerate() {
            let c = s.cursor_at("s", 1000 * (i as u64 + 1));
            assert_eq!(c[&x.id.log], x.id.first_seq, "seek to batch {i}'s time");
        }
    }

    #[test]
    fn trim_keeps_totals_and_the_boundary_batch_exact() {
        let mut t = store();
        let xs: Vec<Batch> = (0..6).map(|i| b("w", 1, i, &[(i, b"xyz")])).collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        t.s.trim(3);
        let len = xs[0].bytes.len() as u64;
        assert_eq!(t.s.totals(), (3, 3, 3 * len));
        // the first kept batch is a duplicate, not expired, and needs its own checksum
        assert!(matches!(t.s.reserve(&xs[3]), Reserve::Duplicate(_)));
        assert!(t.s.has(&xs[3].id, batch_crc(&xs[3].bytes)));
        assert!(!t.s.has(&xs[3].id, 0));
    }

    #[test]
    fn has_needs_a_durable_copy_with_the_same_checksum() {
        let mut t = store();
        let a = b("w", 1, 0, &[(1, b"a")]);
        let crc = batch_crc(&a.bytes);
        t.s.reserve(&a);
        assert!(!t.s.has(&a.id, crc), "reserved is not durable");
        t.durable(&a);
        assert!(t.s.has(&a.id, crc));
        assert!(!t.s.has(&a.id, crc ^ 1));
        let other = b("v", 1, 0, &[(1, b"a")]);
        assert!(!t.s.has(&other.id, crc));
    }

    #[test]
    fn tail_stops_near_max_bytes_and_frontiers_filter_by_stream() {
        let mut t = store();
        let xs: Vec<Batch> = (0..10).map(|i| b("w", 1, i, &[(i, &[7; 100])])).collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        let one = xs[0].bytes.len();
        let (got, next) = t.s.tail(0, None, 3 * one).unwrap();
        assert_eq!((got.len(), next), (3, 3));
        assert_eq!(t.s.frontiers(Some("s")).len(), 1);
        assert!(t.s.frontiers(Some("other")).is_empty());
    }

    fn on(stream: &str, writer: &str, seq: u64) -> Batch {
        let log = LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch: 1,
        };
        Batch::parse(Batch::encode(&log, seq, &[(seq, &[9u8; 100][..])]).unwrap()).unwrap()
    }

    #[test]
    fn a_stream_trims_to_its_own_byte_budget_and_leaves_others_alone() {
        let mut t = store();
        let a: Vec<Batch> = (0..10).map(|i| on("a", "w", i)).collect();
        let b: Vec<Batch> = (0..10).map(|i| on("b", "w", i)).collect();
        for i in 0..10 {
            for x in [&a[i], &b[i]] {
                t.s.reserve(x);
                t.durable(x);
            }
        }
        let one = a[0].bytes.len() as u64;
        assert_eq!(t.s.trim_stream("a", Some(3 * one), None, 0), 7);
        assert!(t.s.get(&a[6].id).is_none() && t.s.get(&a[7].id).is_some());
        assert!(t.s.get(&b[0].id).is_some(), "stream b keeps everything");
        assert_eq!(t.s.totals().0, 13);
        assert_eq!(t.s.totals().2, 13 * one);
        assert!(
            matches!(t.s.reserve(&a[2]), Reserve::Expired),
            "a trimmed batch is not re-ingested"
        );
        assert!(
            matches!(t.s.reserve(&a[6]), Reserve::Expired),
            "the last trimmed one neither"
        );
        let f = t.s.frontiers(Some("a"));
        assert_eq!((f[0].contiguous, f[0].high), (10, 10));
        // already within budget: nothing more goes
        assert_eq!(t.s.trim_stream("a", Some(3 * one), None, 0), 0);
    }

    #[test]
    fn a_stream_trims_batches_older_than_its_age_limit() {
        let mut t = store();
        let a: Vec<Batch> = (0..4).map(|i| on("a", "w", i)).collect();
        for x in &a {
            t.s.reserve(x);
            t.durable(x);
        }
        let now = now_ms();
        assert_eq!(
            t.s.trim_stream("a", None, Some(60_000), now),
            0,
            "all are seconds old"
        );
        assert_eq!(t.s.trim_stream("a", None, Some(60_000), now + 61_000), 4);
        assert_eq!(t.s.totals().0, 0);
    }

    #[test]
    fn an_empty_sealed_segment_hides_none_of_the_batches_after_it() {
        // Why: a restart with a larger `segment_size` finds the old, smaller, empty active file.
        // Rolled for a group it cannot hold (it grows now, `Log::grow_empty`), it was a sealed
        // segment with no record that starts where the next one does. The store reads an
        // absorbed segment by its base; read there, the empty one lost a writer's every batch
        // of the next, though all of it was on disk.
        let dir = tempfile::tempdir().unwrap();
        let open = |size| {
            let mut c = icecore_storage::Config::new(dir.path());
            (c.segment_size, c.spares) = (size, 0);
            icecore_storage::Log::open(c).unwrap()
        };
        drop(open(TINY));
        let log = open(1 << 20);
        let s = Store::load(log.reader()).unwrap();
        let mut t = T {
            _dir: tempfile::tempdir().unwrap(),
            log,
            s,
        };
        let big = |w: &str, seq| {
            let log = LogId {
                stream: "s".into(),
                writer: w.into(),
                epoch: 1,
            };
            Batch::parse(Batch::encode(&log, seq, &[(seq, &[7u8; 1000][..])]).unwrap()).unwrap()
        };
        let now = now_ms();
        let w0: Vec<Batch> = (0..40).map(|i| big("w0", i)).collect();
        for x in &w0 {
            t.s.reserve(x);
            t.durable_at(x, now);
        }
        let w1 = big("w1", 0);
        t.s.reserve(&w1);
        t.durable_at(&w1, now);
        t.log.seal_active().unwrap();
        t.log.wait_index().unwrap();
        t.s.absorb();
        assert_eq!(t.s.trim_stream("s", None, Some(60_000), now + 1_000), 0);
        assert!(t.s.get(&w0[0].id).is_some(), "writer w0 keeps its batches");
        assert_eq!(
            t.s.log_batches(&w0[0].id.log, 0, usize::MAX).unwrap().len(),
            40
        );
    }

    pub(super) fn drain(
        s: &Store,
        stream: &str,
        mut c: Cursor,
        max: usize,
    ) -> (Vec<BatchId>, Cursor) {
        let mut got = vec![];
        loop {
            let (bs, next) = s.read_cursor(stream, &c, max).unwrap();
            if bs.is_empty() {
                return (got, c);
            }
            got.extend(bs.into_iter().map(|b| Batch::parse(b).unwrap().id));
            c = next;
        }
    }

    #[test]
    fn a_cursor_reads_every_batch_once_in_writer_order_in_small_steps() {
        let mut t = store();
        for i in 0..6 {
            for w in ["w1", "w2"] {
                let x = on("s", w, i);
                t.s.reserve(&x);
                t.durable(&x);
            }
        }
        let one = on("s", "w1", 0).bytes.len();
        let (got, c) = drain(&t.s, "s", Cursor::new(), 3 * one);
        assert_eq!(got.len(), 12);
        for w in ["w1", "w2"] {
            let seqs: Vec<u64> = got
                .iter()
                .filter(|id| id.log.writer == w)
                .map(|id| id.first_seq)
                .collect();
            assert_eq!(seqs, (0..6).collect::<Vec<_>>(), "{w}");
        }
        assert_eq!(c.values().copied().collect::<Vec<_>>(), [6, 6]);
        assert!(
            t.s.read_cursor("s", &c, 1 << 20).unwrap().0.is_empty(),
            "nothing more"
        );
    }

    #[test]
    fn a_cursor_from_one_node_resumes_exactly_on_another() {
        // two nodes hold the same batches in different LSN orders
        let (mut a, mut b) = (store(), store());
        let xs: Vec<Batch> = (0..8)
            .flat_map(|i| [on("s", "w1", i), on("s", "w2", i)])
            .collect();
        for x in &xs {
            a.s.reserve(x);
            a.durable(x);
        }
        for x in xs
            .iter()
            .rev()
            .filter(|x| x.id.log.writer == "w2")
            .chain(xs.iter().filter(|x| x.id.log.writer == "w1"))
        {
            b.s.reserve(x);
            b.durable(x);
        }
        let one = xs[0].bytes.len();
        let (first, c) = a.s.read_cursor("s", &Cursor::new(), 5 * one).unwrap();
        let (rest, _) = drain(&b.s, "s", c, 3 * one);
        let mut all: Vec<BatchId> = first
            .into_iter()
            .map(|b| Batch::parse(b).unwrap().id)
            .chain(rest)
            .collect();
        assert_eq!(all.len(), 16, "nothing lost or repeated");
        all.sort();
        all.dedup();
        assert_eq!(all.len(), 16);
    }

    #[test]
    fn a_writers_batch_waits_until_its_predecessor_is_here() {
        let mut t = store();
        let xs: Vec<Batch> = (0..3).map(|i| on("s", "w", i)).collect();
        for x in [&xs[0], &xs[2]] {
            t.s.reserve(x);
            t.durable(x);
        }
        let (got, c) = drain(&t.s, "s", Cursor::new(), 1 << 20);
        assert_eq!(
            got.iter().map(|i| i.first_seq).collect::<Vec<_>>(),
            [0],
            "seq 2 waits for 1"
        );
        t.s.reserve(&xs[1]);
        t.durable(&xs[1]);
        let (got, _) = drain(&t.s, "s", c, 1 << 20);
        assert_eq!(got.iter().map(|i| i.first_seq).collect::<Vec<_>>(), [1, 2]);
    }

    #[test]
    fn the_end_is_past_the_last_durable_batch_of_every_log_not_a_reserved_one() {
        // Why: the end is polled often (an archiver asks for it every 200 ms per caught-up stream), so
        // it is read from each log's last batches instead of the whole stream; it must still be
        // past every durable batch, gaps included, and never past one only reserved.
        let mut t = store();
        let xs: Vec<_> = (0..4).map(|i| on("s", "w", i)).collect();
        for i in [0, 1, 3] {
            t.s.reserve(&xs[i]);
            t.durable(&xs[i]);
        }
        t.s.reserve(&xs[2]); // a gap: reserved, not durable
        let y = on("s", "v", 0);
        t.s.reserve(&y); // a log with nothing durable yet
        let reserved_last = on("s", "w", 4);
        t.s.reserve(&reserved_last);
        let end = t.s.cursor_at("s", u64::MAX);
        let w = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: xs[0].id.log.epoch,
        };
        assert_eq!(
            end.get(&w),
            Some(&4),
            "past seq 3, not past the reserved 4: {end:?}"
        );
        assert_eq!(end.len(), 2, "{end:?}");
        assert!(
            end.values().any(|&v| v == 0),
            "the log with nothing durable starts at 0"
        );
    }

    #[test]
    fn a_cursor_can_start_at_the_end_or_at_a_time() {
        let mut t = store();
        for i in 0..3 {
            let x = on("s", "w", i);
            t.s.reserve(&x);
            t.durable(&x);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        let since = now_ms();
        for i in 3..5 {
            let x = on("s", "w", i);
            t.s.reserve(&x);
            t.durable(&x);
        }
        let at = t.s.cursor_at("s", since);
        assert_eq!(
            drain(&t.s, "s", at, 1 << 20)
                .0
                .iter()
                .map(|i| i.first_seq)
                .collect::<Vec<_>>(),
            [3, 4]
        );
        let end = t.s.cursor_at("s", u64::MAX);
        assert!(drain(&t.s, "s", end.clone(), 1 << 20).0.is_empty());
        let x = on("s", "w", 5);
        t.s.reserve(&x);
        t.durable(&x);
        assert_eq!(
            drain(&t.s, "s", end, 1 << 20).0.len(),
            1,
            "the end cursor sees what comes next"
        );
    }

    /// A start at a time against batches made durable while it is worked out, at every
    /// interleaving a busy pair of threads reaches.
    mod props_start {
        use super::*;

        /// Why: a reader that starts at a time must read every batch logged at or after it, and a
        /// batch can become durable while the start is worked out (a copy arriving from a peer).
        /// The start scanned the stream for the time and then took the end of each log it found
        /// nothing in, as it was by then: a batch made durable in between was neither found nor
        /// before that end, and the reader skipped it for good (CI: a new group started at a time
        /// polled nothing, `crates/client/tests/sdk.rs`).
        #[test]
        fn a_batch_made_durable_while_a_start_at_a_time_is_found_is_read() {
            for round in 0..300 {
                let mut t = store();
                let (old, new) = (on("s", "w", 0), on("s", "w", 1));
                t.s.reserve(&old);
                t.durable_at(&old, 1);
                t.s.reserve(&new);
                let since = 1000;
                let T { log, s, .. } = &mut t;
                let ats = std::thread::scope(|scope| {
                    scope.spawn(|| {
                        let m = Meta {
                            key: encode_log_key(&new.id.log),
                            first_seq: 1,
                            count: new.count,
                            tag: batch_crc(&new.bytes),
                            time_ms: since,
                            accept_ms: since,
                        };
                        let lsn = log.append(&[(m, &new.bytes[..])]).unwrap();
                        s.mark_durable(&new, lsn);
                    });
                    // (starts asked while the copy lands)
                    (0..50).map(|_| s.cursor_at("s", since)).collect::<Vec<_>>()
                });
                for at in ats {
                    let read: Vec<u64> = drain(s, "s", at.clone(), 1 << 20)
                        .0
                        .iter()
                        .map(|i| i.first_seq)
                        .collect();
                    assert_eq!(read, [1], "round {round}: from {at:?}");
                }
            }
        }
    }

    mod props_seek {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(64))]
            /// Why: a seek by time (`?from_time=`, an SDK's `Start::Time`) costs the node what it
            /// reads. A log that stopped before the time asked has nothing to find, and once the
            /// scan waited for it, one seek read the stream to its end. Per log, the cursor is the
            /// first batch logged at or after the time (else the log's end), as a scan of
            /// everything says, on the store as written and as a restart finds it (each log's
            /// newest time rebuilt from its summary); and as written, no segment past the last
            /// log's first such batch is read.
            #[test]
            fn a_seek_finds_what_a_full_scan_does_and_reads_no_segment_past_it(
                appends in prop::collection::vec((0usize..3, 0u64..3), 1..48),
                stop in prop::collection::vec(0usize..48, 3),
            ) {
                let mut t = store_with(TINY);
                // the reference: per writer, (sequence, append time, LSN) of each batch
                let mut held: Vec<Vec<(u64, u64, Lsn)>> = vec![vec![]; 3];
                let mut time = 1;
                for (i, &(w, dt)) in appends.iter().enumerate() {
                    time += dt;
                    // (a writer stops for good after its append `stop[w]`)
                    if i > stop[w] && !held[w].is_empty() {
                        continue;
                    }
                    let x = on("s", ["a", "b", "c"][w], held[w].len() as u64);
                    t.s.reserve(&x);
                    let lsn = t.durable_at(&x, time);
                    held[w].push((x.id.first_seq, time, lsn));
                }
                t.s.absorb();
                let id = |w: usize| LogId { stream: "s".into(), writer: ["a", "b", "c"][w].into(), epoch: 1 };
                let reads = |s: &Store| s.inner.lock().reads.get() + s.unlocked_reads.load(std::sync::atomic::Ordering::Relaxed);
                // (a restart reads each log's newest time from its segments in its summary,
                // `summary::rebuilt_newest`)
                let reopened = reopen(&t);
                for (i, s) in [&t.s, &reopened].into_iter().enumerate() {
                    for at in 0..=time + 1 {
                        let firsts: Vec<(usize, u64, Lsn)> = (0..3)
                            .filter_map(|w| Some((w, held[w].iter().find(|b| b.1 >= at)?)))
                            .map(|(w, b)| (w, b.0, b.2))
                            .collect();
                        let mut want: Cursor = (0..3)
                            .filter(|&w| !held[w].is_empty())
                            .map(|w| (id(w), held[w].len() as u64))
                            .collect();
                        want.extend(firsts.iter().map(|&(w, seq, _)| (id(w), seq)));
                        // what the scan must read: each segment up to the last first batch with a
                        // batch at or after the time, once per log in it
                        let last = firsts.iter().map(|f| f.2).max();
                        let need: u64 = (t.log.reader().sealed().iter())
                            .filter(|&&(base, _)| last.is_some_and(|l| base <= l))
                            .map(|&(base, end)| {
                                let ins = |w: &usize| held[*w].iter().filter(|b| (base..end).contains(&b.2));
                                if (0..3).flat_map(|w| ins(&w)).any(|b| b.1 >= at) {
                                    (0..3).filter(|w| ins(w).next().is_some()).count() as u64
                                } else {
                                    0
                                }
                            })
                            .sum();
                        let r0 = reads(s);
                        let got = s.cursor_at("s", at);
                        let read = reads(s) - r0;
                        prop_assert_eq!(&got, &want, "at {}", at);
                        // (after a restart a log is bounded by its segments: one that stopped in
                        // a segment shared with a later batch is read on for)
                        prop_assert!(i == 1 || read <= need, "at {}: {} segment reads, {} needed", at, read, need);
                    }
                }
            }
        }
    }

    mod props_gone {
        use super::*;

        proptest::proptest! {
            /// Why: an owner tells a node behind where retention left the log at its source
            /// (F1-2, `Control::Own`'s `gone`; model `skip_trimmed`): each range below it the
            /// node lacks is gone here, so the log is contiguous to the first number at or past
            /// it the node does not hold, every batch the node held is still there, and a
            /// deleted log is left as it is.
            #[test]
            fn what_a_node_lacks_below_gone_goes_and_what_it_holds_stays(
                held in proptest::collection::btree_set(0u64..12, 0..10),
                gone in 0u64..14,
                deleted in proptest::bool::weighted(0.2),
            ) {
                let mut t = store();
                for &q in &held {
                    let b = on("s", "w", q);
                    t.s.reserve(&b);
                    t.durable(&b);
                }
                let log = on("s", "w", 0).id.log;
                if deleted {
                    t.s.set_floor("s", 2);
                }
                let before = t.s.frontier(&log).contiguous;
                t.s.gone_below(&log, gone);
                let want = match deleted {
                    true => before,
                    false => (gone..).find(|q| !held.contains(q)).unwrap().max(before),
                };
                proptest::prop_assert_eq!(t.s.frontier(&log).contiguous, want);
                if !deleted {
                    for &q in &held {
                        let ids = t.s.ids(&log, q, 1).unwrap();
                        proptest::prop_assert_eq!(ids.first().map(|x| x.0), Some(q), "{} kept", q);
                    }
                }
            }
        }
    }

    #[test]
    fn a_logs_batches_from_a_sequence_serve_repair_and_frontiers_track_gaps() {
        let mut t = store();
        let xs: Vec<Batch> = (0..6).map(|i| on("s", "w", i)).collect();
        for x in xs.iter().filter(|x| x.id.first_seq != 2) {
            t.s.reserve(x);
            t.durable(x);
        }
        let f = &t.s.frontiers(None)[0];
        assert_eq!((f.contiguous, f.high), (2, 6), "a gap at 2");
        let got: Vec<u64> =
            t.s.log_batches(&xs[0].id.log, 1, 1 << 20)
                .unwrap()
                .into_iter()
                .map(|b| Batch::parse(b).unwrap().id.first_seq)
                .collect();
        assert_eq!(got, [1, 3, 4, 5]);
        let one = xs[0].bytes.len();
        assert_eq!(
            t.s.log_batches(&xs[0].id.log, 3, one).unwrap().len(),
            1,
            "bounded by max_bytes"
        );
        t.s.reserve(&xs[2]);
        t.durable(&xs[2]);
        let f = &t.s.frontiers(None)[0];
        assert_eq!((f.contiguous, f.high), (6, 6), "the gap filled");
        t.s.trim_stream("s", Some(0), None, 0);
        let f = &t.s.frontiers(None)[0];
        assert_eq!(
            (f.contiguous, f.high),
            (6, 6),
            "trimmed sequences count as present"
        );
    }

    #[test]
    fn a_cursor_read_stops_at_about_max_bytes() {
        // a subscriber's response is bounded: a long backlog comes in steps, not one frame
        let mut t = store();
        for i in 0..6 {
            let x = on("s", "w", i);
            t.s.reserve(&x);
            t.durable(&x);
        }
        let one = on("s", "w", 0).bytes.len();
        let (bs, c) = t.s.read_cursor("s", &Cursor::new(), 3 * one).unwrap();
        assert_eq!(bs.len(), 3);
        assert_eq!(c.values().copied().collect::<Vec<_>>(), [3]);
    }

    #[test]
    fn a_cursor_inside_a_batch_still_gets_that_batch() {
        // nothing after the cursor is skipped, even where it falls inside a batch
        let mut t = store();
        let xs = [
            b("w", 1, 0, &[(1, b"a"), (2, b"b"), (3, b"c")]),
            b("w", 1, 3, &[(4, b"d"), (5, b"e"), (6, b"f")]),
        ];
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        let c = Cursor::from([(xs[0].id.log.clone(), 1)]);
        let (got, c) = drain(&t.s, "s", c, 1 << 20);
        assert_eq!(got.iter().map(|i| i.first_seq).collect::<Vec<_>>(), [0, 3]);
        assert_eq!(c.values().copied().collect::<Vec<_>>(), [6]);
    }

    #[test]
    fn a_writer_idle_at_its_cursor_does_not_stall_the_others() {
        // the scan starts at the earliest unread batch. Starting at w1's last read batch
        // instead would meet w2's early seq 2 first, block w2, and return nothing, forever
        let mut t = store();
        let (w1, w2) = (|i| on("s", "w1", i), |i| on("s", "w2", i));
        for x in [w1(0), w2(0), w2(2), w2(1)] {
            t.s.reserve(&x);
            t.durable(&x);
        }
        let c = Cursor::from([(w1(0).id.log, 1), (w2(0).id.log, 1)]);
        let (got, _) = drain(&t.s, "s", c, 1 << 20);
        let got: Vec<_> = got
            .iter()
            .map(|i| (i.log.writer.as_str(), i.first_seq))
            .collect();
        assert_eq!(got, [("w2", 1), ("w2", 2)]);
    }

    #[test]
    fn a_batch_exactly_its_streams_age_limit_old_is_kept() {
        // retention.ms keeps data for at least that long (as in Kafka): only older goes
        let mut t = store();
        let a = on("a", "w", 0);
        let m = Meta {
            key: encode_log_key(&a.id.log),
            first_seq: 0,
            count: a.count,
            tag: batch_crc(&a.bytes),
            time_ms: 1_000,
            accept_ms: 1_000,
        };
        t.log.append(&[(m, &a.bytes[..])]).unwrap();
        let r = t.log.reader();
        let s = Store::load(r.clone()).unwrap();
        assert_eq!(
            s.trim_stream("a", None, Some(500), 1_500),
            0,
            "exactly 500 ms old"
        );
        // and an extents class's retention, which cuts a log only where an arena starts
        let all = BTreeMap::from([(a.id.log.clone(), u64::MAX)]);
        assert_eq!(
            s.trim_stream_below("a", 500, 1_500, &all),
            0,
            "exactly 500 ms old"
        );
        assert_eq!(s.trim_stream("a", None, Some(500), 1_501), 1, "older");
    }

    #[test]
    fn a_logs_batches_start_at_the_batch_holding_the_sequence() {
        // repair asks from the first sequence it lacks: it gets the batch holding it (even from
        // inside a batch), and not the batch before, which it has
        let mut t = store();
        let xs = [
            b("w", 1, 0, &[(1, b"a"), (2, b"b")]),
            b("w", 1, 2, &[(3, b"c"), (4, b"d")]),
            b("w", 1, 4, &[(5, b"e"), (6, b"f")]),
        ];
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        let firsts = |from| -> Vec<u64> {
            t.s.log_batches(&xs[0].id.log, from, 1 << 20)
                .unwrap()
                .into_iter()
                .map(|b| Batch::parse(b).unwrap().id.first_seq)
                .collect()
        };
        assert_eq!(firsts(1), [0, 2, 4], "from inside the first batch");
        assert_eq!(firsts(2), [2, 4], "from a batch's start");
        assert_eq!(firsts(3), [2, 4], "from inside a batch");
        // a gap at 2: the batch ending at 2 is not resent
        let ys = [
            b("v", 1, 0, &[(1, b"a"), (2, b"b")]),
            b("v", 1, 4, &[(5, b"e")]),
        ];
        for y in &ys {
            t.s.reserve(y);
            t.durable(y);
        }
        let got: Vec<u64> =
            t.s.log_batches(&ys[0].id.log, 2, 1 << 20)
                .unwrap()
                .into_iter()
                .map(|b| Batch::parse(b).unwrap().id.first_seq)
                .collect();
        assert_eq!(got, [4]);
    }

    /// A segment of a few small batches: most of a test's batches end up absorbed.
    const TINY: u64 = 4096 + 600;

    fn store_with(segment_size: u64) -> T {
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path());
        c.segment_size = segment_size;
        c.spares = 0;
        let log = icecore_storage::Log::open(c).unwrap();
        let s = Store::load(log.reader()).unwrap();
        T { _dir: dir, log, s }
    }

    /// The store as a restart finds it: its checkpoint, and the log past it replayed.
    fn reopen(t: &T) -> Store {
        t.s.checkpoint().unwrap();
        Store::open(t.s.reader.clone(), t.s.db.share()).unwrap()
    }

    pub(super) fn kind(r: Reserve) -> &'static str {
        match r {
            Reserve::New => "new",
            Reserve::Duplicate(rx) => match *rx.borrow() {
                State::Durable => "duplicate",
                _ => "pending duplicate",
            },
            Reserve::Conflict(_) => "conflict",
            Reserve::Closed(_) => "closed",
            Reserve::Expired => "expired",
            Reserve::Error(_) => "error",
        }
    }

    /// Every query a node serves, as one comparable value (each on a dozing store under `DOZE`).
    fn answers(s: &Store, logs: &[LogId], probes: &[Batch]) -> Vec<String> {
        doze(s);
        let mut v = vec![format!("{:?}", s.totals())];
        doze(s);
        v.push(format!("{:?}", s.frontiers(None)));
        doze(s);
        let pos = s.durable_len();
        let mut live: Vec<_> = s.live_start(None).1.into_iter().collect();
        live.sort();
        v.push(format!("{pos} {live:?}"));
        for log in logs {
            for seq in 0..90 {
                let id = BatchId {
                    log: log.clone(),
                    first_seq: seq,
                };
                doze(s);
                v.push(format!(
                    "{seq} {} {} {:?} {:?}",
                    s.has(&id, 0),
                    s.get(&id).map_or(0, |b| b.ident),
                    s.durable_below(log, seq, pos / 2),
                    s.durable_below(log, seq, pos),
                ));
                for max in [1, 400, 1 << 20] {
                    doze(s);
                    let got: Vec<u64> = s
                        .log_batches(log, seq, max)
                        .unwrap()
                        .into_iter()
                        .map(|b| Batch::parse(b).unwrap().id.first_seq)
                        .collect();
                    v.push(format!("{seq} {max} {got:?}"));
                }
            }
        }
        for stream in ["s", "t", "none"] {
            for max in [1, 700, 1 << 20] {
                doze(s);
                let (got, c) = drain(s, stream, Cursor::new(), max);
                v.push(format!("{stream} {max} {got:?} {c:?}"));
                for start in [3, 30, 60] {
                    let c: Cursor = logs.iter().map(|l| (l.clone(), start)).collect();
                    doze(s);
                    let (got, c) = drain(s, stream, c, max);
                    v.push(format!("{stream} {start} {got:?} {c:?}"));
                }
                doze(s);
                let (got, next) = s.tail(5, Some(stream), max).unwrap();
                let ids: Vec<_> = got.iter().map(|b| b.id.clone()).collect();
                v.push(format!("{stream} tail {ids:?} {next}"));
            }
            for at in [0, 1, 2, u64::MAX] {
                doze(s);
                v.push(format!("{stream} at {at} {:?}", s.cursor_at(stream, at)));
            }
            doze(s);
            let (ev, cov) = s.read(stream, 0, 1000).unwrap();
            let ev: Vec<_> = ev.iter().map(|e| (e.event_time_us, e.seq)).collect();
            v.push(format!("{stream} read {ev:?} {cov:?}"));
        }
        for p in probes {
            doze(s);
            let k = kind(s.reserve(p));
            s.mark_failed(&p.id);
            v.push(format!("{:?} {}", p.id, k));
        }
        v
    }

    #[test]
    fn an_append_waits_for_a_slice_of_an_absorb_not_for_all_of_it() {
        // Why (an earlier change): every append takes the store's lock, and a pass moved a sealed
        // segment's batches out of RAM under one hold of it: 150 to 220 ms for the 400k batches
        // of a 512 MiB segment, with no append acknowledged meanwhile.
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path());
        // (write caching: the test's appends need no fsync each)
        (c.segment_size, c.flush_delay_ms, c.flush_bytes) = (8 << 20, 60_000, 1 << 30);
        let log = icecore_storage::Log::open(c).unwrap();
        let s = Store::load(log.reader()).unwrap();
        let mut t = T { _dir: dir, log, s };
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut seq = 0;
        while t.log.segments().0.is_empty() {
            let x = Batch::parse(Batch::encode(&log, seq, &[(seq, b"e")]).unwrap()).unwrap();
            t.s.reserve(&x);
            t.durable(&x);
            seq += 1;
        }
        assert!(seq > 50_000, "{seq} batches to absorb");
        let end = t.log.segments().0[0].end;
        let (started, done) = (AtomicU64::new(0), AtomicU64::new(0));
        let between = std::thread::scope(|sc| {
            // what an append asks of the store first: its lock. How often it had it with the
            // absorb under way (the segment partly moved).
            let probe = sc.spawn(|| {
                let mut between = 0;
                while done.load(Relaxed) == 0 {
                    let at = t.s.absorbed_end();
                    started.store(1, Relaxed);
                    between += (at > 0 && at < end) as u32;
                }
                between
            });
            while started.load(Relaxed) == 0 {
                std::thread::yield_now();
            }
            t.s.absorb();
            done.store(1, Relaxed);
            probe.join().unwrap()
        });
        assert_eq!(t.s.absorbed_end(), end, "absorbed");
        assert!(
            between > 2,
            "the lock was held for the whole absorb but {between} times"
        );
    }

    #[test]
    fn a_batch_is_in_ram_or_in_its_segment_s_index_while_an_absorb_is_under_way() {
        // Why: an absorb gives the store's lock up between slices (an earlier change), a segment partly
        // moved. Its index file lists all of the segment's batches: read past the part moved,
        // a batch would be there twice, once from RAM, for whatever reads the segment's runs.
        for n in 0..=12 {
            let mut t = store_with(4096 + 2000);
            let xs: Vec<Batch> = (0..30).map(|seq| on("s", "w", seq)).collect();
            for x in &xs {
                t.s.reserve(x);
                t.durable(x);
            }
            let sealed = t.log.segments().0;
            assert!(sealed.len() > 1 && sealed[0].end > 4, "{sealed:?}");
            t.s.absorb_some(n);
            {
                let g = t.s.inner.lock();
                let st = &g.streams["s"];
                let index = sealed
                    .iter()
                    .flat_map(|x| g.seg_recs(&t.s.reader, st, x.base).unwrap());
                let both: Vec<Lsn> = index
                    .map(|x| x.lsn)
                    .chain(g.order.keys().copied())
                    .collect();
                assert_eq!(both, (0..30).collect::<Vec<_>>(), "{n} moved: each once");
                assert_eq!(g.order.len(), 30 - n);
            }
            let (bs, _) = t.s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap();
            let seqs: Vec<u64> = (bs.into_iter())
                .map(|b| Batch::parse(b).unwrap().id.first_seq)
                .collect();
            assert_eq!(seqs, (0..30).collect::<Vec<_>>(), "{n} moved");
            assert_eq!(t.s.read("s", 0, 100).unwrap().0.len(), 30, "{n} moved");
            let one = xs[0].bytes.len() as u64;
            assert_eq!(
                t.s.trim_stream("s", Some(3 * one), None, 0),
                27,
                "{n} moved"
            );
            assert_eq!(t.s.totals().0, 3, "{n} moved");
            assert_eq!(t.s.stream_bytes("s"), 3 * one, "{n} moved");
            t.s.absorb();
            assert_eq!(
                t.s.read("s", 0, 100).unwrap().0.len(),
                3,
                "{n} moved, then the rest"
            );
        }
    }

    #[test]
    fn absorbed_segments_answer_every_query_as_ram_does() {
        // Why: batches of sealed segments leave RAM and are read back from the segments' index
        // files. Every query must answer exactly as it did from RAM, or a seal or a restart
        // changes what clients and peers are told.
        let (mut hot, mut cold) = (store_with(1 << 20), store_with(TINY));
        let log = |stream: &str, writer: &str| LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch: 1,
        };
        let logs = [log("s", "w1"), log("s", "w2"), log("t", "w1")];
        let batch = |l: &LogId, seq: u64, n: u64| {
            let evs: Vec<(u64, &[u8])> = (0..n).map(|i| (seq + i, &[7u8; 40][..])).collect();
            Batch::parse(Batch::encode(l, seq, &evs).unwrap()).unwrap()
        };
        // two-event batches, a gap at 14 in s/w2, and its 20 arriving last (out of order)
        let mut xs: Vec<Batch> = (0..40u64)
            .flat_map(|i| logs.iter().map(move |l| (l.clone(), i * 2)))
            .filter(|(l, s)| !(l.writer == "w2" && (*s == 14 || *s == 20)))
            .map(|(l, s)| batch(&l, s, 2))
            .collect();
        xs.push(batch(&logs[1], 20, 2));
        for x in &xs {
            for t in [&mut hot, &mut cold] {
                assert!(matches!(t.s.reserve(x), Reserve::New));
                t.durable(x);
            }
        }
        let probes = [
            xs[5].clone(),               // a duplicate of an absorbed batch
            batch(&logs[0], 4, 1),       // same start, other content
            batch(&logs[0], 5, 2),       // inside one absorbed batch, across the next
            batch(&logs[1], 14, 2),      // the gap
            batch(&logs[1], 13, 2),      // into the gap from the batch before it
            batch(&logs[2], 200, 1),     // past everything
            batch(&log("u", "x"), 0, 1), // a new log
        ];
        let same = |hot: &T, cold: &T, when: &str| {
            // the absorbed store as it is, and with its streams out of RAM before every query
            for doze in [false, true] {
                let a = answers(&hot.s, &logs, &probes);
                DOZE.set(doze);
                let b = answers(&cold.s, &logs, &probes);
                DOZE.set(false);
                for (x, y) in a.iter().zip(&b) {
                    assert_eq!(x, y, "{when} (dozing {doze})");
                }
                assert_eq!(a.len(), b.len());
            }
            // and restarted from its checkpoint: nothing a restart could not know differs
            let a = answers(&hot.s, &logs, &probes);
            let b = answers(&reopen(cold), &logs, &probes);
            for (x, y) in a.iter().zip(&b) {
                assert_eq!(x, y, "{when} (restarted from its checkpoint)");
            }
        };
        // an absorb under way, a few batches at a time: each state it leaves between two holds
        // of the lock answers as RAM does too (a restart from it included)
        for n in [1, 2, 3, 5, 7, 4, 1, 9, 6] {
            cold.s.absorb_some(n);
            same(&hot, &cold, "partly absorbed");
        }
        cold.s.absorb();
        {
            let g = cold.s.inner.lock();
            assert!(
                g.order.len() < xs.len() / 10,
                "{} of {} batches still in RAM",
                g.order.len(),
                xs.len()
            );
        }
        same(&hot, &cold, "retained");
        // (the probes made the new log known to both: compare restarts with restarts)
        let reload = |t: &T| T {
            s: Store::load(t.log.reader()).unwrap(),
            ..store_with(TINY)
        };
        same(&reload(&hot), &reload(&cold), "after a restart");
        let one = xs[0].bytes.len() as u64;
        for t in [&hot, &cold] {
            assert_eq!(t.s.trim_stream("t", Some(15 * one), None, 0), 25);
        }
        same(&hot, &cold, "stream t trimmed to its budget");
        for t in [&hot, &cold] {
            t.s.trim(37);
        }
        same(&hot, &cold, "trimmed below lsn 37");
        for t in [&hot, &cold] {
            t.s.trim(70);
            t.s.absorb();
        }
        same(&hot, &cold, "trimmed below lsn 70");
        let n = hot.s.trim_stream("s", Some(10 * one), None, 0);
        assert!(n > 0);
        assert_eq!(cold.s.trim_stream("s", Some(10 * one), None, 0), n);
        same(
            &hot,
            &cold,
            "stream s trimmed to its budget after whole segments went",
        );
        // batches forgotten while still in RAM stay forgotten once their segment is absorbed
        for i in 0..8 {
            let x = batch(&logs[2], 200 + 2 * i, 2);
            for t in [&mut hot, &mut cold] {
                t.s.reserve(&x);
                t.durable(&x);
            }
        }
        let n = hot.s.trim_stream("t", Some(4 * one), None, 0);
        assert_eq!(cold.s.trim_stream("t", Some(4 * one), None, 0), n);
        for t in [&hot, &cold] {
            t.s.absorb();
        }
        same(&hot, &cold, "stream t trimmed in RAM, then absorbed");
        for t in [&hot, &cold] {
            assert!(t.s.trim_stream("s", None, Some(1), now_ms() + 60_000) > 0);
        }
        same(&hot, &cold, "stream s aged out");
    }

    #[test]
    fn trimming_past_a_gap_moves_the_frontier_over_what_follows() {
        // retention may forget a batch above a gap (it trims by append time): what it forgot
        // counts as present, so the contiguous run continues over it once the gap is filled,
        // and not before: the gap below it is a sequence the node never had, which repair
        // brings (it went nowhere: the LogFloor model in crates/models/src/store.rs, NeverHeldNotGone)
        let mut t = store();
        for (i, seq) in [6, 0, 1, 2, 3, 4, 7, 8, 9].into_iter().enumerate() {
            let x = on("g", "w", seq);
            t.s.reserve(&x);
            t.durable_at(&x, 1_000 + i as u64);
        }
        let f = t.s.frontiers(Some("g"));
        assert_eq!((f[0].contiguous, f[0].high), (5, 10), "a gap at 5");
        let one = on("g", "w", 0).bytes.len() as u64;
        assert_eq!(
            t.s.trim_stream("g", Some(8 * one), None, 0),
            1,
            "seq 6 goes"
        );
        let f = t.s.frontiers(Some("g"));
        assert_eq!((f[0].contiguous, f[0].high), (5, 10), "still a gap at 5");
        let five = on("g", "w", 5);
        assert!(
            matches!(t.s.reserve(&five), Reserve::New),
            "repair brings 5"
        );
        t.durable_at(&five, 2_000);
        let f = t.s.frontiers(Some("g"));
        assert_eq!((f[0].contiguous, f[0].high), (10, 10));
    }

    /// Why: this node missed 4 and 5 (down while two peers acknowledged them), and the peers'
    /// retention forgot them before repair reached it: nothing can bring them. Its retention
    /// then forgets its own 0..3 and 6. With nothing held below them, the holes went with
    /// what it forgot (the LogFloor model in crates/models/src/store.rs, CursorNotStuck): a cursor reads the
    /// acknowledged 7.. . Kept apart as never held, they stopped every cursor of the log for
    /// good.
    #[test]
    fn a_hole_with_nothing_held_below_it_goes_with_what_the_log_forgot() {
        let mut t = store();
        for (i, seq) in [0, 1, 2, 3, 6, 7, 8, 9].into_iter().enumerate() {
            let x = on("g", "w", seq);
            t.s.reserve(&x);
            t.durable_at(&x, 1_000 + i as u64);
        }
        let one = on("g", "w", 0).bytes.len() as u64;
        assert_eq!(t.s.trim_stream("g", Some(3 * one), None, 0), 5);
        let seqs = |t: &T| -> Vec<u64> {
            drain(&t.s, "g", Cursor::new(), 1 << 20)
                .0
                .iter()
                .map(|id| id.first_seq)
                .collect()
        };
        assert_eq!(
            seqs(&t),
            [7, 8, 9],
            "the held, acknowledged batches past the hole"
        );
        for (i, seq) in [10, 11].into_iter().enumerate() {
            let x = on("g", "w", seq);
            t.s.reserve(&x);
            t.durable_at(&x, 2_000 + i as u64);
        }
        assert_eq!(t.s.trim_stream("g", Some(3 * one), None, 0), 2);
        assert_eq!(seqs(&t), [9, 10, 11], "and on, as retention goes");
    }

    /// Why: a log keeps a range per gap only while something it holds lies below the gap. One
    /// whose every other sequence never reached this node, once retention forgot what it held,
    /// keeps its floor alone, not a range per hole.
    #[test]
    fn the_ranges_of_a_log_with_holes_stay_bounded() {
        let mut t = store();
        for i in 0..200u64 {
            let x = on("g", "w", 2 * i);
            t.s.reserve(&x);
            t.durable_at(&x, 1_000 + i);
        }
        assert_eq!(t.s.trim_stream("g", Some(0), None, 0), 200);
        let g = t.s.inner.lock();
        let n = g.logs.values().map(|l| l.gone.len()).max().unwrap();
        assert!(n <= 2, "{n} ranges kept for one log");
    }

    #[test]
    fn old_batches_cost_index_reads_only_where_they_are() {
        // Why: with batches on disk, what bounds a lookup is how many segment indexes it reads.
        // A lookup reads the segments holding what it asks for: none for what lies past the
        // absorbed batches, in RAM, trimmed or older than asked for.
        let mut t = store_with(TINY);
        for (stream, w) in [("s", "w1"), ("s", "w2"), ("t", "w1")] {
            for seq in 0..30 {
                let x = on(stream, w, seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
        }
        t.s.absorb();
        let reads = |t: &T| {
            t.s.inner.lock().reads.get()
                + t.s
                    .unlocked_reads
                    .load(std::sync::atomic::Ordering::Relaxed)
        };
        let cost = |t: &T, f: &dyn Fn(&Store)| {
            let r0 = reads(t);
            f(&t.s);
            reads(t) - r0
        };
        assert_eq!(
            cost(&t, &|s| {
                let x = on("s", "w1", 30);
                assert!(matches!(s.reserve(&x), Reserve::New));
                s.mark_failed(&x.id);
            }),
            0,
            "the next batch after a log's absorbed ones"
        );
        let w = |w: &str| LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        };
        let id = |seq| BatchId {
            log: w("w1"),
            first_seq: seq,
        };
        assert_eq!(
            cost(&t, &|s| assert!(s.get(&id(0)).is_some())),
            1,
            "its segment only"
        );
        let recent = Cursor::from([(w("w1"), 30), (w("w2"), 27)]);
        assert!(
            cost(&t, &|s| assert_eq!(
                s.read_cursor("s", &recent, 1 << 20).unwrap().0.len(),
                3
            )) <= 4,
            "a cursor near the end reads the last segments, not the stream's"
        );
        let later = now_ms() + 3_600_000;
        assert_eq!(cost(&t, &|s| drop(s.cursor_at("t", later))), 0, "all older");
        assert_eq!(
            cost(&t, &|s| drop(s.cursor_at("t", 0))),
            1,
            "found in the first"
        );
        let base = t.log.reader().sealed()[3].0;
        assert_eq!(cost(&t, &|s| s.trim(base)), 0, "whole segments go unread");
        assert!(t.s.trim_stream("s", Some(0), None, 0) > 0);
        assert_eq!(
            cost(&t, &|s| assert!(s.read("s", 0, 10).unwrap().0.is_empty())),
            0,
            "all trimmed"
        );
        // a trim up to (not past) a gap leaves the frontier where it is, unread
        let mut t = store_with(TINY);
        for (i, seq) in [4, 0, 1, 2, 3, 6, 7, 8].into_iter().enumerate() {
            let x = on("g", "w", seq);
            t.s.reserve(&x);
            t.durable_at(&x, 1_000 + i as u64);
        }
        t.s.absorb();
        let one = on("g", "w", 0).bytes.len() as u64;
        assert_eq!(
            cost(&t, &|s| assert_eq!(
                s.trim_stream("g", Some(7 * one), None, 0),
                1
            )),
            1,
            "the oldest segment, nothing past the gap"
        );
        assert_eq!(t.s.frontiers(Some("g"))[0].contiguous, 5);
    }

    #[test]
    fn replaying_old_batches_reads_their_index_without_the_stores_lock() {
        // Why: appends take the store's lock (reserve, mark_durable). Consumers replaying
        // retention (archivers that start 2 h back) read many segment indexes; under
        // that lock they would stall every producer's append
        let mut t = store_with(TINY);
        for (stream, w) in [("s", "w1"), ("s", "w2")] {
            for seq in 0..20 {
                let x = on(stream, w, seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
        }
        t.s.absorb();
        let locked = |t: &T| t.s.inner.lock().reads.get();
        let r0 = locked(&t);
        let (got, _) = drain(&t.s, "s", Cursor::new(), 300);
        assert_eq!(got.len(), 40);
        assert_eq!(t.s.read("s", 0, 100).unwrap().0.len(), 40);
        let c = t.s.cursor_at("s", 0);
        assert_eq!(c.values().collect::<Vec<_>>(), [&0, &0]);
        assert_eq!(locked(&t), r0, "index reads under the lock");
    }

    #[test]
    fn a_segment_retention_dropped_is_trimmed_before_the_store_hears_of_it() {
        // Why: the node drops segments from the log, then tells the store (`trim`). In between,
        // a retry of a batch in a dropped segment must not be taken as new (appended again),
        // and repair must not think the batch missing
        let mut t = store_with(TINY);
        let xs: Vec<Batch> = (0..8).map(|i| on("s", "w", i)).collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        t.s.absorb();
        let floor = t.log.retain(Some(3 * TINY), None).unwrap();
        let sealed = t.log.reader().sealed();
        assert!(
            floor > 1 && sealed[0].0 == floor,
            "segments dropped, a sealed one kept"
        );
        let kinds = |t: &T| -> Vec<&str> { xs.iter().map(|x| kind(t.s.reserve(x))).collect() };
        let want: Vec<&str> = (0..8)
            .map(|lsn| if lsn < floor { "expired" } else { "duplicate" })
            .collect();
        assert_eq!(kinds(&t), want);
        assert!(t.s.has(&xs[0].id, batch_crc(&xs[0].bytes)));
        t.s.trim(floor);
        assert_eq!(kinds(&t), want);
    }

    #[test]
    fn an_unreadable_index_is_no_conflict() {
        // Why: a conflict is final (the producer drops the batch); an index that cannot be read
        // says nothing about the batch, so a retry checked against it must be retryable
        let mut t = store_with(TINY);
        let xs: Vec<Batch> = (0..6).map(|i| on("s", "w", i)).collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        t.s.absorb();
        t.log.wait_index().unwrap();
        for f in std::fs::read_dir(t._dir.path()).unwrap() {
            let p = f.unwrap().path();
            if p.extension().is_some_and(|e| e == "idx") {
                std::fs::File::options()
                    .write(true)
                    .open(&p)
                    .unwrap()
                    .set_len(0)
                    .unwrap();
            }
        }
        assert!(matches!(t.s.reserve(&xs[0]), Reserve::Error(_)));
    }

    #[test]
    fn a_batch_rewritten_before_its_write_counts_the_bytes_it_logged() {
        // Why: dedup drops events between reserve and write. The totals must be the logged
        // bytes, what a restart and an absorbed batch's retention read back; else a stream's
        // byte count drifts up and its retention by bytes forgets more than its budget
        let mut t = store();
        let full = b("w", 1, 0, &[(1, &[7; 300]), (2, &[8; 300])]);
        let kept = Batch::parse(full.without(&[false, true]).unwrap()).unwrap();
        assert!(matches!(t.s.reserve(&full), Reserve::New));
        t.durable(&kept);
        let one = kept.bytes.len() as u64;
        assert_eq!(t.s.totals(), (1, 2, one));
        assert_eq!(Store::load(t.log.reader()).unwrap().totals(), (1, 2, one));
        assert_eq!(t.s.trim_stream("s", Some(one), None, 0), 0, "within budget");
        assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 1);
        assert_eq!(t.s.totals(), (0, 0, 0));
    }

    #[test]
    fn a_segment_leaves_ram_once_every_batch_in_it_is_durable() {
        // absorbing a segment with a batch still being written would hide that batch from every
        // reader once it is durable; a segment whose batches all are durable goes, even while the
        // next one's are not
        let mut t = store_with(TINY);
        let xs: Vec<Batch> = (0..12).map(|i| on("s", "w", i)).collect();
        let mut lsns = vec![];
        for x in &xs {
            t.s.reserve(x);
            let m = Meta {
                key: encode_log_key(&x.id.log),
                first_seq: x.id.first_seq,
                count: 1,
                tag: batch_crc(&x.bytes),
                time_ms: now_ms(),
                accept_ms: now_ms(),
            };
            lsns.push(t.log.append(&[(m, &x.bytes[..])]).unwrap());
        }
        let sealed = t.log.reader().sealed();
        assert!(sealed.len() >= 3);
        let edge = sealed[1].1; // the first LSN of the third segment
        for (x, &lsn) in xs.iter().zip(&lsns).filter(|p| *p.1 != 1 && *p.1 != edge) {
            t.s.mark_durable(x, lsn);
        }
        t.s.absorb();
        assert_eq!(
            t.s.inner.lock().order.range(..1).count(),
            1,
            "nothing absorbed: lsn 1 is pending"
        );
        t.s.mark_durable(&xs[1], 1);
        t.s.absorb();
        assert_eq!(
            t.s.inner.lock().order.range(..edge).count(),
            0,
            "the segments before the pending batch's"
        );
        t.s.mark_durable(&xs[edge as usize], edge);
        let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
        let seqs: Vec<u64> = got.iter().map(|i| i.first_seq).collect();
        assert_eq!(seqs, (0..12).collect::<Vec<_>>());
        let (got, _) = t.s.tail(0, None, 1 << 20).unwrap();
        assert_eq!(got.len(), 12);
    }

    /// Every test above again, its batches mostly absorbed (read from segment index files).
    /// What a node tells clients and peers about batches by identity and sequence, not by LSN:
    /// totals, frontiers, has/get, repair's reads, cursors read to the end (each log's batches
    /// in order), seeks by time, the event-time read, and what a retry is.
    fn by_identity(s: &Store, logs: &[LogId], probes: &[Batch]) -> Vec<String> {
        doze(s);
        let mut v = vec![format!("{:?}", s.totals())];
        doze(s);
        v.push(format!("{:?}", s.frontiers(None)));
        for log in logs {
            for seq in 0..90 {
                let id = BatchId {
                    log: log.clone(),
                    first_seq: seq,
                };
                doze(s);
                v.push(format!(
                    "{seq} {} {}",
                    s.has(&id, 0),
                    s.get(&id).map_or(0, |b| b.ident)
                ));
                for max in [1, 400, 1 << 20] {
                    doze(s);
                    let got: Vec<u64> = s
                        .log_batches(log, seq, max)
                        .unwrap()
                        .into_iter()
                        .map(|b| Batch::parse(b).unwrap().id.first_seq)
                        .collect();
                    v.push(format!("{seq} {max} {got:?}"));
                }
            }
        }
        for stream in ["s", "t"] {
            for max in [1, 700, 1 << 20] {
                for start in [None, Some(3), Some(30), Some(60)] {
                    let c: Cursor = start.map_or(Cursor::new(), |at| {
                        logs.iter().map(|l| (l.clone(), at)).collect()
                    });
                    doze(s);
                    let (got, c) = drain(s, stream, c, max);
                    let mut per: BTreeMap<LogId, Vec<u64>> = BTreeMap::new();
                    for id in got {
                        per.entry(id.log).or_default().push(id.first_seq);
                    }
                    v.push(format!("{stream} {max} {start:?} {per:?} {c:?}"));
                }
            }
            for at in [0, 1_100, 1_500, 1_799, 5_000, u64::MAX] {
                doze(s);
                v.push(format!("{stream} at {at} {:?}", s.cursor_at(stream, at)));
            }
            doze(s);
            let (ev, cov) = s.read(stream, 0, 1000).unwrap();
            let ev: Vec<_> = ev.iter().map(|e| (e.event_time_us, e.seq)).collect();
            v.push(format!("{stream} read {ev:?} {cov:?}"));
        }
        for p in probes {
            doze(s);
            let k = kind(s.reserve(p));
            s.mark_failed(&p.id);
            v.push(format!("{:?} {}", p.id, k));
        }
        v
    }

    /// The cleaner's steps (as `Node::apply_retention` takes them) on the oldest `n` sealed
    /// segments: copy forward what streams `keeps` retain there, one record at a time (tiny
    /// segments), and with `drop`, drop the segments. Returns how many batches it copied.
    /// Every stream the tests write to.
    const ALL: &[&str] = &["s", "t", "u", "none"];

    fn clean(t: &mut T, n: usize, keeps: &[&str], drop: bool) -> usize {
        t.s.absorb();
        let segs = t.log.segments().0;
        let segs = &segs[..n];
        assert!(segs.last().unwrap().end <= t.s.absorbed_end());
        let bases: Vec<Lsn> = segs.iter().map(|s| s.base).collect();
        let mut all: Vec<Kept> =
            t.s.retained(&bases, keeps, 0)
                .into_values()
                .flatten()
                .collect();
        all.sort_unstable_by_key(|k| (k.time, k.lsn));
        for k in &all {
            let r = t.log.reader().read(k.lsn).unwrap().unwrap();
            assert!(
                k.cost
                    >= icecore_storage::record::encoded_len(r.meta.key.len(), r.payload.len())
                        as u64
            );
            let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
            t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
        }
        if drop {
            t.s.vacate(&bases).unwrap();
            let floor = t.log.drop_until(segs.last().unwrap().end).unwrap();
            t.s.trim(floor);
        }
        all.len()
    }

    #[test]
    fn a_batch_copied_forward_answers_every_query_as_before() {
        // Why: the cleaner moves batches that streams retain to the head of the log before it
        // drops their segment. Readers, cursors and peers key on identity and sequence, so a
        // copy must change nothing anyone is told: compared with a store that never copied,
        // after the copy, after the drop, after a restart, and through each stream's own
        // retention (oldest first by append time, which a copy keeps).
        let (mut plain, mut moved) = (store_with(TINY), store_with(TINY));
        let log = |stream: &str, writer: &str| LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch: 1,
        };
        let logs = [log("s", "w1"), log("s", "w2"), log("t", "w1")];
        let batch = |l: &LogId, seq: u64| {
            let evs: Vec<(u64, &[u8])> = (0..2).map(|i| (seq + i, &[7u8; 40][..])).collect();
            Batch::parse(Batch::encode(l, seq, &evs).unwrap()).unwrap()
        };
        // two-event batches logged 10 ms apart, a gap at 14 in s/w2 that 20 lands after
        let mut xs: Vec<Batch> = (0..30u64)
            .flat_map(|i| logs.iter().map(move |l| (l.clone(), i * 2)))
            .filter(|(l, s)| !(l.writer == "w2" && (*s == 14 || *s == 20)))
            .map(|(l, s)| batch(&l, s))
            .collect();
        xs.push(batch(&logs[1], 20));
        for (i, x) in xs.iter().enumerate() {
            for t in [&mut plain, &mut moved] {
                assert!(matches!(t.s.reserve(x), Reserve::New));
                t.durable_at(x, 1_000 + 10 * i as u64);
            }
        }
        plain.s.absorb();
        let probes = [
            xs[5].clone(),        // a retry of a batch that will be copied
            batch(&logs[0], 4),   // same start, other content (an event time differs)
            batch(&logs[1], 14),  // the gap
            batch(&logs[2], 200), // past everything
        ];
        let same = |a: &T, b: &T, when: &str| {
            // as it is, with its streams out of RAM before every query, restarted from its
            // checkpoint
            for how in ["", " dozing", " restarted from its checkpoint"] {
                let x = by_identity(&a.s, &logs, &probes);
                DOZE.set(how == " dozing");
                let y = match how {
                    " restarted from its checkpoint" => by_identity(&reopen(b), &logs, &probes),
                    _ => by_identity(&b.s, &logs, &probes),
                };
                DOZE.set(false);
                for (x, y) in x.iter().zip(&y) {
                    assert_eq!(x, y, "{when}{how}");
                }
                assert_eq!(x.len(), y.len(), "{when}{how}");
            }
        };
        let n = moved.log.segments().0.len() / 2;
        assert!(clean(&mut moved, n, ALL, false) > 0);
        same(&plain, &moved, "copied, its old segments still there");
        let reload = |t: &T| T {
            s: Store::load(t.log.reader()).unwrap(),
            ..store_with(TINY)
        };
        same(
            &plain,
            &reload(&moved),
            "a restart before the drop: both copies on disk",
        );
        moved.s.vacate(&[]).unwrap();
        clean(&mut moved, n, ALL, true);
        assert!(moved.log.first_lsn() > 0, "the old segments went");
        same(&plain, &moved, "copied again and the old segments dropped");
        same(&plain, &reload(&moved), "after a restart");
        // and again: copies of copies, interleaved with what came after them
        let m = moved.log.segments().0.len() / 2;
        clean(&mut moved, m, ALL, true);
        same(&plain, &moved, "copied twice");
        let one = xs[0].bytes.len() as u64;
        for t in [&plain, &moved] {
            assert_eq!(t.s.trim_stream("t", Some(15 * one), None, 0), 15);
            assert!(t.s.trim_stream("s", None, Some(100), 1_500) > 0);
        }
        same(&plain, &moved, "each stream trimmed by its own retention");
        // (a stream's own retention is applied again after a restart: compare restarts)
        same(&reload(&plain), &reload(&moved), "trimmed, after a restart");
    }

    /// Logs a copy of each kept batch, as `Node::copy_forward` does, and hands them to `moved`.
    fn copy(t: &mut T, kept: &[Kept]) {
        for k in kept {
            let r = t.log.reader().read(k.lsn).unwrap().unwrap();
            if !t.s.retains(k.lsn, &r.meta) {
                continue; // as Node::copy_forward: forgotten or replaced since picked
            }
            let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
            t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
        }
    }

    #[test]
    fn the_cleaner_reads_no_index_under_the_store_s_lock() {
        // Why (an earlier change): every append takes the store's lock. The cleaner's pick of what
        // streams retain in a segment and its `vacate` read an index run per log under it: a
        // segment's worth of them a pass, and no append was acknowledged meanwhile (at 512 MiB
        // segments 100 to 250 ms each, a pass). They read without the lock.
        let mut t = store_with(TINY);
        for (stream, w) in [("s", "w1"), ("s", "w2"), ("t", "w1")] {
            for seq in 0..30 {
                let x = on(stream, w, seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
        }
        t.s.absorb();
        let bases: Vec<Lsn> = t.log.segments().0.iter().map(|s| s.base).collect();
        assert!(bases.len() > 1);
        let locked = |t: &T| t.s.inner.lock().reads.get();
        let unlocked = |t: &T| {
            t.s.unlocked_reads
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let (l0, u0) = (locked(&t), unlocked(&t));
        let kept = t.s.retained(&bases, &["s"], 0);
        assert!(
            kept["s"].len() > 30,
            "both logs' batches: {}",
            kept["s"].len()
        );
        let u1 = unlocked(&t);
        assert!(u1 > u0, "the pick's reads");
        assert_eq!(
            locked(&t),
            l0,
            "the pick's index reads under the store's lock"
        );
        // (copied forward, its logs hold batches outside the segments: `vacate` reads them)
        copy(&mut t, &kept["s"]);
        let (l1, u1) = (locked(&t), unlocked(&t));
        t.s.vacate(&bases).unwrap();
        assert!(unlocked(&t) > u1, "vacate's reads");
        assert_eq!(
            locked(&t),
            l1,
            "vacate's index reads under the store's lock"
        );
    }

    #[test]
    fn a_batch_forgotten_after_the_cleaner_picked_it_is_not_copied() {
        // Why: the cleaner picks what streams retain, then copies it; the stream's retention can
        // forget a batch in between. A copy of it would be dead on arrival with its LSN in the
        // log, holding `contiguous` there for good: live feeds would stall and nothing would be
        // absorbed again (so the node cap would stop dropping segments). It is not copied.
        let mut t = store_with(TINY);
        for seq in 0..4 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        let base = t.log.segments().0[0].base;
        let kept: Vec<Kept> =
            t.s.retained(&[base], ALL, 0)
                .into_values()
                .flatten()
                .collect();
        assert!(!kept.is_empty());
        assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 4, "all forgotten");
        copy(&mut t, &kept);
        let x = on("s", "w", 4);
        t.s.reserve(&x);
        t.durable(&x);
        assert_eq!(t.s.live_start(None).0, t.log.next_lsn(), "contiguous");
        let (got, _) = t.s.tail(0, Some("s"), 1 << 20).unwrap();
        assert_eq!(got.iter().map(|b| b.id.first_seq).collect::<Vec<_>>(), [4]);
    }

    #[test]
    fn a_batch_forgotten_while_its_copy_was_being_written_is_never_served_and_holds_nothing_up() {
        // Why: the cleaner checks that a batch is still retained, writes its copy, and only
        // then tells the store. A read trims its stream before it is served, from another task,
        // while that write is awaited. The store was told of a copy of a batch it no longer
        // held and panicked: the node's retention task died (no more passes), and the copies
        // after it were never registered, so `contiguous` stopped there and readers saw
        // nothing new until a restart. Such a copy is in the log and is never served.
        let mut t = store_with(TINY);
        for seq in 0..4 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        let base = t.log.segments().0[0].base;
        let kept: Vec<Kept> =
            t.s.retained(&[base], ALL, 0)
                .into_values()
                .flatten()
                .collect();
        assert!(kept.len() >= 2, "{kept:?}");
        // the cleaner: each still retained, its copy written
        let copies: Vec<(Lsn, Lsn, Meta, u32)> = (kept.iter())
            .map(|k| {
                let r = t.log.reader().read(k.lsn).unwrap().unwrap();
                assert!(t.s.retains(k.lsn, &r.meta));
                let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
                (k.lsn, lsn, r.meta, r.payload.len() as u32)
            })
            .collect();
        // meanwhile a read's trim forgot all but the newest batch
        let one = on("s", "w", 0).bytes.len() as u64;
        assert_eq!(t.s.trim_stream("s", Some(one), None, 0), 3);
        let before = t.s.totals();
        t.s.moved(copies.iter().map(|c| (c.0, c.1, &c.2, c.3)));
        assert_eq!(
            t.s.totals(),
            before,
            "a copy of a forgotten batch counts for nothing"
        );
        let x = on("s", "w", 4);
        t.s.reserve(&x);
        t.durable(&x);
        assert_eq!(t.s.live_start(None).0, t.log.next_lsn(), "contiguous");
        let (got, _) = t.s.tail(0, Some("s"), 1 << 20).unwrap();
        let mut seqs: Vec<u64> = got.iter().map(|b| b.id.first_seq).collect();
        seqs.sort_unstable();
        assert_eq!(
            seqs,
            [3, 4],
            "each once: the one still retained, and the new one"
        );
        for seq in 0..3 {
            assert!(t.s.get(&on("s", "w", seq).id).is_none(), "{seq}");
        }
    }

    #[test]
    fn a_copy_wakes_live_feeds_waiting_on_what_was_logged_after_it() {
        // Why: a batch logged after a copy is marked durable while `contiguous` still waits at
        // the copy, so its wake-up finds nothing to serve. Taking the copy in moves `contiguous`
        // past it: feeds must be woken then, or a quiet stream's subscriber waits for the next
        // unrelated append.
        use futures::FutureExt;
        let mut t = store_with(TINY);
        for seq in 0..4 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        let base = t.log.segments().0[0].base;
        let kept: Vec<Kept> =
            t.s.retained(&[base], ALL, 0)
                .into_values()
                .flatten()
                .collect();
        let r = t.log.reader().read(kept[0].lsn).unwrap().unwrap();
        let at = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        let x = on("s", "other", 0);
        t.s.reserve(&x);
        t.durable(&x);
        assert_eq!(t.s.live_start(None).0, at, "held at the copy");
        let watch = t.s.watch("s");
        let woke = watch.notify.notified();
        t.s.moved([(kept[0].lsn, at, &r.meta, r.payload.len() as u32)]);
        assert_eq!(t.s.live_start(None).0, t.log.next_lsn());
        assert!(
            woke.now_or_never().is_some(),
            "the copied stream's feeds woken"
        );
    }

    #[test]
    fn a_stream_trims_a_log_in_sequence_order_when_a_copy_ties_on_append_time() {
        // Why: append times are milliseconds, so batches tie, and a copy forward keeps its time
        // but takes a later LSN. Ordered by (time, LSN), a log's copied batch would sort after
        // its next one, and the stream would forget the next one first: a hole, hidden while
        // its trimmed floor lasts and visible after a restart. A log trims in sequence order.
        let mut t = store_with(TINY);
        for seq in 0..6 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable_at(&x, 1_000);
        }
        t.s.absorb();
        let base = t.log.segments().0[0].base;
        let kept: Vec<Kept> =
            t.s.retained(&[base], ALL, 0)
                .into_values()
                .flatten()
                .collect();
        let n = kept.len() as u64;
        assert!(n > 0 && n < 6);
        copy(&mut t, &kept);
        let one = on("s", "w", 0).bytes.len() as u64;
        assert_eq!(
            t.s.trim_stream("s", Some((6 - n) * one), None, 0),
            n as usize
        );
        let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
        let seqs: Vec<u64> = got.iter().map(|b| b.first_seq).collect();
        assert_eq!(seqs, (n..6).collect::<Vec<_>>(), "the oldest went");
        let reloaded = Store::load(t.log.reader()).unwrap();
        for seq in n..6 {
            let id = BatchId {
                log: w("s", "w"),
                first_seq: seq,
            };
            assert!(reloaded.get(&id).is_some(), "{seq} is on disk");
        }
    }

    #[test]
    fn a_stream_whose_totals_disagree_with_its_index_trims_what_it_can_and_stops() {
        // Why: retention runs under the store's lock; totals that claim batches the segment's
        // index does not hold (a bug, damage) must end the trim, not spin it forever.
        let mut t = store_with(TINY);
        for seq in 0..6 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 6, "all forgotten");
        {
            let mut g = t.s.inner.lock();
            let cs = g
                .streams
                .get_mut("s")
                .unwrap()
                .cold
                .iter_mut()
                .next()
                .unwrap()
                .1;
            cs.batches = 1; // claims one its index no longer holds
            g.streams.get_mut("s").unwrap().bytes = 1 << 20;
        }
        assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 0);
    }

    #[test]
    fn a_batch_retention_forgets_past_contiguous_does_not_hold_it_back() {
        // Why: a stream's own retention may forget a batch logged after one not marked durable
        // yet. Its LSN is in the log all the same: once the earlier one is marked, `contiguous`
        // must step over it, or live feeds stall and nothing is absorbed again.
        let mut t = store();
        let slow = on("t", "w", 0);
        t.s.reserve(&slow);
        let m = Meta {
            key: encode_log_key(&slow.id.log),
            first_seq: 0,
            count: 1,
            tag: batch_crc(&slow.bytes),
            time_ms: now_ms(),
            accept_ms: now_ms(),
        };
        let at = t.log.append(&[(m, &slow.bytes[..])]).unwrap();
        let x = on("s", "w", 0);
        t.s.reserve(&x);
        t.durable(&x);
        assert_eq!(t.s.trim_stream("s", Some(0), None, 0), 1);
        t.s.mark_durable(&slow, at);
        assert_eq!(t.s.live_start(None).0, t.log.next_lsn(), "contiguous");
    }

    #[test]
    fn a_live_feed_starting_now_does_not_join_a_log_at_a_copied_batch() {
        // Why: a copy is logged at a new LSN but is not new. A feed starting while the copy is
        // still past `contiguous` (an earlier LSN not marked durable yet) must not take it for
        // the log's next batch, or it would push the log's history again.
        let mut t = store_with(TINY);
        for seq in 0..6 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        let late = on("s", "other", 0);
        t.s.reserve(&late);
        let m = Meta {
            key: encode_log_key(&late.id.log),
            first_seq: 0,
            count: 1,
            tag: batch_crc(&late.bytes),
            time_ms: now_ms(),
            accept_ms: now_ms(),
        };
        let at = t.log.append(&[(m, &late.bytes[..])]).unwrap(); // written, not marked yet
        assert!(clean(&mut t, 1, ALL, false) > 0);
        let w = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let (pos, next) = t.s.live_start(None);
        assert_eq!((pos, next[&w]), (at, 6), "joins w after its last batch");
        t.s.mark_durable(&late, at);
        let (pos, next) = t.s.live_start(None);
        assert_eq!((pos, next[&w]), (t.log.next_lsn(), 6));
        assert!(
            t.s.inner.lock().copied.is_empty(),
            "forgotten once contiguous"
        );
    }

    #[test]
    fn a_batch_s_age_is_its_append_time_in_the_log() {
        // Why: retention by age, a seek by time and a stream's trim order go by the time the
        // log gave a batch, the same in RAM as once on disk, and a copy forward keeps it.
        let mut t = store();
        let x = on("s", "w", 0);
        t.s.reserve(&x);
        t.durable_at(&x, 1_000);
        assert_eq!(t.s.cursor_at("s", 1_000)[&x.id.log], 0);
        assert_eq!(t.s.trim_stream("s", None, Some(60_000), 61_000), 0);
        assert_eq!(t.s.trim_stream("s", None, Some(60_000), 61_001), 1);
    }

    fn w(stream: &str, writer: &str) -> LogId {
        LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch: 1,
        }
    }

    #[test]
    fn a_seek_by_time_takes_the_lowest_sequence_logged_after_it_even_one_that_landed_late() {
        // Why: per log, a cursor is the next sequence to read. A batch that landed out of
        // order after the time asked (a repair, a copy forward) must not be skipped by a seek.
        let mut t = store();
        for (seq, time) in [(0, 1_000), (2, 1_010), (1, 1_020)] {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable_at(&x, time);
        }
        assert_eq!(t.s.cursor_at("s", 1_005)[&w("s", "w")], 1);
    }

    #[test]
    fn a_cursor_read_serves_logs_in_this_nodes_order() {
        // Why: a consumer interleaves a stream's writers as the node logged them; only a log
        // whose next batch is later in that order is taken by sequence.
        let mut t = store();
        for (wr, seq) in [("A", 0), ("B", 0), ("A", 1), ("B", 1)] {
            let x = on("s", wr, seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        let (bs, _) = t.s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap();
        let got: Vec<(String, u64)> = bs
            .into_iter()
            .map(|b| {
                let id = Batch::parse(b).unwrap().id;
                (id.log.writer, id.first_seq)
            })
            .collect();
        let want = [("A", 0), ("B", 0), ("A", 1), ("B", 1)];
        assert_eq!(got, want.map(|(w, s)| (w.to_string(), s)));
    }

    #[test]
    fn a_seek_by_time_stops_at_the_first_batch_of_every_log_that_arrived_in_order() {
        // Why: a seek reads segment indexes until it has every log; only a log with batches
        // that landed out of order needs all of them. A gap alone is no such thing.
        let mut t = store_with(TINY);
        for seq in [0, 1, 3, 4, 5, 6, 7, 8] {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        let reads = || {
            t.s.unlocked_reads
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let r0 = reads();
        assert_eq!(t.s.cursor_at("s", 0)[&w("s", "w")], 0);
        assert_eq!(reads() - r0, 1, "found in the first segment");
    }

    #[test]
    fn a_floor_inside_a_segment_hides_what_lies_below_it_from_every_read() {
        // Why: retention may cut through a segment; a replay reads absorbed segments on a view
        // of the store, which must carry the store's floor too.
        let mut t = store_with(TINY);
        for seq in 0..12 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        let (base, end) = t.log.reader().sealed()[1];
        assert!(end - base >= 2);
        t.s.trim(base + 1);
        let (ev, _) = t.s.read("s", 0, 1000).unwrap();
        assert_eq!(ev.len() as u64, t.s.totals().1);
        assert_eq!(ev[0].seq, base + 1);
        assert_eq!(t.s.cursor_at("s", 0)[&w("s", "w")], base + 1);
    }

    #[test]
    fn a_copy_still_in_ram_is_trimmed_before_the_newer_batches_on_disk() {
        // Why: a copy keeps its batch's append time, so its stream's retention takes it first
        // even while it sits in RAM after batches logged later.
        let mut t = store_with(TINY);
        for seq in 0..9 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable_at(&x, 1_000 + 10 * seq);
        }
        assert!(clean(&mut t, 1, ALL, true) > 0);
        assert!(!t.s.inner.lock().order.is_empty(), "the copies are in RAM");
        let one = on("s", "w", 0).bytes.len() as u64;
        let keep = t.s.stream_bytes("s") - 2 * one;
        assert_eq!(t.s.trim_stream("s", Some(keep), None, 0), 2);
        let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
        let seqs: Vec<u64> = got.iter().map(|id| id.first_seq).collect();
        assert_eq!(seqs, (2..9).collect::<Vec<_>>());
    }

    #[test]
    fn a_stream_trims_oldest_first_by_append_time_across_segments() {
        // Why: append times need not rise with LSN (a copy, a clock step); the trim reads the
        // segment that may hold the oldest, and one whose oldest is gone yields to the next.
        let mut t = store_with(TINY);
        for (x, time) in [
            (on("s", "a", 0), 1_000),
            (on("s", "b", 0), 1_030),
            (on("s", "a", 1), 1_020),
            (on("s", "b", 1), 1_040),
        ] {
            t.s.reserve(&x);
            t.durable_at(&x, time);
        }
        t.s.absorb();
        assert_eq!(
            t.log.reader().sealed()[0],
            (0, 2),
            "a/0 and b/0 share a segment"
        );
        // a/0 goes with the store's floor: its segment's oldest is gone, not what it says
        t.s.trim(1);
        let one = on("s", "a", 0).bytes.len() as u64;
        assert_eq!(t.s.trim_stream("s", Some(2 * one), None, 0), 1);
        let id = |wr: &str, seq| BatchId {
            log: w("s", wr),
            first_seq: seq,
        };
        assert!(t.s.get(&id("a", 1)).is_none(), "a/1 (1020) went second");
        assert!(t.s.get(&id("b", 0)).is_some(), "b/0 (1030) stays");
    }

    #[test]
    fn a_trim_with_nothing_to_forget_reads_no_index() {
        // Why: a read of a stream with a retention asks for a trim before it is served
        // (`Node::expire`), so a trim with nothing to forget must cost no index read. That the
        // stream is within its bytes and its oldest batch young enough is known from RAM: its
        // bytes, and the oldest each absorbed segment may still hold of it.
        let mut t = store_with(4096 + 1132);
        for i in 0..12u64 {
            let evs: Vec<(u64, &[u8])> = (0..3).map(|j| (3 * i + j, &[5u8; 40][..])).collect();
            let x = Batch::parse(Batch::encode(&w("s", "w"), 3 * i, &evs).unwrap()).unwrap();
            t.s.reserve(&x);
            t.durable_at(&x, 1_000 + 10 * i);
        }
        t.s.absorb();
        assert_eq!(t.log.reader().sealed(), [(0, 4), (4, 8)], "two absorbed");
        let reads = |t: &T| t.s.inner.lock().reads.get();
        let (bytes, r0) = (t.s.stream_bytes("s"), reads(&t));
        // exactly its bytes, and its oldest (logged at 1000) exactly its age limit old
        assert_eq!(t.s.trim_stream("s", Some(bytes), Some(500), 1_500), 0);
        assert_eq!(t.s.trim_stream("s", Some(bytes), None, 9_999), 0);
        assert_eq!(t.s.trim_stream("s", None, Some(500), 1_500), 0);
        assert_eq!(reads(&t), r0, "nothing to forget: no index read");
        // two of the first segment's four are too old, two are not: where the trim stopped is
        // known from then on, and asking again reads nothing
        assert_eq!(t.s.trim_stream("s", None, Some(500), 1_511), 2);
        let r = reads(&t);
        for _ in 0..3 {
            assert_eq!(t.s.trim_stream("s", None, Some(500), 1_511), 0);
            assert_eq!(
                t.s.trim_stream("s", None, Some(500), 1_520),
                0,
                "1020 is exactly at it"
            );
        }
        assert_eq!(reads(&t), r, "nothing more to forget: no index read");
        // then the segment's other two are too old: its part is then empty
        assert_eq!(t.s.trim_stream("s", None, Some(500), 1_531), 2);
        let r1 = reads(&t);
        assert!(r1 > r0, "forgetting absorbed batches reads their index");
        // the oldest left was logged at 1040: an emptied segment's bound no longer counts
        assert_eq!(t.s.trim_stream("s", None, Some(500), 1_540), 0);
        assert_eq!(reads(&t), r1);
        assert_eq!(t.s.trim_stream("s", None, Some(500), 1_541), 1);
        // a byte over: the oldest goes
        let bytes = t.s.stream_bytes("s");
        assert_eq!(t.s.trim_stream("s", Some(bytes - 1), None, 0), 1);
        // a stream the node does not have
        assert_eq!(t.s.trim_stream("none", Some(0), Some(0), 9_999), 0);
        let mut ram = t.s.streams_in_ram();
        ram.sort();
        assert_eq!(ram, ["s"]);
    }

    /// A store with one sealed segment of four three-event batches of s/w (seq 0, 3, 6, 9,
    /// logged at 1000, 1010, 1020, 1030), absorbed, and more after it.
    fn four_in_a_segment() -> (T, Vec<Batch>) {
        let mut t = store_with(4096 + 1132);
        let xs: Vec<Batch> = (0..8u64)
            .map(|i| {
                let evs: Vec<(u64, &[u8])> = (0..3).map(|j| (3 * i + j, &[5u8; 40][..])).collect();
                Batch::parse(Batch::encode(&w("s", "w"), 3 * i, &evs).unwrap()).unwrap()
            })
            .collect();
        for (i, x) in xs.iter().enumerate() {
            t.s.reserve(x);
            t.durable_at(x, 1_000 + 10 * i as u64);
        }
        t.s.absorb();
        assert_eq!(t.log.reader().sealed()[0], (0, 4));
        (t, xs)
    }

    #[test]
    fn what_the_nodes_age_limit_drops_goes_with_its_segment_and_the_copies_keep_their_place() {
        // Why: the node's age limit is a ceiling: a batch logged before it is not copied and
        // goes with its segment (expired, never re-ingested), one logged at it is copied.
        let (mut t, xs) = four_in_a_segment();
        let keep = t.s.retained(&[0], ALL, 1_010);
        let lsns: Vec<Lsn> = keep["s"].iter().map(|k| k.lsn).collect();
        assert_eq!(lsns, [1, 2, 3]);
        for k in &keep["s"] {
            let r = t.log.reader().read(k.lsn).unwrap().unwrap();
            if !t.s.retains(k.lsn, &r.meta) {
                continue; // as Node::copy_forward: forgotten or replaced since picked
            }
            let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
            t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
        }
        t.s.vacate(&[0]).unwrap();
        let floor = t.log.drop_until(4).unwrap();
        t.s.trim(floor);
        assert!(matches!(t.s.reserve(&xs[0]), Reserve::Expired));
        assert!(t.s.has(&xs[0].id, 0));
        let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
        let seqs: Vec<u64> = got.iter().map(|id| id.first_seq).collect();
        assert_eq!(seqs, (1..8).map(|i| 3 * i).collect::<Vec<_>>());
    }

    #[test]
    fn a_log_out_of_ram_begins_past_the_segments_the_log_dropped() {
        // Why: the archive counts what retention took before its first chunk from where a log
        // begins here (`Store::begins`). The passes do not walk a stream out of RAM, so its
        // summary still names segments the log has dropped: the log begins past their
        // batches, not at its trim, and not past the segment the log still begins with.
        let mut t = store_with(TINY);
        let id = |stream: &str| LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        // (then more of another: every batch of `s` is in a sealed segment)
        let writes = (0..40).flat_map(|seq| [("s", seq), ("p", seq)]);
        for (s, seq) in writes.chain((40..80).map(|seq| ("p", seq))) {
            let x = on(s, "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        t.s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!t.s.in_ram("s"));
        assert_eq!(t.s.begins(&id("s")), (0, 0), "nothing dropped");
        t.s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        let sealed = t.log.reader().sealed();
        let floor = t.log.drop_until(sealed[sealed.len() / 2].1).unwrap();
        // (asked as the archive may ask: the log has dropped them, the store not trimmed yet)
        let early = t.s.begins(&id("s"));
        t.s.trim(floor);
        let held = drain(&t.s, "s", Cursor::new(), 1 << 20).0;
        let begins = held.first().map_or(0, |b| b.first_seq);
        assert!(begins > 1 && begins < 40, "{held:?}");
        assert_eq!(early, (begins, 0), "before the trim");
        assert_eq!(t.s.begins(&id("s")), (begins, 0));
    }

    #[test]
    fn a_log_out_of_order_keeps_its_top_through_its_summary_for_a_delete() {
        // Why: a delete dooms a log up to its highest record; a log out of order (copied
        // forward, repaired) has no other bound on where its trimmed records lie. Kept in RAM
        // only, a top is lost when its stream leaves RAM or the node restarts, and the delete
        // dooms the whole log, a rewrite of everything at every due pass (re-review of an earlier change):
        // its summary keeps it.
        for restart in [false, true] {
            let mut t = store_with(4096 + 1132);
            for seq in 0..2 {
                let x = on("s", "w", seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
            let top = t.log.reader().next_lsn() - 1;
            for seq in 0..40 {
                let x = on("p", "w", seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
            t.s.absorb();
            {
                let mut g = t.s.inner.lock();
                let ix = g.ix[&LogId {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch: 1,
                }];
                g.logs.0.get_mut(&ix).unwrap().ooo = true;
                g.streams.get_mut("s").unwrap().dirty = true;
            }
            t.s.checkpoint().unwrap();
            let s = match restart {
                true => reopen(&t),
                false => {
                    t.s.evict(
                        Dormancy {
                            idle_ms: 0,
                            budget: 0,
                        },
                        0,
                    );
                    assert!(!t.s.in_ram("s"));
                    Store::open(t.s.reader.clone(), t.s.db.share()).unwrap()
                }
            };
            let end = t.log.reader().next_lsn() - 1;
            assert!(end > top);
            s.set_floor("s", 2);
            assert_eq!(s.doomed_to(u64::MAX), Some(top), "restart {restart}");
        }
    }

    #[test]
    fn copies_of_a_stream_out_of_ram_keep_their_place_when_their_old_segment_drops() {
        // Why: the cleaner's copies can outlive the pass that made them in a stream that left
        // RAM (`relieve` in the pass; an earlier pass that never got to `vacate`; the stream's
        // retention gone from the config since). Its dormant range in the old segment still
        // ends past them: dropped so, the log's floor would rise past a sequence it never held
        // (1 here, between the copies 0 and 2), refusing it for good (a repair would bring it)
        // and passing over it as gone. `vacate` finds the streams of the segment by its index
        // and wakes one only if its summary holds batches of a log elsewhere below its range's
        // end there; a summary that does not read fails the pass, which then drops nothing.
        let mut t = store_with(4096 + 1132);
        let xs: Vec<Batch> = [
            on("s", "w", 0),
            on("q", "w", 0),
            on("s", "w", 2),
            on("q", "w", 1),
        ]
        .into_iter()
        .collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        for seq in 2..6 {
            let x = on("q", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        let end = t.log.reader().sealed()[0].1;
        assert_eq!(end, 4, "two of each stream in the first segment");
        for k in &t.s.retained(&[0], &["s"], 0)["s"] {
            let r = t.log.reader().read(k.lsn).unwrap().unwrap();
            let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
            t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
        }
        // ("p" is the active segment's)
        for seq in 0..40 {
            let x = on("p", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        t.s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!t.s.in_ram("s") && !t.s.in_ram("q"));
        let loads = || t.s.inner.lock().loads;
        let before = loads();
        t.s.db.set_failpoint(Some("summary:read"));
        assert!(
            t.s.vacate(&[0]).is_err(),
            "a summary that does not read fails it"
        );
        t.s.db.set_failpoint(None);
        assert_eq!(loads(), before, "nothing woken");
        let reads = t.s.inner.lock().reads.get();
        t.s.vacate(&[0]).unwrap();
        assert_eq!(
            t.s.inner.lock().reads.get(),
            reads,
            "index reads under the lock"
        );
        assert_eq!(loads(), before + 1, "one stream woken");
        assert!(t.s.in_ram("s"), "woken: its copies were out of the segment");
        assert!(!t.s.in_ram("q"), "nothing of it copied: left out of RAM");
        let floor = t.log.drop_until(end).unwrap();
        t.s.trim(floor);
        let seqs = |stream: &str| -> Vec<u64> {
            let (got, _) = drain(&t.s, stream, Cursor::new(), 1 << 20);
            got.iter().map(|id| id.first_seq).collect()
        };
        assert_eq!(seqs("s"), [0], "and 2 once 1 is here");
        assert_eq!(seqs("q"), [2, 3, 4, 5], "q's oldest went with the segment");
        let kinds: Vec<&str> = xs.iter().map(|x| kind(t.s.reserve(x))).collect();
        assert_eq!(kinds, ["duplicate", "expired", "duplicate", "expired"]);
        assert_eq!(
            kind(t.s.reserve(&on("s", "w", 1))),
            "new",
            "never held: not gone"
        );
    }

    /// Why: after `VACATE_TRIES` failed passes the cap drops a segment unvacated
    /// (`Node::retain_segments`): a stream out of RAM then drops its log's whole range there,
    /// copies and all. The copies are held, acknowledged batches in a later segment: a cursor
    /// must still read them (the range is what went, not a floor past what is held).
    #[test]
    fn repair_s_inventory_leaves_dormant_streams_out_of_ram() {
        // Why: a peer that follows this node's log from its start (a replaced node's
        // repair) asks for the frontier of every log the log names, a page at a time, and each
        // page woke its streams: serving a full repair of 200,000 dormant streams brought them
        // all into RAM (790 to 950 MiB a peer, 400 steady). A dormant stream's frontier is in
        // its summary.
        let mut t = store_with(TINY);
        let names: Vec<String> = (0..20).map(|i| format!("s{i}")).collect();
        for seq in 0..3 {
            for n in &names {
                let x = on(n, "w", seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
        }
        // (another stream's batches past theirs: theirs are all in sealed segments)
        for seq in 0..40 {
            let x = on("z", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        let awake = t.s.inventory(0, 1 << 10, 1 << 10, |_, _| false).unwrap();
        let listed = |n: &String| awake.2.iter().any(|f| f.log.stream == *n && f.high == 3);
        assert!(names.iter().all(listed), "{awake:?}");
        t.s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(names.iter().all(|n| !t.s.in_ram(n)), "all dormant");
        let dormant = t.s.inventory(0, 1 << 10, 1 << 10, |_, _| false).unwrap();
        assert_eq!(dormant, awake, "the same page from their summaries");
        let woke: Vec<_> = names.iter().filter(|n| t.s.in_ram(n)).collect();
        assert!(woke.is_empty(), "woken by the inventory: {woke:?}");
    }

    #[test]
    fn an_inventory_page_costs_nothing_per_dead_copy() {
        // Why: a page reads each dormant log it names from its summary into an `Inner`
        // of its own (`asleep`), under the store's lock, and that took a copy of every dead
        // record's LSN (`Inner::dead`), which the cleaner's copies forward and replacements
        // add to: a copy a log. A replaced node's full repair asked page after page of a peer
        // whose cleaner had copied 200k streams forward, and the peer's runtime spent itself
        // copying under the lock: it answered no peer in time, not even a hello, for good.
        let page = |dead: u64| {
            let mut t = store_with(64 << 10);
            for seq in 0..dead {
                let x = on("r", "w", seq);
                t.s.reserve(&x);
                t.durable(&x);
                let y = Batch::encode(&x.id.log, seq, &[(seq, &[7u8; 100][..])]).unwrap();
                let y = Batch::parse(y).unwrap();
                let lsn = t.log.append(&[(Meta::default(), &y.bytes[..])]).unwrap();
                t.s.replace(&y, lsn);
            }
            let from = t.s.durable_len();
            for i in 0..64 {
                let x = on(&format!("s{i}"), "w", 0);
                t.s.reserve(&x);
                t.durable(&x);
            }
            // (another stream's batches past theirs: theirs are in a sealed segment)
            for seq in 0..400 {
                let x = on("z", "w", seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
            t.s.absorb();
            t.s.checkpoint().unwrap();
            t.s.evict(
                Dormancy {
                    idle_ms: 0,
                    budget: 0,
                },
                0,
            );
            let mut named = 0;
            let n = crate::allocs::of(|| {
                named =
                    t.s.inventory(from, 1 << 10, 1 << 10, |_, _| false)
                        .unwrap()
                        .2
                        .len();
            });
            assert_eq!(named, 65, "the 64 and the filler");
            n
        };
        let (none, many) = (page(0), page(5_000));
        assert!(
            many <= none + 64,
            "{many} allocations for the page with 5,000 dead copies, {none} with none"
        );
    }

    #[test]
    fn repair_s_fetches_leave_dormant_streams_out_of_ram() {
        // Why: a peer's full repair fetches every log it lacks (`Control::FetchLog`),
        // and each fetch applied the stream's retention and read its log by waking it: a node
        // serving a replaced peer held every stream it fetched in RAM (+250 MiB a peer, kept).
        // A dormant stream with nothing due is read from its summary and the index.
        let mut t = store_with(TINY);
        let names: Vec<String> = (0..20).map(|i| format!("s{i}")).collect();
        for seq in 0..3 {
            for n in &names {
                let x = on(n, "w", seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
        }
        for seq in 0..40 {
            let x = on("z", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        let fetch = |s: &Store, from| -> Vec<_> {
            let read = |n: &String| s.log_batches(&on(n, "w", 0).id.log, from, 1 << 20).unwrap();
            names.iter().map(read).collect()
        };
        let awake = (fetch(&t.s, 0), fetch(&t.s, 2));
        t.s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(names.iter().all(|n| !t.s.in_ram(n)), "all dormant");
        for n in &names {
            // (a fetch's `expire`: nothing is due, by its summary)
            assert_eq!(
                t.s.trim_stream(n, Some(1 << 30), Some(1 << 40), now_ms()),
                0
            );
            assert!(!t.s.due(n, 1 << 40, now_ms()));
        }
        assert_eq!((fetch(&t.s, 0), fetch(&t.s, 2)), awake, "the same batches");
        assert_eq!(awake.0[0].len(), 3);
        let woke: Vec<_> = names.iter().filter(|n| t.s.in_ram(n)).collect();
        assert!(woke.is_empty(), "woken by the fetches: {woke:?}");
        // (and one that is due still trims: woken for it)
        assert_eq!(t.s.trim_stream("s0", Some(0), None, now_ms()), 3);
        assert!(
            t.s.log_batches(&on("s0", "w", 0).id.log, 0, 1 << 20)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn repair_reads_a_dormant_stream_as_its_wake_would_after_segments_dropped() {
        // Why: a summary written before retention dropped segments is stale; repair's
        // reads of the stream out of RAM must answer as the woken stream does (`reconcile`),
        // not serve what went with the segments.
        let mut t = store_with(TINY);
        let names: Vec<String> = (0..6).map(|i| format!("s{i}")).collect();
        for seq in 0..6 {
            for n in &names {
                let x = on(n, "w", seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
        }
        for seq in 0..20 {
            let x = on("z", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        t.s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        let sealed = t.log.reader().sealed();
        t.s.trim(sealed[2].0);
        let reads = |s: &Store| {
            let log = |n: &String| on(n, "w", 0).id.log;
            let fetch = |n: &String| -> Vec<_> {
                (0..6)
                    .map(|f| s.log_batches(&log(n), f, 1 << 20).unwrap())
                    .collect()
            };
            let fetched: Vec<_> = names.iter().map(fetch).collect();
            (
                s.inventory(0, 1 << 10, 1 << 10, |_, _| false).unwrap(),
                fetched,
            )
        };
        let asleep = reads(&t.s);
        assert!(names.iter().all(|n| !t.s.in_ram(n)), "read out of RAM");
        for n in &names {
            t.s.frontiers(Some(n)); // woken
        }
        assert_eq!(asleep, reads(&t.s), "as woken");
    }

    #[test]
    fn copies_stay_readable_when_the_cap_drops_their_segment_unvacated() {
        let mut t = store_with(4096 + 1132);
        let xs: Vec<Batch> = (0..2)
            .flat_map(|q| [on("s", "w", q), on("q", "w", q)])
            .collect();
        for x in &xs {
            t.s.reserve(x);
            t.durable(x);
        }
        for seq in 2..6 {
            let x = on("q", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        let end = t.log.reader().sealed()[0].1;
        for k in &t.s.retained(&[0], &["s"], 0)["s"] {
            let r = t.log.reader().read(k.lsn).unwrap().unwrap();
            let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
            t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
        }
        for seq in 0..40 {
            let x = on("p", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        t.s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!t.s.in_ram("s"));
        t.s.db.set_failpoint(Some("summary:read"));
        assert!(t.s.vacate(&[0]).is_err());
        t.s.db.set_failpoint(None);
        let floor = t.log.drop_until(end).unwrap();
        t.s.trim(floor);
        let (got, _) = drain(&t.s, "s", Cursor::new(), 1 << 20);
        let got: Vec<u64> = got.iter().map(|id| id.first_seq).collect();
        assert_eq!(got, [0, 1], "the copies are read");
        let retry = kind(t.s.reserve(&on("s", "w", 0)));
        assert_eq!(retry, "duplicate");
    }

    #[test]
    fn a_copy_of_a_batch_retention_forgot_meanwhile_is_never_served() {
        // Why: what to copy is read before the copy is written; a batch its stream's retention
        // forgot in between must stay forgotten, not come back through its copy.
        let (mut t, xs) = four_in_a_segment();
        let keep = t.s.retained(&[0], ALL, 0);
        let one = xs[0].bytes.len() as u64;
        assert_eq!(t.s.trim_stream("s", Some(6 * one), None, 0), 2);
        for k in &keep["s"] {
            let r = t.log.reader().read(k.lsn).unwrap().unwrap();
            if !t.s.retains(k.lsn, &r.meta) {
                continue; // as Node::copy_forward: forgotten or replaced since picked
            }
            let lsn = t.log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
            t.s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
        }
        assert_eq!(t.s.totals().0, 6);
        assert_eq!(t.s.read("s", 0, 1000).unwrap().0.len(), 18);
        assert!(t.s.get(&xs[1].id).is_none());
        assert!(t.s.get(&xs[2].id).is_some());
    }

    #[test]
    fn a_cursor_read_takes_a_log_whose_next_batch_was_copied_forward_by_sequence() {
        // Why: a copy forward puts a log's oldest batches after its later ones in this node's
        // order. Meeting a later one first, a read takes the log from its next batch by
        // sequence (as far as `max_bytes` goes), so neither the copy nor a stuck log elsewhere
        // in the stream (G, behind a gap) keeps it from being read.
        let (mut t, mut lens) = (store_with(TINY), vec![]);
        for x in [
            on("s", "L", 0),
            on("t", "x", 0),
            on("s", "G", 1),
            on("s", "M", 0),
        ]
        .into_iter()
        .chain((1..4).map(|i| on("s", "L", i)))
        {
            t.s.reserve(&x);
            t.durable(&x);
            lens.push(x.bytes.len());
        }
        assert!(lens.iter().all(|&l| l == lens[0]));
        assert_eq!(t.log.reader().sealed()[0], (0, 2), "L/0 and t/x/0");
        assert_eq!(clean(&mut t, 1, &["s"], false), 1);
        let ids = |max| {
            let (bs, _) = t.s.read_cursor("s", &Cursor::new(), max).unwrap();
            bs.into_iter()
                .map(|b| {
                    let id = Batch::parse(b).unwrap().id;
                    (id.log.writer, id.first_seq)
                })
                .collect::<Vec<_>>()
        };
        let all = [("M", 0), ("L", 0), ("L", 1), ("L", 2), ("L", 3)];
        let all: Vec<(String, u64)> = all.iter().map(|&(w, s)| (w.into(), s)).collect();
        assert_eq!(ids(1 << 20), all, "everything in order, in one read");
        // a batch reserved, not yet durable, is not taken
        assert!(matches!(t.s.reserve(&on("s", "L", 4)), Reserve::New));
        let (_, c) = t.s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap();
        assert_eq!(c[&w("s", "L")], 4);
        assert!(
            !c.contains_key(&w("s", "G")),
            "G, behind its gap, is where it was"
        );
        assert_eq!(ids(2 * lens[0]), all[..2], "only what fits");
        let (got, _) = drain(&t.s, "s", Cursor::new(), 2 * lens[0]);
        assert_eq!(got.len(), 5, "and the rest after");
    }

    #[test]
    fn retention_at_a_segment_boundary_and_a_feed_of_every_stream_leave_dormant_streams_on_disk() {
        // Why: the node's retention drops whole segments, and a node holds millions of dormant
        // streams: neither that nor a feed of every stream may load each one from disk.
        let mut t = store_with(TINY);
        for seq in 0..4 {
            for name in ["s", "t", "u"] {
                let x = on(name, "w", seq);
                t.s.reserve(&x);
                t.durable(&x);
            }
        }
        // another stream's batches seal the segments theirs are in
        for seq in 0..6 {
            let x = on("f", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        let none = Dormancy {
            idle_ms: 0,
            budget: 0,
        };
        t.s.evict(none, 10);
        t.s.evict(none, 20);
        let h = t.s.hot_stats();
        assert_eq!(h.dormant, 3, "{h:?}");
        // the first segment starts at the floor: no summary is stale
        let f = t.s.frontiers(None);
        assert!(f.iter().any(|f| f.log.stream == "s"), "{f:?}");
        assert_eq!(
            t.s.hot_stats().loads,
            0,
            "a feed of every stream: none loaded"
        );
        let sealed = t.log.reader().sealed();
        t.s.trim(sealed[1].0);
        assert_eq!(
            t.s.hot_stats().loads,
            0,
            "a whole segment: no stream loaded"
        );
    }

    #[test]
    fn a_checkpoint_with_nothing_changed_writes_nothing() {
        // Why: every node checkpoints at every retention pass (10 s); an idle node must not pay
        // a database commit and an fsync for each.
        let mut t = store_with(1 << 20);
        let x = on("s", "w", 0);
        t.s.reserve(&x);
        t.durable(&x);
        t.s.checkpoint().unwrap();
        t.s.set_failpoint(Some("summary:before_commit"));
        t.s.checkpoint().expect("nothing to write: no commit");
        // and after a reopen, the same
        let s = reopen(&t);
        s.checkpoint().expect("as the database holds it");
        let x = on("s", "w", 1);
        t.s.reserve(&x);
        t.durable(&x);
        assert!(
            t.s.checkpoint().is_err(),
            "a change is written (and fails here)"
        );
    }

    #[test]
    fn a_checkpoint_keeps_the_batches_in_ram_as_runs_of_lsns() {
        // Why: the checkpoint is rewritten at every pass: one entry per run, not per batch.
        let mut t = store_with(1 << 20);
        for seq in 0..3 {
            let x = on("s", "w", seq);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.checkpoint().unwrap();
        let cp = t.s.db.checkpoint().unwrap().expect("written");
        assert_eq!(cp.ram.len(), 1, "{:?}", cp.ram);
        let a = cp.ram[0].0;
        assert_eq!(cp.ram[0].1 - a, 3);
        // a batch between them forgotten: two runs, not one over it
        for x in [on("u", "w", 0), on("s", "w", 3)] {
            t.s.reserve(&x);
            t.durable(&x);
        }
        assert!(t.s.trim_stream("u", Some(0), None, 0) > 0);
        t.s.checkpoint().unwrap();
        let cp = t.s.db.checkpoint().unwrap().expect("written");
        assert_eq!(cp.ram, [(a, a + 3), (a + 4, a + 5)]);
    }

    #[test]
    fn the_budget_counts_each_stream_s_logs_and_a_stream_loaded_by_a_use_is_used_now() {
        // Why: the budget is what bounds RAM; a stream of two logs costs more than one of one,
        // and the streams used longest ago go first until the rest fit. A stream a use loads
        // back from disk counts as used then, or the next pass puts it straight out again.
        let mut t = store_with(TINY);
        for x in [
            on("a", "w", 0),
            on("b", "w", 0),
            on("b", "x", 0),
            on("c", "w", 0),
        ] {
            t.s.reserve(&x);
            t.durable(&x);
        }
        for seq in 0..6 {
            let x = on("f", "w", seq); // seals the segments of a, b and c
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        let keep = Dormancy {
            idle_ms: u64::MAX,
            budget: usize::MAX,
        };
        for (now, name) in [(10, "a"), (20, "b"), (30, "c")] {
            t.s.evict(keep, now);
            assert!(t.s.get(&on(name, "w", 0).id).is_some());
        }
        let hot = |t: &T| {
            let mut v: Vec<String> = t.s.inner.lock().streams.keys().cloned().collect();
            v.sort();
            v
        };
        // a, c and f cost 1536 each, b (two logs) 2048: 6656; 4400 holds c and f only
        let budget = Dormancy {
            idle_ms: u64::MAX,
            budget: 4400,
        };
        assert_eq!(t.s.evict(budget, 40), 2, "a, then b");
        assert_eq!(hot(&t), ["c", "f"]);
        // a, loaded back by a read at 50, stays; c, used at 30, goes
        t.s.evict(keep, 50);
        assert!(t.s.get(&on("a", "w", 0).id).is_some());
        let idle = Dormancy {
            idle_ms: 20,
            budget: usize::MAX,
        };
        t.s.evict(idle, 60);
        assert_eq!(hot(&t), ["a", "f"]);
    }

    #[test]
    fn past_the_budget_only_as_many_streams_used_at_once_leave_as_it_needs() {
        // Why: every stream used between two passes carries the same use time. Past the budget,
        // putting all of them out would empty RAM of the streams in use and load them straight
        // back; only enough to fit go, and those left keep their logs in RAM.
        let mut t = store_with(TINY);
        let names = ["a", "b", "c", "d"];
        for name in names {
            let x = on(name, "w", 0);
            t.s.reserve(&x);
            t.durable(&x);
        }
        for seq in 0..6 {
            let x = on("f", "w", seq); // seals the segments of a to d
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        // a to d and f cost 1536 each: 7680; 5000 holds three
        let budget = Dormancy {
            idle_ms: u64::MAX,
            budget: 5000,
        };
        assert_eq!(t.s.evict(budget, 10), 2);
        let hot: Vec<String> = t.s.inner.lock().streams.keys().cloned().collect();
        assert_eq!(hot.len(), 3, "{hot:?}");
        assert!(hot.iter().any(|n| n == "f"));
        let loads = t.s.hot_stats().loads;
        for name in &hot {
            assert!(t.s.get(&on(name, "w", 0).id).is_some());
        }
        assert_eq!(
            t.s.hot_stats().loads,
            loads,
            "those left are in RAM, logs too"
        );
        for name in names {
            assert!(t.s.get(&on(name, "w", 0).id).is_some(), "{name} reads back");
        }
        assert_eq!(
            t.s.hot_stats().loads,
            loads + 2,
            "the two that left load back"
        );
    }

    #[test]
    fn idle_streams_leave_ram_and_past_its_budget_the_least_recently_used_go_first() {
        // Why: the idle time keeps a stream in use in RAM, and the budget bounds RAM whatever
        // the idle time: past it the streams used longest ago leave first.
        let mut t = store_with(TINY);
        for name in ["s", "t", "u"] {
            let x = on(name, "w", 0);
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        let hot = |t: &T| {
            let mut v: Vec<String> = t.s.inner.lock().streams.keys().cloned().collect();
            v.sort();
            v
        };
        let keep = Dormancy {
            idle_ms: u64::MAX,
            budget: usize::MAX,
        };
        // used at 10, 20 and 30 (a use marks a stream with the last pass's clock)
        for (now, name) in [(10, "s"), (20, "t"), (30, "u")] {
            assert_eq!(t.s.evict(keep, now), 0);
            t.s.cursor_at(name, 0);
        }
        assert_eq!(
            t.s.evict(keep, 30),
            0,
            "within their idle time and the budget"
        );
        // idle for exactly 20 at 30: s goes, t (10) stays
        let idle = Dormancy {
            idle_ms: 20,
            budget: usize::MAX,
        };
        assert_eq!(t.s.evict(idle, 30), 1);
        assert_eq!(hot(&t), ["t", "u"]);
        assert_eq!(t.s.hot_stats().evictions, 1);
        // a budget for one stream: the older of t and u goes
        let one = {
            let g = t.s.inner.lock();
            cost(&g.streams["u"])
        };
        assert_eq!(one, 1536, "a stream of one log");
        let tight = Dormancy {
            idle_ms: u64::MAX,
            budget: one,
        };
        assert_eq!(t.s.evict(tight, 30), 1);
        assert_eq!(hot(&t), ["u"]);
        assert_eq!(t.s.evict(tight, 30), 0, "within the budget now");
        // a stream changed since its checkpoint stays until the next one has it
        for x in [on("u", "w", 1), on("f", "w", 0), on("f", "w", 1)] {
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb(); // u's segment is sealed now, f's batch the active one's
        let none = Dormancy {
            idle_ms: 0,
            budget: 0,
        };
        assert_eq!(
            t.s.evict(none, 40),
            0,
            "changed: not out before it is written"
        );
        t.s.checkpoint().unwrap();
        assert_eq!(t.s.evict(none, 40), 1);
        let h = t.s.hot_stats();
        assert_eq!((h.hot, h.evictions), (1, 3), "f has a batch in RAM");
        // and all of them answer from their summaries
        for name in ["s", "t", "u"] {
            assert!(t.s.get(&on(name, "w", 0).id).is_some(), "{name}");
        }
        assert_eq!(t.s.hot_stats().loads, 3);
        // a stream woken by a use, and a new one, are used now (the last pass's clock): within
        // their idle time
        let idle = Dormancy {
            idle_ms: 20,
            budget: usize::MAX,
        };
        t.s.evict(idle, 50);
        t.s.cursor_at("s", 0);
        for x in [on("v", "w", 0), on("f", "w", 2), on("f", "w", 3)] {
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        t.s.checkpoint().unwrap();
        let has = |t: &T, n: &str| hot(t).contains(&n.to_string());
        t.s.evict(idle, 69);
        t.s.evict(idle, 70);
        assert!(has(&t, "s") && has(&t, "v"), "used at 50, now 69");
        assert!(!has(&t, "t"), "used at 40");
        t.s.evict(idle, 71);
        assert!(!has(&t, "s") && !has(&t, "v"), "idle for 20 at 70");
    }

    #[test]
    fn a_peer_is_followed_again_from_the_first_open_after_the_boot_it_followed() {
        // Why: a peer under write caching can lose its unsynced tail in a crash and log other
        // records at those LSNs; after two crashes the boot in between did too
        // (the Inventory model in crates/models/src/mesh_a.rs, `MC_inventory_lastboot`). Following on would skip them.
        let boots = [(3, 0), (5, 400), (7, 100), (9, 300)];
        assert_eq!(rejoin(500, 9, &boots), 500, "this boot: on from 500");
        assert_eq!(rejoin(500, 7, &boots), 300, "back to this boot's open");
        assert_eq!(rejoin(500, 5, &boots), 100, "back to the lowest open since");
        assert_eq!(rejoin(50, 5, &boots), 50, "below it nothing changed");
        assert_eq!(
            rejoin(500, 11, &boots),
            0,
            "a boot it does not know: from the start"
        );
        let t = store();
        for i in 0..70 {
            t.s.boot(i, 10 * i);
        }
        assert_eq!(t.s.rejoin(1000, 69), 1000);
        assert_eq!(t.s.rejoin(1000, 10), 110, "the boots after it");
        assert_eq!(
            t.s.rejoin(1000, 5),
            0,
            "older than the boots kept: from the start"
        );
        let back = reopen(&t);
        assert_eq!(back.rejoin(1000, 10), 110, "kept with the checkpoint");
    }

    #[test]
    fn no_stream_leaves_ram_while_a_checkpoint_of_it_is_in_flight() {
        // Why: a checkpoint is taken under the lock and written without it; a stream it took
        // counts as written already. Out of RAM before the write, it would wake from its older
        // summary; and a write that fails must leave it changed (the Dormant model in crates/models/src/store.rs).
        let mut t = store_with(TINY);
        for x in [on("s", "w", 0), on("f", "w", 0), on("f", "w", 1)] {
            t.s.reserve(&x);
            t.durable(&x);
        }
        t.s.absorb();
        let all = Dormancy {
            idle_ms: 0,
            budget: 0,
        };
        let p = t.s.begin_checkpoint();
        assert_eq!(t.s.evict(all, 1), 0, "in flight");
        assert!(
            t.s.end_checkpoint(p, Err(anyhow::anyhow!("sync failed")))
                .is_err()
        );
        assert_eq!(t.s.evict(all, 1), 0, "not written: changed still");
        let p = t.s.begin_checkpoint();
        t.s.end_checkpoint(p, Ok(())).unwrap();
        assert_eq!(t.s.evict(all, 1), 1, "s is on disk now");
        assert!(t.s.get(&on("s", "w", 0).id).is_some());
    }

    mod dormant {
        macro_rules! dormant {
            ($($t:ident),* $(,)?) => {$(
                #[test]
                fn $t() {
                    super::COLD.set(true);
                    super::DOZE.set(true);
                    super::$t();
                }
            )*};
        }
        dormant!(
            a_replacing_record_takes_a_conflicting_batchs_place_at_load,
            a_replacement_takes_the_batchs_place_and_the_feed_steps_over_it,
            a_batch_rewritten_before_its_write_counts_the_bytes_it_logged,
            trimming_past_a_gap_moves_the_frontier_over_what_follows,
            duplicate_and_conflict,
            a_duplicate_of_a_pending_batch_learns_how_it_ends,
            frontier_gaps,
            read_orders_by_event_time_with_deterministic_ties,
            failed_reservation_is_released,
            trim_forgets_old_batches_but_keeps_frontiers_and_refuses_reingest,
            tail_never_skips_a_batch_marked_durable_out_of_lsn_order,
            a_live_feed_joins_each_log_after_its_run_below_the_start,
            load_rebuilds_from_the_log,
            load_keeps_a_batch_logged_twice_once_and_refuses_conflicting_ones,
            trim_keeps_totals_and_the_boundary_batch_exact,
            has_needs_a_durable_copy_with_the_same_checksum,
            tail_stops_near_max_bytes_and_frontiers_filter_by_stream,
            a_stream_trims_to_its_own_byte_budget_and_leaves_others_alone,
            a_stream_trims_batches_older_than_its_age_limit,
            a_cursor_reads_every_batch_once_in_writer_order_in_small_steps,
            a_cursor_from_one_node_resumes_exactly_on_another,
            a_writers_batch_waits_until_its_predecessor_is_here,
            the_end_is_past_the_last_durable_batch_of_every_log_not_a_reserved_one,
            a_cursor_can_start_at_the_end_or_at_a_time,
            a_logs_batches_from_a_sequence_serve_repair_and_frontiers_track_gaps,
            a_cursor_read_stops_at_about_max_bytes,
            a_cursor_inside_a_batch_still_gets_that_batch,
            a_writer_idle_at_its_cursor_does_not_stall_the_others,
            a_batch_exactly_its_streams_age_limit_old_is_kept,
            a_logs_batches_start_at_the_batch_holding_the_sequence,
            a_writer_log_that_holds_nothing_leaves_ram_and_keeps_its_frontier,
        );
    }

    mod cold {
        macro_rules! cold {
            ($($t:ident),* $(,)?) => {$(
                #[test]
                fn $t() {
                    super::COLD.set(true);
                    super::$t();
                }
            )*};
        }
        cold!(
            a_replacing_record_takes_a_conflicting_batchs_place_at_load,
            a_replacement_takes_the_batchs_place_and_the_feed_steps_over_it,
            a_batch_rewritten_before_its_write_counts_the_bytes_it_logged,
            trimming_past_a_gap_moves_the_frontier_over_what_follows,
            duplicate_and_conflict,
            a_duplicate_of_a_pending_batch_learns_how_it_ends,
            frontier_gaps,
            read_orders_by_event_time_with_deterministic_ties,
            failed_reservation_is_released,
            trim_forgets_old_batches_but_keeps_frontiers_and_refuses_reingest,
            tail_never_skips_a_batch_marked_durable_out_of_lsn_order,
            a_live_feed_joins_each_log_after_its_run_below_the_start,
            load_rebuilds_from_the_log,
            load_keeps_a_batch_logged_twice_once_and_refuses_conflicting_ones,
            trim_keeps_totals_and_the_boundary_batch_exact,
            has_needs_a_durable_copy_with_the_same_checksum,
            tail_stops_near_max_bytes_and_frontiers_filter_by_stream,
            a_stream_trims_to_its_own_byte_budget_and_leaves_others_alone,
            a_stream_trims_batches_older_than_its_age_limit,
            a_cursor_reads_every_batch_once_in_writer_order_in_small_steps,
            a_cursor_from_one_node_resumes_exactly_on_another,
            a_writers_batch_waits_until_its_predecessor_is_here,
            the_end_is_past_the_last_durable_batch_of_every_log_not_a_reserved_one,
            a_cursor_can_start_at_the_end_or_at_a_time,
            a_logs_batches_from_a_sequence_serve_repair_and_frontiers_track_gaps,
            a_cursor_read_stops_at_about_max_bytes,
            a_cursor_inside_a_batch_still_gets_that_batch,
            a_writer_idle_at_its_cursor_does_not_stall_the_others,
            a_batch_exactly_its_streams_age_limit_old_is_kept,
            a_logs_batches_start_at_the_batch_holding_the_sequence,
            a_writer_log_that_holds_nothing_leaves_ram_and_keeps_its_frontier,
        );
    }

    /// The fence a reader's fold goes by (the CursorBound model in crates/models/src/cursor.rs, Fence).
    mod model_fence {
        use super::*;
        use proptest::prelude::*;

        /// Why: the node's own writer (`node-{id}`, of `__positions` and `__floors`) takes its
        /// epoch from the clock at each start; a clock stepped back across a restart gives it
        /// an older one than the last, and fenced, its commits and floors were refused.
        #[test]
        fn the_node_s_own_streams_are_not_fenced() {
            let mut t = store();
            let own = |epoch| {
                let log = LogId {
                    stream: "__positions".into(),
                    writer: "node-0".into(),
                    epoch,
                };
                Batch::parse(Batch::encode(&log, 0, &[(0, b"x")]).unwrap()).unwrap()
            };
            assert_eq!(kind(t.s.reserve_fenced(&own(5))), "new");
            t.durable(&own(5));
            assert_eq!(kind(t.s.reserve_fenced(&own(4))), "new");
        }

        /// Why: a fold (the CursorBound model in crates/models/src/cursor.rs, From) says a writer's epochs below it are
        /// read to their end: a read skips them, and only them. A later epoch at an ordinary
        /// position, another writer, or the same writer's fold in another stream says nothing
        /// of them, and they are read from their start.
        #[test]
        fn a_read_skips_only_the_epochs_a_fold_of_their_writer_covers() {
            let mut t = store();
            let logs = [("w", 1), ("w", 2), ("w", 3), ("x", 1)];
            for (w, e) in logs {
                let x = b(w, e, 0, &[(0, b"x")]);
                assert_eq!(kind(t.s.reserve(&x)), "new");
                t.durable(&x);
            }
            let l = |stream: &str, writer: &str, epoch| LogId {
                stream: stream.into(),
                writer: writer.into(),
                epoch,
            };
            let read = |c: &[(LogId, u64)]| -> Vec<(String, u64)> {
                let (got, _) =
                    t.s.read_cursor("s", &c.iter().cloned().collect(), 1 << 20)
                        .unwrap();
                let mut ids: Vec<(String, u64)> = (got.into_iter())
                    .map(|b| Batch::parse(b).unwrap().id.log)
                    .map(|l| (l.writer, l.epoch))
                    .collect();
                ids.sort();
                ids
            };
            let all: Vec<(String, u64)> = logs.iter().map(|&(w, e)| (w.into(), e)).collect();
            let without = |gone: &[(&str, u64)]| -> Vec<(String, u64)> {
                (all.iter())
                    .filter(|x| !gone.iter().any(|g| (g.0, g.1) == (&x.0[..], x.1)))
                    .cloned()
                    .collect()
            };
            assert_eq!(
                read(&[(l("s", "w", 2), FOLDED)]),
                without(&[("w", 1), ("w", 2)])
            );
            assert_eq!(
                read(&[(l("s", "w", 3), 0)]),
                all,
                "no fold: read from their start"
            );
            assert_eq!(
                read(&[(l("t", "w", 9), FOLDED)]),
                all,
                "another stream's fold"
            );
            assert_eq!(read(&[(l("s", "x", 1), FOLDED)]), without(&[("x", 1)]));
        }

        /// Why: the fence of an epoch may be a newer one retired to its record on disk. A
        /// record that cannot be read says nothing: taking the batch would let a folded epoch
        /// grow, and refusing it as closed is final, so the outcome is unknown and retried.
        #[test]
        fn an_unreadable_record_of_a_newer_epoch_is_no_answer() {
            let mut t = store();
            let (newer, older) = (b("w", 2, 0, &[(0, b"x")]), b("w", 1, 0, &[(0, b"x")]));
            assert_eq!(kind(t.s.reserve(&newer)), "new");
            t.durable(&newer);
            t.s.trim(t.s.durable_len());
            t.s.checkpoint().unwrap(); // epoch 2 retired, its stream awake
            // (repair's copy: the older epoch in RAM, its writer's fence not looked up)
            assert_eq!(kind(t.s.reserve(&older)), "new");
            t.durable(&older);
            let retry = b("w", 1, 1, &[(1, b"y")]);
            t.s.db.set_failpoint(Some("summary:read"));
            let r = t.s.reserve_fenced(&retry);
            assert!(
                matches!(&r, Reserve::Error(e) if e.contains("epochs")),
                "{}",
                kind(r)
            );
            t.s.db.set_failpoint(None);
            assert_eq!(kind(t.s.reserve_fenced(&retry)), "closed");
        }

        /// Why: a deployment that names each producer after its pod, so every rollout adds writer
        /// logs to a stream, and each new writer's first batch looks up its epochs (the fence).
        /// A lookup that walked the stream's every log made an append cost linear in them
        /// (300,000 writers took hours). It looks at the writer's own logs only.
        #[test]
        fn a_writer_s_fence_looks_at_its_own_logs_only() {
            let mut t = store();
            let n = 2000;
            for i in 0..n {
                let x = b(&format!("w{i}"), 1, 0, &[(0, b"x")]);
                assert_eq!(kind(t.s.reserve_fenced(&x)), "new");
                t.durable(&x);
            }
            // (a new writer has no log yet: its lookup sees none)
            let visits = t.s.inner.lock().newest_visits.get();
            assert_eq!(visits, 0, "logs looked at for {n} writers' first batches");
            // a restart forgets the lookups: the next of a writer sees its one log
            t.s = reopen(&t);
            let x = b("w7", 2, 0, &[(0, b"x")]);
            assert_eq!(kind(t.s.reserve_fenced(&x)), "new");
            assert_eq!(t.s.inner.lock().newest_visits.get(), 1);
        }

        /// Why: the fence is a later epoch held durable. One only reserved may yet fail, and
        /// a reader cannot have folded it: the older epoch still takes batches.
        #[test]
        fn a_later_epoch_only_reserved_fences_nothing() {
            let t = store();
            let later = b("w", 2, 0, &[(0, b"x")]);
            assert_eq!(kind(t.s.reserve(&later)), "new");
            let older = b("w", 1, 0, &[(0, b"x")]);
            assert_eq!(kind(t.s.reserve_fenced(&older)), "new");
        }

        #[derive(Clone, Debug)]
        enum Op {
            /// A new batch of this epoch of writer "w", made durable.
            Durable(u64),
            /// One of writer "x", or "w0" (beside "w" in order), copied by repair: no fence of "w".
            Other(bool, u64),
            /// Retention takes every batch, and a checkpoint retires the logs.
            Trim,
            Doze,
            Reopen,
            /// The stream deleted below the next epoch above the newest.
            Delete,
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(32))]
            /// Why: a reader folds an epoch it has read to its end only because no node takes
            /// a new batch of it once the node holds a later epoch of its writer durable. The
            /// fence must hold with that epoch in RAM, retired, its stream dormant or the node
            /// restarted, never close the newest epoch, nor refuse what repair copies, and
            /// `ends` must say the epoch it fences below.
            #[test]
            fn an_epoch_below_the_newest_durable_one_of_its_writer_takes_no_batch(
                ops in prop::collection::vec(prop_oneof![
                    4 => (1u64..5).prop_map(Op::Durable),
                    2 => (any::<bool>(), 1u64..8).prop_map(|(x, e)| Op::Other(x, e)),
                    1 => Just(Op::Trim),
                    1 => Just(Op::Doze),
                    1 => Just(Op::Reopen),
                    1 => Just(Op::Delete),
                ], 1..16),
            ) {
                let mut t = store();
                let (mut newest, mut next) = (0u64, std::collections::BTreeMap::new());
                let mut floor = 0;
                // (per other writer: its next sequence, and the epochs it holds)
                let mut other = std::collections::BTreeMap::<&str, (u64, BTreeSet<u64>)>::new();
                for op in ops {
                    match op {
                        Op::Other(x, e) => {
                            let w = if x { "x" } else { "w0" };
                            let (seq, epochs) = other.entry(w).or_default();
                            let y = b(w, e, *seq, &[(*seq, b"y")]);
                            if e < floor {
                                prop_assert_eq!(kind(t.s.reserve(&y)), "expired");
                            } else {
                                prop_assert_eq!(kind(t.s.reserve(&y)), "new");
                                t.durable(&y);
                                *seq += 1;
                                epochs.insert(e);
                            }
                        }
                        Op::Durable(e) if e < floor => {
                            let x = b("w", e, 0, &[(0, b"x")]);
                            prop_assert_eq!(kind(t.s.reserve_fenced(&x)), "expired");
                        }
                        Op::Durable(e) => {
                            let seq: u64 = *next.get(&e).unwrap_or(&0);
                            let x = b("w", e, seq, &[(seq, b"x")]);
                            if e < newest {
                                prop_assert_eq!(kind(t.s.reserve_fenced(&x)), "closed");
                            }
                            prop_assert_eq!(kind(t.s.reserve(&x)), "new", "repair is not fenced");
                            // (Pending: a reserved batch may be acknowledged after a fold)
                            let ends = t.s.ends("s").unwrap().0;
                            prop_assert_eq!(ends.get(&x.id.log).map(|e| e.1), Some(seq + 1));
                            t.durable(&x);
                            // (NoFencedCopy: once a newer epoch is here, a retry is no copy)
                            let held = if e < newest { "closed" } else { "duplicate" };
                            prop_assert_eq!(kind(t.s.reserve_fenced(&x)), held);
                            next.insert(e, seq + 1);
                            newest = newest.max(e);
                        }
                        Op::Trim => {
                            t.s.trim(t.s.durable_len());
                            t.s.checkpoint().unwrap();
                            // (TrimDone: nothing is left of any log, retired or not)
                            for (l, (trimmed, end)) in t.s.ends("s").unwrap().0 {
                                prop_assert_eq!(trimmed, end, "{:?}", l);
                            }
                        }
                        Op::Doze => {
                            t.s.checkpoint().unwrap();
                            t.s.evict(Dormancy { idle_ms: 0, budget: 0 }, now_ms());
                        }
                        Op::Reopen => t.s = reopen(&t),
                        // a new incarnation of the name: the deleted one's epochs fence nothing
                        Op::Delete => {
                            floor = floor.max(newest + 1);
                            t.s.set_floor("s", floor);
                            (newest, next) = (0, Default::default());
                            for (_, epochs) in other.values_mut() {
                                epochs.retain(|&e| e >= floor);
                            }
                        }
                    }
                    let (_, fences) = t.s.ends("s").unwrap();
                    prop_assert_eq!(fences.get("w").copied().unwrap_or(0), newest);
                    for (w, (_, epochs)) in &other {
                        let top = epochs.last().copied().unwrap_or(0);
                        prop_assert_eq!(fences.get(*w).copied().unwrap_or(0), top, "{}", w);
                    }
                }
            }
        }
    }
}

/// Model-based test: random reserves (retries, overlaps, conflicting contents), durable marks
/// and failures against a reference model of the per-node rules the Replication model in crates/models/src/mesh_a.rs
/// assumes (identity, overlap = conflict, durable-only visibility) and of frontier arithmetic.
#[cfg(test)]
mod props_rejoin {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: a follower of a peer's log must not skip a record the peer logged at an LSN a
        /// crash freed (the Inventory model in crates/models/src/mesh_a.rs): it goes back no later than where the log ended
        /// at every open since the boot it followed, and never past where it was.
        #[test]
        fn a_follower_goes_back_to_the_lowest_open_since_its_boot(
            from in 0u64..1000,
            boots in prop::collection::vec((0u64..6, 0u64..1000), 0..8),
            theirs in 0u64..7,
        ) {
            let got = rejoin(from, theirs, &boots);
            match boots.iter().rposition(|b| b.0 == theirs) {
                None => prop_assert_eq!(got, 0, "unknown: from the start"),
                Some(i) => {
                    prop_assert!(got <= from);
                    for b in &boots[i + 1..] {
                        prop_assert!(got <= b.1, "past the open of a boot since");
                    }
                    let low = boots[i + 1..].iter().map(|b| b.1).min();
                    prop_assert_eq!(got, low.map_or(from, |l| l.min(from)), "no further back");
                }
            }
        }
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::proto::{batch_crc, encode_log_key};
    use icecore_storage::record::Meta;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    #[derive(Clone, Debug)]
    enum Op {
        /// first_seq, count, content variant
        Reserve(u64, u32, u8),
        Durable(prop::sample::Index),
        Fail(prop::sample::Index),
        /// A checkpoint, then every stream that can leave RAM leaves it.
        Doze,
        /// A checkpoint only.
        Checkpoint,
        /// A crash and a restart: back to the last checkpoint, the log past it replayed; what
        /// was only reserved is gone.
        Crash,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                3 => (0u64..8, 1u32..4, 0u8..2).prop_map(|(s, n, v)| Op::Reserve(s, n, v)),
                2 => any::<prop::sample::Index>().prop_map(Op::Durable),
                1 => any::<prop::sample::Index>().prop_map(Op::Fail),
                1 => Just(Op::Doze),
                1 => Just(Op::Checkpoint),
                1 => Just(Op::Crash),
            ],
            1..30,
        )
    }

    /// The reference: first_seq -> (end, variant, count, durable).
    type Ref = BTreeMap<u64, (u64, u8, u32, bool)>;

    /// What a retry that found its batch pending or durable (`Reserve::Duplicate`) must be
    /// told (`LocalNode::store_unexpired` acks it as stored only on `Durable`, and tries
    /// again on `Failed` or a closed channel).
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Told {
        Pending,
        Durable,
        Failed,
        /// The store went (a crash) with the write pending: no outcome, the channel closed.
        Closed,
    }

    fn batch(seq: u64, n: u32, v: u8) -> Batch {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let p = [v];
        let evs: Vec<(u64, &[u8])> = (0..n).map(|_| (0, &p[..])).collect();
        Batch::parse(Batch::encode(&log, seq, &evs).unwrap()).unwrap()
    }

    proptest! {
        // each case opens a log: 64 cases of up to 30 operations
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn the_store_follows_the_identity_rules_and_frontier_arithmetic(small: bool, ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let mut c = icecore_storage::Config::new(dir.path());
            // tiny segments seal every few batches: absorbed, then out of RAM when dozing
            c.segment_size = if small { 4096 + 200 } else { 1 << 20 };
            let mut log = icecore_storage::Log::open(c).unwrap();
            let mut s = Store::load(log.reader()).unwrap();
            let mut r = Ref::new();
            let mut pending: Vec<Batch> = vec![];
            // each duplicate's receiver, the first_seq it waits on, and what it must be told
            let mut waiters: Vec<(watch::Receiver<State>, u64, Told)> = vec![];
            for op in ops {
                match op {
                    Op::Reserve(seq, n, v) => {
                        let b = batch(seq, n, v);
                        let end = seq + n as u64;
                        let overlap = r.iter().find(|&(&f, &(e, ..))| f < end && seq < e);
                        let want = match overlap {
                            None => "new",
                            Some((&f, &(_, rv, rn, _))) if f == seq && rv == v && rn == n => "dup",
                            Some(_) => "conflict",
                        };
                        let got = match s.reserve(&b) {
                            Reserve::New => "new",
                            Reserve::Duplicate(rx) => {
                                let durable = r.get(&seq).is_some_and(|x| x.3);
                                waiters.push((rx, seq, if durable { Told::Durable } else { Told::Pending }));
                                "dup"
                            }
                            Reserve::Conflict(_) => "conflict",
                            Reserve::Closed(_) => "closed",
                            Reserve::Expired => "expired",
                            Reserve::Error(_) => "error",
                        };
                        prop_assert_eq!(got, want, "reserve {}..{} variant {}", seq, end, v);
                        if want == "new" {
                            r.insert(seq, (end, v, n, false));
                            pending.push(b);
                        }
                    }
                    Op::Durable(i) if !pending.is_empty() => {
                        let b = pending.remove(i.index(pending.len()));
                        let m = Meta {
                            key: encode_log_key(&b.id.log),
                            first_seq: b.id.first_seq,
                            count: b.count,
                            tag: batch_crc(&b.bytes),
                            time_ms: 0,
                            accept_ms: 0,
                        };
                        let lsn = log.append(&[(m, &b.bytes[..])]).unwrap();
                        s.mark_durable(&b, lsn);
                        r.get_mut(&b.id.first_seq).unwrap().3 = true;
                        settle(&mut waiters, b.id.first_seq, Told::Durable);
                    }
                    Op::Fail(i) if !pending.is_empty() => {
                        let b = pending.remove(i.index(pending.len()));
                        s.mark_failed(&b.id);
                        r.remove(&b.id.first_seq);
                        settle(&mut waiters, b.id.first_seq, Told::Failed);
                    }
                    Op::Doze => {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                    }
                    Op::Checkpoint => s.checkpoint().unwrap(),
                    Op::Crash => {
                        let db = s.db.share();
                        drop(s);
                        s = Store::open(log.reader(), db).unwrap();
                        for b in pending.drain(..) {
                            r.remove(&b.id.first_seq);
                            settle(&mut waiters, b.id.first_seq, Told::Closed);
                        }
                    }
                    _ => {}
                }
                // frontiers: the durable prefix from 0, and one past the highest durable sequence
                let mut contiguous = 0;
                while let Some(&(e, .., true)) = r.get(&contiguous) {
                    contiguous = e;
                }
                let high = r.values().filter(|x| x.3).map(|x| x.0).max().unwrap_or(0).max(contiguous);
                let f = s.frontiers(None);
                if high == 0 {
                    prop_assert!(f.is_empty());
                } else {
                    prop_assert_eq!((f[0].contiguous, f[0].high), (contiguous, high));
                }
                // durable-only visibility: exactly the durable batches are served
                let durable = r.values().filter(|x| x.3).count();
                prop_assert_eq!(s.totals().0 as usize, durable);
                // every retry waiting on a batch hears how its write ended, and only that
                for (rx, seq, want) in &waiters {
                    let got = match (*rx.borrow(), rx.has_changed()) {
                        (State::Pending, Err(_)) => Told::Closed,
                        (State::Pending, Ok(_)) => Told::Pending,
                        (State::Durable, _) => Told::Durable,
                        (State::Failed, _) => Told::Failed,
                    };
                    prop_assert_eq!(got, *want, "a retry of the batch at {}", seq);
                }
            }
        }
    }

    /// The pending write at `seq` ended as `told`: its waiters hear it (a later reservation of
    /// the same range has waiters of its own).
    fn settle(waiters: &mut [(watch::Receiver<State>, u64, Told)], seq: u64, told: Told) {
        for w in waiters
            .iter_mut()
            .filter(|w| w.1 == seq && w.2 == Told::Pending)
        {
            w.2 = told;
        }
    }
}

/// Model-based test of deleting a stream (`Store::set_floor`, the Delete model in crates/models/src/mesh_a.rs) against a
/// reference: the batches reserved and durable, and the floor.
#[cfg(test)]
pub(crate) mod props_recovery {
    use super::*;

    pub(crate) use crate::test_util::{field, logged};

    /// Why: what a node says of its recovery is what an operator and a probe have of it
    /// while it runs. A phase has a name, a unit and an end; its position moves; a line on
    /// the way gives the rate since the line before (not an average that hides a stall);
    /// a phase that ends says what it took; and outside a phase there is nothing to say.
    #[test]
    fn a_recovery_says_its_phase_how_far_it_is_how_fast_and_what_each_phase_took() {
        let rec = Recovery::default();
        let ((), said) = logged(|| {
            let mut last = None;
            assert_eq!(rec.status(), None);
            rec.log(&mut last);
            rec.done();
            rec.phase("index replay", "records", 500);
            assert_eq!(rec.status().unwrap(), "index replay: 0 of 500 records");
            rec.at(120);
            assert_eq!(rec.status().unwrap(), "index replay: 120 of 500 records");
            std::thread::sleep(std::time::Duration::from_millis(20));
            rec.log(&mut last);
            // (stalled: the rate since the line before is 0, whatever the average)
            rec.log(&mut last);
            rec.at(320);
            std::thread::sleep(std::time::Duration::from_millis(20));
            rec.log(&mut last);
            rec.phase("dedup window", "records", 7);
            assert_eq!(rec.status().unwrap(), "dedup window: 0 of 7 records");
            rec.at(7);
            std::thread::sleep(std::time::Duration::from_millis(20));
            rec.log(&mut last);
            rec.done();
            assert_eq!(rec.status(), None);
            rec.log(&mut last);
        });
        let lines: Vec<&str> = said.lines().collect();
        let n = |l: &str, f: &str| field(l, f).unwrap().parse::<u64>().unwrap();
        let line = |l: &str| {
            let what = l.split(": ").nth(1).unwrap().split(' ').next().unwrap();
            let far = if what == "recovering" {
                (n(l, "done"), n(l, "total"))
            } else {
                (n(l, "steps"), 0)
            };
            (
                what.to_string(),
                field(l, "phase").unwrap().to_string(),
                far,
            )
        };
        let got: Vec<_> = lines.iter().map(|l| line(l)).collect();
        let want = |what: &str, phase: &str, far| (what.to_string(), phase.to_string(), far);
        assert_eq!(
            got,
            [
                want("recovering", "index replay", (120, 500)),
                want("recovering", "index replay", (120, 500)),
                want("recovering", "index replay", (320, 500)),
                want("recovered", "index replay", (320, 0)),
                want("recovering", "dedup window", (7, 7)),
                want("recovered", "dedup window", (7, 0)),
            ],
            "{said}"
        );
        // 120 in at least 20 ms; none; 200 in at least 20 ms; 7 since its phase began
        let rates: Vec<u64> = [0, 1, 2, 4].map(|i| n(lines[i], "per_s")).to_vec();
        assert!((1..=6_000).contains(&rates[0]), "{rates:?}");
        assert_eq!(rates[1], 0, "{rates:?}");
        assert!((1..=10_000).contains(&rates[2]), "{rates:?}");
        assert!((1..=350).contains(&rates[3]), "{rates:?}");
        assert!(n(lines[3], "ms") >= 40 && n(lines[5], "ms") >= 20, "{said}");
        assert_eq!(field(lines[3], "unit"), Some("records"));
    }

    /// Why: the index replay is the phase that grows with the log. It says how many records
    /// it reads: all of the log without a checkpoint, those past the absorbed segments with
    /// one, however its chunks fall; then the deletes it applies again.
    #[test]
    fn a_replay_says_how_many_records_it_read_from_nothing_and_from_a_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path());
        c.segment_size = 4096 + 600;
        c.spares = 0;
        let mut log = icecore_storage::Log::open(c).unwrap();
        let db = Db::memory();
        let live = Store::open(log.reader(), db.share()).unwrap();
        let id = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        // 25 batches of a stream, and two deletes of another (records of the floors' stream)
        let floors = LogId {
            stream: FLOORS.into(),
            writer: "node-0".into(),
            epoch: 1,
        };
        let deletes = [2, 3].map(|epoch| encode_floor("gone", epoch));
        let batches = (0..25u64)
            .map(|seq| Batch::encode(&id, seq, &[(seq, &[1u8; 40][..])]))
            .chain((0..2).map(|i| Batch::encode(&floors, i as u64, &[(0, &deletes[i][..])])));
        for b in batches {
            let b = Batch::parse(b.unwrap()).unwrap();
            assert!(matches!(live.reserve(&b), Reserve::New));
            let m = Meta {
                key: crate::proto::encode_log_key(&b.id.log),
                first_seq: b.id.first_seq,
                count: 1,
                tag: crate::proto::batch_crc(&b.bytes),
                time_ms: b.id.first_seq,
                accept_ms: b.id.first_seq,
            };
            let lsn = log.append(&[(m, &b.bytes[..])]).unwrap();
            live.mark_durable(&b, lsn);
        }
        live.absorb();
        live.checkpoint().unwrap();
        let absorbed = live.absorbed_end();
        assert!(absorbed > 0 && absorbed < 27);
        let steps = |db: Db, chunk| {
            let rec = Recovery::default();
            let (s, said) = logged(|| Store::replay(log.reader(), db, chunk, &rec));
            assert_eq!(s.unwrap().totals().0, 27);
            assert_eq!(rec.status(), None, "over");
            let lines: Vec<&str> = said.lines().collect();
            assert_eq!(lines.len(), 2, "{said}");
            assert_eq!(field(lines[0], "phase"), Some("index replay"));
            assert_eq!(field(lines[1], "phase"), Some("deletes"));
            assert_eq!(field(lines[1], "steps"), Some("2"), "both deletes");
            field(lines[0], "steps").unwrap().parse::<u64>().unwrap()
        };
        for chunk in [1, 4, 1 << 16] {
            assert_eq!(steps(Db::memory(), chunk), 27);
            assert_eq!(steps(db.share(), chunk), 27 - absorbed);
        }
        // the deletes a start applies again (`Node::open_with` removes their objects), each
        // with the epoch its stream is deleted below and the time its event carries
        let deletes = live.deletes().unwrap();
        let named: Vec<(&str, u64)> = deletes.iter().map(|d| (d.0.as_str(), d.1)).collect();
        assert_eq!(named, [("gone", 2), ("gone", 3)]);
        let gone = LogId {
            stream: "gone".into(),
            ..id.clone()
        };
        assert_eq!(live.begins(&gone), (0, 3), "deleted below 3");
    }
}

#[cfg(test)]
mod model_replay {
    use super::*;
    use crate::proto::{batch_crc, encode_log_key, encode_replacing_key};
    use icecore_storage::record::Meta;
    use proptest::prelude::*;

    fn log_id(w: usize) -> LogId {
        LogId {
            stream: "s".into(),
            writer: format!("w{w}"),
            epoch: 1,
        }
    }

    fn batch(w: usize, seq: u64, v: u8) -> Batch {
        Batch::parse(Batch::encode(&log_id(w), seq, &[(seq, &[v; 40][..])]).unwrap()).unwrap()
    }

    /// A log of segments of a few batches each.
    fn open(dir: &tempfile::TempDir) -> icecore_storage::Log {
        let mut c = icecore_storage::Config::new(dir.path());
        c.segment_size = 4096 + 600;
        c.spares = 0;
        icecore_storage::Log::open(c).unwrap()
    }

    fn write(log: &mut icecore_storage::Log, b: &Batch, replacing: bool) -> Lsn {
        let m = Meta {
            key: match replacing {
                true => encode_replacing_key(&b.id.log),
                false => encode_log_key(&b.id.log),
            },
            first_seq: b.id.first_seq,
            count: b.count,
            tag: batch_crc(&b.bytes),
            time_ms: log.next_lsn(),
            accept_ms: log.next_lsn(),
        };
        log.append(&[(m, &b.bytes[..])]).unwrap()
    }

    /// What a node answers from its index: totals, frontiers, and each log's batches.
    fn answers(s: &Store) -> Vec<String> {
        let mut v = vec![
            format!("{:?}", s.totals()),
            format!("{:?}", s.frontiers(None)),
        ];
        v.extend((0..3).map(|w| format!("{:?}", s.ids(&log_id(w), 0, 1000))));
        v.push(format!("{:?}", s.lsns("s")));
        v
    }

    fn reads(s: &Store) -> u64 {
        s.inner.lock().reads.get()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Why: a start replays the log a chunk of its index at a time, and the segments a
        /// chunk ends past leave RAM before the next: a later record of a log is then checked
        /// against batches on disk. However the chunks fall, the store must come out as from
        /// one chunk (all in RAM while it is replayed: the reference), with every writer's
        /// batches in any order of arrival (late ones: a repair), logged twice (a repair that
        /// raced a replicate) or replaced (a majority's bytes), and a retention pass's copies of
        /// all of it logged past the checkpoint (a node that died before the pass's own).
        #[test]
        fn a_replay_answers_the_same_however_its_chunks_fall(
            ops in prop::collection::vec((0usize..3, 0u64..24, 0u8..2, 0u8..8), 1..80),
            chunk in 1usize..9,
            cut in 0usize..80,
            pass in any::<bool>(),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let mut log = open(&dir);
            let db = Db::memory();
            let live = Store::open(log.reader(), db.share()).unwrap();
            // (a record logged twice before the checkpoint, and after it)
            let cut = cut % ops.len(); // (the replays from nothing are `whole` and `chunked`)
            let (mut twice, mut after) = (false, false);
            // each batch's bytes as the store holds them, by first sequence
            let mut held = BTreeMap::new();
            // the LSN of each batch a restore logged again in its own place (a scrub's)
            let mut restored = BTreeMap::new();
            for (i, (w, seq, v, kind)) in ops.into_iter().enumerate() {
                let b = batch(w, seq, v);
                match (live.reserve(&b), kind) {
                    (Reserve::New, _) => {
                        let lsn = write(&mut log, &b, false);
                        live.mark_durable(&b, lsn);
                        held.insert((w, seq), b);
                    }
                    // the same bytes logged again, as a repair that raced a replicate did
                    (Reserve::Duplicate(_), 0) => {
                        write(&mut log, &b, false);
                        match i <= cut {
                            true => twice = true,
                            false => after = true,
                        }
                    }
                    (Reserve::Conflict(_), 0) if live.replaceable(&b) => {
                        let lsn = write(&mut log, &b, true);
                        live.replace(&b, lsn);
                        held.insert((w, seq), b);
                        restored.remove(&(w, seq));
                    }
                    // the same bytes logged in the place of a copy that no longer reads, as a
                    // scrub's restore does (the Scrub model, replay_keeps_replacement)
                    (Reserve::Duplicate(_), 1) if live.restorable(&b) => {
                        let lsn = write(&mut log, &b, true);
                        live.replace(&b, lsn);
                        restored.insert((w, seq), lsn);
                    }
                    _ => {}
                }
                // (in slices: the checkpoint may find a segment absorbed in part)
                live.absorb_some(kind as usize % 3);
                if i == cut {
                    live.checkpoint().unwrap();
                }
            }
            if pass {
                held.values().for_each(|b| _ = write(&mut log, b, false));
                after = true;
            }
            let whole = Store::replay(log.reader(), Db::memory(), 1 << 16, &Recovery::default()).unwrap();
            let chunked = Store::replay(log.reader(), Db::memory(), chunk, &Recovery::default()).unwrap();
            prop_assert_eq!(answers(&chunked), answers(&whole));
            prop_assert_eq!(answers(&live)[..2].to_vec(), answers(&whole)[..2].to_vec());
            // a restored batch is served from its restore after a replay, not from the copy
            // it took the place of
            for lsn in restored.values() {
                prop_assert!(whole.lsns("s").contains(lsn), "lsn {} {:?}", lsn, whole.lsns("s"));
            }
            // the replay's overlap, its runs kept, is `overlap`'s (the reference) wherever asked
            let g = chunked.inner.lock();
            let r = &chunked.reader;
            for w in 0..3 {
                let Some((ix, _)) = g.log(&log_id(w)) else { continue };
                for (first, n) in (0..26).flat_map(|f| (1..4).map(move |n| (f, n))) {
                    let key = |h: Option<(u64, Entry)>| h.map(|(s, e)| (s, e.lsn, e.count, e.crc));
                    let want = key(g.overlap(r, ix, first, first + n).unwrap());
                    let got = key(g.replay_overlap(&mut Ran::new(), r, ix, first, first + n).unwrap());
                    prop_assert_eq!(got, want, "w{} {}..{}", w, first, first + n);
                }
            }
            drop(g);
            // and from the checkpoint taken on the way (a segment absorbed in part, maybe),
            // the log past it replayed. (Not with a record this store was never told of logged
            // before it: only a replay meets a second copy, and the checkpoint of a store that
            // was not told waits below it for good. One logged after it, as a pass's copies
            // that died before their checkpoint: as the whole replay.)
            if !twice {
                let again = Store::replay(log.reader(), db, chunk, &Recovery::default()).unwrap();
                prop_assert_eq!(answers(&again), answers(if after { &whole } else { &live }));
            }
        }
    }

    proptest! {
        /// Why: a replay answers "no batch of this log reaches into these sequences" from
        /// the runs it has met, without a read. The runs are exactly the sequences added
        /// (a set of them is the reference), kept as few as they can be: in order, apart,
        /// those that touch merged (a log in sequence is one run however long it is).
        #[test]
        fn runs_of_sequences_hold_exactly_what_was_added_in_as_few_runs_as_can_be(
            adds in prop::collection::vec((0u64..40, 0u64..6), 0..30),
            asks in prop::collection::vec((0u64..44, 1u64..6), 1..20),
        ) {
            let mut runs = vec![];
            let mut set = std::collections::BTreeSet::new();
            for (lo, n) in adds {
                cover(&mut runs, lo, lo + n);
                set.extend(lo..lo + n);
                let held: Vec<u64> = runs.iter().flat_map(|r| r.0..r.1).collect();
                prop_assert_eq!(&held, &set.iter().copied().collect::<Vec<_>>(), "{:?}", runs);
                prop_assert!(runs.windows(2).all(|w| w[0].1 < w[1].0), "apart: {:?}", runs);
                prop_assert!(runs.iter().all(|r| r.0 < r.1), "{:?}", runs);
            }
            for (lo, n) in asks {
                let none = set.range(lo..lo + n).next().is_none();
                prop_assert_eq!(clear_of(&runs, lo, lo + n), none, "{}..{} of {:?}", lo, lo + n, runs);
            }
        }
    }

    /// Why: a node that was down gets what it missed from its peers while new batches of the
    /// same writers keep arriving, so its log holds a writer's batches out of sequence over
    /// many segments. A replay of that log checked every late batch against the index of
    /// every segment logged since the writer went ahead, and walked them all again for the
    /// writer's frontier: on a 78 GiB log that read 207 GB in 15 minutes without finishing
    /// (an earlier change). A replay reads a segment's index for a log at most once.
    #[test]
    fn a_replay_of_batches_that_arrived_late_reads_each_segment_s_index_once() {
        // 0..10 in order; then 40..200 as they are written, 10..40 behind them (a repair)
        let late = (10..40).map(Some).chain(std::iter::repeat(None));
        let order = (0..10).chain(
            (40..200)
                .zip(late)
                .flat_map(|(a, b)| [Some(a), b])
                .flatten(),
        );
        let order: Vec<u64> = order.collect();
        // from nothing, and from a checkpoint taken while the late ones arrived (those the
        // checkpoint had in RAM are put back, the rest replayed)
        for checkpoint_at in [None, Some(30), Some(31), Some(60)] {
            let dir = tempfile::tempdir().unwrap();
            let mut log = open(&dir);
            let db = Db::memory();
            let live = Store::open(log.reader(), db.share()).unwrap();
            for (i, &seq) in order.iter().enumerate() {
                let b = batch(0, seq, 0);
                assert!(matches!(live.reserve(&b), Reserve::New));
                let lsn = write(&mut log, &b, false);
                live.mark_durable(&b, lsn);
                if Some(i) == checkpoint_at {
                    live.absorb();
                    live.checkpoint().unwrap();
                }
            }
            let s = Store::replay(log.reader(), db, 4, &Recovery::default()).unwrap();
            let f = s.frontier(&log_id(0));
            assert_eq!((f.contiguous, f.high), (200, 200));
            let segments = log.reader().sealed().len() as u64;
            assert!(segments > 20, "{segments} segments");
            assert!(
                reads(&s) <= segments,
                "from {checkpoint_at:?}: {} index reads for {segments} segments",
                reads(&s)
            );
        }
    }

    /// Why: a copy is checked against the absorbed segments whose range reaches into its own,
    /// and only those: not the one whose range ends where the copy starts, nor the one whose
    /// range starts where it ends. Copies of the first and the last batch of a segment in the
    /// middle of a log in sequence read that segment's run, once to learn it (`clear`) and
    /// once to find the original, and no neighbour's.
    #[test]
    fn a_copy_reads_only_the_segment_whose_range_reaches_into_it_not_its_neighbours() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let db = Db::memory();
        let live = Store::open(log.reader(), db.share()).unwrap();
        for seq in 0..30 {
            let b = batch(0, seq, 0);
            assert!(matches!(live.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b, false);
            live.mark_durable(&b, lsn);
        }
        let b = batch(1, 0, 0); // seals the last of them
        assert!(matches!(live.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b, false);
        live.mark_durable(&b, lsn);
        live.absorb();
        live.checkpoint().unwrap();
        // a segment with neighbours that touch it on both sides
        let (lo, hi) = {
            let g = live.inner.lock();
            let (_, l) = g.log(&log_id(0)).unwrap();
            let p = &l.cold[l.cold.len() / 2];
            let i = l.cold.len() / 2;
            assert!(
                i > 0 && i + 1 < l.cold.len() && p.hi - p.lo >= 2,
                "{:?}",
                l.cold
            );
            assert_eq!((l.cold[i - 1].hi, l.cold[i + 1].lo), (p.lo, p.hi));
            (p.lo, p.hi)
        };
        write(&mut log, &batch(0, lo, 0), false);
        write(&mut log, &batch(0, hi - 1, 0), false);
        let s = Store::replay(log.reader(), db, 4, &Recovery::default()).unwrap();
        assert_eq!(s.totals().0, 31, "each copy is its original's duplicate");
        assert_eq!(reads(&s), 2, "copies of {lo} and {}", hi - 1);
    }

    /// Why: a checkpoint can find a segment absorbed in part. A replay that keeps the run it
    /// read of it, then absorbs the rest of the segment, must still find a copy of a batch in
    /// that rest a duplicate: one replayed as new is served twice, and a conflicting one
    /// would be taken (the review of an earlier change).
    #[test]
    fn a_copy_of_a_batch_absorbed_after_its_segment_s_run_was_read_is_a_duplicate() {
        for chunk in 1..=8 {
            let dir = tempfile::tempdir().unwrap();
            let mut log = open(&dir);
            let db = Db::memory();
            let live = Store::open(log.reader(), db.share()).unwrap();
            let put = |log: &mut icecore_storage::Log, w: usize, seq: u64| {
                let b = batch(w, seq, 0);
                assert!(matches!(live.reserve(&b), Reserve::New));
                let lsn = write(log, &b, false);
                live.mark_durable(&b, lsn);
            };
            (0..6).for_each(|seq| put(&mut log, 0, seq));
            put(&mut log, 1, 0);
            live.absorb_some(4);
            live.checkpoint().unwrap();
            for seq in 0..6 {
                write(&mut log, &batch(0, seq, 0), false);
            }
            let s = Store::replay(log.reader(), db.share(), chunk, &Recovery::default()).unwrap();
            assert_eq!(s.totals().0, 7, "chunk {chunk}: a copy replayed as new");
        }
    }

    /// Why: a retention pass logs its copies, then checkpoints, then drops the segments they
    /// came from. A node killed between the copies and the checkpoint replays every copy
    /// against its original, still in the log: each one read its log's index run in the
    /// original's segment again, so a pass of a million copies cost a million index reads at
    /// the next start (an earlier change, part 2). A replay reads a segment's index for a log once.
    #[test]
    fn a_replay_of_a_pass_s_copies_before_its_drop_reads_each_segment_s_index_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let db = Db::memory();
        let live = Store::open(log.reader(), db.share()).unwrap();
        let put = |log: &mut icecore_storage::Log, w: usize, seq: u64| {
            let b = batch(w, seq, 0);
            assert!(matches!(live.reserve(&b), Reserve::New));
            let lsn = write(log, &b, false);
            live.mark_durable(&b, lsn);
        };
        for seq in 0..60 {
            put(&mut log, 0, seq);
        }
        put(&mut log, 1, 0); // seals the last of them
        live.absorb();
        live.checkpoint().unwrap();
        // the pass's copies are logged; the node dies before its checkpoint and drop
        for seq in 0..60 {
            write(&mut log, &batch(0, seq, 0), false);
        }
        let s = Store::replay(log.reader(), db, 4, &Recovery::default()).unwrap();
        let f = s.frontier(&log_id(0));
        assert_eq!((f.contiguous, f.high), (60, 60));
        assert_eq!(s.totals().0, 61, "each copy is its original's duplicate");
        let segments = log.reader().sealed().len() as u64;
        assert!(
            reads(&s) <= segments,
            "{} index reads for {segments} segments",
            reads(&s)
        );
    }

    /// Why: the append path. A writer's next batch starts where its last absorbed segment's
    /// range ends: storing it and moving the frontier past it reads no index.
    #[test]
    fn appends_in_sequence_read_no_index_however_many_segments_hold_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let s = Store::load(log.reader()).unwrap();
        for seq in 0..30 {
            let b = batch(0, seq, 0);
            assert!(matches!(s.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b, false);
            s.mark_durable(&b, lsn);
            s.absorb();
        }
        assert!(s.absorbed_end() > 20);
        assert_eq!(s.frontier(&log_id(0)).contiguous, 30);
        assert_eq!(reads(&s), 0);
    }

    /// Why: the batch that closes a gap moves the frontier through everything after it. That
    /// walk reads each absorbed segment it goes through once, and none again where it ends.
    #[test]
    fn a_frontier_walks_each_absorbed_segment_after_a_gap_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let s = Store::load(log.reader()).unwrap();
        let mut put = |w, seq| {
            let b = batch(w, seq, 0);
            assert!(matches!(s.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b, false);
            s.mark_durable(&b, lsn);
        };
        (0..5).chain(6..20).for_each(|seq| put(0, seq));
        // (another writer's batches seal the segment of the last ones)
        (0..6).for_each(|seq| put(1, seq));
        s.absorb();
        let through = {
            let g = s.inner.lock();
            let (_, l) = g.log(&log_id(0)).unwrap();
            assert!(l.batches.is_empty() && l.cold.last().unwrap().hi == 20);
            l.cold.iter().filter(|p| p.hi > 6).count() as u64
        };
        assert!(through > 2, "{through} segments");
        let b = batch(0, 5, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b, false);
        let before = reads(&s);
        s.mark_durable(&b, lsn);
        assert_eq!(s.frontier(&log_id(0)).contiguous, 20);
        assert_eq!(reads(&s) - before, through);
    }

    /// Why: no node writes a record of no events, but an index that said so (damage its
    /// checksum did not catch, a bug of another version) must not keep a node from starting:
    /// the frontier stops there; it does not walk in place for good.
    #[test]
    fn a_record_of_no_events_does_not_keep_a_replay_from_ending() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        for seq in 0..5 {
            write(&mut log, &batch(0, seq, 0), false);
        }
        let b = batch(0, 5, 0);
        let m = Meta {
            key: encode_log_key(&b.id.log),
            first_seq: 5,
            count: 0,
            tag: batch_crc(&b.bytes),
            time_ms: 5,
            accept_ms: 5,
        };
        log.append(&[(m, &b.bytes[..])]).unwrap();
        let s = Store::replay(log.reader(), Db::memory(), 4, &Recovery::default()).unwrap();
        assert_eq!(s.frontier(&log_id(0)).contiguous, 5);
    }

    /// Why: a late batch in a gap is in the range of at most the one segment that holds the
    /// sequences on both sides of the gap, and so is the sequence still missing after it: a
    /// replay reads that segment's index at most, not those of the segments around.
    #[test]
    fn a_replay_reads_only_the_index_of_a_segment_whose_range_holds_the_late_batch() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let db = Db::memory();
        let live = Store::open(log.reader(), db.share()).unwrap();
        let mut put = |seq| {
            let b = batch(0, seq, 0);
            assert!(matches!(live.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b, false);
            live.mark_durable(&b, lsn);
        };
        (0..20).chain(22..60).for_each(&mut put);
        live.absorb();
        live.checkpoint().unwrap();
        put(20);
        // from nothing: the replay met every batch itself. From the checkpoint it knows the
        // absorbed segments by their ranges: it reads the one whose range spans the gap (19
        // and 22 are in it), and no other
        for (db, read) in [(Db::memory(), 0), (db, 1)] {
            let s = Store::replay(log.reader(), db, 4, &Recovery::default()).unwrap();
            let f = s.frontier(&log_id(0));
            assert_eq!((f.contiguous, f.high), (21, 60));
            assert_eq!(reads(&s), read);
        }
    }

    /// Why: a roll writes the sealed segment's index after it returns, and until then a
    /// point lookup in the segment scans it. Its batches stay in RAM till the index is
    /// written: an absorb waits for it, without the store's lock, so appends go on.
    #[test]
    fn absorb_waits_for_the_index_of_a_segment_and_appends_go_on() {
        let dir = tempfile::tempdir().unwrap();
        let hold = Arc::new(std::sync::Mutex::new(()));
        let mut c = icecore_storage::Config::new(dir.path());
        (c.segment_size, c.spares) = (4096 + 600, 0);
        c.failpoints.hold_index = Some(hold.clone());
        let mut log = icecore_storage::Log::open(c).unwrap();
        let s = Arc::new(Store::open(log.reader(), Db::memory()).unwrap());
        let held = hold.lock().unwrap();
        let mut seq = 0;
        while log.reader().sealed().is_empty() {
            let b = batch(0, seq, 0);
            assert!(matches!(s.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b, false);
            s.mark_durable(&b, lsn);
            seq += 1;
        }
        let s2 = s.clone();
        let t = std::thread::spawn(move || s2.absorb());
        std::thread::sleep(std::time::Duration::from_millis(50));
        let b = batch(0, seq, 0);
        assert!(
            matches!(s.reserve(&b), Reserve::New),
            "the store is not held"
        );
        assert_eq!(s.absorbed_end(), 0, "its batches stay in RAM");
        assert!(!t.is_finished());
        drop(held);
        t.join().unwrap();
        assert_eq!(s.absorbed_end(), log.reader().sealed()[0].1, "and leave");
    }

    /// Why: every append takes the store's lock twice (`reserve`, `mark_durable`), on a
    /// runtime worker that blocks for it. An absorb that let the lock go only to hand it to
    /// one waiter a slice (`bump`) kept it nearly all its length, and the workers queued
    /// behind it: appends stalled for the whole absorb of a sealed segment (0.1 s at 200k
    /// batches), the in-pass p99 of a capped log. It leaves the lock free at least as long
    /// as a slice held it.
    #[test]
    fn absorb_leaves_the_store_s_lock_free_between_slices() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path());
        c.segment_size = 64 << 10;
        let mut log = icecore_storage::Log::open(c).unwrap();
        let s = Arc::new(Store::open(log.reader(), Db::memory()).unwrap());
        for round in 0..20u64 {
            let bs: Vec<Batch> = (0..300).map(|i| batch(0, round * 300 + i, 0)).collect();
            let items: Vec<(Meta, &[u8])> = (bs.iter())
                .map(|b| {
                    assert!(matches!(s.reserve(b), Reserve::New));
                    let key = encode_log_key(&b.id.log);
                    let m = Meta {
                        key,
                        first_seq: b.id.first_seq,
                        count: b.count,
                        tag: batch_crc(&b.bytes),
                        time_ms: 0,
                        accept_ms: 0,
                    };
                    (m, &b.bytes[..])
                })
                .collect();
            let first = log.append(&items).unwrap();
            for (i, b) in bs.iter().enumerate() {
                s.mark_durable(b, first + i as u64);
            }
        }
        log.wait_index().unwrap();
        assert!(log.reader().sealed().len() >= 3, "segments to absorb");
        let s2 = s.clone();
        let t = std::thread::spawn(move || s2.absorb());
        let (mut free, mut held) = (0u64, 0u64);
        while !t.is_finished() {
            match s.inner.try_lock() {
                Some(_) => free += 1,
                None => held += 1,
            }
        }
        t.join().unwrap();
        assert!(s.absorbed_end() > 0, "it absorbed");
        assert!(free * 2 >= held, "free {free} of {} samples", free + held);
    }

    /// Why: a replay that cannot read a segment's index cannot say whether a record repeats
    /// or conflicts with a batch in it: the node refuses to start, as it does when the index
    /// does not read for any other record, and does not index the record as new.
    #[test]
    fn a_replay_that_cannot_read_the_index_a_late_batch_falls_in_fails() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let db = Db::memory();
        let live = Store::open(log.reader(), db.share()).unwrap();
        let mut put = |seq| {
            let b = batch(0, seq, 0);
            assert!(matches!(live.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b, false);
            live.mark_durable(&b, lsn);
        };
        // 5 is missing when the checkpoint is taken, and arrives after it
        (0..5).chain(6..14).for_each(&mut put);
        live.absorb();
        live.checkpoint().unwrap();
        assert!(
            live.absorbed_end() >= 8,
            "5 lies in an absorbed segment's range"
        );
        put(5);
        log.wait_index().unwrap();
        let open = || Store::replay(log.reader(), db.share(), 4, &Recovery::default());
        assert_eq!(open().unwrap().frontier(&log_id(0)).contiguous, 14);
        for f in std::fs::read_dir(dir.path()).unwrap() {
            let p = f.unwrap().path();
            if p.extension().is_some_and(|e| e == "idx") {
                let f = std::fs::File::options().write(true).open(&p).unwrap();
                f.set_len(0).unwrap();
            }
        }
        assert!(open().is_err());
    }

    /// Why: a frontier says what a node holds, and repair asks its peers for the rest. Where
    /// a segment's index does not read, the frontier stops at what is known (the peers are
    /// asked again for what follows, which is a duplicate at worst), and the node goes on.
    #[test]
    fn a_frontier_stops_where_a_segment_s_index_does_not_read() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let s = Store::load(log.reader()).unwrap();
        let first = batch(0, 0, 0);
        assert!(matches!(s.reserve(&first), Reserve::New));
        for seq in 1..12 {
            let b = batch(0, seq, 0);
            assert!(matches!(s.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b, false);
            s.mark_durable(&b, lsn);
        }
        log.wait_index().unwrap();
        s.absorb();
        assert_eq!(s.frontier(&log_id(0)).contiguous, 0, "0 is not here yet");
        for f in std::fs::read_dir(dir.path()).unwrap() {
            let p = f.unwrap().path();
            if p.extension().is_some_and(|e| e == "idx") {
                let f = std::fs::File::options().write(true).open(&p).unwrap();
                f.set_len(0).unwrap();
            }
        }
        let lsn = write(&mut log, &first, false);
        s.mark_durable(&first, lsn);
        let f = s.frontier(&log_id(0));
        assert_eq!((f.contiguous, f.high), (1, 12));
    }

    /// Why: a restart puts back the batches in RAM at its checkpoint after it drops the
    /// segments retention removed since (`Store::replay`). A drop that forgot a log up to one
    /// of those batches left the log contiguous to it, and the batch carries it on: the
    /// frontier after the restart is the one before, or repair asks for what is here.
    #[test]
    fn a_restart_carries_a_log_on_past_a_batch_a_dropped_segment_trimmed_it_up_to() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = open(&dir);
        let db = Db::memory();
        let live = Store::open(log.reader(), db.share()).unwrap();
        let put = |log: &mut icecore_storage::Log, w: usize, seq: u64| {
            let b = batch(w, seq, 0);
            assert!(matches!(live.reserve(&b), Reserve::New));
            let lsn = write(log, &b, false);
            live.mark_durable(&b, lsn);
        };
        // the first segment: 0 and 2 of the log (1 never came), then another log's batches
        // until it is sealed; the second, in RAM: 3
        put(&mut log, 0, 0);
        put(&mut log, 0, 2);
        let mut seq = 0;
        while log.segments().0.is_empty() {
            put(&mut log, 1, seq);
            seq += 1;
        }
        put(&mut log, 0, 3);
        live.absorb();
        assert_eq!(live.frontier(&log_id(0)).contiguous, 1);
        // retention as the node runs it: a checkpoint, then the segment dropped
        live.checkpoint().unwrap();
        let floor = log.drop_until(log.segments().0[0].end).unwrap();
        live.trim(floor);
        assert_eq!(live.frontier(&log_id(0)).contiguous, 4);
        let back = Store::open(log.reader(), db.share()).unwrap();
        assert_eq!(back.frontier(&log_id(0)).contiguous, 4);
    }

    /// Why: when retention drops a segment, a log forgets the gap below the lowest batch it
    /// still holds (`Inner::below_held`), which it finds in the index of a segment it still
    /// has. Where that index does not read, it cannot know the gap is below all it holds: it
    /// forgets only what the dropped segment held, and the gap stays missing (asked of the
    /// peers, refused by none), and the node goes on.
    #[test]
    fn a_trim_that_cannot_read_the_index_forgets_only_what_was_dropped() {
        for readable in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let mut log = open(&dir);
            let s = Store::load(log.reader()).unwrap();
            let sealed = |log: &icecore_storage::Log| log.segments().0.len();
            let put = |log: &mut icecore_storage::Log, w: usize, seq: u64| {
                let b = batch(w, seq, 0);
                assert!(matches!(s.reserve(&b), Reserve::New));
                let lsn = write(log, &b, false);
                s.mark_durable(&b, lsn);
            };
            // the first segment: 20 on; the second: 3 on, late (0 to 3 never came); then one
            // batch of another log, so both are sealed (the batch that seals a segment is the
            // next one's first)
            let mut seq = 20;
            while sealed(&log) < 1 {
                put(&mut log, 0, seq);
                seq += 1;
            }
            let (high, mut seq) = (seq, 3);
            while sealed(&log) < 2 {
                put(&mut log, 0, seq);
                seq += 1;
            }
            let low = seq;
            put(&mut log, 1, 0);
            s.absorb();
            assert_eq!(s.frontier(&log_id(0)).contiguous, 0);
            if !readable {
                log.wait_index().unwrap();
                for f in std::fs::read_dir(dir.path()).unwrap() {
                    let p = f.unwrap().path();
                    if p.extension().is_some_and(|e| e == "idx") {
                        let f = std::fs::File::options().write(true).open(&p).unwrap();
                        f.set_len(0).unwrap();
                    }
                }
            }
            let floor = log.drop_until(log.segments().0[0].end).unwrap();
            s.trim(floor);
            let l = log_id(0);
            // forgotten (what `reserve` refuses): crc 0 is no batch's, so `has` says only that
            let gone = |q| {
                let id = BatchId {
                    log: l.clone(),
                    first_seq: q,
                };
                s.has(&id, 0)
            };
            // what the dropped segment held is gone either way, and nothing it did not hold
            assert!((20..high - 1).all(gone), "{readable}");
            assert!(!gone(high - 1));
            assert!(!gone(low), "a gap above what the log holds stays");
            // the gap below the second segment's batches: gone only where its index read
            assert_eq!(gone(0), readable);
            let want = if readable { low } else { 0 };
            assert_eq!(s.frontier(&l).contiguous, want);
        }
    }
}

#[cfg(test)]
mod model_delete {
    use super::*;
    use crate::proto::{batch_crc, encode_log_key};
    use icecore_storage::record::Meta;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// a batch of the log with this epoch, at this sequence
        Reserve(u64, u64),
        Durable(prop::sample::Index),
        Delete(u64),
        /// absorbed, a checkpoint, then every stream that can leaves RAM
        Doze,
        /// a crash and a restart: the checkpoint, then the log past it. `true`: a reserved
        /// batch had reached the log, and was not marked durable yet
        Crash(bool),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                5 => (1u64..4, 0u64..4).prop_map(|(e, q)| Op::Reserve(e, q)),
                4 => any::<prop::sample::Index>().prop_map(Op::Durable),
                2 => (0u64..5).prop_map(Op::Delete),
                2 => Just(Op::Doze),
                1 => any::<bool>().prop_map(Op::Crash),
            ],
            1..40,
        )
    }

    fn batch(stream: &str, epoch: u64, seq: u64) -> Batch {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        };
        Batch::parse(Batch::encode(&log, seq, &[(seq, &[7u8; 30][..])]).unwrap()).unwrap()
    }

    /// Writes the batch to the log, under its log's key or its replacing key.
    fn write(log: &mut icecore_storage::Log, b: &Batch, replacing: bool) -> (Lsn, Meta) {
        let m = Meta {
            key: match replacing {
                true => crate::proto::encode_replacing_key(&b.id.log),
                false => encode_log_key(&b.id.log),
            },
            first_seq: b.id.first_seq,
            count: b.count,
            tag: batch_crc(&b.bytes),
            time_ms: log.next_lsn(),
            accept_ms: log.next_lsn(),
        };
        (log.append(&[(m.clone(), &b.bytes[..])]).unwrap(), m)
    }

    fn log_it(log: &mut icecore_storage::Log, s: &Store, b: &Batch) -> (Lsn, Meta) {
        let (lsn, m) = write(log, b, false);
        s.mark_durable(b, lsn);
        (lsn, m)
    }

    /// A batch of the floors' stream that deletes `stream` below `epoch`.
    fn floor_batch(seq: u64, stream: &str, epoch: u64) -> Batch {
        let log = LogId {
            stream: FLOORS.into(),
            writer: "node-0".into(),
            epoch: 1,
        };
        let e = encode_floor(stream, epoch);
        Batch::parse(Batch::encode(&log, seq, &[(0, &e[..])]).unwrap()).unwrap()
    }

    #[test]
    fn a_delete_counts_what_it_forgot_and_the_cleaner_copies_nothing_of_a_deleted_log() {
        // Why: the cleaner copies forward what a stream still retains, and asks again for each
        // record just before it copies (`Store::retains`). A record of a deleted log must not
        // be copied into a newer segment, where it would outlive the bytes the delete left to
        // be dropped; one at or above the floor still is.
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        c.spares = 0;
        let mut log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        let mut at = vec![];
        for (epoch, seq) in [(1, 0), (1, 1), (2, 0), (3, 0)] {
            let b = batch("s", epoch, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            at.push(log_it(&mut log, &s, &b));
        }
        assert!(at.iter().all(|(lsn, m)| s.retains(*lsn, m)));
        assert_eq!(s.set_floor("s", 2), 2, "the two of epoch 1, in RAM");
        assert_eq!(s.set_floor("s", 2), 0, "once");
        let live: Vec<bool> = at.iter().map(|(lsn, m)| s.retains(*lsn, m)).collect();
        assert_eq!(live, [false, false, true, true]);
    }

    #[test]
    fn a_delete_dooms_the_log_to_the_stream_s_last_record_or_all_of_it_if_it_holds_none() {
        // Why: the cleaner rewrites the log past what a delete dooms within the deletion
        // bound (the Followed model in crates/models/src/deletes.rs), and the further that is the more it copies. A
        // delete dooms the log to the deleted log's last record and no further, when its
        // records are in the order the node took them; a log that holds nothing here (its
        // batches trimmed or deleted before) may have records anywhere in the log,
        // and dooms all of it. Each with the delete's time, the oldest first.
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        (c.segment_size, c.spares) = (1 << 20, 0);
        let mut log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        let mut at = vec![];
        for (stream, seq) in [("s", 0), ("s", 1), ("t", 0), ("t", 1)] {
            let b = batch(stream, 1, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            at.push(log_it(&mut log, &s, &b).0);
        }
        assert_eq!(s.doomed_to(u64::MAX), None);
        let before = now_ms();
        assert_eq!(s.set_floor("s", 2), 2);
        assert_eq!(
            s.doomed_to(u64::MAX),
            Some(at[1]),
            "s's last record, not t's"
        );
        assert_eq!(
            s.doomed_to(before - 1),
            None,
            "not by a time before the delete"
        );
        let made = s.oldest_doomed().unwrap();
        assert!((before..=now_ms()).contains(&made));
        // (its log holds nothing now: what it held since it came to RAM is its range still)
        assert_eq!(s.set_floor("s", 3), 0);
        assert_eq!(s.doomed_to(u64::MAX), Some(at[1]));
        assert_eq!(s.oldest_doomed(), Some(made));
        // a drop of the log's head takes the steps below it, and the spares are still to be
        // scrubbed: only a scrub, of what was there when it began, ends that
        s.trim(at[1] + 1);
        assert_eq!(s.doomed_to(u64::MAX), None);
        assert_eq!(
            s.oldest_doomed(),
            Some(made),
            "the spares are still to scrub"
        );
        s.scrubbed(Some(made + 1));
        assert_eq!(
            s.oldest_doomed(),
            Some(made),
            "a scrub begun before another delete"
        );
        s.scrubbed(s.residue());
        assert_eq!(s.oldest_doomed(), None);
    }

    #[test]
    fn a_log_that_holds_nothing_and_was_not_seen_since_the_start_dooms_all_of_the_log() {
        // Why: a log trimmed whole (its own retention, its pack) before a restart may have
        // records anywhere in the log; nothing in RAM says where, so its delete dooms the
        // log so far, and no more than that.
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        (c.segment_size, c.spares) = (1 << 20, 0);
        let mut log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        for (stream, seq) in [("s", 0), ("t", 0), ("t", 1)] {
            let b = batch(stream, 1, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(&mut log, &s, &b);
        }
        let ix = s.inner.lock().ix[&LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        }];
        let end = log.reader().next_lsn() - 1;
        {
            let mut g = s.inner.lock();
            let l = &mut g.logs.0.get_mut(&ix).unwrap();
            l.top = 0; // (as a summary written before version 8 has it)
            l.ooo = true;
        }
        assert_eq!(s.set_floor("s", 2), 1);
        assert_eq!(s.doomed_to(u64::MAX), Some(end));
    }

    #[test]
    fn a_batch_of_a_deleted_log_durable_after_the_delete_is_doomed_from_then() {
        // Why: a batch reserved before its log's delete is written after it, and is
        // forgotten as it is indexed (the Delete model in crates/models/src/mesh_a.rs, Recheck); its bytes are in the
        // log all the same, past what the delete doomed, and must go within the bound too.
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        (c.segment_size, c.spares) = (1 << 20, 0);
        let mut log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        // (another stream deleted earlier: the late batch is doomed at its own delete's time,
        // not the oldest)
        let other = batch("o", 1, 0);
        assert!(matches!(s.reserve(&other), Reserve::New));
        let o = log_it(&mut log, &s, &other).0;
        let set_floor = |stream: &str, at: u64| {
            let mut g = s.inner.lock();
            g.set_floor(&s.db, &s.reader, stream, 2, at)
        };
        assert_eq!(set_floor("o", 1_000), 1);
        let first = batch("s", 1, 0);
        assert!(matches!(s.reserve(&first), Reserve::New));
        let at = log_it(&mut log, &s, &first).0;
        let late = batch("s", 1, 1);
        assert!(matches!(s.reserve(&late), Reserve::New));
        assert_eq!(set_floor("s", 2_000), 1);
        assert_eq!(s.doomed_to(u64::MAX), Some(at));
        let (lsn, m) = log_it(&mut log, &s, &late);
        assert!(!s.retains(lsn, &m));
        assert_eq!(s.doomed_to(u64::MAX), Some(lsn));
        assert_eq!(s.doomed_to(1_999), Some(o), "doomed at its delete's time");
    }

    #[test]
    fn a_delete_of_a_stream_out_of_ram_dooms_the_log_to_its_last_segment_s_end() {
        // Why: what a stream holds in absorbed segments is known by segment, not by record:
        // the log is doomed to the end of the last segment that holds the deleted log, and
        // no further (the cleaner copies what is past it for nothing).
        let dir = tempfile::tempdir().unwrap();
        let (log, s) = dormant(&dir, 6);
        let segs = log.segments().0;
        let holds = segs.iter().find(|g| (g.base..g.end).contains(&5)).unwrap();
        assert!(
            segs.last().unwrap().end > holds.end,
            "the filler's segments are later"
        );
        assert_eq!(s.set_floor("s", 2), 6);
        assert_eq!(s.doomed_to(u64::MAX), Some(holds.end - 1));
    }

    /// A store over tiny segments with `n` batches of s/w epoch 1, all absorbed and out of RAM.
    fn dormant(dir: &tempfile::TempDir, n: u64) -> (icecore_storage::Log, Store) {
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        (c.segment_size, c.spares) = (4096 + 400, 0);
        let mut log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        // (then another stream's, so the segments holding all of s/w are sealed)
        for (stream, seq) in (0..n)
            .map(|q| ("s", q))
            .chain((0..8).map(|q| ("filler", q)))
        {
            let b = batch(stream, 1, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(&mut log, &s, &b);
        }
        s.absorb();
        s.checkpoint().unwrap();
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        (log, s)
    }

    #[test]
    fn a_stream_whose_summary_does_not_read_is_left_as_it_is() {
        // Why: a delete of a stream out of RAM reads its summary first. If that read fails,
        // nothing is known of the stream: writing a floor for it would replace its summary
        // with an empty one, and its logs and totals would be lost. The delete is not applied
        // (and logged); the stream answers as before once its summary reads again.
        let dir = tempfile::tempdir().unwrap();
        let (_log, s) = dormant(&dir, 12);
        assert!(!s.streams_in_ram().contains(&"s".to_string()), "out of RAM");
        s.db.set_failpoint(Some("summary:read"));
        assert_eq!(s.set_floor("s", 2), 0);
        s.db.set_failpoint(None);
        s.checkpoint().unwrap();
        assert_eq!(
            (s.floor("s"), s.tail(0, Some("s"), 1 << 20).unwrap().0.len()),
            (0, 12)
        );
        assert_eq!(s.frontiers(Some("s"))[0].high, 12);
        // and then it deletes
        assert_eq!(s.set_floor("s", 2), 12);
        assert_eq!(
            (s.floor("s"), s.tail(0, Some("s"), 1 << 20).unwrap().0.len()),
            (2, 0)
        );
        // a feed of every stream, with both streams out of RAM again: their floors are read
        // from their summaries, the deleted one's and the other's
        s.checkpoint().unwrap();
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!s.streams_in_ram().contains(&"s".to_string()), "out of RAM");
        let fed: Vec<String> = (s.tail(0, None, 1 << 20).unwrap().0.into_iter())
            .map(|b| b.id.log.stream)
            .collect();
        assert!(
            !fed.is_empty() && fed.iter().all(|x| x == "filler"),
            "{fed:?}"
        );
    }

    #[test]
    fn a_segment_whose_index_does_not_read_serves_nothing_of_a_deleted_log_all_the_same() {
        // Why: forgetting a log's absorbed batches reads their segments' indexes, for the
        // totals. An index that does not read must not leave the batches served: nothing below
        // a floor is served, by rule. (Their bytes stay counted until the segment is dropped.)
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = dormant(&dir, 12);
        log.wait_index().unwrap();
        let before = s.stream_bytes("s");
        let mut indexes = vec![];
        for e in std::fs::read_dir(dir.path().join("log")).unwrap() {
            let p = e.unwrap().path();
            if p.extension().is_some_and(|x| x == "idx") {
                indexes.push((p.clone(), std::fs::read(&p).unwrap()));
                std::fs::File::options()
                    .write(true)
                    .open(p)
                    .unwrap()
                    .set_len(0)
                    .unwrap();
            }
        }
        let forgot = s.set_floor("s", 2);
        assert!(forgot < 12, "{forgot}: the sealed segments' did not read");
        assert_eq!(s.floor("s"), 2);
        assert!(s.stream_bytes("s") > 0 && s.stream_bytes("s") <= before);
        // (nothing, or an error: the log's index does not read)
        assert!(!s.tail(0, Some("s"), 1 << 20).is_ok_and(|t| !t.0.is_empty()));
        for seq in 0..12 {
            assert!(s.get(&batch("s", 1, seq).id).is_none());
            assert!(matches!(s.reserve(&batch("s", 1, seq)), Reserve::Expired));
        }
        // the indexes read again (the fault was passing): the batches the delete could not
        // forget are still not served, by the reads that walk a segment's index off the lock
        for (p, bytes) in indexes {
            std::fs::write(p, bytes).unwrap();
        }
        assert_eq!(
            s.read("s", 0, 1000).unwrap().0.len(),
            0,
            "the event-time read"
        );
        assert_eq!(
            s.read_cursor("s", &Cursor::new(), 1 << 20).unwrap().0.len(),
            0
        );
        assert_eq!(s.tail(0, Some("s"), 1 << 20).unwrap().0.len(), 0);
        assert_eq!(
            s.read("filler", 0, 1000).unwrap().0.len(),
            8,
            "the index reads"
        );
    }

    #[test]
    fn a_replacement_logged_across_a_delete_is_deleted_with_its_log() {
        // Why: repair replaces bytes a majority does not hold: it checks the batch is there
        // (`replaceable`), awaits the replacement's write, then indexes it (`replace`). A
        // delete in between forgot the batch; the replacement must not bring it back.
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        c.spares = 0;
        let mut log = icecore_storage::Log::open(c).unwrap();
        let s = Store::load(log.reader()).unwrap();
        let (old, kept) = (batch("s", 1, 0), batch("s", 2, 0));
        for b in [&old, &kept] {
            assert!(matches!(s.reserve(b), Reserve::New));
            log_it(&mut log, &s, b);
        }
        let theirs = |epoch| {
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch,
            };
            Batch::parse(Batch::encode(&log, 0, &[(0, &[9u8; 30][..])]).unwrap()).unwrap()
        };
        assert!(s.replaceable(&theirs(1)) && s.replaceable(&theirs(2)));
        assert_eq!(s.set_floor("s", 2), 1);
        for epoch in [1, 2] {
            let lsn = write(&mut log, &theirs(epoch), true).0;
            s.replace(&theirs(epoch), lsn);
        }
        // the deleted log's is gone and counted nowhere; the other log's took its batch's place
        assert!(s.get(&old.id).is_none());
        let fed: Vec<u32> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
            .map(|b| b.ident)
            .collect();
        assert_eq!(fed, [theirs(2).ident]);
        assert_eq!(s.stream_bytes("s"), theirs(2).bytes.len() as u64);
        assert_eq!(s.totals().0, 1);
    }

    #[test]
    fn repair_reads_a_dormant_stream_s_copied_batch_once() {
        // Why: the cleaner's copy of a batch takes its place, and the old record is
        // dead until its segment drops. Repair reads a dormant stream from its summary
        // (`Store::asleep`): that read must pass over the dead record as the woken stream does,
        // or a peer is sent the batch twice.
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = dormant(&dir, 12);
        let old = s.lsns("s")[0];
        let r = log.reader().read(old).unwrap().unwrap();
        let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
        s.moved([(old, lsn, &r.meta, r.payload.len() as u32)]);
        log.seal_active().unwrap();
        s.absorb();
        s.checkpoint().unwrap();
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!s.in_ram("s"), "dormant");
        let id = batch("s", 1, 0).id.log;
        let seqs: Vec<u64> = (s.log_batches(&id, 0, 1 << 20).unwrap().into_iter())
            .map(|b| Batch::parse(b).unwrap().id.first_seq)
            .collect();
        assert_eq!(seqs, (0..12).collect::<Vec<_>>(), "the copy once");
        assert!(!s.in_ram("s"), "read out of RAM");
    }

    #[test]
    fn a_delete_across_the_cleaners_copy_leaves_the_copy_dead() {
        // Why: the cleaner checks a record is retained, awaits its copy's write, then tells
        // the store the batch moved. A delete in between forgot the batch: its copy has no
        // place to take. It must not stop the node (`moved` used to index the old record
        // without looking), nor be served from its new place; another stream's moves as ever.
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = dormant(&dir, 12);
        let copies = ["s", "filler"].map(|stream| {
            let old = s.lsns(stream)[0];
            let r = log.reader().read(old).unwrap().unwrap();
            assert!(s.retains(old, &r.meta));
            (old, r)
        });
        assert_eq!(s.set_floor("s", 2), 12);
        for (old, r) in &copies {
            let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
            s.moved([(*old, lsn, &r.meta, r.payload.len() as u32)]);
        }
        assert_eq!(s.tail(0, Some("s"), 1 << 20).unwrap().0.len(), 0);
        assert_eq!((s.stream_bytes("s"), s.totals().0), (0, 8));
        assert_eq!(s.tail(0, Some("filler"), 1 << 20).unwrap().0.len(), 8);
    }

    #[test]
    fn a_floors_record_stored_and_not_applied_is_applied_when_the_node_next_starts() {
        // Why: a node applies a delete when its record becomes durable there. A node that
        // stored the record and did not apply it (its stream's summary did not read at that
        // moment; a node of a version before deletes stores the record as any batch) has a
        // checkpoint that covers the record, so the replay passes over it. Without another
        // look at the floors' records it holds, that node would serve the stream for good.
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = dormant(&dir, 12);
        // (the floors' stream is in RAM from here)
        let first = floor_batch(0, "elsewhere", 5);
        assert!(matches!(s.reserve(&first), Reserve::New));
        log_it(&mut log, &s, &first);
        s.db.set_failpoint(Some("summary:read"));
        let f = floor_batch(1, "s", 2);
        assert!(matches!(s.reserve(&f), Reserve::New));
        log_it(&mut log, &s, &f);
        s.db.set_failpoint(None);
        s.checkpoint().unwrap();
        assert_eq!(
            (s.floor("s"), s.tail(0, Some("s"), 1 << 20).unwrap().0.len()),
            (0, 12),
            "stored, not applied"
        );
        let db = s.db.share();
        drop(s);
        let s = Store::open(log.reader(), db).unwrap();
        // (a stream whose summary already holds its floor is not loaded to learn so)
        let in_ram = s.streams_in_ram();
        assert!(!in_ram.contains(&"elsewhere".to_string()), "{in_ram:?}");
        assert_eq!(
            (s.floor("s"), s.tail(0, Some("s"), 1 << 20).unwrap().0.len()),
            (2, 0)
        );
        assert_eq!((s.floor("elsewhere"), s.floor("filler")), (5, 0));
        assert!(matches!(s.reserve(&batch("s", 1, 12)), Reserve::Expired));
    }

    #[test]
    fn a_feed_waits_at_a_stream_whose_summary_does_not_read() {
        // Why: the feed of every stream reads a dormant stream's floors from its summary. If
        // that read fails, the stream may be deleted for all the feed knows, or not: serving
        // its records could serve what a delete covered, and passing over them would skip
        // them for a subscriber for good. The feed stops at the record and serves it, or
        // not, once the summary reads.
        let dir = tempfile::tempdir().unwrap();
        let (_log, s) = dormant(&dir, 12);
        assert_eq!(s.set_floor("s", 2), 12);
        s.checkpoint().unwrap();
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        s.db.set_failpoint(Some("summary:read"));
        let (fed, next) = s.tail(0, None, 1 << 20).unwrap();
        assert_eq!((fed.len(), next), (0, 0));
        s.db.set_failpoint(None);
        let (fed, next) = s.tail(0, None, 1 << 20).unwrap();
        assert!(next > 12 && !fed.is_empty());
        assert!(fed.iter().all(|b| b.id.log.stream == "filler"));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        /// Why: a delete must delete exactly the writer logs below its epoch, for good: what
        /// the node holds of them (in RAM, in absorbed segments, out of RAM), what was reserved
        /// before it and lands after, what a restart replays, and whatever is handed to the
        /// node later. And nothing else: the logs at or above it, and other streams.
        #[test]
        fn a_delete_forgets_the_logs_below_its_epoch_for_good_and_nothing_else(small: bool, ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let mut c = icecore_storage::Config::new(dir.path().join("log"));
            c.segment_size = if small { 4096 + 400 } else { 1 << 20 };
            c.spares = 0;
            let mut log_ = icecore_storage::Log::open(c).unwrap();
            let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
            let mut s = Store::open(log_.reader(), db).unwrap();
            // another stream, never deleted
            let other = batch("t", 1, 0);
            prop_assert!(matches!(s.reserve(&other), Reserve::New));
            log_it(&mut log_, &s, &other);
            // the reference: (epoch, seq) -> durable, and the floor
            let mut held: BTreeMap<(u64, u64), bool> = BTreeMap::new();
            let (mut floor, mut pending, mut deletes) = (0u64, Vec::<Batch>::new(), 0u64);
            let size = batch("s", 1, 0).bytes.len() as u64;
            for op in ops {
                match op {
                    Op::Reserve(epoch, seq) => {
                        let b = batch("s", epoch, seq);
                        let want = match held.get(&(epoch, seq)) {
                            _ if epoch < floor => "expired",
                            Some(_) => "dup",
                            None => "new",
                        };
                        let got = match s.reserve(&b) {
                            Reserve::New => "new",
                            Reserve::Duplicate(_) => "dup",
                            Reserve::Expired => "expired",
                            _ => "other",
                        };
                        prop_assert_eq!(got, want, "epoch {} seq {} floor {}", epoch, seq, floor);
                        if want == "new" {
                            held.insert((epoch, seq), false);
                            pending.push(b);
                        }
                    }
                    Op::Durable(i) if !pending.is_empty() => {
                        let b = pending.remove(i.index(pending.len()));
                        log_it(&mut log_, &s, &b);
                        let k = (b.id.log.epoch, b.id.first_seq);
                        // reserved before the floor arrived: logged, and deleted with its log
                        if k.0 < floor {
                            held.remove(&k);
                        } else {
                            held.insert(k, true);
                        }
                    }
                    Op::Delete(epoch) => {
                        // as the node deletes: a record of the floors' stream, applied as it
                        // becomes durable (a second stream's too, and events that are none)
                        let log = LogId { stream: FLOORS.into(), writer: "node-0".into(), epoch: 1 };
                        let evs = [encode_floor("s", epoch), encode_floor("new", 9), b"short".to_vec(),
                            encode_floor("", 9), encode_floor("__own", 9)];
                        let evs: Vec<(u64, &[u8])> = evs.iter().map(|e| (0, &e[..])).collect();
                        let b = Batch::parse(Batch::encode(&log, 8 * deletes, &evs).unwrap()).unwrap();
                        let r = s.reserve(&b);
                        prop_assert!(matches!(r, Reserve::New), "{}", match r {
                            Reserve::Duplicate(_) => "dup".into(),
                            Reserve::Conflict(e) | Reserve::Error(e) => e,
                            _ => "expired".to_string(),
                        });
                        log_it(&mut log_, &s, &b);
                        deletes += 1;
                        floor = floor.max(epoch);
                        // (a pending one stays reserved until it is durable or the node restarts)
                        held.retain(|k, d| !*d || k.0 >= floor);
                    }
                    Op::Doze => {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                    }
                    Op::Crash(logged) => {
                        // one reserved batch reached the log before the crash: the replay
                        // finds it, and settles it as if it had become durable
                        if let Some(b) = pending.first().filter(|_| logged) {
                            write(&mut log_, b, false);
                            let k = (b.id.log.epoch, b.id.first_seq);
                            held.insert(k, k.0 >= floor);
                        }
                        let db = s.db.share();
                        drop(s);
                        s = Store::open(log_.reader(), db).unwrap();
                        // (the floor is back: from its summary, or from its record replayed)
                        pending.clear();
                        held.retain(|_, d| *d);
                    }
                    _ => {}
                }
                prop_assert_eq!(s.floor("s"), floor);
                let durable: Vec<(u64, u64)> = held.iter().filter(|x| *x.1).map(|x| *x.0).collect();
                // served: by identity, by the feed in log order, by the event-time read
                for epoch in 1..4 {
                    for seq in 0..4 {
                        let id = batch("s", epoch, seq).id;
                        prop_assert_eq!(s.get(&id).is_some(), durable.contains(&(epoch, seq)), "{:?}", id);
                    }
                }
                let mut fed: Vec<(u64, u64)> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
                    .map(|b| (b.id.log.epoch, b.id.first_seq))
                    .collect();
                fed.sort_unstable();
                prop_assert_eq!(&fed, &durable, "the feed");
                prop_assert_eq!(s.read("s", 0, 1000).unwrap().0.len(), durable.len(), "the event-time read");
                // counted: the stream's bytes, the node's batches (the other stream's one too)
                prop_assert_eq!(s.stream_bytes("s"), size * durable.len() as u64);
                prop_assert_eq!(s.totals().0, durable.len() as u64 + 1 + deletes);
                if deletes > 0 {
                    prop_assert_eq!((s.floor("new"), s.floor(""), s.floor("__own")), (9, 0, 0));
                }
                prop_assert!(s.get(&other.id).is_some(), "another stream's");
                // a deleted log's frontier lacks nothing: repair asks no peer for it
                for f in s.frontiers(Some("s")).iter().filter(|f| f.log.epoch < floor) {
                    prop_assert_eq!(f.contiguous, f.high, "{:?}", f);
                }
            }
        }
    }
}

/// Model-based test of giving a stream up (`Store::release`, the Placement model in crates/models/src/mesh_b.rs) against a
/// reference: the batches reserved and durable, at the last checkpoint and since.
#[cfg(test)]
mod model_release {
    use super::*;
    use crate::proto::{batch_crc, encode_log_key};
    use icecore_storage::record::Meta;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// a batch of the log with this epoch, at this sequence
        Reserve(u64, u64),
        Durable(prop::sample::Index),
        Release,
        /// absorbed, a checkpoint, then every stream that can leaves RAM
        Doze,
        /// a crash and a restart: the checkpoint, then the log past it. `true`: a reserved
        /// batch had reached the log, and was not marked durable yet
        Crash(bool),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                5 => (1u64..3, 0u64..4).prop_map(|(e, q)| Op::Reserve(e, q)),
                5 => any::<prop::sample::Index>().prop_map(Op::Durable),
                3 => Just(Op::Release),
                2 => Just(Op::Doze),
                1 => any::<bool>().prop_map(Op::Crash),
            ],
            1..40,
        )
    }

    pub(super) fn batch(stream: &str, epoch: u64, seq: u64) -> Batch {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        };
        Batch::parse(Batch::encode(&log, seq, &[(seq, &[7u8; 30][..])]).unwrap()).unwrap()
    }

    pub(super) fn write(log: &mut icecore_storage::Log, b: &Batch) -> (Lsn, Meta) {
        let m = Meta {
            key: encode_log_key(&b.id.log),
            first_seq: b.id.first_seq,
            count: b.count,
            tag: batch_crc(&b.bytes),
            time_ms: log.next_lsn(),
            accept_ms: log.next_lsn(),
        };
        (log.append(&[(m.clone(), &b.bytes[..])]).unwrap(), m)
    }

    pub(super) fn log_it(log: &mut icecore_storage::Log, s: &Store, b: &Batch) -> (Lsn, Meta) {
        let (lsn, m) = write(log, b);
        s.mark_durable(b, lsn);
        (lsn, m)
    }

    pub(super) fn open(dir: &tempfile::TempDir, small: bool) -> (icecore_storage::Log, Store) {
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        c.segment_size = if small { 4096 + 400 } else { 1 << 20 };
        c.spares = 0;
        let log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        (log, s)
    }

    /// Why: a node gives a stream up on the word of the nodes that vouched for what it held
    /// when it asked. A batch it took since was vouched for by no one, and a write in flight
    /// would complete into a stream that is gone: in both cases nothing may be given up
    /// (the Placement model in crates/models/src/mesh_b.rs, Recompare and Quiesce).
    #[test]
    fn a_stream_is_given_up_only_as_it_was_found_and_with_no_write_of_it_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        assert_eq!(s.held("s"), None, "nothing is known of it");
        assert!(!s.release("s", (0, 0)));
        for seq in 0..2 {
            assert!(matches!(s.reserve(&batch("s", 1, seq)), Reserve::New));
            log_it(&mut log, &s, &batch("s", 1, seq));
        }
        let size = batch("s", 1, 0).bytes.len() as u64;
        let found = s.held("s").unwrap();
        assert_eq!(found, (2, 2 * size));
        // a batch taken since
        assert!(matches!(s.reserve(&batch("s", 1, 2)), Reserve::New));
        assert_eq!(s.held("s"), None, "a write in flight");
        assert!(!s.release("s", found), "with a write in flight");
        log_it(&mut log, &s, &batch("s", 1, 2));
        assert!(!s.release("s", found), "not what was found");
        assert_eq!(s.held("s"), Some((3, 3 * size)));
        // fewer bytes for as many batches is not what was found either
        assert!(!s.release("s", (3, 3 * size - 1)));
        assert!(s.release("s", (3, 3 * size)));
        assert_eq!(s.held("s"), Some((0, 0)));
        assert!(
            s.release("s", (0, 0)),
            "nothing left of it is given up again"
        );
    }

    /// Why: a stream out of RAM is given up by reading its summary first. If that read
    /// fails nothing is known of the stream, and nothing of it may be given up: its nodes
    /// vouched for what the caller found, which the store cannot compare with.
    #[test]
    fn a_stream_whose_summary_does_not_read_is_not_given_up() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        for (stream, seq) in (0..12)
            .map(|q| ("s", q))
            .chain((0..8).map(|q| ("filler", q)))
        {
            let b = batch(stream, 1, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(&mut log, &s, &b);
        }
        s.absorb();
        s.checkpoint().unwrap();
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!s.streams_in_ram().contains(&"s".to_string()), "out of RAM");
        let found = s.held("s").unwrap();
        assert_eq!(found.0, 12);
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        s.db.set_failpoint(Some("summary:read"));
        assert!(!s.release("s", found));
        s.db.set_failpoint(None);
        assert_eq!(s.held("s"), Some(found));
        assert!(s.release("s", found));
        assert_eq!(s.tail(0, Some("s"), 1 << 20).unwrap().0.len(), 0);
    }

    /// Why: what a node gave up must stay given up in every place its records are still read
    /// from: the cleaner must not copy them forward, a node handing off again must not list
    /// them, and a delete of the stream must still hold, since the stream may come back.
    #[test]
    fn what_was_given_up_is_not_copied_or_listed_and_a_delete_of_it_still_holds() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        let mut at = vec![];
        for (epoch, seq) in [(1, 0), (2, 0), (2, 1)] {
            let b = batch("s", epoch, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            at.push(log_it(&mut log, &s, &b));
        }
        assert_eq!(s.set_floor("s", 2), 1);
        let l2 = batch("s", 2, 0).id.log;
        let ident = |seq| batch("s", 2, seq).ident;
        assert_eq!(
            s.ids(&l2, 0, 10),
            Ok(vec![(0, 1, ident(0)), (1, 1, ident(1))])
        );
        assert_eq!(
            s.ids(&l2, 1, 10),
            Ok(vec![(1, 1, ident(1))]),
            "from a sequence"
        );
        assert_eq!(
            s.ids(&l2, 0, 1),
            Ok(vec![(0, 1, ident(0))]),
            "at most so many"
        );
        assert_eq!(
            s.ids(&batch("s", 9, 0).id.log, 0, 10),
            Ok(vec![]),
            "an unknown log"
        );
        assert!(s.release("s", s.held("s").unwrap()));
        assert!(at.iter().all(|(lsn, m)| !s.retains(*lsn, m)));
        assert_eq!(s.ids(&l2, 0, 10), Ok(vec![]));
        assert_eq!(s.floor("s"), 2, "the delete still holds");
        assert!(matches!(s.reserve(&batch("s", 1, 0)), Reserve::Expired));
        // and the batches are taken again, whole: frontiers from nothing
        for f in s.frontiers(Some("s")) {
            assert_eq!((f.contiguous, f.high), (0, 0), "{f:?}");
        }
        let b = batch("s", 2, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let again = log_it(&mut log, &s, &b);
        assert!(s.retains(again.0, &again.1), "the copy taken since");
        assert!(!s.retains(at[1].0, &at[1].1), "not the one given up");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        /// Why: a stream given up must be gone as if the node had never held it: nothing of
        /// it served by identity, by the feed, by a read or to the cleaner, in RAM, in
        /// absorbed segments and out of RAM; its batches taken again afterwards, whole. A
        /// crash before the next checkpoint may bring back what the checkpoint held (the node
        /// then hands it off again), and never half of it.
        #[test]
        fn a_stream_given_up_is_gone_and_is_taken_again_whole(small: bool, ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log_, mut s) = open(&dir, small);
            // another stream, never given up
            let other = batch("t", 1, 0);
            prop_assert!(matches!(s.reserve(&other), Reserve::New));
            log_it(&mut log_, &s, &other);
            // the reference: (epoch, seq) -> durable; what a restart finds: the durable ones
            // at the last checkpoint, and those logged since
            let mut held: BTreeMap<(u64, u64), bool> = BTreeMap::new();
            let mut pending = Vec::<Batch>::new();
            let mut at_checkpoint: BTreeSet<(u64, u64)> = BTreeSet::new();
            let mut since: BTreeSet<(u64, u64)> = BTreeSet::new();
            // the node knows of the stream once it was handed a batch of it (now, at the
            // last checkpoint)
            let mut known = (false, false);
            let size = batch("s", 1, 0).bytes.len() as u64;
            for op in ops {
                match op {
                    Op::Reserve(epoch, seq) => {
                        let b = batch("s", epoch, seq);
                        let want = if held.contains_key(&(epoch, seq)) { "dup" } else { "new" };
                        let got = match s.reserve(&b) {
                            Reserve::New => "new",
                            Reserve::Duplicate(_) => "dup",
                            _ => "other",
                        };
                        prop_assert_eq!(got, want, "epoch {} seq {}", epoch, seq);
                        known.0 = true;
                        if want == "new" {
                            held.insert((epoch, seq), false);
                            pending.push(b);
                        }
                    }
                    Op::Durable(i) if !pending.is_empty() => {
                        let b = pending.remove(i.index(pending.len()));
                        log_it(&mut log_, &s, &b);
                        let k = (b.id.log.epoch, b.id.first_seq);
                        held.insert(k, true);
                        since.insert(k);
                    }
                    Op::Release => {
                        let n = held.len() as u64;
                        // (a write in flight, or a stream it was never handed: nothing is
                        // found, and nothing is given up)
                        let whole = known.0 && pending.is_empty();
                        let found = s.held("s");
                        prop_assert_eq!(found, whole.then_some((n, n * size)));
                        let gave = s.release("s", found.unwrap_or((n, n * size)));
                        prop_assert_eq!(gave, whole);
                        if gave {
                            held.clear();
                            for f in s.frontiers(Some("s")) {
                                prop_assert_eq!((f.contiguous, f.high), (0, 0), "{:?}", f);
                            }
                        }
                    }
                    Op::Doze => {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                        at_checkpoint = held.iter().filter(|x| *x.1).map(|x| *x.0).collect();
                        since.clear();
                        known.1 = known.0;
                    }
                    Op::Crash(logged) => {
                        if let Some(b) = pending.first().filter(|_| logged) {
                            write(&mut log_, b);
                            since.insert((b.id.log.epoch, b.id.first_seq));
                        }
                        let db = s.db.share();
                        drop(s);
                        s = Store::open(log_.reader(), db).unwrap();
                        pending.clear();
                        // what the checkpoint held, and the records logged since: a release
                        // after the checkpoint is undone, whole
                        held = at_checkpoint.union(&since).map(|k| (*k, true)).collect();
                        known.0 = known.1 || !since.is_empty();
                    }
                    _ => {}
                }
                let durable: Vec<(u64, u64)> = held.iter().filter(|x| *x.1).map(|x| *x.0).collect();
                for epoch in 1..3 {
                    for seq in 0..4 {
                        let id = batch("s", epoch, seq).id;
                        prop_assert_eq!(s.get(&id).is_some(), durable.contains(&(epoch, seq)), "{:?}", id);
                    }
                    let log = batch("s", epoch, 0).id.log;
                    let listed: Vec<(u64, u64)> = (s.ids(&log, 0, 100).unwrap().iter())
                        .map(|x| (epoch, x.0))
                        .collect();
                    let want: Vec<(u64, u64)> = (durable.iter().filter(|k| k.0 == epoch).copied()).collect();
                    prop_assert_eq!(listed, want, "the log's batches");
                }
                let mut fed: Vec<(u64, u64)> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
                    .map(|b| (b.id.log.epoch, b.id.first_seq))
                    .collect();
                fed.sort_unstable();
                prop_assert_eq!(&fed, &durable, "the feed");
                prop_assert_eq!(s.read("s", 0, 1000).unwrap().0.len(), durable.len(), "the event-time read");
                prop_assert_eq!(s.stream_bytes("s"), size * durable.len() as u64);
                prop_assert_eq!(s.totals().0, durable.len() as u64 + 1);
                prop_assert!(s.get(&other.id).is_some(), "another stream's");
            }
        }
    }
}

/// Model-based test of a stream's own retention (`Store::trim_stream`) against a reference: its
/// batches oldest first, and what an age limit or a byte limit forgets of them.
#[cfg(test)]
mod model_trim {
    use super::*;
    use crate::proto::{batch_crc, encode_log_key};
    use icecore_storage::record::Meta;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// a batch logged this many ms after the last
        Append(u64),
        Absorb,
        /// one hold of the lock of an absorb under way: at most this many batches leave RAM
        AbsorbSome(usize),
        /// a checkpoint, then every stream that can leaves RAM
        Doze,
        /// forget what is older than this, at a time this long after the newest batch's
        Age(u64, u64),
        /// forget the oldest while the stream holds more than this many batches' bytes
        Bytes(u64),
        /// the cleaner copies the oldest batch of the oldest sealed segment forward; `true`:
        /// a read's trim forgets the whole stream while the copy is being written
        Copy(bool),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                6 => (0u64..30).prop_map(Op::Append),
                2 => Just(Op::Absorb),
                3 => (1usize..4).prop_map(Op::AbsorbSome),
                2 => Just(Op::Doze),
                3 => (0u64..120, 0u64..60).prop_map(|(a, n)| Op::Age(a, n)),
                2 => (0u64..12).prop_map(Op::Bytes),
                3 => any::<bool>().prop_map(Op::Copy),
            ],
            1..40,
        )
    }

    /// Why: a read asks for a trim before it is served, so a trim must forget exactly what the
    /// limits say (never a batch within them, always every batch past them, wherever it is: in
    /// RAM, in a sealed segment, out of RAM, copied forward with its old time), and must know
    /// when nothing is due without reading an index again: asked twice, the second answer is
    /// none and costs no index read. And a batch a trim forgets while the cleaner writes its
    /// copy is not served from the copy, and holds no reader up.
    fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        (c.segment_size, c.spares) = (4096 + 400, 0);
        let mut log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        let id = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        // the reference: (append time, sequence) retained, oldest first
        let mut held: std::collections::VecDeque<(u64, u64)> = Default::default();
        let (mut time, mut seq, mut size) = (1_000u64, 0u64, 0u64);
        let reads = |s: &Store| s.inner.lock().reads.get();
        for op in ops {
            let trim = match op {
                Op::Append(dt) => {
                    time += dt;
                    let b =
                        Batch::parse(Batch::encode(&id, seq, &[(seq, &[7u8; 30][..])]).unwrap())
                            .unwrap();
                    size = b.bytes.len() as u64;
                    prop_assert!(matches!(s.reserve(&b), Reserve::New));
                    let m = Meta {
                        key: encode_log_key(&id),
                        first_seq: seq,
                        count: 1,
                        tag: batch_crc(&b.bytes),
                        time_ms: time,
                        accept_ms: time,
                    };
                    let lsn = log.append(&[(m, &b.bytes[..])]).unwrap();
                    s.mark_durable(&b, lsn);
                    held.push_back((time, seq));
                    seq += 1;
                    None
                }
                Op::Absorb => {
                    s.absorb();
                    None
                }
                Op::AbsorbSome(n) => {
                    s.absorb_some(n);
                    None
                }
                Op::Doze => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(
                        Dormancy {
                            idle_ms: 0,
                            budget: 0,
                        },
                        0,
                    );
                    None
                }
                Op::Copy(raced) => {
                    s.absorb();
                    let sealed = log.segments().0;
                    let kept: Vec<Kept> = (sealed.iter().filter(|g| g.end <= s.absorbed_end()))
                        .flat_map(|g| s.retained(&[g.base], &["s"], 0).into_values().flatten())
                        .take(1)
                        .collect();
                    for k in kept {
                        let r = log.reader().read(k.lsn).unwrap().unwrap();
                        prop_assert!(s.retains(k.lsn, &r.meta));
                        let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
                        if raced {
                            prop_assert_eq!(s.trim_stream("s", Some(0), None, 0), held.len());
                            held.clear();
                        }
                        s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
                    }
                    None
                }
                Op::Age(max, later) => Some((None, Some(max), time + later)),
                Op::Bytes(n) => Some((Some(n * size), None, 0)),
            };
            if let Some((bytes, age, now)) = trim {
                let mut gone = 0;
                while let Some(&(t, _)) = held.front() {
                    let over = bytes.is_some_and(|m| held.len() as u64 * size > m)
                        || age.is_some_and(|a| now.saturating_sub(t) > a);
                    if !over {
                        break;
                    }
                    held.pop_front();
                    gone += 1;
                }
                prop_assert_eq!(
                    s.trim_stream("s", bytes, age, now),
                    gone,
                    "{:?} {:?} at {}",
                    bytes,
                    age,
                    now
                );
                let r = reads(&s);
                prop_assert_eq!(s.trim_stream("s", bytes, age, now), 0, "asked again");
                prop_assert_eq!(reads(&s), r, "asked again: no index read");
            }
            let mut served: Vec<u64> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
                .map(|b| b.id.first_seq)
                .collect();
            served.sort_unstable();
            prop_assert_eq!(&served, &held.iter().map(|x| x.1).collect::<Vec<_>>());
            prop_assert_eq!(s.stream_bytes("s"), held.len() as u64 * size);
            // a reader wherever it stands, behind the trim too (a position committed before
            // retention passed it), reads what is retained from there on
            for from in [0, seq / 2] {
                let (mut c, mut got) = (Cursor::from([(id.clone(), from)]), vec![]);
                loop {
                    let (bs, next) = s.read_cursor("s", &c, 1 << 20).unwrap();
                    if bs.is_empty() {
                        break;
                    }
                    got.extend(
                        bs.into_iter()
                            .map(|b| Batch::parse(b).unwrap().id.first_seq),
                    );
                    c = next;
                }
                let want: Vec<u64> = served.iter().copied().filter(|&x| x >= from).collect();
                prop_assert_eq!(got, want, "a reader from {}", from);
            }
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        #[test]
        fn a_trim_forgets_exactly_what_its_limits_say_and_asked_again_reads_nothing(ops in ops()) {
            run(ops)?;
        }
    }

    /// The paths the model reaches only now and then, each time.
    #[test]
    fn a_trim_races_the_cleaner_and_stops_inside_a_segment() {
        use Op::*;
        let filled = || (0..10).map(|_| Append(10));
        // a batch forgotten while its copy is written, then more appended and read
        run(filled()
            .chain([Copy(true), Append(1), Append(1), Absorb, Bytes(1)])
            .collect())
        .unwrap();
        // a copy forward, then age limits that stop inside a sealed segment, asked again
        run(filled()
            .chain([
                Copy(false),
                Age(75, 0),
                Age(75, 0),
                Doze,
                Age(30, 0),
                Bytes(2),
            ])
            .collect())
        .unwrap();
    }
}

/// Model-based test of dormant streams: two stores over two logs written alike, one of them
/// putting its streams out of RAM, failing checkpoints and reads, and crashing back to its last
/// checkpoint; after every step both answer every query alike (docs/ARCHITECTURE.md, "Dormant
/// streams"; the Dormant model in crates/models/src/store.rs).
#[cfg(test)]
mod model_dormant {
    use super::*;
    use crate::proto::{batch_crc, encode_log_key};
    use icecore_storage::record::Meta;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// stream, writer, first_seq, count, content variant
        Reserve(usize, usize, u64, u32, u8),
        Durable(usize),
        /// a reservation written to both logs, not yet marked durable
        Write(usize),
        /// a written one marked durable (in any order: past `contiguous` until the earlier are)
        Mark(usize),
        Fail(usize),
        Absorb,
        /// retention as the node runs it: the second store's checkpoint, then the oldest sealed
        /// segments dropped from both logs, then the stores trimmed to the new first LSN
        Retain(usize),
        /// a floor inside a segment (no drop), and the second store's checkpoint after it; with
        /// `true` its streams leave RAM first (they catch up when they wake: `reconcile`)
        TrimMid(usize, bool),
        /// a stream's own retention to this many batches' bytes, and the second store's
        /// checkpoint after it (as a retention pass)
        TrimStream(usize, u64),
        /// the second store: a checkpoint, then every stream that can leaves RAM
        Doze,
        /// the second store between passes: absorbed, written, then relieved to a budget of
        /// this many streams of two logs, keeping one of the two streams, or none
        Relieve(usize, Option<usize>),
        /// the second store: a checkpoint that fails before or after it is durable
        FailCheckpoint(bool),
        /// the second store: an eviction while a checkpoint is in flight (none leaves), then
        /// the checkpoint written, or failed in its sync
        InFlight(bool),
        /// the second store: reads of its summaries fail meanwhile
        FailRead(usize, usize),
        /// the second store: a crash, back to its checkpoint and the log past it
        Crash,
        /// a stream deleted below an epoch (writer `a` is epoch 1, `b` epoch 2)
        Delete(usize, u64),
        /// the second store collects a checkpoint (its logs that hold nothing retire), then a
        /// batch of this stream, writer and sequence is taken and durable, then the checkpoint
        /// is written (the Retire model in crates/models/src/store.rs, Collect, Write, Commit). With `true` a checkpoint
        /// before: the batch's log may be retired, and comes back from its record (the queries
        /// after each step bring every log back; a crash next replays the batch: Crash with
        /// `RestoreOnReplay`)
        Retiring(usize, usize, u64, bool),
        /// the second store's checkpoint (its logs that hold nothing retire), the stream given
        /// up if no write of it is in flight, and the checkpoint again (the retired logs'
        /// records are void from then on: `BySince`)
        Release(usize),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                6 => (0usize..2, 0usize..2, 0u64..8, 1u32..3, 0u8..2)
                    .prop_map(|(s, w, q, n, v)| Op::Reserve(s, w, q, n, v)),
                1 => (0usize..2, 1u64..4).prop_map(|(s, e)| Op::Delete(s, e)),
                5 => any::<usize>().prop_map(Op::Durable),
                1 => any::<usize>().prop_map(Op::Fail),
                2 => Just(Op::Absorb),
                1 => any::<usize>().prop_map(Op::Retain),
                1 => (any::<usize>(), any::<bool>()).prop_map(|(i, d)| Op::TrimMid(i, d)),
                2 => any::<usize>().prop_map(Op::Write),
                2 => any::<usize>().prop_map(Op::Mark),
                1 => (0usize..2, 0u64..6).prop_map(|(s, n)| Op::TrimStream(s, n)),
                3 => Just(Op::Doze),
                3 => (0usize..3, proptest::option::of(0usize..2)).prop_map(|(n, k)| Op::Relieve(n, k)),
                1 => any::<bool>().prop_map(Op::FailCheckpoint),
                1 => any::<bool>().prop_map(Op::InFlight),
                1 => (0usize..2, 0usize..2).prop_map(|(s, w)| Op::FailRead(s, w)),
                2 => Just(Op::Crash),
                2 => (0usize..2, 0usize..2, 0u64..8, any::<bool>())
                    .prop_map(|(s, w, q, c)| Op::Retiring(s, w, q, c)),
                1 => (0usize..2).prop_map(Op::Release),
            ],
            1..40,
        )
    }

    fn log(s: usize, w: usize) -> LogId {
        LogId {
            stream: ["s", "t"][s].into(),
            writer: ["a", "b"][w].into(),
            epoch: 1 + w as u64,
        }
    }

    fn batch(l: &LogId, seq: u64, n: u32, v: u8) -> Batch {
        let p = [v; 40];
        let evs: Vec<(u64, &[u8])> = (0..n).map(|i| (seq + i as u64, &p[..])).collect();
        Batch::parse(Batch::encode(l, seq, &evs).unwrap()).unwrap()
    }

    fn kind(r: Reserve) -> &'static str {
        match r {
            Reserve::New => "new",
            Reserve::Duplicate(_) => "dup",
            Reserve::Conflict(_) => "conflict",
            Reserve::Closed(_) => "closed",
            Reserve::Expired => "expired",
            Reserve::Error(_) => "error",
        }
    }

    /// What every query answers.
    fn answers(s: &Store) -> Vec<String> {
        // first, while dormant streams are dormant: the floors of their absorbed batches
        let all: Vec<BatchId> = s
            .tail(0, None, 1 << 20)
            .unwrap()
            .0
            .into_iter()
            .map(|b| b.id)
            .collect();
        let f = s.frontiers(None);
        let known: BTreeSet<LogId> = f.iter().map(|f| f.log.clone()).collect();
        // (a log only a failed reservation made is in RAM until a crash forgets it)
        let mut live: Vec<_> = s.live_start(None).1.into_iter().collect();
        live.retain(|x| known.contains(&x.0));
        live.sort();
        let mut v = vec![
            format!("{:?} {f:?}", s.totals()),
            format!("{} {live:?}", s.durable_len()),
            // (a peer's repair: before anything below wakes a dormant stream)
            format!(
                "{:?}",
                s.inventory(0, 1 << 10, 1 << 10, |_, _| false).unwrap()
            ),
        ];
        let only = |mut c: Cursor| {
            c.retain(|l, _| known.contains(l));
            c
        };
        // the listings first, while retired logs are out of RAM (a lookup brings one back)
        for stream in ["s", "t"] {
            v.push(format!(
                "{stream} {:?} {:?}",
                only(s.cursor_at(stream, 0)),
                only(s.cursor_at(stream, u64::MAX)),
            ));
        }
        // a peer's repair fetching, while dormant streams are dormant (read from their
        // summaries): each log from every sequence, and its stream expired first (by
        // limits never due, and an age every batch is past)
        for stream in ["s", "t"] {
            let quiet = s.trim_stream(stream, Some(u64::MAX), Some(u64::MAX), now_ms());
            v.push(format!("{stream} {quiet} {}", s.due(stream, 0, u64::MAX)));
        }
        for l in (0..2).flat_map(|s| (0..2).map(move |w| log(s, w))) {
            for seq in 0..10 {
                let got: Vec<u64> = (s.log_batches(&l, seq, 1 << 20).unwrap().into_iter())
                    .map(|b| Batch::parse(b).unwrap().id.first_seq)
                    .collect();
                v.push(format!("{l:?} {seq} {got:?}"));
            }
        }
        for l in (0..2).flat_map(|s| (0..2).map(move |w| log(s, w))) {
            for seq in 0..10 {
                let id = BatchId {
                    log: l.clone(),
                    first_seq: seq,
                };
                let got: Vec<u64> = (s.log_batches(&l, seq, 1 << 20).unwrap().into_iter())
                    .map(|b| Batch::parse(b).unwrap().id.first_seq)
                    .collect();
                v.push(format!(
                    "{seq} {} {:?} {:?} {got:?}",
                    s.has(&id, 0),
                    s.get(&id).map(|b| b.ident),
                    s.durable_below(&l, seq, s.durable_len()),
                ));
            }
            v.push(format!("{:?}", s.frontier(&l)));
        }
        for stream in ["s", "t"] {
            let (bs, c) = s.read_cursor(stream, &Cursor::new(), 1 << 20).unwrap();
            let c = only(c);
            let ids: Vec<BatchId> = bs
                .into_iter()
                .map(|b| Batch::parse(b).unwrap().id)
                .collect();
            let tail: Vec<BatchId> = (s.tail(0, Some(stream), 1 << 20).unwrap().0.into_iter())
                .map(|b| b.id)
                .collect();
            v.push(format!("{stream} {ids:?} {c:?} {tail:?}"));
            v.push(format!(
                "{stream} {:?} {:?} {}",
                only(s.cursor_at(stream, 0)),
                only(s.cursor_at(stream, u64::MAX)),
                s.stream_bytes(stream)
            ));
            let mut live: Vec<_> = s.live_start(Some(stream)).1.into_iter().collect();
            live.retain(|x| known.contains(&x.0));
            live.sort();
            v.push(format!("{stream} {live:?} {:?}", s.frontiers(Some(stream))));
            let (ev, mut cov) = s.read(stream, 0, 1000).unwrap();
            cov.retain(|f| known.contains(&f.log));
            v.push(format!(
                "{stream} {} {cov:?} {:?}",
                ev.len(),
                s.lsns(stream)
            ));
        }
        v.push(format!("{all:?}"));
        v
    }

    fn open(dir: &tempfile::TempDir, name: &str) -> (icecore_storage::Log, Store) {
        let mut c = icecore_storage::Config::new(dir.path().join(name));
        c.segment_size = 4096 + 700; // sealed every few batches
        c.spares = 0;
        let log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join(format!("{name}.redb")), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        (log, s)
    }

    /// Why: a stream out of RAM must come back exactly as it was, whatever happened while it
    /// was out, and a crash at any point must come back to what the log and the last checkpoint
    /// say: an answer that differs is a duplicate accepted, a batch lost, a reader skipping or
    /// stalling.
    fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
        let dir = tempfile::tempdir().unwrap();
        let ((mut la, a), (mut lb, mut b)) = (open(&dir, "a"), open(&dir, "b"));
        let mut pending: Vec<Batch> = vec![];
        let mut written: Vec<(Batch, Lsn)> = vec![];
        let mut floors: BTreeMap<&str, u64> = BTreeMap::new();
        for op in ops {
            match op {
                Op::Delete(s, epoch) => {
                    let stream = ["s", "t"][s];
                    prop_assert_eq!(a.set_floor(stream, epoch), b.set_floor(stream, epoch));
                    let f = floors.entry(stream).or_insert(0);
                    *f = (*f).max(epoch);
                }
                Op::Reserve(s, w, seq, n, v) => {
                    let x = batch(&log(s, w), seq, n, v);
                    let (ka, kb) = (kind(a.reserve(&x)), kind(b.reserve(&x)));
                    prop_assert_eq!(ka, kb, "{:?}", x.id);
                    if ka == "new" {
                        pending.push(x);
                    }
                }
                Op::Release(s) => {
                    let stream = ["s", "t"][s];
                    b.checkpoint().unwrap();
                    // (a stream only a failed reservation made is known until a crash: one
                    // store may know it and the other not, holding nothing either way)
                    if let (Some(h), Some(g)) = (a.held(stream), b.held(stream)) {
                        prop_assert_eq!(h, g);
                        prop_assert_eq!(a.release(stream, h), b.release(stream, h));
                    }
                    // (as the node's hand-off: a checkpoint before it says it is done; a crash
                    // before that takes the stream back, and the hand-off gives it up again)
                    b.checkpoint().unwrap();
                }
                Op::Retiring(s, w, seq, before) => {
                    if before {
                        b.checkpoint().unwrap();
                    }
                    let p = b.begin_checkpoint();
                    let x = batch(&log(s, w), seq, 1, 0);
                    let (ka, kb) = (kind(a.reserve(&x)), kind(b.reserve(&x)));
                    prop_assert_eq!(ka, kb, "{:?}", x.id);
                    if ka == "new" {
                        let m = Meta {
                            key: encode_log_key(&x.id.log),
                            first_seq: x.id.first_seq,
                            count: x.count,
                            tag: batch_crc(&x.bytes),
                            time_ms: la.next_lsn(),
                            accept_ms: la.next_lsn(),
                        };
                        let lsn = la.append(&[(m.clone(), &x.bytes[..])]).unwrap();
                        prop_assert_eq!(lb.append(&[(m, &x.bytes[..])]).unwrap(), lsn);
                        a.mark_durable(&x, lsn);
                        b.mark_durable(&x, lsn);
                    }
                    b.end_checkpoint(p, Ok(())).unwrap();
                }
                Op::Durable(i) | Op::Write(i) if !pending.is_empty() => {
                    let x = pending.remove(i % pending.len());
                    // append times as the WAL gives them, but never equal (a floor of a
                    // stream's own retention is not compared across logs at one time)
                    let m = Meta {
                        key: encode_log_key(&x.id.log),
                        first_seq: x.id.first_seq,
                        count: x.count,
                        tag: batch_crc(&x.bytes),
                        time_ms: la.next_lsn(),
                        accept_ms: la.next_lsn(),
                    };
                    let lsn = la.append(&[(m.clone(), &x.bytes[..])]).unwrap();
                    prop_assert_eq!(lb.append(&[(m, &x.bytes[..])]).unwrap(), lsn);
                    if matches!(op, Op::Write(_)) {
                        written.push((x, lsn));
                    } else {
                        a.mark_durable(&x, lsn);
                        b.mark_durable(&x, lsn);
                    }
                }
                Op::Mark(i) if !written.is_empty() => {
                    let (x, lsn) = written.remove(i % written.len());
                    a.mark_durable(&x, lsn);
                    b.mark_durable(&x, lsn);
                }
                Op::Fail(i) if !pending.is_empty() => {
                    let x = pending.remove(i % pending.len());
                    a.mark_failed(&x.id);
                    b.mark_failed(&x.id);
                }
                Op::Absorb => {
                    a.absorb();
                    b.absorb();
                }
                Op::Retain(i) => {
                    // only absorbed segments, as the node: their batches are all durable
                    let sealed: Vec<Lsn> = (la.segments().0.into_iter())
                        .map(|x| x.end)
                        .filter(|&e| e <= a.absorbed_end().min(b.absorbed_end()))
                        .collect();
                    if !sealed.is_empty() {
                        let end = sealed[i % sealed.len()];
                        b.checkpoint().unwrap();
                        let floor = la.drop_until(end).unwrap();
                        prop_assert_eq!(lb.drop_until(end).unwrap(), floor);
                        a.trim(floor);
                        b.trim(floor);
                    }
                }
                Op::TrimMid(i, doze) => {
                    if doze {
                        b.checkpoint().unwrap();
                        b.evict(
                            Dormancy {
                                idle_ms: 0,
                                budget: 0,
                            },
                            0,
                        );
                    }
                    // (the node's floor never passes what is durable: it drops absorbed segments)
                    let floor = (i % (a.durable_len() as usize + 1)) as Lsn;
                    a.trim(floor);
                    b.trim(floor);
                    b.checkpoint().unwrap();
                }
                Op::TrimStream(s, n) => {
                    let max = Some(n * 300);
                    let stream = ["s", "t"][s];
                    prop_assert_eq!(
                        a.trim_stream(stream, max, None, 0),
                        b.trim_stream(stream, max, None, 0)
                    );
                    // the pass ends with a checkpoint (before it, a crash brings them back
                    // and the next pass forgets them again)
                    b.checkpoint().unwrap();
                }
                Op::Doze => {
                    b.checkpoint().unwrap();
                    b.evict(
                        Dormancy {
                            idle_ms: 0,
                            budget: 0,
                        },
                        0,
                    );
                }
                Op::Relieve(n, keep) => {
                    let keep = keep.map(|k| ["s", "t"][k]);
                    let budget = n * (STREAM_COST + 2 * LOG_COST);
                    // (both absorbed, as `Absorb`: the model compares a store whose streams
                    // leave RAM with one that keeps them, not a log's ranges in absorbed
                    // segments with its batches in RAM, which a never-held sequence inside a
                    // dropped range tells apart: spec/README.md, Not verified)
                    a.absorb();
                    b.absorb();
                    b.checkpoint().unwrap();
                    let kept = keep.filter(|k| b.inner.lock().streams.contains_key(*k));
                    b.relieve(budget, 0, keep);
                    // the budget holds, or every stream still in RAM is one that cannot leave:
                    // it has a batch in RAM (reserved, written, or in a segment not absorbed)
                    let g = b.inner.lock();
                    let held: usize = g.streams.values().map(cost).sum();
                    prop_assert_eq!(held, g.hot_bytes(), "what the streams in RAM cost");
                    // (and the stream kept, in RAM before, still is)
                    prop_assert!(
                        kept.is_none_or(|k| g.streams.contains_key(k)),
                        "{:?} left",
                        kept
                    );
                    let stay = |(n, s): (&String, &StreamLog)| {
                        Some(n.as_str()) == keep
                            || !s.order.is_empty()
                            || s.logs
                                .iter()
                                .any(|&ix| !g.logs[ix as usize].batches.is_empty())
                    };
                    prop_assert!(
                        held <= budget || g.streams.iter().all(stay),
                        "{} bytes of streams in RAM over a budget of {}, and one could leave",
                        held,
                        budget
                    );
                    drop(g);
                    prop_assert_eq!(b.over(budget), held > budget);
                }
                Op::InFlight(ok) => {
                    let p = b.begin_checkpoint();
                    prop_assert_eq!(
                        b.evict(
                            Dormancy {
                                idle_ms: 0,
                                budget: 0
                            },
                            0
                        ),
                        0
                    );
                    let synced = if ok {
                        Ok(())
                    } else {
                        Err(anyhow::anyhow!("sync"))
                    };
                    // nothing changed: nothing to write, whatever the log's sync did
                    let same = b.unchanged(&p);
                    prop_assert_eq!(b.end_checkpoint(p, synced).is_ok(), ok || same);
                }
                Op::FailCheckpoint(after) => {
                    let at = if after {
                        "summary:after_commit"
                    } else {
                        "summary:before_commit"
                    };
                    b.db.set_failpoint(Some(at));
                    let p = b.begin_checkpoint();
                    let same = b.unchanged(&p);
                    prop_assert_eq!(b.end_checkpoint(p, Ok(())).is_err(), !same);
                    b.db.set_failpoint(None);
                }
                Op::FailRead(s, w) => {
                    // a reservation past everything: refused (a dormant stream does not
                    // read) or new, and failed again on both
                    let x = batch(&log(s, w), 100, 1, 0);
                    b.db.set_failpoint(Some("summary:read"));
                    let _ = (
                        b.tail(0, None, 1 << 20).unwrap(),
                        b.get(&x.id),
                        b.cursor_at("s", 1),
                    );
                    let kb = kind(b.reserve(&x));
                    let _ = (b.frontiers(None), b.live_start(None));
                    b.db.set_failpoint(None);
                    prop_assert!(kb == "error" || kb == kind(a.reserve(&x)), "{}", kb);
                    a.mark_failed(&x.id);
                    b.mark_failed(&x.id);
                }
                Op::Crash => {
                    let db = b.db.share();
                    drop(b);
                    b = Store::open(lb.reader(), db).unwrap();
                    // what was only reserved is gone; what was written, recovered
                    for x in pending.drain(..) {
                        a.mark_failed(&x.id);
                    }
                    for (x, lsn) in written.drain(..) {
                        a.mark_durable(&x, lsn);
                    }
                    // (a floor set here is in no record: one set after the last checkpoint is
                    // set again, as the replay of its record would)
                    for (stream, &epoch) in &floors {
                        b.set_floor(stream, epoch);
                    }
                    a.absorb(); // as the restart does
                    b.absorb();
                }
                _ => {}
            }
            let (x, y) = (answers(&a), answers(&b));
            for (x, y) in x.iter().zip(&y) {
                prop_assert_eq!(x, y);
            }
        }
        Ok(())
    }

    /// Why (a case the model found, and CI's mutants at 7608e3a another like it): a write in
    /// flight held the lowest batch of a log below its floor at a trim, so the gap above it
    /// stayed, and was logged after the checkpoint. A restart that trimmed the log before its
    /// replay reached that batch forgot the gap; the trim waits for the whole replay.
    #[test]
    fn a_restart_keeps_a_gap_above_a_batch_logged_after_its_checkpoint() {
        use Op::*;
        let ops = vec![
            Retiring(0, 1, 2, false),
            Reserve(0, 1, 0, 1, 0),
            TrimMid(7142153610276973627, false),
            Durable(0),
            Crash,
        ];
        run(ops).unwrap();
        let ops = vec![
            Reserve(0, 0, 6, 1, 0),
            Reserve(0, 0, 0, 1, 0),
            Durable(10473125830073563388),
            Retiring(0, 0, 1, false),
            Reserve(0, 1, 0, 1, 0),
            TrimMid(980646779120162447, false),
            Durable(5990682476942971069),
            Crash,
            InFlight(true),
        ];
        run(ops).unwrap();
    }

    /// Why (a case the model found): a write held the lowest batch of a log below its floor
    /// when the stream's retention forgot the rest, so the gap below it stayed; then the write
    /// failed. The log held nothing below its floor, but kept the gap until its next trim, as
    /// a restarted node did not: it now goes when the write fails, and when a stream whose
    /// summary keeps such a gap wakes.
    #[test]
    fn a_gap_a_failed_write_held_goes_as_after_a_restart() {
        use Op::*;
        run(vec![
            Reserve(0, 0, 0, 1, 0),
            Reserve(1, 0, 0, 1, 0),
            Durable(0),
            Write(0),
            Retiring(0, 0, 1, false),
            Delete(0, 1),
            Reserve(1, 0, 4, 2, 0),
            Mark(0),
            Durable(0),
            Relieve(0, None),
            Reserve(1, 0, 1, 1, 0),
            TrimStream(1, 0),
            Crash,
            Retain(1499877005),
        ])
        .unwrap();
    }

    /// Why (a case the model found in CI, run 46084565951): the reference relieved with its
    /// batches in RAM, the other absorbed, then a whole segment dropped whose log's range held
    /// a sequence never logged: the documented ceiling of one range per segment
    /// (spec/README.md, Not verified), not dormancy. Both absorb now, as `Absorb` has them.
    #[test]
    fn a_relieve_absorbs_the_reference_too_so_a_dropped_range_reads_alike() {
        use Op::*;
        run(vec![
            Reserve(0, 0, 0, 1, 0),
            Reserve(0, 0, 5, 2, 0),
            Durable(0),
            Reserve(0, 0, 1, 1, 0),
            Durable(0),
            Durable(0),
            Retiring(0, 0, 2, false),
            Relieve(0, None),
            Reserve(0, 0, 0, 1, 0),
            TrimMid(498644670987413913, false),
        ])
        .unwrap();
    }

    /// Why (a case the model found): a write in flight held the lowest sequence of a log
    /// below its floor at a checkpoint, and a crash lost it. The restarted store's summary
    /// kept the gap, which the stream's wake takes, but a listing of frontiers read the
    /// summary of a stream out of RAM without waking it, and said the log ended short.
    #[test]
    fn a_frontier_listed_from_a_summary_takes_a_gap_a_crash_lost_as_a_wake_does() {
        use Op::*;
        run(vec![
            Retiring(0, 0, 0, false),
            Reserve(0, 0, 1, 2, 0),
            Reserve(0, 0, 0, 1, 0),
            Durable(0),
            Reserve(1, 0, 0, 1, 0),
            Reserve(1, 0, 1, 1, 0),
            Durable(11571658879525145771),
            TrimStream(1, 0),
            Reserve(0, 0, 3, 1, 0),
            Durable(1809955405400869243),
            Relieve(0, None),
            Crash,
        ])
        .unwrap();
    }

    /// Why (a case the model found on main at b3d3a0b): a floor inside a segment forgot both
    /// batches of a log with a gap between them, but `trim` raised the store's floor only at
    /// its end, so the log's gap (`below_held`) still read the batch it had just forgotten and
    /// stayed. A restart reads at the new floor and closed it: the contiguous end moved across
    /// a crash. The floor is now raised before anything is forgotten.
    #[test]
    fn a_trim_inside_a_segment_closes_a_gap_as_a_restart_does() {
        use Op::*;
        run(vec![
            Retiring(1, 0, 0, false),
            Reserve(1, 0, 2, 1, 0),
            Durable(0),
            Reserve(0, 0, 0, 1, 0),
            Retiring(0, 1, 0, false),
            Retiring(0, 0, 4, false),
            Durable(0),
            Reserve(0, 0, 1, 1, 0),
            Relieve(0, None),
            Durable(0),
            TrimMid(16395364231206409857, false),
            Crash,
        ])
        .unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        #[test]
        fn a_store_whose_streams_leave_ram_answers_as_one_that_keeps_them(ops in ops()) {
            run(ops)?;
        }
    }

    /// What the model found, and the paths it reaches only now and then.
    /// Why (a case the model found in CI on an earlier change, on main's code before an earlier change): a relieve after a
    /// trim in the middle of the log, then a crash. The restarted store listed log t/b's
    /// frontier from its summary as contiguous to 0, where one that keeps every stream in RAM
    /// says 6: the gap below the log's floor that `dormant_logs` now wakes the stream for (the
    /// path of `a_frontier_listed_from_a_summary_takes_a_gap_a_crash_lost_as_a_wake_does`,
    /// reached by a mid-log trim rather than a stream's own retention).
    #[test]
    fn a_relieve_after_a_mid_log_trim_keeps_a_log_s_frontier_across_a_crash() {
        use Op::*;
        run(vec![
            Retiring(0, 0, 0, false),
            Reserve(0, 0, 1, 1, 0),
            Reserve(1, 1, 4, 2, 0),
            Durable(0),
            Durable(0),
            Reserve(0, 0, 2, 1, 0),
            Reserve(1, 1, 0, 1, 0),
            TrimMid(13510969500558607779, false),
            Durable(5156376910551371886),
            Relieve(0, None),
            Crash,
        ])
        .unwrap();
    }

    #[test]
    fn the_cases_the_model_found_and_its_rare_paths() {
        use Op::*;
        let cases = [
            // a batch logged after a later one of its log: out of order only behind a durable one
            vec![
                Reserve(0, 0, 4, 1, 0),
                Write(0),
                Reserve(0, 0, 0, 1, 0),
                Durable(0),
                Mark(0),
                Crash,
            ],
            // a dormant log's frontier after the segment of its batches went (5 to a segment)
            vec![
                Reserve(0, 0, 1, 1, 0),
                Durable(0),
                Reserve(1, 0, 0, 1, 0),
                Durable(0),
                Reserve(1, 1, 0, 1, 0),
                Durable(0),
                Reserve(1, 1, 1, 1, 0),
                Durable(0),
                Reserve(1, 1, 2, 1, 0),
                Durable(0),
                Reserve(1, 1, 3, 1, 0),
                Durable(0),
                Absorb,
                Retain(0),
                Crash,
            ],
            // a restart: the segment that went trims a log up to a batch put back in RAM
            vec![
                Reserve(1, 0, 5, 1, 0),
                Durable(0),
                Reserve(0, 0, 0, 1, 0),
                Durable(0),
                Reserve(0, 1, 0, 1, 0),
                Durable(0),
                Reserve(0, 1, 1, 1, 0),
                Durable(0),
                Reserve(0, 1, 2, 1, 0),
                Durable(0),
                Reserve(1, 0, 6, 1, 0),
                Absorb,
                Durable(0),
                Retain(0),
                Crash,
            ],
            // a floor inside a segment while its streams are out of RAM
            vec![
                Reserve(0, 0, 0, 1, 0),
                Durable(0),
                Reserve(0, 0, 1, 1, 0),
                Durable(0),
                Reserve(0, 0, 2, 1, 0),
                Durable(0),
                Reserve(1, 0, 0, 1, 0),
                Durable(0),
                Reserve(1, 0, 1, 1, 0),
                Durable(0),
                Reserve(1, 0, 2, 1, 0),
                Durable(0),
                Absorb,
                TrimMid(2, true),
            ],
            // marked past `contiguous`, forgotten, then a crash: the replay leaves it forgotten,
            // and a feed starting meanwhile joins the log before it
            vec![
                Reserve(0, 0, 0, 1, 0),
                Reserve(0, 0, 1, 1, 0),
                Write(0),
                Write(0),
                Mark(1),
                TrimStream(0, 0),
                Crash,
            ],
            vec![
                Reserve(0, 0, 0, 1, 0),
                Reserve(0, 0, 1, 1, 0),
                Reserve(0, 0, 2, 1, 0),
                Durable(0),
                Write(0),
                Durable(0),
                Mark(0),
                Reserve(1, 0, 0, 2, 0),
                Write(340),
                TrimMid(3918277648458073569, true),
                Absorb,
                Doze,
            ],
            // reads that fail while streams are out of RAM
            vec![
                Reserve(0, 0, 0, 1, 0),
                Durable(0),
                Reserve(1, 0, 0, 1, 0),
                Durable(0),
                Reserve(1, 1, 0, 1, 0),
                Durable(0),
                Reserve(1, 1, 1, 1, 0),
                Durable(0),
                Reserve(1, 1, 2, 1, 0),
                Durable(0),
                Reserve(1, 1, 3, 1, 0),
                Durable(0),
                Absorb,
                Doze,
                FailRead(0, 0),
            ],
            // a batch written before its stream's retention forgot a later one, durable after:
            // forgotten with it, not served until its segment is absorbed and hidden from then
            // (the other stream's batches seal the segment)
            vec![
                Reserve(1, 0, 0, 1, 0),
                Write(0),
                Reserve(1, 0, 1, 2, 0),
                Durable(0),
                TrimStream(1, 0),
                Reserve(0, 0, 0, 1, 0),
                Durable(0),
                Reserve(0, 0, 1, 1, 0),
                Mark(0),
                Durable(0),
                Relieve(0, None),
            ],
            // the same of another log of the stream
            vec![
                Reserve(1, 1, 0, 1, 0),
                Write(0),
                Reserve(1, 0, 1, 2, 0),
                Durable(0),
                TrimStream(1, 0),
                Reserve(0, 0, 0, 1, 0),
                Durable(0),
                Reserve(0, 0, 1, 1, 0),
                Mark(0),
                Durable(0),
                Relieve(0, None),
            ],
            // a log that holds nothing retires, takes a batch while it retires, and its frontier
            // outlives a crash; given up, it begins again
            vec![
                Reserve(0, 0, 0, 1, 0),
                Durable(0),
                Reserve(0, 1, 0, 1, 0),
                Durable(0),
                TrimStream(0, 0),
                Reserve(0, 0, 0, 1, 0),
                Retiring(0, 0, 1, false),
                Retiring(0, 1, 1, true),
                TrimStream(0, 0),
                Retiring(0, 0, 2, true),
                Crash,
                Reserve(0, 1, 0, 1, 0),
                Doze,
                Retiring(0, 0, 3, false),
                TrimStream(0, 0),
                Release(0),
                Reserve(0, 0, 0, 1, 0),
                Durable(0),
            ],
            // a log deleted, retired, then its stream given up: void, as a log never seen, and
            // a given-up log's frontier of nothing is no frontier (`inventory`)
            vec![Retiring(1, 0, 0, false), Delete(1, 2), Release(1)],
            // nightly run 45406390037
            vec![
                Reserve(0, 1, 0, 1, 0),
                Crash,
                Reserve(0, 0, 3, 1, 0),
                Absorb,
                Reserve(0, 0, 4, 1, 0),
                Write(3060960167848957661),
                Reserve(0, 0, 0, 1, 0),
                Durable(4645830899237576879),
                Mark(0),
            ],
        ];
        for ops in cases {
            run(ops.clone()).unwrap_or_else(|e| panic!("{ops:?}: {e}"));
        }
    }
}

#[cfg(test)]
mod props_read {
    use super::*;
    use proptest::prelude::*;

    fn event(time: u64, writer: usize, seq: u64, len: usize) -> Event {
        Event {
            stream: "s".into(),
            writer: ["a", "b"][writer].into(),
            epoch: 1,
            seq,
            event_time_us: time,
            payload: vec![seq as u8; len].into(),
        }
    }

    proptest! {
        /// Why: an event-time read answers with the first events in read order and must cost
        /// its answer, not its stream. Keeping more is the node's memory at a reader's mercy;
        /// keeping an event past one left out is a hole in the page, which a reader that goes
        /// on from the page's last event never reads.
        #[test]
        fn an_event_time_read_keeps_the_first_events_and_no_more_than_its_budget(
            evs in prop::collection::vec((0u64..6, 0usize..2, 0usize..40), 0..40),
            limit in 0usize..8,
            max_bytes in 0usize..120,
        ) {
            // (a sequence each: an event's place in read order is its own)
            let evs: Vec<Event> = (evs.iter().enumerate())
                .map(|(i, &(t, w, len))| event(t, w, i as u64, len))
                .collect();
            let mut first = First::new(limit, max_bytes);
            let mut most = 0;
            for e in &evs {
                first.offer(e.clone());
                prop_assert!(first.kept.len() <= limit);
                prop_assert_eq!(first.bytes, first.kept.values().map(|e| e.payload.len()).sum::<usize>());
                most = most.max(first.bytes);
            }
            // the reference: all of them in order, then cut
            let mut sorted = evs.clone();
            sorted.sort_by_key(place);
            let (mut want, mut bytes) = (vec![], 0);
            for e in sorted {
                if want.len() >= limit || !want.is_empty() && bytes + e.payload.len() > max_bytes {
                    break;
                }
                bytes += e.payload.len();
                want.push(e);
            }
            let got = first.into_events();
            let key = |v: &[Event]| v.iter().map(|e| (e.event_time_us, e.seq)).collect::<Vec<_>>();
            prop_assert_eq!(key(&got), key(&want));
            // never more than the budget and the one event that may pass it
            prop_assert!(most <= max_bytes + 40);
        }
    }

    /// An event kept is a copy: a slice of its batch would keep the batch.
    #[test]
    fn a_kept_event_does_not_hold_its_batch() {
        let batch = bytes::Bytes::from(vec![7u8; 1000]);
        let mut first = First::new(1, 100);
        first.offer(Event {
            payload: batch.slice(10..20),
            ..event(1, 0, 0, 0)
        });
        let kept = first.into_events();
        drop(kept[0].payload.clone());
        assert_eq!(&kept[0].payload[..], &[7u8; 10][..]);
        assert!(batch.is_unique(), "the batch is held by the event kept");
    }
}

/// Model-based test of the list of streams (`Store::streams`) against a reference: the names
/// of the streams that hold a batch, whatever is in RAM, absorbed or only in a summary.
#[cfg(test)]
mod model_late {
    use super::model_release::{batch, log_it, open};
    use super::*;
    use proptest::prelude::*;

    fn reads(s: &Store) -> u64 {
        s.inner.lock().reads.get() + s.unlocked_reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Why: a node catching up by repair stores batches below what its log already holds in
    /// absorbed segments. If each one's overlap check read every later segment's index, the
    /// catch-up would cost the gap times the segments (46 s for 300k batches, measured for
    /// an earlier change): it reads the segments whose range reaches into the batch's, and no other.
    #[test]
    fn a_late_batch_reads_the_index_of_the_segments_its_range_reaches_into_only() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        for seq in 10..40 {
            assert!(matches!(s.reserve(&batch("s", 1, seq)), Reserve::New));
            log_it(&mut log, &s, &batch("s", 1, seq));
        }
        s.absorb();
        assert!(log.reader().sealed().len() > 3, "the log is in segments");
        let cost = |b: &Batch| {
            let r0 = reads(&s);
            let new = matches!(s.reserve(b), Reserve::New);
            (new, reads(&s) - r0)
        };
        assert_eq!(cost(&batch("s", 1, 0)), (true, 0), "below every segment");
        // (the first is in RAM now, below every segment)
        assert_eq!(cost(&batch("s", 1, 1)), (true, 0), "with a batch in RAM");
        assert_eq!(cost(&batch("s", 1, 25)), (false, 1), "the one holding it");
    }

    proptest! {
        /// Why: the bound must not change the answer: whatever arrived, in whatever order
        /// and absorbed whenever, a batch is new exactly when no stored one overlaps it.
        #[test]
        fn a_batch_is_new_exactly_when_none_stored_overlaps_it(
            ops in prop::collection::vec(prop::option::weighted(0.8, 0u64..12), 1..40),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log, s) = open(&dir, true);
            let mut held = BTreeSet::new();
            for op in ops {
                let Some(seq) = op else {
                    s.absorb();
                    continue;
                };
                let b = batch("s", 1, seq);
                let new = matches!(s.reserve(&b), Reserve::New);
                prop_assert_eq!(new, held.insert(seq), "sequence {}", seq);
                if new {
                    log_it(&mut log, &s, &b);
                }
            }
        }
    }
}

#[cfg(test)]
mod props_expired {
    use super::model_release::{batch, log_it, open};
    use super::*;

    /// Why: a list passes over an idle stream by this rule alone, without loading it. It
    /// must go by the segments the stream still retains something in: one below the
    /// stream's floor, or emptied by a trim, says nothing of what is left, however new.
    #[test]
    fn a_stream_is_expired_by_the_segments_it_still_retains_something_in() {
        let seg = |end, batches, max_time| ColdStream {
            end,
            batches,
            max_time,
            ..Default::default()
        };
        let sum = |cold: Vec<(Lsn, ColdStream)>| StreamSum {
            cold,
            ..Default::default()
        };
        let (floor, age, now) = (5, Some(100), 1_000);
        let old = (6, seg(10, 1, 100));
        assert!(expired(&sum(vec![old]), floor, age, now));
        assert!(!expired(&sum(vec![old]), floor, None, now), "no age limit");
        assert!(
            !expired(&sum(vec![]), floor, age, now),
            "it retains nothing"
        );
        let new = (10, seg(20, 1, 950));
        assert!(!expired(&sum(vec![old, new]), floor, age, now));
        // a new segment that ends at the floor, or holds no batch of it any more
        let below = (0, seg(5, 1, 950));
        assert!(expired(&sum(vec![below, old]), floor, age, now));
        let emptied = (10, seg(20, 0, 950));
        assert!(expired(&sum(vec![old, emptied]), floor, age, now));
        // exactly its age is not past it
        assert!(!expired(&sum(vec![(6, seg(10, 1, 900))]), floor, age, now));
    }

    /// Why: an extents class keeps an arena while its log was written within the idle time,
    /// and asks when the log's newest batch was appended. The answer is the newest batch's
    /// time while RAM holds it, and none for a log the node knows nothing of.
    #[test]
    fn a_log_s_newest_batch_in_ram_says_when_it_was_appended() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        let mut times = vec![];
        for seq in 0..3 {
            assert!(matches!(s.reserve(&batch("s", 1, seq)), Reserve::New));
            times.push(log_it(&mut log, &s, &batch("s", 1, seq)).1.time_ms);
            assert!(
                s.log_newest_ms(&batch("s", 1, 0).id.log).is_some(),
                "at {seq}"
            );
        }
        assert_eq!(s.log_newest_ms(&batch("s", 2, 0).id.log), None);
    }
}

#[cfg(test)]
mod props_progress {
    use super::*;

    /// Why: an operator, and the probes, read where a recovery is while it moves from one
    /// phase to the next. A position past its phase's end ("6000 of 0 records"), or one
    /// phase's name with another's count, is a line that says nothing true.
    #[test]
    fn a_recovery_s_position_is_read_with_its_own_phase_s_end() {
        let rec = Arc::new(Recovery::default());
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let (rec, stop) = (rec.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Relaxed) {
                    rec.phase("full", "records", 10);
                    rec.at(10);
                    rec.phase("empty", "records", 0);
                }
            })
        };
        for _ in 0..200_000 {
            let Some(said) = rec.status() else { continue };
            let ok = ["full: 0 of 10", "full: 10 of 10", "empty: 0 of 0"];
            assert!(ok.iter().any(|o| said.starts_with(o)), "{said}");
        }
        stop.store(true, Relaxed);
        writer.join().unwrap();
    }
}

#[cfg(test)]
mod model_list {
    use super::model_release::{batch, log_it, open};
    use super::*;
    use proptest::prelude::*;

    const NAMES: [&str; 6] = ["a", "a/1", "a/2", "ab", "b/1", "__own"];

    #[derive(Clone, Debug)]
    enum Op {
        /// the next batch of the stream's writer log with this epoch
        Write(usize, u64),
        /// the stream is deleted below an epoch above every one it holds
        Delete(usize),
        /// absorbed, a checkpoint, then every stream that can leaves RAM
        Doze,
        /// the same, then a crash and a restart
        Crash,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                6 => (0..NAMES.len(), 1u64..4).prop_map(|(i, e)| Op::Write(i, e)),
                2 => (0..NAMES.len()).prop_map(Op::Delete),
                2 => Just(Op::Doze),
                1 => Just(Op::Crash),
            ],
            1..40,
        )
    }

    /// Every page of the list from its start, each of at most `limit` names.
    fn pages(s: &Store, prefix: &str, limit: usize) -> Result<Vec<String>, TestCaseError> {
        let (mut all, mut after) = (Vec::<String>::new(), String::new());
        loop {
            let (names, more) = s.streams(prefix, &after, limit, |_| None, 0).unwrap();
            prop_assert!(
                names.len() <= limit,
                "{} names for a limit of {}",
                names.len(),
                limit
            );
            prop_assert!(
                !more || names.len() == limit,
                "more after a page that is not full"
            );
            prop_assert!(
                all.is_empty() || !names.is_empty(),
                "more, and then nothing"
            );
            after = names.last().cloned().unwrap_or(after);
            all.extend(names);
            if !more {
                return Ok(all);
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        /// Why: a tenant's list of its sessions is what it deletes, exports and bills by. It
        /// must name every stream that holds something and no other (not a deleted one, not
        /// another prefix's, not the node's own), once and in order, however the names are
        /// paged and wherever each stream is: in RAM, in absorbed segments, or only a summary
        /// on disk, across a restart.
        #[test]
        fn a_list_names_exactly_the_streams_that_hold_something(small: bool, ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log_, mut s) = open(&dir, small);
            // the reference: per stream, the batches of each epoch not deleted
            let mut held: BTreeMap<&str, BTreeMap<u64, u64>> = BTreeMap::new();
            for op in ops {
                match op {
                    Op::Write(i, epoch) => {
                        let logs = held.entry(NAMES[i]).or_default();
                        let b = batch(NAMES[i], epoch, logs.get(&epoch).copied().unwrap_or(0));
                        if matches!(s.reserve(&b), Reserve::New) {
                            log_it(&mut log_, &s, &b);
                            *logs.entry(epoch).or_default() += 1;
                        }
                    }
                    Op::Delete(i) => {
                        let logs = held.entry(NAMES[i]).or_default();
                        if let Some(top) = logs.keys().next_back().copied() {
                            s.set_floor(NAMES[i], top + 1);
                            logs.clear();
                        }
                    }
                    Op::Doze | Op::Crash => {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                        if matches!(op, Op::Crash) {
                            let db = s.db.share();
                            drop(s);
                            s = Store::open(log_.reader(), db).unwrap();
                        }
                    }
                }
                for prefix in ["", "a", "a/", "a/1", "b", "__", "c"] {
                    let want: Vec<String> = (held.iter())
                        .filter(|(n, logs)| n.starts_with(prefix) && !logs.is_empty())
                        .filter(|(n, _)| prefix.starts_with("__") || !n.starts_with("__"))
                        .map(|(n, _)| n.to_string())
                        .collect();
                    for limit in 1..4 {
                        prop_assert_eq!(pages(&s, prefix, limit)?, want.clone(), "prefix {:?}, {} a page", prefix, limit);
                    }
                }
                // with an age limit: a stream out of RAM whose every batch is past it is
                // passed over by its summary (one in RAM is the caller's to trim first), and
                // none is while the limit is not reached; nothing is loaded for either
                let (ram, loads) = (s.streams_in_ram(), s.hot_stats().loads);
                let want = |keep: &dyn Fn(&str) -> bool| -> Vec<String> {
                    (held.iter())
                        .filter(|(n, logs)| !logs.is_empty() && !n.starts_with("__") && keep(n))
                        .map(|(n, _)| n.to_string())
                        .collect()
                };
                let past = s.streams("", "", 100, |_| Some(0), u64::MAX).unwrap().0;
                prop_assert_eq!(past, want(&|n| ram.iter().any(|r| r == n)));
                let within = s.streams("", "", 100, |_| Some(u64::MAX), u64::MAX).unwrap().0;
                prop_assert_eq!(within, want(&|_| true));
                prop_assert_eq!(s.hot_stats().loads, loads);
            }
        }
    }

    /// Why: a tenant pages through its sessions, most of them only summaries on disk. A page
    /// must read the summaries up to the one after its last name, and stop at the end of the
    /// prefix: reading on would make every page cost every stream's summary, and listing a
    /// tenant's sessions cost the square of their number.
    #[test]
    fn a_page_of_the_list_reads_the_summaries_it_names_and_no_more() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, s) = open(&dir, true);
        // (the last few seal the segments of those before: what stays in RAM is theirs)
        let last = (0..4).map(|i| format!("z/{i}"));
        for n in (0..10)
            .flat_map(|i| [format!("a/{i}"), format!("b/{i}")])
            .chain(last)
        {
            let b = batch(&n, 1, 0);
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(&mut log_, &s, &b);
        }
        s.absorb();
        s.checkpoint().unwrap();
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        let ram = s.streams_in_ram();
        assert!(ram.iter().all(|n| n.starts_with("z/")), "{ram:?}");
        let page = |limit| {
            let before = s.db.reads();
            let (names, _) = s.streams("a/", "", limit, |_| None, 0).unwrap();
            (names.len(), s.db.reads() - before)
        };
        // the prefix's own name, then a/0 to a/2: the third says there are more
        assert_eq!(page(2), (2, 4));
        // the prefix's own name, its ten, and b/0, which ends the prefix
        assert_eq!(page(100), (10, 12));
    }

    /// Why: a list that cannot read a summary must say so. Leaving the stream out would
    /// tell a tenant that a session it stored is not there.
    #[test]
    fn a_list_that_cannot_read_the_summaries_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, s) = open(&dir, true);
        let b = batch("a/1", 1, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(&mut log_, &s, &b);
        s.db.set_failpoint(Some("summary:read"));
        assert!(s.streams("a/", "", 10, |_| None, 0).is_err());
        s.db.set_failpoint(None);
        assert_eq!(
            s.streams("a/", "", 10, |_| None, 0).unwrap(),
            (vec!["a/1".to_string()], false)
        );
    }
}

/// Model-based test of what a prefix stores (`Store::stored`) against its streams, one by one.
#[cfg(test)]
mod model_stored {
    use super::model_release::{batch, log_it, open};
    use super::*;
    use proptest::prelude::*;

    const NAMES: [&str; 5] = ["a/1", "a/2", "a/3", "ab", "b/1"];

    #[derive(Clone, Debug)]
    enum Op {
        /// the stream's next dozen batches
        Write(usize),
        /// the stream's own retention takes all it holds
        Trim(usize),
        /// absorbed, a checkpoint, then every stream that can leaves RAM
        Doze,
        /// the same, then a crash and a restart
        Crash,
        /// the node's retention drops every sealed segment
        Drop,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                8 => (0..NAMES.len()).prop_map(Op::Write),
                1 => (0..NAMES.len()).prop_map(Op::Trim),
                2 => Just(Op::Doze),
                1 => Just(Op::Crash),
                1 => Just(Op::Drop),
            ],
            1..60,
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        /// Why: a tenant is billed for what it stores, sampled on every node. The sample must
        /// be what the prefix's streams hold, wherever each is (in RAM, in absorbed segments,
        /// only a summary on disk), less what retention dropped while a stream was out of
        /// RAM, and it must not load a stream to learn it: a tenant's idle sessions are most
        /// of what it stores. And a stream of which retention dropped everything holds
        /// nothing: it is not listed either.
        #[test]
        fn a_prefix_stores_what_its_streams_hold_wherever_they_are(small: bool, ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log_, mut s) = open(&dir, small);
            let mut next = [0u64; NAMES.len()];
            for op in ops {
                match op {
                    // (a dozen batches: with small segments, most writes seal one)
                    Op::Write(i) => {
                        for _ in 0..12 {
                            let b = batch(NAMES[i], 1, next[i]);
                            prop_assert!(matches!(s.reserve(&b), Reserve::New));
                            log_it(&mut log_, &s, &b);
                            next[i] += 1;
                        }
                    }
                    Op::Trim(i) => {
                        s.trim_stream(NAMES[i], Some(0), None, 0);
                    }
                    Op::Doze | Op::Crash => {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                        if matches!(op, Op::Crash) {
                            let db = s.db.share();
                            drop(s);
                            s = Store::open(log_.reader(), db).unwrap();
                        }
                    }
                    Op::Drop => {
                        if let Some(last) = log_.segments().0.last() {
                            let floor = log_.drop_until(last.end).unwrap();
                            s.trim(floor);
                        }
                    }
                }
                // (a prefix may itself be a stream's name)
                const PREFIXES: [&str; 7] = ["a/", "a", "a/1", "ab", "b/", "c/", ""];
                let in_ram = s.streams_in_ram();
                let got = PREFIXES.map(|p| (s.stored(p, |_| None, 0).unwrap(), s.streams(p, "", 100, |_| None, 0).unwrap().0, s.stored(p, |_| Some(0), u64::MAX).unwrap()));
                prop_assert_eq!(&s.streams_in_ram(), &in_ram, "a stream was loaded");
                // (the reference loads each stream: asked last)
                for (prefix, (stored, listed, aged)) in PREFIXES.iter().zip(got) {
                    let held: Vec<(String, u64)> = (NAMES.iter())
                        .filter(|n| n.starts_with(prefix))
                        .map(|n| (n.to_string(), s.stream_bytes(n)))
                        .filter(|(_, bytes)| *bytes > 0)
                        .collect();
                    let want = (held.len() as u64, held.iter().map(|h| h.1).sum::<u64>());
                    prop_assert_eq!(stored, want, "prefix {:?}", prefix);
                    // past an age limit, a stream out of RAM counts nothing (one in RAM is
                    // the passes' to trim)
                    let young = held.iter().filter(|h| in_ram.contains(&h.0));
                    let want = (young.clone().count() as u64, young.map(|h| h.1).sum::<u64>());
                    prop_assert_eq!(aged, want, "prefix {:?}, past the age limit", prefix);
                    let names: Vec<String> = held.into_iter().map(|h| h.0).collect();
                    prop_assert_eq!(listed, names, "prefix {:?}", prefix);
                }
            }
        }
    }

    /// Why: the node's retention drops whole segments without loading the streams that have
    /// batches in them, so the summary of a stream out of RAM still counts what was dropped,
    /// until something loads it. A sample that believed the summary would bill a tenant for
    /// bytes the node no longer holds, and the list would name a session that is gone.
    #[test]
    fn what_retention_dropped_under_a_stream_out_of_ram_is_not_counted_or_listed() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, s) = open(&dir, true);
        for (name, n) in [("a/1", 60), ("a/2", 60), ("b/1", 60)] {
            for seq in 0..n {
                let b = batch(name, 1, seq);
                assert!(matches!(s.reserve(&b), Reserve::New));
                log_it(&mut log_, &s, &b);
            }
        }
        s.absorb();
        s.checkpoint().unwrap();
        s.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!s.streams_in_ram().contains(&"a/1".to_string()));
        let before = s.stored("a/", |_| None, 0).unwrap();
        assert_eq!(before.0, 2);
        // every sealed segment goes: all of a/1, and some of a/2
        let sealed = log_.segments().0;
        let floor = log_.drop_until(sealed.last().unwrap().end).unwrap();
        s.trim(floor);
        assert!(!s.streams_in_ram().contains(&"a/1".to_string()));
        let (after, listed) = (
            s.stored("a/", |_| None, 0).unwrap(),
            s.streams("a/", "", 10, |_| None, 0).unwrap().0,
        );
        assert!(after.1 < before.1, "{before:?} then {after:?}");
        let held: Vec<(String, u64)> = ["a/1", "a/2"]
            .iter()
            .map(|n| (n.to_string(), s.stream_bytes(n)))
            .filter(|h| h.1 > 0)
            .collect();
        assert_eq!(after, (held.len() as u64, held.iter().map(|h| h.1).sum()));
        assert_eq!(listed, held.into_iter().map(|h| h.0).collect::<Vec<_>>());
    }

    /// Why: a sample that cannot read a summary must fail: a total without that stream would
    /// be a bill for less than is stored, and would look like any other.
    #[test]
    fn a_sample_that_cannot_read_the_summaries_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log_, s) = open(&dir, true);
        let b = batch("a/1", 1, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(&mut log_, &s, &b);
        s.db.set_failpoint(Some("summary:read"));
        assert!(s.stored("a/", |_| None, 0).is_err());
        s.db.set_failpoint(None);
        assert_eq!(
            s.stored("a/", |_| None, 0).unwrap(),
            (1, s.stream_bytes("a/1"))
        );
    }
}

#[cfg(test)]
mod props_inventory {
    use super::model_release::{batch, open, write};
    use super::*;
    use proptest::prelude::*;

    /// Why: a page leaves out a log the asker holds only up to what the page's records reach
    /// (RepairSkip's `skip_by_page`): `skip` is asked with each record's end, one past its last
    /// sequence, and a record it says the asker lacks names the log.
    #[test]
    fn a_page_asks_skip_with_each_record_s_end_and_names_a_log_one_record_of_it_lacks() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        for (x, seq) in [("a", 0), ("a", 1), ("b", 0)] {
            let b = batch(x, 1, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b).0;
            s.mark_durable(&b, lsn);
        }
        let asked = std::sync::Mutex::new(vec![]);
        let all = s.inventory(0, 16, 16, |l, end| {
            asked.lock().unwrap().push((l.stream.clone(), end));
            true
        });
        assert!(all.unwrap().2.is_empty(), "every record held");
        let want = [
            ("a".to_string(), 1),
            ("a".to_string(), 2),
            ("b".to_string(), 1),
        ];
        assert_eq!(asked.into_inner().unwrap(), want);
        let (_, _, named) = s.inventory(0, 16, 16, |_, end| end <= 1).unwrap();
        let named: Vec<&str> = named.iter().map(|f| f.log.stream.as_str()).collect();
        assert_eq!(named, ["a"], "a's second record lacks");
    }

    proptest! {
        /// Why: a stream's frontiers are asked once a log by the archive's pass (and by packs,
        /// a delete, repair's lacks), and answering one stream by walking every log under the
        /// store's lock made a pass over 50k quiet streams quadratic, and held appends behind
        /// it (results/archive-packing.md). One stream's frontiers are its own logs', the same
        /// as every stream's filtered to it.
        #[test]
        fn one_stream_s_frontiers_are_every_stream_s_filtered_to_it(
            ops in prop::collection::vec((0usize..6, 0usize..4, 1u64..3, 0u64..3), 1..32),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log, s) = open(&dir, false);
            let streams = ["a", "b", "c", "ab"];
            let all_out = Dormancy { idle_ms: 0, budget: 0 };
            for (op, st, epoch, seq) in ops {
                match op {
                    // (streams checkpointed and put out of RAM: dormant, from their summaries)
                    0 => {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(all_out, 0);
                    }
                    // (one woken again by asking it)
                    1 => drop(s.frontiers(Some(streams[st]))),
                    _ => {
                        let b = batch(streams[st], epoch, seq);
                        if matches!(s.reserve(&b), Reserve::New) {
                            let lsn = write(&mut log, &b).0;
                            s.mark_durable(&b, lsn);
                        }
                    }
                }
                // asked of one stream first, then of all (one asked wakes it; all reads the
                // dormant ones' summaries), and of all first, then of one
                let one = s.frontiers(Some(streams[st]));
                let all = s.frontiers(None);
                for st in streams {
                    let want: Vec<Frontier> =
                        all.iter().filter(|f| f.log.stream == st).cloned().collect();
                    prop_assert_eq!(s.frontiers(Some(st)), want, "{}", st);
                }
                let again: Vec<Frontier> =
                    all.iter().filter(|f| f.log.stream == streams[st]).cloned().collect();
                prop_assert_eq!(one, again);
            }
        }
    }

    /// Why: at 50k streams a page names its 256 logs in its first chunk of 256 records; one
    /// read more for records of logs it holds cost the tail 61 → 70 ms of p99 ACK latency.
    /// A page whose logs reach `max_logs` at a chunk's end ends there.
    #[test]
    fn a_page_whose_logs_reach_the_cap_at_a_chunk_s_end_reads_no_further() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        for (i, x) in ["a", "b", "a"].into_iter().enumerate() {
            let b = batch(x, 1, (i / 2) as u64);
            assert!(matches!(s.reserve(&b), Reserve::New));
            let lsn = write(&mut log, &b).0;
            s.mark_durable(&b, lsn);
        }
        assert_eq!(
            s.inventory(0, 16, 2, |_, _| false).unwrap().0,
            2,
            "ends after a, b"
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        /// Why: repair follows a peer's log page by page (`Store::inventory`), and a page's
        /// work is per log it names. Whatever the bounds, each page names exactly the logs of
        /// its records, at most `max` records and `max_logs` logs, moves on, and the pages
        /// name every log written; a page ends short of `max` only once it names `max_logs`.
        #[test]
        fn pages_name_every_log_within_their_bounds(
            streams in prop::collection::vec(0..6usize, 1..80),
            max in 1..40usize,
            max_logs in 0..5usize,
        ) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log, s) = open(&dir, false);
            let mut next = [0u64; 6];
            let mut at = vec![]; // (lsn, stream) of each record, the model of the log
            for &i in &streams {
                let b = batch(&format!("s{i}"), 1, next[i]);
                next[i] += 1;
                prop_assert!(matches!(s.reserve(&b), Reserve::New));
                let (lsn, _) = write(&mut log, &b);
                s.mark_durable(&b, lsn);
                at.push((lsn, format!("s{i}")));
            }
            let (mut from, mut named) = (0, BTreeSet::new());
            loop {
                let (n, end, logs) = s.inventory(from, max, max_logs, |_, _| false).unwrap();
                let got: BTreeSet<String> = logs.iter().map(|f| f.log.stream.clone()).collect();
                let want: BTreeSet<String> = (at.iter())
                    .filter(|(l, _)| (from..n).contains(l))
                    .map(|(_, x)| x.clone())
                    .collect();
                prop_assert_eq!(&got, &want);
                prop_assert!(n > from || n >= end, "no progress at {}", from);
                prop_assert!(n - from <= max as u64 && got.len() <= max_logs.max(1));
                // (cut short of `max` only once it names `max_logs`)
                prop_assert!(n >= end || n - from == max as u64 || got.len() == max_logs.max(1));
                named.extend(got);
                from = n;
                if from >= end {
                    break;
                }
            }
            prop_assert_eq!(named.len(), BTreeSet::from_iter(streams).len());
        }
    }
}

/// Model-based test of a feed's wake-up (`Store::watch`) against cursor reads: whenever a
/// cursor read of the stream gains a batch, a feed registered before has been woken.
#[cfg(test)]
mod props_tail {
    use super::model_release::{open, write};
    use super::*;
    use proptest::prelude::*;

    const NAMES: [&str; 3] = ["a", "b", "c"];

    #[derive(Clone, Debug)]
    enum Op {
        /// the next batch of the stream's writer takes its place in the node's log, not durable yet
        Write(usize, usize),
        /// one of the batches written becomes durable
        Sync(prop::sample::Index),
        /// the stream's own retention takes all it holds
        Trim(usize),
        /// sealed segments' batches leave RAM: all, or a slice (a feed reads mid-absorb)
        Absorb,
        AbsorbSlice,
        /// absorbed, a checkpoint, then every stream that can leaves RAM
        Doze,
        /// the stream is deleted below its writers' next epoch
        Delete(usize),
        /// once all is durable: the oldest segments go (the node's floor), or a restart
        Drop,
        Reopen,
        /// each feed reads what it can, with this budget
        Read(usize),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                5 => (0..NAMES.len(), 0..2usize).prop_map(|(i, w)| Op::Write(i, w)),
                5 => any::<prop::sample::Index>().prop_map(Op::Sync),
                1 => (0..NAMES.len()).prop_map(Op::Trim),
                1 => Just(Op::Absorb),
                2 => Just(Op::AbsorbSlice),
                1 => Just(Op::Doze),
                1 => (0..NAMES.len()).prop_map(Op::Delete),
                1 => Just(Op::Drop),
                1 => Just(Op::Reopen),
                // (a budget of about a batch, or of a few, or of all)
                3 => prop_oneof![1..200usize, 200..3000usize].prop_map(Op::Read),
            ],
            1..60,
        )
    }

    /// Reads on from `pos` until a read gives nothing more, `max` at a time.
    fn read_all(s: &Store, pos: &mut u64, stream: Option<&str>, max: usize) -> Vec<RawTailItem> {
        let mut out = vec![];
        loop {
            let (got, next) = s.tail_raw(*pos, stream, max).unwrap();
            let moved = next != *pos;
            *pos = next;
            if got.is_empty() && !moved {
                return out;
            }
            out.extend(got);
        }
    }

    /// Why: a feed of one stream behind the absorbed segments reads its own records' runs
    /// there (`Store::tail_picks`), not every stream's index: at 50k streams with a feed each,
    /// reading theirs was 100 events/s. Not those of a segment it has passed, nor of one an
    /// absorb is in, past `cold_end` (its batches there are in RAM); and in one read it passes
    /// over more than a read's 1,024 entries of other streams to its own.
    #[test]
    fn a_feed_of_one_stream_behind_the_absorbed_segments_reads_only_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        let mut seq = HashMap::new();
        let mut put = |log: &mut icecore_storage::Log, stream: &str| {
            let id = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            let q = seq.entry(stream.to_string()).or_insert(0u64);
            let b = Batch::encode(&id, *q, &[(*q, &[7u8; 30][..])]).unwrap();
            let b = Batch::parse(b).unwrap();
            *q += 1;
            assert!(matches!(s.reserve(&b), Reserve::New));
            let lsn = write(log, &b).0;
            s.mark_durable(&b, lsn);
            lsn
        };
        let reads = |s: &Store| s.inner.lock().reads.get();
        let own = |got: Vec<RawTailItem>| got.into_iter().map(|x| x.1).collect::<Vec<_>>();
        put(&mut log, "a");
        let passed = log.reader().sealed().len();
        for _ in 0..1200 {
            put(&mut log, "z");
        }
        let a1 = put(&mut log, "a");
        while log.reader().sealed().last().unwrap().1 <= a1 {
            put(&mut log, "z");
        }
        s.absorb();
        // from past the segment of its first: one run read, its second's, in one read
        let from = log.reader().sealed()[passed].1;
        assert!(
            a1 - from > 1024,
            "more than a read's entries of others before it"
        );
        let n = reads(&s);
        let (got, _) = s.tail_raw(from, Some("a"), 1 << 20).unwrap();
        assert_eq!(own(got), vec![1]);
        assert_eq!(
            reads(&s) - n,
            1,
            "the runs of its own segments past where it is"
        );
        // an absorb under way: its segment's batches from `cold_end` on are in RAM
        // (two records a segment, sealed by the append that does not fit: it begins the next)
        let sealed = log.reader().sealed().len();
        while log.reader().sealed().len() == sealed {
            put(&mut log, "z");
        }
        put(&mut log, "z");
        let a2 = put(&mut log, "a");
        let seg = |log: &icecore_storage::Log| {
            let v = log.reader().sealed();
            v.into_iter().find(|&(b, e)| b <= a2 && a2 < e)
        };
        while seg(&log).is_none() {
            put(&mut log, "z");
        }
        let (base, end) = seg(&log).unwrap();
        assert_eq!(base, a2, "its third begins a segment");
        let before = s.inner.lock().order.range(..a2).count();
        s.absorb_some(before + 1);
        let at = s.absorbed_end();
        assert!(a2 < at && at < end, "mid-absorb");
        let n = reads(&s);
        let (got, _) = s.tail_raw(at, Some("a"), 1 << 20).unwrap();
        assert!(own(got).is_empty());
        assert_eq!(reads(&s) - n, 0, "no run of the segment an absorb is in");
    }

    /// Why: a live follower reads its stream's batches as they come, and is past them when
    /// their segment is absorbed. Woken next, it read its stream's runs in every absorbed
    /// segment ending past where it is, the one of the batch it already had included: an
    /// index read from disk per stream and absorb, all of it below its position. At 50k
    /// streams with two followers that was most of a node's follower CPU (`pread` under
    /// `tail_picks`). A feed past all its stream's absorbed batches reads no run.
    #[test]
    fn a_feed_past_its_stream_s_absorbed_batches_reads_no_run_of_them() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        let mut seq = HashMap::new();
        let mut put = |log: &mut icecore_storage::Log, stream: &str| {
            let id = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            let q = seq.entry(stream.to_string()).or_insert(0u64);
            let b = Batch::encode(&id, *q, &[(*q, &[7u8; 30][..])]).unwrap();
            let b = Batch::parse(b).unwrap();
            *q += 1;
            assert!(matches!(s.reserve(&b), Reserve::New));
            let lsn = write(log, &b).0;
            s.mark_durable(&b, lsn);
            lsn
        };
        let reads = |s: &Store| s.inner.lock().reads.get();
        // the follower has `a`'s batch, read while its segment was the active one
        let a0 = put(&mut log, "a");
        let mut pos = 0;
        let got = read_all(&s, &mut pos, Some("a"), 1 << 20);
        assert_eq!(got.len(), 1);
        assert!(pos > a0);
        // then that segment is sealed and absorbed, others' batches past it
        while log.reader().sealed().last().is_none_or(|x| x.1 <= pos) {
            put(&mut log, "z");
        }
        s.absorb();
        assert!(s.absorbed_end() > pos, "behind the absorbed segments");
        let n = reads(&s);
        let (got, next) = s.tail_raw(pos, Some("a"), 1 << 20).unwrap();
        assert!(got.is_empty());
        assert_eq!(reads(&s) - n, 0, "a run read below its position");
        assert!(next >= s.absorbed_end(), "and it passes over them");
        // its stream's next batch, absorbed too: that one it reads
        let a1 = put(&mut log, "a");
        while log.reader().sealed().last().unwrap().1 <= a1 {
            put(&mut log, "z");
        }
        s.absorb();
        let got = read_all(&s, &mut pos, Some("a"), 1 << 20);
        assert_eq!(got.into_iter().map(|x| x.1).collect::<Vec<_>>(), vec![1]);
        // and a feed at exactly that batch, its newest absorbed, reads it
        let (got, _) = s.tail_raw(a1, Some("a"), 1 << 20).unwrap();
        assert_eq!(got.len(), 1, "its newest absorbed batch, at its position");
    }

    /// Why: repair follows a peer's log a page at a time (`Store::inventory`) until it is at
    /// the page's end. A page whose index does not read answered an empty page at `from`, as
    /// if there were nothing: the peer asked again at once, and again, for as long as it did
    /// not read. It is an error, which ends the peer's repair pass till the next.
    #[test]
    fn an_inventory_page_whose_index_does_not_read_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        let b = super::model_release::batch("s", 1, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b).0;
        s.mark_durable(&b, lsn);
        assert!(log.seal_active().unwrap());
        log.wait_index().unwrap();
        let idx = std::fs::read_dir(dir.path().join("log"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.to_string_lossy().ends_with(".idx"))
            .unwrap();
        std::fs::File::options()
            .write(true)
            .open(&idx)
            .unwrap()
            .set_len(0)
            .unwrap();
        assert!(
            s.inventory(0, 256, 256, |_, _| false).is_err(),
            "an empty page at its start"
        );
    }

    /// Why: a read by event time (`Store::read`) says what it covers, and a reader takes what
    /// it does not hold to be in none of it. An index that does not read logged an error and
    /// gave a partial list with the whole coverage: it is an error.
    #[test]
    fn a_read_whose_index_does_not_read_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        let b = super::model_release::batch("s", 1, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        let lsn = write(&mut log, &b).0;
        s.mark_durable(&b, lsn);
        assert!(log.seal_active().unwrap());
        log.wait_index().unwrap();
        s.absorb(); // (its entries out of RAM: a read walks the segment's index)
        assert_eq!(s.read("s", 0, 100).unwrap().0.len(), 1);
        let idx = std::fs::read_dir(dir.path().join("log"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.to_string_lossy().ends_with(".idx"))
            .unwrap();
        std::fs::File::options()
            .write(true)
            .open(&idx)
            .unwrap()
            .set_len(0)
            .unwrap();
        let read = s.read("s", 0, 100);
        assert!(read.is_err(), "{read:?}");
    }

    /// Why: an index read that gives nothing where the log is durable moves a page nowhere:
    /// read again, it gives nothing again, and the page never ends. It is the same error.
    #[test]
    fn an_inventory_page_whose_index_reads_nothing_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (_log, s) = open(&dir, false);
        let b = super::model_release::batch("s", 1, 0);
        assert!(matches!(s.reserve(&b), Reserve::New));
        s.mark_durable(&b, 0); // (durable at lsn 0, which the log does not hold)
        assert_eq!(s.durable_len(), 1);
        assert!(s.inventory(0, 256, 256, |_, _| false).is_err());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        /// Why: a live feed of one stream walks that stream's batches, not the node's log
        /// (`Store::tail_picks`), and steps over every LSN in between. It must deliver what a
        /// feed of every stream would of it, in the same order, though batches become durable
        /// in any order, retention forgets them, they leave RAM for absorbed segments (a slice
        /// at a time too), streams leave RAM and wake, are deleted, segments drop and the store
        /// restarts, with two writers a stream and whatever budget each read has.
        #[test]
        fn a_feed_of_one_stream_delivers_what_a_feed_of_all_does_of_it(ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log, mut s) = open(&dir, true);
            let mut next = [[0u64; 2]; 3];
            let mut epoch = [1u64; 3];
            let mut written: Vec<(Batch, Lsn)> = vec![];
            let (mut pos, mut all_pos) = ([0u64; 3], 0u64);
            let (mut got, mut want) = (vec![vec![]; 3], vec![vec![]; 3]);
            for op in ops.into_iter().chain([Op::Read(1 << 20)]) {
                match op {
                    Op::Write(i, w) => {
                        let id = LogId {
                            stream: NAMES[i].into(),
                            writer: ["w", "v"][w].into(),
                            epoch: epoch[i],
                        };
                        let seq = next[i][w];
                        let b = Batch::encode(&id, seq, &[(seq, &[7u8; 30][..])]).unwrap();
                        let b = Batch::parse(b).unwrap();
                        prop_assert!(matches!(s.reserve(&b), Reserve::New));
                        next[i][w] += 1;
                        let lsn = write(&mut log, &b).0;
                        written.push((b, lsn));
                    }
                    Op::Sync(i) if !written.is_empty() => {
                        let (b, lsn) = written.remove(i.index(written.len()));
                        s.mark_durable(&b, lsn);
                    }
                    Op::Sync(_) => {}
                    Op::Trim(i) => {
                        s.trim_stream(NAMES[i], Some(0), None, 0);
                    }
                    Op::Absorb => s.absorb(),
                    Op::AbsorbSlice => s.absorb_some(1),
                    Op::Doze => {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                    }
                    Op::Drop if written.is_empty() => {
                        s.absorb();
                        let floor = log.retain(Some(0), None).unwrap();
                        s.trim(floor);
                    }
                    Op::Reopen if written.is_empty() => {
                        s.checkpoint().unwrap();
                        let db = s.db.share();
                        drop(s);
                        s = Store::open(log.reader(), db).unwrap();
                    }
                    Op::Drop | Op::Reopen => {}
                    Op::Delete(i) => {
                        epoch[i] += 1;
                        s.set_floor(NAMES[i], epoch[i]);
                        next[i] = [0; 2];
                    }
                    Op::Read(max) => {
                        for (i, name) in NAMES.iter().enumerate() {
                            got[i].extend(read_all(&s, &mut pos[i], Some(name), max));
                        }
                        for item in read_all(&s, &mut all_pos, None, max) {
                            let i = NAMES.iter().position(|n| *n == item.0.stream).unwrap();
                            want[i].push(item);
                        }
                        // (a trim between two reads may leave the feed of all behind one of
                        // a stream: what it delivers of the stream is the same, from where each was)
                        for i in 0..3 {
                            let key = |x: &RawTailItem| (x.0.clone(), x.1, x.2);
                            let g: Vec<_> = got[i].iter().map(key).collect();
                            let w: Vec<_> = want[i].iter().map(key).collect();
                            prop_assert_eq!(g, w, "stream {}", NAMES[i]);
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod model_watch_many {
    use super::model_release::{batch, open, write};
    use super::*;
    use proptest::prelude::*;

    const NAMES: [&str; 3] = ["a", "b", "c"];

    #[derive(Clone, Debug)]
    enum Op {
        /// the stream's next batch takes its place in the node's log, not durable yet
        Write(usize),
        /// one of the batches written becomes durable
        Sync(prop::sample::Index),
        /// the stream's own retention takes all it holds
        Trim(usize),
        /// the feed takes the stream in
        Add(usize),
        /// and lets it go
        Remove(usize),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                4 => (0..NAMES.len()).prop_map(Op::Write),
                5 => any::<prop::sample::Index>().prop_map(Op::Sync),
                1 => (0..NAMES.len()).prop_map(Op::Trim),
                2 => (0..NAMES.len()).prop_map(Op::Add),
                1 => (0..NAMES.len()).prop_map(Op::Remove),
            ],
            1..50,
        )
    }

    fn readable(s: &Store, stream: &str) -> (usize, Cursor) {
        let (batches, end) = s.read_cursor(stream, &Cursor::new(), 1 << 30).unwrap();
        (batches.len(), end)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        /// Why: a feed of several streams sleeps on one wake-up for all of them, and
        /// reads only the members marked since it last looked: a member whose read would give
        /// more must be marked, as a feed of it alone would be woken (`model_watch`, and
        /// `MultiFeed`'s `NothingMissed` in `crates/models`); one just taken in is marked, so the
        /// feed reads it once (`wake_on_add`); and one let go is never marked, nor wakes it.
        #[test]
        fn a_feed_of_several_streams_is_marked_for_each_member_a_read_would_give_more_of(ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log_, s) = open(&dir, false);
            let mut next = [0u64; 3];
            let mut written: Vec<(Batch, Lsn)> = vec![];
            let mut feed = s.watch_many();
            let mut member = [false; 3];
            for op in ops {
                let before: Vec<_> = NAMES.iter().map(|n| readable(&s, n)).collect();
                // (what was marked before this step, taken: the feed has read it)
                feed.take_ready();
                match op {
                    Op::Write(i) => {
                        let b = batch(NAMES[i], 1, next[i]);
                        prop_assert!(matches!(s.reserve(&b), Reserve::New));
                        next[i] += 1;
                        let lsn = write(&mut log_, &b).0;
                        written.push((b, lsn));
                    }
                    Op::Sync(i) if !written.is_empty() => {
                        let (b, lsn) = written.remove(i.index(written.len()));
                        s.mark_durable(&b, lsn);
                    }
                    Op::Sync(_) => {}
                    Op::Trim(i) => {
                        s.trim_stream(NAMES[i], Some(0), None, 0);
                    }
                    Op::Add(i) => {
                        feed.add(NAMES[i]);
                        member[i] = true;
                    }
                    Op::Remove(i) => {
                        feed.remove(NAMES[i]);
                        member[i] = false;
                    }
                }
                let ready = feed.take_ready();
                for (i, name) in NAMES.iter().enumerate() {
                    let marked = ready.iter().any(|r| r == name);
                    let more = readable(&s, name) != before[i];
                    if !member[i] {
                        prop_assert!(!marked, "{name} is no member, and was marked");
                    } else if more || matches!(op, Op::Add(j) if j == i) {
                        prop_assert!(marked, "{name}: {:?} then {:?}, not marked", before[i], readable(&s, name));
                    }
                }
                // and the wake-up is a permit while anything is marked
                if !ready.is_empty() {
                    let woken = std::pin::pin!(feed.notify().notified());
                    let waker = std::task::Waker::noop();
                    let mut cx = std::task::Context::from_waker(waker);
                    prop_assert!(std::future::Future::poll(woken, &mut cx).is_ready());
                }
            }
            drop(feed);
            prop_assert_eq!(s.watched(), 0, "the feed's entries go with it");
        }
    }
}

#[cfg(test)]
mod model_watch {
    use super::model_release::{batch, open, write};
    use super::*;
    use proptest::prelude::*;
    use std::future::Future;
    use std::task::{Context, Waker};

    const NAMES: [&str; 2] = ["a", "b"];

    #[derive(Clone, Debug)]
    enum Op {
        /// the stream's next batch takes its place in the node's log, not durable yet
        Write(usize),
        /// one of the batches written becomes durable
        Sync(prop::sample::Index),
        /// the stream's own retention takes all it holds
        Trim(usize),
        /// an extents class's retention takes all it holds (`trim_stream_below`)
        TrimBelow(usize),
    }

    /// Why: a feed of a stream the node gives up has nothing more to read there, and the
    /// stream's batches land elsewhere from then on: the feed must be woken to look, and
    /// end (`Node::cursor_feed`), not wait for a batch that never comes.
    #[test]
    fn a_stream_given_up_wakes_its_feeds_and_one_kept_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        for name in ["a", "b"] {
            let b = batch(name, 1, 0);
            assert!(matches!(s.reserve(&b), Reserve::New));
            let (lsn, _) = write(&mut log, &b);
            s.mark_durable(&b, lsn);
        }
        let (a, b) = (s.watch("a"), s.watch("b"));
        let (wait_a, wait_b) = (a.notify.notified(), b.notify.notified());
        tokio::pin!(wait_a, wait_b);
        wait_a.as_mut().enable();
        wait_b.as_mut().enable();
        let woken = |f: std::pin::Pin<&mut tokio::sync::futures::Notified<'_>>| {
            f.poll(&mut Context::from_waker(Waker::noop())).is_ready()
        };
        // (not what it holds: nothing is given up, and no feed is woken)
        assert!(!s.release("a", (0, 0)));
        assert!(!woken(wait_a.as_mut()));
        assert!(s.release("a", s.held("a").unwrap()));
        assert!(woken(wait_a.as_mut()), "the feed of the stream given up");
        assert!(!woken(wait_b.as_mut()), "another stream's feed");
    }

    /// Why: a stream's entry in the map of watched streams must go with its last feed, or
    /// every stream ever tailed costs the node an entry for good. Two feeds of one stream
    /// that end together each saw the other's handle still held (a handle was let go of
    /// after the lock) and neither removed the entry.
    #[test]
    fn feeds_of_a_stream_that_end_together_leave_no_entry() {
        let dir = tempfile::tempdir().unwrap();
        let (_log, s) = open(&dir, true);
        for _ in 0..20_000 {
            let go = std::sync::Barrier::new(2);
            let (a, b) = (s.watch("a/1"), s.watch("a/1"));
            std::thread::scope(|t| {
                for w in [a, b] {
                    let go = &go;
                    t.spawn(move || {
                        go.wait();
                        drop(w);
                    });
                }
            });
            assert_eq!(s.watched(), 0, "an entry with no feed");
        }
        // and one of two that ends leaves the other's
        let (a, b) = (s.watch("a/1"), s.watch("a/1"));
        drop(a);
        assert_eq!(s.watched(), 1);
        drop(b);
        assert_eq!(s.watched(), 0);
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                4 => (0..NAMES.len()).prop_map(Op::Write),
                5 => any::<prop::sample::Index>().prop_map(Op::Sync),
                1 => (0..NAMES.len()).prop_map(Op::Trim),
                1 => (0..NAMES.len()).prop_map(Op::TrimBelow),
            ],
            1..40,
        )
    }

    fn readable(s: &Store, stream: &str) -> (usize, Cursor) {
        let (batches, end) = s.read_cursor(stream, &Cursor::new(), 1 << 30).unwrap();
        (batches.len(), end)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        /// Why: a feed parked on a stream sleeps until it is woken, for as long as that
        /// takes. Batches become durable in any order, and one is readable only once every
        /// record before it in the node's log is durable, which may be another stream's: a
        /// wake-up tied to the stream's own batch becoming durable would leave the feed
        /// asleep with a batch to read (the CursorFeed model in crates/models/src/livefeed.rs, WakeOnReadable). Also
        /// when retention moves the stream's start, since a reader behind it reads on from
        /// there.
        #[test]
        fn a_feed_registered_before_a_read_is_woken_whenever_the_read_would_give_more(ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log_, s) = open(&dir, false);
            let mut next = [0u64; 2];
            let mut written: Vec<(Batch, Lsn)> = vec![];
            let watches = [s.watch(NAMES[0]), s.watch(NAMES[1])];
            for op in ops {
                let before = [readable(&s, NAMES[0]), readable(&s, NAMES[1])];
                let mut armed = [
                    std::pin::pin!(watches[0].notify.notified()),
                    std::pin::pin!(watches[1].notify.notified()),
                ];
                armed.iter_mut().for_each(|n| { n.as_mut().enable(); });
                match op {
                    Op::Write(i) => {
                        let b = batch(NAMES[i], 1, next[i]);
                        prop_assert!(matches!(s.reserve(&b), Reserve::New));
                        next[i] += 1;
                        let lsn = write(&mut log_, &b).0;
                        written.push((b, lsn));
                    }
                    Op::Sync(i) if !written.is_empty() => {
                        let (b, lsn) = written.remove(i.index(written.len()));
                        s.mark_durable(&b, lsn);
                    }
                    Op::Trim(i) => {
                        s.trim_stream(NAMES[i], Some(0), None, 0);
                    }
                    Op::TrimBelow(i) => {
                        let all = BTreeMap::from([(batch(NAMES[i], 1, 0).id.log.clone(), u64::MAX)]);
                        s.trim_stream_below(NAMES[i], 0, u64::MAX, &all);
                    }
                    Op::Sync(_) => {}
                }
                for i in 0..2 {
                    let woken = armed[i].as_mut().poll(&mut Context::from_waker(Waker::noop())).is_ready();
                    let after = readable(&s, NAMES[i]);
                    prop_assert!(woken || after == before[i], "stream {}: {:?} then {:?}, and no wake-up", NAMES[i], before[i], after);
                }
            }
        }
    }

    /// A step of the interleaving test: of the feed (`Watch`, `Arm`, `Read`), of what makes its
    /// stream readable (`DurableA`, `DurableB`) and of another feed of the stream (`Other`,
    /// `OtherEnds`).
    #[derive(Clone, Copy, Debug)]
    enum Step {
        Watch,
        Arm,
        Read,
        DurableA,
        DurableB,
        Other,
        OtherEnds,
    }

    /// Every interleaving of `seqs`, each kept in its own order.
    fn interleavings(seqs: &[&[Step]]) -> Vec<Vec<Step>> {
        if seqs.iter().all(|s| s.is_empty()) {
            return vec![vec![]];
        }
        let mut out = vec![];
        for i in (0..seqs.len()).filter(|&i| !seqs[i].is_empty()) {
            let mut rest = seqs.to_vec();
            rest[i] = &seqs[i][1..];
            for mut tail in interleavings(&rest) {
                tail.insert(0, seqs[i][0]);
                out.push(tail);
            }
        }
        out
    }

    /// Why: the feeds' map has a lock of its own, apart from the store's: a feed registers and
    /// ends under it alone, and what makes a stream readable wakes its feeds under the store's
    /// lock. In every order of a feed's steps (register, arm, read), of the two batches that
    /// make its stream's batch readable (its own, then the other stream's before it in the log:
    /// WakeOnReadable) and of another feed of the stream that comes and ends, a feed armed
    /// before its read is woken if the read missed what is readable at the end (ArmFirst), and
    /// the map holds the stream while the feed lasts and nothing once it ends.
    #[test]
    fn a_feed_armed_before_its_read_is_woken_in_every_order_of_the_steps_around_it() {
        use Step::*;
        let all = interleavings(&[
            &[Watch, Arm, Read],
            &[DurableA, DurableB],
            &[Other, OtherEnds],
        ]);
        assert_eq!(all.len(), 210);
        for steps in all {
            let dir = tempfile::tempdir().unwrap();
            let (mut log, s) = open(&dir, false);
            // the other stream's batch first in the log: the feed's is readable only once both are
            let (b, a) = (batch("b", 1, 0), batch("a", 1, 0));
            assert!(matches!(s.reserve(&b), Reserve::New));
            assert!(matches!(s.reserve(&a), Reserve::New));
            let (lb, la) = (write(&mut log, &b).0, write(&mut log, &a).0);
            let (mut feed, mut other, mut armed, mut read) = (None, None, None, None);
            for &step in &steps {
                match step {
                    Watch => feed = Some(s.watch("a")),
                    Arm => {
                        let n = feed.as_ref().unwrap().notify.clone().notified_owned();
                        let mut n = Box::pin(n);
                        n.as_mut().enable();
                        armed = Some(n);
                    }
                    Read => read = Some(readable(&s, "a")),
                    DurableA => s.mark_durable(&a, la),
                    DurableB => s.mark_durable(&b, lb),
                    Other => other = Some(s.watch("a")),
                    OtherEnds => drop(other.take()),
                }
            }
            let woken = (armed.as_mut().unwrap().as_mut())
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready();
            let now = readable(&s, "a");
            assert_eq!(now.0, 1, "{steps:?}");
            assert!(
                woken || read.as_ref() == Some(&now),
                "{steps:?}: read {read:?}, then {now:?}, and no wake-up"
            );
            assert_eq!(s.watched(), 1, "{steps:?}: the feed's stream");
            // and a new list of nodes wakes it whatever its stream holds
            let mut n = Box::pin(feed.as_ref().unwrap().notify.clone().notified_owned());
            n.as_mut().enable();
            s.wake_watchers();
            assert!(
                n.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );
            drop(feed);
            assert_eq!(s.watched(), 0, "{steps:?}: an entry with no feed");
        }
    }

    /// Why: a feed parked on an idle stream must cost the node an entry, and a feed that
    /// ended nothing: sessions are opened and closed by the million.
    #[test]
    fn a_stream_s_entry_goes_with_its_last_feed() {
        let dir = tempfile::tempdir().unwrap();
        let (_log, s) = open(&dir, false);
        assert_eq!(s.watched(), 0);
        let (a1, a2, b) = (s.watch("a"), s.watch("a"), s.watch("b"));
        assert_eq!(s.watched(), 2);
        drop(a1);
        assert_eq!(s.watched(), 2, "another feed of the stream waits");
        drop(a2);
        assert_eq!(s.watched(), 1);
        drop(b);
        assert_eq!(s.watched(), 0);
    }
}

/// Model-based test of what the index holds at a capped log: writers replaced by new
/// writer logs, one stream kept through the cap by the cleaner's copies, the oldest segments
/// dropped, and a batch that becomes durable late. After every step the entries the store
/// counts are those of the batches a reference holds and of the segments the log still has,
/// never of what retention dropped. Only the writer logs count every log ever seen.
#[cfg(test)]
mod model_index {
    use super::model_release::write;
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// a batch of this writer on the dropped stream (false) or the kept one
        Append(usize, bool),
        /// the writer starts again: a new epoch, so new writer logs
        Restart(usize),
        /// a batch is logged and not marked durable yet; then it is
        Hold,
        Release,
        Absorb,
        /// the cleaner copies forward what the kept stream retains in the oldest sealed
        /// segments (at most this many); `true`: the log then drops them
        Clean(usize, bool),
        /// the kept stream forgets its oldest batches past this many
        Trim(usize),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                12 => (0usize..2, any::<bool>()).prop_map(|(w, k)| Op::Append(w, k)),
                2 => (0usize..2).prop_map(Op::Restart),
                1 => Just(Op::Hold),
                2 => Just(Op::Release),
                2 => Just(Op::Absorb),
                4 => (1usize..3, any::<bool>()).prop_map(|(n, d)| Op::Clean(n, d)),
                2 => (0usize..12).prop_map(Op::Trim),
            ],
            1..80,
        )
    }

    const STREAMS: [&str; 2] = ["d", "k"];

    /// A retained batch: its stream, log and append time.
    type Held = (usize, LogId, u64);

    fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        (c.segment_size, c.spares) = (4096 + 400, 0);
        let mut log = icecore_storage::Log::open(c).unwrap();
        let s = Store::load(log.reader()).unwrap();
        // the reference: the retained batches by LSN, every record the log still has, the
        // logs ever seen, and the LSNs never served again
        let mut held: BTreeMap<Lsn, Held> = BTreeMap::new();
        let mut recs: Vec<(Lsn, usize, LogId)> = vec![];
        let mut seen: BTreeSet<LogId> = BTreeSet::new();
        let mut gone: BTreeSet<Lsn> = BTreeSet::new();
        // (a batch logged and not yet durable, and what was copied and what forgotten past it:
        // a copy forgotten there is one of each)
        let mut late: Option<(Batch, Lsn, u64)> = None;
        let (mut copied, mut stepped): (BTreeSet<Lsn>, BTreeSet<Lsn>) = Default::default();
        let (mut epochs, mut seqs) = ([1u64; 2], HashMap::<LogId, u64>::new());
        let mut size = 0;
        let mut batch = |w: usize, k: bool, epochs: &[u64; 2]| {
            let id = LogId {
                stream: STREAMS[k as usize].into(),
                writer: format!("w{w}"),
                epoch: epochs[w],
            };
            let seq = seqs.entry(id.clone()).or_default();
            *seq += 1;
            let at = *seq - 1;
            Batch::parse(Batch::encode(&id, at, &[(at, &[7u8; 30][..])]).unwrap()).unwrap()
        };
        for op in ops {
            match op {
                Op::Append(w, k) => {
                    let b = batch(w, k, &epochs);
                    size = b.bytes.len();
                    prop_assert!(matches!(s.reserve(&b), Reserve::New));
                    let (lsn, m) = write(&mut log, &b);
                    s.mark_durable(&b, lsn);
                    held.insert(lsn, (k as usize, b.id.log.clone(), m.time_ms));
                    recs.push((lsn, k as usize, b.id.log.clone()));
                    seen.insert(b.id.log.clone());
                }
                Op::Restart(w) => epochs[w] += 1,
                Op::Hold if late.is_none() => {
                    let b = batch(0, false, &epochs);
                    prop_assert!(matches!(s.reserve(&b), Reserve::New));
                    let (lsn, m) = write(&mut log, &b);
                    recs.push((lsn, 0, b.id.log.clone()));
                    seen.insert(b.id.log.clone());
                    late = Some((b, lsn, m.time_ms));
                }
                Op::Hold => {}
                Op::Release => {
                    if let Some((b, lsn, time)) = late.take() {
                        s.mark_durable(&b, lsn);
                        held.insert(lsn, (0, b.id.log.clone(), time));
                        copied.clear();
                        stepped.clear();
                    }
                }
                Op::Absorb => s.absorb(),
                Op::Clean(n, drop) => {
                    s.absorb();
                    let sealed = log.segments().0;
                    let n = (sealed.iter().take(n))
                        .take_while(|g| g.end <= s.absorbed_end())
                        .count();
                    let Some(end) = sealed[..n].last().map(|g| g.end) else {
                        continue;
                    };
                    let bases: Vec<Lsn> = sealed[..n].iter().map(|g| g.base).collect();
                    let mut all: Vec<Kept> = (s.retained(&bases, &["k"], 0).into_values())
                        .flatten()
                        .collect();
                    all.sort_unstable_by_key(|k| (k.time, k.lsn));
                    for k in all {
                        let r = log.reader().read(k.lsn).unwrap().unwrap();
                        let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
                        s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
                        let h = held.remove(&k.lsn).expect("retained");
                        recs.push((lsn, h.0, h.1.clone()));
                        held.insert(lsn, h);
                        gone.insert(k.lsn);
                        if late.is_some() {
                            copied.insert(lsn);
                        }
                    }
                    if drop {
                        s.vacate(&bases).unwrap();
                        let floor = log.drop_until(end).unwrap();
                        s.trim(floor);
                        prop_assert!(held.range(..floor).all(|(_, h)| h.0 == 0), "a kept batch");
                        held = held.split_off(&floor);
                        gone = gone.split_off(&floor);
                        recs.retain(|r| r.0 >= floor);
                    }
                }
                Op::Trim(n) => {
                    let mut kept: Vec<(u64, Lsn)> = (held.iter().filter(|(_, h)| h.0 == 1))
                        .map(|(&lsn, h)| (h.2, lsn))
                        .collect();
                    kept.sort_unstable();
                    let over = kept.len().saturating_sub(n);
                    prop_assert_eq!(s.trim_stream("k", Some((n * size) as u64), None, 0), over);
                    for (_, lsn) in kept.into_iter().take(over) {
                        held.remove(&lsn);
                        // forgotten in RAM past a batch not yet durable: stepped over later
                        if late.as_ref().is_some_and(|l| lsn > l.1) {
                            stepped.insert(lsn);
                        }
                    }
                }
            }
            let (st, absorbed, sealed) = (s.index_stats(), s.absorbed_end(), log.reader().sealed());
            let base = |lsn: Lsn| {
                sealed
                    .iter()
                    .find(|g| (g.0..g.1).contains(&lsn))
                    .map(|g| g.0)
            };
            prop_assert_eq!(st.logs, seen.len() as u64, "every log ever seen");
            // a log that holds nothing in a sealed segment keeps no room for ranges
            let roomy = |l: &Log| l.cold.is_empty() && l.cold.capacity() > 0;
            let room: Vec<LogId> = (s.inner.lock().logs.values().filter(|l| roomy(l)))
                .map(|l| l.id.clone())
                .collect();
            prop_assert!(room.is_empty(), "room for ranges kept by {:?}", room);
            prop_assert_eq!(st.batches, held.range(absorbed..).count() as u64, "in RAM");
            prop_assert_eq!(st.pending, late.is_some() as u64);
            let dead = gone.len() + copied.len() + stepped.len();
            prop_assert_eq!(st.dead, dead as u64, "never served again");
            // per absorbed segment: an entry where a batch is retained, none where the log has
            // no record of the log (or stream) any more
            let cold = held.range(..absorbed);
            let logs: BTreeSet<_> = cold.clone().map(|(&l, h)| (&h.1, base(l))).collect();
            let streams: BTreeSet<_> = cold.map(|(&l, h)| (h.0, base(l))).collect();
            let old = || recs.iter().filter(|r| r.0 < absorbed);
            let most_logs: BTreeSet<_> = old().map(|r| (&r.2, base(r.0))).collect();
            let most_streams: BTreeSet<_> = old().map(|r| (r.1, base(r.0))).collect();
            let within =
                |n: u64, least: usize, most: usize| (least as u64..=most as u64).contains(&n);
            prop_assert!(
                within(st.log_segments, logs.len(), most_logs.len()),
                "{} ranges of logs, for {} to {}",
                st.log_segments,
                logs.len(),
                most_logs.len()
            );
            prop_assert!(
                within(st.stream_segments, streams.len(), most_streams.len()),
                "{} totals of streams, for {} to {}",
                st.stream_segments,
                streams.len(),
                most_streams.len()
            );
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        #[test]
        fn the_index_counts_what_is_retained_and_every_log_ever_seen(ops in ops()) {
            run(ops)?;
        }
    }

    /// The paths the model reaches only now and then, each time: many passes of a full log
    /// with writers replaced, and copies and trims past a batch not yet durable.
    #[test]
    fn a_capped_log_under_writer_churn_and_a_late_batch() {
        use Op::*;
        let pass = |w: usize| {
            (0..40)
                .map(move |i| Append((w + i) % 2, i % 4 == 0))
                .chain([Clean(20, true), Restart(w % 2), Trim(6)])
        };
        run((0..12).flat_map(pass).collect()).unwrap();
        let fill = || (0..30).map(|i| Append(i % 2, i % 2 == 0));
        run(fill()
            .chain([Hold, Append(0, true), Append(1, true), Clean(1, false)])
            .chain([Trim(3), Release, Clean(2, true), Trim(0)])
            .collect())
        .unwrap();
    }
}

/// Model-based test of a writer log whose batches arrive out of sequence (a late batch, a
/// retry, a repair's copy) while its stream's own retention and the node cap trim it, in RAM
/// and out of it: against a reference of what is held and what was forgotten
/// (the LogFloor model in crates/models/src/store.rs).
#[cfg(test)]
mod model_floor {
    use super::model_release::{batch, log_it, open};
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// a batch of the log at this sequence: new, a retry, or one below a trim
        Write(u64),
        Absorb,
        /// a checkpoint, then every stream that can leaves RAM
        Doze,
        /// the stream's own retention: forget the oldest while it holds more than this many
        Bytes(u64),
        /// the cleaner copies forward what the stream retains in the oldest sealed, absorbed
        /// segment (and the pass that copied may never get to its `vacate`)
        Copy,
        /// a pass of the node cap: `vacate`, then the oldest sealed, absorbed segment drops;
        /// `true`: a summary does not read meanwhile (the pass then drops nothing). Then
        /// `true`: RAM relieved between its streams in RAM and those out of it, as the node
        /// relieves between a few hundred of these (`Node::vacate`)
        Cap(bool, bool),
        /// a batch of another stream (it rolls segments, so this one can leave RAM)
        Other,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                8 => (0u64..10).prop_map(Op::Write),
                2 => Just(Op::Absorb),
                2 => Just(Op::Doze),
                2 => (0u64..4).prop_map(Op::Bytes),
                3 => any::<(bool, bool)>().prop_map(|(f, r)| Op::Cap(f, r)),
                2 => Just(Op::Copy),
                3 => Just(Op::Other),
            ],
            1..50,
        )
    }

    /// Why: before the cap drops a segment, `vacate` reads a log's run there to take out what
    /// the cleaner copied, which only a log holding batches outside it below its range's end
    /// has (`unsure`, the LogFloor model in crates/models/src/store.rs Vacate). At 50,000 streams a segment holds a range
    /// of ~24,000 logs written in order, and reading every one's run, an index search each,
    /// held the node's runtime thread for seconds at each drop.
    #[test]
    fn vacate_reads_a_log_in_ram_only_where_it_holds_batches_outside_the_segment() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        let put = |log: &mut icecore_storage::Log, b: &Batch| {
            assert!(matches!(s.reserve(b), Reserve::New));
            log_it(log, &s, b);
        };
        for seq in 0..2 {
            for i in 0..100 {
                put(&mut log, &batch(&format!("s{i}"), 1, seq));
            }
        }
        log.seal_active().unwrap();
        s.absorb();
        let base = log.reader().sealed()[0].0;
        for i in 0..100 {
            put(&mut log, &batch(&format!("s{i}"), 1, 2)); // in RAM, above its range there
        }
        let reads = || s.unlocked_reads.load(std::sync::atomic::Ordering::Relaxed);
        let before = reads();
        s.vacate(&[base]).unwrap();
        assert_eq!(
            reads() - before,
            0,
            "no log holds a batch outside below its range"
        );
        // one whose batches the cleaner copied forward is read, and its range goes
        for k in &s.retained(&[base], &["s7"], 0)["s7"] {
            let r = log.reader().read(k.lsn).unwrap().unwrap();
            let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
            s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
        }
        let before = reads();
        s.vacate(&[base]).unwrap();
        assert_eq!(reads() - before, 1, "the log with copies out of it");
        let g = s.inner.lock();
        let ix = g.ix[&batch("s7", 1, 0).id.log];
        assert!(
            g.logs[ix as usize].cold.is_empty(),
            "all of it there was copied"
        );
    }

    /// Why: every writer (a client's retry, a peer's copy, repair) goes through `reserve`, and
    /// it answers by the ranges the log dropped (the LogFloor model in crates/models/src/store.rs). A batch the node
    /// forgot must never be taken again (it would be stored and served below what the stream
    /// forgot), a batch it still holds is a duplicate however the floor rose past it (a
    /// byte-identical retry of an acknowledged batch is never refused), and one it never held
    /// is taken, wherever it lies (a repair brings it). A cursor reads every held batch, passes
    /// over what went and stops at what never came, whatever pass copied what and wherever the
    /// stream was. An extents arena goes by the floor: below the end of the highest batch
    /// forgotten, an arena may have lost one (`Node::orphan`).
    fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        // the reference: sequence -> (append time, LSN) of what is held; what was forgotten;
        // what is refused: what was forgotten, between the lowest and highest batch a drop
        // forgot together (the log's range in that segment: NeverHeldNotGone), and all below
        // the floor and below the lowest batch held (CursorNotStuck); and the floor, the end
        // of the highest batch forgotten
        let mut held: BTreeMap<u64, (u64, Lsn)> = BTreeMap::new();
        let mut gone: BTreeSet<u64> = BTreeSet::new();
        let mut refused: BTreeSet<u64> = BTreeSet::new();
        let floor = |gone: &BTreeSet<u64>| gone.last().map_or(0, |q| q + 1);
        let id = batch("s", 1, 0).id.log;
        let retire = |held: &BTreeMap<u64, (u64, Lsn)>,
                      gone: &BTreeSet<u64>,
                      refused: &mut BTreeSet<u64>| {
            let low = held.keys().next().map_or(u64::MAX, |&q| q);
            refused.extend(0..low.min(floor(gone)));
        };
        let size = batch("s", 1, 0).bytes.len() as u64;
        let mut other = 0;
        for op in ops {
            // (a read wakes the stream: none after it leaves RAM, so the next step meets it there)
            let read = !matches!(op, Op::Doze);
            match op {
                Op::Write(seq) => {
                    let b = batch("s", 1, seq);
                    let got = super::tests::kind(s.reserve(&b));
                    if held.contains_key(&seq) {
                        prop_assert_eq!(got, "duplicate", "{} is held", seq);
                    } else if refused.contains(&seq) {
                        prop_assert_eq!(got, "expired", "{} went", seq);
                    } else {
                        prop_assert_eq!(got, "new", "{}", seq);
                    }
                    if got == "new" {
                        let (lsn, m) = log_it(&mut log, &s, &b);
                        held.insert(seq, (m.time_ms, lsn));
                    }
                }
                Op::Other => {
                    let b = batch("o", 1, other);
                    prop_assert!(matches!(s.reserve(&b), Reserve::New));
                    log_it(&mut log, &s, &b);
                    other += 1;
                }
                Op::Absorb => s.absorb(),
                Op::Doze => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(
                        Dormancy {
                            idle_ms: 0,
                            budget: 0,
                        },
                        0,
                    );
                }
                Op::Bytes(n) => {
                    // oldest first by append time (a copy keeps its batch's)
                    let mut by_time: Vec<(u64, u64)> =
                        held.iter().map(|(&q, &(time, _))| (time, q)).collect();
                    by_time.sort_unstable();
                    let over = by_time.len().saturating_sub(n as usize);
                    for &(_, q) in &by_time[..over] {
                        held.remove(&q);
                        gone.insert(q);
                        refused.insert(q);
                    }
                    prop_assert_eq!(s.trim_stream("s", Some(n * size), None, 0), over);
                    retire(&held, &gone, &mut refused);
                }
                Op::Copy => {
                    s.absorb();
                    let Some(&(base, end)) = log.reader().sealed().first() else {
                        continue;
                    };
                    if end > s.absorbed_end() {
                        continue;
                    }
                    for k in s
                        .retained(&[base], &["s"], 0)
                        .remove("s")
                        .unwrap_or_default()
                    {
                        let r = log.reader().read(k.lsn).unwrap().unwrap();
                        let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
                        s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
                        held.get_mut(&r.meta.first_seq).expect("retained").1 = lsn;
                    }
                }
                Op::Cap(fails, relieve) => {
                    s.absorb();
                    let Some(&(base, end)) = log.reader().sealed().first() else {
                        continue;
                    };
                    if end > s.absorbed_end() {
                        continue;
                    }
                    let asleep = s.vacate_ram(&[base]);
                    if relieve {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(
                            Dormancy {
                                idle_ms: 0,
                                budget: 0,
                            },
                            0,
                        );
                    }
                    s.db.set_failpoint(fails.then_some("summary:read"));
                    let vacated = s.vacate_asleep(&[base], &asleep);
                    s.db.set_failpoint(None);
                    if vacated.is_err() {
                        prop_assert!(fails, "{:?}", vacated);
                        continue;
                    }
                    let floor = log.drop_until(end).unwrap();
                    s.trim(floor);
                    let went: Vec<u64> = held
                        .extract_if(.., |_, x| x.1 < floor)
                        .map(|x| x.0)
                        .collect();
                    if let (Some(&lo), Some(&hi)) = (went.first(), went.last()) {
                        refused.extend(lo..=hi);
                    }
                    gone.extend(went);
                    retire(&held, &gone, &mut refused);
                }
            }
            if !read {
                continue;
            }
            let mut served: Vec<u64> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
                .map(|b| b.id.first_seq)
                .collect();
            served.sort_unstable();
            prop_assert_eq!(served, held.keys().copied().collect::<Vec<_>>());
            // a cursor from the start reads what is held, past what went, up to what never came
            let mut want = vec![];
            let mut at = 0;
            while held.contains_key(&at) || refused.contains(&at) {
                if held.contains_key(&at) {
                    want.push(at);
                }
                at += 1;
            }
            let (got, _) = super::tests::drain(&s, "s", Cursor::new(), 1 << 20);
            let got: Vec<u64> = got.iter().map(|id| id.first_seq).collect();
            prop_assert_eq!(got, want, "a cursor read");
            for q in 0..11 {
                prop_assert_eq!(s.trimmed(&id, q), q < floor(&gone), "trimmed {}", q);
            }
        }
        Ok(())
    }

    /// Why: between the log dropping a segment and the store's trim, what `reserve` refuses
    /// of a log is its range in that segment: from its lowest batch there to the end of its
    /// highest, and nothing past it (`Inner::went`).
    #[test]
    fn a_segment_dropped_before_the_store_trims_refuses_its_range_and_no_more() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        let put = |log: &mut icecore_storage::Log, b: Batch| {
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(log, &s, &b);
        };
        for seq in 0..3 {
            put(&mut log, batch("s", 1, seq));
        }
        let mut other = 0;
        while log.reader().sealed().is_empty() {
            put(&mut log, batch("o", 1, other));
            other += 1;
        }
        s.absorb();
        let (_, end) = log.reader().sealed()[0];
        log.drop_until(end).unwrap();
        // (the store not trimmed yet)
        let went = |seq| s.has(&batch("s", 1, seq).id, 0);
        // (its range there: from the first of it the segment holds to the end of the last)
        let (lo, hi) = {
            let g = s.inner.lock();
            let ix = g.ix[&batch("s", 1, 0).id.log];
            let c = g.logs[ix as usize].cold[0];
            (c.lo, c.hi)
        };
        assert!(hi > lo);
        assert!((lo..hi).all(went));
        assert!(!went(hi), "the end of its range");
        assert!(!went(hi + 3), "past it");
    }

    /// Why: the same range refuses nothing below it either: a batch that ends where the
    /// dropped segment's range of its log begins was never there (`Inner::went`).
    #[test]
    fn a_segment_dropped_before_the_store_trims_refuses_nothing_below_its_range() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        let put = |log: &mut icecore_storage::Log, b: Batch| {
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(log, &s, &b);
        };
        // (the log's batches in the first segment begin at 2: 0 and 1 come later)
        put(&mut log, batch("s", 1, 2));
        let mut other = 0;
        while log.reader().sealed().is_empty() {
            put(&mut log, batch("o", 1, other));
            other += 1;
        }
        s.absorb();
        let (_, end) = log.reader().sealed()[0];
        log.drop_until(end).unwrap();
        let went = |seq| s.has(&batch("s", 1, seq).id, 0);
        let lo = {
            let g = s.inner.lock();
            let ix = g.ix[&batch("s", 1, 2).id.log];
            g.logs[ix as usize].cold[0].lo
        };
        assert_eq!(lo, 2);
        assert!(went(2), "its range");
        assert!(!went(1), "the batch that ends where its range begins");
    }

    /// Why: a gap a failed write held goes when it fails (`Store::mark_failed`), and the
    /// stream's summary with it: the next checkpoint writes it.
    #[test]
    fn a_gap_a_failed_write_let_go_is_in_the_next_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        for seq in [0, 4] {
            let b = batch("s", 1, seq);
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(&mut log, &s, &b);
        }
        let held = batch("s", 1, 1);
        assert!(matches!(s.reserve(&held), Reserve::New));
        assert_eq!(s.trim_stream("s", Some(0), None, 0), 2);
        s.checkpoint().unwrap();
        let p = s.begin_checkpoint();
        assert!(s.unchanged(&p));
        s.end_checkpoint(p, Ok(())).unwrap();
        s.mark_failed(&held.id);
        assert!(s.has(&batch("s", 1, 2).id, 0), "the gap went");
        let p = s.begin_checkpoint();
        assert!(!s.unchanged(&p), "and the summary changed");
        s.end_checkpoint(p, Ok(())).unwrap();
    }

    /// Why: a read is given the batches held in RAM inside what a log forgot, past its
    /// cursor (`Log::held_in_gone`): each range from the cursor on, one that ends at or below
    /// it giving none, and a batch at a range's first or last sequence given, none past it.
    #[test]
    fn the_batches_held_inside_what_went_are_those_of_each_range_from_the_cursor() {
        let mut l = log_of(
            "s",
            crate::summary::LogSum {
                writer: "w".into(),
                epoch: 1,
                trimmed: 9,
                gone: vec![(2, 5), (7, 9)],
                ..Default::default()
            },
        );
        for seq in [2, 4, 5, 6, 7, 8, 9] {
            let e = Entry {
                lsn: seq,
                count: 1,
                crc: 0,
                len: 1,
            };
            l.batches.insert(seq, e);
        }
        let held = |l: &Log, from| l.held_in_gone(from).map(|x| x.0).collect::<Vec<_>>();
        assert_eq!(held(&l, 0), [2, 4, 7, 8]);
        assert_eq!(held(&l, 2), [2, 4, 7, 8]);
        assert_eq!(held(&l, 4), [4, 7, 8]);
        // (a range that ends at the cursor gives none)
        assert_eq!(held(&l, 5), [7, 8]);
        assert_eq!(held(&l, 8), [8]);
        assert_eq!(held(&l, 9), Vec::<u64>::new());
        // all from 0 went (no range kept): the floor's
        l.gone = vec![];
        assert_eq!(held(&l, 0), [2, 4, 5, 6, 7, 8]);
        assert_eq!(held(&l, 9), Vec::<u64>::new());
    }

    /// Why (CI's mutants baseline at 7608e3a): a read passes over what the log forgot. A
    /// copy held in RAM inside a range it forgot, not the read's next batch in RAM, was
    /// passed over with it: the read's view of RAM had only the batch at its cursor and the
    /// next, and took the rest for gone.
    #[test]
    fn a_read_past_what_went_reads_a_copy_held_in_ram_inside_it() {
        use Op::*;
        let ops = vec![
            Write(8),
            Write(7),
            Write(9),
            Write(0),
            Write(2),
            Write(3),
            Write(4),
            Other,
            Cap(false, false),
            Write(1),
            Write(5),
            Cap(false, false),
            Copy,
            Cap(false, false),
        ];
        run(ops).unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn a_batch_below_a_trim_is_refused_and_a_held_one_is_a_duplicate(ops in ops()) {
            run(ops)?;
        }
    }

    /// What the model found (each failed first), every run.
    #[test]
    fn the_cases_the_model_found() {
        use Op::*;
        // a late batch outlives a later one of its log in the stream's retention: the floor
        // rose past it, and its retry was refused as expired while it is stored
        run(vec![Write(9), Write(0), Write(8), Bytes(1), Write(8)]).unwrap();
        // a batch dropped with its segment while its stream was out of RAM, the log's floor
        // held down by a batch that landed late: its retry was taken again
        let late = [Write(0), Write(9), Write(1), Write(2), Write(3), Write(4)];
        let asleep = [Other, Other, Absorb, Doze, Cap(false, false), Write(9)];
        run(late.iter().chain(&asleep).cloned().collect()).unwrap();
        // copies of a log cut twice by the cap, read from the floor on
        run(vec![
            Other,
            Write(3),
            Write(4),
            Copy,
            Write(2),
            Write(1),
            Write(0),
            Write(5),
            Cap(false, false),
            Cap(false, false),
            Other,
            Copy,
        ])
        .unwrap();
        // a stream out of RAM with copies out of the dropped segment: its floor rose to the
        // range's end, past the sequence 1 it never held, which a cursor then passed over as gone
        run(vec![
            Write(0),
            Write(2),
            Write(3),
            Copy,
            Write(4),
            Other,
            Doze,
            Cap(false, false),
        ])
        .unwrap();
        // and in RAM
        run(late
            .iter()
            .chain(&[Absorb, Cap(false, false), Write(9), Write(1)])
            .cloned()
            .collect())
        .unwrap();
        // a cursor took 5 as next past the range [0, 9) the cap dropped with 0 and 8, and passed
        // over 2, held in that range (logged after 5)
        run(vec![
            Write(1),
            Other,
            Write(8),
            Write(0),
            Copy,
            Write(5),
            Write(2),
            Cap(false, false),
            Cap(false, false),
        ])
        .unwrap();
    }
}

/// A log whose batches landed late (below a later one already logged) and that the cap then cut
/// at that later one: what the node answers of it, in RAM or out of it (the LogFloor model in crates/models/src/store.rs,
/// NeverHeldNotGone: the log keeps the ranges it dropped, not one floor).
#[cfg(test)]
mod late_below_floor {
    use super::model_release::{batch, log_it, open};
    use super::*;

    fn cursor_seqs(s: &Store, stream: &str) -> Vec<u64> {
        let (got, _) = super::tests::drain(s, stream, Cursor::new(), 1 << 20);
        got.iter().map(|id| id.first_seq).collect()
    }

    /// Batch 9 of a log in the oldest segment, its batches `late` landing after it, the cap
    /// dropping the segment that holds 9 (with the stream out of RAM if `doze`), then batches
    /// 10 and 11: the store, and the log's id.
    fn late_then_drop(late: &[u64], doze: bool) -> (tempfile::TempDir, Store, LogId) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        let mut other = 0;
        let put = |log: &mut icecore_storage::Log, b: Batch| {
            assert!(matches!(s.reserve(&b), Reserve::New));
            log_it(log, &s, &b);
        };
        put(&mut log, batch("s", 1, 9));
        while log.reader().sealed().is_empty() {
            put(&mut log, batch("o", 1, other));
            other += 1;
        }
        for &q in late {
            put(&mut log, batch("s", 1, q));
        }
        for _ in 0..4 {
            put(&mut log, batch("o", 1, other));
            other += 1;
        }
        s.absorb();
        if doze {
            s.checkpoint().unwrap();
            s.evict(
                Dormancy {
                    idle_ms: 0,
                    budget: 0,
                },
                0,
            );
            assert!(!s.in_ram("s"));
        }
        let (base, end) = log.reader().sealed()[0];
        s.vacate(&[base]).unwrap();
        let floor = log.drop_until(end).unwrap();
        s.trim(floor);
        for q in 10..12 {
            put(&mut log, batch("s", 1, q));
        }
        (dir, s, batch("s", 1, 0).id.log)
    }

    /// Why: the cap forgot only 9, which went with its segment, and 9 must stay refused.
    /// Batches 0..8 were acknowledged and are held: their retry is a duplicate, and a cursor
    /// reads every one of them, passing over the 9 that went (one floor at 10 started it past
    /// them: read by a tail, never by a cursor).
    #[test]
    fn the_batch_the_cap_dropped_stays_refused_and_a_cursor_reads_the_late_ones() {
        for doze in [false, true] {
            let (_dir, s, _) = late_then_drop(&(0..9).collect::<Vec<_>>(), doze);
            let mut tail: Vec<u64> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
                .map(|b| b.id.first_seq)
                .collect();
            tail.sort_unstable();
            assert_eq!(
                tail,
                (0..9).chain(10..12).collect::<Vec<_>>(),
                "held ({doze})"
            );
            assert_eq!(
                cursor_seqs(&s, "s"),
                (0..9).chain(10..12).collect::<Vec<_>>(),
                "a cursor reads what is held, past what went ({doze})"
            );
            let retry = |q| super::tests::kind(s.reserve(&batch("s", 1, q)));
            assert_eq!((retry(0), retry(9)), ("duplicate", "expired"), "{doze}");
        }
    }

    /// Why: batch 4 never reached this node (a peer holds it), below the 9 the cap forgot. It
    /// was never forgotten here: a cursor stops at it (as at a hole past the floor, so no reader
    /// passes over an acknowledged batch), and a repair of it is taken. One floor refused it
    /// for good and started a cursor past it.
    #[test]
    fn a_batch_never_held_below_the_floor_stops_a_cursor_and_a_repair_brings_it() {
        for doze in [false, true] {
            let late: Vec<u64> = (0..9).filter(|&q| q != 4).collect();
            let (_dir, s, _) = late_then_drop(&late, doze);
            let four = super::tests::kind(s.reserve(&batch("s", 1, 4)));
            assert_eq!(
                (cursor_seqs(&s, "s"), four),
                (vec![0, 1, 2, 3], "new"),
                "{doze}"
            );
        }
    }

    /// Why (extents, `Node::orphan` and the ExtentsTrim model in crates/models/src/extents.rs, HoldArena): batch 9 of an
    /// arena that starts at 0 is gone here, so the node can never rebuild an event of that arena
    /// past 9. It must count the arena's start as trimmed.
    #[test]
    fn an_arena_with_a_forgotten_batch_inside_counts_as_trimmed() {
        let (_dir, s, id) = late_then_drop(&(0..9).collect::<Vec<_>>(), false);
        assert!(s.trimmed(&id, 9), "9 went with its segment");
        assert!(
            s.trimmed(&id, 0),
            "an arena from 0 cannot be rebuilt here past 9"
        );
    }
}

/// What deletes doom (`Inner::doom`, `Store::doomed_to`; the Followed model in crates/models/src/deletes.rs), against
/// a reference that keeps every delete.
#[cfg(test)]
mod props_doomed {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: the cleaner rewrites the log past what deletes made by some time doom, and
        /// the staircase keeps only the steps that can answer: any time asked, it must give
        /// the highest LSN a delete made by then holds bytes to, the oldest delete still on
        /// the disk, and forget what a drop of the log's head took (`Store::trim`), before
        /// the deletes made after it too: a stream deleted again dooms no LSN below the
        /// floor, where no segment is left to clear the step (Cleared, in
        /// crates/models/src/deletes.rs).
        #[test]
        fn the_staircase_answers_as_every_delete_kept(
            deletes in prop::collection::vec((0..64u64, 0..64u64), 0..24),
            floor in 0..64u64,
            cut in 0..24usize,
            asks in prop::collection::vec(0..70u64, 1..8),
        ) {
            let mut g = Inner::default();
            let cut = cut.min(deletes.len());
            for &(hi, at) in &deletes[..cut] {
                g.doom(hi, at);
            }
            // (the trim, as `Store::trim` does it)
            g.floor = floor;
            g.doomed.retain(|&l, _| l >= floor);
            for &(hi, at) in &deletes[cut..] {
                g.doom(hi, at);
            }
            let steps: Vec<(Lsn, u64)> = g.doomed.iter().map(|(&l, &t)| (l, t)).collect();
            prop_assert!(steps.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 < w[1].1), "{:?}", steps);
            let kept: Vec<&(u64, u64)> = deletes.iter().filter(|d| d.0 >= floor).collect();
            for before in asks {
                let want = kept.iter().filter(|d| d.1 <= before).map(|d| d.0).max();
                let got = (g.doomed.iter()).take_while(|x| *x.1 <= before).last().map(|x| *x.0);
                prop_assert_eq!(got, want, "by {}", before);
            }
            prop_assert_eq!(g.doomed.values().next().copied(), kept.iter().map(|d| d.1).min());
        }
    }

    /// Why: the floor is the log's first LSN, still on the disk: a delete whose last record
    /// is there dooms it, and one below it dooms nothing (the edge the proptest seldom draws).
    #[test]
    fn a_delete_dooms_the_floor_itself_and_nothing_below() {
        let mut g = Inner {
            floor: 5,
            ..Default::default()
        };
        g.doom(4, 1);
        assert_eq!(g.doomed.last_key_value(), None);
        g.doom(5, 2);
        assert_eq!(g.doomed.last_key_value(), Some((&5, &2)));
    }
}

#[cfg(test)]
mod props_damage {
    use super::model_release::write;
    use super::*;
    use proptest::prelude::*;

    /// A store over a log with no tail cache: every read reads the disk.
    fn open(dir: &tempfile::TempDir) -> (icecore_storage::Log, Store) {
        let mut c = icecore_storage::Config::new(dir.path().join("log"));
        (c.segment_size, c.spares, c.tail_cache_bytes) = (1 << 20, 0, 0);
        let log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        (log, s)
    }

    fn payload(seq: u64) -> Vec<u8> {
        format!("the payload of batch {seq:04} of the log, and no other").into_bytes()
    }

    fn batch(seq: u64) -> Batch {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::parse(Batch::encode(&log, seq, &[(seq, &payload(seq)[..])]).unwrap()).unwrap()
    }

    /// Flips a byte of batch `seq`'s payload in the log's segment: its record no longer reads.
    fn damage(dir: &tempfile::TempDir, seq: u64) {
        let want = payload(seq);
        for e in std::fs::read_dir(dir.path().join("log")).unwrap() {
            let p = e.unwrap().path();
            let n = p.file_name().unwrap().to_string_lossy().to_string();
            if !(n.starts_with("seg-") && n.ends_with(".log")) {
                continue;
            }
            let mut b = std::fs::read(&p).unwrap();
            if let Some(at) = b.windows(want.len()).position(|w| w == &want[..]) {
                b[at + 4] ^= 0x20;
                std::fs::write(&p, b).unwrap();
                return;
            }
        }
        panic!("batch {seq} not found");
    }

    fn seq_of(b: &bytes::Bytes) -> u64 {
        Batch::parse(b.clone()).unwrap().id.first_seq
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        /// Why: a batch whose payload does not read (a disk read error) was left out of a read
        /// and the cursor moved past it, so a consumer committed past an acknowledged batch
        /// (the codebase audit of 2026-11-27, finding 1; the CursorFeed model in crates/models/src/livefeed.rs,
        /// StopAtDamage). A read stops at it: what comes before it, with the cursor at it, or
        /// an error with nothing read; a read by LSN (a tail) and a log's batches (repair,
        /// the archive) the same.
        #[test]
        fn a_read_stops_at_a_batch_that_does_not_read(n in 1u64..8, bad in 0u64..8) {
            let bad = bad % n;
            let d = tempfile::tempdir().unwrap();
            let (mut log, s) = open(&d);
            for seq in 0..n {
                let b = batch(seq);
                prop_assert!(matches!(s.reserve(&b), Reserve::New));
                let (lsn, _) = write(&mut log, &b);
                s.mark_durable(&b, lsn);
            }
            damage(&d, bad);
            let id = batch(0).id.log;
            // a cursor read from the start, then from where it got to
            let mut c = Cursor::new();
            let mut got = vec![];
            for _ in 0..3 {
                match s.read_cursor("s", &c, 1 << 20) {
                    Ok((bs, next)) => {
                        prop_assert!(!bs.is_empty() || next == c, "nothing read, and it moved");
                        got.extend(bs.iter().map(seq_of));
                        c = next;
                    }
                    Err(e) => prop_assert!(e.contains("lsn"), "{}", e),
                }
            }
            prop_assert_eq!(&got, &(0..bad).collect::<Vec<_>>());
            prop_assert_eq!(c.get(&id).copied().unwrap_or(0), bad);
            // by LSN: up to it, and the next position at it
            let (mut at, mut got) = (0, vec![]);
            for _ in 0..3 {
                if let Ok((bs, next)) = s.tail(at, Some("s"), 1 << 20) {
                    got.extend(bs.iter().map(|b| b.id.first_seq));
                    at = next;
                }
            }
            prop_assert_eq!(&got, &(0..bad).collect::<Vec<_>>());
            prop_assert_eq!(at, bad);
            // raw tail by LSN and try_get_raw: exact same stop-at-damage contract
            let (mut at_raw, mut got_raw) = (0, vec![]);
            for _ in 0..3 {
                if let Ok((bs, next)) = s.tail_raw(at_raw, Some("s"), 1 << 20) {
                    for (log_id, first, end, bytes) in bs {
                        prop_assert_eq!(&log_id, &id);
                        prop_assert_eq!(seq_of(&bytes), first);
                        prop_assert_eq!(end, first + 1);
                        got_raw.push(first);
                    }
                    at_raw = next;
                }
            }
            prop_assert_eq!(&got_raw, &(0..bad).collect::<Vec<_>>());
            prop_assert_eq!(at_raw, bad);
            prop_assert!(s.try_get_raw(&batch(bad).id).is_err());
            if bad > 0 {
                prop_assert_eq!(
                    s.try_get_raw(&batch(0).id).unwrap(),
                    Some(batch(0).bytes)
                );
            }
            prop_assert_eq!(s.try_get_raw(&batch(n + 5).id).unwrap(), None);
            // a log's batches: up to it
            let got: Vec<u64> = match s.log_batches(&id, 0, 1 << 20) {
                Ok(bs) => bs.iter().map(seq_of).collect(),
                Err(_) => vec![],
            };
            prop_assert_eq!(got, (0..bad).collect::<Vec<_>>());
            prop_assert!(s.log_batches(&id, bad, 1 << 20).is_err());
            // a read by event time claims the stream's whole frontier (`Store::read`): one
            // that left the batch out would have its reader take the page as complete
            let read = s.read("s", 0, 1000);
            prop_assert!(read.is_err(), "a read by time past a batch that does not read");
        }
    }

    #[test]
    fn tail_raw_covers_cold_segments_budget_caps_and_errors() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(d.path().join("log"));
        (c.segment_size, c.spares, c.tail_cache_bytes) = (64 << 10, 0, 0);
        let mut log = icecore_storage::Log::open(c).unwrap();
        let db = Db::open(&d.path().join("streams.redb"), 1 << 20).unwrap();
        let s = Store::open(log.reader(), db).unwrap();
        let id = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let multi = |first: u64, count: u64| {
            let evs: Vec<(u64, Vec<u8>)> = (0..count)
                .map(|i| (first + i, payload(first + i)))
                .collect();
            let refs: Vec<(u64, &[u8])> = evs.iter().map(|(t, p)| (*t, p.as_slice())).collect();
            Batch::parse(Batch::encode(&id, first, &refs).unwrap()).unwrap()
        };
        // Write 2 multi-event batches into a sealed + absorbed (cold) segment.
        let b0 = multi(10, 3);
        let b1 = multi(13, 2);
        for b in [&b0, &b1] {
            assert!(matches!(s.reserve(b), Reserve::New));
            let (lsn, _) = write(&mut log, b);
            s.mark_durable(b, lsn);
        }
        assert!(log.seal_active().unwrap());
        log.wait_index().unwrap();
        s.absorb();
        // Write 2 more batches into RAM (active segment).
        let b2 = multi(15, 2);
        let b3 = multi(17, 2);
        for b in [&b2, &b3] {
            assert!(matches!(s.reserve(b), Reserve::New));
            let (lsn, _) = write(&mut log, b);
            s.mark_durable(b, lsn);
        }

        // Exact max_bytes = b0.bytes.len() hits cold `if size >= max_bytes { break; }`.
        let (cold1, next1) = s.tail_raw(0, Some("s"), b0.bytes.len()).unwrap();
        assert_eq!(cold1.len(), 1);
        assert_eq!((&cold1[0].0, cold1[0].1, cold1[0].2), (&id, 10, 13));
        assert_eq!(cold1[0].3, b0.bytes);
        assert_eq!(next1, 1);

        // Next cold batch (first_seq=13, count=2 -> end_seq=15).
        let (cold2, next2) = s.tail_raw(next1, Some("s"), b1.bytes.len()).unwrap();
        assert_eq!(cold2.len(), 1);
        assert_eq!((&cold2[0].0, cold2[0].1, cold2[0].2), (&id, 13, 15));
        assert_eq!(next2, 2);

        // Exact max_bytes = b2.bytes.len() hits RAM `if size >= max_bytes { break; }`.
        let (ram1, next3) = s.tail_raw(next2, Some("s"), b2.bytes.len()).unwrap();
        assert_eq!(ram1.len(), 1);
        assert_eq!((&ram1[0].0, ram1[0].1, ram1[0].2), (&id, 15, 17));
        assert_eq!(next3, 3);

        // Corrupt the sealed .idx file so `reader.entries` errors in `tail_picks`.
        let idx = std::fs::read_dir(d.path().join("log"))
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .find(|p| p.file_name().unwrap().to_string_lossy().ends_with(".idx"))
            .unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&idx)
            .unwrap()
            .set_len(0)
            .unwrap();
        assert!(s.tail_raw(0, Some("s"), 1 << 20).is_err());
    }
}

/// Model test of what the store keeps of its peers' logs and its own boots (`PeerState`, under
/// a lock of its own): after every step it agrees with a reference, and a restart from a
/// checkpoint taken at any step finds what the reference held then.
#[cfg(test)]
mod model_peers {
    use super::model_release::open;
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        SetPeer(u32, u64, Lsn),
        Forget,
        Boot(u64, Lsn),
        Restart,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                4 => (0u32..3, 0u64..4, 0u64..100).prop_map(|(p, i, n)| Op::SetPeer(p, i, n)),
                1 => Just(Op::Forget),
                4 => (0u64..80, 0u64..100).prop_map(|(i, n)| Op::Boot(i, n)),
                1 => Just(Op::Restart),
            ],
            1..120,
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        /// Why: repair goes on in a peer's log from where it got to, and a peer that follows
        /// this node's log goes back to where every boot since its own opened (`rejoin`): a
        /// position or a boot lost, or one kept from before a `forget_peers`, makes repair skip
        /// records or a follower miss them, across a restart too.
        #[test]
        fn the_peers_positions_and_the_boots_are_what_a_reference_keeps(ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let (_log, mut s) = open(&dir, false);
            let (mut peers, mut boots) = (BTreeMap::new(), vec![]);
            for op in ops {
                match op {
                    Op::SetPeer(p, i, n) => {
                        s.set_peer(p, i, n);
                        peers.insert(p, (i, n));
                    }
                    Op::Forget => {
                        s.forget_peers();
                        peers.clear();
                    }
                    Op::Boot(i, n) => {
                        s.boot(i, n);
                        boots.push((i, n));
                        boots.drain(..boots.len().saturating_sub(BOOTS));
                    }
                    Op::Restart => {
                        s.checkpoint().unwrap();
                        s = Store::open(s.reader.clone(), s.db.share()).unwrap();
                    }
                }
                for p in 0..3 {
                    prop_assert_eq!(s.peer(p), peers.get(&p).copied());
                }
                for theirs in 0..80 {
                    prop_assert_eq!(s.rejoin(100, theirs), rejoin(100, theirs, &boots));
                }
            }
        }
    }
}

#[cfg(test)]
mod model_news {
    use super::model_release::{batch, log_it, open, write};
    use super::*;
    use proptest::prelude::*;
    use std::sync::atomic::Ordering::Relaxed;

    const S: &str = "s";

    /// A live feed's wake (`Node::cursor_feed`): the logs with news, their batches, and the
    /// cursor past them.
    fn wake(s: &Store, cursor: &mut Cursor, news: &mut News, max: usize) -> Vec<bytes::Bytes> {
        let logs = s.news(S, cursor, news);
        let (bytes, moved) = s
            .read_logs(S, cursor, max, Some(&logs), &|_| u64::MAX)
            .unwrap();
        cursor.extend(moved);
        bytes
    }

    /// Why: a live feed reads its stream again whenever it is woken, and every producer start
    /// is a new writer log, so a stream reaches thousands. A wake that looked at every log
    /// cost a feed woken per batch O(starts) a batch, and the nodes' reads starved their
    /// appends (`tests/sdk_model.rs`: 68 ms a batch after 4,000 starts). A wake looks at the
    /// logs with news since the feed's last one and those it was behind in then.
    #[test]
    fn a_wake_looks_at_the_logs_with_news_however_many_the_stream_has() {
        for n in [8u64, 256] {
            let dir = tempfile::tempdir().unwrap();
            let (mut log, s) = open(&dir, false);
            let mut add = |epoch, seq| {
                let b = batch(S, epoch, seq);
                assert!(matches!(s.reserve(&b), Reserve::New));
                log_it(&mut log, &s, &b);
            };
            for epoch in 1..=n {
                add(epoch, 0);
            }
            let (mut cursor, mut news) = (Cursor::new(), News::default());
            let viewed = || s.viewed.load(Relaxed);
            assert_eq!(wake(&s, &mut cursor, &mut news, 1 << 20).len(), n as usize);
            let v = viewed();
            assert!(wake(&s, &mut cursor, &mut news, 1 << 20).is_empty());
            assert_eq!(viewed() - v, 0, "an idle wake, of {n} logs");
            add(n / 2, 1);
            let v = viewed();
            assert_eq!(wake(&s, &mut cursor, &mut news, 1 << 20).len(), 1);
            assert_eq!(viewed() - v, 1, "a wake after one batch, of {n} logs");
            // (a read by event time still reads every log: one event a batch)
            let (events, _) = s.read(S, 0, 1 << 20).unwrap();
            assert_eq!(events.len() as u64, n + 1, "the event read of {n} logs");
        }
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// a batch of a log (3: another stream's) takes its place in the node's log, at any
        /// sequence it has not had (late ones: a repair)
        Write(usize, prop::sample::Index),
        /// one of the batches written becomes durable
        Sync(prop::sample::Index),
        /// the stream's retention keeps this many bytes
        Trim(u64),
        Absorb,
        /// the stream leaves RAM
        Doze,
        /// the feed wakes, and a reader of every log reads from the same place
        Read,
        /// a restore says the log begins at this sequence (`start_at`)
        StartAt(usize, u64),
        /// the feed ends, and its reader opens another from its place
        Open,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                5 => (0..4usize, any::<prop::sample::Index>()).prop_map(|(l, i)| Op::Write(l, i)),
                6 => any::<prop::sample::Index>().prop_map(Op::Sync),
                1 => (0..300u64).prop_map(Op::Trim),
                1 => Just(Op::Absorb),
                1 => Just(Op::Doze),
                4 => Just(Op::Read),
                1 => (0..3usize, 1..7u64).prop_map(|(l, k)| Op::StartAt(l, k)),
                1 => Just(Op::Open),
            ],
            1..80,
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Why: a feed's wake reads only the logs with news since its last (`Store::news`),
        /// and must read what a read of every log does, or a reader misses a batch or waits
        /// with one to read (crates/models/src/livefeed.rs, CursorNews). After every step a feed's wake, of
        /// two batches at most (a log left behind), and a cursor read of every log from the
        /// same place agree. Between wakes anything goes: batches late and out of order,
        /// retention, the stream out of RAM and back, a restore that says where a log begins.
        #[test]
        fn a_wake_reads_what_a_read_of_every_log_does(ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let (mut log_, s) = open(&dir, true);
            let max = 2 * batch(S, 1, 0).bytes.len();
            let (mut feed, mut reference) = (Cursor::new(), Cursor::new());
            let mut news = News::default();
            let mut written: Vec<(Batch, Lsn)> = vec![];
            let mut had: BTreeSet<(usize, u64)> = BTreeSet::new();
            for op in ops {
                match op.clone() {
                    Op::Write(l, i) => {
                        let free: Vec<u64> = (0..5).filter(|q| !had.contains(&(l, *q))).collect();
                        if !free.is_empty() {
                            let seq = free[i.index(free.len())];
                            let b = match l {
                                3 => batch("x", 1, seq),
                                _ => batch(S, l as u64 + 1, seq),
                            };
                            if matches!(s.reserve(&b), Reserve::New) {
                                had.insert((l, seq));
                                let lsn = write(&mut log_, &b).0;
                                written.push((b, lsn));
                            }
                        }
                    }
                    Op::Sync(i) if !written.is_empty() => {
                        let (b, lsn) = written.remove(i.index(written.len()));
                        s.mark_durable(&b, lsn);
                    }
                    Op::Sync(_) => {}
                    Op::Trim(bytes) => _ = s.trim_stream(S, Some(bytes), None, 0),
                    Op::Absorb => s.absorb(),
                    Op::Doze => {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                    }
                    Op::Read => {}
                    Op::StartAt(l, k) => _ = s.start_at(&batch(S, l as u64 + 1, 0).id.log, k),
                    Op::Open => news = News::default(),
                }
                if !matches!(op, Op::Read) {
                    continue;
                }
                let logs = s.news(S, &feed, &mut news);
                let (got, moved) = s.read_logs(S, &feed, max, Some(&logs), &|_| u64::MAX).unwrap();
                feed.extend(moved);
                let (want, next) = s.read_cursor(S, &reference, max).unwrap();
                reference = next;
                prop_assert_eq!(got, want);
                prop_assert_eq!(&feed, &reference);
            }
        }
    }
}

/// Retention against an owner's checkpoint under shuttle (`--cfg shuttle`, ci.yml's `shuttle`
/// job), on the real store: a retention pass (`trim_stream`, `cut`) on one thread, and on
/// another what `LocalNode::owned_control` does with a checkpoint an owner tells it (`pin`, the
/// copy written, `keep`). Model rule `ckpt_held` (crates/models/src/owned.rs): a node takes a
/// checkpoint only while its retention left it, and from then on retention keeps it. Whatever
/// the schedule, a checkpoint the node took is one it holds.
#[cfg(all(test, shuttle))]
mod model_shuttle {
    use super::*;
    use crate::proto::{batch_crc, encode_log_key};

    /// parking_lot's API on shuttle's primitives (a poisoned lock fails the run anyway).
    pub mod sync {
        pub use shuttle::sync::MutexGuard;

        #[derive(Debug, Default)]
        pub struct Mutex<T>(shuttle::sync::Mutex<T>);

        impl<T> Mutex<T> {
            pub fn new(t: T) -> Mutex<T> {
                Mutex(shuttle::sync::Mutex::new(t))
            }
            pub fn lock(&self) -> MutexGuard<'_, T> {
                self.0.lock().unwrap()
            }
            pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
                self.0.try_lock().ok()
            }
        }
    }

    fn owner() -> LogId {
        LogId {
            stream: "s".into(),
            writer: crate::proto::OWNER.into(),
            epoch: 1,
        }
    }

    /// An owner log's four batches, logged once: each run loads a store of them afresh.
    fn logged() -> (tempfile::TempDir, icecore_storage::Log) {
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path());
        c.spares = 0;
        let mut log = icecore_storage::Log::open(c).unwrap();
        for seq in 0..4 {
            let b = Batch::encode(&owner(), seq, &[(1, b"e")]).unwrap();
            let m = Meta {
                key: encode_log_key(&owner()),
                first_seq: seq,
                count: 1,
                tag: batch_crc(&b),
                time_ms: 0,
                accept_ms: 0,
            };
            log.append(&[(m, &b[..])]).unwrap();
        }
        (dir, log)
    }

    fn run(reader: &Reader, cut: bool) {
        let s = Arc::new(Store::load(reader.clone()).unwrap());
        let owner = owner();
        // the copy as the node keeps it: a checkpoint it took, at 2
        let copy: Arc<Mutex<Option<u64>>> = Arc::default();
        let retention = {
            let s = s.clone();
            shuttle::thread::spawn(move || match cut {
                false => s.trim_stream("s", Some(0), None, 0),
                true => s.cut("s", |_, _| true),
            })
        };
        let own = {
            let (s, copy, owner) = (s.clone(), copy.clone(), owner.clone());
            shuttle::thread::spawn(move || {
                let took = s.pin(&owner, 2).then_some(2);
                *copy.lock() = took;
                s.keep("s", took);
            })
        };
        retention.join().unwrap();
        own.join().unwrap();
        if let Some(k) = *copy.lock() {
            let first = s.ids(&owner, 0, 1).unwrap().first().map(|x| x.0);
            assert!(
                first.is_some_and(|f| f <= k),
                "took {k}, holds from {first:?}"
            );
        }
    }

    fn iterations() -> usize {
        std::env::var("SHUTTLE_ITERATIONS").map_or(1000, |n| n.parse().unwrap())
    }

    /// Why: a node that took a checkpoint retention then took hands a claim one it cannot read
    /// (the model's `MC_owned_checkpoint_trimmed_first`, inside one node: retention read the
    /// bound before the owner's request pinned it). Against its own retention and the node's
    /// cut, random and PCT schedules.
    #[test]
    fn a_checkpoint_the_node_took_is_one_it_holds() {
        use shuttle::scheduler::{PctScheduler, RandomScheduler};
        // (the store's steps take more stack than shuttle's default 60 KiB)
        let config = || {
            let mut c = shuttle::Config::new();
            c.stack_size = 4 << 20;
            c
        };
        let (_dir, log) = logged();
        for cut in [false, true] {
            let r = log.reader();
            let random = RandomScheduler::new(iterations());
            shuttle::Runner::new(random, config()).run(move || run(&r, cut));
            let r = log.reader();
            let pct = PctScheduler::new(3, iterations());
            shuttle::Runner::new(pct, config()).run(move || run(&r, cut));
        }
    }
}
