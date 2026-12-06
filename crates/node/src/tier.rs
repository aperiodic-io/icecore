//! The object store's packs, shared by the Core uploader and the Enterprise archive
//! (the design notes, Part 1; the Tiered model, crates/models/src/tiered.rs, and
//! icecore-models `archive_pack`).
//!
//! A pass puts the new chunks of every log of a scope in one object, a pack (`encode_pack`),
//! with marks of what it decided (a log's delete, its retention floor), named for when, by whom
//! and how long, `<url>/<scope>/pack/<ms>-<node>-<n>.<bytes>`. What this module holds is the
//! part that is no cluster's: a pack put and read back (`Packer::put_pack`), its index read
//! (`Packer::read_index`), a chunk read by its range (`Packer::get_packed`), and compaction
//! (`Packer::compact`, `Packs::kept`). icecore-cluster's archive (`Dest`) is one `Packer`; the
//! Core uploader (`Uploader`) of a node alone is the other.
//!
//! The uploader keeps the node's `REMOTE` table in `streams.redb` (`summary::Remote`): each
//! chunk the store holds of a log, by its pack and range. The model's rules, and the function
//! that keeps each:
//!
//!   confirm           `Uploader::flush`: a chunk is recorded in `REMOTE` only once its pack
//!                     reads back whole (`Packer::put_pack`)
//!   reads             `Uploader::adopt`: a node with nothing recorded (replaced) or a pack it
//!                     put and did not record (a crash after the PUT) takes the store's chunks
//!                     from the packs whose index reads, and each chunk only once it decodes
//!   compact_confirms  `Packer::compact`: an old pack goes only once its rewrite reads back,
//!                     and `REMOTE` moved to it (`Uploader::compact`), and
//!                     `compact_grace_ms` after that (`Packer::reap`)
//!   by_record, owners, marks_kept, dedupe (archive_pack): `Packs::kept`; a node alone is the
//!                     only owner of its packs
//!
//! Every call to the store has a deadline (`ObjectStoreConfig::timeout_ms`), and none is made
//! on the append path: an append notes its log (`Dirty::note`), and a pass of its own puts it.

use crate::archive::{
    Chunk, Entry, Held, Item, Name, PACK_HEAD, Stored, decode_chunk, encode_chunk, encode_pack,
    pack_index, pack_index_len, rewrite_items, scope,
};
use crate::node::LocalNode;
use crate::obj::Bucket;
use crate::proto::{Batch, LogId};
use crate::store::Store;
use crate::summary::{Db, Remote};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// About what a chunk holds of batches.
pub const CHUNK_BYTES: usize = 8 << 20;
/// No chunk is larger (a chunk ends within one batch past `CHUNK_BYTES`), and a restore
/// reads nothing larger into memory.
pub const MAX_OBJECT: u64 = (CHUNK_BYTES + 2 * crate::proto::MAX_FRAME_BYTES) as u64;
/// About what a pack holds before it is put (a test's packs are small: a pass puts several).
pub const PACK_BYTES: usize = if cfg!(any(test, feature = "test-util")) {
    32 << 10
} else {
    CHUNK_BYTES
};
/// No pack is larger: `PACK_BYTES` of chunks and their entries, or one chunk and its entry.
pub const MAX_PACK: u64 = MAX_OBJECT + (1 << 18);
/// What a read of a pack's index asks for first: the whole index, but for a pack of thousands
/// of logs (a test's: a few).
pub const INDEX_READ: u64 = if cfg!(any(test, feature = "test-util")) {
    64
} else {
    64 << 10
};
/// A node alone looks at all its store holds this often (and at its first pass): what a
/// crash left there is taken or compacted then, and the logs it holds chunks of are looked
/// at for their floors and deletes.
// Limitation: one listing and a read of every pack's index an hour; the packs' indexes in a
// table of their own if a store holds more than that should read
const SWEEP: Duration = Duration::from_secs(3600);

/// The object store a node keeps its logs' chunks in (`NodeConfig::object_store`): the
/// default destination, and (Enterprise) those a tenant can name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectStoreConfig {
    /// `s3://bucket/prefix`, or `file:///dir` for a mounted filesystem: the default
    /// destination, the streams of no tenant and of a tenant that names none.
    pub url: String,
    /// The store's options by `object_store`'s names, over the `AWS_*` variables. A
    /// credential belongs in the environment, or in a file the options name.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    /// What one call to the store may take, its retries included.
    #[serde(default = "timeout_ms")]
    pub timeout_ms: u64,
    /// How often a pass runs: with the time a pack takes to upload, the recovery point while
    /// the store answers (`icecore_archive_lag_seconds`).
    #[serde(default = "interval_ms")]
    pub interval_ms: u64,
    /// A pack whose live chunks are fewer bytes than this percent of it is put again with
    /// them alone (one with a deleted log's chunk at once).
    #[serde(default = "pack_live_percent")]
    pub pack_live_percent: u8,
    /// A pack compaction put again is removed this long after its rewrite read back: a read
    /// of it under way meanwhile still finds it.
    #[serde(default = "compact_grace_ms")]
    pub compact_grace_ms: u64,
    /// Enterprise: a node whose heartbeat in a destination is older than this is taken for
    /// gone, and the next node of each of its streams' lists puts them. Longer than a pass
    /// takes. None: 30 s.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takeover_ms: Option<u64>,
    /// Enterprise: the destinations a tenant's record can name (`icecore-node tenant
    /// --archive`), by name: 1 to 32 of a-z, 0-9 and `-`, and not `default`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub destinations: BTreeMap<String, Destination>,
}

/// A store a tenant's streams go to (`ObjectStoreConfig::destinations`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    /// `s3://bucket/prefix`, or `file:///dir`, as `url`.
    pub url: String,
    /// The store's options by `object_store`'s names, over the `AWS_*` variables.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

fn timeout_ms() -> u64 {
    10_000
}
fn interval_ms() -> u64 {
    5_000
}
fn pack_live_percent() -> u8 {
    50
}
fn compact_grace_ms() -> u64 {
    60_000
}

/// Counted since the node started, for one store.
#[derive(Default)]
pub struct Stats {
    pub chunks: AtomicU64,
    pub bytes: AtomicU64,
    /// Sequences that retention dropped here before any chunk held them.
    pub skipped: AtomicU64,
    /// Logs whose archive here began where this node did not know what lay below: the
    /// store held nothing of the log, and the node had trimmed part of it before it first
    /// looked (`Pass::since`). What lay below is not counted in `skipped`.
    pub unknown_starts: AtomicU64,
    /// Chunks dropped: trimmed, of a deleted log, or put again (a mark says each dead, and
    /// compaction removes its bytes).
    pub pruned: AtomicU64,
    /// Passes that failed.
    pub failures: AtomicU64,
    /// Times the nodes whose heartbeat is fresh changed, and this node looked at all the
    /// destination holds again: around each, a batch may be in two chunks.
    pub takeovers: AtomicU64,
    /// Looks at everything the destination holds that ended (an hour apart, and at each
    /// takeover or change of a tenant's destination).
    pub sweeps: AtomicU64,
    /// Packs put: each holds chunks of many logs, counted in `chunks`.
    pub packs: AtomicU64,
    /// Packs this node removed or put again with what was live in them (compaction).
    pub compacted: AtomicU64,
    /// Of the packs' bytes at the last look at everything, the thousandths that are live.
    pub live_permille: AtomicU64,
    /// Keyed events put with their event dropped: a copy of a dedup id the archive holds
    /// (crates/models/src/dedup_read.rs rule `index`).
    pub late_copies: AtomicU64,
    /// Ids the archive's index let go before the stream's window, at its cap
    /// (`dedup_max_entries`): a later copy of one is put again (`MC_dedup_read_index_expired`).
    pub ids_dropped: AtomicU64,
    /// Chunks a node alone took into `REMOTE` from the store's packs (`Uploader::adopt`).
    pub adopted: AtomicU64,
}

/// No answer: the deadline, or a test's fault.
pub fn lost() -> object_store::Error {
    object_store::Error::Generic {
        store: "archive",
        source: "no answer (the deadline, or a test's fault)".into(),
    }
}

/// A read that failed for what the object is (missing, damaged, of another version, gone)
/// is passed over when `lossy`, and said; an error of the store itself is never.
pub fn passed<T>(read: Result<T>, lossy: bool) -> Result<Option<T>> {
    match read {
        Ok(object) => Ok(Some(object)),
        Err(e) if lossy && e.downcast_ref::<object_store::Error>().is_none() => {
            tracing::warn!("object store: {e:#}");
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// The logs appended to since a pass put them (or the streams deleted since, `K`): since when
/// (ms since the epoch), and how many times.
pub struct Dirty<K = LogId>(parking_lot::Mutex<BTreeMap<K, (u64, u64)>>);

impl<K> Default for Dirty<K> {
    fn default() -> Self {
        Dirty(Default::default())
    }
}

impl<K: Ord + Clone> Dirty<K> {
    /// A batch of `log` is durable here: the next pass looks at the log.
    pub fn note(&self, log: &K) {
        self.note_at(log, crate::store::now_ms());
    }

    /// `k` waits since `at` (ms), or since before if it waited already.
    pub fn note_at(&self, k: &K, at: u64) {
        let mut dirty = self.0.lock();
        let w = dirty.entry(k.clone()).or_insert((at, 0));
        (w.0, w.1) = (w.0.min(at), w.1 + 1);
    }

    /// What waits, as a pass begins.
    pub fn noted(&self) -> (u64, BTreeMap<K, (u64, u64)>) {
        (crate::store::now_ms(), self.0.lock().clone())
    }

    /// The logs a pass that began at `noted` is done with: they wait no more, unless
    /// noted since.
    pub fn settle<'a>(
        &self,
        done: impl IntoIterator<Item = &'a K>,
        (began, noted): &(u64, BTreeMap<K, (u64, u64)>),
    ) where
        K: 'a,
    {
        let mut dirty = self.0.lock();
        for log in done {
            match (dirty.get_mut(log), noted.get(log)) {
                (Some(now), Some(then)) if now.1 == then.1 => drop(dirty.remove(log)),
                // (noted again since the pass began: what it read may end before it, and
                // waits, as old as the pass at most)
                (Some(now), _) => now.0 = now.0.max(*began),
                (None, _) => {}
            }
        }
    }

    /// The logs waiting, each with since when.
    pub fn all(&self) -> Vec<(K, u64)> {
        (self.0.lock().iter())
            .map(|(l, (at, _))| (l.clone(), *at))
            .collect()
    }
}

/// Packs and what their indexes say, by an id each (icecore-models `archive_pack`).
#[derive(Default)]
pub struct Packs {
    /// By id; None: gone.
    pub all: Vec<Option<Pack>>,
    /// What the store holds of each log: its chunks and marks, each with its pack's id.
    pub view: BTreeMap<LogId, Stored>,
    /// Packs compaction put again, to remove once their time has come (`Packer::reap`).
    pub doomed: Vec<(Instant, Path)>,
}

pub struct Pack {
    pub path: Path,
    pub size: u64,
    /// The node that put it, by its name (`Packer::put_pack`).
    pub owner: Option<u32>,
    pub entries: Vec<(LogId, Entry)>,
}

impl Pack {
    /// Where in this pack its chunk `c` of `log` is: its offset and length.
    pub fn place(&self, log: &LogId, c: &Held) -> Option<(u64, u64)> {
        self.entries.iter().find_map(|(l, e)| match *e {
            Entry::Chunk {
                from,
                to,
                begin,
                era,
                off,
                len,
            } if l == log && (from, to, begin, era) == (c.from, c.to, c.begin, c.era) => {
                Some((off, len))
            }
            _ => None,
        })
    }
}

impl Packs {
    pub fn add(&mut self, path: Path, size: u64, entries: Vec<(LogId, Entry)>) -> usize {
        let id = self.all.len();
        for (log, entry) in &entries {
            Self::hold(&mut self.view, log, entry, id);
        }
        let owner = owner_of(&path);
        self.all.push(Some(Pack {
            path,
            size,
            owner,
            entries,
        }));
        id
    }

    fn hold(view: &mut BTreeMap<LogId, Stored>, log: &LogId, entry: &Entry, at: usize) {
        let stored = view.entry(log.clone()).or_default();
        match *entry {
            Entry::Chunk {
                from,
                to,
                begin,
                era,
                ..
            } => stored.chunks.push(Held {
                from,
                to,
                begin,
                era,
                at,
            }),
            Entry::Floor(floor) => stored.floors.push((floor, at)),
            Entry::Tomb => stored.tombs.push(at),
        }
    }

    pub fn remove(&mut self, id: usize) {
        for (log, _) in self.all[id].take().map(|p| p.entries).unwrap_or_default() {
            if let Some(s) = self.view.get_mut(&log) {
                s.chunks.retain(|c| c.at != id);
                s.floors.retain(|f| f.1 != id);
                s.tombs.retain(|t| *t != id);
            }
        }
    }

    /// A pack put, known from here on as the store holds it.
    pub fn note(&mut self, path: Path, pack: &Bytes) -> Result<usize> {
        let index = pack_index(pack, pack.len() as u64)?;
        Ok(self.add(path, pack.len() as u64, index))
    }

    /// Of pack `id`'s entries, those compaction keeps (icecore-models `archive_pack`: a chunk
    /// not `dead`, a mark still `needed`), the bytes of chunks among them, and whether a chunk
    /// it drops is of a log whose delete the store holds (the deletion bound waits on it).
    ///
    /// A mark is judged only on a whole view (`whole`: at the look at everything): between
    /// looks this node does not know the packs other nodes put since, and a tomb dropped
    /// because no chunk of its log seemed left would let one of those chunks come back to a
    /// restore (`marks_kept`). Marks then stay as they are.
    ///
    /// A chunk a later pack of node `me`'s holds as it is is dropped too (`dedupe`: a crash
    /// between a rewrite's put and the old pack's delete leaves copies), so the latest copy
    /// stays; a copy in another node's pack is never judged by, as that node may drop it.
    pub fn kept(&self, me: u32, id: usize, pack: &Pack, whole: bool) -> (Vec<usize>, u64, bool) {
        let (mut kept, mut live, mut gone) = (vec![], 0, false);
        for (i, (log, entry)) in pack.entries.iter().enumerate() {
            let s = &self.view[log];
            let keep = match *entry {
                Entry::Chunk {
                    from,
                    to,
                    begin,
                    era,
                    len,
                    ..
                } => {
                    let c = Held {
                        from,
                        to,
                        begin,
                        era,
                        at: id,
                    };
                    let mine = |at: usize| {
                        let pack = self.all.get(at).and_then(Option::as_ref);
                        pack.is_some_and(|p| p.owner == Some(me))
                    };
                    let copy = |d: &Held| d.at > id && Held { at: id, ..*d } == c && mine(d.at);
                    let dead = s.dead(&c);
                    gone |= dead && s.tomb();
                    let dead = dead || s.chunks.iter().any(copy);
                    live += if dead { 0 } else { len };
                    !dead
                }
                Entry::Floor(floor) => !whole || s.needed(id, Some(floor)),
                Entry::Tomb => !whole || s.needed(id, None),
            };
            if keep {
                kept.push(i);
            }
        }
        (kept, live, gone)
    }
}

/// What a pass puts in packs, by scope, until each is put: the items,
/// and about how many bytes of pack they make.
#[derive(Default)]
pub struct Pending(pub BTreeMap<String, (Vec<(LogId, Item)>, usize)>);

impl Pending {
    /// About what `item` takes of a pack: its bytes, and its entry in the index.
    fn size(log: &LogId, item: &Item) -> usize {
        let bytes = match item {
            Item::Chunk { bytes, .. } => bytes.len(),
            _ => 0,
        };
        bytes + 64 + log.stream.len() + log.writer.len()
    }

    pub fn add(&mut self, log: &LogId, item: Item) {
        let (items, size) = self.0.entry(scope(&log.stream).to_string()).or_default();
        *size += Self::size(log, &item);
        items.push((log.clone(), item));
    }

    /// Whether the log's scope holds something, and with `item` its pack would pass
    /// `PACK_BYTES`: it is put first, and no pack is larger than that, or than one chunk.
    pub fn full(&self, log: &LogId, item: &Item) -> bool {
        let size = self.0.get(scope(&log.stream)).map_or(0, |s| s.1);
        size > 0 && size + Self::size(log, item) > PACK_BYTES
    }
}

/// The length a pack's name says it has (`<ms>-<node>-<n>.<bytes>`); None: not a pack's name.
pub fn named_size(path: &Path) -> Option<u64> {
    let file = path.filename()?;
    file.rsplit_once('.').and_then(|(_, len)| len.parse().ok())
}

/// A pack's name in `PACK_NAMES`: its path, after its destination's name and a tab for one
/// that is not the default (`Packer::dest`; a path never holds a tab: `object_store`
/// escapes it).
pub fn pack_key(dest: &str, path: &Path) -> String {
    match dest {
        "" => path.to_string(),
        dest => format!("{dest}\t{path}"),
    }
}

/// `pack_key` read back: the destination ("": the default) and the path.
pub fn pack_of(name: &str) -> (&str, Path) {
    let (dest, path) = name.split_once('\t').unwrap_or(("", name));
    (dest, Path::from(path))
}

/// The node that put the pack at `path`, by its name (`<ms>-<node>-<n>.<bytes>`).
pub fn owner_of(path: &Path) -> Option<u32> {
    let file = path.filename().unwrap_or_default();
    file.split('-').nth(1).and_then(|n| n.parse().ok())
}

/// The index of the pack at `path` in `bucket`, by a read of its head and index alone
/// (`pack_index`).
async fn index_of(
    bucket: &(impl Bucket + ?Sized),
    path: &Path,
    size: u64,
) -> Result<Vec<(LogId, Entry)>> {
    let get = |n: u64| bucket.call("GET", bucket.store().get_range(path, 0..n));
    let mut b = get(size.min(INDEX_READ)).await?;
    let need = pack_index_len(&b[..PACK_HEAD.min(b.len())]).with_context(|| format!("{path}"))?;
    if need > b.len() {
        ensure!(need as u64 <= size, "{path}: an index past the pack's end");
        b = get(need as u64).await?;
    }
    pack_index(&b, size).with_context(|| format!("{path}"))
}

/// One of `Uploader::dests`, a tenant's own destination, called with the uploader's deadline.
struct Other<'a>(&'a Uploader, &'a Arc<dyn ObjectStore>);

impl Bucket for Other<'_> {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        self.1
    }

    fn call<T: Send>(
        &self,
        what: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> impl Future<Output = object_store::Result<T>> + Send {
        self.0.call(what, f)
    }
}

/// A store packs are put in, with its deadline: an archive destination, or a node alone's.
#[allow(async_fn_in_trait)] // (implemented in this workspace only: no caller needs its bounds)
pub trait Packer: Bucket {
    fn prefix(&self) -> &Path;
    /// The destination's name in `PACK_NAMES` (`pack_key`): "" for the default.
    fn dest(&self) -> &str {
        ""
    }
    /// The packs this node named so far.
    fn named(&self) -> &AtomicU64;
    fn faults(&self) -> &Hooks;
    fn stats(&self) -> &Stats;
    /// `pack_live_percent`.
    fn live_percent(&self) -> u64;
    /// How long a pack compaction put again stays (`compact_grace_ms`).
    fn grace(&self) -> Duration;
    /// Refused: a call that puts or removes may not be made now (the archive's Deadline).
    fn may_write(&self, _until: Option<Instant>) -> Result<()> {
        Ok(())
    }

    /// Puts a pack of `items` under the scope (icecore-models `archive_pack`, `confirm`): the
    /// logs' chunks and marks in it count only once the store gives these bytes back under its
    /// name, which says who put it, when, and how long it is.
    async fn put_pack(
        &self,
        me: u32,
        scope: &str,
        items: &[(LogId, Item)],
        until: Option<Instant>,
    ) -> Result<(Path, Bytes)> {
        let pack = Bytes::from(encode_pack(items));
        let n = self.named().fetch_add(1, Relaxed);
        let file = format!("{:013}-{me}-{n}.{}", crate::store::now_ms(), pack.len());
        let path = (self.prefix().clone().join(scope).join("pack")).join(file.as_str());
        self.may_write(until)?;
        #[cfg(any(test, feature = "test-util"))]
        gate(self.faults(), "pack").await;
        let sent = pack.clone();
        #[cfg(any(test, feature = "test-util"))]
        let (sent, unanswered) = {
            let mut f = self.faults().lock();
            let sent = if std::mem::take(&mut f.tear) {
                Bytes::new()
            } else {
                sent
            };
            (sent, std::mem::take(&mut f.unanswered))
        };
        self.put_object(&path, sent, PutMode::Create).await?;
        #[cfg(any(test, feature = "test-util"))]
        ensure!(!unanswered, "the PUT's answer was lost (a test's fault)");
        let there = self.get_object(&path, MAX_PACK).await?.map(|got| got.1);
        ensure!(
            there.as_ref() == Some(&pack),
            "{path}: the pack put does not read back"
        );
        self.stats().packs.fetch_add(1, Relaxed);
        Ok((path, pack))
    }

    /// A pack's index, by a read of its head and index alone (`index_of`).
    async fn read_index(&self, path: &Path, size: u64) -> Result<Vec<(LogId, Entry)>> {
        index_of(self, path, size).await
    }

    /// The chunk of `log` named `name` at `off` of the pack at `path`, fetched and decoded.
    async fn get_packed(&self, log: &LogId, name: &Name, path: &Path, off: u64) -> Result<Chunk> {
        let range = off..off + name.len;
        let bytes = self
            .call("GET", self.store().get_range(path, range))
            .await?;
        decode_chunk(&bytes, log, name.from, name.to).with_context(|| format!("{path} at {off}"))
    }

    /// Compacts packs `ids` of `packs`: one with nothing kept is removed; one that drops a
    /// deleted log's chunk, or keeps fewer live bytes than `live_percent` of its size, is put
    /// again with what it keeps (read back whole, `compact_confirms`). The old ones go to
    /// `packs.doomed`, removed `grace` from now (`reap`). Returns each pack it removed from
    /// the view, with its rewrite's id if it has one.
    async fn compact(
        &self,
        me: u32,
        packs: &mut Packs,
        ids: Vec<usize>,
        whole: bool,
        until: Option<Instant>,
    ) -> Result<Vec<(Pack, Option<usize>)>> {
        let mut out = vec![];
        for id in ids {
            let pack = packs.all[id].as_ref().expect("a pack");
            let (kept, live, gone) = packs.kept(me, id, pack, whole);
            let (path, size, owner) = (pack.path.clone(), pack.size, pack.owner);
            let entries = pack.entries.clone();
            if kept.len() == entries.len() {
                continue;
            }
            if !kept.is_empty() && !gone && live * 100 >= size * self.live_percent() {
                continue;
            }
            let mut new = None;
            if !kept.is_empty() {
                let got = self.get_object(&path, MAX_PACK).await?;
                let whole = got.with_context(|| format!("{path}: gone before its compaction"))?;
                let keep: Vec<(LogId, Entry)> = kept.iter().map(|i| entries[*i].clone()).collect();
                let items = rewrite_items(&whole.1, &keep);
                // (a chunk that does not read is not copied as if it did)
                for (log, item) in &items {
                    if let Item::Chunk {
                        from, to, bytes, ..
                    } = item
                    {
                        decode_chunk(bytes, log, *from, *to).with_context(|| format!("{path}"))?;
                    }
                }
                let scope = scope(&items[0].0.stream).to_string();
                let (at, bytes) = self.put_pack(me, &scope, &items, until).await?;
                new = Some(packs.note(at, &bytes)?);
            }
            packs.remove(id);
            packs
                .doomed
                .push((crate::clock::now() + self.grace(), path.clone()));
            let old = Pack {
                path,
                size,
                owner,
                entries,
            };
            out.push((old, new));
        }
        Ok(out)
    }

    /// Removes the packs compaction put again whose time has come.
    async fn reap(&self, packs: &mut Packs, until: Option<Instant>) -> Result<()> {
        let now = crate::clock::now();
        while let Some(i) = packs.doomed.iter().position(|d| d.0 <= now) {
            self.may_write(until)?;
            self.delete_object(&packs.doomed[i].1).await?;
            packs.doomed.swap_remove(i);
            self.stats().compacted.fetch_add(1, Relaxed);
        }
        Ok(())
    }
}

/// The Core uploader: a node's log, in packs in its object store, and what they hold in its
/// `REMOTE` table. A node alone's passes put its log (`Uploader::pass`); in a cluster the
/// archive's do (icecore-cluster's `Dest`, through `record`, `take` and `compact_marked`), and
/// this one serves cold reads and deletes alone (`LocalNode::uploads`).
pub struct Uploader {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    deadline: Duration,
    pub interval: Duration,
    grace: Duration,
    live_percent: u64,
    named: AtomicU64,
    pass: tokio::sync::Mutex<Pass>,
    /// Logs appended to since a pass put them.
    pub dirty: Dirty,
    /// Streams deleted since a pass followed them, each with when its oldest delete not yet
    /// followed was made (ms): `icecore_deleted_oldest_seconds{copy="archive"}`.
    deleted: Dirty<String>,
    pub stats: Stats,
    pub faults: Hooks,
    /// When it opened (ms): what the node took before is behind since, until its first look.
    opened: u64,
    /// A look at all the store holds went through on the node's disk (`adopt`, `Db::adopted`):
    /// until then `REMOTE` may not name all of it (a node replaced empty), and a cold read
    /// looks first.
    adopted: AtomicBool,
    /// Held while `REMOTE` names packs (`Db::next_pack` to `Db::remote_commit`): a cluster's
    /// destinations, its cold reads and its deletes name them each from a task of its own.
    naming: tokio::sync::Mutex<()>,
    /// Enterprise: the tenants' destinations' stores, by name, for a cold read of a chunk
    /// `REMOTE` names there (`pack_key`).
    dests: BTreeMap<String, (Arc<dyn ObjectStore>, Path)>,
}

#[derive(Default)]
struct Pass {
    /// When it last looked at all the store holds (`adopt`); None: not since it started.
    swept: Option<Instant>,
    /// The packs compaction put again, waiting out their grace (nothing else of the store
    /// is held here between passes: `REMOTE` is).
    doomed: Vec<(Instant, Path)>,
}

impl Bucket for Uploader {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    #[cfg_attr(not(any(test, feature = "test-util")), allow(unused_variables))]
    async fn call<T: Send>(
        &self,
        what: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> object_store::Result<T> {
        #[cfg(any(test, feature = "test-util"))]
        {
            let f = self.faults.lock();
            if f.down || (what == "GET" && f.get_down) {
                return Err(lost());
            }
        }
        tokio::time::timeout(self.deadline, f)
            .await
            .unwrap_or_else(|_| Err(lost()))
    }
}

impl Packer for Uploader {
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
    fn grace(&self) -> Duration {
        self.grace
    }
}

/// What a pass decided of a log beside its chunks: the rows a confirmed mark makes dead.
enum Mark {
    Floor(u64),
    Tomb,
}

/// A row of `REMOTE` to record (with its pack's path) or to drop (None).
pub type Row = (LogId, u64, Option<(Path, Remote)>);

/// A run's first and last sequence and its batches, each with when the node took it.
pub type Run = (u64, u64, Vec<(Batch, Option<u64>)>);

/// The next run of `log`'s batches the node holds durable (below `synced`) from `at`, and
/// from where the log begins here (`local`), up to its first hole below `contiguous`, of
/// about `CHUNK_BYTES`: a chunk's (`Uploader::upload_log`, icecore-cluster's
/// `Dest::archive_log`). Each batch with when the node took it (ms, if known). None:
/// nothing past `at`.
pub fn next_run(
    node: &LocalNode,
    log: &LogId,
    (at, local, contiguous): (u64, u64, u64),
    synced: icecore_storage::Lsn,
) -> Result<Option<Run>> {
    let (mut range, mut run) = (None, vec![]);
    let below = node
        .store
        .log_batches_below(log, at.max(local), CHUNK_BYTES, synced);
    for (bytes, lsn) in below.map_err(anyhow::Error::msg)? {
        let b = Batch::parse(bytes)?;
        let (first, end) = (b.id.first_seq, b.end_seq());
        match range {
            // (one that ends at or below `at` is in a chunk; what lies between `at` and the
            // first that is not was dropped here before it was read)
            None if end > at && first < contiguous => range = Some((first, end)),
            Some((from, to)) if first == to => range = Some((from, end)),
            _ => continue,
        }
        // (when its batch was accepted: a restore keeps it)
        run.push((b, node.store.time_at(lsn)));
    }
    Ok(range.map(|(from, to)| (from, to, run)))
}

impl Uploader {
    pub fn open(cfg: &ObjectStoreConfig) -> Result<Uploader> {
        let (store, prefix) = crate::obj::open_store(&cfg.url, &cfg.options)?;
        let mut dests = BTreeMap::new();
        for (name, d) in &cfg.destinations {
            dests.insert(name.clone(), crate::obj::open_store(&d.url, &d.options)?);
        }
        Ok(Uploader {
            store,
            prefix,
            deadline: Duration::from_millis(cfg.timeout_ms),
            interval: Duration::from_millis(cfg.interval_ms.max(1)),
            grace: Duration::from_millis(cfg.compact_grace_ms),
            live_percent: cfg.pack_live_percent as u64,
            named: AtomicU64::new(0),
            pass: Default::default(),
            dirty: Dirty::default(),
            deleted: Default::default(),
            stats: Stats::default(),
            faults: Default::default(),
            opened: crate::store::now_ms(),
            adopted: AtomicBool::new(false),
            naming: Default::default(),
            dests,
        })
    }

    /// The stream was deleted here below some epoch, at `at` (ms): the next pass follows it.
    pub fn note_deleted(&self, stream: &str, at: u64) {
        self.deleted.note_at(&stream.to_string(), at);
    }

    /// When the oldest delete was made that a pass has yet to follow (ms).
    pub fn oldest_deleted(&self) -> Option<u64> {
        self.deleted.all().into_iter().map(|d| d.1).min()
    }

    /// One pass (the Tiered model's Pass, Confirm and compaction): the logs appended to, and
    /// those of a stream deleted since, as far as the node holds them durable, put in packs a
    /// scope at a time; each pack's chunks then recorded in `REMOTE`, the rows its marks make
    /// dead dropped, and the packs holding those logs compacted. At its first pass, and an
    /// hour apart, it looks at all the store holds first (`adopt`), and at every log `REMOTE`
    /// names.
    pub async fn pass(&self, node: &LocalNode, now: u64) -> Result<()> {
        let passed = self.pass_inner(node, now).await;
        if passed.is_err() {
            self.stats.failures.fetch_add(1, Relaxed);
        }
        passed
    }

    async fn pass_inner(&self, node: &LocalNode, now: u64) -> Result<()> {
        let mut p = self.pass.lock().await;
        // (what waits before the sync: a batch noted once it returned is past it, and waits on;
        // a stream deleted again during the pass waits on too)
        let (noted, deleted) = (self.dirty.noted(), self.deleted.noted());
        // Bound: nothing a chunk holds can be taken back by a crash (the Archive model)
        let synced = node.wal.sync().await?;
        #[cfg(any(test, feature = "test-util"))]
        gate(&self.faults, "synced").await;
        let db = node.store.db();
        let mut logs: BTreeSet<LogId> = noted.1.keys().cloned().collect();
        let sweep = p.swept.is_none_or(|at| crate::clock::elapsed(at) >= SWEEP);
        // (an earlier change's rule: what the store holds is taken before anything is put, at the first
        // pass after a start above all: a node behind it puts none of what it holds already)
        if sweep {
            self.adopt(node, &mut p.doomed, &self.prefix).await?;
            // (and every log the node holds: what was appended before a restart and not put
            // waits in no dirty set)
            let held = node.store.frontiers(None).into_iter().map(|f| f.log);
            logs.extend(held.filter(|l| !l.stream.starts_with("__")));
            logs.extend(db.remote_logs(b"").map_err(anyhow::Error::msg)?);
        }
        for stream in deleted.1.keys() {
            let of = db.remote_logs(&of_stream(stream));
            logs.extend(of.map_err(anyhow::Error::msg)?);
        }
        let me = node.cfg.id;
        let (mut pending, mut work) = (Pending::default(), Work::default());
        for log in &logs {
            // (a pass awaits the store only once a pack is full: it gives the runtime back
            // between logs)
            tokio::task::yield_now().await;
            self.upload_log(node, log, (synced, now), &mut pending, &mut work)
                .await?;
        }
        self.flush(node, &mut pending, &mut work).await?;
        self.compact_marked(
            self,
            node,
            (me, None),
            &work.marked,
            |_| true,
            &mut p.doomed,
        )
        .await?;
        self.reap_doomed(&mut p.doomed).await?;
        self.dirty.settle(&logs, &noted);
        self.deleted.settle(deleted.1.keys(), &deleted);
        // (only a pass that went through: the logs a look at everything found wait for the
        // next otherwise)
        if sweep {
            p.swept = Some(crate::clock::now());
            self.stats.sweeps.fetch_add(1, Relaxed);
        }
        Ok(())
    }

    /// One writer log: a tomb if it is deleted and `REMOTE` names chunks of it, a floor if
    /// retention dropped a chunk `REMOTE` names, and what the node holds durable past the
    /// last chunk `REMOTE` names, from where the log begins here (each chunk's `begin`). Of a
    /// tier log, where it begins is the store's, its remote floor (`remote_floor`), not the
    /// node's (`now`: remote retention's clock, ms).
    async fn upload_log(
        &self,
        node: &LocalNode,
        log: &LogId,
        (synced, now): (icecore_storage::Lsn, u64),
        pending: &mut Pending,
        work: &mut Work,
    ) -> Result<()> {
        let db = node.store.db();
        let ends = db.remote_ends(log).map_err(anyhow::Error::msg)?;
        let (local, deleted_below) = node.store.begins(log);
        if log.epoch < deleted_below {
            if ends.is_some() {
                self.pend(node, log, Item::Tomb, pending, work).await?;
            }
            return Ok(());
        }
        // (all below `contiguous` is here, or was trimmed; past it the node waits for repair)
        let held = node.store.frontiers(Some(&log.stream));
        let held = held.into_iter().find(|f| f.log == *log);
        let contiguous = held.as_ref().map_or(0, |f| f.contiguous);
        let floor = floor_of(node, log, held.is_some(), now)?;
        if ends.is_some_and(|(first, _)| first <= floor) {
            self.pend(node, log, Item::Floor(floor), pending, work)
                .await?;
        }
        let mut at = ends.map_or(0, |e| e.1);
        while let Some((from, to, run)) = next_run(node, log, (at, local, contiguous), synced)? {
            let begin = floor.min(from);
            let times: Vec<u64> = run.iter().map(|b| b.1.unwrap_or(0)).collect();
            let run: Vec<Bytes> = run.into_iter().map(|b| b.0.bytes).collect();
            let chunk = encode_chunk(log, from, to, begin, &run, &times);
            work.accepted
                .insert((log.clone(), to), times.last().copied().unwrap_or(0));
            let item = Item::Chunk {
                from,
                to,
                begin,
                era: 0,
                bytes: chunk.into(),
            };
            self.pend(node, log, item, pending, work).await?;
            at = to;
        }
        Ok(())
    }

    /// `item` of `log` to wait for its pack, what waits put first if the item would take its
    /// pack past `PACK_BYTES`.
    async fn pend(
        &self,
        node: &LocalNode,
        log: &LogId,
        item: Item,
        pending: &mut Pending,
        work: &mut Work,
    ) -> Result<()> {
        if pending.full(log, &item) {
            self.flush(node, pending, work).await?;
        }
        pending.add(log, item);
        Ok(())
    }

    /// Puts what waits in packs, a scope at a time (`confirm`), each recorded once it reads
    /// back (`record`). A pack that is not known put records nothing: the next pass puts its
    /// logs again from what `REMOTE` names.
    async fn flush(&self, node: &LocalNode, pending: &mut Pending, work: &mut Work) -> Result<()> {
        for (scope, (items, _)) in std::mem::take(&mut pending.0) {
            let (path, pack) = self.put_pack(node.cfg.id, &scope, &items, None).await?;
            self.record(self, node, &items, &path, &pack, work).await?;
        }
        Ok(())
    }

    /// A pack of `packer`'s put and read back (`confirm`), recorded: its chunks in `REMOTE`
    /// with its name, the rows its marks make dead dropped (counted in `pruned`; the packs
    /// holding them, and the mark's, marked for compaction in `work`), and the rows
    /// `work.dropped` holds of its logs, in one transaction.
    pub async fn record(
        &self,
        packer: &impl Packer,
        node: &LocalNode,
        items: &[(LogId, Item)],
        path: &Path,
        pack: &Bytes,
        work: &mut Work,
    ) -> Result<()> {
        let db = node.store.db();
        let (mut rows, mut marks, mut pruned, mut marked) = (vec![], vec![], 0, false);
        // (each item's entry, in order: a chunk's place in the pack)
        for ((log, item), (_, entry)) in items.iter().zip(pack_index(pack, pack.len() as u64)?) {
            for to in work.dropped.remove(log).unwrap_or_default() {
                rows.push((log.clone(), to, None));
            }
            match item {
                Item::Floor(f) => marks.push((log.clone(), Mark::Floor(*f))),
                Item::Tomb => marks.push((log.clone(), Mark::Tomb)),
                Item::Chunk { bytes, to, .. } => {
                    let accept_ms = work.accepted.remove(&(log.clone(), *to)).unwrap_or(0);
                    if let Entry::Chunk {
                        from,
                        era,
                        off,
                        len,
                        ..
                    } = entry
                    {
                        let row = Remote {
                            pack: 0,
                            from,
                            off,
                            len,
                            era,
                            accept_ms,
                        };
                        rows.push((log.clone(), *to, Some((path.clone(), row))));
                    }
                    packer.stats().chunks.fetch_add(1, Relaxed);
                    (packer.stats().bytes).fetch_add(bytes.len() as u64, Relaxed);
                }
            }
        }
        // (a mark read back: the chunks below it are dead in the store, and compaction takes
        // their bytes from the packs that hold them, the pack of the mark with them)
        for (log, mark) in marks {
            for (to, row) in db.remote_rows(&log).map_err(anyhow::Error::msg)? {
                if matches!(mark, Mark::Tomb) || matches!(mark, Mark::Floor(f) if to <= f) {
                    rows.push((log.clone(), to, None));
                    pruned += 1;
                    work.marked.insert(row.pack);
                }
            }
            marked = true;
        }
        packer.stats().pruned.fetch_add(pruned, Relaxed);
        // (the pack is named whatever it holds: a mark's is judged with the packs it kills)
        let id = self
            .commit(db, packer.dest(), vec![], rows, Some(path))
            .await?;
        if marked {
            work.marked.extend(id);
        }
        Ok(())
    }

    /// Rows recorded and dropped (`Row`), and packs forgotten (`dropped`), in one durable
    /// transaction: a pack of `dest`'s `PACK_NAMES` lacks is named first (under `naming`), and
    /// so is `name`, whose number it returns.
    pub async fn commit(
        &self,
        db: &Db,
        dest: &str,
        dropped: Vec<u32>,
        rows: Vec<Row>,
        name: Option<&Path>,
    ) -> Result<Option<u32>> {
        if rows.is_empty() && dropped.is_empty() && name.is_none() {
            return Ok(None);
        }
        let _naming = self.naming.lock().await;
        // Limitation: every pack's name read at each commit; a table by name if a store holds
        // more packs than that reads fast
        let mut ids: HashMap<String, u32> = (db.pack_names().map_err(anyhow::Error::msg)?)
            .into_iter()
            .map(|(id, name)| (name, id))
            .collect();
        for id in &dropped {
            ids.retain(|_, v| v != id);
        }
        let (mut names, mut next) = (vec![], db.next_pack().map_err(anyhow::Error::msg)?);
        let mut id = |path: &Path| {
            let key = pack_key(dest, path);
            *ids.entry(key.clone()).or_insert_with(|| {
                names.push((next, key));
                next += 1;
                next - 1
            })
        };
        let named = name.map(&mut id);
        let rows: Vec<(LogId, u64, Option<Remote>)> = (rows.into_iter())
            .map(|(log, to, row)| {
                let row = row.map(|(path, row)| Remote {
                    pack: id(&path),
                    ..row
                });
                (log, to, row)
            })
            .collect();
        let db = db.share();
        crate::node::blocking(move || db.remote_commit(&names, &dropped, &rows))
            .await?
            .map_err(anyhow::Error::msg)?;
        Ok(named)
    }

    /// The packs of `packer`'s that `REMOTE` names by `ids`, by their indexes: what
    /// compaction judges by.
    async fn view_of(&self, packer: &impl Packer, db: &Db, ids: &BTreeSet<u32>) -> Result<Packs> {
        let mut packs = Packs::default();
        for &id in ids {
            let name = db.pack_name(id).map_err(anyhow::Error::msg)?;
            let name = name.with_context(|| format!("REMOTE names pack {id}, PACK_NAMES none"))?;
            let (dest, path) = pack_of(&name);
            if dest != packer.dest() {
                continue;
            }
            let size = named_size(&path).context("a pack's name")?;
            // (one removed whole, a deleted tenant's, is judged no more)
            let index = match packer.read_index(&path, size).await {
                Err(e) if store_error(&e) => return Err(e),
                Err(e) if e.downcast_ref::<object_store::Error>().is_some() => continue,
                index => index?,
            };
            packs.add(path, size, index);
        }
        Ok(packs)
    }

    /// Compaction of `packer`'s packs that hold the logs a pass marked (`marked`), by what
    /// those packs say (marks kept: the view is not the whole store), of those `compacts`
    /// says are this node's (`me`) to compact, its calls within `until` (a look's deadline).
    pub async fn compact_marked(
        &self,
        packer: &impl Packer,
        node: &LocalNode,
        (me, until): (u32, Option<Instant>),
        marked: &BTreeSet<u32>,
        compacts: impl Fn(&Pack) -> bool,
        doomed: &mut Vec<(Instant, Path)>,
    ) -> Result<()> {
        if marked.is_empty() {
            return Ok(());
        }
        let db = node.store.db();
        let mut packs = self.view_of(packer, db, marked).await?;
        let ids = (0..packs.all.len())
            .filter(|&i| packs.all[i].as_ref().is_some_and(&compacts))
            .collect();
        let moved = Packer::compact(packer, me, &mut packs, ids, false, until).await?;
        self.moved(packer, db, &packs, moved).await?;
        doomed.append(&mut packs.doomed);
        Ok(())
    }

    /// `REMOTE` moved from each pack of `packer`'s compaction removed (`compact_confirms`): a
    /// row of a chunk names where the chunk is now, its rewrite or a later copy of this
    /// node's (`dedupe`), and goes if none holds it. Before the old pack is removed (`reap`).
    pub async fn moved(
        &self,
        packer: &impl Packer,
        db: &Db,
        packs: &Packs,
        moved: Vec<(Pack, Option<usize>)>,
    ) -> Result<()> {
        if moved.is_empty() {
            return Ok(());
        }
        let named: HashMap<String, u32> = (db.pack_names().map_err(anyhow::Error::msg)?)
            .into_iter()
            .map(|(id, name)| (name, id))
            .collect();
        let (mut dropped, mut rows) = (vec![], vec![]);
        for (old, _) in moved {
            let Some(&was) = named.get(&pack_key(packer.dest(), &old.path)) else {
                continue;
            };
            dropped.push(was);
            for (log, e) in &old.entries {
                let Entry::Chunk {
                    from,
                    to,
                    begin,
                    era,
                    ..
                } = *e
                else {
                    continue;
                };
                let row = db.remote_row(log, to).map_err(anyhow::Error::msg)?;
                let Some(row) = row.filter(|r| r.pack == was) else {
                    continue;
                };
                let c = Held {
                    from,
                    to,
                    begin,
                    era,
                    at: 0,
                };
                // (the latest pack that holds it: a rewrite is put after the copies it keeps;
                // the same bytes: its length is the row's)
                let now = packs
                    .all
                    .iter()
                    .flatten()
                    .rev()
                    .find_map(|p| Some((p, p.place(log, &c)?)));
                let row = now.map(|(p, (off, _))| (p.path.clone(), Remote { off, ..row }));
                rows.push((log.clone(), to, row));
            }
        }
        self.commit(db, packer.dest(), dropped, rows, None).await?;
        Ok(())
    }

    async fn reap_doomed(&self, doomed: &mut Vec<(Instant, Path)>) -> Result<()> {
        let mut packs = Packs {
            doomed: std::mem::take(doomed),
            ..Default::default()
        };
        let reaped = self.reap(&mut packs, None).await;
        *doomed = packs.doomed;
        reaped
    }

    /// What a look at `packer`'s store found (`packs`: its packs and their indexes) recorded in
    /// `REMOTE` (the Tiered model's Adopt, rule `reads`): of each log `keep` says, every live
    /// chunk `REMOTE` does not reach yet, once it decodes. A row that names a pack the look
    /// did not find (another copy's compaction removed it under a cold read) is pointed at the
    /// copy of its chunk found. What the node alone's look and the archive's take.
    pub async fn take(
        &self,
        packer: &impl Packer,
        node: &LocalNode,
        packs: &Packs,
        keep: impl Fn(&LogId) -> bool,
    ) -> Result<()> {
        let db = node.store.db();
        let names: HashMap<String, u32> = (db.pack_names().map_err(anyhow::Error::msg)?)
            .into_iter()
            .map(|(id, name)| (name, id))
            .collect();
        let found: BTreeSet<u32> = (packs.all.iter().flatten())
            .filter_map(|p| names.get(&pack_key(packer.dest(), &p.path)).copied())
            .collect();
        let mut rows = vec![];
        for (log, s) in packs.view.iter().filter(|(l, _)| keep(l)) {
            let ends = db.remote_ends(log).map_err(anyhow::Error::msg)?;
            let mut end = ends.map_or(0, |e| e.1);
            let mut chunks: Vec<&Held> = s.chunks.iter().filter(|c| !s.dead(c)).collect();
            chunks.sort_by_key(|c| (c.to, std::cmp::Reverse(c.at)));
            let mut moved = BTreeSet::new();
            for c in chunks {
                let row = db.remote_row(log, c.to).map_err(anyhow::Error::msg)?;
                let lost = row.is_some_and(|r| !found.contains(&r.pack));
                if c.to <= end && !(lost && moved.insert(c.to)) {
                    continue;
                }
                let pack = packs.all[c.at].as_ref().expect("a pack");
                let (off, len) = pack.place(log, c).expect("its pack's own chunk");
                let name = Name {
                    from: c.from,
                    to: c.to,
                    len,
                };
                let read = packer.get_packed(log, &name, &pack.path, off).await;
                let Some(chunk) = passed(read, true)? else {
                    continue;
                };
                let row = Remote {
                    pack: 0,
                    from: c.from,
                    off,
                    len,
                    era: c.era,
                    accept_ms: chunk.accept_ms.last().copied().unwrap_or(0),
                };
                rows.push((log.clone(), c.to, Some((pack.path.clone(), row))));
                end = end.max(c.to);
            }
        }
        packer.stats().adopted.fetch_add(rows.len() as u64, Relaxed);
        self.commit(db, packer.dest(), vec![], rows, None).await?;
        Ok(())
    }

    /// The look at everything (the Tiered model's Adopt, rule `reads`): the store's packs
    /// listed, every one's index read, and what they hold taken into `REMOTE` (`take`): all of
    /// it for a node replaced with nothing recorded, the packs of a PUT whose answer a crash
    /// took for one restarted. A node alone then removes the packs cut short (no node
    /// confirmed them) and compacts every pack on the whole view; in a cluster that is the
    /// archive's (`Dest::sweep`), and this look takes the tier streams' chunks alone.
    ///
    /// `within`: the prefix looked at, all the store's or a scope's (a cold read's or a
    /// delete's).
    pub async fn adopt(
        &self,
        node: &LocalNode,
        doomed: &mut Vec<(Instant, Path)>,
        within: &Path,
    ) -> Result<()> {
        let alone = node.alone();
        let all = self.list_objects(within).await?;
        let mut listed: Vec<(Path, u64)> = vec![];
        for m in all {
            let pack = m.location.parts().any(|p| p.as_ref() == "pack");
            match named_size(&m.location) {
                Some(len) if pack && len == m.size => listed.push((m.location, m.size)),
                Some(_) if pack && alone => self.delete_object(&m.location).await?,
                _ => {}
            }
        }
        listed.sort();
        let mut packs = Packs::default();
        for (path, size) in listed {
            // (an index that does not read names nothing: its chunks are put again)
            let Some(index) = passed(self.read_index(&path, size).await, true)? else {
                continue;
            };
            packs.add(path, size, index);
        }
        let keep = |l: &LogId| alone || node.tier_class(&l.stream);
        self.take(self, node, &packs, keep).await?;
        if alone {
            // (how much of the packs' bytes is live: what compaction leaves,
            // `pack_live_percent`; of all the store's, not one scope's)
            let me = node.cfg.id;
            if within == &self.prefix {
                self.stats
                    .live_permille
                    .store(live_permille(me, &packs), Relaxed);
            }
            let ids = (0..packs.all.len()).collect();
            let moved = Packer::compact(self, me, &mut packs, ids, true, None).await?;
            self.moved(self, node.store.db(), &packs, moved).await?;
            doomed.append(&mut packs.doomed);
        }
        if within == &self.prefix {
            node.store.db().set_adopted().map_err(anyhow::Error::msg)?;
            self.adopted.store(true, Relaxed);
        }
        Ok(())
    }

    /// The look at all the store holds (`adopt`), if none went through on the node's disk
    /// (`Db::adopted`: since it opened, or before a restart, whose `REMOTE` keeps what it
    /// found): what a cold read takes first (the Tiered model: a node reads only once it
    /// adopted). A node restarted with the store away reads what it holds.
    pub async fn adopted(&self, node: &LocalNode) -> Result<()> {
        if !self.adopted.load(Relaxed) && node.store.db().adopted().map_err(anyhow::Error::msg)? {
            self.adopted.store(true, Relaxed);
        }
        if !self.adopted.load(Relaxed) {
            let mut p = self.pass.lock().await;
            if !self.adopted.load(Relaxed) {
                self.adopt(node, &mut p.doomed, &self.prefix).await?;
            }
        }
        Ok(())
    }

    /// The chunk of tier log `log` that holds `seq`, or the first past it (where the store's
    /// log begins, remote retention having taken what lay below), from the store (the Tiered
    /// model's Read, rules `reads` and `read_retry`): the pack `REMOTE` names, by a ranged GET
    /// of the chunk, decoded. A pack gone (compaction removed it once `REMOTE` moved, after
    /// the look-up) or a chunk that does not read is looked up again, and read while the
    /// look-up names another pack: not once (`MC_tiered_retry_once`: two compactions within
    /// one read). One `REMOTE` still names is looked for in the store (`adopt` of the log's
    /// scope), once. None: `REMOTE` names nothing of the log past `seq`. An error: the store
    /// did not answer, or no pack holds the chunk. (After `adopted`, as `REMOTE` is then whole.)
    pub async fn read_cold(
        &self,
        node: &LocalNode,
        log: &LogId,
        seq: u64,
    ) -> Result<Option<Chunk>> {
        let db = node.store.db();
        let (mut tried, mut looked) = (None, false);
        loop {
            let Some((to, row)) = db.remote_after(log, seq).map_err(anyhow::Error::msg)? else {
                return Ok(None);
            };
            let name = db.pack_name(row.pack).map_err(anyhow::Error::msg)?;
            let name =
                name.with_context(|| format!("REMOTE names pack {}, PACK_NAMES none", row.pack))?;
            let (dest, path) = pack_of(&name);
            if tried.as_ref() == Some(&name) {
                // Limitation: a tenant's own destination is not looked at again here; the
                // archive's look at everything points its rows at the copies it finds
                anyhow::ensure!(
                    !looked && dest.is_empty(),
                    "{log:?} at {seq}: {name} does not read, and no other pack holds it"
                );
                looked = true;
                let within = self.prefix.clone().join(scope(&log.stream));
                let mut p = self.pass.lock().await;
                self.adopt(node, &mut p.doomed, &within).await?;
                continue;
            }
            #[cfg(any(test, feature = "test-util"))]
            gate(&self.faults, "read").await;
            let read = match dest {
                "" => {
                    let chunk = Name {
                        from: row.from,
                        to,
                        len: row.len,
                    };
                    self.get_packed(log, &chunk, &path, row.off).await
                }
                dest => self.get_other(dest, &path, log, (row.from, to), row).await,
            };
            match read {
                Ok(chunk) => return Ok(Some(chunk)),
                Err(e) if store_error(&e) => return Err(e),
                Err(e) => tracing::warn!("object store: {e:#}; looked up again"),
            }
            tried = Some(name);
        }
    }

    /// The chunk `row` names in destination `dest`'s pack at `path`: a ranged GET, decoded.
    async fn get_other(
        &self,
        dest: &str,
        path: &Path,
        log: &LogId,
        (from, to): (u64, u64),
        row: Remote,
    ) -> Result<Chunk> {
        let store = self.dests.get(dest).map(|d| &d.0);
        let store = store.with_context(|| format!("no destination {dest:?} in object_store"))?;
        let range = row.off..row.off + row.len;
        let bytes = self.call("GET", store.get_range(path, range)).await?;
        decode_chunk(&bytes, log, from, to).with_context(|| format!("{path} at {}", row.off))
    }

    /// The epochs of stream's logs the store holds (the Tiered model's Delete, `ask_on_delete`):
    /// the stream's scope looked at first (`adopt`), then `REMOTE`'s logs of it, and those the
    /// packs of the scope in each tenant's own destination name (a tenant's log may be in one
    /// alone, `get_other`, which a node replaced empty has not looked at). An error: a store
    /// did not answer, and a floor picked without them could leave a log of the store's at or
    /// above it, to be read again.
    pub async fn epochs(&self, node: &LocalNode, stream: &str) -> Result<Vec<u64>> {
        let within = self.prefix.clone().join(scope(stream));
        self.adopt(node, &mut self.pass.lock().await.doomed, &within)
            .await?;
        let logs = node.store.db().remote_logs(&of_stream(stream));
        let mut epochs: Vec<u64> = (logs.map_err(anyhow::Error::msg)?.into_iter())
            .map(|l| l.epoch)
            .collect();
        // Limitation: a LIST of the scope in every destination, and a GET of each pack's index,
        // a delete of a tier stream; the tenant's own destination alone if deletes are many
        for (store, prefix) in self.dests.values() {
            let other = Other(self, store);
            for m in other
                .list_objects(&prefix.clone().join(scope(stream)))
                .await?
            {
                let pack = m.location.parts().any(|p| p.as_ref() == "pack");
                if !pack || named_size(&m.location) != Some(m.size) {
                    continue;
                }
                // (an index that does not read names no chunk a node can read)
                let index = passed(index_of(&other, &m.location, m.size).await, true)?;
                let of = index.into_iter().flatten().filter(|e| e.0.stream == stream);
                epochs.extend(of.map(|e| e.0.epoch));
            }
        }
        Ok(epochs)
    }

    /// The uploader's series (the design notes): the archive's names, under `default`.
    pub fn metrics(&self, out: &mut String) {
        type Of = fn(&Stats) -> &AtomicU64;
        let series: [(&str, Of); 8] = [
            ("chunks", |s| &s.chunks),
            ("bytes", |s| &s.bytes),
            ("pruned_chunks", |s| &s.pruned),
            ("failures", |s| &s.failures),
            ("sweeps", |s| &s.sweeps),
            ("packs", |s| &s.packs),
            ("compacted_packs", |s| &s.compacted),
            ("adopted_chunks", |s| &s.adopted),
        ];
        for (name, of) in series {
            let v = of(&self.stats).load(Relaxed);
            out.push_str(&format!(
                "# TYPE icecore_archive_{name}_total counter\n\
                 icecore_archive_{name}_total{{destination=\"default\"}} {v}\n"
            ));
        }
        let now = crate::store::now_ms();
        // (before its first look at everything, what it took before it started is behind too)
        let first = (self.stats.sweeps.load(Relaxed) == 0).then_some(self.opened);
        let lag = match self.dirty.all().iter().map(|d| d.1).chain(first).min() {
            None => 0.0,
            Some(since) => now.saturating_sub(since).max(1) as f64 / 1000.0,
        };
        let ratio = self.stats.live_permille.load(Relaxed) as f64 / 1000.0;
        out.push_str(&format!(
            "# TYPE icecore_archive_lag_seconds gauge\n\
             icecore_archive_lag_seconds{{destination=\"default\"}} {lag}\n\
             # TYPE icecore_archive_pack_live_ratio gauge\n\
             icecore_archive_pack_live_ratio{{destination=\"default\"}} {ratio}\n"
        ));
    }
}

/// Of all the bytes of `packs` (a look at everything), the thousandths that compaction by
/// node `me` keeps live (`icecore_archive_pack_live_ratio`).
pub fn live_permille(me: u32, packs: &Packs) -> u64 {
    let (mut live, mut all) = (0, 0);
    for (id, pack) in packs.all.iter().enumerate() {
        let pack = pack.as_ref().expect("no pack goes before compaction");
        live += packs.kept(me, id, pack, true).1;
        all += pack.size;
    }
    (live * 1000).checked_div(all).unwrap_or(1000)
}

/// Where a log begins in the chunks a pass puts of it (each one's `begin`, the floor mark): the
/// node's own floor, but for a tier log the store's, its remote floor (`remote_floor`; a log the
/// node does not hold, `held` false, is all off its disk).
pub fn floor_of(node: &LocalNode, log: &LogId, held: bool, now: u64) -> Result<u64> {
    let local = node.store.begins(log).0;
    match node.class(&log.stream).filter(|c| c.1.tier) {
        Some((_, c)) => {
            let local = if held { local } else { u64::MAX };
            remote_floor(node.store.db(), log, c.remote_retention_ms, now, local)
        }
        None => Ok(local),
    }
}

/// The start of the keys of `stream`'s logs (`proto::encode_log_key`): its name's length and
/// its name.
pub fn of_stream(stream: &str) -> Vec<u8> {
    let mut key = (stream.len() as u16).to_le_bytes().to_vec();
    key.extend_from_slice(stream.as_bytes());
    key
}

/// Whether a read failed for the store itself (no answer, refused), not for what it read: a
/// pack gone (`NotFound`) or bytes that do not read are looked up again.
fn store_error(e: &anyhow::Error) -> bool {
    let store = e.downcast_ref::<object_store::Error>();
    store.is_some_and(|e| !matches!(e, object_store::Error::NotFound { .. }))
}

/// A tier log's remote floor (the Tiered model's `rfloor`, rule `remote_floor`): where the
/// store's log begins now (its first chunk's start; the node's own floor `local` when it holds
/// no chunk), or past it the end of the chunks whose last batch was accepted more than `keep`
/// before `now` (remote retention; ms), but never past `local`: what the node still holds is
/// not let go (the model's Expire). The uploader's floor mark and each chunk's `begin`.
pub fn remote_floor(db: &Db, log: &LogId, keep: Option<u64>, now: u64, local: u64) -> Result<u64> {
    let rows = db.remote_rows(log).map_err(anyhow::Error::msg)?;
    let start = rows.first().map_or(local, |r| r.1.from);
    let old = |r: &&(u64, Remote)| keep.is_some_and(|k| r.1.accept_ms.saturating_add(k) < now);
    let expired = rows.iter().take_while(old).last().map_or(0, |r| r.0);
    Ok(start.max(expired.min(local)))
}

/// Local retention of a tier stream (the Tiered model's Trim, rule `tier_gate`): of each log
/// past `age`, only what ends at or below the end of what `REMOTE` confirms, contiguous from
/// its first chunk (`Store::trim_stream_below`). With the store away nothing past it goes, and
/// a log `REMOTE` names nothing of keeps everything; so does a stream whose rows do not read.
pub fn trim_tiered(store: &Store, stream: &str, age: u64, now: u64) -> usize {
    if !store.due(stream, age, now) {
        return 0;
    }
    let confirmed = || -> Result<BTreeMap<LogId, u64>, String> {
        let db = store.db();
        let mut below = BTreeMap::new();
        for log in db.remote_logs(&of_stream(stream))? {
            let rows = db.remote_rows(&log)?;
            let mut end = rows.first().map_or(0, |r| r.1.from);
            for (to, r) in rows {
                if r.from > end {
                    break;
                }
                end = to;
            }
            below.insert(log, end);
        }
        Ok(below)
    };
    match confirmed() {
        Ok(below) => store.trim_stream_below(stream, age, now, &below),
        Err(e) => {
            tracing::error!("retention of {stream:?}: REMOTE: {e}; nothing trimmed");
            0
        }
    }
}

/// What a pass carries between its logs and its flushes (`Uploader::record`).
#[derive(Default)]
pub struct Work {
    /// Per chunk pending (its log and end), when its last batch was accepted.
    pub accepted: HashMap<(LogId, u64), u64>,
    /// The packs holding logs whose marks this pass put, and those of the marks.
    pub marked: BTreeSet<u32>,
    /// Rows to drop with the next pack of their log (a replaced batch's chunks, put again a
    /// generation on).
    pub dropped: BTreeMap<LogId, Vec<u64>>,
}

/// A test's faults of a store; nothing outside tests.
#[cfg(any(test, feature = "test-util"))]
pub type Hooks = Arc<parking_lot::Mutex<Faults>>;
#[cfg(not(any(test, feature = "test-util")))]
#[derive(Clone, Default)]
pub struct Hooks;

/// Test fault injection: what this node's calls to one store do.
#[cfg(any(test, feature = "test-util"))]
#[derive(Default)]
pub struct Faults {
    /// Every call fails without reaching the store.
    pub down: bool,
    /// The next PUT of a pack reaches the store, and its answer is lost.
    pub unanswered: bool,
    /// The next PUT of a pack leaves an object that holds nothing under its name, and is
    /// answered as written (the Archive model, Tear).
    pub tear: bool,
    /// This node put no heartbeat for longer than the bound, until its next.
    pub away: bool,
    /// A listing of the whole destination does not answer; any other call does.
    pub sweep_down: bool,
    /// Every DELETE fails without reaching the store; any other call answers.
    pub refuse_deletes: bool,
    /// Every GET fails without reaching the store; a listing still answers.
    pub get_down: bool,
    /// Every call takes this long first, before its deadline starts.
    pub latency: Option<Duration>,
    /// Every call moves the clock a look is held by (`Dest::now`) on by this much, and
    /// takes no longer: a pass that outlives its look on any machine, however fast.
    pub lag: Option<Duration>,
    /// How far the lags moved that clock.
    pub skew: Duration,
    /// How far on the store's clock is, as this node lists it (the heartbeats' times): a
    /// heartbeat lapses by the bound with nothing waiting.
    pub ahead: Duration,
    /// The look at everything's listing does not begin until notified, and outlives any
    /// look meanwhile: a listing longer than the look, however fast the machine.
    pub held: Option<Arc<tokio::sync::Notify>>,
    /// Points a pass is held at, once each (`gate`): "beat", after this node's heartbeat is
    /// put and before the heartbeats are listed; "pack", before a pack's PUT. Passes then
    /// interleave as a test says, whatever the machine.
    pub gates: BTreeMap<&'static str, Gate>,
}

/// A point a pass is held at: it notifies `reached`, then waits for `go`.
#[cfg(any(test, feature = "test-util"))]
#[derive(Clone, Default)]
pub struct Gate {
    pub reached: Arc<tokio::sync::Notify>,
    pub go: Arc<tokio::sync::Notify>,
}

/// The gate at `at`, if a test set one (`Faults::gates`): taken, told it is reached, and
/// waited at until let go.
#[cfg(any(test, feature = "test-util"))]
pub async fn gate(faults: &Hooks, at: &str) {
    let gate = faults.lock().gates.remove(at);
    if let Some(gate) = gate {
        gate.reached.notify_one();
        gate.go.notified().await;
    }
}

/// The node alone's uploader over a `file://` store, against a reference that takes the same
/// steps (the Tiered model's rules that hold without cold reads): what `REMOTE` says is in the
/// store is, byte for byte, and after a pass that went through every acknowledged batch the
/// node still holds is.
#[cfg(test)]
mod model_tiered {
    use super::*;
    use crate::node::{NodeConfig, StreamConfig};
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// A batch of so many events appended to stream `s{0}`.
        Append(u8, u8),
        Pass,
        /// The next pack's PUT torn, or its answer lost.
        Tear,
        Unanswered,
        Down(bool),
        Delete(u8),
        /// Retention past every batch the streams hold.
        Trim,
        Restart,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let op = prop_oneof![
            5 => (0u8..3, 1u8..4).prop_map(|(s, n)| Op::Append(s, n)),
            4 => Just(Op::Pass),
            1 => Just(Op::Tear),
            1 => Just(Op::Unanswered),
            1 => any::<bool>().prop_map(Op::Down),
            1 => (0u8..3).prop_map(Op::Delete),
            1 => Just(Op::Trim),
            1 => Just(Op::Restart),
        ];
        prop::collection::vec(op, 1..30)
    }

    fn config(dir: &std::path::Path, store: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.segment_size = 8 << 10;
        c.target_copies = 1;
        let o = serde_json::json!({
            "url": format!("file://{}", store.display()), "compact_grace_ms": 0,
        });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        let s = StreamConfig {
            retention_ms: Some(3_600_000),
            ..Default::default()
        };
        for i in 0..3 {
            c.streams.insert(format!("s{i}"), s.clone());
        }
        c
    }

    pub(super) type Acked = BTreeMap<LogId, BTreeMap<u64, Bytes>>;

    /// Every row of `REMOTE` names a pack that reads whole, and holds there the row's
    /// sequences of its log as they were acknowledged (`confirm`, `reads`). `all`: and every
    /// acknowledged batch the node holds of a log not deleted is in a row (a pass that went
    /// through), none of a deleted log.
    pub(super) fn check(node: &LocalNode, acked: &Acked, all: bool) -> Result<(), TestCaseError> {
        let db = node.store.db();
        for log in db.remote_logs(b"").unwrap() {
            let (_, below) = node.store.begins(&log);
            prop_assert!(
                !all || log.epoch >= below,
                "a deleted log's rows: {:?}",
                log
            );
            for (to, r) in db.remote_rows(&log).unwrap() {
                let name = db.pack_name(r.pack).unwrap().expect("a named pack");
                let b = Bytes::from(std::fs::read(format!("/{name}")).unwrap());
                prop_assert_eq!(Some(b.len() as u64), named_size(&Path::from(name.as_str())));
                let index = pack_index(&b, b.len() as u64).unwrap();
                let entry = Entry::Chunk {
                    from: r.from,
                    to,
                    begin: 0,
                    era: r.era,
                    off: r.off,
                    len: r.len,
                };
                let same = |e: &&(LogId, Entry)| match (e.1, entry) {
                    (
                        Entry::Chunk {
                            from, to, off, len, ..
                        },
                        Entry::Chunk {
                            from: f,
                            to: t,
                            off: o,
                            len: l,
                            ..
                        },
                    ) => e.0 == log && (from, to, off, len) == (f, t, o, l),
                    _ => false,
                };
                prop_assert!(
                    index.iter().any(|e| same(&e)),
                    "{:?} to {}: not in {}",
                    log,
                    to,
                    name
                );
                let at = r.off as usize..(r.off + r.len) as usize;
                let chunk = decode_chunk(&b[at], &log, r.from, to).unwrap();
                for raw in chunk.batches {
                    let id = Batch::parse(raw.clone()).unwrap().id;
                    prop_assert_eq!(acked[&log].get(&id.first_seq), Some(&raw));
                }
            }
        }
        if all {
            for (log, batches) in acked {
                let (_, below) = node.store.begins(log);
                for &seq in batches.keys().filter(|_| log.epoch >= below) {
                    if node.store.trimmed(log, seq) {
                        continue;
                    }
                    let row = db.remote_at(log, seq).unwrap();
                    prop_assert!(row.is_some(), "{:?} {} in no row", log, seq);
                }
            }
        }
        Ok(())
    }

    fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let cfg = config(d.path(), store.path());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut node = LocalNode::open(cfg.clone()).await.unwrap();
            let (mut acked, mut down) = (Acked::new(), false);
            let mut epochs = [1u64; 3];
            let mut next: BTreeMap<LogId, u64> = BTreeMap::new();
            for op in ops {
                let u = node.uploader.as_ref().unwrap();
                let mut all = false;
                match op {
                    Op::Append(s, n) => {
                        let log = LogId {
                            stream: format!("s{s}"),
                            writer: "w".into(),
                            epoch: epochs[s as usize],
                        };
                        let seq = next.entry(log.clone()).or_default();
                        let events: Vec<(u64, &[u8])> =
                            (0..n as u64).map(|i| (i, &b"event"[..])).collect();
                        let b = Batch::encode(&log, *seq, &events).unwrap();
                        let ack = node.append(1, b.clone()).await;
                        prop_assert!(ack.is_success(), "{:?}", ack);
                        acked.entry(log).or_default().insert(*seq, b);
                        *seq += n as u64;
                    }
                    Op::Pass => all = node.upload_pass().await.is_ok() && !down,
                    Op::Tear => u.faults.lock().tear = true,
                    Op::Unanswered => u.faults.lock().unanswered = true,
                    Op::Down(d) => (down, u.faults.lock().down) = (d, d),
                    Op::Delete(s) => {
                        let floor = node.delete_stream(&format!("s{s}")).await.unwrap();
                        epochs[s as usize] = epochs[s as usize].max(floor);
                    }
                    Op::Trim => node
                        .apply_retention_at(crate::store::now_ms() + 7_200_000)
                        .await
                        .unwrap(),
                    Op::Restart => {
                        node.shutdown().await;
                        drop(node);
                        node = LocalNode::open(cfg.clone()).await.unwrap();
                        node.uploader.as_ref().unwrap().faults.lock().down = down;
                    }
                }
                check(&node, &acked, all)?;
            }
            // the store back and no fault left: a pass goes through, and says so
            let u = node.uploader.as_ref().unwrap();
            *u.faults.lock() = Faults::default();
            node.upload_pass().await.unwrap();
            let m = node.metrics();
            prop_assert!(
                m.contains("icecore_archive_lag_seconds{destination=\"default\"} 0\n"),
                "{}",
                m
            );
            prop_assert!(
                m.contains("icecore_deleted_oldest_seconds{copy=\"archive\"} 0\n"),
                "{}",
                m
            );
            check(&node, &acked, true)
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        /// Why (the Tiered model, `confirm` and `reads`; icecore-models `archive_pack`,
        /// `compact_confirms`): the node records a chunk as the store's only once its pack
        /// reads back, through torn PUTs, lost answers, a store away, restarts, deletes and
        /// retention; a later read (U4's cold read, a restore) finds there what was
        /// acknowledged. And once the store answers, the log goes on from what `REMOTE` says:
        /// every batch the node holds is in a row.
        #[test]
        fn the_uploader_records_only_what_the_store_holds(ops in ops()) {
            run(ops)?;
        }
    }
}

/// The object store's config: one for a node alone and for a cluster, whose Enterprise fields
/// a Community node refuses by name.
#[cfg(test)]
mod props_config {
    use super::*;
    use crate::node::{NodeConfig, edition};
    use proptest::prelude::*;

    proptest! {
        /// Why: `object_store` is the one config of the store, the archive's and the cold
        /// tier's (the design notes, U5). What a cluster adds (`takeover_ms`,
        /// `destinations`) reads back as written, and is never written when not given, so a
        /// node alone's config keeps its shape. A Community node runs alone with no tenants:
        /// it refuses each by its name rather than run without it, and an Enterprise one
        /// takes it. A field not of the config is refused, not ignored.
        #[test]
        fn the_enterprise_fields_round_trip_and_a_community_node_refuses_each_by_name(
            takeover in proptest::option::of(1u64..100_000),
            dests in prop::collection::btree_map("[a-z0-9-]{1,8}", "[a-z]{1,6}", 0..3),
        ) {
            let mut v = serde_json::json!({ "url": "file:///s" });
            if let Some(ms) = takeover {
                v["takeover_ms"] = ms.into();
            }
            for (name, dir) in &dests {
                v["destinations"][name] = serde_json::json!({ "url": format!("file:///{dir}") });
            }
            let c: ObjectStoreConfig = serde_json::from_value(v.clone()).unwrap();
            prop_assert_eq!(c.takeover_ms, takeover);
            prop_assert_eq!(c.destinations.len(), dests.len());
            prop_assert_eq!(serde_json::to_value(&c).unwrap().as_object().unwrap().len(),
                6 + takeover.is_some() as usize + !dests.is_empty() as usize);
            let again: ObjectStoreConfig =
                serde_json::from_value(serde_json::to_value(&c).unwrap()).unwrap();
            prop_assert_eq!(&again, &c);
            let mut n = NodeConfig::single(0, "a", "/nonexistent/x".into(), "t".into());
            n.target_copies = 1;
            n.object_store = Some(c);
            let community = edition(&n, false);
            prop_assert_eq!(community.is_ok(), takeover.is_none() && dests.is_empty());
            if let Err(e) = community {
                let e = e.to_string();
                let name = match dests.is_empty() {
                    true => "object_store.takeover_ms",
                    false => "object_store.destinations",
                };
                prop_assert!(e.contains(name) && e.contains("needs the Enterprise edition"), "{}", e);
            }
            prop_assert!(edition(&n, true).is_ok());
            v["takeover"] = 1.into();
            prop_assert!(serde_json::from_value::<ObjectStoreConfig>(v).is_err());
        }
    }
}

#[cfg(test)]
mod props_tier {
    use super::*;
    use crate::node::NodeConfig;

    /// Why: a node alone (the Community binary, `LocalNode::until_fault`) puts its log in the
    /// store by passes of their own, `interval_ms` apart, that no append waits for: a batch
    /// acknowledged is in a pack within about an interval, and the node's metrics count it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_alone_puts_what_it_takes_within_an_interval() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        (c.target_copies, c.segment_size) = (1, 1 << 20);
        let o = serde_json::json!({
            "url": format!("file://{}", store.path().display()), "interval_ms": 20,
        });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        let node = LocalNode::open(c.clone()).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        // (restarted before it put it: until its first pass it has not looked at what it took
        // before it started, and is behind since it opened)
        node.shutdown().await;
        drop(node);
        let node = LocalNode::open(c).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let lag = |m: &str| -> f64 {
            let l = m
                .lines()
                .find(|l| l.starts_with("icecore_archive_lag_seconds"));
            l.unwrap().rsplit(' ').next().unwrap().parse().unwrap()
        };
        let behind = lag(&node.metrics());
        assert!(
            behind > 0.0 && behind < 10.0,
            "behind, in seconds: {behind}"
        );
        // (a pass that fails is said, and the next goes on)
        node.uploader.as_ref().unwrap().faults.lock().down = true;
        let serving = tokio::spawn({
            let node = node.clone();
            async move { node.until_fault().await }
        });
        let u = node.uploader.as_ref().unwrap();
        while u.stats.failures.load(Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        u.faults.lock().down = false;
        let deadline = crate::clock::now() + Duration::from_secs(20);
        while node.store.db().remote_at(&log, 0).unwrap().is_none() {
            assert!(crate::clock::now() < deadline, "not put");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        serving.abort();
        // (all the packs live, as the look at everything found the store: none)
        let m = node.metrics();
        let ratio = "icecore_archive_pack_live_ratio{destination=\"default\"} 1\n";
        assert!(m.contains(ratio), "{m}");
        // (and a node with no store has no pass to make)
        let d = tempfile::tempdir().unwrap();
        let mut none = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        none.segment_size = 1 << 20;
        LocalNode::open(none)
            .await
            .unwrap()
            .upload_pass()
            .await
            .unwrap();
        assert!(
            node.metrics()
                .contains("icecore_archive_chunks_total{destination=\"default\"} 1\n")
        );
    }

    /// Why (the Tiered model, `reads`): a node with nothing recorded takes the store's chunks
    /// into `REMOTE`, but only from a pack whose index reads and only a chunk that decodes: a
    /// damaged one taken would be counted as held, and retention would trim past it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replaced_node_adopts_only_what_reads() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let log = |w: &str| LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        };
        let dir = store.path().join("_").join("pack");
        std::fs::create_dir_all(&dir).unwrap();
        // (a pack of one chunk; `damage` flips a byte at an offset from its start or its end)
        for (n, w, damage) in [
            (0, "index", Some(12i64)),
            (1, "chunk", Some(-2)),
            (2, "whole", None),
        ] {
            let b = Batch::encode(&log(w), 0, &[(0, &b"x"[..])]).unwrap();
            let chunk = Bytes::from(encode_chunk(&log(w), 0, 1, 0, &[b], &[7]));
            let item = Item::Chunk {
                from: 0,
                to: 1,
                begin: 0,
                era: 0,
                bytes: chunk,
            };
            let mut pack = encode_pack(&[(log(w), item)]);
            if let Some(at) = damage {
                let at = if at < 0 { pack.len() as i64 + at } else { at } as usize;
                pack[at] ^= 1;
            }
            let name = format!("{:013}-9-{n}.{}", 1 + n, pack.len());
            std::fs::write(dir.join(name), pack).unwrap();
        }
        // (an object that is no pack is left as it is, whatever its name ends in; a pack cut
        // short of its name's length goes: no node confirmed it)
        let stray = store.path().join("_").join("README.2");
        let short = dir.join("0000000000009-9-9.999");
        std::fs::write(&stray, b"x").unwrap();
        std::fs::write(&short, b"PCAP").unwrap();
        let node = LocalNode::open(alone(d.path(), store.path()))
            .await
            .unwrap();
        node.upload_pass().await.unwrap();
        assert!(stray.exists() && !short.exists());
        let db = node.store.db();
        assert_eq!(db.remote_logs(b"").unwrap(), vec![log("whole")]);
        let (_, row) = db.remote_at(&log("whole"), 0).unwrap().unwrap();
        assert_eq!(
            row.accept_ms, 7,
            "its last batch's accept time, from the chunk"
        );
        assert_eq!(
            node.uploader.as_ref().unwrap().stats.adopted.load(Relaxed),
            1
        );
    }

    /// Why: in a cluster the archive's pass of each stream's first fresh node puts its logs
    /// (`icecore_cluster::archive`), and the node's own uploader puts none (`uploads`): two
    /// would put every batch twice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_in_a_cluster_leaves_its_logs_to_the_archive_s_pass() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(alone(d.path(), store.path()))
            .await
            .unwrap();
        assert!(node.alone() && node.uploads().is_some());
        let _cluster = crate::node::fake_ext::Fake::default().attach(&node);
        assert!(!node.alone() && node.uploads().is_none());
    }

    fn alone(dir: &std::path::Path, store: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        // (small segments: a test's directory holds a few MiB, not a spare 64 MiB segment each)
        (c.target_copies, c.segment_size) = (1, 1 << 20);
        let o = serde_json::json!({
            "url": format!("file://{}", store.display()), "compact_grace_ms": 0,
        });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        c
    }

    fn log(w: &str) -> LogId {
        LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        }
    }

    /// The store's files under `store`, by name.
    fn files(store: &std::path::Path) -> Vec<std::path::PathBuf> {
        let (mut out, mut dirs) = (vec![], vec![store.to_path_buf()]);
        while let Some(d) = dirs.pop() {
            for e in std::fs::read_dir(&d).unwrap().flatten() {
                match e.file_type().unwrap().is_dir() {
                    true => dirs.push(e.path()),
                    false => out.push(e.path()),
                }
            }
        }
        out.sort();
        out
    }

    /// Why: a log the node holds with a gap (repair has yet to fill it) is put up to the gap and
    /// no further, as the archive does: past it is not the log's next. And a pass whose chunks
    /// would take a scope's pack past `PACK_BYTES` puts it first and goes on in another.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_is_put_up_to_its_gap_and_a_full_pack_is_put_first() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(alone(d.path(), store.path()))
            .await
            .unwrap();
        // (bytes that do not compress: each batch its own)
        let big = || (0..4000).map(|_| rand::random()).collect::<Vec<u8>>();
        for w in ["a", "b"] {
            for seq in 0..5 {
                let b = Batch::encode(&log(w), seq, &[(seq, &big()[..])]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
        }
        // (a batch past a gap, as a peer's repair or a restore gives it)
        let late = Batch::encode(&log("a"), 9, &[(9, &big()[..])]).unwrap();
        node.take(&[Batch::parse(late).unwrap()]).await.unwrap();
        node.upload_pass().await.unwrap();
        let db = node.store.db();
        assert_eq!(db.remote_ends(&log("a")).unwrap(), Some((5, 5)));
        assert_eq!(db.remote_ends(&log("b")).unwrap(), Some((5, 5)));
        assert_eq!(files(store.path()).len(), 2);
    }

    /// Why (icecore-models `archive_pack`, `dedupe`, with `REMOTE`): a crash between a
    /// rewrite's put and `REMOTE`'s move leaves the chunk in the old pack, which `REMOTE` names,
    /// and in the rewrite, which it does not. The look at everything drops the older copies, and
    /// the row moves to the copy left: never dropped with the pack it named while the store
    /// still holds its sequences.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_moves_to_the_copy_compaction_leaves() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let cfg = alone(d.path(), store.path());
        let node = LocalNode::open(cfg.clone()).await.unwrap();
        let b = Batch::encode(&log("w"), 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.upload_pass().await.unwrap();
        let put = files(store.path());
        assert_eq!(put.len(), 1);
        // copies of this node's, one older and one newer than the pack `REMOTE` names
        let len = put[0].extension().unwrap().to_str().unwrap().to_string();
        let dir = put[0].parent().unwrap();
        let older = dir.join(format!("0000000000001-0-98.{len}"));
        let newer = dir.join(format!("9999999999999-0-99.{len}"));
        for copy in [&older, &newer] {
            std::fs::copy(&put[0], copy).unwrap();
        }
        node.shutdown().await;
        drop(node);
        let node = LocalNode::open(cfg).await.unwrap();
        node.upload_pass().await.unwrap();
        assert_eq!(files(store.path()), vec![newer.clone()]);
        let db = node.store.db();
        let (_, row) = db.remote_at(&log("w"), 0).unwrap().expect("a row");
        let name = db.pack_name(row.pack).unwrap().unwrap();
        assert_eq!(format!("/{name}"), newer.display().to_string());
    }

    /// Why (icecore-models `archive_pack`, `marks_kept`): a delete's mark stays while a pack holds
    /// a chunk it kills, and goes at the look at everything once none does: the store is rid of
    /// a deleted stream for good, not left with its marks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_s_mark_goes_once_nothing_it_kills_is_left() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let cfg = alone(d.path(), store.path());
        let node = LocalNode::open(cfg.clone()).await.unwrap();
        // (a stream's own logs are found by its name's key, a writer of another length too)
        let gone = LogId {
            stream: "gone/x".into(),
            writer: "ww".into(),
            epoch: 1,
        };
        let b = Batch::encode(&gone, 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.upload_pass().await.unwrap();
        node.delete_stream("gone/x").await.unwrap();
        let late = "icecore_deleted_oldest_seconds{copy=\"archive\"} 0\n";
        assert!(!node.metrics().contains(late), "a delete to follow");
        node.upload_pass().await.unwrap();
        // (the chunk's pack is gone at once, the tomb's stays)
        assert_eq!(files(store.path()).len(), 1);
        assert_eq!(node.store.db().remote_logs(b"").unwrap(), vec![]);
        let u = node.uploader.as_ref().unwrap();
        assert_eq!(
            (u.stats.pruned.load(Relaxed), u.stats.sweeps.load(Relaxed)),
            (1, 1)
        );
        node.shutdown().await;
        drop(node);
        let node = LocalNode::open(cfg).await.unwrap();
        node.upload_pass().await.unwrap();
        assert_eq!(files(store.path()), Vec::<std::path::PathBuf>::new());
        assert_eq!(node.store.db().pack_names().unwrap(), vec![]);
    }

    /// Why: an operator writes `object_store` with its url alone and gets the documented
    /// defaults (docs/ARCHITECTURE.md); a misspelt field is refused, not ignored.
    #[test]
    fn the_object_store_s_config_is_read_strictly_with_its_defaults() {
        let c: ObjectStoreConfig = serde_json::from_str(r#"{"url": "s3://b/p"}"#).unwrap();
        let got = (
            c.timeout_ms,
            c.interval_ms,
            c.pack_live_percent,
            c.compact_grace_ms,
        );
        assert_eq!(got, (10_000, 5_000, 50, 60_000));
        let typo = r#"{"url": "s3://b/p", "intervl_ms": 1}"#;
        assert!(serde_json::from_str::<ObjectStoreConfig>(typo).is_err());
    }

    /// Each row of `log` names a pack whose chunk at the row's place decodes as the row's.
    fn rows_read(node: &LocalNode, log: &LogId) -> usize {
        let db = node.store.db();
        let rows = db.remote_rows(log).unwrap();
        for (to, r) in &rows {
            let name = db.pack_name(r.pack).unwrap().unwrap();
            let b = std::fs::read(format!("/{name}")).unwrap();
            let at = r.off as usize..(r.off + r.len) as usize;
            decode_chunk(&b[at], log, r.from, *to).unwrap();
        }
        rows.len()
    }

    /// Why: a row says where its chunk is in a pack of many logs. A replaced node adopting such
    /// a pack, and a rewrite that keeps one log's chunk at another place, each record the
    /// chunk's own place, not another log's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_names_its_own_chunk_in_a_pack_of_many_logs() {
        let (d, e, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let node = LocalNode::open(alone(d.path(), store.path()))
            .await
            .unwrap();
        let (s, t) = (
            log("w"),
            LogId {
                stream: "t".into(),
                ..log("w")
            },
        );
        let u = LogId {
            stream: "u".into(),
            ..log("w")
        };
        // (`s` and `t` in one pack, `u` in another)
        for l in [&s, &t, &u] {
            let b = Batch::encode(l, 0, &[(0, &l.stream.repeat(9).into_bytes()[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            if l.stream != "s" {
                node.upload_pass().await.unwrap();
            }
        }
        assert_eq!(files(store.path()).len(), 2);
        // a node in its place, its disk empty, adopts both
        let other = LocalNode::open(alone(e.path(), store.path()))
            .await
            .unwrap();
        other.upload_pass().await.unwrap();
        let read = |n: &LocalNode| [&s, &t, &u].map(|l| rows_read(n, l));
        assert_eq!(read(&other), [1, 1, 1]);
        other.shutdown().await;
        drop(other);
        // a delete of `s` puts the pack again with `t`'s chunk alone, at another place
        node.delete_stream("s").await.unwrap();
        node.upload_pass().await.unwrap();
        assert_eq!(read(&node), [0, 1, 1]);
    }

    /// Why (the Tiered model, `confirm`): a torn PUT fails its pass and records nothing, and
    /// the next pass puts the log again, recorded once its pack reads back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_torn_put_records_nothing_and_the_next_pass_puts_it_again() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(alone(d.path(), store.path()))
            .await
            .unwrap();
        let b = Batch::encode(&log("w"), 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let u = node.uploader.as_ref().unwrap();
        u.faults.lock().tear = true;
        assert!(node.upload_pass().await.is_err());
        assert_eq!(node.store.db().remote_logs(b"").unwrap(), vec![]);
        node.upload_pass().await.unwrap();
        assert_eq!(rows_read(&node, &log("w")), 1);
        assert_eq!(u.stats.packs.load(Relaxed), 1, "the torn one is no pack");
    }

    /// Why: a store that lists and does not answer a GET says nothing of what its packs hold:
    /// the look at everything fails, and the node puts nothing on what it could not read
    /// (a pack it passed over would be put again, a copy).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_look_whose_reads_fail_fails_and_adopts_nothing() {
        let (d, e, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let other = LocalNode::open(alone(e.path(), store.path()))
            .await
            .unwrap();
        let u = other.uploader.as_ref().unwrap();
        u.faults.lock().get_down = true;
        // (a store that holds nothing is asked for no GET: the look goes through)
        other.upload_pass().await.unwrap();
        let node = LocalNode::open(alone(d.path(), store.path()))
            .await
            .unwrap();
        let b = Batch::encode(&log("w"), 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.upload_pass().await.unwrap();
        // (its next look at everything, an hour on)
        u.pass.lock().await.swept = None;
        assert!(other.upload_pass().await.is_err());
        assert_eq!(other.store.db().remote_logs(b"").unwrap(), vec![]);
        u.faults.lock().get_down = false;
        other.upload_pass().await.unwrap();
        assert_eq!(rows_read(&other, &log("w")), 1);
    }

    /// A node alone whose stream `s` is tiered (kept an hour on its disk), its batch `b` put in
    /// one pack with streams `t` and `u`'s (mirrored), then off its disk.
    async fn tiered(
        d: &std::path::Path,
        store: &std::path::Path,
        grace: u64,
    ) -> (Arc<LocalNode>, Bytes) {
        let mut cfg = alone(d, store);
        cfg.object_store.as_mut().unwrap().compact_grace_ms = grace;
        let tier = crate::node::StreamConfig {
            retention_ms: Some(3_600_000),
            tier: true,
            ..Default::default()
        };
        cfg.streams.insert("s".into(), tier);
        let node = LocalNode::open(cfg).await.unwrap();
        let b = Batch::encode(&log("w"), 0, &[(0, &b"cold"[..])]).unwrap();
        assert!(node.append(1, b.clone()).await.is_success());
        for t in ["t", "u"] {
            let l = LogId {
                stream: t.into(),
                ..log("w")
            };
            let b = Batch::encode(&l, 0, &[(0, &b"x"[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.upload_pass().await.unwrap();
        node.apply_retention_at(crate::store::now_ms() + 7_200_000)
            .await
            .unwrap();
        assert!(
            node.store.trimmed(&log("w"), 0),
            "off the disk, in the store"
        );
        (node, b)
    }

    /// Why (the Tiered model, `read_retry`, and its find `MC_tiered_retry_once`): a cold read
    /// takes its pack from `REMOTE`, and compaction may move `REMOTE` and remove that pack before
    /// the read's GET. The read looks the chunk up again and reads the new pack, and again while
    /// the look-up names another: two compactions within one read remove the rewrite the first
    /// retry took. Within `compact_grace_ms` the old pack is still there to read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cold_read_looks_again_while_compaction_moves_its_chunk() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (node, b) = tiered(d.path(), store.path(), 0).await;
        let u = node.uploader.as_ref().unwrap();
        let gate = |u: &Uploader| {
            let g = Gate::default();
            u.faults.lock().gates.insert("read", g.clone());
            g
        };
        let mut g = gate(u);
        let reading = tokio::spawn({
            let node = node.clone();
            async move {
                node.uploader
                    .as_ref()
                    .unwrap()
                    .read_cold(&node, &log("w"), 0)
                    .await
            }
        });
        // two compactions of the pack while the read is held at its GET, each a delete's
        // (a read that does not look again never comes back to its gate)
        let reached = |g: Gate| async move {
            let r = tokio::time::timeout(Duration::from_secs(10), g.reached.notified()).await;
            r.expect("the read looked its chunk up again");
        };
        for gone in ["t", "u"] {
            reached(g.clone()).await;
            node.delete_stream(gone).await.unwrap();
            node.upload_pass().await.unwrap();
            let next = gate(u);
            g.go.notify_one();
            g = next;
        }
        reached(g.clone()).await;
        g.go.notify_one();
        let chunk = reading.await.unwrap().unwrap().expect("a chunk");
        assert_eq!(chunk.batches, vec![b.clone()]);
        assert_eq!(
            u.stats.compacted.load(Relaxed),
            2,
            "both packs it took removed"
        );
        // in its grace the old pack still reads
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (node, b) = tiered(d.path(), store.path(), 60_000).await;
        let u = node.uploader.as_ref().unwrap();
        let g = gate(u);
        let reading = tokio::spawn({
            let node = node.clone();
            async move {
                node.uploader
                    .as_ref()
                    .unwrap()
                    .read_cold(&node, &log("w"), 0)
                    .await
            }
        });
        g.reached.notified().await;
        node.delete_stream("t").await.unwrap();
        node.upload_pass().await.unwrap();
        u.faults.lock().gates.remove("read");
        g.go.notify_one();
        assert_eq!(reading.await.unwrap().unwrap().unwrap().batches, vec![b]);
        assert_eq!(u.stats.compacted.load(Relaxed), 0);
    }

    /// Why (the Tiered model, `read_retry` with `reads`): a pack `REMOTE` names may be gone with
    /// no move of `REMOTE` here (another node's compaction, U5). The read looks in the store
    /// (the scope's packs adopted) and points the row at the copy found there; with no copy it
    /// is refused, never served short. A store that does not answer is the store's error.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_naming_a_pack_gone_is_pointed_at_the_copy_the_store_holds() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (node, b) = tiered(d.path(), store.path(), 0).await;
        let u = node.uploader.as_ref().unwrap();
        let put = files(store.path());
        assert_eq!(put.len(), 1);
        let len = put[0].extension().unwrap().to_str().unwrap().to_string();
        let copy = put[0]
            .parent()
            .unwrap()
            .join(format!("9999999999999-7-0.{len}"));
        std::fs::rename(&put[0], &copy).unwrap();
        let chunk = u.read_cold(&node, &log("w"), 0).await.unwrap().unwrap();
        assert_eq!(chunk.batches, vec![b]);
        let db = node.store.db();
        let row = db.remote_at(&log("w"), 0).unwrap().unwrap().1;
        assert_eq!(
            format!("/{}", db.pack_name(row.pack).unwrap().unwrap()),
            copy.display().to_string()
        );
        // (a row whose pack the store holds is left as it is: the next look takes nothing)
        let adopted = u.stats.adopted.load(Relaxed);
        u.pass.lock().await.swept = None;
        node.upload_pass().await.unwrap();
        assert_eq!(
            u.stats.adopted.load(Relaxed),
            adopted,
            "nothing new to take"
        );
        // (and the store away: its error, not a look elsewhere)
        u.faults.lock().get_down = true;
        let e = u.read_cold(&node, &log("w"), 0).await.unwrap_err();
        assert!(e.downcast_ref::<object_store::Error>().is_some(), "{e:#}");
        u.faults.lock().get_down = false;
        std::fs::remove_file(&copy).unwrap();
        let e = u.read_cold(&node, &log("w"), 0).await.unwrap_err();
        assert!(format!("{e:#}").contains("no other pack holds it"), "{e:#}");
        // (past the log's chunks, nothing)
        assert!(u.read_cold(&node, &log("w"), 1).await.unwrap().is_none());
    }

    /// Why (a cluster's tenants' destinations, U5): a mark can kill a row naming another
    /// destination's pack (a tenant that moved). That pack is not this packer's to judge or
    /// rewrite: its compaction leaves it alone, unread, and its own row in place.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compaction_leaves_another_destination_s_pack_alone() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (node, _) = tiered(d.path(), store.path(), 0).await;
        let u = node.uploader.as_ref().unwrap();
        let db = node.store.db();
        let row = db.remote_at(&log("w"), 0).unwrap().unwrap().1;
        let name = db.pack_name(row.pack).unwrap().unwrap();
        let other = Path::from(name);
        let id = (u
            .commit(db, "eu", vec![], vec![], Some(&other))
            .await
            .unwrap())
        .unwrap();
        assert_eq!(db.pack_name(id).unwrap().unwrap(), pack_key("eu", &other));
        let (before, mut doomed) = (files(store.path()), vec![]);
        let marked = BTreeSet::from([id]);
        // (nor does it ask this store for it: one that does not answer fails nothing)
        u.faults.lock().get_down = true;
        u.compact_marked(u, &node, (0, None), &marked, |_| true, &mut doomed)
            .await
            .unwrap();
        u.faults.lock().get_down = false;
        assert!(doomed.is_empty());
        assert_eq!(files(store.path()), before);
        assert_eq!(db.remote_at(&log("w"), 0).unwrap().unwrap().1, row);
    }

    /// Why (the Tiered model, `tier_gate`): local retention of a tier log trims only what the
    /// store confirms without a hole from its first chunk (a hole: what lies past it is not known
    /// to be the log's next), and nothing while `REMOTE` does not read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tier_log_is_trimmed_only_to_its_first_hole_in_remote_and_not_while_it_does_not_read()
    {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut cfg = alone(d.path(), store.path());
        let tier = crate::node::StreamConfig {
            retention_ms: Some(3_600_000),
            tier: true,
            ..Default::default()
        };
        cfg.streams.insert("s".into(), tier);
        let node = LocalNode::open(cfg).await.unwrap();
        for seq in 0..4 {
            let b = Batch::encode(&log("w"), seq, &[(seq, &b"x"[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let db = node.store.db();
        let row = |from| Remote {
            pack: 0,
            from,
            off: 0,
            len: 1,
            era: 0,
            accept_ms: 0,
        };
        let names = [(0, "p".to_string())];
        db.remote_commit(&names, &[], &[(log("w"), 1, Some(row(0)))])
            .unwrap();
        db.remote_put_raw(&log("w"), 9, b"not a row");
        let later = || node.apply_retention_at(crate::store::now_ms() + 7_200_000);
        later().await.unwrap();
        assert!(!node.store.trimmed(&log("w"), 0), "REMOTE does not read");
        // the bad row gone, two chunks without a hole, then one past a hole
        let rows = [
            (log("w"), 9, None),
            (log("w"), 2, Some(row(1))),
            (log("w"), 4, Some(row(3))),
        ];
        db.remote_commit(&names, &[], &rows).unwrap();
        // (by a read's look at the stream's age limit, which counts what it trims)
        node.expire("s", crate::store::now_ms() + 7_200_000);
        let trimmed = |seq| node.store.trimmed(&log("w"), seq);
        let got = [0, 1, 2, 3].map(trimmed);
        assert_eq!(got, [true, true, false, false]);
        let m = node.metrics();
        let counted = "icecore_retention_trimmed_batches_total{stream=\"s\"} 2\n";
        assert!(m.contains(counted), "{m}");
    }

    /// Why (the Tiered model: a node reads only once it adopted): a node replaced empty whose
    /// first look at the store was a delete's, of one scope, has looked at nothing of another:
    /// a read of a stream there still looks at all the store holds first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_look_at_one_scope_is_not_a_look_at_the_store() {
        let (d, e, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let tier = crate::node::StreamConfig {
            retention_ms: Some(3_600_000),
            tier: true,
            ..Default::default()
        };
        let cfg = |dir: &std::path::Path| {
            let mut c = alone(dir, store.path());
            c.streams.insert("acme/*".into(), tier.clone());
            c.streams.insert("bolt/*".into(), tier.clone());
            c
        };
        let node = LocalNode::open(cfg(d.path())).await.unwrap();
        let bolt = LogId {
            stream: "bolt/s".into(),
            ..log("w")
        };
        let b = Batch::encode(&bolt, 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b.clone()).await.is_success());
        node.upload_pass().await.unwrap();
        let other = LocalNode::open(cfg(e.path())).await.unwrap();
        other.delete_stream("acme/s").await.unwrap();
        let req = crate::proto::Control::ReadCursor {
            stream: "bolt/s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        let f = crate::proto::Frame::new(crate::proto::Kind::Control, 1, body);
        let got = other.handle(f, crate::node::Ident::Client).await.unwrap();
        assert_eq!(got.body.get(4..), Some(&b[..]));
    }

    /// Why (the Tiered model, `ask_on_delete`): a node replaced empty knows a tier stream's logs
    /// only from the store. Its delete asks the store for their epochs and deletes above them,
    /// so none is read again; while the store does not answer, the delete is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replaced_node_deletes_above_the_epochs_the_store_holds() {
        let (d, e, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let tier = crate::node::StreamConfig {
            retention_ms: Some(3_600_000),
            tier: true,
            ..Default::default()
        };
        let cfg = |dir: &std::path::Path| {
            let mut c = alone(dir, store.path());
            c.streams.insert("s".into(), tier.clone());
            c
        };
        let node = LocalNode::open(cfg(d.path())).await.unwrap();
        // (a log of epoch 5, and another stream's of 9)
        let (old, t) = (
            LogId {
                epoch: 5,
                ..log("w")
            },
            LogId {
                stream: "t".into(),
                epoch: 9,
                ..log("w")
            },
        );
        for l in [&old, &t] {
            let b = Batch::encode(l, 0, &[(0, &b"x"[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.upload_pass().await.unwrap();
        let other = LocalNode::open(cfg(e.path())).await.unwrap();
        let u = other.uploader.as_ref().unwrap();
        u.faults.lock().down = true;
        let refused = other.delete_stream("s").await.unwrap_err();
        assert!(format!("{refused:#}").contains("try again"), "{refused:#}");
        u.faults.lock().down = false;
        let floor = other.delete_stream("s").await.unwrap();
        assert!(floor > 5 && floor <= 9, "{floor}: above s's epochs alone");
        let req = crate::proto::Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        let f = crate::proto::Frame::new(crate::proto::Kind::Control, 1, body);
        let got = other.handle(f, crate::node::Ident::Client).await.unwrap();
        assert!(got.body.is_empty(), "a deleted log read again");
    }

    /// Why (the Tiered model, `remote_floor`, and remote retention): the store keeps a tier
    /// log's chunk until `remote_retention_ms` past its last batch's accept time, not a moment
    /// less, and then lets it go (a floor mark, the row dropped) once the node holds none of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tier_log_s_chunk_goes_from_the_store_at_its_remote_retention() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut cfg = alone(d.path(), store.path());
        let hour = 3_600_000;
        let tier = crate::node::StreamConfig {
            retention_ms: Some(hour),
            tier: true,
            remote_retention_ms: Some(2 * hour),
            ..Default::default()
        };
        cfg.streams.insert("s".into(), tier);
        let node = LocalNode::open(cfg).await.unwrap();
        let b = Batch::encode(&log("w"), 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.upload_pass().await.unwrap();
        let db = node.store.db();
        let at = db.remote_at(&log("w"), 0).unwrap().unwrap().1.accept_ms;
        // (on the node still: kept in the store, whatever its age)
        node.upload_pass_at(at + 3 * hour).await.unwrap();
        assert!(db.remote_at(&log("w"), 0).unwrap().is_some());
        node.apply_retention_at(at + 3 * hour).await.unwrap();
        assert!(node.store.trimmed(&log("w"), 0));
        // off the node: kept to its remote retention, to the millisecond (a quiet log is
        // looked at by the look at everything, an hour apart: forced here)
        let u = node.uploader.as_ref().unwrap();
        u.pass.lock().await.swept = None;
        node.upload_pass_at(at + 2 * hour).await.unwrap();
        assert!(db.remote_at(&log("w"), 0).unwrap().is_some());
        u.pass.lock().await.swept = None;
        node.upload_pass_at(at + 2 * hour + 1).await.unwrap();
        assert_eq!(db.remote_rows(&log("w")).unwrap(), vec![]);
    }

    /// Why: a reader asks for pages of about `max_bytes`; a page from the store is cut from its
    /// chunk at the cursor and at the bound like one from the disk: each batch once, in order,
    /// a page past its bound by one batch at most.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_chunk_is_read_in_pages_from_the_cursor() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut cfg = alone(d.path(), store.path());
        let tier = crate::node::StreamConfig {
            retention_ms: Some(3_600_000),
            tier: true,
            ..Default::default()
        };
        cfg.streams.insert("s".into(), tier);
        let node = LocalNode::open(cfg).await.unwrap();
        let mut sent = vec![];
        for seq in 0..4 {
            let b = Batch::encode(&log("w"), seq, &[(seq, &b"x"[..])]).unwrap();
            assert!(node.append(1, b.clone()).await.is_success());
            sent.push(b);
        }
        node.upload_pass().await.unwrap();
        node.apply_retention_at(crate::store::now_ms() + 7_200_000)
            .await
            .unwrap();
        assert_eq!(node.store.db().remote_rows(&log("w")).unwrap().len(), 1);
        let (mut cursor, mut got) = (vec![], vec![]);
        loop {
            let req = crate::proto::Control::ReadCursor {
                stream: "s".into(),
                cursor: cursor.clone(),
                max_bytes: 1,
                times: false,
            };
            let body = Bytes::from(serde_json::to_vec(&req).unwrap());
            let f = crate::proto::Frame::new(crate::proto::Kind::Control, 1, body);
            let page = node
                .handle(f, crate::node::Ident::Client)
                .await
                .unwrap()
                .body;
            if page.is_empty() {
                break;
            }
            let b = page.slice(4..);
            let x = Batch::parse(b.clone()).unwrap();
            assert_eq!(page.len(), 4 + b.len(), "one batch a page");
            cursor = vec![("w".into(), 1, x.end_seq())];
            got.push(b);
        }
        assert_eq!(got, sent);
    }

    /// Why: a tier stream the node still holds is read from its disk, with the store away too;
    /// only what it no longer holds asks the store.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tier_stream_on_the_disk_reads_with_the_store_away() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut cfg = alone(d.path(), store.path());
        let tier = crate::node::StreamConfig {
            retention_ms: Some(3_600_000),
            tier: true,
            ..Default::default()
        };
        cfg.streams.insert("s".into(), tier);
        let node = LocalNode::open(cfg.clone()).await.unwrap();
        let b = Batch::encode(&log("w"), 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b.clone()).await.is_success());
        node.upload_pass().await.unwrap();
        node.uploader.as_ref().unwrap().faults.lock().down = true;
        let req = crate::proto::Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        let read = |node: Arc<LocalNode>| {
            let f = crate::proto::Frame::new(crate::proto::Kind::Control, 1, body.clone());
            async move { node.handle(f, crate::node::Ident::Client).await }
        };
        assert_eq!(read(node.clone()).await.unwrap().body[4..], b[..]);
        // and restarted with the store away, before it ever looked at the store again: what
        // it holds needs no look (a feed of it does not end)
        node.shutdown().await;
        drop(node);
        let node = LocalNode::open(cfg.clone()).await.unwrap();
        node.uploader.as_ref().unwrap().faults.lock().down = true;
        assert_eq!(read(node).await.unwrap().body[4..], b[..]);
        // but a node that holds nothing of the stream (replaced empty) does: it says try
        // again, never that the stream is empty
        let e = tempfile::tempdir().unwrap();
        let mut c = alone(e.path(), store.path());
        c.streams = cfg.streams.clone();
        let empty = LocalNode::open(c).await.unwrap();
        empty.uploader.as_ref().unwrap().faults.lock().down = true;
        let said = match read(empty).await {
            Ok(f) => String::from_utf8_lossy(&f.body).into_owned(),
            Err(e) => format!("{e:#}"),
        };
        assert!(said.contains("try again"), "{said}");
    }

    /// Why: a cold read the store does not answer is the client's to try again, not the end
    /// of the stream (an empty answer would read as nothing past the node's disk).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cold_read_the_store_does_not_answer_says_try_again() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (node, _) = tiered(d.path(), store.path(), 0).await;
        node.uploader.as_ref().unwrap().faults.lock().get_down = true;
        let req = crate::proto::Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        let f = crate::proto::Frame::new(crate::proto::Kind::Control, 1, body);
        let got = node.handle(f, crate::node::Ident::Client).await;
        let said = match got {
            Ok(f) => String::from_utf8_lossy(&f.body).into_owned(),
            Err(e) => format!("{e:#}"),
        };
        assert!(
            said.contains("s/w did not read from the object store; try again"),
            "{said}"
        );
    }

    /// Why (the Tiered model, `NoResurrect`): a cold read serves nothing of a log its stream is
    /// deleted below: not one deleted before the read, which it does not ask the store for,
    /// nor one deleted while its chunk was fetched (the store still holds it until the next
    /// pass's tomb).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cold_read_serves_nothing_of_a_log_deleted_before_or_during_it() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (node, _) = tiered(d.path(), store.path(), 0).await;
        let read = |node: Arc<LocalNode>| async move {
            let req = crate::proto::Control::ReadCursor {
                stream: "s".into(),
                cursor: vec![],
                max_bytes: 1 << 20,
                times: false,
            };
            let body = Bytes::from(serde_json::to_vec(&req).unwrap());
            let f = crate::proto::Frame::new(crate::proto::Kind::Control, 1, body);
            node.handle(f, crate::node::Ident::Client)
                .await
                .unwrap()
                .body
        };
        assert!(!read(node.clone()).await.is_empty(), "read from the store");
        let g = Gate::default();
        let u = node.uploader.as_ref().unwrap();
        u.faults.lock().gates.insert("read", g.clone());
        let reading = tokio::spawn(read(node.clone()));
        g.reached.notified().await;
        node.delete_stream("s").await.unwrap();
        g.go.notify_one();
        assert!(reading.await.unwrap().is_empty(), "deleted while fetched");
        assert!(read(node.clone()).await.is_empty(), "deleted before");
        // and a log deleted before is not asked of the store: a node that learns of a delete
        // after its peers compacted the log's packs away (down for it, its `REMOTE` rows naming
        // packs gone) reads nothing of it, not "try again" for good (tiered.feature)
        u.faults.lock().get_down = true;
        assert!(
            read(node.clone()).await.is_empty(),
            "deleted before, its pack gone"
        );
        u.faults.lock().get_down = false;
        // a writer of the delete's epoch is the stream's, from the store too
        let floor = node.store.floor("s");
        let new = LogId {
            epoch: floor,
            ..log("w")
        };
        let b = Batch::encode(&new, 0, &[(0, &b"new"[..])]).unwrap();
        assert!(node.append(1, b.clone()).await.is_success());
        node.upload_pass().await.unwrap();
        node.apply_retention_at(crate::store::now_ms() + 7_200_000)
            .await
            .unwrap();
        assert!(node.store.trimmed(&new, 0));
        assert_eq!(read(node.clone()).await[4..], b[..]);
    }

    /// Why (`pack_live_percent`, `compact_grace_ms`): retention's mark makes most of a pack dead,
    /// so it is put again with what is live in it, and `REMOTE` moves there at once; the old
    /// pack stays until its grace is out, for a read that took it before the move.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pack_mostly_dead_is_put_again_and_the_old_one_stays_its_grace() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut cfg = alone(d.path(), store.path());
        cfg.object_store.as_mut().unwrap().compact_grace_ms = 60_000;
        let aged = crate::node::StreamConfig {
            retention_ms: Some(3_600_000),
            ..Default::default()
        };
        cfg.streams.insert("s".into(), aged);
        let node = LocalNode::open(cfg.clone()).await.unwrap();
        let t = LogId {
            stream: "t".into(),
            ..log("w")
        };
        let big: Vec<u8> = (0..16_000).map(|_| rand::random()).collect();
        let b = Batch::encode(&log("w"), 0, &[(0, &big[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        // (`t`'s live chunk a fifth of the pack: under its half, over a hundredth)
        let fifth: Vec<u8> = (0..4_000).map(|_| rand::random()).collect();
        let b = Batch::encode(&t, 0, &[(0, &fifth[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.upload_pass().await.unwrap();
        let first = files(store.path());
        let was = node.store.db().remote_at(&t, 0).unwrap().unwrap().1.pack;
        // retention drops `s`'s batch; its next batch takes its floor to the store
        let later = crate::store::now_ms() + 7_200_000;
        node.apply_retention_at(later).await.unwrap();
        let b = Batch::encode(&log("w"), 1, &[(1, &b"x"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.upload_pass().await.unwrap();
        assert_eq!(rows_read(&node, &t), 1);
        let now = node.store.db().remote_at(&t, 0).unwrap().unwrap().1.pack;
        assert_ne!(now, was, "t's chunk put again");
        assert!(
            first.iter().all(|f| f.exists()),
            "the old pack is in its grace"
        );
        // (the marks' pack, the rewrite, and the old one)
        assert_eq!(files(store.path()).len(), 3);
        // restarted, its look at everything finds the old pack (its grace forgotten) all dead,
        // and says what share of the packs' bytes is live
        node.shutdown().await;
        drop(node);
        let node = LocalNode::open(cfg).await.unwrap();
        node.upload_pass().await.unwrap();
        let m = node.metrics();
        let l = m
            .lines()
            .find(|l| l.starts_with("icecore_archive_pack_live_ratio"))
            .unwrap();
        let ratio: f64 = l.rsplit(' ').next().unwrap().parse().unwrap();
        assert!(ratio > 0.1 && ratio < 0.9, "{ratio}");
        assert_eq!(
            files(store.path()).len(),
            3,
            "the old one goes after its grace"
        );
    }

    /// Why: a tier stream wholly off the node's disk is still read whole from the store, so
    /// a list of the streams names it; once deleted it is not named.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tier_stream_off_the_disk_is_listed_until_deleted() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (node, _) = tiered(d.path(), store.path(), 0).await;
        let listed = |node: &LocalNode| node.streams_here("", "", 10).unwrap();
        assert_eq!(listed(&node).0, ["s", "t", "u"]);
        // (a page of one: the next is past it)
        assert_eq!(
            node.streams_here("", "", 1).unwrap(),
            (vec!["s".into()], true)
        );
        node.delete_stream("s").await.unwrap();
        assert_eq!(listed(&node).0, ["t", "u"]);
    }

    /// Why: a batch made durable while a pass syncs is above the sync, and not put; the pass
    /// must leave its log waiting for the next, not take it for done (the archive's lag would
    /// read 0 while the batch waits for the hourly look at everything).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_durable_while_a_pass_syncs_waits_for_the_next() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(alone(d.path(), store.path()))
            .await
            .unwrap();
        let b = |q: u64| Batch::encode(&log("w"), q, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b(0)).await.is_success());
        let u = node.uploader.as_ref().unwrap();
        let g = Gate::default();
        u.faults.lock().gates.insert("synced", g.clone());
        let pass = tokio::spawn({
            let node = node.clone();
            async move { node.upload_pass().await }
        });
        g.reached.notified().await;
        assert!(node.append(1, b(1)).await.is_success());
        g.go.notify_one();
        pass.await.unwrap().unwrap();
        let waiting: Vec<LogId> = u.dirty.all().into_iter().map(|w| w.0).collect();
        assert_eq!(waiting, [log("w")]);
        node.upload_pass().await.unwrap();
        assert_eq!(
            node.store.db().remote_ends(&log("w")).unwrap().map(|e| e.1),
            Some(2)
        );
        assert!(u.dirty.all().is_empty());
    }

    /// Why: a stream deleted again while a pass follows its delete has logs the pass may have
    /// put untombed; that delete waits for the next pass, not for the hourly look at
    /// everything (`icecore_deleted_oldest_seconds` would read 0 meanwhile).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_deleted_again_during_a_pass_waits_for_the_next() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(alone(d.path(), store.path()))
            .await
            .unwrap();
        let at = |epoch: u64| {
            let l = LogId { epoch, ..log("w") };
            Batch::encode(&l, 0, &[(0, &b"x"[..])]).unwrap()
        };
        assert!(node.append(1, at(1)).await.is_success());
        node.upload_pass().await.unwrap();
        node.delete_stream("s").await.unwrap();
        let u = node.uploader.as_ref().unwrap();
        let g = Gate::default();
        u.faults.lock().gates.insert("pack", g.clone());
        let pass = tokio::spawn({
            let node = node.clone();
            async move { node.upload_pass().await }
        });
        // (held at the PUT of the first delete's tomb: a writer of a newer epoch, deleted)
        g.reached.notified().await;
        let floor = node.store.floor("s");
        assert!(node.append(1, at(floor)).await.is_success());
        assert!(node.delete_stream("s").await.unwrap() > floor);
        g.go.notify_one();
        pass.await.unwrap().unwrap();
        assert!(
            u.oldest_deleted().is_some(),
            "the second delete is followed"
        );
        node.upload_pass().await.unwrap();
        assert_eq!(u.oldest_deleted(), None);
    }

    /// Why: `icecore_archive_pack_live_ratio` is of all the store's packs, as the look at
    /// everything finds them: a look at one scope (a delete's) does not set it from that
    /// scope's packs alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_look_at_one_scope_leaves_the_live_ratio_of_the_store() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut cfg = alone(d.path(), store.path());
        let tier = crate::node::StreamConfig {
            retention_ms: Some(3_600_000),
            tier: true,
            ..Default::default()
        };
        cfg.streams.insert("bolt/*".into(), tier);
        let node = LocalNode::open(cfg.clone()).await.unwrap();
        let b = Batch::encode(&log("w"), 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.upload_pass().await.unwrap();
        node.shutdown().await;
        drop(node);
        // (restarted: its first pass looks at everything, a pack of a chunk and its index)
        let node = LocalNode::open(cfg).await.unwrap();
        node.upload_pass().await.unwrap();
        let ratio = |node: &LocalNode| {
            let m = node.metrics();
            let l = m
                .lines()
                .find(|l| l.starts_with("icecore_archive_pack_live_ratio"));
            l.unwrap().to_string()
        };
        let all = ratio(&node);
        assert!(!all.ends_with(" 1"), "{all}");
        // a delete of a tier stream looks at its scope alone, which holds no pack
        node.delete_stream("bolt/x").await.unwrap();
        assert_eq!(ratio(&node), all);
    }
}

/// A node alone with `tier: true` streams over a `file://` store with faults, against a
/// reference that takes the same steps (the Tiered model's rules with cold reads): local
/// retention trims a tier log only below what `REMOTE` confirms (`tier_gate`), a read from the
/// start serves every acknowledged batch byte for byte, from the store below what the node
/// holds (`reads`, `read_retry`, through a compaction under the read), the store keeps a tier
/// log's chunks until remote retention, never by the local floor (`remote_floor`), a delete of
/// a tier stream asks the store first and is refused while it does not answer
/// (`ask_on_delete`), and a node replaced empty adopts it all.
#[cfg(test)]
mod model_tier_reads {
    use super::model_tiered::{Acked, check};
    use super::*;
    use crate::node::{Ident, NodeConfig, StreamConfig};
    use crate::proto::{Control, Frame, Kind};
    use proptest::prelude::*;

    const HOUR: u64 = 3_600_000;

    #[derive(Clone, Debug)]
    enum Op {
        /// A batch of so many events appended to stream `s{0}`.
        Append(u8, u8),
        /// A pass now, or (`true`) two hours on: past `s1`'s remote retention.
        Pass(bool),
        Tear,
        Down(bool),
        Delete(u8),
        /// Retention two hours on: past every stream's age limit.
        Trim,
        /// A cursor read of `s{0}` from the start.
        Read(u8),
        /// A read of `s{0}` held after its look-up, while `s2` is deleted and a pass compacts
        /// the pack it looked up.
        Racing(u8),
        Restart,
        /// The node replaced by one with an empty disk, once a pass put everything.
        Replace,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let op = prop_oneof![
            5 => (0u8..3, 1u8..4).prop_map(|(s, n)| Op::Append(s, n)),
            4 => any::<bool>().prop_map(Op::Pass),
            1 => Just(Op::Tear),
            2 => any::<bool>().prop_map(Op::Down),
            1 => (0u8..3).prop_map(Op::Delete),
            3 => Just(Op::Trim),
            3 => (0u8..3).prop_map(Op::Read),
            1 => (0u8..2).prop_map(Op::Racing),
            1 => Just(Op::Restart),
            1 => Just(Op::Replace),
        ];
        prop::collection::vec(op, 1..40)
    }

    /// `s0` a tier stream kept in the store for good, `s1` one kept there an hour and a half,
    /// `s2` mirrored (tier: false); each kept an hour on the node.
    fn config(dir: &std::path::Path, store: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.segment_size = 8 << 10;
        c.target_copies = 1;
        let o = serde_json::json!({
            "url": format!("file://{}", store.display()), "compact_grace_ms": 0,
        });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        for (i, tier, remote) in [
            (0, true, None),
            (1, true, Some(HOUR * 3 / 2)),
            (2, false, None),
        ] {
            let s = StreamConfig {
                retention_ms: Some(HOUR),
                tier,
                remote_retention_ms: remote,
                ..Default::default()
            };
            c.streams.insert(format!("s{i}"), s);
        }
        c
    }

    /// The stream's batches as the node serves them to a cursor from the start.
    async fn read(node: &Arc<LocalNode>, stream: &str) -> Result<Vec<Bytes>> {
        let (mut cursor, mut out) = (vec![], vec![]);
        loop {
            let req = Control::ReadCursor {
                stream: stream.into(),
                cursor: cursor.clone(),
                // (pages of a batch or two: a chunk is read from within it)
                max_bytes: 150,
                times: false,
            };
            let body = Bytes::from(serde_json::to_vec(&req).unwrap());
            let f = node.handle(Frame::new(Kind::Control, 1, body), Ident::Client);
            let f = f.await?;
            anyhow::ensure!(f.kind == Kind::Batches, "{:?}", f.kind);
            if f.body.is_empty() {
                return Ok(out);
            }
            let (mut b, mut page) = (&f.body[..], 0);
            while b.len() >= 4 {
                let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                let x = Batch::parse(f.body.slice_ref(&b[4..4 + n]))?;
                b = &b[4 + n..];
                // (a page ends with the batch that takes it to its bound)
                anyhow::ensure!(page < 150, "a page past its bound: {page}");
                page += n;
                let at = cursor.iter_mut().find(|c: &&mut (String, u64, u64)| {
                    (c.0.as_str(), c.1) == (x.id.log.writer.as_str(), x.id.log.epoch)
                });
                match at {
                    Some(c) => c.2 = x.end_seq(),
                    None => cursor.push((x.id.log.writer.clone(), x.id.log.epoch, x.end_seq())),
                }
                out.push(x.bytes);
            }
        }
    }

    /// What may be gone from the store of each log: the first so many of its batches (those
    /// off the node's disk at a pass past `s1`'s remote retention).
    type Expirable = BTreeMap<LogId, usize>;

    /// The epoch each stream was deleted below (a node replaced empty knows it from the store's
    /// tombs alone).
    type Floors = BTreeMap<String, u64>;

    /// A read of `s` served `got`: per log, what was acknowledged from some batch on (and from
    /// the first for a tier log, but what remote retention may have taken), nothing of a log
    /// the stream is deleted below.
    fn served(
        node: &LocalNode,
        s: u8,
        got: &[Bytes],
        acked: &Acked,
        (gone, floors): (&Expirable, &Floors),
    ) -> Result<(), TestCaseError> {
        let mut by: BTreeMap<LogId, Vec<Bytes>> = BTreeMap::new();
        for b in got {
            let id = Batch::parse(b.clone()).unwrap().id;
            by.entry(id.log).or_default().push(b.clone());
        }
        let stream = format!("s{s}");
        let floor = node
            .store
            .floor(&stream)
            .max(floors.get(&stream).copied().unwrap_or(0));
        for (log, batches) in acked.iter().filter(|(l, _)| l.stream == stream) {
            let want: Vec<Bytes> = batches.values().cloned().collect();
            let had = by.remove(log).unwrap_or_default();
            if log.epoch < floor {
                prop_assert!(had.is_empty(), "{:?}: served after its delete", log);
                continue;
            }
            let from = want.len() - had.len().min(want.len());
            prop_assert!(
                want[from..] == had[..],
                "{:?}: not what was acknowledged",
                log
            );
            if s < 2 {
                let may = gone.get(log).copied().unwrap_or(0);
                prop_assert!(
                    from <= may,
                    "{:?}: {} of {} batches missing",
                    log,
                    from,
                    want.len()
                );
            }
        }
        prop_assert!(
            by.is_empty(),
            "served what was never acknowledged: {:?}",
            by.keys()
        );
        Ok(())
    }

    /// `NoDataLoss`: every acknowledged batch of a tier log not deleted, past what remote
    /// retention may take, is on the node's disk or in a row of `REMOTE` (which `check` reads).
    fn kept(
        node: &LocalNode,
        acked: &Acked,
        (gone, floors): (&Expirable, &Floors),
    ) -> Result<(), TestCaseError> {
        let db = node.store.db();
        for (log, batches) in acked.iter().filter(|(l, _)| l.stream != "s2") {
            if log.epoch < floors.get(&log.stream).copied().unwrap_or(0) {
                continue;
            }
            let may = gone.get(log).copied().unwrap_or(0);
            for &seq in batches.keys().skip(may) {
                let here = !node.store.trimmed(log, seq);
                let there = db.remote_at(log, seq).unwrap().is_some();
                prop_assert!(
                    here || there,
                    "{:?} {}: on neither the disk nor the store",
                    log,
                    seq
                );
            }
        }
        Ok(())
    }

    fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
        let (store, root) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut disks = 0;
        let cfg = |n: usize| config(&root.path().join(n.to_string()), store.path());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut node = LocalNode::open(cfg(disks)).await.unwrap();
            let (mut acked, mut gone, mut down) = (Acked::new(), Expirable::new(), false);
            let mut floors = Floors::new();
            let mut epochs = [1u64; 3];
            let mut next: BTreeMap<LogId, u64> = BTreeMap::new();
            for op in ops {
                let u = node.uploader.as_ref().unwrap();
                match op {
                    Op::Append(s, n) => {
                        let log = LogId {
                            stream: format!("s{s}"),
                            writer: "w".into(),
                            epoch: epochs[s as usize],
                        };
                        let seq = next.entry(log.clone()).or_default();
                        let events: Vec<(u64, &[u8])> =
                            (0..n as u64).map(|i| (i, &b"event"[..])).collect();
                        let b = Batch::encode(&log, *seq, &events).unwrap();
                        let ack = node.append(1, b.clone()).await;
                        prop_assert!(ack.is_success(), "{:?}", ack);
                        acked.entry(log).or_default().insert(*seq, b);
                        *seq += n as u64;
                    }
                    Op::Pass(late) => {
                        let mut now = crate::store::now_ms();
                        if late {
                            now += 2 * HOUR;
                            // (what is off the node's disk then is past `s1`'s remote
                            // retention: the store may let it go)
                            for (log, batches) in acked.iter().filter(|l| l.0.stream == "s1") {
                                let held = node.store.frontiers(Some("s1"));
                                let floor = match held.iter().any(|f| f.log == *log) {
                                    true => node.store.begins(log).0,
                                    false => u64::MAX,
                                };
                                let off = batches.iter().take_while(|(seq, b)| {
                                    Batch::parse((*b).clone()).unwrap().end_seq() <= floor
                                        && **seq < u64::MAX
                                });
                                let n = off.count();
                                let g = gone.entry(log.clone()).or_default();
                                *g = (*g).max(n);
                            }
                        }
                        let _ = node.upload_pass_at(now).await;
                    }
                    Op::Tear => u.faults.lock().tear = true,
                    Op::Down(d) => (down, u.faults.lock().down) = (d, d),
                    Op::Delete(s) => {
                        let deleted = node.delete_stream(&format!("s{s}")).await;
                        match deleted {
                            Ok(floor) => {
                                epochs[s as usize] = epochs[s as usize].max(floor);
                                let f = floors.entry(format!("s{s}")).or_default();
                                *f = (*f).max(floor);
                            }
                            // (`ask_on_delete`: refused while the store does not answer, a tier
                            // stream's alone)
                            Err(e) => prop_assert!(
                                down && s < 2 && format!("{e:#}").contains("try again"),
                                "{e:#}"
                            ),
                        }
                    }
                    Op::Trim => node
                        .apply_retention_at(crate::store::now_ms() + 2 * HOUR)
                        .await
                        .unwrap(),
                    Op::Read(s) => match read(&node, &format!("s{s}")).await {
                        Ok(got) => served(&node, s, &got, &acked, (&gone, &floors))?,
                        Err(e) => prop_assert!(down && s < 2, "{e:#}"),
                    },
                    Op::Racing(s) => {
                        let g = Gate::default();
                        u.faults.lock().gates.insert("read", g.clone());
                        let mut reading = tokio::spawn({
                            let (node, s) = (node.clone(), format!("s{s}"));
                            async move { read(&node, &s).await }
                        });
                        // (a read the node serves from its disk alone looks nothing up)
                        let got = tokio::select! {
                            _ = g.reached.notified() => None,
                            got = &mut reading => Some(got.unwrap()),
                        };
                        u.faults.lock().gates.remove("read");
                        let got = match got {
                            Some(got) => got,
                            None => {
                                if let Ok(floor) = node.delete_stream("s2").await {
                                    epochs[2] = epochs[2].max(floor);
                                    let f = floors.entry("s2".into()).or_default();
                                    *f = (*f).max(floor);
                                }
                                let _ = node.upload_pass().await;
                                g.go.notify_one();
                                reading.await.unwrap()
                            }
                        };
                        match got {
                            Ok(got) => served(&node, s, &got, &acked, (&gone, &floors))?,
                            Err(e) => prop_assert!(down, "{e:#}"),
                        }
                    }
                    Op::Restart => {
                        node.shutdown().await;
                        drop(node);
                        node = LocalNode::open(cfg(disks)).await.unwrap();
                        node.uploader.as_ref().unwrap().faults.lock().down = down;
                    }
                    Op::Replace => {
                        *u.faults.lock() = Faults::default();
                        node.upload_pass().await.unwrap();
                        node.shutdown().await;
                        drop(node);
                        disks += 1;
                        node = LocalNode::open(cfg(disks)).await.unwrap();
                        node.uploader.as_ref().unwrap().faults.lock().down = down;
                        // (a new writer log of each stream: the old ones are the store's)
                        epochs.iter_mut().for_each(|e| *e += 1);
                    }
                }
                check(&node, &acked, false)?;
                kept(&node, &acked, (&gone, &floors))?;
            }
            // the store back and no fault left: every tier stream reads whole
            *node.uploader.as_ref().unwrap().faults.lock() = Faults::default();
            node.upload_pass().await.unwrap();
            for s in 0..3 {
                let got = read(&node, &format!("s{s}")).await.unwrap();
                served(&node, s, &got, &acked, (&gone, &floors))?;
            }
            Ok(())
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        /// Why (the Tiered model, crates/models/src/tiered.rs, every rule): a tier stream is
        /// one log to its reader, on the node's disk or in the store: through retention, a
        /// store that does not answer, torn PUTs, compactions under a read, remote retention,
        /// deletes, restarts and a node replaced empty, a read from the start serves every
        /// batch acknowledged and not deleted, byte for byte, but what remote retention took.
        #[test]
        fn a_tier_stream_reads_whole_from_the_disk_and_the_store(ops in ops()) {
            run(ops)?;
        }
    }
}
