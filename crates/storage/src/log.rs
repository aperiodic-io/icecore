//! The segment log: one per node.
//!
//! Files in `Config::dir`:
//! - `seg-<id>.log`: a segment. A 4 KiB header page (magic, id, generation, base LSN, CRC)
//!   followed by records (see `record`). Segments are written once, front to back.
//! - `seg-<id>.idx`: the index of a sealed segment, read from disk, not held in RAM (a node
//!   retains tens of millions of records): one fixed-size entry per record in LSN order, the
//!   same entries grouped by key (keys in byte order, each key's records by `first_seq`), and the
//!   key table. Rebuilt from the segment if missing, damaged or of an older version.
//! - `spare-<n>.log`: preallocated (zero-filled) or recycled segment files, ready to be renamed
//!   into place on a roll. A background thread keeps `Config::spares` of them.
//! - `MANIFEST`: two checksummed slots, written alternately: segments, generations, the retention
//!   floor. The manifest is a cache of what the segment headers already say: a successor segment
//!   with a valid header and contiguous LSNs is adopted even if the manifest missed it.
//!
//! Durability: `append` returns after `fdatasync`, or, with a deferred flush
//! (`Config::flush_delay_ms`), once written: the fsync then follows within the delay or once
//! `flush_bytes` are unsynced, as Redpanda's write caching does (the replicas carry durability in
//! between). Any I/O error on the write path is fatal (fsyncgate): the log refuses further writes
//! and the caller must restart and recover.

use crate::record::{self, Decoded, Meta};
use crate::{Error, Lsn, Result};
use std::collections::{HashMap, HashSet, VecDeque};
// The log's files: the kernel's, or under `sim` (the deterministic simulation's build, never
// shipped) the simulated host's disk (turmoil's `unstable-fs`), where what was written but not
// synced is lost at the host's crash, torn at a block (spec/README.md, "Deterministic
// simulation"). Only the directory's `LOCK` stays on the kernel's (`lock_dir`).
use fs::{File, OpenOptions};
#[cfg(not(feature = "sim"))]
use std::fs;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
#[cfg(feature = "sim")]
use turmoil::fs::shim::std::fs;
// What readers and the appender share (the segments, their entries, the tail cache, the LSN
// bounds): shuttle's in `model_shuttle`, which runs them under its schedules.
#[cfg(all(test, shuttle))]
use shuttle::sync::{RwLock, atomic::AtomicU64 as Bound};
#[cfg(not(all(test, shuttle)))]
use std::sync::{RwLock, atomic::AtomicU64 as Bound};

/// A segment's header page: what a roll adds to the log's bytes before any record.
pub const SEG_HEADER: u64 = 4096;
const SEG_MAGIC: u32 = u32::from_le_bytes(*b"PCSG");
const IDX_MAGIC: u32 = u32::from_le_bytes(*b"PCIX");
const MF_MAGIC: u32 = u32::from_le_bytes(*b"PCMF");
/// The manifest's version.
const MF_VERSION: u32 = 1;
/// A segment's format, the format of the records it holds (`record::FORMAT`): 3 holds records
/// whose tag, the batch's identity, is 64 bits; 2 records with their batch's accept time
///. 2, the format before it, is still read; a version before 3 refuses a segment of 3,
/// loudly (its header does not match the manifest).
const SEG_VERSION: u32 = record::FORMAT as u32;
/// The oldest segment format this build reads (the one before `SEG_VERSION`): a log holding a
/// segment of a format before it (1, before an earlier change) is refused by name (`older_format`).
const OLDEST_SEG_VERSION: u32 = 2;
/// The index file's own version, one per segment format (`idx_of`): 3 has each entry's accept
/// time (format 2's), 4 a 64-bit tag (format 3's). A segment keeps its format's index, so a
/// version before its format reads its index as it wrote it. Version 2 (format 1's) is not
/// read: as any index that does not decode, it is rebuilt from its segment, which the open
/// refuses first (`older_format`).
const IDX_VERSION: u32 = 4;
const IDX_HEADER: usize = 40;
const IDX_ENTRY: usize = 52;
/// A sealed segment's index goes to disk this much at a time, each synced (`write_index`).
const IDX_CHUNK: usize = if cfg!(test) { 4 << 10 } else { 4 << 20 };

/// The index version and entry size of a segment of `format`.
fn idx_of(format: u8) -> (u32, usize) {
    match format {
        2 => (3, 48),
        _ => (IDX_VERSION, IDX_ENTRY),
    }
}
/// Limitation: 64 KiB manifest slots hold ~1,300 segments (1.3 TB at 1 GiB); grow the slot when needed.
const MF_SLOT: usize = 64 << 10;
/// Largest write group. Bounds the recovery search window (2x this) on restart.
pub const MAX_GROUP: usize = 32 << 20;

#[derive(Clone, Debug)]
pub struct Config {
    pub dir: PathBuf,
    /// Size of each segment file, header page included.
    pub segment_size: u64,
    /// Preallocated spare segments to keep ready.
    pub spares: usize,
    /// Bytes of recent records kept in memory for tail readers.
    pub tail_cache_bytes: usize,
    /// How fast the background preallocator zero-fills a spare (0: unpaced). Full speed
    /// saturates the disk and the log's fsyncs queue behind it; 64 MiB/s readies a 1 GiB spare
    /// in 16 s. A roll that finds no spare fills one at full speed (counted in `roll_stalls`);
    /// under write caching it reserves one by `fallocate` instead (`Spares::roll_reserves`).
    /// A sealed segment's index is written at this pace too (`write_index`).
    pub prealloc_bytes_per_s: u64,
    /// A spare's space is reserved with `fallocate` (nothing written) rather than zero-filled,
    /// where the filesystem has it (else zero-filled). Either way it is taken before a roll
    /// needs it. Zeros (the default here; `icecore-node`'s goes by `flush_delay_ms`) make each
    /// later fsync cheaper: a group commit over a
    /// `fallocate`d extent converts it, which at high throughput is most of the fsync.
    /// `fallocate` spares the disk a segment of writes per roll, which a disk shared by many
    /// small streams' nodes pays for in fsyncs.
    pub fallocate_spares: bool,
    /// 0: `append` fsyncs every group. Otherwise a group is acknowledged once written and the
    /// fsync is deferred to the caller's `flush` (or `begin_flush`), due once the oldest
    /// unsynced group is this old or `flush_bytes` are unsynced (`flush_due` says when).
    pub flush_delay_ms: u64,
    pub flush_bytes: u64,
    pub failpoints: Failpoints,
    /// Where `Log::open` is, for whoever reports it while it runs.
    pub progress: Arc<Progress>,
}

/// How far an open is: the segments it has opened (the one it is at included) of those the
/// log lists.
#[derive(Debug, Default)]
pub struct Progress {
    pub done: AtomicU64,
    pub total: AtomicU64,
}

/// Fault injection for tests. Leave at `Default` in production.
#[derive(Clone, Debug, Default)]
pub struct Failpoints {
    /// The data sync after this many successful ones fails.
    pub fail_data_sync_after: Option<u64>,
    /// While set, the next data sync of any handle of the file fails and clears it: a
    /// writeback error as Linux reports it (errseq), once per open file description, which
    /// the active segment's handles share (`try_clone`).
    pub data_sync_error_once: Option<Arc<AtomicBool>>,
    /// Fail at a named step ("roll:after_spare_rename", "roll:after_header", "spare:fallocate",
    /// "spare:full",
    /// "roll:after_manifest", "roll:after_switch", "seal:before_index_sync",
    /// "retain:before_manifest", "retain:after_manifest", "scrub:sync").
    pub fail_at: Option<&'static str>,
    /// Every write of a sealed segment's index waits for this lock first.
    pub hold_index: Option<Arc<std::sync::Mutex<()>>>,
    /// Every data sync waits for this lock first: a test that holds it holds the log's syncs
    /// (and what waits for them) where they are.
    pub hold_data_sync: Option<Arc<std::sync::Mutex<()>>>,
    /// The background maker of spares waits for this lock before each one: a test that holds
    /// it has no spare ready (an early seal finds none) until it lets go, as a slow disk would.
    pub hold_spare: Option<Arc<std::sync::Mutex<()>>>,
}

impl Config {
    pub fn new(dir: impl AsRef<Path>) -> Config {
        Config {
            dir: dir.as_ref().into(),
            segment_size: 1 << 30,
            spares: 1,
            tail_cache_bytes: 64 << 20,
            prealloc_bytes_per_s: 64 << 20,
            fallocate_spares: false,
            flush_delay_ms: 0,
            flush_bytes: 8 << 20,
            failpoints: Failpoints::default(),
            progress: Arc::default(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub segments: usize,
    /// Bytes of records in the log (sealed segments' ends plus the active segment's offset).
    pub log_bytes: u64,
    /// Sealed segments whose index file was missing or invalid at startup and was rebuilt.
    pub index_rebuilds: u64,
    pub bytes: u64,
    pub recovery_scanned_bytes: u64,
    pub spare_hits: u64,
    pub roll_stalls: u64,
    pub recycled: u64,
    /// Files of dropped segments whose removal failed (the next open removes them).
    pub removes_failed: u64,
    /// Spares zero-filled (by the preallocator or on a roll that found none).
    pub spares_made: u64,
    /// Of those, the ones zero-filled at `prealloc_bytes_per_s` (the rest at full speed).
    pub spares_paced: u64,
    /// Spares whose segment was written with zeros (not reserved by `fallocate`).
    pub spares_zeroed: u64,
    /// Spares in the pool now, ready for the next roll.
    pub spares_ready: usize,
    pub cache_hits: u64,
    pub syncs: u64,
    /// Bytes the fsyncs so far made durable (a group commit's bytes: the difference across it).
    pub synced_bytes: u64,
}

/// A sealed segment as retention sees it: its LSNs `base..end`, the bytes it adds to the log and
/// the append time of its newest record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sealed {
    pub base: Lsn,
    pub end: Lsn,
    pub bytes: u64,
    pub max_time: u64,
}

#[derive(Clone, Debug)]
pub struct Record {
    pub lsn: Lsn,
    pub meta: Meta,
    pub payload: bytes::Bytes,
}

/// Index entry of one record.
#[derive(Clone, Debug)]
pub struct Entry {
    pub lsn: Lsn,
    pub segment: u64,
    pub offset: u64,
    pub payload_len: u32,
    pub meta: Meta,
}

#[derive(Clone, Debug)]
struct IdxEntry {
    offset: u64,
    len: u32,
    meta: Meta,
}

struct Seg {
    id: u64,
    generation: u64,
    base_lsn: Lsn,
    file: File,
    /// The active segment's index, in RAM; emptied once the segment is sealed.
    entries: RwLock<Vec<IdxEntry>>,
    /// A sealed segment's index, on disk.
    disk: OnceLock<DiskIdx>,
    /// No longer appended to. Its index may still be being written (`Log::roll`): till then
    /// it is read from `entries`.
    sealed: AtomicBool,
    /// Held through each fsync of the file, by any handle (`Seg::sync`).
    syncing: Mutex<()>,
    /// The first error an fsync of the file got (Ack means durable): read without `syncing`,
    /// which an fsync holds, by every append (`Log::refuse_if_failed`).
    sync_failed: OnceLock<String>,
    /// Its format (`SEG_VERSION`, or an older one it was written in): its records'.
    format: u8,
}

impl Seg {
    fn new(id: u64, generation: u64, base_lsn: Lsn, file: File, disk: Option<DiskIdx>) -> Seg {
        Seg::of(record::FORMAT, id, generation, base_lsn, file, disk)
    }

    /// `new`, of `format`.
    fn of(
        format: u8,
        id: u64,
        generation: u64,
        base_lsn: Lsn,
        file: File,
        disk: Option<DiskIdx>,
    ) -> Seg {
        Seg {
            format,
            id,
            generation,
            base_lsn,
            file,
            entries: RwLock::new(vec![]),
            sealed: AtomicBool::new(disk.is_some()),
            disk: disk.map_or_else(OnceLock::new, OnceLock::from),
            syncing: Mutex::new(()),
            sync_failed: OnceLock::new(),
        }
    }

    /// The bytes of a record's header in this segment, before its key.
    fn head(&self) -> usize {
        record::head_of(self.format)
    }

    /// Runs `sync`, an fsync of a handle of this segment's file (`once`: the failpoint). A writeback error is
    /// reported once per open file description (Linux's errseq), which a deferred `Flush` and
    /// the log's own syncs share: one that took it would leave the other's sync after it to
    /// succeed. So the first error stays, and every later sync of the segment fails with it;
    /// the lock makes the sync and its record one step against the other handle's.
    fn sync(
        &self,
        sync: impl FnOnce() -> std::io::Result<()>,
        once: &Option<Arc<AtomicBool>>,
    ) -> std::io::Result<()> {
        let _syncing = self.syncing.lock().unwrap();
        if let Some(e) = self.sync_failed.get() {
            return Err(std::io::Error::other(format!(
                "an earlier fsync failed: {e}"
            )));
        }
        let r = match fail_once(once) {
            true => Err(std::io::Error::other("failpoint: writeback error")),
            false => sync(),
        };
        if let Err(e) = &r {
            let _ = self.sync_failed.set(e.to_string());
        }
        r
    }

    // `entries` is locked before `disk` is checked: `seal` sets `disk` before it empties
    // `entries`, so a reader that finds `disk` unset still holds the full RAM index
    fn end_lsn(&self) -> Lsn {
        let ents = self.entries.read().unwrap();
        match self.disk.get() {
            Some(d) => self.base_lsn + d.n as u64,
            None => self.base_lsn + ents.len() as u64,
        }
    }

    /// Up to `limit` index entries from the segment's `rel`-th record.
    fn index(&self, rel: u64, limit: usize) -> Result<Vec<IdxEntry>> {
        let ents = self.entries.read().unwrap();
        match self.disk.get() {
            Some(d) => {
                drop(ents);
                let n = (d.n as u64).saturating_sub(rel).min(limit as u64) as u32;
                let ents: Vec<IdxEntry> =
                    d.read(0, rel as u32, n)?.into_iter().map(|x| x.1).collect();
                for e in &ents {
                    self.check_span(e.offset, e.len, e.meta.key.len())?;
                }
                Ok(ents)
            }
            None => {
                let from = (rel as usize).min(ents.len());
                Ok(ents[from..ents.len().min(from.saturating_add(limit))].to_vec())
            }
        }
    }

    /// Every key of the segment's records, `chunk` at a time: its index's key section once
    /// it is on disk (each key once, in byte order), its entries' keys before (at least once).
    fn each_keys(&self, chunk: usize, f: &mut dyn FnMut(&[Vec<u8>])) -> Result<()> {
        let ents = self.entries.read().unwrap();
        if let Some(d) = self.disk.get() {
            drop(ents);
            return d.each_keys(chunk, f);
        }
        for c in ents.chunks(chunk.max(1)) {
            f(&c.iter().map(|e| e.meta.key.clone()).collect::<Vec<_>>());
        }
        Ok(())
    }

    /// `(offset, len)` of the segment's `rel`-th record without copying its key.
    fn offset_len(&self, rel: u64) -> Result<Option<(u64, u32)>> {
        let ents = self.entries.read().unwrap();
        match self.disk.get() {
            Some(d) => {
                drop(ents);
                if rel >= d.n as u64 {
                    return Ok(None);
                }
                let mut b = [0u8; 12];
                let at = IDX_HEADER as u64 + rel * d.entry as u64;
                d.file.read_exact_at(&mut b, at)?;
                let (off, len) = (u64_at(&b, 0), u32_at(&b, 8));
                self.check_span(off, len, 0)?;
                Ok(Some((off, len)))
            }
            None => Ok(ents.get(rel as usize).map(|e| (e.offset, e.len))),
        }
    }

    /// Rejects a damaged index entry whose length is below the format's header and its key, above
    /// `MAX_RECORD`, or overflows `offset + len`, before any read buffer is allocated or a payload
    /// length is taken from it (`MEMORY.md` finding 12): bytes from disk, an error, never a panic.
    fn check_span(&self, offset: u64, len: u32, key_len: usize) -> Result<()> {
        if (len as usize) < self.head() + key_len
            || len as usize > record::MAX_RECORD
            || offset.checked_add(len as u64).is_none()
        {
            return Err(Error::Corrupt(format!(
                "segment {} offset {offset}: index length {len} out of bounds",
                self.id
            )));
        }
        Ok(())
    }
}

/// The most bytes of an index's key section one read takes for the keys a read of entries needs.
/// (A test's keys cross a few spans.)
const KEY_SPAN: u64 = if cfg!(test) { 1_024 } else { 262_144 };

/// A sealed segment's index file: `n` records, and per key where it is in the file and where its
/// run starts in the by-key section. The key bytes stay on disk: a segment holding millions of
/// streams' records costs 8 bytes of RAM per key, not the key.
struct DiskIdx {
    file: File,
    n: u32,
    /// Bytes an entry takes: its index version's (`idx_of`).
    entry: usize,
    /// The key section, up to the checksum: where `Keys` offsets count from, and its end.
    keys_at: u64,
    keys_end: u64,
    keys: Keys,
}

/// A sealed segment's keys in byte order: each one's (key record's offset in the key section,
/// run start in the by-key section). A run ends where the next starts (the last at `n`), a key
/// where the next key's record starts (the last at the section's end).
type Keys = Vec<(u32, u32)>;

impl DiskIdx {
    /// Key `k`'s bytes (one read).
    fn key(&self, k: u32) -> Result<Vec<u8>> {
        let (off, _) = *(self.keys.get(k as usize))
            .ok_or_else(|| Error::Corrupt(format!("index key {k} out of range")))?;
        let end =
            (self.keys.get(k as usize + 1)).map_or(self.keys_end, |x| self.keys_at + x.0 as u64);
        let at = self.keys_at + off as u64 + 10;
        let mut b = vec![0u8; end.saturating_sub(at) as usize];
        self.file.read_exact_at(&mut b, at)?;
        Ok(b)
    }

    /// Key `k`'s run in the by-key section: (start, length).
    fn run(&self, k: usize) -> (u32, u32) {
        let start = self.keys[k].1;
        let end = self.keys.get(k + 1).map_or(self.n, |x| x.1);
        (start, end - start)
    }

    /// The index of the key equal to `key`, if there is one (a binary search: a read a probe).
    fn find(&self, key: &[u8]) -> Result<Option<usize>> {
        let (mut lo, mut hi) = (0, self.keys.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.key(mid as u32)?.as_slice().cmp(key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(Some(mid)),
            }
        }
        Ok(None)
    }

    /// `(first_seq, count)` of entry `i` in the by-key section (one 12-byte read).
    fn seq_count_at(&self, i: u32) -> Result<(u64, u32)> {
        let mut b = [0u8; 12];
        let at = IDX_HEADER as u64 + (self.n as u64 + i as u64) * self.entry as u64 + 16;
        self.file.read_exact_at(&mut b, at)?;
        Ok((u64_at(&b, 0), u32_at(&b, 8)))
    }

    /// `n` entries from the `i`-th of a section (0: by LSN, 1: by key), with each entry's key
    /// field: its key's index in `keys` (by LSN) or its record's index (by key).
    fn read(&self, section: u64, i: u32, n: u32) -> Result<Vec<(u32, IdxEntry)>> {
        let mut b = vec![0u8; n as usize * self.entry];
        let at = IDX_HEADER as u64 + (section * self.n as u64 + i as u64) * self.entry as u64;
        self.file.read_exact_at(&mut b, at)?;
        let key_of = |e: &[u8], at: u32| match section {
            0 => u32_at(e, 12),
            _ => self.key_of(at),
        };
        let mut want: Vec<u32> = (b.chunks_exact(self.entry).zip(i..))
            .map(|(e, at)| key_of(e, at))
            .collect();
        want.sort_unstable();
        want.dedup();
        let keys = self.keys_of(&want)?;
        // (where the tag ends: a 64-bit tag in an index of version 4)
        let wide = self.entry == IDX_ENTRY;
        let t = if wide { 36 } else { 32 };
        b.chunks_exact(self.entry)
            .zip(i..)
            .map(|(e, at)| {
                let k = u32_at(e, 12);
                let key = &keys[want.binary_search(&key_of(e, at)).expect("a wanted key")];
                Ok((
                    k,
                    IdxEntry {
                        offset: u64_at(e, 0),
                        len: u32_at(e, 8),
                        meta: Meta {
                            key: key.clone(),
                            first_seq: u64_at(e, 16),
                            count: u32_at(e, 24),
                            tag: if wide {
                                u64_at(e, 28)
                            } else {
                                u32_at(e, 28) as u64
                            },
                            time_ms: u64_at(e, t),
                            accept_ms: u64_at(e, t + 8),
                        },
                    },
                ))
            })
            .collect()
    }

    /// The bytes of keys `want` (sorted, distinct), in its order: those close together in the
    /// key section in one read, up to `KEY_SPAN` bytes (the dormant scan reads a whole index:
    /// a read a key was a pread a stream).
    fn keys_of(&self, want: &[u32]) -> Result<Vec<Vec<u8>>> {
        // key k's record: [start, end) of the file, its bytes 10 past the start
        let span = |k: u32| -> Result<(u64, u64)> {
            let (off, _) = *(self.keys.get(k as usize))
                .ok_or_else(|| Error::Corrupt(format!("index key {k} out of range")))?;
            let end = (self.keys.get(k as usize + 1))
                .map_or(self.keys_end, |x| self.keys_at + x.0 as u64);
            Ok((self.keys_at + off as u64, end))
        };
        let mut out = Vec::with_capacity(want.len());
        let mut rest = want;
        while let Some(&first) = rest.first() {
            let (start, _) = span(first)?;
            let fits = |k: &&u32| span(**k).is_ok_and(|(_, e)| e.saturating_sub(start) <= KEY_SPAN);
            let (here, after) = rest.split_at(rest.iter().take_while(fits).count().max(1));
            let (_, end) = span(here[here.len() - 1])?;
            let mut b = vec![0u8; end.saturating_sub(start) as usize];
            self.file.read_exact_at(&mut b, start)?;
            for &k in here {
                let (s, e) = span(k)?;
                let from = (s + 10).saturating_sub(start) as usize;
                let to = e.saturating_sub(start) as usize;
                out.push(b.get(from..to).unwrap_or_default().to_vec());
            }
            rest = after;
        }
        Ok(out)
    }

    /// Every key of the segment once, in byte order, `chunk` at a time: the key section
    /// alone, in spans of it. A chunk's keys are all it holds, whatever the segment's size.
    fn each_keys(&self, chunk: usize, f: &mut dyn FnMut(&[Vec<u8>])) -> Result<()> {
        let n = self.keys.len() as u32;
        let chunk = chunk.clamp(1, u32::MAX as usize) as u32;
        for lo in (0..n).step_by(chunk as usize) {
            f(&self.keys_of(&(lo..n.min(lo.saturating_add(chunk))).collect::<Vec<_>>())?);
        }
        Ok(())
    }

    /// The key whose by-key run holds position `i`.
    fn key_of(&self, i: u32) -> u32 {
        (self.keys.partition_point(|k| k.1 <= i) as u32).saturating_sub(1)
    }
}

struct Shared {
    segs: RwLock<Vec<Arc<Seg>>>,
    first_lsn: Bound,
    /// Published after the group that contains it is durable.
    next_lsn: Bound,
    cache: RwLock<TailCache>,
    cache_hits: AtomicU64,
    /// Why the index write a roll handed off failed (`Log::roll`): the log is fenced from
    /// then on, as by a failed fsync of its own (`Log::refuse_if_failed`).
    seal_failed: OnceLock<String>,
    /// Notified once that index write is published, or has failed (`Reader::wait_indexed`).
    indexed: (Mutex<()>, Condvar),
}

#[derive(Default)]
struct TailCache {
    recs: VecDeque<Record>,
    bytes: usize,
    cap: usize,
}

impl TailCache {
    fn push(&mut self, r: Record) {
        if self.cap == 0 {
            return;
        }
        self.bytes += r.payload.len();
        self.recs.push_back(r);
        while self.bytes > self.cap {
            let x = self.recs.pop_front().unwrap();
            self.bytes -= x.payload.len();
        }
    }
    fn get_ref(&self, lsn: Lsn) -> Option<&Record> {
        let first = self.recs.front()?.lsn;
        if lsn < first {
            return None;
        }
        // appends push contiguous LSNs; checking costs nothing and keeps a wrong slot impossible
        self.recs
            .get((lsn - first) as usize)
            .filter(|r| r.lsn == lsn)
    }
    fn get(&self, lsn: Lsn) -> Option<Record> {
        self.get_ref(lsn).cloned()
    }
    fn get_payload(&self, lsn: Lsn) -> Option<bytes::Bytes> {
        self.get_ref(lsn).map(|r| r.payload.clone())
    }
    fn clear(&mut self) {
        self.recs.clear();
        self.bytes = 0;
    }
}

const COALESCE_MAX_GAP: u64 = 65_536;
const COALESCE_MAX_SPAN: u64 = 4_194_304;

/// Groups sorted `(seg_idx, offset, len)` items into `(lo, hi, span, detach)` runs within the same
/// segment where consecutive items have gap `<= max_gap` and total span `<= max_span`. `detach` is
/// true when gap bytes exceed half the run so callers copy payloads out instead of pinning a sparse
/// slab.
fn coalesce_runs(
    items: &[(usize, u64, u32)],
    max_gap: u64,
    max_span: u64,
) -> Vec<(usize, usize, u64, bool)> {
    let mut runs = Vec::new();
    let mut lo = 0;
    while lo < items.len() {
        let (seg, start, len0) = items[lo];
        let mut end_off = start.saturating_add(len0 as u64);
        let mut useful = len0 as u64;
        let mut hi = lo + 1;
        while hi < items.len() {
            let (s, off, len) = items[hi];
            let next_end = end_off.max(off.saturating_add(len as u64));
            if s != seg || off.saturating_sub(end_off) > max_gap || next_end - start > max_span {
                break;
            }
            end_off = next_end;
            useful = useful.saturating_add(len as u64);
            hi += 1;
        }
        let span = end_off - start;
        runs.push((lo, hi, span, useful.saturating_mul(2) < span));
        lo = hi;
    }
    runs
}

/// Cheap, cloneable read handle; safe to use from any thread while the log appends.
#[derive(Clone)]
pub struct Reader {
    shared: Arc<Shared>,
}

impl Reader {
    /// The record at `lsn`, or `None` if it is not (or no longer) in the log.
    /// Damaged records are an error, never returned.
    pub fn read(&self, lsn: Lsn) -> Result<Option<Record>> {
        let s = &self.shared;
        if lsn >= s.next_lsn.load(Ordering::Acquire) || self.trimmed(lsn) {
            return Ok(None);
        }
        let hit = s.cache.read().unwrap().get(lsn);
        if let Some(r) = hit {
            s.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(r));
        }
        self.read_disk(lsn)
    }

    /// `read`, from the disk whatever the tail cache holds: what a scrub checks. (Past the
    /// log's end no index entry is there; below its floor no segment, or a recycled one.)
    pub fn read_disk(&self, lsn: Lsn) -> Result<Option<Record>> {
        let s = &self.shared;
        let seg = {
            let segs = s.segs.read().unwrap();
            let i = segs.partition_point(|g| g.base_lsn <= lsn);
            if i == 0 {
                return Ok(None);
            }
            segs[i - 1].clone()
        };
        let Some(e) = seg.index(lsn - seg.base_lsn, 1)?.pop() else {
            return Ok(None);
        };
        let mut buf = vec![0u8; e.len as usize];
        seg.file.read_exact_at(&mut buf, e.offset)?;
        match decode_in(&buf, 0, seg.generation, seg.format) {
            Decoded::Record { header, key, .. } if header.lsn == lsn => {
                let meta = meta_of(&header, key);
                let start = header.head() + header.key_len as usize;
                let end = header.len as usize;
                Ok(Some(Record {
                    lsn,
                    meta,
                    payload: bytes::Bytes::from(buf).slice(start..end),
                }))
            }
            // retention may have recycled the file under this read
            _ if self.trimmed(lsn) => Ok(None),
            _ => Err(Error::Corrupt(format!(
                "segment {} offset {}: record {lsn} fails validation",
                seg.id, e.offset
            ))),
        }
    }

    fn decode_payload(
        &self,
        seg: &Seg,
        lsn: Lsn,
        off: u64,
        bytes: &bytes::Bytes,
        range: std::ops::Range<usize>,
        detach: bool,
    ) -> Result<Option<bytes::Bytes>> {
        let start = range.start;
        match decode_in(&bytes[range], 0, seg.generation, seg.format) {
            Decoded::Record { header, .. } if header.lsn == lsn => {
                let p_start = start + header.head() + header.key_len as usize;
                let p_end = start + header.len as usize;
                let payload = if detach {
                    bytes::Bytes::copy_from_slice(&bytes[p_start..p_end])
                } else {
                    bytes.slice(p_start..p_end)
                };
                Ok(Some(payload))
            }
            _ if self.trimmed(lsn) => Ok(None),
            _ => Err(Error::Corrupt(format!(
                "segment {} offset {off}: record {lsn} fails validation",
                seg.id
            ))),
        }
    }

    /// Raw payloads for `lsns`, in order: one tail-cache read lock for hits and coalesced
    /// contiguous `pread`s per segment for misses. Every record read from disk is validated with
    /// `record::decode` (CRC-32C, generation, LSN); a damaged or unreadable record returns `Err`
    /// at its slot without affecting earlier valid records.
    pub fn read_payload_many(&self, lsns: &[Lsn]) -> Vec<Result<Option<bytes::Bytes>>> {
        let s = &self.shared;
        let next = s.next_lsn.load(Ordering::Acquire);
        let first = s.first_lsn.load(Ordering::Acquire);
        let mut out: Vec<Result<Option<bytes::Bytes>>> =
            (0..lsns.len()).map(|_| Ok(None)).collect();
        let mut misses: Vec<(usize, Lsn)> = Vec::new();
        {
            let mut hits = 0u64;
            let c = s.cache.read().unwrap();
            for (i, &lsn) in lsns.iter().enumerate() {
                if !(first..next).contains(&lsn) {
                    continue;
                }
                if let Some(b) = c.get_payload(lsn) {
                    out[i] = Ok(Some(b));
                    hits += 1;
                } else {
                    misses.push((i, lsn));
                }
            }
            s.cache_hits.fetch_add(hits, Ordering::Relaxed);
        }
        if misses.is_empty() {
            return out;
        }
        let segs = s.segs.read().unwrap().clone();
        // (seg_idx, out_idx, lsn, off, len)
        let mut by_seg: Vec<(usize, usize, Lsn, u64, u32)> = Vec::with_capacity(misses.len());
        for (out_idx, lsn) in misses {
            let Some(seg_idx) = segs.partition_point(|g| g.base_lsn <= lsn).checked_sub(1) else {
                continue;
            };
            match segs[seg_idx].offset_len(lsn - segs[seg_idx].base_lsn) {
                Ok(Some((off, len))) => by_seg.push((seg_idx, out_idx, lsn, off, len)),
                Ok(None) => {}
                Err(e) => out[out_idx] = Err(e),
            }
        }
        by_seg.sort_unstable_by_key(|&(si, _, _, off, _)| (si, off));
        let keys: Vec<(usize, u64, u32)> = by_seg
            .iter()
            .map(|&(si, _, _, off, len)| (si, off, len))
            .collect();
        for (lo, hi, span, detach) in coalesce_runs(&keys, COALESCE_MAX_GAP, COALESCE_MAX_SPAN) {
            let seg = &segs[by_seg[lo].0];
            let run_start = by_seg[lo].3;
            let mut buf = vec![0u8; span as usize];
            match seg.file.read_exact_at(&mut buf, run_start) {
                Ok(()) => {
                    let bytes = bytes::Bytes::from(buf);
                    for &(_, out_idx, lsn, off, len) in &by_seg[lo..hi] {
                        let start = (off - run_start) as usize;
                        out[out_idx] = self.decode_payload(
                            seg,
                            lsn,
                            off,
                            &bytes,
                            start..start + len as usize,
                            detach,
                        );
                    }
                }
                Err(_) => {
                    for &(_, out_idx, lsn, off, len) in &by_seg[lo..hi] {
                        let mut one = vec![0u8; len as usize];
                        out[out_idx] = match seg.file.read_exact_at(&mut one, off) {
                            Ok(()) => {
                                let bytes = bytes::Bytes::from(one);
                                self.decode_payload(seg, lsn, off, &bytes, 0..len as usize, false)
                            }
                            Err(e) => Err(e.into()),
                        };
                    }
                }
            }
        }
        out
    }

    /// The append time of the record at `lsn`, from its segment's index (`None`: not in the log).
    pub fn time_ms(&self, lsn: Lsn) -> Result<Option<u64>> {
        self.meta_at(lsn, |m| m.time_ms)
    }

    /// When the batch of the record at `lsn` was accepted (`Meta::accept_ms`); None if no
    /// record is there.
    pub fn accept_ms(&self, lsn: Lsn) -> Result<Option<u64>> {
        self.meta_at(lsn, |m| m.accept_ms)
    }

    fn meta_at(&self, lsn: Lsn, f: fn(&Meta) -> u64) -> Result<Option<u64>> {
        let seg = {
            let segs = self.shared.segs.read().unwrap();
            match segs.partition_point(|g| g.base_lsn <= lsn).checked_sub(1) {
                Some(i) => segs[i].clone(),
                None => return Ok(None),
            }
        };
        let rel = lsn - seg.base_lsn;
        // the active segment's (every append asks): its entry in RAM, without a copy of its key
        if seg.disk.get().is_none()
            && let Some(e) = seg.entries.read().unwrap().get(rel as usize)
        {
            return Ok(Some(f(&e.meta)));
        }
        Ok(seg.index(rel, 1)?.first().map(|e| f(&e.meta)))
    }

    /// Below the retention floor.
    fn trimmed(&self, lsn: Lsn) -> bool {
        lsn < self.shared.first_lsn.load(Ordering::Acquire)
    }

    /// Index entries from `from`, at most `limit`, of durable records only (a sealed segment's
    /// are read from its index file). It looks only at the segments the window covers, from
    /// the one `from` is in: a caller reads a record at a time (a feed's own records,
    /// `Store::tail_picks`), and a look at each of a log's segments cost more than the read.
    pub fn entries(&self, from: Lsn, limit: usize) -> Result<Vec<Entry>> {
        let s = &self.shared;
        let end = s.next_lsn.load(Ordering::Acquire);
        let from = from.max(s.first_lsn.load(Ordering::Acquire));
        let segs: Vec<Arc<Seg>> = {
            let g = s.segs.read().unwrap();
            let at = g.partition_point(|x| x.base_lsn <= from).saturating_sub(1);
            g[at..].to_vec()
        };
        let mut out = Vec::new();
        for seg in segs {
            if out.len() >= limit {
                break;
            }
            let lsn = from.max(seg.base_lsn);
            let n = end.min(seg.end_lsn()).saturating_sub(lsn);
            let n = n.min((limit - out.len()) as u64) as usize;
            if n == 0 {
                continue;
            }
            let got = seg.index(lsn - seg.base_lsn, n)?;
            out.extend(
                got.into_iter()
                    .enumerate()
                    .map(|(i, e)| entry(&seg, lsn + i as u64, e)),
            );
        }
        Ok(out)
    }

    /// Every key of the records of the segment that starts at `base`, at most 65,536 at a time
    /// (`segment_keys_by`): what a scan for the logs a segment holds needs, not its entries
    /// (`entries` copies a key a record). No segment there is an error, not no keys.
    pub fn segment_keys(&self, base: Lsn, f: impl FnMut(&[Vec<u8>])) -> Result<()> {
        self.segment_keys_by(base, 1 << 16, f)
    }

    /// `segment_keys`, `chunk` keys at a time: each key once, in byte order, for a segment
    /// whose index is on disk; at least once for one whose index is still in RAM.
    fn segment_keys_by(
        &self,
        base: Lsn,
        chunk: usize,
        mut f: impl FnMut(&[Vec<u8>]),
    ) -> Result<()> {
        let seg = {
            let g = self.shared.segs.read().unwrap();
            g.iter().find(|x| x.base_lsn == base).cloned()
        };
        let seg = seg.ok_or_else(|| Error::Invalid(format!("no segment starts at {base}")))?;
        seg.each_keys(chunk, &mut f)
    }

    /// The sealed segments in the log: (first LSN, end LSN), oldest first.
    pub fn sealed(&self) -> Vec<(Lsn, Lsn)> {
        let segs = self.shared.segs.read().unwrap();
        segs.iter()
            .filter(|g| g.sealed.load(Ordering::Acquire))
            .map(|g| (g.base_lsn, g.end_lsn()))
            .collect()
    }

    /// Waits until the index of every sealed segment is published (a roll writes the newest
    /// one's after it returns), or its write has failed. For a caller that would read the
    /// segment by its index a lot and can wait (`Store::absorb`); a disk that hangs holds it.
    pub fn wait_indexed(&self) {
        let s = &self.shared;
        let pending = || {
            let segs = s.segs.read().unwrap();
            let mut it = segs.iter();
            s.seal_failed.get().is_none()
                && it.any(|g| g.sealed.load(Ordering::Acquire) && g.disk.get().is_none())
        };
        let mut g = s.indexed.0.lock().unwrap();
        while pending() {
            g = s.indexed.1.wait(g).unwrap();
        }
    }

    /// The sealed segments whose index is published, (first LSN, end LSN), oldest first: all
    /// of `sealed` but, for a moment after a roll, the newest (`Log::roll`). Until then
    /// `by_key` scans that one (`wait_indexed` waits for it).
    pub fn indexed(&self) -> Vec<(Lsn, Lsn)> {
        let segs = self.shared.segs.read().unwrap();
        segs.iter()
            .filter(|g| g.disk.get().is_some())
            .map(|g| (g.base_lsn, g.end_lsn()))
            .collect()
    }

    /// The records with this key of the sealed segment starting at `base`, by `first_seq` (two
    /// reads of its index file). None for the active segment or one no longer in the log.
    pub fn by_key(&self, base: Lsn, key: &[u8]) -> Result<Vec<Entry>> {
        self.by_key_from(base, key, 0)
    }

    /// Like `by_key`, binary-searching `first_seq` inside the key's sorted run so records whose
    /// non-overlapping range ends at or before `from_seq` are not read from the index file.
    pub fn by_key_from(&self, base: Lsn, key: &[u8], from_seq: u64) -> Result<Vec<Entry>> {
        self.by_key_page(base, key, from_seq, 0, usize::MAX)
    }

    /// `by_key_from`'s records past the first `skip` of them, `max` at most: a reader that
    /// stops early reads a page of a long run, not the rest of it (a feed far behind looks up
    /// each batch it sends).
    pub fn by_key_page(
        &self,
        base: Lsn,
        key: &[u8],
        from_seq: u64,
        skip: usize,
        max: usize,
    ) -> Result<Vec<Entry>> {
        let seg = {
            let segs = self.shared.segs.read().unwrap();
            match segs.iter().find(|g| g.base_lsn == base) {
                Some(g) => g.clone(),
                None => return Ok(vec![]),
            }
        };
        let ents = seg.entries.read().unwrap();
        let Some(d) = seg.disk.get() else {
            if !seg.sealed.load(Ordering::Acquire) {
                return Ok(vec![]);
            }
            // its index is being written (`Log::roll`): from its entries in RAM. Limitation: a
            // scan of the segment a lookup while it is written; an order by key in RAM if
            // lookups in that window show up
            let mut v: Vec<(usize, &IdxEntry)> = (ents.iter().enumerate())
                .filter(|(_, e)| e.meta.key == key)
                // what the search below skips on disk (0: all, as `by_key`)
                .filter(|(_, e)| {
                    from_seq == 0
                        || e.meta.first_seq as u128 + e.meta.count as u128 > from_seq as u128
                })
                .collect();
            v.sort_by_key(|(i, e)| (e.meta.first_seq, *i));
            let v = (v.into_iter().skip(skip).take(max))
                .map(|(i, e)| entry(&seg, base + i as u64, e.clone()));
            return Ok(v.collect());
        };
        drop(ents);
        let Some(k) = d.find(key)? else {
            return Ok(vec![]);
        };
        let (start, n) = d.run(k);
        let mut lo = 0u32;
        if from_seq != 0 {
            let mut hi = n;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let (first, count) = d.seq_count_at(start + mid)?;
                if first as u128 + count as u128 <= from_seq as u128 {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
        }
        let lo = lo
            .saturating_add(u32::try_from(skip).unwrap_or(u32::MAX))
            .min(n);
        let take = u32::try_from(max).unwrap_or(u32::MAX).min(n - lo);
        (d.read(1, start + lo, take)?.into_iter())
            .map(|(rel, e)| {
                seg.check_span(e.offset, e.len, e.meta.key.len())?;
                Ok(entry(&seg, base + rel as u64, e))
            })
            .collect()
    }

    pub fn next_lsn(&self) -> Lsn {
        self.shared.next_lsn.load(Ordering::Acquire)
    }

    pub fn first_lsn(&self) -> Lsn {
        self.shared.first_lsn.load(Ordering::Acquire)
    }

    pub fn clear_cache(&self) {
        self.shared.cache.write().unwrap().clear();
    }
}

fn entry(seg: &Seg, lsn: Lsn, e: IdxEntry) -> Entry {
    Entry {
        lsn,
        segment: seg.id,
        offset: e.offset,
        payload_len: e.len - (seg.head() + e.meta.key.len()) as u32,
        meta: e.meta,
    }
}

/// `record::decode` of a record of a segment of `format`: a record of another format is none of
/// the segment's (its payload would be read bytes off).
fn decode_in(buf: &[u8], off: usize, generation: u64, format: u8) -> Decoded<'_> {
    match record::decode(buf, off, generation) {
        Decoded::Record { header, .. } if header.format != format => Decoded::Invalid,
        d => d,
    }
}

fn meta_of(h: &record::Header, key: &[u8]) -> Meta {
    Meta {
        key: key.to_vec(),
        first_seq: h.first_seq,
        count: h.count,
        tag: h.tag,
        time_ms: h.time_ms,
        accept_ms: h.accept_ms,
    }
}

// ---------------------------------------------------------------------------
// manifest

#[derive(Clone, Debug, Default, PartialEq)]
struct MfSeg {
    id: u64,
    generation: u64,
    base_lsn: Lsn,
    sealed: bool,
    end_offset: u64,
    end_lsn: Lsn,
    max_time: u64,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Manifest {
    seq: u64,
    next_generation: u64,
    next_segment_id: u64,
    first_lsn: Lsn,
    segs: Vec<MfSeg>,
}

impl Manifest {
    /// What every manifest this log writes holds (TigerStyle R1, paired): segment ids strictly
    /// increasing, generations never decreasing (the open adopts a segment the manifest missed
    /// of the generation before the next one: `Log::open`), both below the next ones, every
    /// segment but the last sealed, and each sealed one ending where the next begins. Checked on
    /// load, as damage the checksum missed (`open_manifest`), and asserted before each write
    /// (`write_manifest`).
    fn whole(&self) -> std::result::Result<(), String> {
        for w in self.segs.windows(2) {
            let (a, b) = (&w[0], &w[1]);
            if a.id >= b.id || a.generation > b.generation {
                return Err(format!("segment {} listed after {}", b.id, a.id));
            }
            if !a.sealed || a.end_lsn != b.base_lsn {
                return Err(format!(
                    "segment {} does not end where {} begins",
                    a.id, b.id
                ));
            }
        }
        if let Some(l) = self.segs.last() {
            if l.id >= self.next_segment_id || l.generation >= self.next_generation {
                return Err(format!("segment {} is not below the next one", l.id));
            }
            if l.sealed && l.end_lsn < l.base_lsn {
                return Err(format!("segment {} ends before it begins", l.id));
            }
        }
        Ok(())
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let mut body = Vec::new();
        for v in [self.next_generation, self.next_segment_id, self.first_lsn] {
            body.extend_from_slice(&v.to_le_bytes());
        }
        body.extend_from_slice(&(self.segs.len() as u32).to_le_bytes());
        for s in &self.segs {
            for v in [s.id, s.generation, s.base_lsn] {
                body.extend_from_slice(&v.to_le_bytes());
            }
            body.push(s.sealed as u8);
            for v in [s.end_offset, s.end_lsn, s.max_time] {
                body.extend_from_slice(&v.to_le_bytes());
            }
        }
        if body.len() + 24 > MF_SLOT {
            return Err(Error::Invalid(format!(
                "manifest exceeds {MF_SLOT} bytes ({} segments)",
                self.segs.len()
            )));
        }
        let mut out = Vec::with_capacity(MF_SLOT);
        out.extend_from_slice(&MF_MAGIC.to_le_bytes());
        out.extend_from_slice(&MF_VERSION.to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        let mut h = crc32c::crc32c(&out[..20]);
        h = crc32c::crc32c_append(h, &body);
        out.extend_from_slice(&h.to_le_bytes());
        out.extend_from_slice(&body);
        out.resize(MF_SLOT, 0);
        Ok(out)
    }

    fn decode(b: &[u8]) -> Option<Manifest> {
        let h = b.get(..24)?;
        if u32_at(h, 0) != MF_MAGIC || u32_at(h, 4) != MF_VERSION {
            return None;
        }
        let body = b.get(24..24usize.checked_add(u32_at(h, 16) as usize)?)?;
        if body.len() < 28 || crc32c::crc32c_append(crc32c::crc32c(&b[..20]), body) != u32_at(b, 20)
        {
            return None;
        }
        let mut m = Manifest {
            seq: u64_at(b, 8),
            next_generation: u64_at(body, 0),
            next_segment_id: u64_at(body, 8),
            first_lsn: u64_at(body, 16),
            segs: vec![],
        };
        let n = u32_at(body, 24) as usize;
        let mut o = 28;
        for _ in 0..n {
            if o + 49 > body.len() {
                return None;
            }
            m.segs.push(MfSeg {
                id: u64_at(body, o),
                generation: u64_at(body, o + 8),
                base_lsn: u64_at(body, o + 16),
                sealed: body[o + 24] == 1,
                end_offset: u64_at(body, o + 25),
                end_lsn: u64_at(body, o + 33),
                max_time: u64_at(body, o + 41),
            });
            o += 49;
        }
        Some(m)
    }
}

fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}
fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(feature = "sim")]
    return fs::sync_dir(dir);
    #[cfg(not(feature = "sim"))]
    File::open(dir)?.sync_all()
}

/// `f`, to run on another thread on this thread's disk: under `sim`, the simulated host's
/// (turmoil's `FsHandle`), which a thread outside the host's runtime has only once entered.
pub fn on_this_disk<T>(
    f: impl FnOnce() -> T + Send + 'static,
) -> impl FnOnce() -> T + Send + 'static {
    #[cfg(feature = "sim")]
    let disk = turmoil::fs::FsHandle::current();
    move || {
        #[cfg(feature = "sim")]
        let _on = disk.enter();
        f()
    }
}

fn seg_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("seg-{id:016}.log"))
}
fn idx_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("seg-{id:016}.idx"))
}

fn seg_header(id: u64, generation: u64, base_lsn: Lsn) -> Vec<u8> {
    let mut b = Vec::with_capacity(SEG_HEADER as usize);
    b.extend_from_slice(&SEG_MAGIC.to_le_bytes());
    b.extend_from_slice(&SEG_VERSION.to_le_bytes());
    for v in [id, generation, base_lsn] {
        b.extend_from_slice(&v.to_le_bytes());
    }
    let c = crc32c::crc32c(&b);
    b.extend_from_slice(&c.to_le_bytes());
    b.resize(SEG_HEADER as usize, 0);
    b
}

/// The format of a header of `magic` (magic u32, format u32) past this build's: a newer
/// release wrote it, and it is refused by name (`newer_format`), never read as damage or
/// dropped. Kani: `newer_never_panics`.
fn newer(b: &[u8], magic: u32) -> Option<u32> {
    let h = b.get(..8)?;
    (u32_at(h, 0) == magic && u32_at(h, 4) > reads(magic)).then(|| u32_at(h, 4))
}

/// The newest format of a header of `magic` this build reads (and writes): a segment's
/// `SEG_VERSION`, a manifest's `MF_VERSION`.
fn reads(magic: u32) -> u32 {
    match magic {
        SEG_MAGIC => SEG_VERSION,
        _ => MF_VERSION,
    }
}

/// `newer` of a segment file's header.
fn newer_header(f: &File) -> Option<u32> {
    let mut h = [0u8; 8];
    f.read_exact_at(&mut h, 0).ok()?;
    newer(&h, SEG_MAGIC)
}

/// A manifest slot's checksum holds, under this format's layout.
fn slot_sums(b: &[u8]) -> bool {
    let body = (b.get(16..20)).and_then(|n| b.get(24..24usize.checked_add(u32_at(n, 0) as usize)?));
    body.is_some_and(|body| crc32c::crc32c_append(crc32c::crc32c(&b[..20]), body) == u32_at(b, 20))
}

/// The format of a segment file's header before `OLDEST_SEG_VERSION`, its checksum holding (the
/// layout is the same): a release before this one's wrote it, and it is refused by name
/// (`older_format`), never read as damage, swept or dropped. Version 0 is none: damage.
fn older_header(f: &File) -> Option<u32> {
    let mut b = [0u8; 36];
    f.read_exact_at(&mut b, 0).ok()?;
    let v = u32_at(&b, 4);
    (u32_at(&b, 0) == SEG_MAGIC
        && (1..OLDEST_SEG_VERSION).contains(&v)
        && crc32c::crc32c(&b[..32]) == u32_at(&b, 32))
    .then_some(v)
}

fn older_format(id: u64, v: u32) -> Error {
    Error::Older(format!(
        "segment {id} is format {v}: this node reads formats {OLDEST_SEG_VERSION} to \
         {SEG_VERSION} (a release before it wrote it): upgrade through a release that reads \
         both (the design notes), and run it until retention has dropped the segment, then \
         upgrade to this one"
    ))
}

fn newer_format(what: &str, v: u32, magic: u32) -> Error {
    Error::Newer(format!(
        "{what} is format {v}: this node reads format {} (a newer release wrote it: run that \
         release again, or restore this node)",
        reads(magic)
    ))
}

/// (id, generation, base_lsn, format) of a segment file, if its header is valid.
fn read_seg_header(f: &File) -> Option<(u64, u64, Lsn, u8)> {
    let mut b = [0u8; 36];
    f.read_exact_at(&mut b, 0).ok()?;
    let version = u32_at(&b, 4);
    if u32_at(&b, 0) != SEG_MAGIC
        || !(OLDEST_SEG_VERSION..=SEG_VERSION).contains(&version)
        || crc32c::crc32c(&b[..32]) != u32_at(&b, 32)
    {
        return None;
    }
    Some((u64_at(&b, 8), u64_at(&b, 16), u64_at(&b, 24), version as u8))
}

/// An entry of an index whose entries are `entry` bytes (`idx_of`).
fn idx_entry(b: &mut Vec<u8>, e: &IdxEntry, k: u32, entry: usize) {
    b.extend_from_slice(&e.offset.to_le_bytes());
    b.extend_from_slice(&e.len.to_le_bytes());
    b.extend_from_slice(&k.to_le_bytes());
    b.extend_from_slice(&e.meta.first_seq.to_le_bytes());
    b.extend_from_slice(&e.meta.count.to_le_bytes());
    match entry {
        IDX_ENTRY => b.extend_from_slice(&e.meta.tag.to_le_bytes()),
        _ => b.extend_from_slice(&(e.meta.tag as u32).to_le_bytes()),
    }
    b.extend_from_slice(&e.meta.time_ms.to_le_bytes());
    b.extend_from_slice(&e.meta.accept_ms.to_le_bytes());
}

/// Header (magic, version, id, generation, base LSN, n records, k keys), n entries by LSN (key
/// field: the key's index), the same n entries by key (key field: the record's index), the k
/// keys (run start, run length, key length u16, key), CRC-32C of all before it.
#[cfg(any(test, kani))]
fn encode_index(id: u64, generation: u64, base_lsn: Lsn, ents: &[IdxEntry]) -> Vec<u8> {
    encode_index_as(record::FORMAT, id, generation, base_lsn, ents)
}

/// `encode_index` of a segment of `format` (`idx_of`).
fn encode_index_as(
    format: u8,
    id: u64,
    generation: u64,
    base_lsn: Lsn,
    ents: &[IdxEntry],
) -> Vec<u8> {
    let (version, entry) = idx_of(format);
    // each record's key index, looked up once: a segment has many records of few keys, and
    // the lookup per comparison of the sort below took a second per 400k records, on the WAL
    // thread at every roll (an earlier change)
    let keys: std::collections::BTreeSet<&[u8]> =
        ents.iter().map(|e| e.meta.key.as_slice()).collect();
    let keys: Vec<&[u8]> = keys.into_iter().collect();
    let key = |e: &IdxEntry| keys.binary_search(&e.meta.key.as_slice()).unwrap() as u32;
    let key: Vec<u32> = ents.iter().map(key).collect();
    let mut b = Vec::with_capacity(IDX_HEADER + ents.len() * 2 * entry + 4);
    b.extend_from_slice(&IDX_MAGIC.to_le_bytes());
    b.extend_from_slice(&version.to_le_bytes());
    for v in [id, generation, base_lsn] {
        b.extend_from_slice(&v.to_le_bytes());
    }
    b.extend_from_slice(&(ents.len() as u32).to_le_bytes());
    b.extend_from_slice(&(keys.len() as u32).to_le_bytes());
    for (e, &k) in ents.iter().zip(&key) {
        idx_entry(&mut b, e, k, entry);
    }
    let mut by_key: Vec<u32> = (0..ents.len() as u32).collect();
    by_key.sort_unstable_by_key(|&i| (key[i as usize], ents[i as usize].meta.first_seq, i));
    for &i in &by_key {
        idx_entry(&mut b, &ents[i as usize], i, entry);
    }
    let mut start = 0u32;
    for (k, kb) in keys.iter().enumerate() {
        let n = by_key[start as usize..]
            .iter()
            .take_while(|&&i| key[i as usize] == k as u32)
            .count() as u32;
        b.extend_from_slice(&start.to_le_bytes());
        b.extend_from_slice(&n.to_le_bytes());
        b.extend_from_slice(&(kb.len() as u16).to_le_bytes());
        b.extend_from_slice(kb);
        start += n;
    }
    let c = crc32c::crc32c(&b);
    b.extend_from_slice(&c.to_le_bytes());
    b
}

/// Checks an index file and returns its record count, its key table and where its key section
/// starts and ends.
fn decode_index(
    b: &[u8],
    id: u64,
    generation: u64,
    base_lsn: Lsn,
) -> Option<(u32, Keys, (u64, u64))> {
    let (body, crc) = b.split_at_checked(b.len().checked_sub(4)?)?;
    if crc32c::crc32c(body) != u32_at(crc, 0) {
        return None;
    }
    let h = body.get(..IDX_HEADER)?;
    if u32_at(h, 0) != IDX_MAGIC || !(3..=IDX_VERSION).contains(&u32_at(h, 4)) {
        return None;
    }
    if (u64_at(h, 8), u64_at(h, 16), u64_at(h, 24)) != (id, generation, base_lsn) {
        return None;
    }
    let (n, k) = (u32_at(h, 32), u32_at(h, 36));
    let at = IDX_HEADER.checked_add((n as usize).checked_mul(2 * idx_entry_of(h))?)?;
    let section = body.get(at..)?;
    let mut rest = section;
    let mut keys = Vec::with_capacity((k as usize).min(section.len() / 10));
    let (mut next, mut prev): (u32, Option<&[u8]>) = (0, None);
    for _ in 0..k {
        let e = rest.get(..10)?;
        let (start, len) = (u32_at(e, 0), u32_at(e, 4));
        let key = rest.get(10..10 + u16::from_le_bytes(e[8..10].try_into().unwrap()) as usize)?;
        // the runs tile the by-key section in key order
        if start != next || prev.is_some_and(|p| p >= key) {
            return None;
        }
        next = start.checked_add(len)?;
        let off = u32::try_from(section.len() - rest.len()).ok()?;
        rest = &rest[10 + key.len()..];
        prev = Some(key);
        keys.push((off, start));
    }
    (rest.is_empty() && next == n).then_some((n, keys, (at as u64, body.len() as u64)))
}

/// The bytes of an entry of the index whose header is `h`.
fn idx_entry_of(h: &[u8]) -> usize {
    match u32_at(h, 4) {
        3 => idx_of(2).1,
        _ => IDX_ENTRY,
    }
}

/// Writes a sealed segment's index file and opens it for reads. `IDX_CHUNK` at a time, each
/// synced, at `rate` bytes/s (0: unpaced) until `hurry`: written whole, then fsynced, it was a
/// burst of up to 104 bytes a record (50-70 MB for a 256 MiB segment of small records) that
/// the log's fsyncs queued behind, a p99 spike at every roll. Nothing waits for it but the
/// next roll, a close and `drop_until`, and those hurry it (`Log::join_sealer`).
fn write_index(
    dir: &Path,
    seg: &Seg,
    ents: &[IdxEntry],
    fp: &Failpoints,
    rate: u64,
    hurry: &AtomicBool,
) -> Result<DiskIdx> {
    let b = encode_index_as(seg.format, seg.id, seg.generation, seg.base_lsn, ents);
    let tmp = dir.join(format!("seg-{:016}.idx.tmp", seg.id));
    let mut f = File::create(&tmp)?;
    let (start, mut done) = (crate::clock::now(), 0);
    for c in b.chunks(IDX_CHUNK) {
        f.write_all(c)?;
        if fp.fail_at == Some("seal:before_index_sync") {
            return Err(std::io::Error::other("failpoint seal:before_index_sync").into());
        }
        done += c.len();
        if done == b.len() {
            break;
        }
        f.sync_data()?;
        let due = std::time::Duration::from_secs_f64(done as f64 / rate.max(1) as f64);
        while rate > 0 && !hurry.load(Ordering::Acquire) {
            match due.checked_sub(crate::clock::elapsed(start)) {
                Some(wait) if !wait.is_zero() => std::thread::park_timeout(wait),
                _ => break,
            }
        }
    }
    f.sync_all()?;
    fs::rename(&tmp, idx_path(dir, seg.id))?;
    sync_dir(dir)?;
    let (n, keys, (keys_at, keys_end)) =
        decode_index(&b, seg.id, seg.generation, seg.base_lsn).unwrap();
    Ok(DiskIdx {
        file: File::open(idx_path(dir, seg.id))?,
        entry: idx_entry_of(&b),
        n,
        keys_at,
        keys_end,
        keys,
    })
}

/// `seal` at an open: unpaced, as the open waits for it.
fn seal_now(dir: &Path, seg: &Seg) -> Result<()> {
    seal(dir, seg, &Failpoints::default(), 0, &AtomicBool::new(true))
}

/// Seals `seg`: its index goes to disk and leaves RAM.
fn seal(dir: &Path, seg: &Seg, fp: &Failpoints, rate: u64, hurry: &AtomicBool) -> Result<()> {
    let _held = fp.hold_index.as_ref().map(|h| h.lock());
    seg.sealed.store(true, Ordering::Release);
    let d = write_index(dir, seg, &seg.entries.read().unwrap(), fp, rate, hurry)?;
    let _ = seg.disk.set(d);
    *seg.entries.write().unwrap() = Vec::new();
    Ok(())
}

// ---------------------------------------------------------------------------
// spare preallocation

struct Spares {
    pool: Mutex<Vec<PathBuf>>,
    cv: Condvar,
    stop: AtomicBool,
    target: usize,
    size: u64,
    rate: u64,
    /// `Config::fallocate_spares`, and what `fallocate` answers instead under the failpoints
    /// `spare:fallocate` (the filesystem has none) and `spare:full`.
    fallocate: bool,
    /// A write-caching log (`flush_delay_ms` > 0): a roll that finds no spare reserves its own
    /// by `fallocate`, not zeros. Zeros there are a segment's write on the caller's thread,
    /// every append waiting it out, and no ack waits for the fsync they make cheaper (an earlier change's
    /// default: a 1.2 s roll on every node at once). Zeros only where there is no `fallocate`.
    roll_reserves: bool,
    fault: Option<rustix::io::Errno>,
    /// `Failpoints::hold_spare`.
    hold: Option<Arc<Mutex<()>>>,
    dir: PathBuf,
    counter: AtomicU64,
    made: AtomicU64,
    paced: AtomicU64,
    zeroed: AtomicU64,
    /// Until when the log counts as recycling: `RECYCLING` after retention last recycled a
    /// segment into the pool.
    recycling_until: Mutex<Option<std::time::Instant>>,
    /// The spares that were segments (recycled, or found at the open): they hold the bytes
    /// they held until a roll writes over them (`Log::drop_until_with`, `Log::roll`).
    recycled: Mutex<std::collections::HashSet<PathBuf>>,
    recycled_count: AtomicU64,
    removes_failed: AtomicU64,
}

/// A log that recycled a segment this recently is at its retention budget: each roll is followed
/// by a recycle, so the preallocator waits up to `RECYCLE_WAIT` for one before zero-filling.
const RECYCLING: std::time::Duration = std::time::Duration::from_secs(60);
const RECYCLE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

impl Spares {
    /// Waits (pool lock held) while the pool is short but a recycle is due; true when the pool
    /// filled up meanwhile.
    fn wait_for_recycle<'a>(
        &self,
        mut pool: std::sync::MutexGuard<'a, Vec<PathBuf>>,
    ) -> (std::sync::MutexGuard<'a, Vec<PathBuf>>, bool) {
        let recycling = self
            .recycling_until
            .lock()
            .unwrap()
            .is_some_and(|u| u.checked_duration_since(crate::clock::now()).is_some());
        if !recycling {
            return (pool, false);
        }
        let until = crate::clock::now() + RECYCLE_WAIT;
        while pool.len() < self.target && !self.stop.load(Ordering::Acquire) {
            let Some(left) = until.checked_duration_since(crate::clock::now()) else {
                return (pool, false);
            };
            pool = self.cv.wait_timeout(pool, left).unwrap().0;
        }
        let filled = pool.len() >= self.target;
        (pool, filled)
    }

    /// Creates one spare file, its space reserved by `fallocate` (`reserve`) or zero-filled,
    /// durably named; `paced`: zeros at `rate`, synced every 4 MiB, so they never flood the disk
    /// the log fsyncs on. Unpaced (a roll that found none, on the caller's thread) under write
    /// caching it is reserved whatever `fallocate_spares` says (`roll_reserves`).
    fn make(&self, paced: bool) -> std::io::Result<PathBuf> {
        if paced {
            drop(self.hold.as_ref().map(|h| h.lock()));
        }
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let tmp = self.dir.join(format!("spare-tmp-{n}"));
        let path = self.dir.join(format!("spare-{n:08}.log"));
        let f = File::create(&tmp)?;
        self.made.fetch_add(1, Ordering::Relaxed);
        // every failure before the rename removes the file (on a full disk the preallocator
        // retries every 100 ms: one file, and its blocks, a retry)
        let made = self.fill(&f, &tmp, &path, paced);
        drop(f);
        let fallocate = match made {
            Ok(fallocate) => fallocate,
            Err(e) => {
                let _ = fs::remove_file(&tmp);
                return Err(e);
            }
        };
        sync_dir(&self.dir)?;
        self.zeroed.fetch_add(!fallocate as u64, Ordering::Relaxed);
        Ok(path)
    }

    /// `make`'s spare from its created file `f` at `tmp` to its name `path`: its space reserved
    /// or zero-filled, synced, renamed (true: reserved by `fallocate`). `make` removes `tmp`
    /// when this fails.
    fn fill(&self, f: &File, tmp: &Path, path: &Path, paced: bool) -> std::io::Result<bool> {
        let mut fallocate = self.fallocate || (!paced && self.roll_reserves);
        let paced = paced && self.rate > 0;
        self.paced.fetch_add(paced as u64, Ordering::Relaxed);
        // paced, each chunk is synced; the zeros made once some are written (a spare reserved
        // by `fallocate` needs none: 4 MiB of heap a roll, `spare_heap.rs`)
        let (chunk, mut zeros) = (4u64 << 20, None);
        let (start, mut done) = (crate::clock::now(), 0u64);
        while done < self.size {
            let k = (self.size - done).min(chunk) as usize;
            // the chunk's space reserved, at the zeros' pace (a spare reserved at once takes its
            // segment of disk at the open: `spares_are_filled_at_a_paced_rate_in_the_background`),
            // or zeros where the filesystem has no `fallocate`
            fallocate = fallocate && self.reserve(f, done, k as u64)?;
            if !fallocate {
                // (`vec!`, zeroed pages from the allocator: a `resize` wrote 4 MiB of zeros a
                // spare first, 70 ms in a debug build, and the node's seal found none ready)
                let zeros = zeros.get_or_insert_with(|| vec![0u8; chunk as usize]);
                f.write_all_at(&zeros[..k], done)?;
            }
            done += k as u64;
            if paced {
                f.sync_data()?;
                let due = std::time::Duration::from_secs_f64(done as f64 / self.rate as f64);
                if let Some(wait) = due.checked_sub(crate::clock::now() - start) {
                    // (not a sleep: a log that closes meanwhile ends the pause, `Drop`)
                    let pool = self.pool.lock().unwrap();
                    let stopped = |_: &mut Vec<PathBuf>| !self.stop.load(Ordering::Acquire);
                    drop(self.cv.wait_timeout_while(pool, wait, stopped).unwrap());
                }
                if self.stop.load(Ordering::Acquire) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "log closed",
                    ));
                }
            }
        }
        f.sync_all()?;
        fs::rename(tmp, path)?;
        Ok(fallocate)
    }

    /// Reserves `len` bytes of the spare from `at` with `fallocate`; false where the filesystem
    /// has none.
    fn reserve(&self, f: &File, at: u64, len: u64) -> std::io::Result<bool> {
        #[cfg(not(feature = "sim"))]
        let r = match self.fault {
            Some(e) => Err(e),
            None => rustix::fs::fallocate(f, rustix::fs::FallocateFlags::empty(), at, len),
        };
        // (the simulated disk has none)
        #[cfg(feature = "sim")]
        let r = {
            let _ = (f, at, len, self.fault);
            Err(rustix::io::Errno::OPNOTSUPP)
        };
        match r {
            Ok(()) => Ok(true),
            Err(rustix::io::Errno::OPNOTSUPP) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    fn run(self: Arc<Self>) {
        loop {
            {
                let mut pool = self.pool.lock().unwrap();
                while pool.len() >= self.target && !self.stop.load(Ordering::Acquire) {
                    pool = self.cv.wait(pool).unwrap();
                }
                let (_pool, filled) = self.wait_for_recycle(pool);
                if self.stop.load(Ordering::Acquire) {
                    return;
                }
                if filled {
                    continue;
                }
            }
            match self.make(true) {
                Ok(p) => self.pool.lock().unwrap().push(p),
                Err(_) => {
                    // the roll path creates its own when none is ready; retry later
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// the log

pub struct Log {
    cfg: Config,
    shared: Arc<Shared>,
    manifest: Manifest,
    /// Writable handle and state of the active segment.
    active: Option<Active>,
    failed: Option<String>,
    spares: Arc<Spares>,
    prealloc: Option<std::thread::JoinHandle<()>>,
    stats: Stats,
    buf: Vec<u8>,
    /// Bytes written to the active segment since its last fsync, and when the first of them was.
    unsynced: u64,
    unsynced_since: Option<std::time::Instant>,
    /// Bytes an outstanding `Flush` (`begin_flush`) covers and has not synced yet (0: none out).
    inflight: u64,
    /// The directory's lock (`lock_dir`), held as long as the log is open, let go after its
    /// preallocator stops (`close`, `Drop`).
    lock: Option<std::fs::File>,
    /// Sealed segments whose files may hold records past their ends (by id): every one found
    /// at the open (a roll that crashed before its cut, or sealed before cuts were made, or the
    /// open's own seal of a successor's predecessor), until `scrub` cuts them.
    slack: std::collections::BTreeSet<u64>,
    /// The index write of the segment the last roll sealed (`Log::roll`), if it is out.
    sealer: Option<(std::thread::JoinHandle<()>, Arc<AtomicBool>)>,
}

/// A deferred fsync taken out of the log (`Log::begin_flush`), so appends go on while it runs.
pub struct Flush {
    seg: Arc<Seg>,
    fail: bool,
    hold: Option<Arc<Mutex<()>>>,
    once: Option<Arc<AtomicBool>>,
}

impl Flush {
    /// Runs the fsync; hand the result to `Log::end_flush`.
    pub fn sync(&self) -> std::io::Result<()> {
        if self.fail {
            return Err(std::io::Error::other("failpoint: data sync"));
        }
        let _ = self.hold.as_ref().map(|h| h.lock());
        self.seg.sync(|| self.seg.file.sync_data(), &self.once)
    }
}

/// Whether the failpoint `data_sync_error_once` is set, clearing it.
fn fail_once(f: &Option<Arc<AtomicBool>>) -> bool {
    f.as_ref().is_some_and(|f| f.swap(false, Ordering::AcqRel))
}

/// Dropped segment files taken out of `Log::begin_drop`: `finish` removes their index files and
/// recycles or removes their segment files without holding the log's lock, then syncs the
/// directory once for all of them.
pub struct DropFiles {
    dir: PathBuf,
    ids: Vec<u64>,
    recycle: bool,
    segment_size: u64,
    max_pool: usize,
    spares: Arc<Spares>,
}

impl DropFiles {
    /// Removes or recycles the dropped files; returns how many removals failed (the next open
    /// sweeps any left behind).
    pub fn finish(self) -> Result<u64> {
        if self.ids.is_empty() {
            return Ok(0);
        }
        let mut dirty_dir = false;
        let mut recycled = vec![];
        let mut failed = 0u64;
        // (an error stops the loop, not the directory's sync or the pooling of what it recycled)
        let mut err = None;
        for id in self.ids {
            let _ = fs::remove_file(idx_path(&self.dir, id));
            let path = seg_path(&self.dir, id);
            if self.recycle {
                let pool_len = self.spares.pool.lock().unwrap().len() + recycled.len();
                let size_ok = fs::metadata(&path)
                    .map(|m| m.len() == self.segment_size)
                    .unwrap_or(false);
                let r = if pool_len < self.max_pool && size_ok {
                    let n = self.spares.counter.fetch_add(1, Ordering::Relaxed);
                    let to = self.dir.join(format!("spare-{n:08}.log"));
                    fs::rename(&path, &to).map(|()| recycled.push(to))
                } else {
                    fs::remove_file(&path)
                };
                if let Err(e) = r {
                    err = Some(e);
                    break;
                }
                dirty_dir = true;
            } else {
                // (one that is not removed now is removed by the next open: it is below the
                // segments the manifest lists)
                match fs::remove_file(&path) {
                    Ok(()) => dirty_dir = true,
                    Err(_) => {
                        self.spares.removes_failed.fetch_add(1, Ordering::Relaxed);
                        failed += 1;
                    }
                }
            }
        }
        let synced = match dirty_dir {
            true => sync_dir(&self.dir),
            false => Ok(()),
        };
        if !recycled.is_empty() {
            let count = recycled.len() as u64;
            {
                let mut rec = self.spares.recycled.lock().unwrap();
                for p in &recycled {
                    rec.insert(p.clone());
                }
            }
            *self.spares.recycling_until.lock().unwrap() = Some(crate::clock::now() + RECYCLING);
            let mut pool = self.spares.pool.lock().unwrap();
            pool.extend(recycled);
            self.spares.cv.notify_all();
            drop(pool);
            self.spares
                .recycled_count
                .fetch_add(count, Ordering::Relaxed);
        }
        match err {
            Some(e) => Err(e.into()),
            None => synced.map(|()| failed).map_err(Into::into),
        }
    }
}

struct Active {
    seg: Arc<Seg>,
    file: File,
    offset: u64,
    capacity: u64,
    max_time: u64,
    /// The file was a segment before (a recycled spare, or found at the open): past
    /// `offset` it holds what it held then, cut away when it is sealed.
    recycled: bool,
}

/// Result of scanning one segment.
struct Scan {
    entries: Vec<IdxEntry>,
    end: u64,
    max_time: u64,
    /// The scan stopped at damage (torn tail), not at clean zeroes/stale data.
    damaged: bool,
    /// Bytes past `end` that may hold stale same-generation data (zero them before reuse).
    dirty_end: u64,
    scanned: u64,
}

/// The name of the file a log locks in its directory: one log a directory, in one process or
/// in another (two would hand out the same LSNs and write each other's records over).
pub const LOCK: &str = "LOCK";

/// Locks the directory for one log, before anything of it is read or changed: `Locked` if
/// another holds it, or the lock fails. The lock is the operating system's on `LOCK` (an empty file, never
/// removed): it goes with the file's handle, so with a process that ends however it ends.
fn lock_dir(dir: &Path) -> Result<std::fs::File> {
    let path = dir.join(LOCK);
    #[cfg(feature = "sim")]
    std::fs::create_dir_all(dir)?;
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)?;
    // (a lock that fails for another reason is refused all the same: no other log is ruled
    // out, as for the control plane's log)
    match f.try_lock() {
        Ok(()) => Ok(f),
        Err(e) => Err(Error::Locked(format!(
            "{}: another log holds this directory ({e})",
            path.display()
        ))),
    }
}

impl Log {
    /// Loads the latest valid manifest slot from `dir`, or creates a fresh two-slot MANIFEST
    /// when opening an empty directory.
    fn open_manifest(dir: &Path) -> Result<Manifest> {
        let mf_path = dir.join("MANIFEST");
        if fs::metadata(&mf_path).is_ok() {
            let b = fs::read(&mf_path)?;
            // (either slot, under a checksum that holds: the other may be of this format, and
            // older than the newer one; one whose checksum does not hold is damage)
            let slots = [b.get(..MF_SLOT), b.get(MF_SLOT..2 * MF_SLOT)];
            let slots = slots.into_iter().flatten();
            if let Some(v) = slots
                .clone()
                .filter(|s| slot_sums(s))
                .find_map(|s| newer(s, MF_MAGIC))
            {
                return Err(newer_format("MANIFEST", v, MF_MAGIC));
            }
            let a = b.get(..MF_SLOT).and_then(Manifest::decode);
            let c = b.get(MF_SLOT..2 * MF_SLOT).and_then(Manifest::decode);
            let m = match (a, c) {
                (Some(x), Some(y)) => Ok(if x.seq >= y.seq { x } else { y }),
                (Some(x), None) | (None, Some(x)) => Ok(x),
                (None, None) => {
                    let newer = slots.clone().any(|s| newer(s, MF_MAGIC).is_some());
                    let or = if newer {
                        " (a newer format, or damaged)"
                    } else {
                        ""
                    };
                    Err(Error::Corrupt(format!(
                        "both manifest slots are invalid{or}"
                    )))
                }
            }?;
            // (damage its checksum missed: refused as such, never asserted on)
            m.whole()
                .map_err(|why| Error::Corrupt(format!("MANIFEST: {why}")))?;
            Ok(m)
        } else {
            let has_segments = fs::read_dir(dir)?
                .flatten()
                .any(|e| e.file_name().to_string_lossy().starts_with("seg-"));
            if has_segments {
                return Err(Error::Corrupt(
                    "segments exist but MANIFEST is missing".into(),
                ));
            }
            let m = Manifest {
                seq: 0,
                next_generation: 1,
                next_segment_id: 1,
                first_lsn: 0,
                segs: vec![],
            };
            let mut f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&mf_path)?;
            let mut m1 = m.clone();
            m1.seq = 1;
            f.write_all(&m1.encode()?)?;
            let mut m2 = m.clone();
            m2.seq = 2;
            f.write_all(&m2.encode()?)?;
            f.sync_all()?;
            sync_dir(dir)?;
            Ok(m2)
        }
    }

    /// Rejects segments from a newer format, sweeps dropped segments and leftover temp files, and
    /// collects reusable right-sized spares from `dir`.
    fn sweep_dir(
        dir: &Path,
        manifest: &Manifest,
        segment_size: u64,
    ) -> Result<(Vec<PathBuf>, u64)> {
        // Every segment file first, listed or not: nothing is swept, rebuilt or dropped in a
        // log a newer release wrote, or one of a format this release no longer reads.
        for e in fs::read_dir(dir)?.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            let id = name
                .strip_prefix("seg-")
                .and_then(|s| s.strip_suffix(".log"));
            let Some(id) = id.and_then(|s| s.parse::<u64>().ok()) else {
                continue;
            };
            let f = File::open(e.path()).ok();
            if let Some(v) = f.as_ref().and_then(newer_header) {
                return Err(newer_format(&format!("segment {id}"), v, SEG_MAGIC));
            }
            if let Some(v) = f.as_ref().and_then(older_header) {
                return Err(older_format(id, v));
            }
        }
        let mut pool = vec![];
        let mut counter = 0u64;
        let lowest = (manifest.segs.first()).map_or(manifest.next_segment_id, |s| s.id);
        let listed: HashSet<u64> = manifest.segs.iter().map(|s| s.id).collect();
        let dropped = |name: &str| -> Result<bool> {
            let log = name.ends_with(".log");
            let id = (name.strip_prefix("seg-"))
                .and_then(|s| s.strip_suffix(".log").or_else(|| s.strip_suffix(".idx")))
                .and_then(|s| s.parse::<u64>().ok());
            let Some(id) = id.filter(|id| *id < manifest.next_segment_id && !listed.contains(id))
            else {
                return Ok(false);
            };
            if id < lowest || !log {
                return Ok(true);
            }
            // one among them the manifest does not list: an empty one the open dropped
            // (`grow_empty`) goes; one that holds a record is a manifest that lost it, refused
            let path = seg_path(dir, id);
            let f = File::open(&path)?;
            let held = match read_seg_header(&f) {
                Some((_, g, b, format)) => {
                    !scan(&f, (g, format), b, None, None)?.entries.is_empty()
                }
                None => true,
            };
            match held {
                true => Err(Error::Corrupt(format!(
                    "segment {id} holds records but MANIFEST does not list it"
                ))),
                false => Ok(true),
            }
        };
        let mut swept = false;
        for e in fs::read_dir(dir)?.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if dropped(&name)? {
                fs::remove_file(e.path())?;
                swept = true;
                continue;
            }
            // a closing log's paced preallocator may still rename or remove its own spare while
            // this lists them (a quick restart in one process)
            if name.starts_with("spare-tmp-") || name.ends_with(".idx.tmp") {
                // (an index a seal had not renamed into place: the seal writes it again)
                let _ = fs::remove_file(e.path()); // best effort: gone is as good
            } else if let Some(n) = name
                .strip_prefix("spare-")
                .and_then(|s| s.strip_suffix(".log"))
            {
                counter = counter.max(n.trim_start_matches('r').parse::<u64>().unwrap_or(0) + 1);
                match fs::metadata(e.path()) {
                    Ok(m) if m.len() == segment_size => pool.push(e.path()),
                    Ok(_) => fs::remove_file(e.path())?,
                    Err(x) if x.kind() == std::io::ErrorKind::NotFound => {} // gone since listed
                    Err(x) => return Err(x.into()),
                }
            }
        }
        if swept {
            sync_dir(dir)?;
        }
        Ok((pool, counter))
    }

    pub fn open(cfg: Config) -> Result<Log> {
        fs::create_dir_all(&cfg.dir)?;
        let dir = cfg.dir.clone();
        let lock = lock_dir(&dir)?;
        let mut manifest = Self::open_manifest(&dir)?;
        let (pool, counter) = Self::sweep_dir(&dir, &manifest, cfg.segment_size)?;

        let shared = Arc::new(Shared {
            segs: RwLock::new(vec![]),
            first_lsn: Bound::new(manifest.first_lsn),
            next_lsn: Bound::new(manifest.first_lsn),
            cache: RwLock::new(TailCache {
                cap: cfg.tail_cache_bytes,
                ..Default::default()
            }),
            cache_hits: AtomicU64::new(0),
            seal_failed: OnceLock::new(),
            indexed: Default::default(),
        });
        // (what the spares found held before is not known)
        let recycled = Mutex::new(pool.iter().cloned().collect());
        let spares = Arc::new(Spares {
            pool: Mutex::new(pool),
            cv: Condvar::new(),
            stop: AtomicBool::new(false),
            // (none under `sim`: a spare made on the machine's timing would land among the
            // simulation's steps where it pleased, and a seed would not replay; a roll makes
            // its own)
            target: if cfg!(feature = "sim") { 0 } else { cfg.spares },
            size: cfg.segment_size,
            rate: cfg.prealloc_bytes_per_s,
            fallocate: cfg.fallocate_spares,
            roll_reserves: cfg.flush_delay_ms > 0,
            fault: match cfg.failpoints.fail_at {
                Some("spare:fallocate") => Some(rustix::io::Errno::OPNOTSUPP),
                Some("spare:full") => Some(rustix::io::Errno::NOSPC),
                _ => None,
            },
            hold: cfg.failpoints.hold_spare.clone(),
            dir: dir.clone(),
            counter: AtomicU64::new(counter),
            made: AtomicU64::new(0),
            paced: AtomicU64::new(0),
            zeroed: AtomicU64::new(0),
            recycling_until: Mutex::new(None),
            recycled,
            recycled_count: AtomicU64::new(0),
            removes_failed: AtomicU64::new(0),
        });
        let mut log = Log {
            cfg,
            shared,
            manifest: manifest.clone(),
            active: None,
            failed: None,
            spares,
            prealloc: None,
            stats: Stats::default(),
            buf: Vec::with_capacity(1 << 20),
            unsynced: 0,
            unsynced_since: None,
            inflight: 0,
            lock: Some(lock),
            slack: Default::default(),
            sealer: None,
        };

        let unsynced = (log.cfg.flush_delay_ms > 0).then(|| Log::unsynced_bound(&log.cfg));
        // Sealed segments: load their indexes (or rebuild them).
        let mut segs: Vec<Arc<Seg>> = vec![];
        let first_lsn = manifest.first_lsn;
        let listed = std::mem::take(&mut manifest.segs);
        let mut kept = vec![];
        let progress = log.cfg.progress.clone();
        progress.done.store(0, Ordering::Relaxed);
        progress.total.store(listed.len() as u64, Ordering::Relaxed);
        for m in &listed {
            progress.done.fetch_add(1, Ordering::Relaxed);
            let path = seg_path(&dir, m.id);
            // (a segment the manifest lists is there, the head included: retention writes the
            // manifest without it, durably, before it removes or recycles the file,
            // `begin_drop` then `DropFiles::finish`; one missing or not of its header is damage,
            // and recovery fails closed)
            let file = match OpenOptions::new().read(true).write(!m.sealed).open(&path) {
                Ok(f) => f,
                Err(e) => {
                    return Err(Error::Corrupt(format!(
                        "segment {} listed in MANIFEST: {e}",
                        m.id
                    )));
                }
            };
            let format = match read_seg_header(&file) {
                Some((id, g, b, f)) if id == m.id && g == m.generation && b == m.base_lsn => f,
                _ => {
                    return Err(Error::Corrupt(format!(
                        "segment {} header does not match MANIFEST",
                        m.id
                    )));
                }
            };
            if m.sealed {
                // (an index of version 3 is of a segment of format 2 alone, 4 of 3: another is
                // rebuilt from its segment)
                let index = fs::read(idx_path(&dir, m.id)).ok().and_then(|b| {
                    let d = decode_index(&b, m.id, m.generation, m.base_lsn)?;
                    let entry = idx_entry_of(&b);
                    (entry == idx_of(format).1).then_some((d, entry))
                });
                let index = index.filter(|(e, _)| m.base_lsn + e.0 as u64 == m.end_lsn);
                let seg = match index {
                    Some(((n, keys, (keys_at, keys_end)), entry)) => {
                        let file2 = File::open(idx_path(&dir, m.id))?;
                        Seg::of(
                            format,
                            m.id,
                            m.generation,
                            m.base_lsn,
                            file,
                            Some(DiskIdx {
                                file: file2,
                                entry,
                                n,
                                keys_at,
                                keys_end,
                                keys,
                            }),
                        )
                    }
                    None => {
                        let of = (m.generation, format);
                        let s = scan(&file, of, m.base_lsn, Some(m.end_offset), None)?;
                        log.stats.index_rebuilds += 1;
                        log.stats.recovery_scanned_bytes += s.scanned;
                        if s.damaged {
                            return Err(Error::Corrupt(format!(
                                "sealed segment {} is damaged",
                                m.id
                            )));
                        }
                        if m.base_lsn + s.entries.len() as u64 != m.end_lsn {
                            return Err(Error::Corrupt(format!(
                                "sealed segment {} disagrees with MANIFEST",
                                m.id
                            )));
                        }
                        let seg = Seg::of(format, m.id, m.generation, m.base_lsn, file, None);
                        *seg.entries.write().unwrap() = s.entries;
                        seal_now(&dir, &seg)?;
                        seg
                    }
                };
                segs.push(Arc::new(seg));
                kept.push(m.clone());
            } else {
                segs.push(Arc::new(Seg::of(
                    format,
                    m.id,
                    m.generation,
                    m.base_lsn,
                    file,
                    None,
                )));
                kept.push(m.clone());
            }
        }
        manifest.segs = kept;
        manifest.first_lsn = first_lsn;
        log.shared.first_lsn.store(first_lsn, Ordering::Release);

        // The active segment (if any), then any successors the manifest missed.
        let mut next_lsn = segs.last().map_or(first_lsn, |s| {
            if manifest.segs.last().unwrap().sealed {
                s.end_lsn()
            } else {
                s.base_lsn
            }
        });
        let mut active: Option<(Arc<Seg>, Scan)> = None;
        if let Some(last) = manifest.segs.last()
            && !last.sealed
        {
            let seg = segs.pop().unwrap();
            let s = scan(
                &seg.file,
                (seg.generation, seg.format),
                seg.base_lsn,
                None,
                unsynced,
            )?;
            log.stats.recovery_scanned_bytes += s.scanned;
            next_lsn = seg.base_lsn + s.entries.len() as u64;
            active = Some((seg, s));
        }
        loop {
            let id = manifest.next_segment_id;
            let path = seg_path(&dir, id);
            if fs::metadata(&path).is_err() {
                break;
            }
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            match read_seg_header(&file) {
                Some((hid, g, b, format))
                    if hid == id
                        && b == next_lsn
                        && g >= manifest.next_generation.saturating_sub(1) =>
                {
                    let s = scan(&file, (g, format), b, None, unsynced)?;
                    log.stats.recovery_scanned_bytes += s.scanned;
                    if let Some((prev, ps)) = active.take() {
                        // Lost records would make the successor's base LSN mismatch (refused
                        // below); bytes past the last record of a full segment hold nothing.
                        // seal the previous active segment
                        *prev.entries.write().unwrap() = ps.entries;
                        let mf = manifest.segs.last_mut().unwrap();
                        mf.sealed = true;
                        mf.end_offset = ps.end;
                        mf.end_lsn = prev.end_lsn();
                        mf.max_time = ps.max_time;
                        seal_now(&dir, &prev)?;
                        segs.push(prev);
                    }
                    manifest.segs.push(MfSeg {
                        id,
                        generation: g,
                        base_lsn: b,
                        ..Default::default()
                    });
                    manifest.next_segment_id = id + 1;
                    manifest.next_generation = manifest.next_generation.max(g + 1);
                    next_lsn = b + s.entries.len() as u64;
                    let seg = Arc::new(Seg::of(format, id, g, b, file, None));
                    active = Some((seg, s));
                    log.write_manifest(&mut manifest)?;
                }
                Some((hid, g, b, _)) if hid == id => {
                    // A durable successor that does not continue the log: something before it
                    // is damaged or missing. Recycling it would discard acknowledged records.
                    return Err(Error::Corrupt(format!(
                        "segment {id} (generation {g}) starts at lsn {b} but the log before it ends at lsn {next_lsn}"
                    )));
                }
                _ => {
                    // a roll that crashed before its header was durable: return the file to the pool
                    drop(file);
                    log.drop_files(vec![id], true).finish()?;
                    break;
                }
            }
        }
        // a sealed tail with no active segment is fine: the next append rolls
        if let Some((seg, s)) = active {
            // zero the torn group's leftovers so a shorter write can never be followed by them
            let zeros = vec![0u8; s.dirty_end.saturating_sub(s.end) as usize];
            if !zeros.is_empty() {
                seg.file.write_all_at(&zeros, s.end)?;
            }
            // and what the scan kept made durable before anything counts on it: a killed
            // process's unsynced tail is still in the page cache, read as if on disk, and a
            // node's checkpoint covers it from its start (SegmentLog's `sync_on_open`,
            // `SyncedOnDisk`; the Jepsen run of 2026-12-11)
            seg.file.sync_data()?;
            *seg.entries.write().unwrap() = s.entries;
            let file = seg.file.try_clone()?;
            let capacity = file.metadata()?.len();
            // (an empty segment of an older format is of this one from here, in place: sealed
            // empty, it would hold no time of its own, which retention takes for the oldest,
            // an earlier change. Its header, 36 bytes in the first sector, is written whole or not)
            let old = seg.format < record::FORMAT;
            let seg = match old && seg.entries.read().unwrap().is_empty() {
                true => {
                    file.write_all_at(&seg_header(seg.id, seg.generation, seg.base_lsn), 0)?;
                    file.sync_data()?;
                    let f = file.try_clone()?;
                    Arc::new(Seg::new(seg.id, seg.generation, seg.base_lsn, f, None))
                }
                false => seg,
            };
            log.active = Some(Active {
                seg: seg.clone(),
                file,
                offset: s.end,
                capacity,
                max_time: s.max_time,
                recycled: true,
            });
            segs.push(seg);
        }
        // a sealed segment with no record (an older build rolled an empty active segment too
        // small for a group, `Log::grow_empty`): it starts where the next one does. Dropped,
        // the manifest first, then its file (one a crash leaves is swept by the next open)
        let empty: Vec<u64> = (manifest.segs.iter())
            .filter(|m| m.sealed && m.end_lsn == m.base_lsn)
            .map(|m| m.id)
            .collect();
        if !empty.is_empty() {
            manifest.segs.retain(|m| !empty.contains(&m.id));
            log.write_manifest(&mut manifest)?;
            segs.retain(|s| !empty.contains(&s.id));
            log.drop_files(empty, false).finish()?;
        }
        log.stats.segments = segs.len();
        *log.shared.segs.write().unwrap() = segs;
        log.shared.next_lsn.store(next_lsn, Ordering::Release);
        log.slack = (manifest.segs.iter())
            .filter(|m| m.sealed)
            .map(|m| m.id)
            .collect();
        log.manifest = manifest;

        // Start with an active segment so no append ever waits for a spare to be zero-filled; a
        // segment of an older format takes no record of this one: the first is
        // rolled to.
        if log
            .active
            .as_ref()
            .is_none_or(|a| a.seg.format < record::FORMAT)
        {
            log.roll()?;
        }
        let sp = log.spares.clone();
        log.prealloc = Some(
            std::thread::Builder::new()
                .name("icecore-prealloc".into())
                .spawn(on_this_disk(move || sp.run()))?,
        );
        Ok(log)
    }

    pub fn reader(&self) -> Reader {
        Reader {
            shared: self.shared.clone(),
        }
    }

    pub fn next_lsn(&self) -> Lsn {
        self.shared.next_lsn.load(Ordering::Acquire)
    }

    /// The newest append time of a record in the log (0: none).
    pub fn max_time(&self) -> u64 {
        let sealed = self.manifest.segs.iter().map(|s| s.max_time);
        sealed
            .chain(self.active.as_ref().map(|a| a.max_time))
            .max()
            .unwrap_or(0)
    }

    pub fn first_lsn(&self) -> Lsn {
        self.shared.first_lsn.load(Ordering::Acquire)
    }

    /// When the deferred flush is due (`None`: nothing unsynced, every group is synced or
    /// covered by a `Flush` that is out, or the log is fenced). Past `flush_bytes` it is due at once.
    pub fn flush_due(&self) -> Option<std::time::Instant> {
        // (a fenced log flushes nothing again: the groups that never synced are not due)
        if self.is_fenced() {
            return None;
        }
        let t = self.unsynced_since?;
        if self.unsynced >= self.cfg.flush_bytes {
            return Some(t);
        }
        Some(t + std::time::Duration::from_millis(self.cfg.flush_delay_ms))
    }

    /// The most bytes a crash can leave unsynced under write caching: what an outstanding flush
    /// covers plus what was appended meanwhile stays below twice `flush_bytes` (an append past it
    /// syncs), plus the group that crossed it. Recovery bounds a lost unsynced tail by this.
    pub fn unsynced_bound(cfg: &Config) -> u64 {
        cfg.flush_bytes
            .saturating_mul(2)
            .saturating_add(MAX_GROUP as u64)
    }

    /// Fsyncs what was written since the last fsync (nothing to do: free).
    pub fn flush(&mut self) -> Result<()> {
        let Some(f) = self.begin_flush()? else {
            return Ok(());
        };
        let r = f.sync();
        self.end_flush(f, r)
    }

    /// Takes the deferred fsync out of the log: run `Flush::sync` without holding the log, then
    /// `end_flush`. Groups appended meanwhile are not covered and keep their own deadline.
    pub fn begin_flush(&mut self) -> Result<Option<Flush>> {
        self.refuse_if_failed()?;
        if self.unsynced_since.is_none() {
            return Ok(None);
        }
        let fail = self
            .cfg
            .failpoints
            .fail_data_sync_after
            .is_some_and(|n| self.stats.syncs >= n);
        let seg = self.active.as_ref().unwrap().seg.clone();
        self.inflight = self.unsynced;
        self.unsynced = 0;
        self.unsynced_since = None;
        Ok(Some(Flush {
            seg,
            fail,
            hold: self.cfg.failpoints.hold_data_sync.clone(),
            once: self.cfg.failpoints.data_sync_error_once.clone(),
        }))
    }

    /// Ends a `begin_flush`: a failed fsync is fatal, as under the lock.
    pub fn end_flush(&mut self, _flush: Flush, r: std::io::Result<()>) -> Result<()> {
        let covered = std::mem::take(&mut self.inflight);
        if let Err(e) = r {
            return self.fail(format!("deferred flush: {e}"));
        }
        self.stats.syncs += 1;
        self.stats.synced_bytes += covered;
        match &self.failed {
            Some(f) => Err(Error::Fatal(f.clone())),
            None => Ok(()),
        }
    }

    fn sync_active(&mut self) -> std::io::Result<()> {
        if let Some(n) = self.cfg.failpoints.fail_data_sync_after
            && self.stats.syncs >= n
        {
            return Err(std::io::Error::other("failpoint: data sync"));
        }
        let _ = (self.cfg.failpoints.hold_data_sync.as_ref()).map(|h| h.lock());
        if let Some(a) = &self.active {
            a.seg.sync(
                || a.file.sync_data(),
                &self.cfg.failpoints.data_sync_error_once,
            )?;
        }
        self.stats.syncs += 1;
        self.stats.synced_bytes += self.unsynced + self.inflight;
        self.unsynced = 0;
        self.inflight = 0; // the whole file is synced, what an outstanding flush covers included
        self.unsynced_since = None;
        Ok(())
    }

    /// A fatal error refused all further writes; reopen to recover.
    pub fn is_fenced(&self) -> bool {
        self.failed.is_some() || self.shared.seal_failed.get().is_some()
    }

    /// Refuses a write once the log failed, or the index write a roll handed off did.
    fn refuse_if_failed(&mut self) -> Result<()> {
        if self.failed.is_none()
            && let Some(e) = self.shared.seal_failed.get()
        {
            self.failed = Some(format!("index of a sealed segment: {e}"));
        }
        // (an fsync of the active segment failed, by any handle, `Seg::sync`: nothing of it is
        // sealed or written past it, whether or not anything is unsynced now)
        if self.failed.is_none()
            && let Some(a) = &self.active
            && let Some(e) = a.seg.sync_failed.get()
        {
            self.failed = Some(format!("an fsync of the active segment failed: {e}"));
        }
        match &self.failed {
            Some(f) => Err(Error::Fatal(f.clone())),
            None => Ok(()),
        }
    }

    pub fn stats(&self) -> Stats {
        let mut s = self.stats.clone();
        s.cache_hits = self.shared.cache_hits.load(Ordering::Relaxed);
        s.spares_made = self.spares.made.load(Ordering::Relaxed);
        s.spares_paced = self.spares.paced.load(Ordering::Relaxed);
        s.spares_zeroed = self.spares.zeroed.load(Ordering::Relaxed);
        s.recycled = self.spares.recycled_count.load(Ordering::Relaxed);
        s.removes_failed = self.spares.removes_failed.load(Ordering::Relaxed);
        s.spares_ready = self.spares.pool.lock().unwrap().len();
        s.segments = self.shared.segs.read().unwrap().len();
        s.log_bytes = self
            .manifest
            .segs
            .iter()
            .filter(|m| m.sealed)
            .map(|m| m.end_offset)
            .sum::<u64>()
            + self.active.as_ref().map_or(0, |a| a.offset);
        s
    }

    fn fail<T>(&mut self, what: impl Into<String>) -> Result<T> {
        let w = what.into();
        self.failed = Some(w.clone());
        Err(Error::Fatal(w))
    }

    /// A scrub's sync of a file it cut: an error fences the log (an fsync error is fatal,
    /// wherever it happens). Fails at the named step "scrub:sync".
    fn scrub_sync(&mut self, f: &fs::File, seg: Option<&Arc<Seg>>) -> Result<()> {
        let r = match (self.cfg.failpoints.fail_at, seg) {
            (Some("scrub:sync"), _) => Err(std::io::Error::other("failpoint scrub:sync")),
            // (a segment's handle: one step against its other handles' syncs, `Seg::sync`)
            (_, Some(seg)) => seg.sync(|| f.sync_all(), &None),
            (_, None) => f.sync_all(),
        };
        match r {
            Ok(()) => Ok(()),
            Err(e) => self.fail(format!("sync during a scrub: {e}")),
        }
    }

    /// Fails at a named step; only on rolls that seal a segment, so the crash leaves data to recover.
    fn failpoint(&mut self, step: &'static str, sealing: bool) -> Result<()> {
        if sealing && self.cfg.failpoints.fail_at == Some(step) {
            return self.fail(format!("failpoint {step}"));
        }
        Ok(())
    }

    /// Whether appending `group` rolls the segment first (a roll seals and syncs the segment, and
    /// can zero-fill its successor: slow), or grows an empty one (`grow_empty`: as slow).
    pub fn rolls<P: AsRef<[u8]>>(&self, group: &[(Meta, P)]) -> bool {
        let total = group
            .iter()
            .map(|(m, p)| record::encoded_len(m.key.len(), p.as_ref().len()) as u64);
        self.must_roll(total.sum())
    }

    /// Whether appending `group` would sync synchronously (`sync_active`): when write caching
    /// is off, or when `unsynced + inflight + total` reaches twice `flush_bytes`.
    pub fn would_sync<P: AsRef<[u8]>>(&self, group: &[(Meta, P)]) -> bool {
        let total: u64 = group
            .iter()
            .map(|(m, p)| record::encoded_len(m.key.len(), p.as_ref().len()) as u64)
            .sum();
        self.cfg.flush_delay_ms == 0
            || self.unsynced + self.inflight + total >= self.cfg.flush_bytes.saturating_mul(2)
    }

    fn must_roll(&self, total: u64) -> bool {
        self.active
            .as_ref()
            .is_none_or(|a| a.offset + total > a.capacity)
    }

    /// Appends one write group. Returns the LSN of its first record after the whole group is
    /// on stable storage. On an I/O error the log becomes unusable (`Error::Fatal`).
    pub fn append(&mut self, group: &[(Meta, &[u8])]) -> Result<Lsn> {
        self.append_with(group, |p| bytes::Bytes::copy_from_slice(p))
    }

    /// Like `append`, passing caller-owned `Bytes` into the tail cache without copying.
    pub fn append_bytes(&mut self, group: &[(Meta, bytes::Bytes)]) -> Result<Lsn> {
        self.append_with(group, Clone::clone)
    }

    fn append_with<P: AsRef<[u8]>>(
        &mut self,
        group: &[(Meta, P)],
        to_bytes: impl Fn(&P) -> bytes::Bytes,
    ) -> Result<Lsn> {
        self.refuse_if_failed()?;
        if group.is_empty() {
            return Err(Error::Invalid("empty group".into()));
        }
        let mut total = 0usize;
        for (m, p) in group {
            let p = p.as_ref();
            if m.key.len() > record::MAX_KEY {
                return Err(Error::Invalid(format!(
                    "key of {} bytes exceeds {}",
                    m.key.len(),
                    record::MAX_KEY
                )));
            }
            if record::HEADER + m.key.len() + p.len() > record::MAX_RECORD {
                return Err(Error::Invalid(format!(
                    "record of {} bytes exceeds {}",
                    p.len(),
                    record::MAX_RECORD
                )));
            }
            total += record::encoded_len(m.key.len(), p.len());
        }
        let room = (self.cfg.segment_size - SEG_HEADER) as usize;
        if total > MAX_GROUP.min(room) {
            return Err(Error::Invalid(format!(
                "group of {total} bytes exceeds {}",
                MAX_GROUP.min(room)
            )));
        }
        if self.must_roll(total as u64) && !self.grow_empty()? {
            self.roll()?;
        }
        let first = self.next_lsn();
        assert!(self.failed.is_none(), "fenced log reached append write");
        let a = self.active.as_mut().unwrap();
        let group_start = a.offset;
        self.buf.clear();
        let mut new = Vec::with_capacity(group.len());
        for (i, (m, p)) in group.iter().enumerate() {
            let p = p.as_ref();
            let off = a.offset + self.buf.len() as u64;
            record::encode(
                &mut self.buf,
                a.seg.generation,
                group_start,
                first + i as u64,
                m,
                p,
            );
            new.push(IdxEntry {
                offset: off,
                len: (record::HEADER + m.key.len() + p.len()) as u32,
                meta: m.clone(),
            });
        }
        assert_eq!(
            self.buf.len(),
            total,
            "encode wrote what encoded_len counted"
        );
        let res = a.file.write_all_at(&self.buf, group_start).and_then(|_| {
            self.unsynced += self.buf.len() as u64;
            self.unsynced_since.get_or_insert_with(crate::clock::now);
            if self.cfg.flush_delay_ms == 0
                || self.unsynced + self.inflight >= self.cfg.flush_bytes.saturating_mul(2)
            {
                self.sync_active()
            } else {
                Ok(())
            }
        });
        if let Err(e) = res {
            return self.fail(format!("write/sync of group at lsn {first}: {e}"));
        }
        let a = self.active.as_mut().unwrap();
        a.offset += self.buf.len() as u64;
        for (m, _) in group {
            a.max_time = a.max_time.max(m.time_ms);
        }
        a.seg.entries.write().unwrap().extend(new);
        self.stats.bytes += self.buf.len() as u64;
        if self.cfg.tail_cache_bytes != 0 {
            let mut c = self.shared.cache.write().unwrap();
            for (i, (m, p)) in group.iter().enumerate() {
                c.push(Record {
                    lsn: first + i as u64,
                    meta: m.clone(),
                    payload: to_bytes(p),
                });
            }
        }
        self.shared
            .next_lsn
            .store(first + group.len() as u64, Ordering::Release);
        Ok(first)
    }

    fn write_manifest(&mut self, m: &mut Manifest) -> Result<()> {
        if let Err(why) = m.whole() {
            panic!("the log would write a manifest that is not whole: {why}");
        }
        m.seq += 1;
        let bytes = m.encode()?;
        let f = OpenOptions::new()
            .write(true)
            .open(self.cfg.dir.join("MANIFEST"))?;
        f.write_all_at(&bytes, (m.seq % 2) * MF_SLOT as u64)?;
        f.sync_data()?;
        Ok(())
    }

    fn take_spare(&mut self) -> Result<PathBuf> {
        let p = {
            let mut pool = self.spares.pool.lock().unwrap();
            let p = pool.pop();
            self.spares.cv.notify_all(); // under the lock, so the preallocator cannot miss it
            p
        };
        Ok(match p {
            Some(p) => {
                self.stats.spare_hits += 1;
                p
            }
            None => {
                self.stats.roll_stalls += 1;
                self.spares.make(false)?
            }
        })
    }

    /// Grows an empty active segment smaller than `segment_size` (its file of a smaller size
    /// before a restart, or a spare of it) to that size in place (true: it did), for a group
    /// it cannot hold: a roll would seal it with no record, where the next segment starts, and
    /// a lookup by base would read it for that one. Its space reserved by `fallocate` where a
    /// spare's would be, else the file only set longer. Limitation: no zeros, so the first
    /// fsyncs over the grown part cost what a spare's zeros would have saved; once, after a
    /// larger `segment_size`.
    fn grow_empty(&mut self) -> Result<bool> {
        // (smaller than `segment_size`: the group, which fits a segment's room, does not fit it)
        let size = self.cfg.segment_size;
        let Some(a) = (self.active.as_mut()).filter(|a| a.offset == SEG_HEADER) else {
            return Ok(false);
        };
        let reserve = self.spares.fallocate || self.spares.roll_reserves;
        let r = (|| {
            if !(reserve
                && self
                    .spares
                    .reserve(&a.file, a.capacity, size - a.capacity)?)
            {
                a.file.set_len(size)?;
            }
            a.file.sync_all()
        })();
        if let Err(e) = r {
            return self.fail(format!("growing the empty active segment: {e}"));
        }
        a.capacity = size;
        Ok(true)
    }

    /// Seals the active segment (if any) and starts a new one from a spare.
    /// The bytes of records in the active segment.
    pub fn active_bytes(&self) -> u64 {
        (self.active.as_ref()).map_or(0, |a| a.offset - SEG_HEADER)
    }

    /// Whether a roll now would find its segment ready: a spare is in the pool, or the log
    /// keeps none (every roll then makes its own). False: a roll would zero-fill a segment on
    /// the caller's thread, which a caller that need not roll (an early seal) waits out.
    pub fn spare_ready(&self) -> bool {
        self.spares.target == 0 || !self.spares.pool.lock().unwrap().is_empty()
    }

    /// Seals the active segment now, though it is not full, if it holds a record (true: it
    /// did), and cuts its file to what it holds, so that sealing early costs no disk. The
    /// owner seals early to let the segment's batches leave RAM (docs/MEMORY.md, finding 5).
    /// A cut file is not recycled as a spare (`recycle_file` takes whole ones only).
    pub fn seal_active(&mut self) -> Result<bool> {
        self.refuse_if_failed()?;
        let Some((file, end)) = (self.active.as_ref())
            .filter(|a| a.offset > SEG_HEADER)
            .map(|a| (a.file.try_clone(), a.offset))
        else {
            return Ok(false);
        };
        self.roll()?;
        // (after the roll, and as well as it can: a crash before this, or a cut that fails,
        // leaves the file whole, a sealed segment like any other)
        let _ = file.and_then(|f| f.set_len(end));
        Ok(true)
    }

    /// Waits until the index of every sealed segment is written (a roll writes the last one's
    /// after it returns): for tests that need the index files on disk now.
    #[doc(hidden)]
    pub fn wait_index(&mut self) -> Result<()> {
        self.join_sealer()
    }

    /// Waits for the index write a roll handed off (at most one is out; a disk that hangs
    /// holds the caller, `close` and `Drop` included). One that failed fences the log.
    fn join_sealer(&mut self) -> Result<()> {
        if let Some((t, hurry)) = self.sealer.take() {
            // (no wait for the index's pace: `write_index`)
            hurry.store(true, Ordering::Release);
            t.thread().unpark();
            let _ = t.join(); // (it catches its own panic)
        }
        self.refuse_if_failed()
    }

    fn roll(&mut self) -> Result<()> {
        self.join_sealer()?;
        let dir = self.cfg.dir.clone();
        let id = self.manifest.next_segment_id;
        let generation = self.manifest.next_generation;
        let base = self.next_lsn();
        let sealing = self.active.is_some();
        // a sealed segment is never written again: its unsynced tail is synced now or never (a
        // `Flush` that is out may not have run yet)
        if (self.unsynced_since.is_some() || self.inflight > 0)
            && let Err(e) = self.sync_active()
        {
            return self.fail(format!("sync of the segment being sealed: {e}"));
        }
        let res: Result<()> = (|| {
            let spare = self.take_spare()?;
            let recycled = self.spares.recycled.lock().unwrap().remove(&spare);
            let path = seg_path(&dir, id);
            fs::rename(&spare, &path)?;
            sync_dir(&dir)?;
            self.failpoint("roll:after_spare_rename", sealing)?;
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            file.write_all_at(&seg_header(id, generation, base), 0)?;
            file.sync_data()?;
            self.failpoint("roll:after_header", sealing)?;

            let mut m = self.manifest.clone();
            if let Some(a) = &self.active {
                let last = m.segs.last_mut().unwrap();
                last.sealed = true;
                last.end_offset = a.offset;
                last.end_lsn = base;
                last.max_time = a.max_time;
            }
            m.segs.push(MfSeg {
                id,
                generation,
                base_lsn: base,
                ..Default::default()
            });
            m.next_segment_id = id + 1;
            m.next_generation = generation + 1;
            self.write_manifest(&mut m)?;
            self.manifest = m;
            self.failpoint("roll:after_manifest", sealing)?;

            let seg = Arc::new(Seg::new(id, generation, base, file.try_clone()?, None));
            let capacity = file.metadata()?.len();
            if let Some(a) = &self.active {
                a.seg.sealed.store(true, Ordering::Release);
            }
            let prev = self.active.replace(Active {
                seg: seg.clone(),
                file,
                offset: SEG_HEADER,
                capacity,
                max_time: 0,
                recycled,
            });
            self.shared.segs.write().unwrap().push(seg);
            if let Some(p) = prev {
                // what a recycled file held past the records is no longer on the disk: the
                // file cut there and grown again (its tail reads as zeros, and it is still
                // whole, to be recycled again)
                if p.recycled {
                    p.file.set_len(p.offset)?;
                    p.file.set_len(p.capacity)?;
                    // (a deferred flush of it may still be out: one step against it)
                    p.seg.sync(|| p.file.sync_all(), &None)?;
                }
                // the index is written after the roll returns, appends going on meanwhile
                // (SegmentRoll's steps 6 to 9): until it is, the segment is read from RAM,
                // and a crash leaves no index or a partial one, which the open rebuilds
                let (dir, fp) = (dir.clone(), self.cfg.failpoints.clone());
                let (shared, rate) = (self.shared.clone(), self.cfg.prealloc_bytes_per_s);
                let hurry = Arc::new(AtomicBool::new(false));
                let h = hurry.clone();
                let t = std::thread::Builder::new().name("icecore-seal".into());
                let t = t.spawn(on_this_disk(move || {
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        seal(&dir, &p.seg, &fp, rate, &h)
                    }));
                    let panicked = || Some("the index write panicked".to_string());
                    let failed = r.map_or_else(|_| panicked(), |r| r.err().map(|e| e.to_string()));
                    if let Some(e) = failed {
                        let _ = shared.seal_failed.set(e);
                    }
                    let _g = shared.indexed.0.lock().unwrap();
                    shared.indexed.1.notify_all();
                }))?;
                self.sealer = Some((t, hurry));
                // (the simulation's disk steps only with the host: the seal is done here)
                #[cfg(feature = "sim")]
                self.join_sealer()?;
            }
            self.failpoint("roll:after_switch", sealing)?;
            Ok(())
        })();
        match res {
            Ok(()) => Ok(()),
            Err(Error::Fatal(e)) => Err(Error::Fatal(e)),
            Err(e) => self.fail(format!("segment roll: {e}")),
        }
    }

    /// Drops the oldest sealed segments while the log holds more than `max_bytes` (total of
    /// segment bytes written), or while a segment's newest record is older than
    /// `min_time_ms`. The active segment is never dropped. Returns the new first LSN.
    pub fn retain(&mut self, max_bytes: Option<u64>, min_time_ms: Option<u64>) -> Result<Lsn> {
        self.refuse_if_failed()?;
        let (segs, _) = self.segments();
        match self.retirable(max_bytes, min_time_ms) {
            0 => Ok(self.first_lsn()),
            n => self.drop_until(segs[n - 1].end),
        }
    }

    /// The sealed segments, oldest first, and the log's bytes now.
    pub fn segments(&self) -> (Vec<Sealed>, u64) {
        let segs = self.manifest.segs.iter().filter(|s| s.sealed);
        let v = segs
            .map(|s| Sealed {
                base: s.base_lsn,
                end: s.end_lsn,
                bytes: s.end_offset,
                max_time: s.max_time,
            })
            .collect();
        (v, self.stats().log_bytes)
    }

    /// How many of the oldest sealed segments `retain` drops.
    pub fn retirable(&self, max_bytes: Option<u64>, min_time_ms: Option<u64>) -> usize {
        let (segs, mut left) = self.segments();
        let mut n = 0;
        for s in segs {
            let by_size = max_bytes.is_some_and(|m| left > m);
            let by_age = min_time_ms.is_some_and(|t| s.max_time < t);
            if !(by_size || by_age) {
                break;
            }
            left -= s.bytes;
            n += 1;
        }
        n
    }

    /// Makes everything written durable (write caching: a copy forward of what the dropped
    /// segments hold may be unsynced), then drops the sealed segments that end at or below
    /// `end`, oldest first (never the active one). Returns the new first LSN.
    pub fn drop_until(&mut self, end: Lsn) -> Result<Lsn> {
        self.drop_until_with(end, true)
    }

    /// `drop_until`, and with `recycle` false no dropped file becomes a spare: a spare keeps
    /// the bytes it held until a roll writes over them, and what a delete dooms must leave the
    /// disk (the owner's deletion bound).
    pub fn drop_until_with(&mut self, end: Lsn, recycle: bool) -> Result<Lsn> {
        let (floor, files) = self.begin_drop(end, recycle)?;
        files.finish()?;
        Ok(floor)
    }

    fn drop_files(&self, ids: Vec<u64>, recycle: bool) -> DropFiles {
        DropFiles {
            dir: self.cfg.dir.clone(),
            ids,
            recycle,
            segment_size: self.cfg.segment_size,
            max_pool: self.cfg.spares.max(1) * 2,
            spares: self.spares.clone(),
        }
    }

    /// The durable part of `drop_until_with`: flushes, joins any sealer, writes the manifest
    /// without the dropped segments, and returns the new floor plus a `DropFiles` handle whose
    /// `finish` removes or recycles the files off the log's lock (a crash before `finish`
    /// sweeps any segment below the manifest's first on the next open).
    pub fn begin_drop(&mut self, end: Lsn, recycle: bool) -> Result<(Lsn, DropFiles)> {
        self.flush()?; // a fenced log refuses
        let drop_n = self
            .manifest
            .segs
            .iter()
            .take_while(|s| s.sealed && s.end_lsn <= end)
            .count();
        if drop_n == 0 {
            return Ok((self.first_lsn(), self.drop_files(vec![], recycle)));
        }
        // (the segment whose index is out may be one of them)
        self.join_sealer()?;
        self.failpoint("retain:before_manifest", true)?;
        let mut m = self.manifest.clone();
        let dropped: Vec<MfSeg> = m.segs.drain(..drop_n).collect();
        m.first_lsn = m.segs.first().map_or(self.next_lsn(), |s| s.base_lsn);
        if let Err(e) = self.write_manifest(&mut m) {
            return self.fail(format!("manifest write during retention: {e}"));
        }
        // (TigerStyle R1: what retention guarantees, asserted. The floor never goes back nor
        // past the log's end, and the readers' segments lose exactly the manifest's dropped)
        let (old, floor) = (self.first_lsn(), m.first_lsn);
        assert!(
            old <= floor && floor <= self.next_lsn(),
            "retention moved the floor from {old} to {floor}"
        );
        self.manifest = m;
        self.shared.first_lsn.store(floor, Ordering::Release);
        let mut segs = self.shared.segs.write().unwrap();
        segs.drain(..drop_n);
        assert!(
            segs.iter()
                .map(|g| g.id)
                .eq(self.manifest.segs.iter().map(|s| s.id)),
            "the readers' segments are not the manifest's after retention"
        );
        drop(segs);
        self.failpoint("retain:after_manifest", true)?;
        Ok((
            floor,
            self.drop_files(dropped.into_iter().map(|s| s.id).collect(), recycle),
        ))
    }

    /// Scrubs what the files of the log hold past their records, for the owner's deletion
    /// bound: each spare that was a segment, the active segment's tail if its file was one,
    /// and each sealed segment's slack that the open found (`slack`), is cut and grown again (it reads as zeros, and is a spare or a segment as
    /// before: nothing is zero-filled, and no roll waits). With `seal`, the active segment is
    /// then sealed, if it holds a record and a spare is ready.
    pub fn scrub(&mut self, seal: bool) -> Result<()> {
        self.refuse_if_failed()?;
        let pool = self.spares.pool.lock().unwrap().clone();
        for p in pool {
            if !self.spares.recycled.lock().unwrap().contains(&p) {
                continue;
            }
            let f = OpenOptions::new().write(true).open(&p)?;
            f.set_len(0)?;
            f.set_len(self.cfg.segment_size)?;
            self.scrub_sync(&f, None)?;
            self.spares.recycled.lock().unwrap().remove(&p);
        }
        if let Some(a) = self.active.as_ref().filter(|a| a.recycled) {
            a.file.set_len(a.offset)?;
            a.file.set_len(a.capacity)?;
            // (a deferred flush may be out: one step against it, `Seg::sync`)
            let (f, seg) = (a.file.try_clone()?, a.seg.clone());
            self.scrub_sync(&f, Some(&seg))?;
            self.active.as_mut().unwrap().recycled = false;
        }
        // (a sealed segment's slack: its file past its records)
        let ends: HashMap<u64, u64> = (self.manifest.segs.iter())
            .filter(|m| m.sealed)
            .map(|m| (m.id, m.end_offset))
            .collect();
        let slack: Vec<u64> = std::mem::take(&mut self.slack).into_iter().collect();
        for (i, &id) in slack.iter().enumerate() {
            let Some(&end) = ends.get(&id) else {
                continue; // dropped since
            };
            let f = OpenOptions::new()
                .write(true)
                .open(seg_path(&self.cfg.dir, id));
            let res = f.and_then(|f| {
                let len = f.metadata()?.len();
                if len > end {
                    f.set_len(end)?;
                    f.set_len(len)?;
                }
                Ok(f)
            });
            match res {
                Ok(f) => self.scrub_sync(&f, None)?,
                Err(e) => {
                    self.slack.extend(&slack[i..]);
                    return Err(e.into());
                }
            }
        }
        if seal && self.spare_ready() {
            self.seal_active()?;
        }
        Ok(())
    }
}

impl Log {
    /// Closes the log while handles to it may live on (a node shutting down whose tasks still
    /// hold it): its preallocator stops, every later write fails, and the directory's lock is
    /// let go, so the next open of the directory goes ahead. What was synced stays; reads of
    /// it go on.
    pub fn close(&mut self) {
        let _ = self.join_sealer();
        self.stop_prealloc();
        self.failed
            .get_or_insert_with(|| "the log is closed".into());
        self.lock = None;
    }

    fn stop_prealloc(&mut self) {
        {
            // under the pool lock: the preallocator checks `stop` under it before waiting
            let _g = self.spares.pool.lock().unwrap();
            self.spares.stop.store(true, Ordering::Release);
            self.spares.cv.notify_all();
        }
        if let Some(t) = self.prealloc.take() {
            let _ = t.join();
        }
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        let _ = self.join_sealer();
        self.stop_prealloc();
    }
}

/// Scans a segment's records. For a sealed segment `end` bounds the scan and any invalid
/// record before it is damage. For the active segment the scan stops at the first invalid
/// record and decides between a torn tail (truncate) and interior damage (error).
///
/// `unsynced`: with write caching, at most this many bytes at the end can have been unsynced at
/// a crash (`Log::unsynced_bound`), and the kernel writes them back in any order. Damage
/// followed only by records within that bound is that tail, partly lost: it is dropped as a
/// whole (none of it was acknowledged on this node's fsync). Found by crates/models/src/storage.rs.
fn scan(
    file: &File,
    (generation, format): (u64, u8),
    base_lsn: Lsn,
    end: Option<u64>,
    unsynced: Option<u64>,
) -> Result<Scan> {
    let len = file.metadata()?.len();
    let limit = end.unwrap_or(len).min(len);
    let mut s = Scan {
        entries: vec![],
        end: SEG_HEADER,
        max_time: 0,
        damaged: false,
        dirty_end: 0,
        scanned: 0,
    };
    let mut w = Window {
        file,
        len,
        buf: vec![],
        start: SEG_HEADER,
        scanned: 0,
    };
    let mut off = SEG_HEADER;
    let mut group = SEG_HEADER;
    let mut stopped_on_written = false;
    while off < limit {
        let rel = w.cover_ahead(off, limit)?;
        match decode_in(&w.buf, rel, generation, format) {
            Decoded::Record {
                header, key, next, ..
            } => {
                let lsn_ok = header.lsn == base_lsn + s.entries.len() as u64;
                let group_ok = header.group_start == off || header.group_start == group;
                if !lsn_ok || !group_ok {
                    stopped_on_written = true;
                    break;
                }
                group = header.group_start;
                s.entries.push(IdxEntry {
                    offset: off,
                    len: header.len,
                    meta: meta_of(&header, key),
                });
                s.max_time = s.max_time.max(header.time_ms);
                off += (next - rel) as u64;
                s.end = off;
            }
            // Short: the record runs past the end of the file
            Decoded::Short => break,
            Decoded::Invalid => {
                stopped_on_written = w.written_at(rel, (generation, record::magic_of(format)));
                break;
            }
        }
    }
    s.scanned = w.scanned;
    if let Some(e) = end {
        // sealed: the scan must reach the recorded end exactly
        s.damaged = s.end != e;
        return Ok(s);
    }
    if s.end >= limit {
        return Ok(s);
    }
    // The active segment stopped at x. Look for a later valid record of this generation within
    // the window a torn group can span: one of a later group means interior damage; ones of the
    // torn group itself mean the group reached disk in part.
    let x = s.end;
    // (with write caching, past the unsynced bound too, and a record: whatever is written past
    // it decides between a lost tail and damage, and the bound can pass the window)
    let reach = unsynced.map_or(SEARCH_WINDOW, |u| {
        SEARCH_WINDOW.max(u.saturating_add(record::MAX_RECORD as u64))
    });
    let window_end = x.saturating_add(reach).min(len);
    let mut later = None;
    let mut torn: Option<u64> = None;
    // a record of this generation was written at x but fails validation: damage, not a clean end
    let mut dirty = x + u64::from(stopped_on_written);
    let mut pos = x + 8;
    let magic = record::magic_of(format);
    while pos < window_end {
        let rel = w.cover_ahead(pos, window_end)?;
        if w.written_at(rel, (generation, magic)) {
            // zeroing a record's header is enough to make it unreadable for good
            dirty = dirty.max(pos + record::HEADER as u64);
            if let Decoded::Record { header, next, .. } = decode_in(&w.buf, rel, generation, format)
            {
                if header.group_start > x {
                    later = Some(header.group_start);
                    break;
                }
                torn = Some(torn.map_or(header.group_start, |t| t.min(header.group_start)));
                pos += (next - rel) as u64;
                continue;
            }
        }
        pos += 8;
    }
    // With write caching, a later group may be part of the unsynced tail: everything written
    // past x must then lie within the bound. `dirty` ends at or before the end of the furthest
    // record (a record is at least its header).
    let lost_tail = match (later, unsynced) {
        (Some(_), Some(u)) => {
            dirty = dirty.max(written_end(&mut w, pos, window_end, (generation, format))?);
            dirty <= x.saturating_add(u)
        }
        _ => false,
    };
    s.scanned = w.scanned;
    if let Some(g) = later.filter(|_| !lost_tail) {
        return Err(Error::Corrupt(format!(
            "damage at offset {x} of the active segment is followed by a later group at offset {g}"
        )));
    }
    match torn.or(later.map(|_| x)) {
        Some(g) => {
            // drop the whole torn group (it was never acknowledged), and with write caching
            // the unsynced groups after it
            s.entries
                .truncate(s.entries.iter().take_while(|e| e.offset < g).count());
            s.end = g;
            s.max_time = s.entries.iter().map(|e| e.meta.time_ms).max().unwrap_or(0);
            s.damaged = true;
        }
        // nothing valid follows: a clean end, or a torn tail whose valid prefix is kept
        None => s.damaged = dirty > x,
    }
    if s.damaged {
        // zero at least one record header past the end, so a torn group's remains are gone
        s.dirty_end = dirty.max(x + record::HEADER as u64).min(len);
    }
    Ok(s)
}

/// The end of the header of the last record of this generation written in `[pos, end)`
/// (`pos` if none), skipping over the records that decode.
fn written_end(
    w: &mut Window<'_>,
    mut pos: u64,
    end: u64,
    (generation, format): (u64, u8),
) -> Result<u64> {
    let mut last = pos;
    let magic = record::magic_of(format);
    while pos < end {
        let rel = w.cover_ahead(pos, end)?;
        if w.written_at(rel, (generation, magic)) {
            last = pos + record::HEADER as u64;
            if let Decoded::Record { next, .. } = decode_in(&w.buf, rel, generation, format) {
                pos += (next - rel) as u64;
                continue;
            }
        }
        pos += 8;
    }
    Ok(last)
}

/// How far past a torn write recovery looks for later records: a torn group spans at most
/// MAX_GROUP bytes, so a later group must start within this window.
const SEARCH_WINDOW: u64 = (2 * MAX_GROUP + record::MAX_RECORD) as u64;

/// A buffered view of a file region for scanning, read ahead in large chunks.
struct Window<'a> {
    file: &'a File,
    len: u64,
    buf: Vec<u8>,
    start: u64,
    scanned: u64,
}

impl Window<'_> {
    /// Makes the buffer hold `[from, to)` (reading ahead by at least 8 MiB, within the file)
    /// and returns `from`'s offset in it.
    fn cover(&mut self, from: u64, to: u64) -> Result<usize> {
        const CHUNK: u64 = 8 << 20;
        let end = self.start + self.buf.len() as u64;
        if from < self.start || from > end {
            self.buf.clear();
            self.start = from;
        } else if to > end && from - self.start >= CHUNK {
            // drop what was consumed only once it is large, so the shift is amortized
            self.buf.drain(..(from - self.start) as usize);
            self.start = from;
        }
        let have = self.start + self.buf.len() as u64;
        if to > have {
            let upto = to.max(have + CHUNK).min(self.len).max(to);
            let at = self.buf.len();
            self.buf.resize(at + (upto - have) as usize, 0);
            self.file.read_exact_at(&mut self.buf[at..], have)?;
            self.scanned += upto - have;
        }
        Ok((from - self.start) as usize)
    }

    /// Covers `[from, min(from + one maximal record, limit))`: enough to decode any record there.
    fn cover_ahead(&mut self, from: u64, limit: u64) -> Result<usize> {
        const MAX_SCAN: u64 = (record::MAX_RECORD + record::HEADER) as u64;
        self.cover(from, from.saturating_add(MAX_SCAN).min(limit))
    }

    /// Bytes at `rel` start with a record header of this generation, in the segment's format
    /// (its magic: an active segment of an older format holds that format's records):
    /// something was written there.
    /// (`magic`: `record::magic_of` the segment's format, taken once before a loop over the
    /// zeroed tail recovery walks 8 bytes at a time: the bench gate's `recover`.)
    fn written_at(&self, rel: usize, (generation, magic): (u64, u32)) -> bool {
        let b = &self.buf[rel..];
        b.len() >= 24 && u32_at(b, 0) == magic && u64_at(b, 16) == generation
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(lsn: Lsn, n: usize) -> Record {
        Record {
            lsn,
            meta: Meta::default(),
            payload: vec![0u8; n].into(),
        }
    }

    #[test]
    fn tail_cache_evicts_oldest_beyond_its_byte_budget() {
        let mut c = TailCache {
            cap: 80,
            ..Default::default()
        };
        c.push(rec(1, 40));
        c.push(rec(2, 40));
        assert_eq!(
            (c.recs.len(), c.bytes),
            (2, 80),
            "exactly at the budget: nothing evicted"
        );
        c.push(rec(3, 40));
        assert_eq!((c.recs.len(), c.bytes), (2, 80));
        assert!(c.get(1).is_none());
        assert_eq!(
            c.get(2).unwrap().lsn,
            2,
            "the oldest cached record is a hit"
        );
        assert_eq!(c.get(3).unwrap().lsn, 3);
        assert!(c.get(4).is_none());
    }

    fn mf(n: usize) -> Manifest {
        Manifest {
            seq: 9,
            next_generation: 5,
            next_segment_id: 7,
            first_lsn: 100,
            segs: (0..n as u64)
                .map(|i| MfSeg {
                    id: i,
                    generation: i + 1,
                    base_lsn: 100 + i * 10,
                    sealed: i + 1 < n as u64,
                    end_offset: 4096 + i,
                    end_lsn: 110 + i * 10,
                    max_time: i,
                })
                .collect(),
        }
    }

    #[test]
    fn manifest_roundtrip_and_bounds() {
        let m = mf(3);
        let b = m.encode().unwrap();
        assert_eq!(b.len(), MF_SLOT);
        assert_eq!(Manifest::decode(&b).unwrap(), m);
        // the slot's capacity: the largest manifest that fits encodes, one more segment does not
        let fits = (MF_SLOT - 24 - 28) / 49;
        assert!(mf(fits).encode().is_ok());
        assert!(matches!(mf(fits + 1).encode(), Err(Error::Invalid(_))));
        // too short, a length past the end, or a segment list cut short: rejected
        assert!(Manifest::decode(&b[..23]).is_none());
        assert!(Manifest::decode(&b[..24]).is_none());
        let mut long = b.clone();
        long[16..20].copy_from_slice(&((MF_SLOT - 23) as u32).to_le_bytes());
        assert!(Manifest::decode(&long).is_none());
        // a wrong magic or version is refused even under a valid checksum
        for (at, bad) in [(0, 0xdead_beef_u32), (4, 9)] {
            let mut v = b.clone();
            v[at..at + 4].copy_from_slice(&bad.to_le_bytes());
            let len = u32_at(&v, 16) as usize;
            let c = crc32c::crc32c_append(crc32c::crc32c(&v[..20]), &v[24..24 + len]);
            v[20..24].copy_from_slice(&c.to_le_bytes());
            assert!(Manifest::decode(&v).is_none(), "field at {at}");
        }
    }

    #[test]
    fn a_manifest_body_too_short_for_its_fields_is_refused_not_a_panic() {
        // Why: a slot is refused unless it decodes; a body shorter than its fixed fields under a
        // valid checksum (a torn or foreign write that happens to check) must read as invalid,
        // so the other slot is used. Found by the Kani proof `manifest_decode_never_panics`.
        for n in 0..28usize {
            let mut b = Vec::new();
            b.extend_from_slice(&MF_MAGIC.to_le_bytes());
            b.extend_from_slice(&MF_VERSION.to_le_bytes());
            b.extend_from_slice(&1u64.to_le_bytes());
            b.extend_from_slice(&(n as u32).to_le_bytes());
            let body = vec![0u8; n];
            let c = crc32c::crc32c_append(crc32c::crc32c(&b), &body);
            b.extend_from_slice(&c.to_le_bytes());
            b.extend_from_slice(&body);
            assert!(Manifest::decode(&b).is_none(), "body of {n} bytes");
        }
        // exactly the fixed fields: a manifest of no segments (a fresh log's first slots)
        assert_eq!(Manifest::decode(&mf(0).encode().unwrap()), Some(mf(0)));
    }

    fn header_with(magic: u32, version: u32, id: u64, generation: u64, base: Lsn) -> Vec<u8> {
        let mut b = vec![];
        b.extend_from_slice(&magic.to_le_bytes());
        b.extend_from_slice(&version.to_le_bytes());
        for v in [id, generation, base] {
            b.extend_from_slice(&v.to_le_bytes());
        }
        let c = crc32c::crc32c(&b);
        b.extend_from_slice(&c.to_le_bytes());
        b.resize(SEG_HEADER as usize, 0);
        b
    }

    #[test]
    fn segment_headers_need_magic_version_and_checksum() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("h");
        let check = |b: &[u8]| {
            std::fs::write(&p, b).unwrap();
            read_seg_header(&File::open(&p).unwrap())
        };
        assert_eq!(check(&seg_header(3, 4, 5)), Some((3, 4, 5, 3)));
        assert_eq!(
            check(&header_with(SEG_MAGIC, SEG_VERSION, 3, 4, 5)),
            Some((3, 4, 5, 3))
        );
        // (format 2, before the 64-bit tag, still reads: an earlier change; format 1, before the accept
        // time, an earlier change, no more: the open refuses it by name, `props_older_format`)
        assert_eq!(check(&header_with(SEG_MAGIC, 1, 3, 4, 5)), None);
        assert_eq!(
            check(&header_with(SEG_MAGIC, 2, 3, 4, 5)),
            Some((3, 4, 5, 2))
        );
        // each check on its own, with a valid checksum
        assert_eq!(
            check(&header_with(SEG_MAGIC ^ 1, SEG_VERSION, 3, 4, 5)),
            None
        );
        assert_eq!(
            check(&header_with(SEG_MAGIC, SEG_VERSION + 1, 3, 4, 5)),
            None
        );
        let mut bad_crc = seg_header(3, 4, 5);
        bad_crc[32] ^= 1;
        assert_eq!(check(&bad_crc), None);
        assert_eq!(check(&[0u8; 10]), None);
    }

    #[test]
    fn index_files_roundtrip_and_reject_damage() {
        // Why: a sealed segment's index is read from disk, not RAM: by LSN for reads, and each
        // key's records by first_seq for lookups; a damaged or foreign file must be refused
        // (and the segment rescanned), never trusted
        let d = tempfile::tempdir().unwrap();
        let keys: [&[u8]; 3] = [b"kb", b"ka", b"kab"];
        let entries: Vec<IdxEntry> = (0..7u64)
            .map(|i| IdxEntry {
                offset: 4096 + i * 100,
                len: 90 + i as u32,
                meta: Meta {
                    key: keys[i as usize % 3].to_vec(),
                    first_seq: 10 - i, // each key's run is reordered by first_seq
                    count: 2 + i as u32,
                    tag: 7 * i,
                    time_ms: 9 + i,
                    accept_ms: 9 + i,
                },
            })
            .collect();
        let b = encode_index(3, 4, 50, &entries);
        let (n, ks, (keys_at, keys_end)) = decode_index(&b, 3, 4, 50).unwrap();
        assert_eq!(n, 7);
        let p = d.path().join("i");
        std::fs::write(&p, &b).unwrap();
        let idx = DiskIdx {
            entry: IDX_ENTRY,
            file: File::open(&p).unwrap(),
            n,
            keys_at,
            keys_end,
            keys: ks.clone(),
        };
        let names: Vec<Vec<u8>> = (0..3).map(|k| idx.key(k).unwrap()).collect();
        assert_eq!(names, [&b"ka"[..], b"kab", b"kb"], "keys in byte order");
        assert!(idx.key(3).is_err(), "past the keys");
        for (k, name) in names.iter().enumerate() {
            assert_eq!(idx.find(name).unwrap(), Some(k), "found by its bytes");
        }
        for absent in [&b""[..], b"k", b"kaa", b"kac", b"kc"] {
            assert_eq!(idx.find(absent).unwrap(), None, "{absent:?}");
        }
        let by_lsn = idx.read(0, 0, 7).unwrap();
        for ((_, a), e) in by_lsn.iter().zip(&entries) {
            assert_eq!((a.offset, a.len, &a.meta), (e.offset, e.len, &e.meta));
        }
        assert_eq!(idx.read(0, 5, 2).unwrap()[1].1.offset, entries[6].offset);
        for (k, name) in names.iter().enumerate() {
            let (start, len) = idx.run(k);
            let run = idx.read(1, start, len).unwrap();
            let rels: Vec<u32> = run.iter().map(|x| x.0).collect();
            let want: Vec<u32> = (0..7u32)
                .rev()
                .filter(|&i| keys[i as usize % 3] == name.as_slice())
                .collect();
            assert_eq!(rels, want, "key {k}: its records by first_seq");
            for (rel, e) in &run {
                let x = &entries[*rel as usize];
                assert_eq!((e.offset, e.len, &e.meta), (x.offset, x.len, &x.meta));
            }
        }
        // a read across runs gives each entry its own key
        let all = idx.read(1, 0, 7).unwrap();
        for (rel, e) in &all {
            assert_eq!(e.meta.key, entries[*rel as usize].meta.key, "record {rel}");
        }
        assert!(idx.read(0, 6, 2).is_err(), "past the section");
        // another segment's identity, any flipped byte, or a cut: rejected
        assert!(decode_index(&b, 3, 5, 50).is_none());
        assert!(decode_index(&b, 2, 4, 50).is_none());
        assert!(decode_index(&b, 3, 4, 51).is_none());
        for i in 0..b.len() {
            let mut v = b.clone();
            v[i] ^= 0x10;
            assert!(decode_index(&v, 3, 4, 50).is_none(), "flip at {i}");
        }
        for cut in [0, 10, 39, b.len() - 1] {
            assert!(decode_index(&b[..cut], 3, 4, 50).is_none(), "cut at {cut}");
        }
        // under a valid checksum: a wrong magic or version (version 1, and 2 of format 1, no more), an
        // entry or key count that lies, key runs that do not tile the section in key order
        let resealed = |at: usize, v: &[u8]| {
            let mut x = b[..b.len() - 4].to_vec();
            x[at..at + v.len()].copy_from_slice(v);
            let c = crc32c::crc32c(&x);
            x.extend_from_slice(&c.to_le_bytes());
            decode_index(&x, 3, 4, 50)
        };
        let keys_at = IDX_HEADER + 7 * 2 * IDX_ENTRY;
        for (at, v) in [
            (0, 0xdead_beef_u32),
            (4, 1),
            (32, 6),
            (32, 8),
            (36, 2),
            (36, 4),
            (keys_at, 1),     // the first run starts past 0
            (keys_at + 4, 3), // the first run is one too long
        ] {
            assert!(
                resealed(at, &v.to_le_bytes()).is_none(),
                "field at {at} = {v}"
            );
        }
        assert!(resealed(keys_at + 10, b"kc").is_none(), "keys out of order");
        let mut trailing = b[..b.len() - 4].to_vec();
        trailing.push(0);
        let c = crc32c::crc32c(&trailing);
        trailing.extend_from_slice(&c.to_le_bytes());
        assert!(
            decode_index(&trailing, 3, 4, 50).is_none(),
            "a byte after the keys"
        );
        assert!(
            resealed(keys_at, &0u32.to_le_bytes()).is_some(),
            "unchanged"
        );
    }

    #[test]
    fn a_zero_budget_cache_holds_nothing() {
        let mut c = TailCache::default();
        c.push(rec(1, 10));
        assert!(c.get(1).is_none());
    }
}

/// Bounded proofs (Kani): the decoders of the files recovery reads never panic, whatever the
/// bytes. CRC-32C is stubbed with an unconstrained value, so every checksum may or may not
/// match: the proofs cover torn or foreign writes that happen to check.
#[cfg(kani)]
mod proofs {
    use super::*;

    fn crc(_b: &[u8]) -> u32 {
        kani::any()
    }
    fn crc_append(_c: u32, _b: &[u8]) -> u32 {
        kani::any()
    }

    /// Any bytes: no panic, and a format is said newer only under the magic and past this one;
    /// a manifest slot's checksum is read only inside it.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc)]
    #[kani::stub(crc32c::crc32c_append, crc_append)]
    fn newer_never_panics() {
        let b: [u8; 29] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(v) = newer(&b[..n], SEG_MAGIC) {
            assert!(n >= 8 && u32_at(&b, 0) == SEG_MAGIC && v > SEG_VERSION);
        }
        if slot_sums(&b[..n]) {
            assert!(n >= 24 && 24 + u32_at(&b, 16) as usize <= n);
        }
    }

    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc)]
    #[kani::stub(crc32c::crc32c_append, crc_append)]
    #[kani::unwind(3)]
    fn manifest_decode_never_panics() {
        let b: [u8; 24 + 28 + 49] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let _ = Manifest::decode(&b[..n]);
    }

    /// A version-2 index file of `N` bytes, at most `k` keys declared, never panics the decoder,
    /// and an accepted one declares what it holds and its key runs cover its by-key section:
    /// what `DiskIdx::read` and `Reader::by_key` index by (key order: the unit tests).
    fn index_decodes<const N: usize>(k: u32) {
        let b: [u8; N] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        kani::assume(u32_at(&b, 36) <= k);
        if let Some((n, keys, (at, end))) =
            decode_index(&b[..len], kani::any(), kani::any(), kani::any())
        {
            assert_eq!(n, u32_at(&b, 32));
            assert_eq!(keys.len(), u32_at(&b, 36) as usize);
            assert_eq!(
                end as usize + 4,
                len,
                "the key section ends at the checksum"
            );
            assert!(at <= end);
            // the runs and the key records each start at the section's start, in order: a run
            // ends at the next one's start (the last at n), a key at the next one's record
            assert!(keys.first().is_none_or(|k| *k == (0, 0)));
            for w in keys.windows(2) {
                assert!(w[0].1 <= w[1].1 && w[0].0 + 10 <= w[1].0);
            }
            assert!(
                keys.last()
                    .is_none_or(|k| k.1 <= n && at + k.0 as u64 + 10 <= end)
            );
        }
    }

    /// No records, up to two keys of up to 2 bytes.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc)]
    #[kani::unwind(3)]
    fn index_decode_two_keys() {
        index_decodes::<{ IDX_HEADER + 2 * (10 + 2) + 4 }>(2);
    }

    /// Up to one record in both sections and one key of up to 4 bytes: its run covers it.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc)]
    #[kani::unwind(3)]
    fn index_decode_covers_records() {
        index_decodes::<{ IDX_HEADER + 2 * IDX_ENTRY + 10 + 4 + 4 }>(1);
    }
}

#[cfg(test)]
mod props_disk_idx {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        /// Why: a sealed segment's index gives every entry its own key, whichever window of
        /// either section is read: the dormant scan reads a segment's whole index at once, and
        /// its keys are read in spans of the key section (`KEY_SPAN`), not one read a key.
        #[test]
        fn a_window_of_an_index_gives_every_entry_its_own_key(
            names in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..300), 1..40),
            picks in proptest::collection::vec(any::<prop::sample::Index>(), 1..200),
            window in (any::<prop::sample::Index>(), any::<prop::sample::Index>()),
            by_key in any::<bool>(),
        ) {
            let d = tempfile::tempdir().unwrap();
            let entries: Vec<IdxEntry> = (picks.iter().enumerate())
                .map(|(i, k)| IdxEntry {
                    offset: 4096 + i as u64 * 100,
                    len: 90,
                    meta: Meta {
                        key: k.get(&names).clone(),
                        first_seq: i as u64,
                        count: 1,
                        tag: 0,
                        time_ms: 0,
                        accept_ms: 0,
                    },
                })
                .collect();
            let b = encode_index(3, 4, 50, &entries);
            let (n, keys, (keys_at, keys_end)) = decode_index(&b, 3, 4, 50).unwrap();
            let p = d.path().join("i");
            std::fs::write(&p, &b).unwrap();
            let idx = DiskIdx { file: File::open(&p).unwrap(), entry: IDX_ENTRY, n, keys_at, keys_end, keys };
            let from = window.0.index(n as usize) as u32;
            let len = window.1.index((n - from) as usize + 1) as u32;
            let got = idx.read(by_key as u64, from, len).unwrap();
            prop_assert_eq!(got.len(), len as usize);
            for (k, e) in &got {
                // by LSN: the entry is the record at its position; by key: its field says which
                let rel = if by_key { *k as usize } else { e.offset as usize / 100 - 40 };
                prop_assert_eq!(&e.meta.key, &entries[rel].meta.key);
                prop_assert_eq!(e.offset, entries[rel].offset);
            }
            // every key once, in byte order: what the entries name, without an entry each, and
            // never more than a chunk of them held at once
            let mut want: Vec<Vec<u8>> = entries.iter().map(|e| e.meta.key.clone()).collect();
            want.sort_unstable();
            want.dedup();
            for chunk in [1, 2, 3, want.len().max(1)] {
                let mut got = vec![];
                idx.each_keys(chunk, &mut |ks: &[Vec<u8>]| {
                    assert!(!ks.is_empty() && ks.len() <= chunk, "{} keys in a chunk of {chunk}", ks.len());
                    got.extend_from_slice(ks);
                })
                .unwrap();
                prop_assert_eq!(&got, &want, "chunk {}", chunk);
            }
        }
    }
}

#[cfg(test)]
mod props_coalesce {
    use super::*;

    #[test]
    fn coalesce_runs_splits_on_segment_gap_span_and_detach_boundaries() {
        assert_eq!(coalesce_runs(&[], 64, 1024), vec![]);
        // Exact max_gap (64) coalesces; 65 splits. Exact max_span (200) coalesces; 201 splits.
        let items = vec![
            (0, 0, 100),  // 0..100
            (0, 100, 36), // 100..136 (gap 0, span 136, useful 136)
            (0, 200, 0), // gap = 64 == max_gap, span = 200 == max_span -> [0..3), useful=136, 272>=200 (dense)
            (0, 200, 1), // span = 201 > max_span -> [3..4), span=1, useful=1 (dense)
            (0, 266, 10), // gap = 65 > max_gap -> [4..6), span=10, useful=20 (dense)
            (0, 266, 10), // duplicate offset -> same run [4..6)
            (1, 0, 10),  // different segment -> [6..8)
            (1, 30, 10), // gap=20 <= 64, span=40, useful=20 -> 40 == 40 (dense)
            (2, 0, 9),   // different segment -> [8..10)
            (2, 30, 10), // span=40, useful=19 -> 38 < 40 (sparse => detach=true)
        ];
        assert_eq!(
            coalesce_runs(&items, 64, 200),
            vec![
                (0, 3, 200, false),
                (3, 4, 1, false),
                (4, 6, 10, false),
                (6, 8, 40, false),
                (8, 10, 40, true),
            ]
        );
    }

    #[test]
    fn offset_len_cache_hits_races_and_decode_payload_edge_cases() {
        let d = tempfile::tempdir().unwrap();
        let mut c = Config::new(d.path());
        c.segment_size = 64 << 10;
        c.spares = 0;
        c.tail_cache_bytes = 64 << 10;
        c.flush_delay_ms = 1000;
        let mut log = Log::open(c).unwrap();
        let m = Meta {
            key: b"k".to_vec(),
            first_seq: 0,
            count: 1,
            tag: 1,
            time_ms: 1,
            accept_ms: 1,
        };
        log.append(&[(m.clone(), b"hello".as_slice())]).unwrap();
        let reader = log.reader();

        // Tail-cache hit via read_payload_many increments cache_hits by exact count.
        let before_hits = reader.shared.cache_hits.load(Ordering::Relaxed);
        let hit = reader.read_payload_many(&[0, 0]);
        assert_eq!(
            hit[0].as_ref().unwrap().as_deref(),
            Some(b"hello".as_slice())
        );
        assert_eq!(
            hit[1].as_ref().unwrap().as_deref(),
            Some(b"hello".as_slice())
        );
        assert_eq!(
            reader.shared.cache_hits.load(Ordering::Relaxed),
            before_hits + 2
        );

        // Seal and clear cache to exercise disk + race paths.
        assert!(log.seal_active().unwrap());
        log.wait_index().unwrap();
        reader.clear_cache();
        let seg = reader.shared.segs.read().unwrap()[0].clone();
        // Out-of-range rel on sealed segment returns Ok(None) for both == n and > n.
        assert_eq!(seg.offset_len(1).unwrap(), None);
        assert_eq!(seg.offset_len(2).unwrap(), None);

        // decode_payload detach=false shares backing buffer; detach=true copies out.
        let (off, len) = seg.offset_len(0).unwrap().unwrap();
        let mut raw = vec![0u8; len as usize];
        seg.file.read_exact_at(&mut raw, off).unwrap();
        let backing = bytes::Bytes::from(raw);
        let backing_range = backing.as_ptr() as usize..backing.as_ptr() as usize + backing.len();
        let sliced = reader
            .decode_payload(&seg, 0, off, &backing, 0..len as usize, false)
            .unwrap()
            .unwrap();
        assert!(backing_range.contains(&(sliced.as_ptr() as usize)));
        let detached = reader
            .decode_payload(&seg, 0, off, &backing, 0..len as usize, true)
            .unwrap()
            .unwrap();
        assert!(!backing_range.contains(&(detached.as_ptr() as usize)));
        assert_eq!(sliced, detached);
        // Valid record with mismatched LSN must be rejected as corrupt.
        assert!(
            reader
                .decode_payload(&seg, 999, off, &backing, 0..len as usize, false)
                .is_err()
        );

        // Race 1: next_lsn ahead of sealed segment's d.n hits Ok(None) => {} in read_payload_many.
        let segs_backup = reader.shared.segs.read().unwrap().clone();
        reader.shared.segs.write().unwrap().truncate(1);
        reader.shared.next_lsn.store(2, Ordering::Release);
        let race1 = reader.read_payload_many(&[1]);
        assert_eq!(race1[0].as_ref().unwrap(), &None);

        // Race 2: segs empty while first_lsn < next_lsn hits checked_sub(1) None.
        reader.shared.segs.write().unwrap().clear();
        let race2 = reader.read_payload_many(&[0]);
        assert_eq!(race2[0].as_ref().unwrap(), &None);
        *reader.shared.segs.write().unwrap() = segs_backup;
        reader.shared.next_lsn.store(1, Ordering::Release);

        // Corrupt bytes with trimmed LSN return Ok(None) (recycled segment race).
        reader.shared.first_lsn.store(1, Ordering::Release);
        let bad = bytes::Bytes::from_static(&[0u8; 80]);
        assert_eq!(
            reader
                .decode_payload(&seg, 0, 0, &bad, 0..bad.len(), false)
                .unwrap(),
            None
        );

        // Truncated .idx file surfaces an Err from offset_len / read_payload_many.
        reader.shared.first_lsn.store(0, Ordering::Release);
        let idx_path = std::fs::read_dir(d.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .find(|p| p.file_name().unwrap().to_string_lossy().ends_with(".idx"))
            .unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&idx_path)
            .unwrap()
            .set_len(0)
            .unwrap();
        let res = reader.read_payload_many(&[0]);
        assert_eq!(res.len(), 1);
        assert!(res[0].is_err());
    }
}

/// The tail cache under shuttle (`--cfg shuttle`, ci.yml's `shuttle` job): random and PCT
/// schedules of the appender (`Log::append_with`: the entries, the cache's inserts, then
/// `next_lsn`) with a reader (`Reader::read`, `read_payload_many`) and a `clear_cache`, on the
/// real log in a temporary directory. A record below the end a reader saw is read back, the
/// same, whether the cache holds it, evicted it or was cleared under the read.
#[cfg(all(test, shuttle))]
mod model_shuttle {
    use super::*;

    const P: usize = 64;

    fn payload(lsn: Lsn) -> Vec<u8> {
        vec![lsn as u8 + 1; P]
    }

    fn reads_back(reader: &Reader) {
        let end = reader.next_lsn();
        for lsn in 0..3 {
            let r = reader.read(lsn).unwrap();
            assert!(
                lsn >= end || r.is_some(),
                "lsn {lsn} below the end {end}: gone"
            );
            if let Some(r) = r {
                assert_eq!((r.lsn, &r.payload[..]), (lsn, &payload(lsn)[..]));
            }
        }
        let end = reader.next_lsn();
        for (lsn, r) in reader.read_payload_many(&[0, 1, 2]).into_iter().enumerate() {
            let (lsn, r) = (lsn as Lsn, r.unwrap());
            assert!(
                lsn >= end || r.is_some(),
                "lsn {lsn} below the end {end}: gone"
            );
            if let Some(p) = r {
                assert_eq!(&p[..], &payload(lsn)[..]);
            }
        }
    }

    fn check(clear: bool, cache_records: usize) {
        let iterations = std::env::var("SHUTTLE_ITERATIONS").map_or(1000, |v| v.parse().unwrap());
        let run = move || {
            let dir = tempfile::tempdir().unwrap();
            let mut c = Config::new(dir.path());
            c.segment_size = 64 << 10; // (no roll: the index write it hands off is a std thread)
            c.spares = 0;
            c.tail_cache_bytes = cache_records * P;
            let mut log = Log::open(c).unwrap();
            let reader = log.reader();
            let appender = shuttle::thread::spawn(move || {
                let (p0, p1, p2) = (payload(0), payload(1), payload(2));
                let m = Meta::default();
                assert_eq!(log.append(&[(m.clone(), &p0[..])]).unwrap(), 0);
                assert_eq!(
                    log.append(&[(m.clone(), &p1[..]), (m, &p2[..])]).unwrap(),
                    1
                );
                log
            });
            let clearer = clear.then(|| {
                let r = reader.clone();
                shuttle::thread::spawn(move || r.clear_cache())
            });
            reads_back(&reader);
            clearer.map(|t| t.join().unwrap());
            drop(appender.join().unwrap());
            reads_back(&reader);
        };
        shuttle::check_random(run, iterations);
        shuttle::check_pct(run, iterations, 3);
    }

    #[test]
    fn a_read_below_the_end_finds_a_cached_record() {
        check(false, 3);
    }

    #[test]
    fn a_read_below_the_end_finds_an_evicted_record_on_disk() {
        check(false, 1);
    }

    #[test]
    fn a_read_below_the_end_finds_a_record_cleared_from_the_cache_under_it() {
        check(true, 3);
    }
}

#[cfg(test)]
mod props_fenced {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]
        /// Why: a log whose sync failed refuses every later write, so nothing it holds is ever
        /// due a flush. A deadline left in the past (the group that failed to sync still
        /// counted as unsynced) has the WAL thread wake at once, find the flush refused, log
        /// it and wake again: a core spun and the log flooded until the node exits. Found by
        /// the deterministic simulation (its fenced node's thread on the machine's timing).
        #[test]
        fn a_log_whose_sync_failed_has_no_flush_due(ok in 0u64..4, deferred in any::<bool>()) {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            cfg.segment_size = 1 << 20;
            cfg.spares = 0;
            cfg.flush_delay_ms = if deferred { 50 } else { 0 };
            cfg.flush_bytes = 1;
            let opened = Log::open(cfg.clone()).unwrap().stats().syncs;
            drop(dir);
            let dir = tempfile::tempdir().unwrap();
            cfg.dir = dir.path().into();
            cfg.failpoints.fail_data_sync_after = Some(opened + ok);
            let mut log = Log::open(cfg).unwrap();
            let failed = (0..=ok).find(|_| log.append(&[(Meta::default(), b"x")]).is_err());
            prop_assert!(failed.is_some() && log.is_fenced());
            prop_assert_eq!(log.flush_due(), None);
        }
    }
}

#[cfg(test)]
mod props_fsync {
    use super::*;

    /// Why: Ack means durable, and an fsync error is fatal. A writeback error is reported
    /// once per open file description (Linux's errseq), which a deferred flush and the
    /// log's own syncs share (`try_clone`). A flush whose fsync got the error, not yet ended,
    /// left the next sync of the log free to succeed, and a group appended then was taken as
    /// synced: the log answered an append after an fsync had failed.
    #[test]
    fn no_append_succeeds_after_a_flush_s_fsync_failed() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.segment_size = 1 << 20;
        cfg.spares = 0;
        (cfg.flush_delay_ms, cfg.flush_bytes) = (60_000, 1000);
        let error = Arc::new(AtomicBool::new(false));
        cfg.failpoints.data_sync_error_once = Some(error.clone());
        let mut log = Log::open(cfg).unwrap();
        log.append(&[(Meta::default(), &[1u8; 100][..])]).unwrap();
        let f = log.begin_flush().unwrap().expect("a write to flush");
        error.store(true, Ordering::Release);
        assert!(f.sync().is_err());
        // (past twice `flush_bytes`: the append syncs the log itself, as a flush is out)
        let r = log.append(&[(Meta::default(), &[2u8; 3000][..])]);
        assert!(matches!(r, Err(Error::Fatal(_))), "{r:?}");
        assert!(
            log.end_flush(f, Err(std::io::Error::other("writeback")))
                .is_err()
        );
        assert!(log.is_fenced());
    }

    /// Why: Linux reports a writeback error once (errseq), and may mark the pages it could not
    /// write clean, so a later fsync of the file succeeds without them. A segment keeps the
    /// first error, and every later sync of it fails (`Seg::sync`), whichever handle.
    #[test]
    fn a_segment_s_sync_after_a_failed_one_fails() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        (cfg.segment_size, cfg.spares) = (1 << 20, 0);
        (cfg.flush_delay_ms, cfg.flush_bytes) = (60_000, 1000);
        let error = Arc::new(AtomicBool::new(false));
        cfg.failpoints.data_sync_error_once = Some(error.clone());
        let mut log = Log::open(cfg).unwrap();
        log.append(&[(Meta::default(), &[1u8; 100][..])]).unwrap();
        let f = log.begin_flush().unwrap().expect("a write to flush");
        error.store(true, Ordering::Release);
        assert!(f.sync().is_err());
        let again = f.sync().unwrap_err().to_string();
        assert!(again.contains("an earlier fsync failed"), "{again}");
    }

    /// Why: an fsync error is fatal (Ack means durable): a group whose own sync fails is not
    /// answered, and the log refuses all after it.
    #[test]
    fn an_append_whose_sync_fails_fences_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        (cfg.segment_size, cfg.spares) = (1 << 20, 0);
        let error = Arc::new(AtomicBool::new(false));
        cfg.failpoints.data_sync_error_once = Some(error.clone());
        let mut log = Log::open(cfg).unwrap();
        log.append(&[(Meta::default(), &[1u8; 100][..])]).unwrap();
        error.store(true, Ordering::Release);
        let r = log.append(&[(Meta::default(), &[2u8; 100][..])]);
        assert!(matches!(r, Err(Error::Fatal(_))), "{r:?}");
        assert!(log.is_fenced());
    }

    /// Why: a segment that kept an fsync error (`Seg::sync`) holds bytes that may not be on
    /// the disk. A roll with nothing unsynced syncs nothing, and sealed it as if it were
    /// whole: the log went on. It fences instead (an earlier change's review).
    #[test]
    fn a_roll_of_a_segment_whose_fsync_failed_fences_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.segment_size = 1 << 20;
        cfg.spares = 0;
        let mut log = Log::open(cfg).unwrap();
        log.append(&[(Meta::default(), &[1u8; 100][..])]).unwrap();
        let seg = log.active.as_ref().unwrap().seg.clone();
        seg.sync_failed.set("a writeback error".into()).unwrap();
        assert!(matches!(log.seal_active(), Err(Error::Fatal(_))));
        assert!(log.is_fenced());
    }
}

#[cfg(test)]
mod props_sweep {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8))]
        /// Why: a drop writes the manifest before it removes the files; a crash between leaves
        /// segments below every one the manifest lists, holding records below the floor. The
        /// next open must remove exactly those (else a later roll can reuse their ids, or a
        /// scan adopt them again) and keep every record from the floor on.
        #[test]
        fn an_open_removes_the_segments_a_drop_left_below_the_manifest(dropped in 1usize..3) {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            cfg.segment_size = 64 << 10;
            cfg.spares = 0;
            let segs = |d: &Path| -> Vec<String> {
                let mut v: Vec<String> = std::fs::read_dir(d).unwrap().flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .filter(|n| n.starts_with("seg-") && n.ends_with(".log"))
                    .collect();
                v.sort();
                v
            };
            let mut log = Log::open(cfg.clone()).unwrap();
            while log.segments().0.len() < 3 {
                log.append(&[(Meta::default(), &[7u8; 8 << 10][..])]).unwrap();
            }
            let floor = log.segments().0[dropped - 1].end;
            let next = log.next_lsn();
            let before = segs(dir.path());
            drop(log);
            cfg.failpoints.fail_at = Some("retain:after_manifest");
            let mut log = Log::open(cfg.clone()).unwrap();
            prop_assert!(log.drop_until(floor).is_err());
            prop_assert_eq!(segs(dir.path()), before.clone()); // (the files are still there)
            drop(log);
            cfg.failpoints.fail_at = None;
            let log = Log::open(cfg).unwrap();
            prop_assert_eq!(segs(dir.path()), before[dropped..].to_vec());
            prop_assert_eq!((log.first_lsn(), log.next_lsn()), (floor, next));
            for lsn in floor..next {
                prop_assert!(log.reader().read(lsn).unwrap().is_some(), "{} is gone", lsn);
            }
        }
    }
}

#[cfg(test)]
mod props_segment_keys {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]
        /// Why: the cap's scan for the streams a dropped segment holds (`Store::vacate_ram`)
        /// reads the segment's keys, not its entries: at 50k streams the entries, a key copied
        /// for each, were half the scan. Each segment's keys are every key its records have,
        /// once, whether its index is on disk yet or not (the active one's at least once), a
        /// chunk at a time, never more held at once: the scan's heap is a chunk's keys,
        /// whatever the segment's size. Asking for a segment that is not there is an error,
        /// not none of its streams.
        #[test]
        fn a_segment_s_keys_are_its_records_keys_once(
            picks in proptest::collection::vec(0usize..12, 1..120),
            wait in any::<bool>(),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            cfg.segment_size = 16 << 10;
            cfg.spares = 0;
            let mut log = Log::open(cfg).unwrap();
            for k in picks {
                let meta = Meta { key: format!("key-{k}").into_bytes(), ..Meta::default() };
                log.append(&[(meta, &[7u8; 1 << 10][..])]).unwrap();
            }
            let r = log.reader();
            if wait {
                r.wait_indexed();
            }
            // the sealed segments, and the active one (whose index is not on disk)
            let (segs, _) = log.segments();
            let mut spans: Vec<(Lsn, Lsn)> = segs.iter().map(|s| (s.base, s.end)).collect();
            spans.push((segs.last().map_or(0, |s| s.end), log.next_lsn()));
            for (base, end) in spans {
                let mut want: Vec<Vec<u8>> = (r.entries(base, (end - base) as usize).unwrap())
                    .into_iter()
                    .map(|e| e.meta.key)
                    .collect();
                want.sort_unstable();
                want.dedup();
                for chunk in [1, 3, 1 << 16] {
                    let mut got = vec![];
                    let each = |ks: &[Vec<u8>]| {
                        assert!(!ks.is_empty() && ks.len() <= chunk, "{} keys, chunk {chunk}", ks.len());
                        got.extend_from_slice(ks);
                    };
                    r.segment_keys_by(base, chunk, each).unwrap();
                    got.sort_unstable();
                    got.dedup();
                    prop_assert_eq!(&got, &want, "segment at {}, chunk {}", base, chunk);
                }
                // the scan's own chunk is 65,536 keys: a segment with fewer is one call, not
                // one a key (what reading the entries cost)
                let mut calls = 0;
                r.segment_keys(base, |_| calls += 1).unwrap();
                prop_assert_eq!(calls, usize::from(!want.is_empty()), "segment at {}", base);
            }
            let none = r.segment_keys(log.next_lsn() + 1, |_| ());
            prop_assert!(none.is_err(), "no segment there: {:?}", none);
        }
    }
}

#[cfg(test)]
mod model_format {
    use super::*;

    /// Why: a log of format 2, whose records' tags (their batches' identities) are 32
    /// bits, still reads with each tag as it was written, and appends in format 3, its 64-bit
    /// tags whole, across a restart (the Identity model's `legacy`).
    #[test]
    fn a_log_of_format_2_still_reads_its_32_bit_tags_and_appends_in_format_3() {
        a_log_of_an_old_format_still_reads_and_appends_in_this_one(2);
    }

    /// Why: recovery fails closed on damage followed by a later group (`scan`), and tells the
    /// two apart by what is written past the damage (`Window::written_at`). That looked for
    /// this format's record magic alone: in an active segment of an older format (a node
    /// upgraded before it rolled) no later record was seen, the damage was taken for a torn
    /// tail, and the records after it were dropped. Of the older format still read (2), damage
    /// in a middle group of three is refused, never truncated.
    #[test]
    fn damage_followed_by_a_later_group_of_an_older_format_fails_closed() {
        for format in [2u8] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            (cfg.segment_size, cfg.spares) = (1 << 20, 0);
            let (id, generation, base) = {
                let log = Log::open(cfg.clone()).unwrap();
                let a = log.active.as_ref().unwrap();
                (a.seg.id, a.seg.generation, a.seg.base_lsn)
            };
            let mut b = seg_header(id, generation, base);
            b[4..8].copy_from_slice(&(format as u32).to_le_bytes());
            let c = crc32c::crc32c(&b[..32]);
            b[32..36].copy_from_slice(&c.to_le_bytes());
            let mut middle = 0;
            for i in 0..3u64 {
                let at = b.len();
                let meta = Meta {
                    key: b"k".to_vec(),
                    first_seq: i,
                    count: 1,
                    ..Meta::default()
                };
                record::encode_in(
                    format,
                    &mut b,
                    (generation, at as u64, base + i),
                    &meta,
                    b"payload",
                );
                if i == 1 {
                    middle = b.len() - 4; // (a byte of its payload: its checksum fails)
                }
            }
            b[middle] ^= 0xff;
            let f = OpenOptions::new()
                .write(true)
                .open(seg_path(dir.path(), id))
                .unwrap();
            f.write_all_at(&b, 0).unwrap();
            f.sync_data().unwrap();
            drop(f);
            let r = Log::open(cfg);
            assert!(
                matches!(r, Err(Error::Corrupt(_))),
                "format {format}: {:?}",
                r.err()
            );
        }
    }

    fn a_log_of_an_old_format_still_reads_and_appends_in_this_one(format: u8) {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        (cfg.segment_size, cfg.spares) = (1 << 20, 0);
        let (id, generation, base) = {
            let log = Log::open(cfg.clone()).unwrap();
            let a = log.active.as_ref().unwrap();
            (a.seg.id, a.seg.generation, a.seg.base_lsn)
        };
        // (its empty active segment, written again as a log of that format wrote it)
        let mut b = seg_header(id, generation, base);
        b[4..8].copy_from_slice(&(format as u32).to_le_bytes());
        let c = crc32c::crc32c(&b[..32]);
        b[32..36].copy_from_slice(&c.to_le_bytes());
        let meta = |i: u64| Meta {
            key: b"k".to_vec(),
            first_seq: i,
            count: 1,
            tag: 0xdead_beef + i,
            time_ms: 100 + i,
            accept_ms: 1,
        };
        for i in 0..2 {
            let at = b.len() as u64;
            record::encode_in(format, &mut b, (generation, at, base + i), &meta(i), b"old");
        }
        let f = OpenOptions::new()
            .write(true)
            .open(seg_path(dir.path(), id))
            .unwrap();
        f.write_all_at(&b, 0).unwrap();
        f.sync_data().unwrap();
        drop(f);
        let old = |i: u64| (100 + i, 1);
        let check = |log: &Log, lsn: Lsn, payload: &[u8], times: (u64, u64), tag: u64| {
            let r = log.reader().read(lsn).unwrap().unwrap();
            assert_eq!(&r.payload[..], payload, "{lsn}");
            assert_eq!(r.meta.tag, tag, "{lsn}");
            assert_eq!((r.meta.time_ms, r.meta.accept_ms), times, "{lsn}");
            assert_eq!(log.reader().accept_ms(lsn).unwrap(), Some(times.1));
            // (its payload's length by its segment's header: 4 bytes fewer in format 2)
            let e = &log.reader().entries(lsn, 1).unwrap()[0];
            assert_eq!(e.payload_len as usize, payload.len(), "{lsn}");
        };
        let mut log = Log::open(cfg.clone()).unwrap();
        let a = &log.active.as_ref().unwrap().seg;
        assert!(
            a.id != id && a.format == record::FORMAT,
            "rolled to this format"
        );
        for i in 0..2 {
            check(&log, base + i, b"old", old(i), 0xdead_beef + i);
        }
        let new = Meta {
            accept_ms: 5,
            tag: u64::MAX - 1,
            ..meta(2)
        };
        let lsn = log.append(&[(new, &b"new"[..])]).unwrap();
        check(&log, lsn, b"new", (102, 5), u64::MAX - 1);
        drop(log);
        let log = Log::open(cfg).unwrap();
        // (its index of its format's version, which a version of that format reads as it
        // wrote it)
        let idx = fs::read(idx_path(dir.path(), id)).unwrap();
        assert_eq!(u32_at(&idx, 4), idx_of(format).0);
        // (and that version is the one the release of format 2 wrote)
        assert_eq!(idx_of(2), (3, 48));
        for i in 0..2 {
            check(&log, base + i, b"old", old(i), 0xdead_beef + i);
        }
        check(&log, lsn, b"new", (102, 5), u64::MAX - 1);
    }

    /// Why: a segment past the manifest's (a roll's) continues the log only if it starts
    /// where the log before it ends. One of this log that starts elsewhere says records before
    /// it are damaged or missing: the log refuses to open, naming both, and recycles nothing
    /// (it would discard what was acknowledged in it). Its header of either format reads.
    #[test]
    fn a_successor_segment_that_does_not_continue_the_log_is_refused_and_kept() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        (cfg.segment_size, cfg.spares) = (1 << 20, 0);
        let (id, generation, end) = {
            let mut log = Log::open(cfg.clone()).unwrap();
            log.append(&[(Meta::default(), &b"x"[..])]).unwrap();
            let a = &log.active.as_ref().unwrap().seg;
            (
                log.manifest.next_segment_id,
                a.generation + 1,
                log.next_lsn(),
            )
        };
        assert_eq!(end, 1);
        let path = seg_path(dir.path(), id);
        let header = seg_header(id, generation, 7);
        fs::write(&path, &header).unwrap();
        let e = Log::open(cfg).err().unwrap().to_string();
        assert!(
            e.contains(&format!(
                "segment {id} (generation {generation}) starts at lsn 7"
            )) && e.contains("ends at lsn 1"),
            "{e}"
        );
        assert_eq!(fs::read(&path).unwrap(), header, "kept as it was");
    }

    /// Why: the manifest names each segment by its id, generation and base LSN, and the
    /// segment's header says them too: a file that is not the segment the manifest means (one
    /// swapped in, or a stale copy) would be read as the log. One that differs in any of the
    /// three is refused by name.
    #[test]
    fn a_segment_whose_header_is_not_the_manifest_s_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        (cfg.segment_size, cfg.spares) = (1 << 20, 0);
        let (id, generation, base) = {
            let mut log = Log::open(cfg.clone()).unwrap();
            log.append(&[(Meta::default(), &b"x"[..])]).unwrap();
            let a = &log.active.as_ref().unwrap().seg;
            (a.id, a.generation, a.base_lsn)
        };
        let path = seg_path(dir.path(), id);
        let was = fs::read(&path).unwrap();
        for (i, g, b) in [
            (id + 9, generation, base),
            (id, generation + 1, base),
            (id, generation, base + 1),
        ] {
            let mut f = was.clone();
            f[..SEG_HEADER as usize].copy_from_slice(&seg_header(i, g, b));
            fs::write(&path, &f).unwrap();
            let e = Log::open(cfg.clone()).err().unwrap().to_string();
            assert!(
                e.contains(&format!("segment {id} header does not match MANIFEST")),
                "{e}"
            );
        }
        fs::write(&path, &was).unwrap();
        assert!(Log::open(cfg).is_ok());
    }

    /// Why: an index of version 3 holds 32-bit tags, so it is of a segment of format 2
    /// alone. One beside a segment of format 3 is rebuilt from the segment, not read as if each
    /// record's tag were its low 32 bits.
    #[test]
    fn an_index_whose_version_is_not_its_segment_s_is_rebuilt() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        (cfg.segment_size, cfg.spares) = (1 << 20, 0);
        let mut log = Log::open(cfg.clone()).unwrap();
        let m = Meta {
            tag: u64::MAX - 1,
            ..Meta::default()
        };
        let lsn = log.append(&[(m, &b"x"[..])]).unwrap();
        let seg = log.active.as_ref().unwrap().seg.clone();
        let ents = seg.entries.read().unwrap().clone();
        log.roll().unwrap();
        drop(log);
        let idx = encode_index_as(2, seg.id, seg.generation, seg.base_lsn, &ents);
        fs::write(idx_path(dir.path(), seg.id), idx).unwrap();
        let log = Log::open(cfg).unwrap();
        let r = log.reader();
        r.wait_indexed();
        assert_eq!(r.entries(lsn, 1).unwrap()[0].meta.tag, u64::MAX - 1);
    }

    /// Why (an earlier change's second review): a segment's records are of its format. A record of format 2
    /// in a segment of format 3 is no record of it (its payload would be read 4 bytes off):
    /// recovery takes it as a torn tail, as any record that does not decode there.
    #[test]
    fn a_record_of_another_format_than_its_segment_s_is_none_of_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        (cfg.segment_size, cfg.spares) = (1 << 20, 0);
        let (id, generation, base) = {
            let log = Log::open(cfg.clone()).unwrap();
            let a = log.active.as_ref().unwrap();
            (a.seg.id, a.seg.generation, a.seg.base_lsn)
        };
        let mut b = vec![];
        record::encode_in(
            2,
            &mut b,
            (generation, SEG_HEADER, base),
            &Meta::default(),
            b"old",
        );
        let f = OpenOptions::new()
            .write(true)
            .open(seg_path(dir.path(), id))
            .unwrap();
        f.write_all_at(&b, SEG_HEADER).unwrap();
        f.sync_data().unwrap();
        drop(f);
        let log = Log::open(cfg).unwrap();
        assert_eq!(log.next_lsn(), base, "no record");
    }

    /// Why: a log of a version before this format whose active segment holds nothing
    /// takes it as of this format, in place: rolled from, it was sealed empty, with no time of
    /// its own, and retention took that for the oldest (`model_accept`'s test of a node begun
    /// in format 2).
    #[test]
    fn an_empty_segment_of_format_2_is_of_this_format_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        (cfg.segment_size, cfg.spares) = (1 << 20, 0);
        let id = Log::open(cfg.clone())
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .seg
            .id;
        let path = seg_path(dir.path(), id);
        let mut b = fs::read(&path).unwrap();
        b[4..8].copy_from_slice(&OLDEST_SEG_VERSION.to_le_bytes());
        let c = crc32c::crc32c(&b[..32]);
        b[32..36].copy_from_slice(&c.to_le_bytes());
        fs::write(&path, &b).unwrap();
        let mut log = Log::open(cfg.clone()).unwrap();
        let a = &log.active.as_ref().unwrap().seg;
        assert_eq!(
            (a.id, a.format),
            (id, record::FORMAT),
            "the same segment, of this format"
        );
        assert!(log.reader().sealed().is_empty(), "none sealed empty");
        let lsn = log
            .append(&[(
                Meta {
                    accept_ms: 5,
                    ..Meta::default()
                },
                &b"x"[..],
            )])
            .unwrap();
        drop(log);
        let log = Log::open(cfg).unwrap();
        let h = read_seg_header(&File::open(&path).unwrap()).unwrap();
        assert_eq!(h.3, record::FORMAT, "its header says this format");
        assert_eq!(log.reader().accept_ms(lsn).unwrap(), Some(5));
    }
}

#[cfg(test)]
mod props_empty_segment {
    use super::*;
    use proptest::prelude::*;

    /// No sealed segment with no record: in the manifest, among the segments readers see,
    /// in the count `stats` reports (the active one besides), or as a file on disk.
    fn no_empty(log: &Log, dir: &Path) -> std::result::Result<(), TestCaseError> {
        let mf = &log.manifest.segs;
        prop_assert!(
            mf.iter().all(|m| !m.sealed || m.end_lsn > m.base_lsn),
            "{:?}",
            mf
        );
        let segs = log.shared.segs.read().unwrap();
        prop_assert!(
            segs.iter()
                .all(|g| !g.sealed.load(Ordering::Acquire) || g.end_lsn() > g.base_lsn)
        );
        prop_assert_eq!(log.stats().segments, mf.len());
        let files = (fs::read_dir(dir).unwrap().flatten())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.starts_with("seg-") && n.ends_with(".log"))
            .count();
        prop_assert_eq!(files, mf.len());
        Ok(())
    }

    /// Every record the log holds is found by its key at the base of its segment.
    fn found(log: &Log) -> std::result::Result<(), TestCaseError> {
        let r = log.reader();
        r.wait_indexed();
        for (base, end) in r.sealed() {
            for e in r.entries(base, (end - base) as usize).unwrap() {
                let got = r.by_key(base, &e.meta.key).unwrap();
                prop_assert!(got.iter().any(|x| x.lsn == e.lsn), "{} at {}", e.lsn, base);
            }
        }
        Ok(())
    }

    fn append(log: &mut Log, i: u64, n: usize) {
        let key = format!("key-{}", i % 5).into_bytes();
        let meta = Meta {
            key,
            first_seq: i,
            time_ms: 1_000,
            ..Meta::default()
        };
        log.append(&[(meta, &vec![7u8; n][..])]).unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]
        /// Why: a restart with a larger `segment_size` finds the active segment's file of the
        /// old, smaller size. Rolled empty for a group it cannot hold, it was a sealed segment
        /// with no record that starts where the next one does: a lookup by base read it for
        /// the next one (the store lost that one's batches), and its newest record's time, 0,
        /// retired it alone by age (the store vacated the next one's base). The empty active
        /// segment grows instead; every record is found at its segment's base, and none newer
        /// than the age limit is retired.
        #[test]
        fn an_empty_active_segment_grows_for_a_group_it_cannot_hold(
            sizes in proptest::collection::vec(1usize..3, 1..40),
            seal in any::<bool>(),
            fallocate in any::<bool>(),
            held in any::<bool>(),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let open = |size| {
                let mut cfg = Config::new(dir.path());
                (cfg.segment_size, cfg.spares, cfg.fallocate_spares) = (size, 0, fallocate);
                Log::open(cfg).unwrap()
            };
            let mut small = open(SEG_HEADER + 1024);
            // (an active segment that holds a record is sealed as it is: a roll, not a growth)
            if held {
                append(&mut small, 0, 100);
            }
            drop(small);
            let mut log = open(16 << 10);
            // (the precondition: the active segment is too small for the first group)
            let a = log.active.as_ref().unwrap();
            let (first, grown) = (a.seg.id, a.file.try_clone().unwrap());
            prop_assert!(a.capacity < SEG_HEADER + (2 << 10));
            let held = held as u64;
            for (i, k) in sizes.iter().enumerate() {
                append(&mut log, held + i as u64, if i == 0 { 2 << 10 } else { k << 10 });
                if i == 0 {
                    // grown to the segment's size, or rolled with what it held
                    let len = grown.metadata().unwrap().len();
                    let size = if held == 1 { SEG_HEADER + 1024 } else { 16 << 10 };
                    prop_assert_eq!(len, size);
                    let a = log.active.as_ref().unwrap();
                    prop_assert_eq!(a.seg.id == first, held == 0);
                }
            }
            if seal {
                log.seal_active().unwrap();
            }
            no_empty(&log, dir.path())?;
            found(&log)?;
            prop_assert_eq!(log.retirable(None, Some(500)), 0);
        }

        /// Why: recovery fails closed. A segment file the manifest does not list among its
        /// segments is swept only if it holds no record (an empty one the open dropped); one
        /// that holds a record is damage (a manifest that lost it), refused, the file kept.
        #[test]
        fn an_unlisted_segment_that_holds_a_record_is_refused_not_swept(
            n in 1usize..4,
            header_damaged in any::<bool>(),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            (cfg.segment_size, cfg.spares) = (16 << 10, 0);
            let mut log = Log::open(cfg.clone()).unwrap();
            for i in 0..3u64 {
                for _ in 0..n {
                    append(&mut log, i, 100);
                }
                log.seal_active().unwrap();
            }
            log.wait_index().unwrap();
            // (the manifest still whole: the segment before stretched over the one it lost)
            let mut m = log.manifest.clone();
            let lost = m.segs.remove(1);
            m.segs[0].end_lsn = lost.end_lsn;
            let lost = lost.id;
            log.write_manifest(&mut m).unwrap();
            drop(log);
            // (a header that does not read: what it holds is not known, and not swept)
            if header_damaged {
                let f = OpenOptions::new().write(true).open(seg_path(dir.path(), lost)).unwrap();
                f.write_all_at(&[0u8; 64], 0).unwrap();
            }
            let r = Log::open(cfg);
            prop_assert!(matches!(r, Err(Error::Corrupt(_))), "{:?}", r.err());
            prop_assert!(seg_path(dir.path(), lost).exists());
        }

        /// Why: a growth the disk has no room for acknowledges nothing and writes nothing
        /// more: the log refuses all further writes (as a roll's failure does), and the next
        /// open finds the log as it was.
        #[test]
        fn a_growth_without_room_fences_the_log(records in 0usize..3) {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            (cfg.segment_size, cfg.spares) = (SEG_HEADER + 1024, 0);
            let mut log = Log::open(cfg.clone()).unwrap();
            for i in 0..records {
                append(&mut log, i as u64, 100);
            }
            log.seal_active().unwrap();
            drop(log);
            (cfg.segment_size, cfg.fallocate_spares) = (16 << 10, true);
            let mut full = cfg.clone();
            full.failpoints.fail_at = Some("spare:full");
            let mut log = Log::open(full).unwrap();
            let meta = Meta { key: b"k".to_vec(), ..Meta::default() };
            let r = log.append(&[(meta, &[7u8; 2 << 10][..])]);
            prop_assert!(matches!(r, Err(Error::Fatal(_))), "{:?}", r);
            prop_assert!(log.is_fenced());
            drop(log);
            let log = Log::open(cfg).unwrap();
            prop_assert_eq!(log.next_lsn(), records as u64);
            no_empty(&log, dir.path())?;
        }

        /// Why: an older build's log may hold such a segment (rolled empty, or sealed by the
        /// open that found its successor after a crash). The open drops it, the manifest first
        /// and its file then; a file a crash left behind is swept by the next open.
        #[test]
        fn an_open_drops_an_older_build_s_empty_sealed_segment(
            before in 0usize..3,
            after in 1usize..4,
            left_behind in any::<bool>(),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            (cfg.segment_size, cfg.spares) = (16 << 10, 0);
            let mut log = Log::open(cfg.clone()).unwrap();
            let mut i = 0;
            for _ in 0..before {
                append(&mut log, i, 1 << 10);
                i += 1;
            }
            if before > 0 {
                log.seal_active().unwrap();
            }
            // as an older build rolled it: the empty active segment sealed
            let empty = log.active.as_ref().unwrap().seg.id;
            log.roll().unwrap();
            for _ in 0..after {
                append(&mut log, i, 1 << 10);
                i += 1;
            }
            log.seal_active().unwrap();
            log.wait_index().unwrap();
            let file = fs::read(seg_path(dir.path(), empty)).unwrap();
            drop(log);
            let log = Log::open(cfg.clone()).unwrap();
            no_empty(&log, dir.path())?;
            found(&log)?;
            prop_assert_eq!(log.reader().entries(0, 100).unwrap().len(), i as usize);
            if left_behind {
                // a crash between the open's manifest and the file's removal
                drop(log);
                fs::write(seg_path(dir.path(), empty), &file).unwrap();
                let log = Log::open(cfg).unwrap();
                no_empty(&log, dir.path())?;
                found(&log)?;
            }
        }
    }
}

#[cfg(test)]
mod props_manifest {
    use super::*;
    use proptest::prelude::*;

    /// A log of three sealed segments and its active one, and its manifest damaged by `d` (none
    /// past 6).
    fn damaged(dir: &Path, d: u8) -> (Log, Manifest) {
        let mut cfg = Config::new(dir);
        (cfg.segment_size, cfg.spares) = (16 << 10, 0);
        let mut log = Log::open(cfg).unwrap();
        for i in 0..3u64 {
            let meta = Meta {
                key: i.to_le_bytes().to_vec(),
                ..Meta::default()
            };
            log.append(&[(meta, &[7u8; 100][..])]).unwrap();
            log.seal_active().unwrap();
        }
        log.wait_index().unwrap();
        let mut m = log.manifest.clone();
        assert_eq!(m.whole(), Ok(()));
        let n = m.segs.len() - 1;
        match d {
            0 => m.segs.swap(0, 1),
            1 => m.segs[0].sealed = false,
            2 => m.segs[0].end_lsn += 1,
            3 => m.segs[1].generation = m.segs[0].generation - 1,
            4 => m.next_segment_id = m.segs[n].id,
            5 => m.next_generation = m.segs[n].generation,
            6 => (m.segs[n].sealed, m.segs[n].end_lsn) = (true, m.segs[n].base_lsn - 1),
            _ => {}
        }
        (log, m)
    }

    proptest! {
        /// Why: the manifest says which segments hold the log, in order, without a hole (R1,
        /// paired): a manifest whose checksum holds but which is not whole (out of order, a
        /// hole, a segment not below the next ids, one ending before it begins) is damage,
        /// refused on open as `Corrupt`, never asserted on: one bad file must not make a crash
        /// loop.
        #[test]
        fn a_manifest_that_is_not_whole_is_refused_on_open(d in 0u8..7) {
            let dir = tempfile::tempdir().unwrap();
            let (log, mut m) = damaged(dir.path(), d);
            prop_assert!(m.whole().is_err());
            let cfg = log.cfg.clone();
            drop(log);
            m.seq += 1;
            let f = OpenOptions::new().write(true).open(dir.path().join("MANIFEST")).unwrap();
            f.write_all_at(&m.encode().unwrap(), (m.seq % 2) * MF_SLOT as u64).unwrap();
            let r = Log::open(cfg);
            prop_assert!(
                matches!(&r, Err(Error::Corrupt(e)) if e.starts_with("MANIFEST: ")),
                "{:?}", r.err()
            );
        }
    }

    /// Why: the check must never refuse a manifest the log itself writes. The open adopts a
    /// segment a roll made that the manifest missed when its generation is at least the one
    /// before the next (`Log::open`), the generation of the segment before it: the log opens,
    /// writes the manifest that lists it, and opens again with every record.
    #[test]
    fn a_log_that_adopts_a_segment_of_the_generation_before_opens_again() {
        let dir = tempfile::tempdir().unwrap();
        let (log, m) = damaged(dir.path(), 7);
        let mut cfg = log.cfg.clone();
        drop(log);
        // (a roll's file the manifest missed: its header, the rest of it zeros)
        let last = m.segs.last().unwrap();
        let (id, g, base) = (m.next_segment_id, m.next_generation - 1, last.base_lsn);
        assert_eq!(g, last.generation);
        let mut b = seg_header(id, g, base);
        b.resize(cfg.segment_size as usize, 0);
        fs::write(seg_path(dir.path(), id), b).unwrap();
        cfg.spares = 0;
        let log = Log::open(cfg.clone()).unwrap();
        assert!(
            log.manifest.segs.iter().any(|s| s.id == id),
            "{:?}",
            log.manifest
        );
        assert_eq!(log.manifest.whole(), Ok(()));
        drop(log);
        let log = Log::open(cfg).unwrap();
        let first = log.reader().read(0).unwrap().map(|r| r.meta.key);
        assert_eq!(first, Some(0u64.to_le_bytes().to_vec()));
    }

    /// Why: a sealed segment with no record (an older build's, `props_empty_segment`) ends where
    /// it begins, and is whole, as the last segment too: only one ending before it begins is not.
    #[test]
    fn a_sealed_last_segment_with_no_record_is_whole() {
        let dir = tempfile::tempdir().unwrap();
        let (_log, mut m) = damaged(dir.path(), 7);
        let last = m.segs.last_mut().unwrap();
        (last.sealed, last.end_lsn) = (true, last.base_lsn);
        assert_eq!(m.whole(), Ok(()));
        m.segs.last_mut().unwrap().end_lsn -= 1;
        assert!(m.whole().is_err());
    }

    /// Why: what the log writes it made itself: a manifest that is not whole is a bug of
    /// this code, and the log stops at it rather than make it durable.
    #[test]
    #[should_panic(expected = "a manifest that is not whole")]
    fn the_log_never_writes_a_manifest_that_is_not_whole() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, mut m) = damaged(dir.path(), 2);
        let _ = log.write_manifest(&mut m);
    }
}

#[cfg(test)]
mod props_newer_format {
    use super::*;
    use proptest::prelude::*;

    /// Every file under `dir` with its bytes.
    fn files(dir: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        (fs::read_dir(dir).unwrap().flatten())
            .map(|e| (e.path(), fs::read(e.path()).unwrap()))
            .collect()
    }

    /// The header at each of `slots` of the file says format `v`, its checksum made good, as a
    /// release of that format writes it.
    fn say(path: &Path, slots: &[usize], manifest: bool, v: u32) {
        let mut b = fs::read(path).unwrap();
        for &o in slots {
            b[o + 4..o + 8].copy_from_slice(&v.to_le_bytes());
            let (at, crc) = match manifest {
                true => {
                    let n = u32_at(&b, o + 16) as usize;
                    let body = &b[o + 24..o + 24 + n];
                    (
                        o + 20,
                        crc32c::crc32c_append(crc32c::crc32c(&b[o..o + 20]), body),
                    )
                }
                false => (32, crc32c::crc32c(&b[..32])),
            };
            b[at..at + 4].copy_from_slice(&crc.to_le_bytes());
        }
        fs::write(path, b).unwrap();
    }

    fn flip(p: &Path, at: usize, bit: u8) {
        let mut b = fs::read(p).unwrap();
        b[at] ^= bit;
        fs::write(p, b).unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]
        /// Why: a node rolled back onto a log a newer release wrote must refuse it by its
        /// format, not as damage, and write nothing (the format invariant: formats are versioned; old
        /// data reads or is refused loudly, never silently truncated): its MANIFEST (either
        /// slot), a segment it lists (none swept or its index rebuilt first), or a segment a
        /// roll made that it missed, which a torn roll's would be dropped. A damaged header of
        /// this format is still damage, and a stale slot whose format reads newer only under a
        /// checksum that does not hold is damage the other slot opens past (or, both, damage
        /// that may be a newer format). Under this format,
        /// or mended, the log opens again with every record.
        #[test]
        fn a_log_of_a_newer_format_is_refused_by_name_and_left_as_it_was(
            version in SEG_VERSION.max(MF_VERSION) + 1..=u32::MAX,
        ) {
            for case in 0..10 {
                every_case(version, case)?;
            }
        }
    }

    /// One case of `a_log_of_a_newer_format_is_refused_by_name_and_left_as_it_was`: every
    /// run takes each.
    fn every_case(version: u32, case: usize) -> std::result::Result<(), TestCaseError> {
        {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            cfg.segment_size = 64 << 10;
            cfg.spares = 0;
            let mut log = Log::open(cfg.clone()).unwrap();
            // (segment 1 sealed with its index, and the active one after it)
            while log.segments().0.len() < 2 {
                log.append(&[(Meta::default(), &[7u8; 8 << 10][..])])
                    .unwrap();
            }
            let next = log.next_lsn();
            drop(log);
            let mf = dir.path().join("MANIFEST");
            let seg = |id| seg_path(dir.path(), id);
            let last = (1..).take_while(|&id| seg(id).exists()).last().unwrap();
            let (last_is, after) = (format!("segment {last}"), format!("segment {}", last + 1));
            // (the slot written last, and the other)
            let seq = |o: usize| u64_at(&fs::read(&mf).unwrap(), o + 8);
            let stale = if seq(0) < seq(MF_SLOT) { 0 } else { MF_SLOT };
            let (path, slots, manifest, what) = match case {
                0 => (mf.clone(), vec![0, MF_SLOT], true, "MANIFEST"),
                // (either slot alone, whichever was written last)
                1 => (mf.clone(), vec![0], true, "MANIFEST"),
                9 => (mf.clone(), vec![MF_SLOT], true, "MANIFEST"),
                2 | 4 => (seg(1), vec![0], false, "segment 1"),
                3 => {
                    // (the successor a roll made: its header at the log's end, unlisted)
                    let mut b = seg_header(last + 1, last + 1, next);
                    b.resize(cfg.segment_size as usize, 0);
                    fs::write(seg(last + 1), b).unwrap();
                    (seg(last + 1), vec![0], false, after.as_str())
                }
                5 => {
                    // (an index a rebuild would write again, before the active segment)
                    fs::remove_file(idx_path(dir.path(), 1)).unwrap();
                    (seg(last), vec![0], false, last_is.as_str())
                }
                _ => (mf.clone(), vec![stale], true, "MANIFEST"),
            };
            // (case 7: both slots' format bytes flipped to 3, their checksums not mended)
            // (case 8: a byte of both slots' bodies, damage under this format)
            let both = |p: &Path| [0, MF_SLOT].iter().for_each(|&o| flip(p, o + 4, 2));
            let both_bodies = |p: &Path| [0, MF_SLOT].iter().for_each(|&o| flip(p, o + 24, 1));
            match case {
                4 => flip(&path, 8, 1), // (a byte of the header's id, under this format)
                6 => flip(&path, stale + 4, 2), // (the stale slot says 3, its checksum not mended)
                7 => both(&path),
                8 => both_bodies(&path),
                _ => say(&path, &slots, manifest, version),
            }
            let reads = if manifest { MF_VERSION } else { SEG_VERSION };
            let before = files(dir.path());
            if case == 6 {
                let log = Log::open(cfg).unwrap();
                prop_assert_eq!(log.next_lsn(), next);
                return Ok(());
            }
            let e = Log::open(cfg.clone()).err().expect("a newer format opened");
            let said = match case {
                4 => format!("{what} header does not match MANIFEST"),
                7 => "both manifest slots are invalid (a newer format, or damaged)".into(),
                8 => "both manifest slots are invalid".into(),
                _ => format!("{what} is format {version}: this node reads format {reads}"),
            };
            prop_assert!(e.to_string().contains(&said), "{}", e);
            prop_assert_eq!(files(dir.path()), before);
            match case {
                3 => fs::remove_file(seg(last + 1)).unwrap(),
                4 => flip(&path, 8, 1),
                7 => both(&path),
                8 => both_bodies(&path),
                _ => say(&path, &slots, manifest, reads),
            }
            let log = Log::open(cfg).unwrap();
            prop_assert_eq!(log.next_lsn(), next);
            prop_assert!(log.reader().read(0).unwrap().is_some());
        }
        Ok(())
    }
}

/// Corrupted `.idx` entry lengths (MEMORY.md finding 12): `read_disk` and `read_payload_many`
/// must refuse out-of-bounds lengths with `Error::Corrupt` before allocating a read buffer.
#[cfg(test)]
mod props_bounds {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]
        #[test]
        fn corrupted_index_length_is_refused_before_alloc(
            bad_len in prop_oneof![
                0u32..(record::HEADER as u32),
                ((record::MAX_RECORD as u32) + 1)..=((record::MAX_RECORD as u32) + 4096),
                Just(u32::MAX),
            ],
            overflow_off in any::<bool>(),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            cfg.segment_size = 8192;
            cfg.tail_cache_bytes = 0;
            let mut log = Log::open(cfg.clone()).unwrap();
            let m = Meta { key: b"k".to_vec(), first_seq: 0, count: 1, tag: 1, time_ms: 1, accept_ms: 1 };
            // Write enough to seal segment 1 so it gets an on-disk `.idx` file.
            while log.reader().sealed().is_empty() {
                log.append(&[(m.clone(), &[0u8; 512][..])]).unwrap();
            }
            log.reader().wait_indexed();
            let reader = log.reader();

            // Corrupt entry 0's (offset, len) directly in seg-1's on-disk `.idx` file.
            let idx = idx_path(dir.path(), 1);
            let f = OpenOptions::new().read(true).write(true).open(&idx).unwrap();
            let off_pos = IDX_HEADER as u64;
            if overflow_off {
                f.write_all_at(&(u64::MAX - 8).to_le_bytes(), off_pos).unwrap();
                f.write_all_at(&(record::HEADER as u32 + 16).to_le_bytes(), off_pos + 8).unwrap();
            } else {
                f.write_all_at(&bad_len.to_le_bytes(), off_pos + 8).unwrap();
            }

            let r1 = reader.read_disk(0);
            prop_assert!(
                matches!(r1, Err(Error::Corrupt(_))),
                "read_disk must refuse bad index span as Corrupt, got {r1:?}"
            );
            let mut r2 = reader.read_payload_many(&[0]);
            prop_assert!(
                matches!(r2.pop(), Some(Err(Error::Corrupt(_)))),
                "read_payload_many must refuse bad index span as Corrupt"
            );
        }
    }

    /// Why: the bound refuses what no append writes, nothing more: a record of `MAX_RECORD` bytes,
    /// the largest `append` takes, reads back from its sealed segment's index.
    #[test]
    fn the_largest_record_reads_back_from_a_sealed_segment() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.segment_size = 24 << 20;
        let mut log = Log::open(cfg).unwrap();
        let m = Meta {
            key: vec![],
            first_seq: 0,
            count: 1,
            tag: 1,
            time_ms: 1,
            accept_ms: 1,
        };
        let payload = vec![7u8; record::MAX_RECORD - record::HEADER];
        log.append(&[(m.clone(), &payload[..])]).unwrap();
        log.append(&[(m, &payload[..])]).unwrap(); // (does not fit: rolls, sealing the first)
        log.reader().wait_indexed();
        let r = log.reader().read_disk(0).unwrap().unwrap();
        assert_eq!(r.payload.len(), payload.len());
    }

    /// Why: an index entry shorter than its record's header and key passes a check of the header
    /// alone, and `entry`'s payload length (`len - head - key`) then underflows: a panic, which
    /// aborts the node, on one damaged index file. Every entry read from an index file is checked.
    #[test]
    fn an_index_entry_shorter_than_its_key_is_corrupt() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.segment_size = 8192;
        let mut log = Log::open(cfg).unwrap();
        let m = Meta {
            key: b"key".to_vec(),
            first_seq: 0,
            count: 1,
            tag: 1,
            time_ms: 1,
            accept_ms: 1,
        };
        while log.reader().sealed().is_empty() {
            log.append(&[(m.clone(), &[0u8; 512][..])]).unwrap();
        }
        log.reader().wait_indexed();
        let f = OpenOptions::new()
            .write(true)
            .open(idx_path(dir.path(), 1))
            .unwrap();
        let (base, end) = log.reader().sealed()[0];
        // (every entry of both sections, by LSN and by key)
        for i in 0..2 * (end - base) {
            let at = IDX_HEADER as u64 + i * IDX_ENTRY as u64 + 8;
            f.write_all_at(&(record::HEADER as u32).to_le_bytes(), at)
                .unwrap();
        }
        let r = log.reader().entries(base, 1);
        assert!(matches!(r, Err(Error::Corrupt(_))), "{r:?}");
        let r = log.reader().by_key(base, b"key");
        assert!(matches!(r, Err(Error::Corrupt(_))), "by key: {r:?}");
    }
}

#[cfg(test)]
mod props_paced_index {
    use super::*;
    use proptest::prelude::*;

    /// A log of 1 MiB segments whose spares (and indexes) are paced at `rate`, holding `n`
    /// records of a byte each in 3 keys (`n` × 104 bytes of index), sealed; and the index it
    /// is to write.
    fn sealed(dir: &Path, rate: u64, n: usize) -> (Log, Vec<u8>) {
        let mut log = Log::open(cfg(dir, rate)).unwrap();
        for i in 0..n as u64 {
            let meta = Meta {
                key: format!("k{}", i % 3).into_bytes(),
                first_seq: i,
                ..Meta::default()
            };
            log.append(&[(meta, &[7u8][..])]).unwrap();
        }
        let g = &log.active.as_ref().unwrap().seg;
        let want = encode_index(g.id, g.generation, g.base_lsn, &g.entries.read().unwrap());
        assert!(log.seal_active().unwrap());
        (log, want)
    }

    fn cfg(dir: &Path, rate: u64) -> Config {
        let mut cfg = Config::new(dir);
        (cfg.segment_size, cfg.spares, cfg.prealloc_bytes_per_s) = (1 << 20, 0, rate);
        cfg
    }

    /// Why: a sealed segment's index was written whole and then fsynced at once, on the seal
    /// thread right after the roll: 2 × 52 bytes a record, 28 MB for a 256 MiB segment of
    /// 1 KB records, 50-70 MB of small ones, a burst the log's own fsyncs (and every node's
    /// sharing the disk) queued behind; under write caching the p99 spiked at each roll.
    /// It goes out at the spares' pace (`prealloc_bytes_per_s`), a chunk synced at a time.
    #[test]
    fn a_sealed_segment_s_index_is_written_at_the_spares_pace() {
        let d = tempfile::tempdir().unwrap();
        // 600 records: 62 KB of index, 15 chunks of 4 s each at 1 KiB/s
        let (mut log, _) = sealed(d.path(), 1 << 10, 600);
        let base = log.reader().sealed()[0].0;
        std::thread::sleep(std::time::Duration::from_millis(500));
        let tmp = d.path().join("seg-0000000000000001.idx.tmp");
        assert!(
            !idx_path(d.path(), 1).exists(),
            "the index was written in 0.5 s, not paced"
        );
        let part = fs::metadata(&tmp).unwrap().len();
        assert!(
            (IDX_CHUNK as u64..62_000).contains(&part),
            "{part} bytes of the index out"
        );
        // a roll (or a close) that must wait for it hurries it: no wait for the pace (the
        // chunk's included)
        let t = crate::clock::now();
        log.wait_index().unwrap();
        assert!(crate::clock::elapsed(t) < std::time::Duration::from_secs(2));
        assert!(idx_path(d.path(), 1).exists() && !tmp.exists());
        assert_eq!(log.reader().by_key(base, b"k1").unwrap().len(), 200);
    }

    /// Why: unpaced (`prealloc_bytes_per_s` 0), the index is written at once, though nothing
    /// hurries it: what reads the segment by its index waits for it (`Store::absorb`).
    #[test]
    fn an_unpaced_index_is_written_at_once() {
        let d = tempfile::tempdir().unwrap();
        let _log = sealed(d.path(), 0, 600);
        let t = crate::clock::now();
        while !idx_path(d.path(), 1).exists() {
            assert!(crate::clock::elapsed(t) < std::time::Duration::from_secs(5));
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]
        /// Why: an index written a chunk at a time (paced or not, hurried by a roll, a wait or
        /// a close) is the index written whole: the next open trusts it as is (no rebuild from
        /// the segment) and finds every record of every key in it.
        #[test]
        fn an_index_written_in_chunks_is_the_index_written_whole(
            n in 1usize..400,
            // (1 << 40: each chunk past its due time already)
            rate in prop_oneof![Just(0u64), Just(1u64), Just(1u64 << 40), 1u64..1 << 20],
            close in any::<bool>(),
            lost in any::<bool>(),
        ) {
            let d = tempfile::tempdir().unwrap();
            let (mut log, want) = sealed(d.path(), rate, n);
            // (unpaced, or past its pace at each chunk: written whole though nothing hurries it)
            if rate == 0 || rate >= 1 << 40 {
                let t = crate::clock::now();
                while !idx_path(d.path(), 1).exists() {
                    prop_assert!(crate::clock::elapsed(t) < std::time::Duration::from_secs(5));
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }
            if close {
                drop(log);
            } else {
                log.wait_index().unwrap();
                drop(log);
            }
            let b = fs::read(idx_path(d.path(), 1)).unwrap();
            prop_assert!(b == want, "{} bytes written, {} encoded", b.len(), want.len());
            // (an index lost: the open writes it again from the segment, as a seal does)
            if lost {
                fs::remove_file(idx_path(d.path(), 1)).unwrap();
            }
            let log = Log::open(cfg(d.path(), rate)).unwrap();
            prop_assert_eq!(fs::read(idx_path(d.path(), 1)).unwrap(), want);
            let base = log.reader().sealed()[0].0;
            let want = |k: usize| (k..n).step_by(3).count();
            for k in 0..3 {
                let got = log.reader().by_key(base, format!("k{k}").as_bytes()).unwrap();
                prop_assert_eq!(got.len(), want(k));
            }
        }

        /// Why: a roll that crashed after its successor's header, before its manifest: the open
        /// adopts the successor and seals the segment before it itself, its index written whole
        /// (no pace at an open) and found by key.
        #[test]
        fn an_open_seals_the_segment_before_an_adopted_successor(n in 1usize..400) {
            let d = tempfile::tempdir().unwrap();
            let mut crash = cfg(d.path(), 1);
            crash.failpoints.fail_at = Some("roll:after_header");
            let mut log = Log::open(crash).unwrap();
            for i in 0..n as u64 {
                let meta = Meta { key: format!("k{}", i % 3).into_bytes(), first_seq: i, ..Meta::default() };
                log.append(&[(meta, &[7u8][..])]).unwrap();
            }
            prop_assert!(log.seal_active().is_err());
            drop(log);
            prop_assert!(!idx_path(d.path(), 1).exists());
            let log = Log::open(cfg(d.path(), 1)).unwrap();
            prop_assert!(idx_path(d.path(), 1).exists());
            let base = log.reader().sealed()[0].0;
            for k in 0..3 {
                let got = log.reader().by_key(base, format!("k{k}").as_bytes()).unwrap();
                prop_assert_eq!(got.len(), (k..n).step_by(3).count());
            }
        }
    }
}

#[cfg(test)]
mod props_spare_cleanup {
    use super::*;
    use proptest::prelude::*;

    /// The files a failed spare left behind, before any open sweeps them.
    fn leftovers(dir: &Path) -> Vec<String> {
        (fs::read_dir(dir).unwrap().flatten())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.starts_with("spare-tmp-"))
            .collect()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8))]
        /// Why: a spare whose space could not be reserved (a full disk) left its `spare-tmp-*`
        /// file, and the preallocator retried every 100 ms under a new name: a node on a full
        /// disk piled up files (and the blocks a later failure had already taken) until a
        /// restart swept them. Every failure before the rename removes its file: the
        /// preallocator's retries, and a roll that found no spare (on the caller's thread).
        #[test]
        fn a_spare_that_fails_leaves_no_file(attempts in 1u64..5, roll in any::<bool>(), paced in any::<bool>()) {
            let d = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(d.path());
            (cfg.segment_size, cfg.spares, cfg.fallocate_spares) = (16 << 10, 0, true);
            cfg.prealloc_bytes_per_s = if paced { 1 << 30 } else { 0 };
            drop(Log::open(cfg.clone()).unwrap());
            cfg.failpoints.fail_at = Some("spare:full");
            if roll {
                // no spare kept: the roll makes its own, and fails
                let mut log = Log::open(cfg).unwrap();
                let meta = Meta { key: b"k".to_vec(), ..Meta::default() };
                log.append(&[(meta.clone(), &[7u8; 100][..])]).unwrap();
                prop_assert!(log.seal_active().is_err());
                prop_assert!(log.is_fenced());
                drop(log);
            } else {
                cfg.spares = 1;
                let log = Log::open(cfg).unwrap();
                let t = crate::clock::now();
                while log.stats().spares_made < attempts {
                    prop_assert!(crate::clock::elapsed(t) < std::time::Duration::from_secs(10));
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                drop(log);
            }
            // closed, not yet opened again (an open sweeps them)
            prop_assert_eq!(leftovers(d.path()), Vec::<String>::new());
        }
    }
}

#[cfg(test)]
mod props_older_format {
    use super::*;

    fn files(dir: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        (fs::read_dir(dir).unwrap().flatten())
            .map(|e| (e.path(), fs::read(e.path()).unwrap()))
            .collect()
    }

    /// A segment header's version written as `v`, its checksum mended.
    fn say(path: &Path, v: u32) {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let mut b = [0u8; 36];
        f.read_exact_at(&mut b, 0).unwrap();
        b[4..8].copy_from_slice(&v.to_le_bytes());
        let c = crc32c::crc32c(&b[..32]);
        b[32..36].copy_from_slice(&c.to_le_bytes());
        f.write_all_at(&b, 0).unwrap();
        f.sync_data().unwrap();
    }

    /// Why: a log that still holds a segment of a format this release no longer reads
    /// (format 1, before an earlier change) is refused by that format, naming the segment and what the
    /// operator does, and nothing in it is swept, dropped or written (the format invariant:
    /// old data reads or is refused loudly, never silently truncated). A sealed segment, the
    /// active one, and a roll's successor the manifest does not list yet (which a torn roll's
    /// would be dropped) alike. Version 0 is no format: damage in a listed segment. Under a
    /// format it reads, the log opens again with every record.
    #[test]
    fn a_log_of_a_format_before_the_last_two_is_refused_by_name_and_left_as_it_was() {
        for case in 0..3 {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            (cfg.segment_size, cfg.spares) = (64 << 10, 0);
            let mut log = Log::open(cfg.clone()).unwrap();
            while log.segments().0.len() < 2 {
                log.append(&[(Meta::default(), &[7u8; 8 << 10][..])])
                    .unwrap();
            }
            let next = log.next_lsn();
            drop(log);
            let seg = |id| seg_path(dir.path(), id);
            let last = (1..).take_while(|&id| seg(id).exists()).last().unwrap();
            let id = match case {
                0 => 1,
                1 => last,
                _ => {
                    let mut b = seg_header(last + 1, last + 1, next);
                    b.resize(cfg.segment_size as usize, 0);
                    fs::write(seg(last + 1), b).unwrap();
                    last + 1
                }
            };
            say(&seg(id), 1);
            let before = files(dir.path());
            let e = Log::open(cfg.clone()).err().expect("format 1 opened");
            assert!(matches!(e, Error::Older(_)), "{case}: {e}");
            let said = format!(
                "segment {id} is format 1: this node reads formats {OLDEST_SEG_VERSION} to \
                 {SEG_VERSION}"
            );
            assert!(e.to_string().contains(&said), "{case}: {e}");
            assert!(e.to_string().contains("upgrade through"), "{case}: {e}");
            assert_eq!(files(dir.path()), before, "{case}");
            // (version 0: a listed segment's is damage; a successor's, a roll torn before its
            // header was durable, which the open drops)
            if case < 2 {
                say(&seg(id), 0);
                let e = Log::open(cfg.clone()).err().expect("format 0 opened");
                assert!(matches!(e, Error::Corrupt(_)), "{case}: {e}");
                say(&seg(id), SEG_VERSION);
            } else {
                fs::remove_file(seg(id)).unwrap();
            }
            let log = Log::open(cfg).unwrap();
            assert_eq!(log.next_lsn(), next, "{case}");
            assert!(log.reader().read(0).unwrap().is_some());
        }
    }
}
