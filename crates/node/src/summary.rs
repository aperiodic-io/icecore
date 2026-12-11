//! Dormant streams on disk (docs/ARCHITECTURE.md, "Dormant streams").
//!
//! The store keeps a stream in RAM only while it is used; the rest are summaries in one redb
//! database (`<data_dir>/streams.redb`, already a dependency of the workspace, pure Rust, crash
//! safe by copy-on-write pages and a two-phase commit). Per stream one value: its retention
//! floor and totals, per absorbed segment its totals, and per writer log its frontier and its
//! sequence range per absorbed segment. One more value, the checkpoint, says up to where the
//! summaries cover the segment log: a restart replays only the log past it. A writer log that
//! holds nothing any more leaves its stream's summary for a value of its own in `retired`,
//! written in the same transaction (`Store::begin_checkpoint`, the Retire model in crates/models/src/store.rs).
//!
//! Values are this module's own format (versioned, CRC-32C), not redb's: a newer node refuses an
//! older one loudly instead of misreading it.

use crate::store::{Age, Cold, ColdStream};
use anyhow::Context;
use icecore_storage::Lsn;
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::sync::{Arc, Mutex};

const STREAMS: TableDefinition<&str, &[u8]> = TableDefinition::new("streams");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
/// Retired writer logs by their key (`proto::encode_log_key`: a stream's are together).
const RETIRED: TableDefinition<&[u8], &[u8]> = TableDefinition::new("retired");
const CHECKPOINT: &str = "checkpoint";
/// Present once a look at all the object store holds went through on this disk (`set_adopted`).
const ADOPTED: &str = "adopted";
/// The list of nodes a cluster adopted (`Db::placement`; 11: was `placement.json`).
const PLACEMENT: &str = "placement";
/// The faults a test injects into a carry (`Db::carry`): a crash before its commit, after it,
/// and after the file's removal.
pub(crate) const CARRY_STEPS: [&str; 3] = [
    "carry:before_commit",
    "carry:after_commit",
    "carry:after_remove",
];
/// The chunks the object store holds of each log (`tier::Uploader`): by the log's key and the
/// chunk's end, its pack and place there (`Remote`).
const REMOTE: TableDefinition<(&[u8], u64), &[u8]> = TableDefinition::new("remote");
/// The packs `REMOTE` names, by the number a row gives (`encode_pack_name`).
const PACK_NAMES: TableDefinition<u32, &[u8]> = TableDefinition::new("pack_names");
/// The compacted streams' snapshots, by stream (`node::encode_snapshot`, PCS2: its own magic
/// and CRC-32C), 12 on; before, `<data_dir>/compact/<hex>.snap` (`node::load_snapshots`).
const COMPACT: TableDefinition<&str, &[u8]> = TableDefinition::new("compact");

/// The format of a stream's summary and of the checkpoint; bumped on any change.
/// 3: a stream's summary has its epoch floor (`Store::set_floor`: a deleted stream).
/// 4: and the LSN it was given up below (`Store::release`: a stream that moved away).
/// 5: a writer log has the sequence it is packed to (its batches below were in the PCPK packs
/// store, gone since: written 0, and a log packed is refused, `PACKED`).
/// 6: whether some of its writer logs are retired (in `RETIRED`, not in the summary): the
/// release before would take such a stream for one without them, so it refuses it instead.
/// 7: a writer log has the ranges it dropped below its floor (`store::Log::gone`: a batch
/// held or never held between them is not one it forgot).
/// 8: the checkpoint has what deletes doom (`Checkpoint::doomed`, the residue), and a writer
/// log out of order its highest LSN (`LogSum::top`: what a delete of it dooms).
/// 9: a writer log has the newest append time of its batches (`LogSum::newest`: a seek to a
/// later time skips it); before 9 it is its segments' newest times (`rebuilt_newest`). Read,
/// not written (`encode_stream`): a node rolled back to the release before reads every
/// summary, and no log's time is worth that.
/// 10: the database has the tables `REMOTE` and `PACK_NAMES` (the chunks the object store
/// holds, `tier`), whose values are of 10 on. A summary of 10 is one of 9, and none is written.
/// 11: the database has the owned streams' copies (`owned::TABLE`, which were `owned.redb`) and
/// the list of nodes a cluster adopted (`META`'s `placement`, which was `placement.json`), each
/// carried from its file once (`Db::carry`). The checkpoint is written as 11: a release before
/// it would find neither file, start with no fence and the config's list, and must refuse the
/// database instead. A summary of 11 is one of 9, and none is written.
/// 12: the database has the compacted streams' snapshots (`COMPACT`, which were
/// `compact/<hex>.snap` files), each carried from its file once (`node::load_snapshots`). The
/// checkpoint is written as 12: a release before it would find no file, start with the log's
/// values alone, and must refuse the database instead. A summary of 12 is one of 9.
pub const VERSION: u8 = 12;
/// The format of a retired writer log's value; bumped on any change.
/// 2: and the ranges it dropped below its floor (as a summary's at 7). Written as 1 where 1
/// says it all (none), so the release before reads it.
const RETIRED_VERSION: u8 = 2;
/// The oldest version still read, the lowest this release and the oldest one
/// features/upgrade.feature starts from write: one below 5 is a stream with no log packed, one
/// below 7 a stream whose logs dropped all below their floors. Versions 2 and 3 (no epoch floor,
/// no LSN given up below), which no release kept writes, are refused (`why`).
const OLDEST: u8 = 4;
/// The oldest version of a row of `REMOTE` or `PACK_NAMES`: the first with them.
const REMOTE_OLDEST: u8 = 10;

pub type Result<T> = std::result::Result<T, String>;

/// A chunk of a log the object store holds (`REMOTE`, keyed by the log and the chunk's end
/// `to`): the sequences `from..to`, in the pack `PACK_NAMES` names `pack`, at `off..off + len`,
/// of the log's generation `era`, its last batch accepted at `accept_ms`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Remote {
    pub pack: u32,
    pub from: u64,
    pub off: u64,
    pub len: u64,
    pub era: u32,
    pub accept_ms: u64,
}

/// A row of `REMOTE`, sealed as a summary is, of `VERSION` (10 on: 10 the first with the
/// table, 11 of the same layout).
pub fn encode_remote(r: &Remote) -> Vec<u8> {
    let mut w = W(vec![VERSION]);
    for x in [
        r.pack as u64,
        r.from,
        r.off,
        r.len,
        r.era as u64,
        r.accept_ms,
    ] {
        w.u64(x);
    }
    w.done()
}

pub fn decode_remote(b: &[u8]) -> Option<Remote> {
    let (_, mut r) = open_in(b, REMOTE_OLDEST..=VERSION)?;
    let row = Remote {
        pack: r.u64()?.try_into().ok()?,
        from: r.u64()?,
        off: r.u64()?,
        len: r.u64()?,
        era: r.u64()?.try_into().ok()?,
        accept_ms: r.u64()?,
    };
    r.0.is_empty().then_some(row)
}

/// A pack's name in `PACK_NAMES`, sealed as a row is.
pub fn encode_pack_name(name: &str) -> Vec<u8> {
    let mut w = W(vec![VERSION]);
    w.str(name);
    w.done()
}

pub fn decode_pack_name(b: &[u8]) -> Option<String> {
    let (_, mut r) = open_in(b, REMOTE_OLDEST..=VERSION)?;
    let name = r.str()?;
    r.0.is_empty().then_some(name)
}

/// One writer log of a dormant stream.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogSum {
    pub writer: String,
    pub epoch: u64,
    pub cold: Vec<Cold>,
    pub trimmed: u64,
    pub contig: u64,
    pub high: u64,
    pub ooo: bool,
    /// The ranges of sequences it dropped below `trimmed`, ascending and apart (empty: all of
    /// `0..trimmed`, as every version before 6 means).
    pub gone: Vec<(u64, u64)>,
    /// For a log out of order, the highest LSN of a record of it (0: not known, written
    /// before version 8): what a delete of it dooms, wherever its trimmed records lie.
    pub top: Lsn,
    /// At least the append time (ms) of each batch it holds (`store::Log::newest`).
    pub newest: u64,
}

/// What a summary before version 9 says of a log's newest append time: the newest of the
/// stream's batches in the segments holding the log's (its batches in RAM at the checkpoint
/// are put back with their times). At least its own: a seek reads a log on past the time
/// for one that stopped in a segment holding a later batch of another, as before
/// (spec/README.md, Not verified).
fn rebuilt_newest(cold: &std::collections::HashMap<Lsn, u64>, l: &LogSum) -> u64 {
    (l.cold.iter())
        .filter_map(|c| cold.get(&c.base).copied())
        .max()
        .unwrap_or(0)
}

fn max_times(cold: &[(Lsn, ColdStream)]) -> std::collections::HashMap<Lsn, u64> {
    cold.iter().map(|(b, c)| (*b, c.max_time)).collect()
}

/// A stream as the store holds it, less its batches in RAM (a stream leaves RAM only once it has
/// none).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamSum {
    pub floor: Age,
    pub bytes: u64,
    /// Its writer logs with a lower epoch are deleted (0: never deleted).
    pub epoch_floor: u64,
    /// Its records below this LSN were given up (0: never).
    pub since: Lsn,
    /// Some of its writer logs are retired: each is a value of its own (`Db::retired`).
    pub retired: bool,
    pub cold: Vec<(Lsn, ColdStream)>,
    pub logs: Vec<LogSum>,
}

/// Up to where the summaries cover the log, and the store's other state then. Every record below
/// `cold_end` is in a summary. The records in `ram` (runs of LSNs: the store's batches in RAM)
/// were indexed and counted in the summaries and totals: a restart puts them back in RAM without
/// counting them again. Other records below `contiguous` were indexed and forgotten (retention, a
/// replacement, a second copy): a restart skips them. Records past those are replayed as new.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Checkpoint {
    pub cold_end: Lsn,
    pub contiguous: Lsn,
    pub ram: Vec<(Lsn, Lsn)>,
    pub floor: Lsn,
    /// Retained (batches, events, bytes), hot and dormant streams together.
    pub totals: (u64, u64, u64),
    /// Per absorbed segment (base, end), what every stream retains in it: dropping it subtracts
    /// these.
    pub segs: Vec<(Lsn, Lsn, (u64, u64, u64))>,
    pub dead: Vec<Lsn>,
    /// Repair's position in each peer's log: (peer, its incarnation, next LSN).
    pub peers: Vec<(u32, u64, u64)>,
    /// This node's boots, oldest first: (incarnation, where its log ended when it opened).
    pub boots: Vec<(u64, u64)>,
    /// What deletes doom (`Store::doomed`): the log up to each LSN holds bytes of a stream
    /// deleted at that time (ms), the LSNs rising and the times with them.
    pub doomed: Vec<(Lsn, u64)>,
    /// Since when (ms) the spares and the active segment's tail are to be scrubbed
    /// (`Store::residue`; 0: not).
    pub residue: u64,
}

struct W(Vec<u8>);

impl W {
    /// LEB128: seven bits a byte, low first, the top bit set on all but the last.
    fn u64(&mut self, mut x: u64) {
        // at most nine bytes before the last (a bound, not a condition: any change to the loop
        // still ends)
        for _ in 0..9 {
            if x < 0x80 {
                break;
            }
            self.0.push(x as u8 | 0x80);
            x >>= 7;
        }
        self.0.push(x as u8);
    }
    fn age(&mut self, a: Age) {
        for x in [a.0, a.1, a.2] {
            self.u64(x);
        }
    }
    fn str(&mut self, s: &str) {
        self.u64(s.len() as u64);
        self.0.extend_from_slice(s.as_bytes());
    }
    /// A log's dropped ranges (`LogSum::gone`): their count, then each one's bounds.
    fn ranges(&mut self, gone: &[(u64, u64)]) {
        self.u64(gone.len() as u64);
        for &(lo, hi) in gone {
            self.u64(lo);
            self.u64(hi);
        }
    }
    /// Seals the value: a CRC-32C of everything before it.
    fn done(mut self) -> Vec<u8> {
        let c = crc32c::crc32c(&self.0);
        self.0.extend_from_slice(&c.to_le_bytes());
        self.0
    }
}

/// A reader: a count is a u64 read like any other, nothing is allocated for it, and a count
/// past the bytes left fails its first short read.
struct R<'a>(&'a [u8]);

impl<'a> R<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n)?;
        self.0 = b;
        Some(a)
    }
    /// A number in its one LEB128 form: no longer than it needs, at most 64 bits.
    fn u64(&mut self) -> Option<u64> {
        // (the tenth byte ends it: past 1 it is refused, and 1 or less has no top bit)
        let (mut x, mut i) = (0, 0);
        loop {
            let b = self.take(1)?[0];
            if i == 9 && b > 1 || i > 0 && b == 0 {
                return None;
            }
            x |= u64::from(b & 0x7f) << (7 * i);
            if b < 0x80 {
                return Some(x);
            }
            i += 1;
        }
    }
    fn age(&mut self) -> Option<Age> {
        Some((self.u64()?, self.u64()?, self.u64()?))
    }
    fn str(&mut self) -> Option<String> {
        let n = usize::try_from(self.u64()?).ok()?;
        String::from_utf8(self.take(n)?.to_vec()).ok()
    }
    /// A log's dropped ranges: ascending and apart, each one not empty; anything else is damage.
    fn ranges(&mut self) -> Option<Vec<(u64, u64)>> {
        let (mut v, mut end) = (vec![], None);
        for _ in 0..self.u64()? {
            let (lo, hi) = (self.u64()?, self.u64()?);
            if lo >= hi || end.is_some_and(|e| lo <= e) {
                return None;
            }
            end = Some(hi);
            v.push((lo, hi));
        }
        Some(v)
    }
}

/// The value's version and its body, after its checksum and version are checked.
fn open(b: &[u8]) -> Option<(u8, R<'_>)> {
    open_in(b, OLDEST..=VERSION)
}

/// Why a summary or the checkpoint is refused, for the error that says so: the format it is
/// of, where its checksum holds and this node does not read that format, a log in the packs
/// store (`PACKED`), or damage.
fn why(b: &[u8]) -> String {
    match decode_in(b) {
        Some((_, true)) => PACKED.into(),
        _ => why_in(b, OLDEST),
    }
}

/// A summary of a log packed to the PCPK packs store, which no release reads since it went
/// (the design notes, O3): its batches below are in that store alone.
const PACKED: &str = "a writer log is \"packed\" to the packs store, which this release does \
     not read: object_store with tier: true took its place; run the release before to read it";

/// `why`, for a value whose oldest format read is `oldest`.
fn why_in(b: &[u8], oldest: u8) -> String {
    match open_in(b, 0..=u8::MAX) {
        Some((v, _)) if !(oldest..=VERSION).contains(&v) => {
            format!("format {v}: this node reads {oldest} to {VERSION}")
        }
        _ => "damaged".into(),
    }
}

fn open_in(b: &[u8], versions: std::ops::RangeInclusive<u8>) -> Option<(u8, R<'_>)> {
    let (body, crc) = b.split_at_checked(b.len().checked_sub(4)?)?;
    if crc32c::crc32c(body) != u32::from_le_bytes(crc.try_into().ok()?) {
        return None;
    }
    let (&v, rest) = body.split_first()?;
    versions.contains(&v).then_some((v, R(rest)))
}

/// Written as the oldest version that says it all (4: none retired; 6: no log with a range dropped apart from the rest; 7: no log out of order with
/// its top known): the releases before read it, so a node can be rolled back to them while
/// its logs need nothing newer. Never 9: what it adds, a log's own newest time, is rebuilt
/// from 8 (`rebuilt_newest`).
pub fn encode_stream(s: &StreamSum) -> Vec<u8> {
    let gone = s.logs.iter().any(|l| !l.gone.is_empty());
    let top = s.logs.iter().any(|l| l.top > 0);
    encode_stream_as(
        s,
        if top {
            8
        } else if gone {
            7
        } else if s.retired {
            6
        } else {
            4
        },
    )
}

/// The summary as `version` wrote it (the tests' older versions; a field a version did not
/// have is left out).
pub(crate) fn encode_stream_as(s: &StreamSum, version: u8) -> Vec<u8> {
    encode_packed(s, version, 0)
}

/// `encode_stream_as`, each log packed to `packed` from version 5 (the tests' summaries of the
/// packs store's logs, `PACKED`; 0: none).
fn encode_packed(s: &StreamSum, version: u8, packed: u64) -> Vec<u8> {
    // room for a stream of one log in one segment: no regrowth
    let mut w = W(Vec::with_capacity(256));
    w.0.push(version);
    w.age(s.floor);
    w.u64(s.bytes);
    w.u64(s.epoch_floor);
    w.u64(s.since);
    if version >= 6 {
        w.u64(s.retired as u64);
    }
    w.u64(s.cold.len() as u64);
    for (base, c) in &s.cold {
        for x in [*base, c.end, c.batches, c.events, c.bytes, c.max_time] {
            w.u64(x);
        }
        w.age(c.min);
    }
    w.u64(s.logs.len() as u64);
    for l in &s.logs {
        w.str(&l.writer);
        for x in [l.epoch, l.trimmed, l.contig, l.high, l.ooo as u64] {
            w.u64(x);
        }
        if version >= 5 {
            w.u64(packed);
        }
        if version >= 8 {
            w.u64(l.top);
        }
        if version >= 9 {
            w.u64(l.newest);
        }
        w.u64(l.cold.len() as u64);
        for c in &l.cold {
            for x in [c.base, c.lo, c.hi] {
                w.u64(x);
            }
        }
        if version >= 7 {
            w.ranges(&l.gone);
        }
    }
    w.done()
}

/// A summary, None where it does not decode or a log of it is packed (`PACKED`).
pub fn decode_stream(b: &[u8]) -> Option<StreamSum> {
    decode_in(b).filter(|(_, packed)| !packed).map(|(s, _)| s)
}

/// The summary, and whether a log of it is packed.
fn decode_in(b: &[u8]) -> Option<(StreamSum, bool)> {
    let (version, mut r) = open(b)?;
    let mut packed = false;
    let mut s = StreamSum {
        floor: r.age()?,
        bytes: r.u64()?,
        epoch_floor: r.u64()?,
        since: r.u64()?,
        retired: version >= 6 && flag(&mut r)?,
        ..Default::default()
    };
    for _ in 0..r.u64()? {
        let base = r.u64()?;
        let c = ColdStream {
            end: r.u64()?,
            batches: r.u64()?,
            events: r.u64()?,
            bytes: r.u64()?,
            max_time: r.u64()?,
            min: r.age()?,
        };
        s.cold.push((base, c));
    }
    for _ in 0..r.u64()? {
        let mut l = LogSum {
            writer: r.str()?,
            epoch: r.u64()?,
            trimmed: r.u64()?,
            contig: r.u64()?,
            high: r.u64()?,
            ooo: r.u64()? != 0,
            // (after it, from 5, the sequence the log is packed to: `PACKED` if any)
            top: {
                packed |= version >= 5 && r.u64()? > 0;
                if version < 8 { 0 } else { r.u64()? }
            },
            newest: if version < 9 { 0 } else { r.u64()? },
            gone: vec![],
            cold: vec![],
        };
        for _ in 0..r.u64()? {
            l.cold.push(Cold {
                base: r.u64()?,
                lo: r.u64()?,
                hi: r.u64()?,
            });
        }
        if version >= 7 {
            l.gone = r.ranges()?;
        }
        s.logs.push(l);
    }
    if version < 9 {
        let cold = max_times(&s.cold);
        s.logs
            .iter_mut()
            .for_each(|l| l.newest = rebuilt_newest(&cold, l));
    }
    r.0.is_empty().then_some((s, packed))
}

/// A flag: 0 or 1, nothing else.
fn flag(r: &mut R<'_>) -> Option<bool> {
    match r.u64()? {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

/// A retired writer log (`RETIRED`): its writer log's frontier, and the LSN its stream was given
/// up below when it retired (`StreamSum::since`: a later one voids it). It holds nothing: no
/// range in a segment.
pub fn encode_retired(l: &LogSum, since: Lsn) -> Vec<u8> {
    let mut w = W(Vec::with_capacity(32 + l.writer.len() + 16 * l.gone.len()));
    w.0.push(if l.gone.is_empty() {
        1
    } else {
        RETIRED_VERSION
    });
    w.str(&l.writer);
    for x in [l.epoch, l.trimmed, l.contig, l.high, l.ooo as u64, since] {
        w.u64(x);
    }
    if !l.gone.is_empty() {
        w.ranges(&l.gone);
    }
    w.done()
}

pub fn decode_retired(b: &[u8]) -> Option<(LogSum, Lsn)> {
    let (version, mut r) = open_in(b, 1..=RETIRED_VERSION)?;
    let mut l = LogSum {
        writer: r.str()?,
        epoch: r.u64()?,
        trimmed: r.u64()?,
        contig: r.u64()?,
        high: r.u64()?,
        ooo: flag(&mut r)?,
        cold: vec![],
        top: 0,
        // (it holds nothing)
        newest: 0,
        gone: vec![],
    };
    let since = r.u64()?;
    if version >= 2 {
        // (none is written as version 1)
        l.gone = Some(r.ranges()?).filter(|g| !g.is_empty())?;
    }
    r.0.is_empty().then_some((l, since))
}

/// Version 11 (`VERSION`): the releases before refuse it, as they would miss the owned
/// streams and the placement the database now holds. Laid out as 8 is.
pub fn encode_checkpoint(c: &Checkpoint) -> Vec<u8> {
    let mut w = W(vec![VERSION]);
    for x in [
        c.cold_end,
        c.contiguous,
        c.floor,
        c.totals.0,
        c.totals.1,
        c.totals.2,
    ] {
        w.u64(x);
    }
    w.u64(c.ram.len() as u64);
    for &(a, b) in &c.ram {
        w.u64(a);
        w.u64(b);
    }
    w.u64(c.dead.len() as u64);
    for &x in &c.dead {
        w.u64(x);
    }
    w.u64(c.segs.len() as u64);
    for &(base, end, (b, e, n)) in &c.segs {
        for x in [base, end, b, e, n] {
            w.u64(x);
        }
    }
    w.u64(c.peers.len() as u64);
    for &(p, inc, next) in &c.peers {
        for x in [p as u64, inc, next] {
            w.u64(x);
        }
    }
    w.u64(c.boots.len() as u64);
    for &(inc, lsn) in &c.boots {
        w.u64(inc);
        w.u64(lsn);
    }
    w.u64(c.doomed.len() as u64);
    for &(lsn, at) in &c.doomed {
        w.u64(lsn);
        w.u64(at);
    }
    w.u64(c.residue);
    w.done()
}

pub fn decode_checkpoint(b: &[u8]) -> Option<Checkpoint> {
    let (v, mut r) = open(b)?;
    let mut c = Checkpoint {
        cold_end: r.u64()?,
        contiguous: r.u64()?,
        floor: r.u64()?,
        totals: (r.u64()?, r.u64()?, r.u64()?),
        ..Default::default()
    };
    for _ in 0..r.u64()? {
        c.ram.push((r.u64()?, r.u64()?));
    }
    for _ in 0..r.u64()? {
        c.dead.push(r.u64()?);
    }
    for _ in 0..r.u64()? {
        c.segs
            .push((r.u64()?, r.u64()?, (r.u64()?, r.u64()?, r.u64()?)));
    }
    for _ in 0..r.u64()? {
        let p = u32::try_from(r.u64()?).ok()?;
        c.peers.push((p, r.u64()?, r.u64()?));
    }
    for _ in 0..r.u64()? {
        c.boots.push((r.u64()?, r.u64()?));
    }
    if v >= 8 {
        for _ in 0..r.u64()? {
            c.doomed.push((r.u64()?, r.u64()?));
        }
        c.residue = r.u64()?;
    }
    r.0.is_empty().then_some(c)
}

type Table = redb::ReadOnlyTable<&'static str, &'static [u8]>;

/// What the handles of one database share.
struct Shared {
    db: redb::Database,
    /// The streams table as of the last commit, kept open between reads (a read transaction
    /// per wake costs more than the read); dropped at each commit, so old pages are freed.
    table: Mutex<Option<Table>>,
    /// Test fault injection: "summary:before_commit" fails a commit before it writes anything,
    /// "summary:after_commit" right after it is durable, "summary:read" every read.
    fail_at: Mutex<Option<&'static str>>,
    /// Summaries read (tests: what a restart costs).
    reads: std::sync::atomic::AtomicU64,
    /// The node's fatal flag (its log's, `Wal::fatal`), which a failed write sets (`fence_with`).
    fence: Mutex<Option<Arc<std::sync::atomic::AtomicBool>>>,
}

/// The summaries of dormant streams and the checkpoint.
pub struct Db(Option<Arc<Shared>>);

/// The databases open in this process, by path.
static OPEN: Registry<Shared> = Registry(parking_lot::Mutex::new(vec![]));

/// redb databases open in this process, by path: a node opened again in the process (a test's
/// restart) shares the one a node still closing holds (its last tasks keep it), as its segment
/// log does, since redb locks the file against a second open. The summaries' `Db` and the
/// owned streams' `Copies` keep one each.
pub(crate) struct Registry<T>(
    pub(crate) parking_lot::Mutex<Vec<(std::path::PathBuf, std::sync::Weak<T>)>>,
);

impl<T> Registry<T> {
    /// The database open at `path`, or `create`'s, kept for the next open.
    pub(crate) fn open<E>(
        &self,
        path: &std::path::Path,
        create: impl FnOnce() -> std::result::Result<T, E>,
    ) -> std::result::Result<Arc<T>, E> {
        let mut open = self.0.lock();
        open.retain(|(_, d)| d.strong_count() > 0);
        if let Some(d) = open
            .iter()
            .find(|(p, _)| p == path)
            .and_then(|(_, d)| d.upgrade())
        {
            return Ok(d);
        }
        let d = Arc::new(create()?);
        open.push((path.to_path_buf(), Arc::downgrade(&d)));
        Ok(d)
    }

    /// Drops a handle under the lock of the opens: the last one closes the database before an
    /// open can look, which then finds the file free, never still locked by a close on another
    /// thread (CI on an earlier change: a node opened again right after its shutdown).
    pub(crate) fn close(&self, handle: Option<Arc<T>>) {
        let _open = self.0.lock();
        drop(handle);
    }
}

/// A write of `db` whose commit takes the allocator's state with it: a kill costs the next
/// open no walk of the whole file (redb's quick repair).
pub(crate) fn write(
    db: &redb::Database,
) -> std::result::Result<redb::WriteTransaction, redb::TransactionError> {
    let mut tx = db.begin_write()?;
    tx.set_quick_repair(true);
    Ok(tx)
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn err(e: impl std::fmt::Display) -> String {
    format!("streams database: {e}")
}

impl Drop for Db {
    /// (`Registry::close`)
    fn drop(&mut self) {
        OPEN.close(self.0.take());
    }
}

impl Db {
    /// Opens (or creates) the database at `path`, with a page cache of at most `cache` bytes.
    /// The file is locked while open, against other processes; in this process an open shares
    /// the database a node still closing holds (its last tasks keep it), as its segment log does.
    pub fn open(path: &std::path::Path, cache: usize) -> Result<Db> {
        let create = || -> Result<Shared> {
            let mut b = redb::Database::builder();
            let s = Db::shared(b.set_cache_size(cache).create(path).map_err(err)?)?;
            // (the file's directory entry, durable before a checkpoint is: Directory entries are
            // durable; lost, the next start rebuilds its summaries from the log, retention floors and
            // all, but not the owned streams' copies or a cluster's placement, 11 on: a rebuild
            // that finds owner logs is refused, `LocalNode::open_any`)
            let dir = path.parent().unwrap_or(".".as_ref());
            std::fs::File::open(dir)
                .and_then(|d| d.sync_all())
                .map_err(err)?;
            Ok(s)
        };
        Ok(Db(Some(OPEN.open(path, create)?)))
    }

    /// Both tables exist from the start: no read meets a missing one.
    fn shared(db: redb::Database) -> Result<Shared> {
        // (with the allocator's state, as every commit: a kill before the start's checkpoint
        // must not cost the next start a walk of the whole file)
        let tx = write(&db).map_err(err)?;
        tx.open_table(STREAMS).map_err(err)?;
        tx.open_table(META).map_err(err)?;
        tx.open_table(RETIRED).map_err(err)?;
        tx.open_table(REMOTE).map_err(err)?;
        tx.open_table(PACK_NAMES).map_err(err)?;
        tx.open_table(crate::owned::TABLE).map_err(err)?;
        tx.open_table(COMPACT).map_err(err)?;
        tx.commit().map_err(err)?;
        let (table, fail_at, reads, fence) = Default::default();
        Ok(Shared {
            db,
            table,
            fail_at,
            reads,
            fence,
        })
    }

    /// A database in RAM (a store without a data directory: tests and tools).
    pub fn memory() -> Db {
        let db = redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .expect("an in-memory database opens");
        Db(Some(Arc::new(Db::shared(db).expect("its tables"))))
    }

    /// A database in RAM, kept as the one open at `path` (a node started there shares it,
    /// `Registry`), whose fsyncs fail while `fail` is set, as a disk's would (tests).
    #[cfg(test)]
    pub(crate) fn open_failing(
        path: &std::path::Path,
        fail: Arc<std::sync::atomic::AtomicBool>,
    ) -> Db {
        #[derive(Debug)]
        struct Failing(
            redb::backends::InMemoryBackend,
            Arc<std::sync::atomic::AtomicBool>,
        );
        impl redb::StorageBackend for Failing {
            fn len(&self) -> std::io::Result<u64> {
                self.0.len()
            }
            fn read(&self, at: u64, out: &mut [u8]) -> std::io::Result<()> {
                self.0.read(at, out)
            }
            fn set_len(&self, len: u64) -> std::io::Result<()> {
                self.0.set_len(len)
            }
            fn sync_data(&self) -> std::io::Result<()> {
                match self.1.load(std::sync::atomic::Ordering::Acquire) {
                    true => Err(std::io::Error::from_raw_os_error(5)), // EIO
                    false => self.0.sync_data(),
                }
            }
            fn write(&self, at: u64, data: &[u8]) -> std::io::Result<()> {
                self.0.write(at, data)
            }
        }
        let create = || {
            let b = redb::backends::InMemoryBackend::new();
            let db = redb::Database::builder().create_with_backend(Failing(b, fail));
            Db::shared(db.map_err(err)?)
        };
        Db(Some(OPEN.open(path, create).unwrap()))
    }

    fn s(&self) -> &Shared {
        self.0.as_ref().expect("held until dropped")
    }

    /// Another handle to the same database (a store reopened over it in this process).
    pub fn share(&self) -> Db {
        Db(self.0.clone())
    }

    /// Sets the fault every handle of this database injects (tests).
    pub fn set_failpoint(&self, at: Option<&'static str>) {
        *lock(&self.s().fail_at) = at;
    }

    pub fn with_failpoint(self, at: Option<&'static str>) -> Db {
        self.set_failpoint(at);
        self
    }

    fn fault(&self, at: &'static str) -> Result<()> {
        match *lock(&self.s().fail_at) == Some(at) {
            true => Err(err(format!("failpoint {at}"))),
            false => Ok(()),
        }
    }

    /// A failed write fences the node with `fatal` (its log's flag): redb latches the failure
    /// (every later commit and read of the file fails), and a commit whose fsync failed may
    /// have lost what it wrote, as a log's may (Ack means durable). The node exits (70) and
    /// recovers from its log at the next start.
    pub fn fence_with(&self, fatal: Arc<std::sync::atomic::AtomicBool>) {
        *lock(&self.s().fence) = Some(fatal);
    }

    fn fenced<T, E>(&self, r: std::result::Result<T, E>) -> std::result::Result<T, E> {
        if r.is_err()
            && let Some(f) = &*lock(&self.s().fence)
        {
            f.store(true, std::sync::atomic::Ordering::Release);
        }
        r
    }

    /// A write of the database (`write`); a storage failure fences the node (`fence_with`).
    pub(crate) fn write(
        &self,
    ) -> std::result::Result<redb::WriteTransaction, redb::TransactionError> {
        let r = write(self.redb());
        match r {
            Err(redb::TransactionError::Storage(_)) => self.fenced(r),
            r => r,
        }
    }

    /// `tx` committed, durably; a failure fences the node (`fence_with`).
    pub(crate) fn durable(
        &self,
        tx: redb::WriteTransaction,
    ) -> std::result::Result<(), redb::CommitError> {
        self.fenced(tx.commit())
    }

    /// The database itself (the owned streams' copies, `owned::Copies`, share it).
    pub(crate) fn redb(&self) -> &redb::Database {
        &self.s().db
    }

    /// Carries a file of a node before version 11 into the database, once (`owned::Copies::open`,
    /// icecore-cluster's placement): `put` writes what it held in one durable commit, then the
    /// file is removed and its directory synced (Directory entries are durable). A crash before
    /// the removal finds the file again at the next start, which writes the same again.
    pub(crate) fn carry(
        &self,
        file: &std::path::Path,
        put: impl FnOnce(&redb::WriteTransaction) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let [before, after, removed] = CARRY_STEPS;
        let tx = self.write()?;
        put(&tx)?;
        self.fault(before).map_err(anyhow::Error::msg)?;
        self.durable(tx)?;
        self.fault(after).map_err(anyhow::Error::msg)?;
        std::fs::remove_file(file).with_context(|| format!("removing {}", file.display()))?;
        self.fault(removed).map_err(anyhow::Error::msg)?;
        let dir = file.parent().unwrap_or(".".as_ref());
        std::fs::File::open(dir)?.sync_all()?;
        tracing::info!("{} carried into the streams database", file.display());
        Ok(())
    }

    /// The list of nodes a cluster adopted, as icecore-cluster encodes it (`set_placement`).
    pub fn placement(&self) -> anyhow::Result<Option<Vec<u8>>> {
        let tx = self.redb().begin_read()?;
        let got = tx.open_table(META)?.get(PLACEMENT)?;
        Ok(got.map(|v| v.value().to_vec()))
    }

    /// Stores the list of nodes a cluster adopted, durably before it returns.
    pub fn set_placement(&self, b: &[u8]) -> anyhow::Result<()> {
        self.fault("placement:write").map_err(anyhow::Error::msg)?;
        let tx = self.write()?;
        tx.open_table(META)?.insert(PLACEMENT, b)?;
        Ok(self.durable(tx)?)
    }

    /// `set_placement` of `b`, which `file` (a `placement.json` of a node before 11) held, then
    /// the file removed (`carry`).
    pub fn carry_placement(&self, file: &std::path::Path, b: &[u8]) -> anyhow::Result<()> {
        self.carry(file, |tx| {
            tx.open_table(META)?.insert(PLACEMENT, b)?;
            Ok(())
        })
    }

    /// A compacted stream's snapshot (`node::encode_snapshot`), if one was written.
    pub fn snapshot(&self, stream: &str) -> anyhow::Result<Option<Vec<u8>>> {
        let tx = self.redb().begin_read()?;
        let got = tx.open_table(COMPACT)?.get(stream)?;
        Ok(got.map(|v| v.value().to_vec()))
    }

    /// `set_snapshots` of `stream`'s snapshot `b`, which `file` (a `compact/<hex>.snap` of a
    /// node before 12) held, then the file removed (`carry`).
    pub fn carry_snapshot(
        &self,
        file: &std::path::Path,
        stream: &str,
        b: &[u8],
    ) -> anyhow::Result<()> {
        self.carry(file, |tx| {
            tx.open_table(COMPACT)?.insert(stream, b)?;
            Ok(())
        })
    }

    /// Writes the compacted streams' snapshots, in one commit, durably before it returns.
    pub fn set_snapshots(&self, snaps: &[(String, Vec<u8>)]) -> anyhow::Result<()> {
        let tx = self.write()?;
        {
            let mut t = tx.open_table(COMPACT)?;
            for (s, b) in snaps {
                t.insert(s.as_str(), b.as_slice())?;
            }
        }
        self.fault("snapshots:before_commit")
            .map_err(anyhow::Error::msg)?;
        Ok(self.durable(tx)?)
    }

    /// Summaries read by every handle of this database so far (tests).
    #[cfg(any(test, feature = "test-util"))]
    pub fn reads(&self) -> u64 {
        self.s().reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The stream's summary, if it has one.
    pub fn stream(&self, stream: &str) -> Result<Option<StreamSum>> {
        self.fault("summary:read")?;
        (self.s().reads).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut t = lock(&self.s().table);
        if t.is_none() {
            *t = Some(
                self.s()
                    .db
                    .begin_read()
                    .map_err(err)?
                    .open_table(STREAMS)
                    .map_err(err)?,
            );
        }
        let got = t.as_ref().expect("opened").get(stream).map_err(err)?;
        let refused = |b: &[u8]| {
            err(format!(
                "the summary of stream {stream:?} does not decode ({})",
                why(b)
            ))
        };
        got.map(|v| decode_stream(v.value()).ok_or_else(|| refused(v.value())))
            .transpose()
    }

    pub fn checkpoint(&self) -> Result<Option<Checkpoint>> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let got = tx
            .open_table(META)
            .map_err(err)?
            .get(CHECKPOINT)
            .map_err(err)?;
        let refused = |b: &[u8]| err(format!("the checkpoint does not decode ({})", why(b)));
        got.map(|v| decode_checkpoint(v.value()).ok_or_else(|| refused(v.value())))
            .transpose()
    }

    /// Visits every stream's summary that decodes, then refuses those that did not, each
    /// named: one does not hide the streams after it from a walk of them all (a node's
    /// inventory, retention's cut), and none is passed over in silence.
    pub fn each(&self, mut f: impl FnMut(&str, StreamSum)) -> Result<()> {
        self.fault("summary:read")?;
        let tx = self.s().db.begin_read().map_err(err)?;
        let mut refused = vec![];
        for kv in tx.open_table(STREAMS).map_err(err)?.iter().map_err(err)? {
            let (k, v) = kv.map_err(err)?;
            match decode_stream(v.value()) {
                Some(s) => f(k.value(), s),
                None => refused.push(format!("{:?} ({})", k.value(), why(v.value()))),
            }
        }
        match refused.is_empty() {
            true => Ok(()),
            false => Err(err(format!(
                "summaries that do not decode, passed over: {}",
                refused.join(", ")
            ))),
        }
    }

    /// Visits the summaries of the streams named after `after` in order, until `f` says
    /// stop (false). `streams` listing: the table is ordered by name.
    pub fn after(&self, after: &str, mut f: impl FnMut(&str, StreamSum) -> bool) -> Result<()> {
        self.fault("summary:read")?;
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(STREAMS).map_err(err)?;
        let range = (std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded);
        for kv in t.range::<&str>(range).map_err(err)? {
            let (k, v) = kv.map_err(err)?;
            (self.s().reads).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let refused = || {
                err(format!(
                    "the summary of {:?} does not decode ({})",
                    k.value(),
                    why(v.value())
                ))
            };
            if !f(k.value(), decode_stream(v.value()).ok_or_else(refused)?) {
                break;
            }
        }
        Ok(())
    }

    /// How many streams have a summary.
    pub fn streams(&self) -> Result<u64> {
        let tx = self.s().db.begin_read().map_err(err)?;
        tx.open_table(STREAMS).map_err(err)?.len().map_err(err)
    }

    /// The retired writer log of this key (`proto::encode_log_key`), and the LSN its stream was
    /// given up below then.
    pub fn retired(&self, key: &[u8]) -> Result<Option<(LogSum, Lsn)>> {
        self.fault("summary:read")?;
        let tx = self.s().db.begin_read().map_err(err)?;
        let got = tx.open_table(RETIRED).map_err(err)?.get(key).map_err(err)?;
        let refused = || err("a retired writer log does not decode (a newer format?)");
        got.map(|v| decode_retired(v.value()).ok_or_else(refused))
            .transpose()
    }

    /// The retired writer logs whose keys start with `prefix` (a stream's: its name as the key
    /// begins with it; every one: empty), each with the key's stream.
    pub fn retired_from(&self, prefix: &[u8]) -> Result<Vec<(String, LogSum, Lsn)>> {
        self.fault("summary:read")?;
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(RETIRED).map_err(err)?;
        let mut out = vec![];
        for kv in t.range::<&[u8]>(prefix..).map_err(err)? {
            let (k, v) = kv.map_err(err)?;
            if !k.value().starts_with(prefix) {
                break;
            }
            let refused = || err("a retired writer log does not decode (a newer format?)");
            let id = crate::proto::decode_log_key(k.value()).map_err(|_| refused())?;
            let (l, since) = decode_retired(v.value()).ok_or_else(refused)?;
            out.push((id.stream, l, since));
        }
        Ok(out)
    }

    /// The rows of `REMOTE` of `log` whose chunk ends are within `lo..=hi`, in order (`rev`:
    /// backwards), all of them or the `first`.
    fn remote_range(
        &self,
        log: &crate::proto::LogId,
        (lo, hi): (u64, u64),
        rev: bool,
        first: bool,
    ) -> Result<Vec<(u64, Remote)>> {
        // (from the log's key to its key: never into another log's keys)
        let key = crate::proto::encode_log_key(log);
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(REMOTE).map_err(err)?;
        let mut it = t.range((&key[..], lo)..=(&key[..], hi)).map_err(err)?;
        let mut out = vec![];
        while let Some(kv) = if rev { it.next_back() } else { it.next() } {
            let (k, v) = kv.map_err(err)?;
            let refused = || {
                let why = why_in(v.value(), REMOTE_OLDEST);
                err(format!(
                    "a row of REMOTE of {log:?} does not decode ({why})"
                ))
            };
            out.push((k.value().1, decode_remote(v.value()).ok_or_else(refused)?));
            if first {
                break;
            }
        }
        Ok(out)
    }

    /// The chunks the store holds of `log`, by their ends.
    pub fn remote_rows(&self, log: &crate::proto::LogId) -> Result<Vec<(u64, Remote)>> {
        self.remote_range(log, (0, u64::MAX), false, false)
    }

    /// The row of `log` ending at `to`.
    pub fn remote_row(&self, log: &crate::proto::LogId, to: u64) -> Result<Option<Remote>> {
        let got = self.remote_range(log, (to, to), false, true)?;
        Ok(got.into_iter().next().map(|r| r.1))
    }

    /// The chunk holding sequence `seq` of `log`: the first that ends past it, if it begins
    /// at or below it.
    pub fn remote_at(&self, log: &crate::proto::LogId, seq: u64) -> Result<Option<(u64, Remote)>> {
        Ok(self.remote_after(log, seq)?.filter(|(_, r)| r.from <= seq))
    }

    /// The first chunk of `log` that ends past `seq` (a cold read's: one past it where the
    /// store's log begins above `seq`).
    pub fn remote_after(
        &self,
        log: &crate::proto::LogId,
        seq: u64,
    ) -> Result<Option<(u64, Remote)>> {
        let got = self.remote_range(log, (seq.saturating_add(1), u64::MAX), false, true)?;
        Ok(got.into_iter().next())
    }

    /// Where the first and the last chunk the store holds of `log` end; None: it holds none.
    pub fn remote_ends(&self, log: &crate::proto::LogId) -> Result<Option<(u64, u64)>> {
        let first = self.remote_range(log, (0, u64::MAX), false, true)?;
        let last = self.remote_range(log, (0, u64::MAX), true, true)?;
        Ok(first.first().zip(last.first()).map(|(f, l)| (f.0, l.0)))
    }

    /// The logs `REMOTE` holds rows of whose keys begin with `prefix` (a stream's: its name's
    /// length and its name; every one: empty), a seek each.
    pub fn remote_logs(&self, prefix: &[u8]) -> Result<Vec<crate::proto::LogId>> {
        use std::ops::Bound::*;
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(REMOTE).map_err(err)?;
        let (mut out, mut from) = (vec![], (prefix.to_vec(), 0, false));
        loop {
            let at = (&from.0[..], from.1);
            let start = if from.2 { Excluded(at) } else { Included(at) };
            let mut it = t.range::<(&[u8], u64)>((start, Unbounded)).map_err(err)?;
            let Some(kv) = it.next() else { break };
            let key = kv.map_err(err)?.0.value().0.to_vec();
            if !key.starts_with(prefix) {
                break;
            }
            let log = crate::proto::decode_log_key(&key)
                .map_err(|_| err("a key of REMOTE is no log's"))?;
            out.push(log);
            from = (key, u64::MAX, true);
        }
        Ok(out)
    }

    /// The pack `REMOTE` names by `id`.
    pub fn pack_name(&self, id: u32) -> Result<Option<String>> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let got = tx
            .open_table(PACK_NAMES)
            .map_err(err)?
            .get(id)
            .map_err(err)?;
        let refused = |b: &[u8]| {
            err(format!(
                "a pack's name does not decode ({})",
                why_in(b, REMOTE_OLDEST)
            ))
        };
        got.map(|v| decode_pack_name(v.value()).ok_or_else(|| refused(v.value())))
            .transpose()
    }

    /// Every pack `REMOTE` names, by its number.
    pub fn pack_names(&self) -> Result<Vec<(u32, String)>> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let mut out = vec![];
        for kv in tx
            .open_table(PACK_NAMES)
            .map_err(err)?
            .iter()
            .map_err(err)?
        {
            let (k, v) = kv.map_err(err)?;
            let refused = || {
                err(format!(
                    "a pack's name does not decode ({})",
                    why_in(v.value(), REMOTE_OLDEST)
                ))
            };
            out.push((k.value(), decode_pack_name(v.value()).ok_or_else(refused)?));
        }
        Ok(out)
    }

    /// The number the next pack named takes: one past the highest named.
    pub fn next_pack(&self) -> Result<u32> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(PACK_NAMES).map_err(err)?;
        let last = t.last().map_err(err)?;
        Ok(last.map_or(0, |(k, _)| k.value() + 1))
    }

    /// Names packs (`names`) and forgets others (`dropped`), and records rows of `REMOTE`
    /// (`rows`: each log, chunk end and row; None drops it), in one durable transaction.
    pub fn remote_commit(
        &self,
        names: &[(u32, String)],
        dropped: &[u32],
        rows: &[(crate::proto::LogId, u64, Option<Remote>)],
    ) -> Result<()> {
        let tx = self.write().map_err(err)?;
        {
            let mut n = tx.open_table(PACK_NAMES).map_err(err)?;
            for id in dropped {
                n.remove(id).map_err(err)?;
            }
            for (id, name) in names {
                n.insert(id, encode_pack_name(name).as_slice())
                    .map_err(err)?;
            }
            let mut t = tx.open_table(REMOTE).map_err(err)?;
            for (log, to, r) in rows {
                let key = crate::proto::encode_log_key(log);
                match r {
                    Some(r) => t
                        .insert((&key[..], *to), encode_remote(r).as_slice())
                        .map(drop),
                    None => t.remove((&key[..], *to)).map(drop),
                }
                .map_err(err)?;
            }
        }
        self.durable(tx).map_err(err)
    }

    /// Whether a look at all the object store holds went through on this disk (`set_adopted`):
    /// `REMOTE` then names what the store holds of the logs the node holds, after a restart
    /// too (what passes put since is recorded as they put it). A disk new to the store (a node
    /// replaced empty) has had none.
    pub fn adopted(&self) -> Result<bool> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let got = tx.open_table(META).map_err(err)?.get(ADOPTED);
        Ok(got.map_err(err)?.is_some())
    }

    /// A look at all the object store holds went through (`tier::Uploader::adopt`, or every
    /// destination's in icecore-cluster's archive): recorded once, durable.
    pub fn set_adopted(&self) -> Result<()> {
        if self.adopted()? {
            return Ok(());
        }
        let tx = self.write().map_err(err)?;
        tx.open_table(META)
            .map_err(err)?
            .insert(ADOPTED, &[][..])
            .map_err(err)?;
        self.durable(tx).map_err(err)
    }

    /// A row's bytes and a pack name's as they are (a test's: of another format).
    #[cfg(test)]
    pub(crate) fn remote_put_raw(&self, log: &crate::proto::LogId, to: u64, b: &[u8]) {
        let tx = write(&self.s().db).unwrap();
        {
            let mut t = tx.open_table(REMOTE).unwrap();
            let key = crate::proto::encode_log_key(log);
            t.insert((&key[..], to), b).unwrap();
            tx.open_table(PACK_NAMES).unwrap().insert(1, b).unwrap();
        }
        tx.commit().unwrap();
    }

    /// Writes the summaries (encoded), the retired writer logs (key, encoded) and the
    /// checkpoint in one durable transaction.
    pub fn commit(
        &self,
        c: &Checkpoint,
        streams: &[(String, Vec<u8>)],
        retired: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<()> {
        self.fault("summary:before_commit")?;
        let tx = self.write().map_err(err)?;
        {
            let mut t = tx.open_table(STREAMS).map_err(err)?;
            for (k, v) in streams {
                t.insert(k.as_str(), v.as_slice()).map_err(err)?;
            }
            let mut r = tx.open_table(RETIRED).map_err(err)?;
            for (k, v) in retired {
                r.insert(k.as_slice(), v.as_slice()).map_err(err)?;
            }
            let mut m = tx.open_table(META).map_err(err)?;
            m.insert(CHECKPOINT, encode_checkpoint(c).as_slice())
                .map_err(err)?;
        }
        self.durable(tx).map_err(err)?;
        *lock(&self.s().table) = None;
        self.fault("summary:after_commit")
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: a store opened again in the process (a test's restart) opens the database while
    /// the last handle of the old one may be closing on another thread: the open must share
    /// it or find it closed, never find the file still locked (`Registry::close`, CI on an earlier change).
    #[test]
    fn an_open_while_the_last_handle_closes_finds_the_database() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("streams.redb");
        for _ in 0..1000 {
            let old = Db::open(&p, 1 << 20).unwrap();
            let closing = std::thread::spawn(move || drop(old));
            let again = Db::open(&p, 1 << 20);
            closing.join().unwrap();
            again.unwrap();
        }
    }

    fn age() -> impl Strategy<Value = Age> {
        (any::<u64>(), any::<u64>(), any::<u64>())
    }

    fn stream() -> impl Strategy<Value = StreamSum> {
        let cold = (any::<u64>(), prop::array::uniform5(any::<u64>()), age()).prop_map(
            |(base, x, min)| {
                let c = ColdStream {
                    end: x[0],
                    batches: x[1],
                    events: x[2],
                    bytes: x[3],
                    max_time: x[4],
                    min,
                };
                (base, c)
            },
        );
        // ascending and apart: every other bound starts a range
        let gone = prop::collection::btree_set(any::<u64>(), 0..7).prop_map(|b| {
            let b: Vec<u64> = b.into_iter().collect();
            b.chunks_exact(2).map(|p| (p[0], p[1])).collect::<Vec<_>>()
        });
        let log = (
            ".{0,12}",
            prop::array::uniform5(any::<u64>()),
            any::<bool>(),
            prop::collection::vec(prop::array::uniform3(any::<u64>()), 0..4),
            gone,
            prop_oneof![Just(0u64), any::<u64>()],
            prop_oneof![Just(0u64), any::<u64>(), Just(u64::MAX)],
        )
            .prop_map(|(writer, x, ooo, cold, gone, top, newest)| LogSum {
                writer,
                epoch: x[0],
                trimmed: x[1],
                contig: x[2],
                high: x[3],
                ooo,
                gone,
                top,
                newest,
                cold: cold
                    .into_iter()
                    .map(|c| Cold {
                        base: c[0],
                        lo: c[1],
                        hi: c[2],
                    })
                    .collect(),
            });
        (
            age(),
            any::<u64>(),
            any::<u64>(),
            any::<u64>(),
            prop::collection::vec(cold, 0..4),
            prop::collection::vec(log, 0..4),
            any::<bool>(),
        )
            .prop_map(
                |(floor, bytes, epoch_floor, since, cold, mut logs, retired)| {
                    // (some of a log's segments the stream's: what its newest time is rebuilt from)
                    for (l, (base, _)) in logs.iter_mut().zip(&cold) {
                        if let Some(c) = l.cold.first_mut() {
                            c.base = *base;
                        }
                    }
                    StreamSum {
                        floor,
                        bytes,
                        epoch_floor,
                        since,
                        retired,
                        cold,
                        logs,
                    }
                },
            )
    }

    fn checkpoint() -> impl Strategy<Value = Checkpoint> {
        let v = || prop::collection::vec(any::<u64>(), 0..5);
        (
            prop::array::uniform6(any::<u64>()),
            prop::collection::vec((any::<u64>(), any::<u64>()), 0..4),
            v(),
            prop::collection::vec(
                (
                    any::<u64>(),
                    any::<u64>(),
                    prop::array::uniform3(any::<u64>()),
                ),
                0..4,
            ),
            prop::collection::vec((any::<u32>(), any::<u64>(), any::<u64>()), 0..4),
            prop::collection::vec((any::<u64>(), any::<u64>()), 0..4),
            (
                prop::collection::vec((any::<u64>(), any::<u64>()), 0..3),
                prop_oneof![Just(0u64), any::<u64>()],
            ),
        )
            .prop_map(
                |(x, ram, dead, segs, peers, boots, (doomed, residue))| Checkpoint {
                    cold_end: x[0],
                    contiguous: x[1],
                    floor: x[2],
                    totals: (x[3], x[4], x[5]),
                    ram,
                    dead,
                    segs: segs
                        .into_iter()
                        .map(|(b, e, t)| (b, e, (t[0], t[1], t[2])))
                        .collect(),
                    peers,
                    boots,
                    doomed,
                    residue,
                },
            )
    }

    /// `s` as it reads back: each log's newest time as its segments say.
    fn read_as(mut s: StreamSum) -> StreamSum {
        let cold = max_times(&s.cold);
        s.logs
            .iter_mut()
            .for_each(|l| l.newest = rebuilt_newest(&cold, l));
        s
    }

    /// Every way of damaging `b`: each byte flipped, cut at each length, a byte more.
    fn damaged(b: &[u8]) -> Vec<Vec<u8>> {
        let mut out: Vec<Vec<u8>> = (0..b.len())
            .map(|i| {
                let mut v = b.to_vec();
                v[i] ^= 0x41;
                v
            })
            .collect();
        out.extend((0..b.len()).map(|n| b[..n].to_vec()));
        out.push([b, &[0]].concat());
        out
    }

    proptest! {
        /// Why: a dormant stream comes back from its summary, so the summary must say exactly
        /// what RAM held, and a damaged one (a bad sector, another version) must be refused
        /// rather than read as some other stream's state.
        #[test]
        fn a_summary_round_trips_and_damage_is_refused(s in stream()) {
            let b = encode_stream(&s);
            prop_assert_eq!(decode_stream(&b), Some(read_as(s.clone())));
            for d in damaged(&b) {
                prop_assert_eq!(decode_stream(&d), None);
            }
            // version 9, which no release writes yet, reads as it was written
            let b = encode_stream_as(&s, 9);
            prop_assert_eq!(decode_stream(&b), Some(s));
            for d in damaged(&b) {
                prop_assert_eq!(decode_stream(&d), None);
            }
        }

        #[test]
        fn a_checkpoint_round_trips_and_damage_is_refused(c in checkpoint()) {
            let b = encode_checkpoint(&c);
            prop_assert_eq!(decode_checkpoint(&b), Some(c));
            for d in damaged(&b) {
                prop_assert_eq!(decode_checkpoint(&d), None);
            }
        }

        /// Why: a node is rolled back to the release before it (docs/ARCHITECTURE.md,
        /// "Upgrading and rolling back"), which reads summaries and checkpoints up to version
        /// 4. What version 4 can say is written as version 4: a stream with no log retired,
        /// and a checkpoint with nothing doomed (whose format did not change at 5, 6 or 7);
        /// none is version 5 (a log packed, which nothing is since the packs store went), one
        /// with retired logs is version 6, and those the releases before refuse loudly.
        /// Likewise each version for what it can say: only a log that dropped a range below its
        /// floor (`Log::gone`) makes a summary version 7, and a log out of order with its top
        /// known (`LogSum::top`) version 8, as a checkpoint with something doomed is; nothing
        /// version 9 (a log's newest time, `LogSum::newest`, is rebuilt from 8: a two-writer
        /// rollback in features/upgrade.feature found every such stream refused). The
        /// checkpoint is the exception: 11 always (`encode_checkpoint`).
        #[test]
        fn what_version_4_can_say_is_written_as_version_4(s in stream(), c in checkpoint()) {
            let mut plain = StreamSum { retired: false, ..s.clone() };
            plain.logs.iter_mut().for_each(|l| (l.gone, l.top) = (vec![], 0));
            prop_assert_eq!(encode_stream(&plain), encode_stream_as(&plain, 4));
            let gone = s.logs.iter().any(|l| !l.gone.is_empty());
            let top = s.logs.iter().any(|l| l.top > 0);
            let v = if top {
                8
            } else if gone {
                7
            } else if s.retired {
                6
            } else {
                4
            };
            prop_assert_eq!(encode_stream(&s)[0], v);
            if !gone && !top {
                prop_assert_eq!(encode_stream(&s), encode_stream_as(&s, v));
            }
            // (the checkpoint alone is written as 11, whatever it says: a release before 11
            // must refuse a database whose owned streams and placement it would not find)
            prop_assert_eq!(encode_checkpoint(&c)[0], VERSION);
            prop_assert_eq!(decode_checkpoint(&encode_checkpoint(&c)), Some(c.clone()));
            let none = Checkpoint { doomed: vec![], residue: 0, ..c };
            prop_assert_eq!(decode_checkpoint(&encode_checkpoint(&none)), Some(none));
        }

        /// Why: a range a log dropped is what `reserve` refuses and a cursor passes over. One
        /// that is out of order, empty or touching the one before is damage, not a range: a
        /// summary holding one is refused.
        #[test]
        fn a_summary_whose_ranges_are_not_ascending_and_apart_is_refused(s in stream(), i in 0usize..4, how in 0u8..3) {
            let mut s = s;
            prop_assume!(!s.logs.is_empty());
            let n = s.logs.len();
            let l = &mut s.logs[i % n];
            match how {
                0 => l.gone.push((7, 7)),
                1 => l.gone = vec![(1, 3), (3, 5)],
                _ => l.gone = vec![(4, 6), (1, 2)],
            }
            prop_assert_eq!(decode_stream(&encode_stream(&s)), None);
        }

        /// Why: a node upgraded in place opens the summaries its older version wrote, from
        /// version 4 on (the oldest release features/upgrade.feature starts from writes 4 to 9,
        /// the lowest that says it all). One of version 3 (no LSN it was given up below) or 2
        /// (no epoch floor either), which no release kept since writes, or of any other version
        /// is refused, loudly, naming its format, not read as something else.
        #[test]
        fn summaries_of_version_4_still_read_and_older_or_another_is_refused(s in stream(), other: u8) {
            let mut s = read_as(StreamSum { epoch_floor: 0, since: 0, retired: false, ..s });
            // a version 4 summary (no pointer to a pack) reads as that stream; one of 4, 5 or 6
            // as a stream whose logs dropped all below their floors; one of 5 with a log packed
            // to the packs store is refused (`PACKED`)
            let whole = s.clone();
            s.logs.iter_mut().for_each(|l| (l.gone, l.top) = (vec![], 0));
            prop_assert_eq!(decode_stream(&encode_stream_as(&s, 5)), Some(s.clone()));
            let packed = decode_stream(&encode_packed(&s, 5, 1));
            prop_assert_eq!(packed, Some(s.clone()).filter(|s| s.logs.is_empty()));
            let v4 = encode_stream_as(&s, 4);
            prop_assert_eq!(decode_stream(&v4), Some(s.clone()));
            prop_assert_eq!(decode_stream(&encode_stream(&whole)), Some(read_as(whole.clone())));
            // as version 3 wrote it: the same, without the byte of `since` after the floor's;
            // as version 2 did: without the floor's byte after the bytes either
            let mut at = W(vec![]);
            at.age(s.floor);
            at.u64(s.bytes);
            let at = 1 + at.0.len();
            let v3 = [&v4[..at + 1], &v4[at + 2..]].concat();
            prop_assert_eq!(v4[at + 1], 0, "since");
            let seal = |version: u8, body: &[u8]| {
                let mut v = [&[version][..], body].concat();
                let c = crc32c::crc32c(&v);
                v.extend_from_slice(&c.to_le_bytes());
                v
            };
            let body = &v3[1..v3.len() - 4];
            prop_assert_eq!(body[at - 1], 0, "the floor");
            let old = [&body[..at - 1], &body[at..]].concat();
            prop_assert_eq!(decode_stream(&seal(2, &old)), None);
            prop_assert_eq!(why(&seal(2, &old)), "format 2: this node reads 4 to 12");
            prop_assert_eq!(decode_stream(&seal(3, body)), None);
            prop_assert_eq!(why(&seal(3, body)), "format 3: this node reads 4 to 12");
            prop_assert_eq!(decode_stream(&encode_stream(&s)), Some(s));
            // the checkpoint did not change between them (written as 11: as 4 is, and what is
            // doomed, none, which 4 does not hold)
            let c = encode_checkpoint(&Checkpoint::default());
            let c = &c[1..c.len() - 4 - 2];
            prop_assert_eq!(decode_checkpoint(&seal(4, c)), Some(Checkpoint::default()));
            prop_assert_eq!(decode_checkpoint(&seal(3, c)), None);
            if !(4..=VERSION).contains(&other) {
                prop_assert_eq!(why(&seal(other, c)), format!("format {other}: this node reads 4 to 12"));
                prop_assert_eq!(decode_stream(&seal(other, &old)), None);
                prop_assert_eq!(decode_stream(&seal(other, body)), None);
                prop_assert_eq!(decode_checkpoint(&seal(other, c)), None);
            }
        }

        /// Why: a node opens values another version wrote. Whatever the bytes, the decoders
        /// answer or refuse; they never panic or allocate what the bytes merely claim.
        #[test]
        fn any_bytes_decode_or_are_refused(b in prop::collection::vec(any::<u8>(), 0..200)) {
            let _ = decode_stream(&b);
            let _ = decode_checkpoint(&b);
            let _ = decode_retired(&b);
            // the same bytes behind a valid checksum and version: past the outer checks
            let mut v = vec![VERSION];
            v.extend_from_slice(&b);
            let c = crc32c::crc32c(&v);
            v.extend_from_slice(&c.to_le_bytes());
            let _ = decode_stream(&v);
            let _ = decode_checkpoint(&v);
            v[0] = RETIRED_VERSION;
            let c = crc32c::crc32c(&v[..v.len() - 4]);
            let n = v.len();
            v[n - 4..].copy_from_slice(&c.to_le_bytes());
            let _ = decode_retired(&v);
        }

        /// Why: a retired writer log's frontier is all that refuses a late retry or a repair of
        /// what retention took of it (the Retire model in crates/models/src/store.rs): it must read back as written, and
        /// a damaged one must be refused, not read as another frontier.
        /// Its dropped ranges too (`Log::gone`): without them a late batch between two is
        /// refused once the log is back, as one it forgot. One with none is version 1, which
        /// the release before reads.
        #[test]
        fn a_retired_log_round_trips_and_damage_is_refused(
            writer in ".{0,12}",
            x in prop::array::uniform5(any::<u64>()),
            ooo: bool,
            bounds in prop::collection::btree_set(any::<u64>(), 0..7),
        ) {
            let bounds: Vec<u64> = bounds.into_iter().collect();
            let l = LogSum {
                writer,
                epoch: x[0],
                trimmed: x[1],
                contig: x[2],
                high: x[3],
                ooo,
                gone: bounds.chunks_exact(2).map(|p| (p[0], p[1])).collect(),
                ..Default::default()
            };
            let b = encode_retired(&l, x[4]);
            prop_assert_eq!(b[0], if l.gone.is_empty() { 1 } else { 2 });
            prop_assert_eq!(decode_retired(&b), Some((l, x[4])));
            for d in damaged(&b) {
                prop_assert_eq!(decode_retired(&d), None);
            }
        }

        /// Why: a retired log is found by its key (a batch names it) and listed by its stream
        /// (a feed, the frontiers): the same one each way, its stream's alone, after a reopen.
        #[test]
        fn retired_logs_are_read_back_by_key_and_by_stream(
            logs in prop::collection::btree_set(("[ab]{1,2}", "[xy]{1,2}", 0u64..3), 1..6),
        ) {
            let d = tempfile::tempdir().unwrap();
            let p = d.path().join("s.redb");
            let id = |(stream, writer, epoch): &(String, String, u64)| crate::proto::LogId {
                stream: stream.clone(),
                writer: writer.clone(),
                epoch: *epoch,
            };
            let sum = |x: &(String, String, u64)| LogSum {
                writer: x.1.clone(),
                epoch: x.2,
                high: x.2 + 1,
                ..Default::default()
            };
            {
                let db = Db::open(&p, 1 << 20).unwrap();
                let vals: Vec<(Vec<u8>, Vec<u8>)> = (logs.iter())
                    .map(|x| (crate::proto::encode_log_key(&id(x)), encode_retired(&sum(x), x.2)))
                    .collect();
                db.commit(&Checkpoint::default(), &[], &vals).unwrap();
            }
            let db = Db::open(&p, 1 << 20).unwrap();
            for x in &logs {
                let key = crate::proto::encode_log_key(&id(x));
                prop_assert_eq!(db.retired(&key).unwrap(), Some((sum(x), x.2)));
            }
            let all = db.retired_from(&[]).unwrap();
            prop_assert_eq!(all.len(), logs.len());
            for stream in ["a", "b", "ab"] {
                let prefix = crate::proto::encode_log_key(&crate::proto::LogId {
                    stream: stream.into(),
                    writer: String::new(),
                    epoch: 0,
                });
                let mut got = db.retired_from(&prefix[..2 + stream.len()]).unwrap();
                got.sort_by(|a, b| (&a.1.writer, a.1.epoch).cmp(&(&b.1.writer, b.1.epoch)));
                let want: Vec<_> = (logs.iter())
                    .filter(|x| x.0 == stream)
                    .map(|x| (x.0.clone(), sum(x), x.2))
                    .collect();
                prop_assert_eq!(got, want);
            }
        }

        /// Why: what a commit wrote is what a reopened database reads, streams and checkpoint.
        #[test]
        fn a_commit_is_read_back_after_a_reopen(ss in prop::collection::vec(stream(), 1..4), c in checkpoint()) {
            let d = tempfile::tempdir().unwrap();
            let p = d.path().join("s.redb");
            let names: Vec<String> = (0..ss.len()).map(|i| format!("s{i}")).collect();
            {
                let db = Db::open(&p, 1 << 20).unwrap();
                prop_assert_eq!(db.checkpoint().unwrap(), None);
                prop_assert_eq!(db.stream("s0").unwrap(), None);
                let vals: Vec<(String, Vec<u8>)> =
                    names.iter().cloned().zip(ss.iter().map(encode_stream)).collect();
                db.commit(&c, &vals, &[]).unwrap();
            }
            let db = Db::open(&p, 1 << 20).unwrap();
            prop_assert_eq!(db.checkpoint().unwrap(), Some(c));
            let mut seen = vec![];
            db.each(|k, s| seen.push((k.to_string(), s))).unwrap();
            prop_assert_eq!(seen, names.into_iter().zip(ss.into_iter().map(read_as)).collect::<Vec<_>>());
        }
    }

    /// Why: a node that finds a summary or the checkpoint it does not read must say which
    /// format it found and which it reads (a value of format 2, which no release kept writes),
    /// or that it is damaged, wherever it reads one: one stream, every stream, a page of them.
    #[test]
    fn a_value_that_does_not_read_is_refused_naming_its_format_or_damage() {
        let d = tempfile::tempdir().unwrap();
        let db = Db::open(&d.path().join("streams.redb"), 1 << 20).unwrap();
        db.commit(&Checkpoint::default(), &[], &[]).unwrap();
        let v2 = |b: &[u8]| {
            let mut v = b.to_vec();
            v[0] = 2;
            let n = v.len() - 4;
            let c = crc32c::crc32c(&v[..n]);
            v[n..].copy_from_slice(&c.to_le_bytes());
            v
        };
        let put = |key: &str, v: &[u8], cp: Option<&[u8]>| {
            let tx = db.s().db.begin_write().unwrap();
            tx.open_table(STREAMS).unwrap().insert(key, v).unwrap();
            if let Some(cp) = cp {
                tx.open_table(META).unwrap().insert(CHECKPOINT, cp).unwrap();
            }
            tx.commit().unwrap();
            *lock(&db.s().table) = None;
        };
        let old = "format 2: this node reads 4 to 12";
        // one in the middle of the table hides none after it from a walk of every stream (a
        // node's inventory, retention's cut): those are visited, then it is refused, named
        let sum = |bytes| StreamSum {
            bytes,
            ..Default::default()
        };
        put("a", &encode_stream(&sum(1)), None);
        put("m", &v2(&encode_stream(&sum(2))), None);
        put("z", &encode_stream(&sum(3)), None);
        let mut seen = vec![];
        let e = db
            .each(|k, s| seen.push((k.to_string(), s.bytes)))
            .unwrap_err();
        assert_eq!(seen, [("a".to_string(), 1), ("z".to_string(), 3)]);
        assert!(e.contains("\"m\"") && e.contains(old), "{e}");
        let cp = v2(&encode_checkpoint(&Checkpoint::default()));
        put("s", &v2(&encode_stream(&StreamSum::default())), Some(&cp));
        assert!(db.checkpoint().unwrap_err().contains(old));
        assert!(db.stream("s").unwrap_err().contains(old));
        assert!(db.each(|_, _| ()).unwrap_err().contains(old));
        assert!(db.after("", |_, _| true).unwrap_err().contains(old));
        let mut bad = encode_stream(&StreamSum::default());
        bad[1] ^= 1;
        put("s", &bad, None);
        assert!(db.stream("s").unwrap_err().contains("(damaged)"));
        // of a format it reads, its checksum right, and not a summary all the same
        let mut short = encode_stream(&StreamSum::default());
        short.truncate(short.len() - 5);
        let c = crc32c::crc32c(&short);
        short.extend_from_slice(&c.to_le_bytes());
        put("s", &short, None);
        assert!(db.stream("s").unwrap_err().contains("(damaged)"));
    }

    /// Why (O3, U6): the PCPK packs store is gone, and nothing reads its objects: a summary
    /// of a log a node packed there (`packed`, written from version 5) would read as a log
    /// that holds nothing below where it is trimmed, its packed batches lost in silence. It is
    /// refused, loudly, naming the packs store, wherever it is read; one of version 5 with
    /// nothing packed still reads.
    #[test]
    fn a_summary_of_a_log_in_the_packs_store_is_refused_naming_it() {
        let d = tempfile::tempdir().unwrap();
        let db = Db::open(&d.path().join("streams.redb"), 1 << 20).unwrap();
        db.commit(&Checkpoint::default(), &[], &[]).unwrap();
        let put = |key: &str, v: &[u8]| {
            let tx = db.s().db.begin_write().unwrap();
            tx.open_table(STREAMS).unwrap().insert(key, v).unwrap();
            tx.commit().unwrap();
            *lock(&db.s().table) = None;
        };
        let log = LogSum {
            writer: "w".into(),
            epoch: 1,
            trimmed: 7,
            contig: 7,
            high: 7,
            ..Default::default()
        };
        let s = StreamSum {
            logs: vec![log],
            ..Default::default()
        };
        put("plain", &encode_stream_as(&s, 5));
        assert_eq!(db.stream("plain").unwrap(), Some(s.clone()));
        put("packed", &encode_packed(&s, 5, 7));
        let named = |e: &str| e.contains("packs") && e.contains("\"packed\"");
        let e = db.stream("packed").unwrap_err();
        assert!(named(&e), "{e}");
        assert!(named(&db.each(|_, _| ()).unwrap_err()));
        assert!(named(&db.after("", |_, _| true).unwrap_err()));
    }

    /// Why: a node is killed at any time, also while it starts (a liveness probe that gives
    /// up on a long recovery, an earlier change), and the first start of a new version finds what the
    /// version before wrote. Killed at any step of that start, the next one must find the
    /// checkpoint (the old one until the new one is whole) and open the database without
    /// walking all of it: opening used to commit without the allocator's state, so a kill
    /// before the start's checkpoint left a file whose every page the next start read to
    /// repair it, in silence.
    #[test]
    fn a_start_killed_at_any_step_leaves_the_checkpoint_and_a_database_that_opens_without_repair() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("streams.redb");
        let old = Checkpoint {
            cold_end: 7,
            contiguous: 9,
            ..Default::default()
        };
        let new = Checkpoint {
            cold_end: 9,
            contiguous: 9,
            boots: vec![(1, 9)],
            ..Default::default()
        };
        let sum = |bytes| StreamSum {
            bytes,
            ..Default::default()
        };
        let streams = |bytes| -> Vec<(String, Vec<u8>)> {
            (0..500)
                .map(|i| (format!("s{i:04}"), encode_stream(&sum(bytes))))
                .collect()
        };
        {
            // the version before: its checkpoint, then stopped
            let db = Db::open(&p, 1 << 20).unwrap();
            db.commit(&old, &streams(1), &[]).unwrap();
        }
        // the file as a kill leaves it: as it is while the node has it open
        let killed = |name: &str| {
            let image = d.path().join(name);
            std::fs::copy(&p, &image).unwrap();
            image
        };
        let check = |image: &std::path::Path, cp: &Checkpoint, bytes: u64| {
            let walks = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let n = walks.clone();
            let copy = image.with_extension("copy");
            std::fs::copy(image, &copy).unwrap();
            let mut b = redb::Database::builder();
            b.set_repair_callback(move |_| {
                n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            });
            drop(b.create(&copy).unwrap());
            let walks = walks.load(std::sync::atomic::Ordering::Relaxed);
            assert_eq!(walks, 0, "{}: repaired by a walk", image.display());
            let db = Db::open(image, 1 << 20).unwrap();
            assert_eq!(db.checkpoint().unwrap().as_ref(), Some(cp));
            assert_eq!(db.stream("s0007").unwrap(), Some(sum(bytes)));
            assert_eq!(db.streams().unwrap(), 500);
        };
        let db = Db::open(&p, 1 << 20).unwrap();
        check(&killed("opened"), &old, 1);
        assert_eq!(
            db.checkpoint().unwrap(),
            Some(old.clone()),
            "the version before"
        );
        db.set_failpoint(Some("summary:before_commit"));
        assert!(db.commit(&new, &streams(2), &[]).is_err());
        check(&killed("before"), &old, 1);
        db.set_failpoint(Some("summary:after_commit"));
        assert!(db.commit(&new, &streams(2), &[]).is_err());
        check(&killed("after"), &new, 2);
        // and a second kill during the start after any of those
        for name in ["opened", "before", "after"] {
            let image = d.path().join(name);
            let db = Db::open(&image, 1 << 20).unwrap();
            let again = d.path().join(format!("{name}-again"));
            std::fs::copy(&image, &again).unwrap();
            drop(db);
            let (cp, bytes) = if name == "after" {
                (&new, 2)
            } else {
                (&old, 1)
            };
            check(&again, cp, bytes);
        }
    }

    /// A value behind a valid version and checksum, as the decoders see it past those checks.
    fn sealed(body: &[u8]) -> Vec<u8> {
        let mut v = vec![VERSION];
        v.extend_from_slice(body);
        let c = crc32c::crc32c(&v);
        v.extend_from_slice(&c.to_le_bytes());
        v
    }

    #[test]
    fn a_stream_of_one_log_in_one_segment_has_a_summary_of_under_a_hundred_bytes() {
        // Why: each checkpoint writes the summary of every stream that changed, and each new
        // stream changed. Their size sets what the database writes per checkpoint (B-tree
        // pages, copied on write) and its size on disk per dormant stream. Its numbers are mostly
        // small: counts, sequences, an LSN, a time in milliseconds.
        let (lsn, t) = (40_000_000, 1_790_000_000_000);
        let s = StreamSum {
            floor: (t, 0, lsn),
            bytes: 64,
            epoch_floor: 0,
            since: 0,
            retired: false,
            cold: vec![(
                lsn - 1000,
                ColdStream {
                    end: lsn + 70_000,
                    batches: 1,
                    events: 1,
                    bytes: 64,
                    max_time: t,
                    min: (t, 0, lsn),
                },
            )],
            logs: vec![LogSum {
                writer: "s2".into(),
                epoch: 1,
                cold: vec![Cold {
                    base: lsn - 1000,
                    lo: 0,
                    hi: 1,
                }],
                trimmed: 0,
                contig: 1,
                high: 1,
                ooo: false,
                top: 0,
                newest: t,
                gone: vec![],
            }],
        };
        let n = encode_stream(&s).len();
        assert!(n < 100, "{n} bytes");
    }

    #[test]
    fn a_number_longer_than_it_needs_or_past_64_bits_is_refused() {
        // Why: one number has one encoding, so a value reads back only as what was written: a
        // longer form of a number, or one past 64 bits, is damage, not some other number.
        let ok = |b: &[u8]| R(b).u64();
        assert_eq!(ok(&[0x7f]), Some(127));
        assert_eq!(ok(&[0x80, 0x01]), Some(128));
        let max = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
        assert_eq!(ok(&max), Some(u64::MAX));
        assert_eq!(ok(&[0x80, 0x00]), None, "a longer form of 0");
        assert_eq!(ok(&[0xff, 0x80, 0x00]), None, "a longer form of 127");
        let mut past = max;
        past[9] = 0x02;
        assert_eq!(ok(&past), None, "65 bits");
        assert_eq!(ok(&[0x80; 11]), None, "11 bytes");
        assert_eq!(ok(&[0x80]), None, "cut short");
        // the same behind a valid checksum: a checkpoint of that number is refused
        assert_eq!(decode_checkpoint(&sealed(&[0x80, 0x00])), None);
    }

    #[test]
    fn failpoints_fail_a_commit_before_or_after_it_is_durable() {
        let c = Checkpoint {
            cold_end: 7,
            ..Default::default()
        };
        let db = Db::memory().with_failpoint(Some("summary:before_commit"));
        // an operator reading the node's error can tell which store failed, and where
        let e = db.commit(&c, &[], &[]).unwrap_err().to_string();
        assert_eq!(e, "streams database: failpoint summary:before_commit");
        assert_eq!(db.checkpoint().unwrap(), None, "nothing written");
        let db = Db::memory().with_failpoint(Some("summary:after_commit"));
        assert!(db.commit(&c, &[], &[]).is_err());
        assert_eq!(db.checkpoint().unwrap(), Some(c), "durable, then the fault");
        db.share().set_failpoint(Some("summary:read"));
        assert!(
            db.stream("s").is_err() && db.each(|_, _| ()).is_err(),
            "shared by handles"
        );
    }
}

/// The `REMOTE` table (`tier`): the chunks the object store holds of each log.
#[cfg(test)]
mod props_remote {
    use super::*;
    use crate::proto::LogId;
    use proptest::prelude::*;

    fn row() -> impl Strategy<Value = Remote> {
        (
            any::<u32>(),
            any::<u64>(),
            any::<u64>(),
            any::<u64>(),
            any::<u32>(),
            any::<u64>(),
        )
            .prop_map(|(pack, from, off, len, era, accept_ms)| Remote {
                pack,
                from,
                off,
                len,
                era,
                accept_ms,
            })
    }

    fn log(stream: &str, epoch: u64) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        }
    }

    proptest! {
        /// Why: a row says where in the store a log's sequences are; one misread names other
        /// bytes. A row round-trips, and one damaged or cut short is refused, never read as
        /// another.
        #[test]
        fn a_remote_row_round_trips_and_damage_is_refused(r in row(), at in any::<prop::sample::Index>()) {
            let b = encode_remote(&r);
            prop_assert_eq!(b[0], VERSION);
            prop_assert_eq!(decode_remote(&b), Some(r));
            let i = at.index(b.len());
            let mut flipped = b.clone();
            flipped[i] ^= 1;
            prop_assert_eq!(decode_remote(&flipped), None);
            prop_assert_eq!(decode_remote(&b[..i]), None);
            prop_assert_eq!(decode_pack_name(&encode_pack_name("_/pack/1-0-0.9")), Some("_/pack/1-0-0.9".to_string()));
        }

        /// Why: a cold read takes the chunk of its sequence by the row `REMOTE` names for it
        /// (the first whose end is past it, checked to begin at or below it). For chunks that
        /// follow one another from where the log begins, every sequence finds the one that
        /// holds it, none past the last is found, and another log's rows (one whose stream's
        /// name begins with this one's) are never taken for this one's.
        #[test]
        fn a_look_up_for_a_sequence_returns_the_row_covering_it(
            begin in 0u64..5, cuts in prop::collection::vec(1u64..6, 1..6),
        ) {
            let db = Db::memory();
            let (a, b) = (log("s", 1), log("s/x", 1));
            let (mut rows, mut at) = (vec![], begin);
            for (i, n) in cuts.iter().enumerate() {
                let r = Remote { pack: i as u32, from: at, off: 0, len: 1, era: 0, accept_ms: 0 };
                rows.push((a.clone(), at + n, r));
                at += n;
            }
            let other = Remote { pack: 99, from: 0, off: 0, len: 1, era: 0, accept_ms: 0 };
            rows.push((b.clone(), 1000, other));
            let put: Vec<_> = rows.iter().map(|(l, to, r)| (l.clone(), *to, Some(*r))).collect();
            db.remote_commit(&[(0, "p".into())], &[], &put).unwrap();
            prop_assert_eq!(db.remote_ends(&a).unwrap(), Some((rows[0].1, at)));
            for seq in 0..at + 3 {
                let got = db.remote_at(&a, seq).unwrap();
                match got {
                    Some((to, r)) => prop_assert!(r.from <= seq && seq < to && r.pack != 99),
                    None => prop_assert!(seq < begin || seq >= at),
                }
                prop_assert_eq!(got.is_some(), seq >= begin && seq < at);
            }
            let mut logs = db.remote_logs(&[]).unwrap();
            logs.sort();
            prop_assert_eq!(logs, vec![a.clone(), b.clone()]);
            let key = crate::proto::encode_log_key(&a);
            prop_assert_eq!(db.remote_logs(&key[..3]).unwrap(), vec![a.clone()]);
            // a row dropped is gone, and its pack's name with the names dropped
            db.remote_commit(&[], &[0], &[(a.clone(), rows[0].1, None)]).unwrap();
            prop_assert_eq!(db.remote_row(&a, rows[0].1).unwrap(), None);
            prop_assert_eq!(db.pack_name(0).unwrap(), None);
            prop_assert_eq!(db.next_pack().unwrap(), 0);
        }
    }

    /// Why: a newer node's row read by this one would name bytes by a layout it does not know:
    /// it is refused, naming its format, as a summary is.
    #[test]
    fn a_row_of_a_newer_format_is_refused_naming_it() {
        let db = Db::memory();
        let r = Remote {
            pack: 1,
            from: 0,
            off: 0,
            len: 1,
            era: 0,
            accept_ms: 0,
        };
        db.remote_commit(&[(1, "p".into())], &[], &[(log("s", 1), 4, Some(r))])
            .unwrap();
        assert_eq!(db.remote_rows(&log("s", 1)).unwrap(), vec![(4, r)]);
        let mut b = encode_remote(&r);
        b.truncate(b.len() - 4);
        b[0] = VERSION + 1;
        let c = crc32c::crc32c(&b);
        b.extend_from_slice(&c.to_le_bytes());
        db.remote_put_raw(&log("s", 1), 4, &b);
        let e = db.remote_rows(&log("s", 1)).unwrap_err();
        assert!(e.contains(&format!("format {}", VERSION + 1)), "{e}");
        for e in [db.pack_name(1).unwrap_err(), db.pack_names().unwrap_err()] {
            assert!(e.contains(&format!("format {}", VERSION + 1)), "{e}");
        }
    }
}
