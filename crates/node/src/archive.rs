//! The off-site archive's format, as a Community node reads it back (a restore of the node
//! from its archive): a chunk of a writer log, its name, and the scope a stream's objects are
//! under. Whose node puts what, and the control plane's part of the archive, are
//! icecore-cluster's `archive`.

use crate::obj;
use crate::proto::LogId;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;

/// The format of every object of the archive; bumped on any change. An object of another
/// version is refused, naming it. (1: chunks of a node's log by LSN; 2: no encoding, no accept
/// times: neither released.)
pub const VERSION: u8 = 3;
pub const CHUNK: &[u8; 4] = b"PCAR";
/// The most a chunk's batches take, compressed or not: a batch is at most a frame, and a chunk
/// adds a batch to what is under its writer's chunk size (a pass's, 8 MiB; a backup's, 1 MiB).
pub const MAX_CHUNK: u64 = 64 << 20;
/// A chunk's batches this long or longer are put compressed (zstd, `proto::ZSTD_LEVEL`): a frame costs more
/// than it saves on a few small batches.
pub const ZSTD_FROM: usize = 4 << 10;
/// The encodings of a chunk's batches.
pub const RAW: u8 = 0;
pub const ZSTD: u8 = 1;

/// A chunk as a pack's index names it: the sequences `from..to` of its log, in `len` bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Name {
    pub from: u64,
    pub to: u64,
    pub len: u64,
}

/// A decoded chunk.
#[derive(Debug, PartialEq, Eq)]
pub struct Chunk {
    /// The first sequence of the log on the node that put the chunk, when it did: what the
    /// archive held of the log below it had been trimmed (the Archive model, Begin).
    pub begin: u64,
    /// The batches as the node stored them, in sequence, without a gap.
    pub batches: Vec<Bytes>,
    /// When each batch was accepted (ms, its record's `accept_ms`): a restore keeps it, so a
    /// reader's dedup window goes by the nodes' times after it too.
    pub accept_ms: Vec<u64>,
}

impl Chunk {
    /// Its batches parsed, each with when it was accepted (0, from a node that did not know:
    /// none, so the restoring node's time).
    pub fn parsed(self) -> Result<Vec<crate::proto::Batch>> {
        (self.batches.into_iter().zip(self.accept_ms))
            .map(|(b, t)| {
                let mut b = crate::proto::Batch::parse(b)?;
                b.accept_ms = (t > 0).then_some(t);
                Ok(b)
            })
            .collect()
    }
}

/// The chunk of `log` from `from` to `to`: the log, the range, `begin`, the encoding, then
/// each batch with when it was accepted and its length (compressed whole, from `ZSTD_FROM`).
pub fn encode_chunk(
    log: &LogId,
    from: u64,
    to: u64,
    begin: u64,
    batches: &[Bytes],
    accept_ms: &[u64],
) -> Vec<u8> {
    assert_eq!(batches.len(), accept_ms.len(), "a time for each batch");
    let mut raw = Vec::with_capacity(batches.iter().map(|b| 12 + b.len()).sum::<usize>());
    for (b, t) in batches.iter().zip(accept_ms) {
        raw.extend_from_slice(&t.to_le_bytes());
        raw.extend_from_slice(&(b.len() as u32).to_le_bytes());
        raw.extend_from_slice(b);
    }
    let mut body = Vec::with_capacity(64 + raw.len());
    for name in [&log.stream, &log.writer] {
        body.extend_from_slice(&(name.len() as u16).to_le_bytes());
        body.extend_from_slice(name.as_bytes());
    }
    for x in [log.epoch, from, to, begin] {
        body.extend_from_slice(&x.to_le_bytes());
    }
    match raw.len() >= ZSTD_FROM {
        true => {
            body.push(ZSTD);
            body.extend_from_slice(&(raw.len() as u64).to_le_bytes());
            body.extend_from_slice(&crate::proto::zstd_compress(&raw));
        }
        false => {
            body.push(RAW);
            body.extend_from_slice(&raw);
        }
    }
    obj::seal(CHUNK, VERSION, &body)
}

/// What a chunk's body says before its batches (`walk_chunk`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head<'a> {
    pub stream: &'a [u8],
    pub writer: &'a [u8],
    pub epoch: u64,
    pub from: u64,
    pub to: u64,
    pub begin: u64,
    pub encoding: u8,
    /// How long its batches are once decoded: never past `MAX_CHUNK`.
    pub raw_len: u64,
    /// Its batches as they are in the body (compressed, for `ZSTD`).
    pub rest: &'a [u8],
}

/// The head of a chunk's body (`unseal`'s), or None: cut short, a chunk of no sequence or
/// begun past its first, an encoding this node does not know, or batches longer than
/// `MAX_CHUNK` once decoded. (Plain options and no allocation: Kani proves it, `proofs`.)
pub fn walk_chunk(body: &[u8]) -> Option<Head<'_>> {
    fn take<'a>(c: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
        let (a, rest) = c.split_at_checked(n)?;
        *c = rest;
        Some(a)
    }
    fn u64_of(c: &mut &[u8]) -> Option<u64> {
        Some(u64::from_le_bytes(take(c, 8)?.try_into().ok()?))
    }
    fn name<'a>(c: &mut &'a [u8]) -> Option<&'a [u8]> {
        let len = u16::from_le_bytes(take(c, 2)?.try_into().ok()?);
        take(c, len as usize)
    }
    let c = &mut &body[..];
    let (stream, writer, epoch) = (name(c)?, name(c)?, u64_of(c)?);
    let (from, to, begin) = (u64_of(c)?, u64_of(c)?, u64_of(c)?);
    if !(begin <= from && from < to) {
        return None;
    }
    let encoding = take(c, 1)?[0];
    let raw_len = match encoding {
        RAW => c.len() as u64,
        ZSTD => u64_of(c)?,
        _ => return None,
    };
    (raw_len <= MAX_CHUNK).then_some(Head {
        stream,
        writer,
        epoch,
        from,
        to,
        begin,
        encoding,
        raw_len,
        rest: c,
    })
}

/// The chunk of `log` from `from` to `to` that `b` is, or why it is not: damaged, of
/// another version, of another log or range than its name says, or holding what is not
/// that log's batches of those sequences, each once (each is parsed: its own CRC).
pub fn decode_chunk(b: &[u8], log: &LogId, from: u64, to: u64) -> Result<Chunk> {
    let body = obj::unseal(CHUNK, VERSION, b)?;
    let head = walk_chunk(body).context("a chunk's head does not read")?;
    let named = LogId {
        stream: std::str::from_utf8(head.stream)?.to_string(),
        writer: std::str::from_utf8(head.writer)?.to_string(),
        epoch: head.epoch,
    };
    let range = (head.from, head.to);
    ensure!(
        named == *log && range == (from, to),
        "a chunk of {named:?} {range:?} under the name of {log:?} {:?}",
        (from, to)
    );
    let whole = match head.encoding {
        RAW => Bytes::copy_from_slice(head.rest),
        _ => {
            let raw = crate::proto::zstd_decompress(head.rest, head.raw_len as usize)
                .context("a chunk's batches do not decompress")?;
            ensure!(
                raw.len() as u64 == head.raw_len,
                "a chunk's batches decompress to {} bytes, not the {} it says",
                raw.len(),
                head.raw_len
            );
            Bytes::from(raw)
        }
    };
    let (c, mut at) = (&mut &whole[..], from);
    let (mut batches, mut accept_ms) = (vec![], vec![]);
    while !c.is_empty() {
        accept_ms.push(obj::take_u64(c)?);
        let len = u32::from_le_bytes(obj::take(c, 4)?.try_into()?);
        let batch = crate::proto::Batch::parse(whole.slice_ref(obj::take(c, len as usize)?))?;
        ensure!(
            batch.id.log == *log && batch.id.first_seq == at,
            "a batch of {:?} at {at}",
            batch.id
        );
        at = batch.end_seq();
        batches.push(batch.bytes);
    }
    ensure!(at == to, "batches to {at} in a chunk to {to}");
    Ok(Chunk {
        begin: head.begin,
        batches,
        accept_ms,
    })
}

/// What a stream's objects are under: its tenant's id, or `_` for a stream of no tenant.
pub fn scope(stream: &str) -> &str {
    match stream.split_once('/') {
        Some((id, _)) if crate::keys::is_id(id) => id,
        _ => "_",
    }
}

/// A pack: the chunks of many logs in one object, and the marks of what their archivers
/// decided (icecore-models `archive_pack`, results/archive-packing.md). Bumped on any change.
/// (1: of chunks of `VERSION` 2, never released: a node of 1 refuses a pack of 3's chunks at its
/// index, before it reads any. 2: no flags; still read, as shared. 3: a flags byte, `SPLIT`.)
pub const PACK: &[u8; 4] = b"PCAP";
pub const PACK_VERSION: u8 = 3;
/// What a pack's head is before its index: the magic, the version, the flags (from 3), the
/// index's length. A reader takes this much first; a pack of 2's head is a byte shorter.
pub const PACK_HEAD: usize = 10;
/// A pack's flag: it holds one stream's entries alone (audit §7.2, stream splitting), and
/// compaction never puts it again for space: it goes whole once nothing in it is live.
pub const SPLIT: u8 = 1;

/// The head's length of a pack of version `v`; None: a version this node does not read.
fn head_len(v: u8) -> Option<usize> {
    match v {
        2 => Some(PACK_HEAD - 1),
        PACK_VERSION => Some(PACK_HEAD),
        _ => None,
    }
}

/// What a pack says of one of its logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entry {
    /// A chunk (`encode_chunk`) at `off..off + len` of the pack: the log's sequences
    /// `from..to`, put where the log began at `begin`, of the log's generation `era`.
    Chunk {
        from: u64,
        to: u64,
        begin: u64,
        era: u32,
        off: u64,
        len: u64,
    },
    /// Retention dropped the log below this (archive_pack's floor mark).
    Floor(u64),
    /// The log is deleted (archive_pack's tomb).
    Tomb,
}

/// What goes into a pack of a log: a chunk's bytes, or a mark.
#[derive(Clone)]
pub enum Item {
    Chunk {
        from: u64,
        to: u64,
        begin: u64,
        era: u32,
        bytes: Bytes,
    },
    Floor(u64),
    Tomb,
}

fn put_log(out: &mut Vec<u8>, log: &LogId) {
    for name in [&log.stream, &log.writer] {
        out.extend_from_slice(&(name.len() as u16).to_le_bytes());
        out.extend_from_slice(name.as_bytes());
    }
    out.extend_from_slice(&log.epoch.to_le_bytes());
}

/// The pack of `items`: its head and index, sealed by a CRC of their own, then each chunk's
/// bytes in turn. A reader takes the index alone (`pack_index`) and each chunk by its range.
/// `split`: the items are one stream's alone (`SPLIT`).
pub fn encode_pack(items: &[(LogId, Item)], split: bool) -> Vec<u8> {
    let entries: Vec<(LogId, Entry)> = (items.iter())
        .map(|(log, item)| {
            let entry = match item {
                Item::Chunk {
                    from,
                    to,
                    begin,
                    era,
                    bytes,
                } => Entry::Chunk {
                    from: *from,
                    to: *to,
                    begin: *begin,
                    era: *era,
                    off: 0,
                    len: bytes.len() as u64,
                },
                Item::Floor(floor) => Entry::Floor(*floor),
                Item::Tomb => Entry::Tomb,
            };
            (log.clone(), entry)
        })
        .collect();
    let mut out = pack_head(&entries, split);
    for (_, item) in items {
        if let Item::Chunk { bytes, .. } = item {
            out.extend_from_slice(bytes);
        }
    }
    out
}

/// A pack's head and index, sealed by a CRC of their own, for `entries` (a chunk's `off` is
/// not written: the chunks follow the index in its order, each `len` bytes).
pub fn pack_head(entries: &[(LogId, Entry)], split: bool) -> Vec<u8> {
    let mut index = vec![];
    index.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for (log, entry) in entries {
        put_log(&mut index, log);
        match *entry {
            Entry::Chunk {
                from,
                to,
                begin,
                era,
                len,
                ..
            } => {
                index.push(0);
                for x in [from, to, begin] {
                    index.extend_from_slice(&x.to_le_bytes());
                }
                index.extend_from_slice(&era.to_le_bytes());
                index.extend_from_slice(&len.to_le_bytes());
            }
            Entry::Floor(floor) => {
                index.push(1);
                index.extend_from_slice(&floor.to_le_bytes());
            }
            Entry::Tomb => index.push(2),
        }
    }
    let mut out = Vec::with_capacity(PACK_HEAD + index.len() + 4);
    out.extend_from_slice(PACK);
    out.push(PACK_VERSION);
    out.push(if split { SPLIT } else { 0 });
    out.extend_from_slice(&(index.len() as u32).to_le_bytes());
    out.extend_from_slice(&index);
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// The items of a pack put again with `keep` of the entries of `pack` (its bytes): each chunk
/// its bytes in `pack`, each mark as it was (compaction, icecore-cluster's `Dest::compact`).
pub fn rewrite_items(pack: &Bytes, keep: &[(LogId, Entry)]) -> Vec<(LogId, Item)> {
    let item = |e: &Entry| match *e {
        Entry::Chunk {
            from,
            to,
            begin,
            era,
            off,
            len,
        } => Item::Chunk {
            from,
            to,
            begin,
            era,
            bytes: pack.slice(off as usize..(off + len) as usize),
        },
        Entry::Floor(floor) => Item::Floor(floor),
        Entry::Tomb => Item::Tomb,
    };
    keep.iter().map(|(log, e)| (log.clone(), item(e))).collect()
}

/// A pack's head: where its index begins, the index's length, and its flags (none for a pack
/// of 2). None: not a pack's head, cut short, or of a version this node does not read. (Plain
/// options and no allocation: Kani proves it, `proofs`.)
pub fn walk_head(head: &[u8]) -> Option<(usize, usize, u8)> {
    if head.get(..4)? != PACK {
        return None;
    }
    let at = head_len(*head.get(4)?)?;
    let len = u32::from_le_bytes(head.get(at - 4..at)?.try_into().ok()?) as usize;
    let flags = if at == PACK_HEAD { head[5] } else { 0 };
    Some((at, len, flags))
}

/// How many bytes of a pack its head and index take, by its head (its first `PACK_HEAD`, or
/// a pack of 2's 9: no pack is shorter than either).
pub fn pack_index_len(head: &[u8]) -> Result<usize> {
    ensure!(head.len() >= 5, "a pack's head of {} bytes", head.len());
    ensure!(&head[..4] == PACK, "not a pack");
    ensure!(
        head_len(head[4]).is_some(),
        "pack version {}: this node reads 2 and {PACK_VERSION}",
        head[4]
    );
    let (at, len, _) = walk_head(head).context("a pack's head cut short")?;
    Ok(at + len + 4)
}

/// Whether a pack whose head is `head` is split (`SPLIT`); a pack of 2 never is.
pub fn pack_split(head: &[u8]) -> bool {
    walk_head(head).is_some_and(|h| h.2 & SPLIT != 0)
}

/// The index of a pack `size` bytes long, from its first bytes (at least `pack_index_len`):
/// each log's entries, in the pack's order. Refused: a damaged index, another version, or
/// chunks that do not lie, in order and without overlap, within the pack past its index.
pub fn pack_index(b: &[u8], size: u64) -> Result<Vec<(LogId, Entry)>> {
    let end = pack_index_len(b)?;
    ensure!(b.len() >= end, "a pack's index cut short");
    let (body, crc) = b[..end].split_at(end - 4);
    ensure!(
        crc32c::crc32c(body) == u32::from_le_bytes(crc.try_into()?),
        "a pack's index: checksum mismatch"
    );
    let (at, _, flags) = walk_head(body).context("a pack's head")?;
    // (a flag this node does not know is a pack it may not judge)
    ensure!(
        flags & !SPLIT == 0,
        "a pack's flags {flags:#x}: this node knows {SPLIT:#x}"
    );
    parse_index(&body[at..], end as u64, size).context("a pack's index does not read")
}

/// Each entry of an index whose checksum held (`pack_index`), of a pack `size` bytes long
/// whose chunks begin at `end`, given to `f` with its log's stream and writer names (bytes not
/// yet read as text) and epoch: each chunk within the pack, in order, the last ending at its
/// end, each of a sequence at least and begun no later than its first. None: no such index.
/// (Plain options and no allocation: Kani proves it, `proofs` in icecore-cluster's archive.)
pub fn walk_index<'a>(
    index: &'a [u8],
    end: u64,
    size: u64,
    mut f: impl FnMut(&'a [u8], &'a [u8], u64, Entry),
) -> Option<()> {
    fn take<'a>(c: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
        let (a, rest) = c.split_at_checked(n)?;
        *c = rest;
        Some(a)
    }
    fn u64_of(c: &mut &[u8]) -> Option<u64> {
        Some(u64::from_le_bytes(take(c, 8)?.try_into().ok()?))
    }
    fn name<'a>(c: &mut &'a [u8]) -> Option<&'a [u8]> {
        let len = u16::from_le_bytes(take(c, 2)?.try_into().ok()?);
        take(c, len as usize)
    }
    let c = &mut &index[..];
    let n = u32::from_le_bytes(take(c, 4)?.try_into().ok()?);
    let mut at = end;
    for _ in 0..n {
        let (stream, writer, epoch) = (name(c)?, name(c)?, u64_of(c)?);
        let entry = match take(c, 1)?[0] {
            0 => {
                let (from, to, begin) = (u64_of(c)?, u64_of(c)?, u64_of(c)?);
                let era = u32::from_le_bytes(take(c, 4)?.try_into().ok()?);
                let len = u64_of(c)?;
                if !(begin <= from && from < to) {
                    return None;
                }
                let off = at;
                at = at.checked_add(len).filter(|e| *e <= size)?;
                Entry::Chunk {
                    from,
                    to,
                    begin,
                    era,
                    off,
                    len,
                }
            }
            1 => Entry::Floor(u64_of(c)?),
            2 => Entry::Tomb,
            _ => return None,
        };
        f(stream, writer, epoch, entry);
    }
    (c.is_empty() && at == size).then_some(())
}

/// The entries of an index (`walk_index`), each with its log; None: no such index, or a name
/// that is not text.
pub fn parse_index(index: &[u8], end: u64, size: u64) -> Option<Vec<(LogId, Entry)>> {
    let mut raw = vec![];
    walk_index(index, end, size, |s, w, epoch, e| {
        raw.push((s, w, epoch, e))
    })?;
    let text = |b: &[u8]| std::str::from_utf8(b).ok().map(String::from);
    (raw.into_iter())
        .map(|(s, w, epoch, e)| {
            let log = LogId {
                stream: text(s)?,
                writer: text(w)?,
                epoch,
            };
            Some((log, e))
        })
        .collect()
}

/// A chunk of a log as the store holds it, for judging what is live (icecore-models
/// `archive_pack`): its sequences, where the log began when it was put, its generation, and
/// the object it is in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Held {
    pub from: u64,
    pub to: u64,
    pub begin: u64,
    pub era: u32,
    pub at: usize,
}

/// What the store holds of one log: its chunks and its marks, each with the object it is in.
#[derive(Clone, Debug, Default)]
pub struct Stored {
    pub chunks: Vec<Held>,
    pub floors: Vec<(u64, usize)>,
    pub tombs: Vec<usize>,
}

impl Stored {
    /// Whether the store holds the log's delete (archive_pack `tomb`).
    pub fn tomb(&self) -> bool {
        !self.tombs.is_empty()
    }

    /// Where the store says the log begins: the highest floor or chunk's begin it holds.
    pub fn base(&self) -> u64 {
        let floors = self.floors.iter().map(|f| f.0);
        floors
            .chain(self.chunks.iter().map(|c| c.begin))
            .max()
            .unwrap_or(0)
    }

    /// The sequences of `c` a restore takes (archive_pack `chosen`, `era_wins`): from where
    /// the log begins, less those the store holds of a newer generation.
    pub fn taken(&self, c: &Held) -> Vec<std::ops::Range<u64>> {
        let mut newer: Vec<_> = (self.chunks.iter())
            .filter(|d| d.era > c.era)
            .map(|d| d.from..d.to)
            .collect();
        newer.sort_by_key(|r| r.start);
        let (mut out, mut at) = (vec![], c.from.max(self.base()));
        for r in newer {
            if r.start > at && at < c.to {
                out.push(at..r.start.min(c.to));
            }
            at = at.max(r.end);
        }
        if at < c.to {
            out.push(at..c.to);
        }
        out
    }

    /// Whether `c` is dead (archive_pack `dead`, `by_record`): the log's delete is in the
    /// store, or no sequence of it is one a restore takes.
    pub fn dead(&self, c: &Held) -> bool {
        self.tomb() || self.taken(c).is_empty()
    }

    /// Whether a mark in object `at` is still needed (archive_pack `needed`, `marks_kept`):
    /// another object holds a chunk of the log below `below` (any, for a tomb).
    pub fn needed(&self, at: usize, below: Option<u64>) -> bool {
        (self.chunks.iter()).any(|c| c.at != at && below.is_none_or(|f| c.from < f))
    }
}

/// The judge of what is live against icecore-models `archive_pack`'s, sequence by sequence:
/// the same chunks and marks, judged as the model judges them.
#[cfg(test)]
mod model_pack {
    use super::*;
    use proptest::prelude::*;

    fn stored() -> impl Strategy<Value = Stored> {
        let chunk = (0u64..8, 1u64..4, 0u64..3, 0u32..3, 0usize..4).prop_map(
            |(from, n, below, era, at)| Held {
                from,
                to: from + n,
                begin: from.saturating_sub(below),
                era,
                at,
            },
        );
        (
            prop::collection::vec(chunk, 0..6),
            prop::collection::vec((0u64..10, 0usize..4), 0..3),
            prop::collection::vec(0usize..4, 0..2),
        )
            .prop_map(|(chunks, floors, tombs)| Stored {
                chunks,
                floors,
                tombs,
            })
    }

    /// archive_pack `chosen`: the newest generation the store holds at `k`.
    fn chosen(s: &Stored, k: u64) -> Option<u32> {
        (s.chunks.iter())
            .filter(|c| c.from <= k && k < c.to)
            .map(|c| c.era)
            .max()
    }

    proptest! {
        /// Why: compaction drops what this judges dead, and a restore takes what it judges
        /// taken; the model checked those rules against every interleaving, so the code must
        /// judge exactly as the model does.
        #[test]
        fn the_judge_is_the_model_s(s in stored()) {
            let base = (s.floors.iter().map(|f| f.0))
                .chain(s.chunks.iter().map(|c| c.begin))
                .max()
                .unwrap_or(0);
            prop_assert_eq!(s.base(), base);
            for c in &s.chunks {
                let took: Vec<u64> = s.taken(c).into_iter().flatten().collect();
                let want: Vec<u64> = (c.from..c.to)
                    .filter(|&k| k >= base && chosen(&s, k) == Some(c.era))
                    .collect();
                prop_assert_eq!(&took, &want, "{:?}", c);
                prop_assert_eq!(s.dead(c), !s.tombs.is_empty() || want.is_empty());
            }
            for at in 0..4 {
                for below in [None, Some(0), Some(3), Some(9)] {
                    let other = s.chunks.iter().filter(|c| c.at != at);
                    let want = other.clone().any(|c| below.is_none_or(|f| c.from < f));
                    prop_assert_eq!(s.needed(at, below), want);
                }
            }
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::proto::Batch;
    use proptest::prelude::*;

    fn log() -> impl Strategy<Value = LogId> {
        (
            "[a-z]{1,6}(/[a-z0-9._-]{1,6}){0,2}",
            "[a-zA-Z0-9/_-]{1,6}",
            0u64..5,
        )
            .prop_map(|(stream, writer, epoch)| LogId {
                stream,
                writer,
                epoch,
            })
    }

    /// Batches of `log` from `from`, each of a few events.
    fn batches(log: &LogId, from: u64, sizes: &[u8]) -> (Vec<Bytes>, u64) {
        let mut next = from;
        let mut made = vec![];
        for n in sizes {
            let events: Vec<(u64, Vec<u8>)> =
                (0..*n as u64 + 1).map(|i| (i, vec![*n; 3])).collect();
            let events: Vec<(u64, &[u8])> = events.iter().map(|e| (e.0, &e.1[..])).collect();
            made.push(Batch::encode(log, next, &events).unwrap());
            next += events.len() as u64;
        }
        (made, next)
    }

    /// `n` bytes no batch's lz4 shrinks.
    fn noise(seed: u64, n: usize) -> Vec<u8> {
        let mut x = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (0..n)
            .map(|_| {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (x >> 56) as u8
            })
            .collect()
    }

    fn item() -> impl Strategy<Value = (u8, u64, u64, u32, Vec<u8>)> {
        (
            0u8..3,
            0u64..1000,
            1u64..20,
            0u32..3,
            prop::collection::vec(any::<u8>(), 0..40),
        )
    }

    /// Why: an index whose checksum holds may still not be one this node wrote (another
    /// node's bug, a hand-made object): a chunk of no sequence, one begun past its first, and an
    /// entry of a kind this node does not know are refused.
    #[test]
    fn an_index_of_what_no_pack_holds_is_refused() {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let index = |from, to, begin| {
            let chunk = Item::Chunk {
                from,
                to,
                begin,
                era: 0,
                bytes: Bytes::from_static(b"x"),
            };
            let pack = encode_pack(&[(log.clone(), chunk)], false);
            let end = pack_index_len(&pack).unwrap();
            (
                pack[PACK_HEAD..end - 4].to_vec(),
                end as u64,
                pack.len() as u64,
            )
        };
        let (b, end, size) = index(1, 2, 0);
        assert!(parse_index(&b, end, size).is_some());
        for (from, to, begin) in [(2, 2, 0), (1, 2, 2)] {
            let (b, end, size) = index(from, to, begin);
            assert!(
                parse_index(&b, end, size).is_none(),
                "{from}..{to} begun at {begin}"
            );
        }
        let marks = encode_pack(&[(log.clone(), Item::Tomb)], false);
        let end = pack_index_len(&marks).unwrap();
        let mut b = marks[PACK_HEAD..end - 4].to_vec();
        *b.last_mut().unwrap() = 3;
        assert!(
            parse_index(&b, end as u64, marks.len() as u64).is_none(),
            "a kind 3"
        );
    }

    /// Why: a restore keeps each batch's accept time, so a dedup window and retention count
    /// from when the node took it, not from the restore. A time of 0 (a node that did
    /// not know it) is none, and the restoring node's own.
    #[test]
    fn a_chunk_s_batches_parse_with_their_accept_times_and_0_is_none() {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let batches: Vec<Bytes> = (0..2u64)
            .map(|seq| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap())
            .collect();
        let body = encode_chunk(&log, 0, 2, 0, &batches, &[7, 0]);
        let parsed = decode_chunk(&body, &log, 0, 2).unwrap().parsed().unwrap();
        let got: Vec<_> = parsed
            .iter()
            .map(|b| (b.id.first_seq, b.accept_ms))
            .collect();
        assert_eq!(got, [(0, Some(7)), (1, None)]);
    }

    /// Why: a chunk's body is checked by its CRC, but another node's bug or a hand-made object
    /// may seal anything: an encoding this node does not know, batches said to decode past
    /// `MAX_CHUNK` (an allocation the store's bytes would choose), and a frame that decodes to
    /// another length than it says are refused.
    #[test]
    fn a_chunk_s_encoding_and_length_are_checked() {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let events: Vec<(u64, Vec<u8>)> = (0..4).map(|i| (i, noise(i, 2000))).collect();
        let events: Vec<(u64, &[u8])> = events.iter().map(|e| (e.0, &e.1[..])).collect();
        let b = Batch::encode(&log, 0, &events).unwrap();
        let chunk = encode_chunk(&log, 0, 4, 0, &[b], &[5]);
        let body = obj::unseal(CHUNK, VERSION, &chunk).unwrap().to_vec();
        let at = body.len() - walk_chunk(&body).unwrap().rest.len() - 9;
        assert_eq!(body[at], ZSTD);
        let reseal = |f: &dyn Fn(&mut Vec<u8>)| {
            let mut b = body.clone();
            f(&mut b);
            obj::seal(CHUNK, VERSION, &b)
        };
        let unknown = reseal(&|b| b[at] = 2);
        assert!(decode_chunk(&unknown, &log, 0, 4).is_err(), "encoding 2");
        let huge = reseal(&|b| b[at + 1..at + 9].copy_from_slice(&(MAX_CHUNK + 1).to_le_bytes()));
        assert!(decode_chunk(&huge, &log, 0, 4).is_err(), "past MAX_CHUNK");
        let raw_len = u64::from_le_bytes(body[at + 1..at + 9].try_into().unwrap());
        for lie in [raw_len - 1, raw_len + 1] {
            let lying = reseal(&|b| b[at + 1..at + 9].copy_from_slice(&lie.to_le_bytes()));
            assert!(decode_chunk(&lying, &log, 0, 4).is_err(), "says {lie}");
        }
    }

    proptest! {
        /// Why: a pack is what many logs' archive is in, and its index is all a node reads of
        /// it to resume or restore. Every entry comes back as put, each chunk's range holds its
        /// bytes, and no damage to the index reads: not a byte flipped, a cut, another
        /// version, or a pack of another length than its index says.
        #[test]
        fn a_pack_s_index_round_trips_and_nothing_else_is_one(
            logs in prop::collection::vec(log(), 1..4),
            items in prop::collection::vec(item(), 0..8),
            flip in any::<prop::sample::Index>(),
        ) {
            let items: Vec<(LogId, Item)> = items.into_iter().enumerate().map(|(i, (k, from, n, era, bytes))| {
                let log = logs[i % logs.len()].clone();
                let item = match k {
                    0 => Item::Chunk { from, to: from + n, begin: from / 2, era, bytes: bytes.into() },
                    1 => Item::Floor(from),
                    _ => Item::Tomb,
                };
                (log, item)
            }).collect();
            let pack = encode_pack(&items, false);
            let size = pack.len() as u64;
            let head = pack_index_len(&pack[..PACK_HEAD]).unwrap();
            let index = pack_index(&pack[..head], size).unwrap();
            prop_assert_eq!(index.len(), items.len());
            for ((log, item), (got, entry)) in items.iter().zip(&index) {
                prop_assert_eq!(log, got);
                match (item, *entry) {
                    (Item::Chunk { from, to, begin, era, bytes }, Entry::Chunk { from: f, to: t, begin: b, era: e, off, len }) => {
                        prop_assert_eq!((*from, *to, *begin, *era), (f, t, b, e));
                        prop_assert_eq!(&pack[off as usize..(off + len) as usize], &bytes[..]);
                    }
                    (Item::Floor(f), Entry::Floor(g)) => prop_assert_eq!(*f, g),
                    (Item::Tomb, Entry::Tomb) => {}
                    (_, e) => prop_assert!(false, "{:?}", e),
                }
            }
            // put again with every other entry, a pack of those alone
            let keep: Vec<(LogId, Entry)> = index.iter().step_by(2).cloned().collect();
            let again = encode_pack(&rewrite_items(&Bytes::from(pack.clone()), &keep), false);
            let read = pack_index(&again, again.len() as u64).unwrap();
            prop_assert_eq!(read.len(), keep.len());
            for ((log, was), (got, now)) in keep.iter().zip(&read) {
                prop_assert_eq!(log, got);
                match (*was, *now) {
                    (Entry::Chunk { off: a, len: n, .. }, Entry::Chunk { off: b, len: m, .. }) => {
                        prop_assert_eq!(n, m);
                        let (a, b, n) = (a as usize, b as usize, n as usize);
                        prop_assert_eq!(&pack[a..a + n], &again[b..b + n]);
                    }
                    (was, now) => prop_assert_eq!(was, now),
                }
            }
            let i = flip.index(head);
            let mut damaged = pack.clone();
            damaged[i] ^= 1;
            let read = pack_index_len(&damaged[..PACK_HEAD]).and_then(|h| {
                ensure!(h <= damaged.len(), "past the end");
                pack_index(&damaged[..h], size)
            });
            prop_assert!(read.is_err(), "byte {} flipped", i);
            prop_assert!(pack_index(&pack[..i.max(1).min(head - 1)], size).is_err());
            prop_assert!(pack_index(&pack[..head], size + 1).is_err());
            prop_assert!(pack_index(&pack[..head], size.wrapping_sub(1)).is_err());
            for v in [1, PACK_VERSION + 1] {
                let mut other = pack.clone();
                other[4] = v;
                let e = pack_index(&other, size).unwrap_err().to_string();
                prop_assert!(e.contains(&format!("pack version {v}")), "{}", e);
            }
        }

        /// Why (audit §7.2, format 3): a pack says whether it holds one stream's chunks alone
        /// (split), which compaction never puts again for space; it reads back as put, a flag
        /// this node does not know is refused, and a pack of format 2 (no flags) still reads,
        /// as shared, entry for entry.
        #[test]
        fn a_pack_says_whether_it_is_split_and_a_pack_of_format_2_still_reads(
            log in log(),
            items in prop::collection::vec(item(), 0..6),
            split: bool,
            flag in 2u8..=255,
        ) {
            let items: Vec<(LogId, Item)> = items.into_iter().map(|(k, from, n, era, bytes)| {
                let item = match k {
                    0 => Item::Chunk { from, to: from + n, begin: from, era, bytes: bytes.into() },
                    1 => Item::Floor(from),
                    _ => Item::Tomb,
                };
                (log.clone(), item)
            }).collect();
            let pack = encode_pack(&items, split);
            let index = pack_index(&pack, pack.len() as u64).unwrap();
            prop_assert_eq!(pack_split(&pack), split);
            let mut other = pack.clone();
            other[0] ^= 1;
            prop_assert!(walk_head(&other).is_none(), "not a pack's magic");
            let mut odd = pack.clone();
            odd[5] = flag;
            let end = pack_index_len(&odd).unwrap();
            let crc = crc32c::crc32c(&odd[..end - 4]);
            odd[end - 4..end].copy_from_slice(&crc.to_le_bytes());
            prop_assert!(pack_index(&odd, odd.len() as u64).is_err(), "flag {}", flag);
            // format 2: the same index, no flags byte
            let mut old = pack[..4].to_vec();
            old.push(2);
            old.extend_from_slice(&pack[6..end - 4]);
            let crc = crc32c::crc32c(&old);
            old.extend_from_slice(&crc.to_le_bytes());
            old.extend_from_slice(&pack[end..]);
            let read = pack_index(&old, old.len() as u64).unwrap();
            prop_assert_eq!(read.len(), index.len());
            for ((l, a), (m, b)) in index.iter().zip(&read) {
                prop_assert_eq!(l, m);
                match (*a, *b) {
                    (Entry::Chunk { off: x, len: n, .. }, Entry::Chunk { off: y, len: k, .. }) => {
                        prop_assert_eq!(n, k);
                        prop_assert_eq!(x - 1, y);
                    }
                    (a, b) => prop_assert_eq!(a, b),
                }
            }
            prop_assert!(!pack_split(&old));
        }
    }

    proptest! {
        /// Why: a chunk is what a restore gives a cluster back from. What was put reads
        /// back as it was, with when each batch was accepted, compressed or not; and nothing
        /// else reads as a chunk of that log and range: not a byte flipped, a cut, another
        /// log's or range's, another version, or batches that are not those sequences each
        /// once.
        #[test]
        fn a_chunk_round_trips_and_nothing_else_is_one(
            log in log(), other in log(), from in 0u64..1000, below in 0u64..4,
            sizes in prop::collection::vec(0u8..4, 1..6), flip in any::<prop::sample::Index>(),
            big in any::<bool>(), times in prop::collection::vec(any::<u64>(), 6),
        ) {
            let (mut run, to) = batches(&log, from, &sizes);
            if big {
                // (events long enough that the chunk is put compressed)
                let mut next = from;
                run = sizes.iter().map(|n| {
                    let events: Vec<(u64, Vec<u8>)> =
                        (0..*n as u64 + 1).map(|i| (next + i, noise(next + i, 5000))).collect();
                    let events: Vec<(u64, &[u8])> = events.iter().map(|e| (e.0, &e.1[..])).collect();
                    let b = Batch::encode(&log, next, &events).unwrap();
                    next += events.len() as u64;
                    b
                }).collect();
            }
            let accept = &times[..run.len()];
            let begin = from.saturating_sub(below);
            let chunk = encode_chunk(&log, from, to, begin, &run, accept);
            let head = walk_chunk(obj::unseal(CHUNK, VERSION, &chunk).unwrap()).unwrap();
            prop_assert_eq!(head.encoding, if big { ZSTD } else { RAW });
            let read = decode_chunk(&chunk, &log, from, to).unwrap();
            prop_assert_eq!(&read, &Chunk { begin, batches: run.clone(), accept_ms: accept.to_vec() });
            let i = flip.index(chunk.len());
            let mut damaged = chunk.clone();
            damaged[i] ^= 1;
            prop_assert!(decode_chunk(&damaged, &log, from, to).is_err(), "byte {} flipped", i);
            prop_assert!(decode_chunk(&chunk[..i], &log, from, to).is_err(), "cut at {}", i);
            prop_assert!(decode_chunk(&chunk, &log, from + 1, to + 1).is_err());
            prop_assert!(decode_chunk(&chunk, &log, from, to + 1).is_err());
            if other != log {
                prop_assert!(decode_chunk(&chunk, &other, from, to).is_err());
            }
            // a version this node does not read (the one before, too), sealed right
            for v in [VERSION - 1, VERSION + 1] {
                let mut old = chunk[..chunk.len() - 4].to_vec();
                old[4] = v;
                let crc = crc32c::crc32c(&old);
                old.extend_from_slice(&crc.to_le_bytes());
                let e = decode_chunk(&old, &log, from, to).unwrap_err().to_string();
                prop_assert!(e.contains(&format!("version {v}")), "{}", e);
            }
            // a batch missing, one twice, and a begin past the chunk's first sequence
            if run.len() > 1 {
                let short = encode_chunk(&log, from, to, begin, &run[1..], &accept[1..]);
                prop_assert!(decode_chunk(&short, &log, from, to).is_err());
                let twice = [&run[..1], &run[..]].concat();
                let twice_at = [&accept[..1], accept].concat();
                let twice = encode_chunk(&log, from, to, begin, &twice, &twice_at);
                prop_assert!(decode_chunk(&twice, &log, from, to).is_err());
            }
            let late = encode_chunk(&log, from, to, from + 1, &run, accept);
            prop_assert!(decode_chunk(&late, &log, from, to).is_err());
        }

        /// Why: a tenant's objects are under its own prefix, and no other's. Whatever a
        /// stream is named, its scope is its tenant's id or `_`, and a tenant's id is the
        /// scope of its streams alone.
        #[test]
        fn a_stream_s_scope_is_its_tenant_s_alone(
            tenant in "[a-z0-9-]{1,8}", rest in "[a-zA-Z0-9/._-]{0,12}", plain in "[A-Z_.][a-z/]{0,8}",
        ) {
            let of_tenant = format!("{tenant}/{rest}");
            prop_assert_eq!(scope(&of_tenant), &*tenant);
            prop_assert_eq!(scope(&plain), "_");
            prop_assert_eq!(scope(&tenant), "_", "a name without a `/` is no tenant's");
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// `walk_chunk` on any body: never a panic, and what it accepts is a chunk of a sequence at
    /// least, begun no later than its first, of an encoding this node knows, whose batches
    /// decode to `MAX_CHUNK` at most (the most a decoder allocates for them).
    #[kani::proof]
    #[kani::unwind(48)]
    fn any_chunk_head_is_refused_or_holds() {
        let b: [u8; 46] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(h) = walk_chunk(&b[..n]) {
            assert!(h.begin <= h.from && h.from < h.to);
            assert!(h.encoding == RAW || h.encoding == ZSTD);
            assert!(h.raw_len <= MAX_CHUNK);
            assert!(h.rest.len() <= n);
        }
    }

    /// `walk_head` on any bytes: never a panic, and what it accepts is a pack of a version this
    /// node reads, its index past a head it holds whole, flags only from version 3.
    #[kani::proof]
    fn any_pack_head_is_refused_or_holds() {
        let b: [u8; PACK_HEAD] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some((at, _, flags)) = walk_head(&b[..n]) {
            assert!(at <= n && (at == PACK_HEAD || (at == PACK_HEAD - 1 && flags == 0)));
            assert!(b[4] == 2 || b[4] == PACK_VERSION);
        }
    }
}
