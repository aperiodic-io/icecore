//! Wire and on-disk formats.
//!
//! A *batch* is the unit of append, replication, storage and repair. It is
//! immutable once created by a writer and is identified by
//! `(stream, writer, epoch, first_seq)`; it covers sequences
//! `first_seq .. first_seq + count`. The same bytes are sent by the client,
//! replicated to peers and written to every node's WAL, so no node re-encodes
//! anything on the hot path.
//!
//! ```text
//! batch := magic "PCB3" | u16 stream_len | stream | u16 writer_len | writer
//!        | u64 epoch | u64 first_seq | u32 count | u64 ident
//!        | count * ( u64 event_time_us | u16 key_len | u32 payload_len | key | payload )
//!        | u32 crc32c(everything before)
//! ```
//!
//! A batch's identity (`Batch::ident`) is what a retry is matched by beside its id: the
//! header's `ident`, or if that is 0 the batch's own, `xxh3_64` of everything before its CRC.
//! The formats before 3 (PCB1, PCB2, PCZ2, PCZ3) still parse, each named as it was: by its
//! header's 32-bit `ident`, or its CRC.
//!
//! Event time is carried per event and is *not* used for identity,
//! deduplication or durability. Readers sort by `(event_time_us, writer,
//! epoch, seq)`.

use anyhow::{Context, Result, bail, ensure};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

/// Batch format 3: every event has an optional dedup key, a dropped event is a tombstone, and
/// the header's identity is 64 bits.
pub const BATCH_MAGIC: &[u8; 4] = b"PCB3";
/// Format 2 (a 32-bit identity) and format 1 (no keys, no identity field) still parse.
const BATCH_MAGIC_V2: &[u8; 4] = b"PCB2";
const BATCH_MAGIC_V1: &[u8; 4] = b"PCB1";
/// A payload length that marks a dropped event (no key, no payload).
const TOMBSTONE: u32 = u32::MAX;
/// Format 3 with every payload in one lz4 block after the event columns (keys stay outside it,
/// so the broker deduplicates without decompressing): header as PCB3, raw length u32, then
/// (time u64, key len u16, payload len u32, key) per event, block len u32, block, CRC-32C.
pub const BATCH_MAGIC_Z: &[u8; 4] = b"PCZ4";
/// PCZ4 with the block one zstd frame (level 3) instead of lz4: about 1.5 times fewer bytes
/// than lz4 on agent traces and market data, at half its encode speed (results/codecs.md).
pub const BATCH_MAGIC_ZSTD: &[u8; 4] = b"PCZ5";
/// PCZ4 and PCZ5 of format 2 (a 32-bit identity), which still parse.
const BATCH_MAGIC_Z_V2: &[u8; 4] = b"PCZ2";
const BATCH_MAGIC_ZSTD_V2: &[u8; 4] = b"PCZ3";

/// What a batch's magic says: format 1 (no identity field), its identity 64 bits wide (format
/// 3), and its block's codec. None: no batch's.
fn format_of(magic: &[u8]) -> Option<(bool, bool, Option<BatchCodec>)> {
    Some(match magic {
        m if m == BATCH_MAGIC => (false, true, None),
        m if m == BATCH_MAGIC_Z => (false, true, Some(BatchCodec::Lz4)),
        m if m == BATCH_MAGIC_ZSTD => (false, true, Some(BatchCodec::Zstd)),
        m if m == BATCH_MAGIC_V2 => (false, false, None),
        m if m == BATCH_MAGIC_Z_V2 => (false, false, Some(BatchCodec::Lz4)),
        m if m == BATCH_MAGIC_ZSTD_V2 => (false, false, Some(BatchCodec::Zstd)),
        m if m == BATCH_MAGIC_V1 => (true, false, None),
        _ => return None,
    })
}
/// How a compressed batch's block is compressed: its magic says which (PCZ2, PCZ3).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BatchCodec {
    #[default]
    Lz4,
    Zstd,
}

impl BatchCodec {
    /// Its magic in format 3, or 2 unless `wide`.
    fn magic(self, wide: bool) -> &'static [u8; 4] {
        match (self, wide) {
            (BatchCodec::Lz4, true) => BATCH_MAGIC_Z,
            (BatchCodec::Zstd, true) => BATCH_MAGIC_ZSTD,
            (BatchCodec::Lz4, false) => BATCH_MAGIC_Z_V2,
            (BatchCodec::Zstd, false) => BATCH_MAGIC_ZSTD_V2,
        }
    }

    pub fn compress(self, raw: &[u8]) -> Vec<u8> {
        match self {
            BatchCodec::Lz4 => lz4_flex::block::compress(raw),
            BatchCodec::Zstd => zstd_compress(raw),
        }
    }

    /// The block's bytes, exactly `raw_len` of them: a block that inflates past that is
    /// refused without holding more (a zstd frame can claim gigabytes in a few bytes).
    fn decompress(self, block: &[u8], raw_len: usize) -> Result<Vec<u8>> {
        let raw = match self {
            BatchCodec::Lz4 => lz4_flex::block::decompress(block, raw_len).ok(),
            // (one standard frame that says its raw length, nothing else: libzstd takes
            // skippable, concatenated and, with a feature, legacy frames, which the SDKs'
            // decoders may not, and a node would acknowledge what they cannot read)
            BatchCodec::Zstd => {
                use zstd::zstd_safe::{find_frame_compressed_size, get_frame_content_size};
                let one = block.starts_with(&0xFD2F_B528u32.to_le_bytes())
                    && find_frame_compressed_size(block) == Ok(block.len())
                    && matches!(get_frame_content_size(block), Ok(Some(n)) if n == raw_len as u64);
                one.then(|| zstd_decompress(block, raw_len).ok()).flatten()
            }
        }
        .context("damaged compressed block")?;
        ensure!(
            raw.len() == raw_len,
            "compressed block has the wrong length"
        );
        Ok(raw)
    }
}
/// The level of a PCZ5 batch's frame and an archive chunk's.
pub const ZSTD_LEVEL: i32 = 3;

std::thread_local! {
    // (a thread's contexts, reused: a one-shot call builds and frees one, its tables ~1 MiB, on
    // every batch, audit §1.1. Limitation: one pair a thread, a few MiB on a node's few dozen
    // threads; a shared pool if blocking threads ever compress)
    static ZSTD: std::cell::RefCell<(zstd::bulk::Compressor<'static>, zstd::bulk::Decompressor<'static>)> =
        std::cell::RefCell::new((
            zstd::bulk::Compressor::new(ZSTD_LEVEL).expect("a zstd context"),
            zstd::bulk::Decompressor::new().expect("a zstd context"),
        ));
}

/// `raw` as one zstd frame at `ZSTD_LEVEL`: byte for byte `zstd::bulk::compress`'s.
pub fn zstd_compress(raw: &[u8]) -> Vec<u8> {
    ZSTD.with_borrow_mut(|z| z.0.compress(raw))
        .expect("zstd compresses any bytes")
}

/// The frames of `b`, at most `cap` bytes of them: `zstd::bulk::decompress`'s.
pub fn zstd_decompress(b: &[u8], cap: usize) -> std::io::Result<Vec<u8>> {
    ZSTD.with_borrow_mut(|z| z.1.decompress(b, cap))
}

/// In PCZ2, a payload length with this bit set is a dropped event: its bytes stay in the block
/// (dropping never recompresses), its key is gone, readers skip it.
const DROPPED: u32 = 1 << 31;
/// An event as `walk` yields it: (seq, time, key, payload).
type Walked<'a> = (u64, u64, &'a [u8], Bytes);
/// An event as `keyed` yields it: (seq, time, key, payload).
pub type Keyed = (u64, u64, Vec<u8>, Bytes);
/// A PCZ2 event column: (time, key, payload length, dropped).
type ZColumn<'a> = (u64, &'a [u8], u32, bool);
/// `(time, Some((key, payload)))`, or `(time, None)` for a tombstone.
type RawEvent<'a> = (u64, Option<(&'a [u8], &'a [u8])>);
pub const MAX_KEY: usize = 1024;
pub const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// The most appends (`Kind::AppendMany`) or batches (`Kind::ReplicateMany`) one frame carries:
/// a frame of tiny parts held 3 million of them, each a slice, a task and an ack, and its
/// answer (10 bytes an ack) was past `MAX_FRAME_BYTES`. A sender cuts its frames at it.
pub const MAX_PARTS_PER_FRAME: usize = 4096;
const _: () = assert!(10 * MAX_PARTS_PER_FRAME <= MAX_FRAME_BYTES);
pub const MAX_EVENTS_PER_BATCH: u32 = 65_536;
pub const MAX_NAME: usize = 255;
// The limits checked before a length is written in its field's width (`len() as u16`, `as u32`:
// a name and a key in a u16, a batch and a frame in a u32), so none truncates (TigerStyle R2.7)
const _: () = assert!(MAX_NAME <= u16::MAX as usize);
const _: () = assert!(MAX_KEY <= u16::MAX as usize);
const _: () = assert!(MAX_BATCH_BYTES <= MAX_FRAME_BYTES);
const _: () = assert!(MAX_FRAME_BYTES <= u32::MAX as usize);
/// Most writer logs a cursor from the wire names (`Subscribe::cursor`, `Control::ReadCursor`,
/// `Control::Commit`): a feed holds its cursor for as long as it is open and a read copies it,
/// an entry a log, and a feed is not counted by a node's admission. A stream has a writer log
/// per producer start, and a reader folds the epochs of a writer it has read to their end
/// into one entry (`Consumer::fold`, the CursorBound model in crates/models/src/cursor.rs): its cursor names about a
/// log per writer, so 4,096 is far above an honest reader's, and it bounds a feed's cursor to
/// about a megabyte at the longest writer names.
pub const MAX_CURSOR_LOGS: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LogId {
    pub stream: String,
    pub writer: String,
    pub epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BatchId {
    pub log: LogId,
    pub first_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub stream: String,
    pub writer: String,
    pub epoch: u64,
    pub seq: u64,
    pub event_time_us: u64,
    #[serde(with = "payload_str")]
    pub payload: Bytes,
}

mod payload_str {
    use bytes::Bytes;
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(b: &Bytes, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&String::from_utf8_lossy(b))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Bytes, D::Error> {
        Ok(Bytes::from(String::deserialize(d)?))
    }
}

/// A parsed, checksum-verified batch. Holds the original bytes.
#[derive(Clone, Debug)]
pub struct Batch {
    pub id: BatchId,
    pub count: u32,
    pub bytes: Bytes,
    /// Offset of the first event record inside `bytes`.
    events_off: usize,
    /// Format 1: events without keys.
    v1: bool,
    /// Format 3: a 64-bit identity in the header.
    wide: bool,
    /// PCZ2, PCZ3: (offset of the block, uncompressed payload bytes, its codec).
    z: Option<(usize, u32, BatchCodec)>,
    /// The header's identity: the batch it was rewritten from (dedup tombstones), so a
    /// producer's retry of the original bytes still matches; a format before 3, its CRC if
    /// the header says 0. 0 in format 3: the batch's own (`ident`).
    head: u64,
    /// Its own identity, `xxh3_64` of its body, taken when first asked (`ident`): a read that
    /// parses a batch compares none.
    own: std::sync::OnceLock<u64>,
    /// Events stored with their payload (`kept`), counted as `parse` validates them.
    kept: u32,
    /// When it was accepted, if not now, here: a peer's replicate and a repair carry it, and a
    /// batch read from a log has its record's. Not of its bytes.
    pub accept_ms: Option<u64>,
}

impl Batch {
    /// Whether the header names an identity other than the batch's own: a client's batch that
    /// says it is a rewrite of another (`without`'s are the nodes' own). Hashes the body only
    /// when the header names one.
    pub fn names_another(&self) -> bool {
        match (self.head, self.wide) {
            (0, true) => false,
            (h, _) => h != batch_ident(&self.bytes),
        }
    }

    /// The batch's identity: the header's (`head`), or its own, `xxh3_64` of its body,
    /// hashed the first time it is asked for (a format before 3: its CRC). One whose own is 0
    /// is never rewritten (`without`).
    pub fn ident(&self) -> u64 {
        match (self.head, self.wide) {
            (0, true) => *self.own.get_or_init(|| batch_ident(&self.bytes)),
            (h, _) => h,
        }
    }

    /// Events without dedup keys.
    pub fn encode(log: &LogId, first_seq: u64, events: &[(u64, &[u8])]) -> Result<Bytes> {
        Self::encode_events(log, first_seq, 0, events, true, |&(t, p)| {
            (t, Some((&b""[..], p)))
        })
    }

    /// Events without dedup keys in format 1, the bytes of the release before format 3's
    /// `encode`: a record a node builds again elsewhere or later under the same batch id (an
    /// audit record, `audit_batch`; a delete's floor), which must be the bytes a node of that
    /// release built (review of an earlier change). Limitation: format 3 once no release before it is a
    /// peer and no such record is pending.
    pub fn encode_v1(log: &LogId, first_seq: u64, events: &[(u64, &[u8])]) -> Result<Bytes> {
        ensure!(!events.is_empty(), "empty batch");
        ensure!(
            events.len() as u64 <= MAX_EVENTS_PER_BATCH as u64,
            "too many events"
        );
        ensure!(
            log.stream.len() <= MAX_NAME && log.writer.len() <= MAX_NAME,
            "name too long"
        );
        ensure!(
            !log.stream.is_empty() && !log.writer.is_empty(),
            "empty name"
        );
        first_seq
            .checked_add(events.len() as u64)
            .context("sequence overflow")?;
        let payload: usize = events.iter().map(|(_, p)| 12 + p.len()).sum();
        let len = 4 + 2 + log.stream.len() + 2 + log.writer.len() + 8 + 8 + 4 + payload + 4;
        ensure!(len <= MAX_BATCH_BYTES, "batch too large ({len} bytes)");
        let mut b = BytesMut::with_capacity(len);
        b.put_slice(BATCH_MAGIC_V1);
        b.put_u16_le(log.stream.len() as u16);
        b.put_slice(log.stream.as_bytes());
        b.put_u16_le(log.writer.len() as u16);
        b.put_slice(log.writer.as_bytes());
        b.put_u64_le(log.epoch);
        b.put_u64_le(first_seq);
        b.put_u32_le(events.len() as u32);
        for (t, p) in events {
            b.put_u64_le(*t);
            b.put_u32_le(p.len() as u32);
            b.put_slice(p);
        }
        let crc = crc32c::crc32c(&b);
        b.put_u32_le(crc);
        debug_assert_eq!(b.len(), len);
        Ok(b.freeze())
    }

    /// `encode_keyed` in format 2 (a 32-bit identity, its CRC), the bytes of the release before
    /// format 3's `encode_keyed`: a node's own keyed records (a reader's position), which its
    /// peers of that release take in a rollout. Limitation: format 3 once no release before it
    /// is a peer.
    pub fn encode_keyed_v2(
        log: &LogId,
        first_seq: u64,
        events: &[(u64, &[u8], &[u8])],
    ) -> Result<Bytes> {
        Self::encode_events(log, first_seq, 0, events, false, |&(t, k, p)| {
            (t, Some((k, p)))
        })
    }

    /// Events of `(time, dedup key, payload)`; an empty key is never deduplicated.
    pub fn encode_keyed(
        log: &LogId,
        first_seq: u64,
        events: &[(u64, &[u8], &[u8])],
    ) -> Result<Bytes> {
        Self::encode_events(log, first_seq, 0, events, true, |&(t, k, p)| {
            (t, Some((k, p)))
        })
    }

    /// `None` is a tombstone.
    /// `ident` 0: the batch is its own identity. Format 3, or 2 (a 32-bit identity) unless `wide`.
    /// `events` each read as a raw event by `raw` (no vector of them first: `Batch::encode`
    /// is the bench gate's `encode_batch`).
    fn encode_events<'a, E>(
        log: &LogId,
        first_seq: u64,
        ident: u64,
        events: &'a [E],
        wide: bool,
        raw: impl Fn(&'a E) -> RawEvent<'a>,
    ) -> Result<Bytes> {
        ensure!(!events.is_empty(), "empty batch");
        ensure!(
            events.len() as u64 <= MAX_EVENTS_PER_BATCH as u64,
            "too many events"
        );
        ensure!(
            log.stream.len() <= MAX_NAME && log.writer.len() <= MAX_NAME,
            "name too long"
        );
        ensure!(
            !log.stream.is_empty() && !log.writer.is_empty(),
            "empty name"
        );
        first_seq
            .checked_add(events.len() as u64)
            .context("sequence overflow")?;
        let mut payload = 0;
        for e in events {
            if let (_, Some((k, p))) = raw(e) {
                ensure!(k.len() <= MAX_KEY, "dedup key too long");
                ensure!(p.len() < TOMBSTONE as usize, "payload too large");
                payload += k.len() + p.len();
            }
            payload += 14;
        }
        let id_len = if wide { 8 } else { 4 };
        let len =
            4 + 2 + log.stream.len() + 2 + log.writer.len() + 8 + 8 + 4 + id_len + payload + 4;
        ensure!(len <= MAX_BATCH_BYTES, "batch too large ({len} bytes)");
        let mut b = BytesMut::with_capacity(len);
        b.put_slice(if wide { BATCH_MAGIC } else { BATCH_MAGIC_V2 });
        b.put_u16_le(log.stream.len() as u16);
        b.put_slice(log.stream.as_bytes());
        b.put_u16_le(log.writer.len() as u16);
        b.put_slice(log.writer.as_bytes());
        b.put_u64_le(log.epoch);
        b.put_u64_le(first_seq);
        b.put_u32_le(events.len() as u32);
        match wide {
            true => b.put_u64_le(ident),
            false => b.put_u32_le(ident as u32),
        }
        for e in events {
            let (t, e) = raw(e);
            let (k, p) = e.unwrap_or((b"", b""));
            let len = if e.is_some() {
                p.len() as u32
            } else {
                TOMBSTONE
            };
            // (an event's head in one write: time, key length, payload length)
            let mut head = [0u8; 14];
            head[..8].copy_from_slice(&t.to_le_bytes());
            head[8..10].copy_from_slice(&(k.len() as u16).to_le_bytes());
            head[10..].copy_from_slice(&len.to_le_bytes());
            b.put_slice(&head);
            b.put_slice(k);
            b.put_slice(p);
        }
        let crc = crc32c::crc32c(&b);
        b.put_u32_le(crc);
        debug_assert_eq!(b.len(), len);
        Ok(b.freeze())
    }

    /// The stream a batch's bytes name, from its header alone: nothing else is validated
    /// (`parse`). None: too short to name one.
    pub fn stream_of(bytes: &[u8]) -> Option<&[u8]> {
        let n = u16::from_le_bytes(bytes.get(4..6)?.try_into().ok()?) as usize;
        bytes.get(6..6 + n)
    }

    /// The writer a batch's bytes name, from its header alone, as `stream_of`.
    pub fn writer_of(bytes: &[u8]) -> Option<&[u8]> {
        let at = 6 + Batch::stream_of(bytes)?.len();
        let n = u16::from_le_bytes(bytes.get(at..at + 2)?.try_into().ok()?) as usize;
        bytes.get(at + 2..at + 2 + n)
    }

    /// The length a compressed batch's block decompresses to, from its header alone (0 for one
    /// that is not compressed, or too short to say): what a node decompressing it holds in
    /// memory. `parse` checks it against the events' lengths and bounds it (4 x
    /// `MAX_BATCH_BYTES`); read before `parse`, it is clamped to that bound, so a header
    /// claiming more is charged no more than the most `parse` would take.
    pub fn raw_len_of(bytes: &[u8]) -> usize {
        // (magic, stream, writer, epoch, first seq, count, identity)
        let Some((_, wide, Some(_))) = bytes.get(..4).and_then(format_of) else {
            return 0;
        };
        let names = Batch::stream_of(bytes).zip(Batch::writer_of(bytes));
        let head = if wide { 28 } else { 24 };
        let at = names.map_or(usize::MAX, |(s, w)| 4 + 2 + s.len() + 2 + w.len() + head);
        match bytes.get(at..at.saturating_add(4)) {
            Some(n) => {
                (u32::from_le_bytes(n.try_into().unwrap()) as usize).min(MAX_BATCH_BYTES * 4)
            }
            _ => 0,
        }
    }

    /// Parses and fully validates (checksum, structure, bounds) a batch.
    pub fn parse(bytes: Bytes) -> Result<Batch> {
        ensure!(bytes.len() <= MAX_BATCH_BYTES, "batch too large");
        ensure!(bytes.len() >= 4 + 2 + 2 + 20 + 4, "batch too short");
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        let crc = u32::from_le_bytes(crc.try_into().unwrap());
        ensure!(crc32c::crc32c(body) == crc, "batch checksum mismatch");
        let mut c = body;
        let (v1, wide, codec) = format_of(&c[..4]).context("bad batch magic")?;
        let compressed = codec.is_some();
        c.advance(4);
        let stream = take_str(&mut c)?;
        let writer = take_str(&mut c)?;
        ensure!(c.remaining() >= 20, "truncated header");
        let epoch = c.get_u64_le();
        let first_seq = c.get_u64_le();
        let count = c.get_u32_le();
        let ident = match (v1, wide) {
            (true, _) => 0,
            (false, true) => {
                ensure!(c.remaining() >= 8, "truncated header");
                c.get_u64_le()
            }
            (false, false) => {
                ensure!(c.remaining() >= 4, "truncated header");
                c.get_u32_le() as u64
            }
        };
        // (0 is the batch's own identity, taken when asked in format 3: `ident`)
        let head = match (ident, wide) {
            (0, false) => crc as u64,
            (i, _) => i,
        };
        ensure!(
            count > 0 && count <= MAX_EVENTS_PER_BATCH,
            "bad event count"
        );
        first_seq
            .checked_add(count as u64)
            .context("sequence overflow")?;
        let raw_len = if compressed {
            ensure!(c.remaining() >= 4, "truncated header");
            c.get_u32_le()
        } else {
            0
        };
        let events_off = body.len() - c.remaining();
        let mut z = None;
        let mut kept = 0;
        if compressed {
            let mut sum = 0u64;
            for _ in 0..count {
                ensure!(c.remaining() >= 14, "truncated event");
                c.advance(8);
                let (k, n) = (c.get_u16_le() as usize, c.get_u32_le());
                ensure!(
                    k <= MAX_KEY && (n & DROPPED == 0 || k == 0),
                    "bad event column"
                );
                ensure!(c.remaining() >= k, "truncated key");
                c.advance(k);
                sum += (n & !DROPPED) as u64;
                kept += (n & DROPPED == 0) as u32;
            }
            ensure!(
                sum == raw_len as u64 && raw_len as usize <= MAX_BATCH_BYTES * 4,
                "bad raw length"
            );
            ensure!(c.remaining() >= 4, "truncated block");
            let n = c.get_u32_le() as usize;
            ensure!(c.remaining() == n, "bad block length");
            z = codec.map(|codec| (body.len() - n, raw_len, codec));
        } else {
            for _ in 0..count {
                let n = if v1 {
                    // format 1: time and payload length only
                    ensure!(c.remaining() >= 12, "truncated event");
                    c.advance(8);
                    let n = c.get_u32_le();
                    ensure!(n != TOMBSTONE, "bad payload length");
                    kept += 1;
                    n as usize
                } else {
                    // (`take_event`, written out: the bench gate's `parse_batch`)
                    ensure!(c.remaining() >= 14, "truncated event");
                    c.advance(8);
                    let (k, n) = (c.get_u16_le() as usize, c.get_u32_le());
                    ensure!(k <= MAX_KEY, "dedup key too long");
                    if n == TOMBSTONE {
                        ensure!(k == 0, "tombstone with a key");
                        0
                    } else {
                        kept += 1;
                        k + n as usize
                    }
                };
                ensure!(c.remaining() >= n, "truncated payload");
                c.advance(n);
            }
            ensure!(c.remaining() == 0, "trailing bytes in batch");
        }
        Ok(Batch {
            id: BatchId {
                log: LogId {
                    stream,
                    writer,
                    epoch,
                },
                first_seq,
            },
            count,
            bytes,
            events_off,
            v1,
            wide,
            z,
            head,
            own: std::sync::OnceLock::new(),
            kept,
            accept_ms: None,
        })
    }

    /// Events of `(time, dedup key, payload)` with every payload in one lz4 block (PCZ2).
    pub fn encode_compressed(
        log: &LogId,
        first_seq: u64,
        events: &[(u64, &[u8], &[u8])],
    ) -> Result<Bytes> {
        Self::encode_with(BatchCodec::Lz4, log, first_seq, events)
    }

    /// Events of `(time, dedup key, payload)` with every payload in one block of `codec`.
    pub fn encode_with(
        codec: BatchCodec,
        log: &LogId,
        first_seq: u64,
        events: &[(u64, &[u8], &[u8])],
    ) -> Result<Bytes> {
        let raw: Vec<u8> = events
            .iter()
            .flat_map(|(_, _, p)| p.iter().copied())
            .collect();
        let cols: Vec<ZColumn<'_>> = events
            .iter()
            .map(|&(t, k, p)| (t, k, p.len() as u32, false))
            .collect();
        Self::encode_z(
            codec.magic(true),
            log,
            first_seq,
            0,
            &cols,
            raw.len() as u32,
            &codec.compress(&raw),
        )
    }

    /// `magic`: its codec's in its format (`BatchCodec::magic`).
    fn encode_z(
        magic: &[u8; 4],
        log: &LogId,
        first_seq: u64,
        ident: u64,
        cols: &[ZColumn<'_>],
        raw_len: u32,
        block: &[u8],
    ) -> Result<Bytes> {
        let wide = format_of(magic).is_some_and(|f| f.1);
        ensure!(
            !cols.is_empty() && cols.len() <= MAX_EVENTS_PER_BATCH as usize,
            "bad event count"
        );
        ensure!(
            !log.stream.is_empty() && !log.writer.is_empty(),
            "empty name"
        );
        ensure!(
            log.stream.len() <= MAX_NAME && log.writer.len() <= MAX_NAME,
            "name too long"
        );
        first_seq
            .checked_add(cols.len() as u64)
            .context("sequence overflow")?;
        let mut b = BytesMut::with_capacity(64 + cols.len() * 24 + block.len());
        b.put_slice(magic);
        for n in [&log.stream, &log.writer] {
            b.put_u16_le(n.len() as u16);
            b.put_slice(n.as_bytes());
        }
        b.put_u64_le(log.epoch);
        b.put_u64_le(first_seq);
        b.put_u32_le(cols.len() as u32);
        match wide {
            true => b.put_u64_le(ident),
            false => b.put_u32_le(ident as u32),
        }
        b.put_u32_le(raw_len);
        for &(t, k, n, dropped) in cols {
            ensure!(
                k.len() <= MAX_KEY && n & DROPPED == 0,
                "dedup key or payload too long"
            );
            b.put_u64_le(t);
            let k = if dropped { &b""[..] } else { k };
            b.put_u16_le(k.len() as u16);
            // n < DROPPED (checked above): adding the flag sets its bit
            b.put_u32_le(if dropped { n + DROPPED } else { n });
            b.put_slice(k);
        }
        b.put_u32_le(block.len() as u32);
        b.put_slice(block);
        ensure!(b.len() + 4 <= MAX_BATCH_BYTES, "batch too large");
        let crc = crc32c::crc32c(&b);
        b.put_u32_le(crc);
        Ok(b.freeze())
    }

    /// PCZ2 event columns.
    fn columns(&self) -> impl Iterator<Item = ZColumn<'_>> + '_ {
        let mut c = &self.bytes[self.events_off..];
        (0..self.count).map(move |_| {
            let t = c.get_u64_le();
            let (k, n) = (c.get_u16_le() as usize, c.get_u32_le());
            let key = &c[..k];
            c.advance(k);
            (t, key, n & !DROPPED, n & DROPPED != 0)
        })
    }

    /// Every event but dropped ones as (seq, time, key, payload); decompresses a PCZ2 block.
    fn walk(&self) -> Result<Vec<Walked<'_>>> {
        let first = self.id.first_seq;
        let Some((off, raw_len, codec)) = self.z else {
            return Ok(self
                .raw()
                .enumerate()
                .filter_map(|(i, (t, e))| {
                    e.map(|(k, p)| (first + i as u64, t, k, self.bytes.slice_ref(p)))
                })
                .collect());
        };
        let block = &self.bytes[off..self.bytes.len() - 4];
        let raw = Bytes::from(codec.decompress(block, raw_len as usize)?);
        let mut at = 0usize;
        let mut out = Vec::with_capacity(self.count as usize);
        for (i, (t, k, n, dropped)) in self.columns().enumerate() {
            let n = n as usize;
            if !dropped {
                out.push((first + i as u64, t, k, raw.slice(at..at + n)));
            }
            at += n;
        }
        Ok(out)
    }

    /// The batch's events without dropped ones; an error if a compressed block is damaged.
    pub fn try_events(&self) -> Result<Vec<Event>> {
        Ok(self
            .walk()?
            .into_iter()
            .map(|(seq, t, _, payload)| Event {
                stream: self.id.log.stream.clone(),
                writer: self.id.log.writer.clone(),
                epoch: self.id.log.epoch,
                seq,
                event_time_us: t,
                payload,
            })
            .collect())
    }

    /// Calls `f(seq, event_time_us, payload)` for each non-dropped event without allocating a
    /// `Vec<Event>` or cloning `stream`/`writer` strings; an error if a compressed block is damaged.
    pub fn visit_events(&self, mut f: impl FnMut(u64, u64, &[u8])) -> Result<()> {
        let first = self.id.first_seq;
        if let Some((off, raw_len, codec)) = self.z {
            let block = &self.bytes[off..self.bytes.len() - 4];
            let raw = codec.decompress(block, raw_len as usize)?;
            let mut at = 0usize;
            for (i, (t, _, n, dropped)) in self.columns().enumerate() {
                let n = n as usize;
                if !dropped {
                    f(first + i as u64, t, &raw[at..at + n]);
                }
                at += n;
            }
            return Ok(());
        }
        for (i, (t, e)) in self.raw().enumerate() {
            if let Some((_, p)) = e {
                f(first + i as u64, t, p);
            }
        }
        Ok(())
    }

    /// `(time, key, payload)` of every event, `None` for a tombstone.
    fn raw(&self) -> impl Iterator<Item = RawEvent<'_>> + '_ {
        let mut c = &self.bytes[self.events_off..self.bytes.len() - 4];
        (0..self.count).map(move |_| {
            let t = u64::from_le_bytes(c[..8].try_into().unwrap());
            let (k, n) = take_event(&mut c, self.v1).expect("validated by parse");
            let e = n.map(|n| (&c[..k], &c[k..k + n]));
            c.advance(k + n.unwrap_or(0));
            (t, e)
        })
    }

    /// `(seq, time, key, payload)` of every event but tombstones; an empty key for keyless
    /// events.
    pub fn keyed(&self) -> Result<Vec<Keyed>> {
        Ok(self
            .walk()?
            .into_iter()
            .map(|(seq, t, k, p)| (seq, t, k.to_vec(), p))
            .collect())
    }

    /// Each event's dedup key; `None` for no key or a dropped event. Never decompresses.
    pub fn keys(&self) -> Box<dyn Iterator<Item = Option<&[u8]>> + '_> {
        if self.z.is_some() {
            return Box::new(
                self.columns()
                    .map(|(_, k, _, dropped)| Some(k).filter(|k| !dropped && !k.is_empty())),
            );
        }
        Box::new(
            self.raw()
                .map(|(_, e)| e.map(|(k, _)| k).filter(|k| !k.is_empty())),
        )
    }

    /// This batch with the flagged events dropped (same identity and sequence numbers), in its
    /// own format: 3, or 2 for one of a format before 3 (a keyless one of format 1 too, under
    /// its 32-bit identity), which a node of a release before 3 still reads in a rollout. A compressed block is
    /// kept as it is: dropping never recompresses. A batch whose own identity is 0 is kept
    /// whole: a header names it as 0, which says "my own", and its rewrite would be named by
    /// the rewrite's bytes on the nodes it is copied to (its duplicates are stored instead,
    /// one batch in 2^64; of a format before 3, whose CRC is 0, in 2^32: the Identity model's
    /// `whole`).
    pub fn without(&self, drop: &[bool]) -> Result<Bytes> {
        ensure!(drop.len() == self.count as usize, "one flag per event");
        if !drop.contains(&true) || self.ident() == 0 {
            return Ok(self.bytes.clone());
        }
        if let Some((off, raw_len, codec)) = self.z {
            let cols: Vec<ZColumn<'_>> = self
                .columns()
                .zip(drop)
                .map(|((t, k, n, d), &x)| (t, k, n, d || x))
                .collect();
            return Self::encode_z(
                codec.magic(self.wide),
                &self.id.log,
                self.id.first_seq,
                self.ident(),
                &cols,
                raw_len,
                &self.bytes[off..self.bytes.len() - 4],
            );
        }
        let events: Vec<_> = self
            .raw()
            .zip(drop)
            .map(|((t, e), &d)| (t, e.filter(|_| !d)))
            .collect();
        Self::encode_events(
            &self.id.log,
            self.id.first_seq,
            self.ident(),
            &events,
            self.wide,
            |&e| e,
        )
    }

    /// Events stored with their payload: neither dropped as a duplicate nor a tombstone (a
    /// PCZ2 block has none).
    pub fn kept(&self) -> u64 {
        self.kept as u64
    }

    pub fn end_seq(&self) -> u64 {
        self.id.first_seq + self.count as u64
    }

    /// Whether its events read: a compressed block that does not decompress to its length is
    /// an error (parsing does not decompress). A node refuses such a batch from a client
    /// before it acknowledges it: the CRC covers the block, so only a broken or
    /// hostile producer makes one, and stored it would be acknowledged and unreadable.
    pub fn readable(&self) -> Result<()> {
        match self.z {
            Some(_) => self.visit_events(|_, _, _| {}),
            None => Ok(()),
        }
    }

    /// The batch's events, without dropped ones. A damaged compressed block (only a broken
    /// producer can write one: the CRC covers it; a node refuses it, `readable`) yields none;
    /// `try_events` reports it.
    pub fn events(&self) -> impl Iterator<Item = Event> + use<> {
        self.try_events().unwrap_or_default().into_iter()
    }
}

/// Skips the event time; returns (key length, payload length), `None` for a tombstone.
fn take_event(c: &mut &[u8], v1: bool) -> Result<(usize, Option<usize>)> {
    if v1 {
        ensure!(c.remaining() >= 12, "truncated event");
        c.advance(8);
        let n = c.get_u32_le();
        ensure!(n != TOMBSTONE, "bad payload length");
        return Ok((0, Some(n as usize)));
    }
    ensure!(c.remaining() >= 14, "truncated event");
    c.advance(8);
    let k = c.get_u16_le() as usize;
    let n = c.get_u32_le();
    ensure!(k <= MAX_KEY, "dedup key too long");
    if n == TOMBSTONE {
        ensure!(k == 0, "tombstone with a key");
        return Ok((0, None));
    }
    Ok((k, Some(n as usize)))
}

fn take_str(c: &mut &[u8]) -> Result<String> {
    ensure!(c.remaining() >= 2, "truncated name");
    let n = c.get_u16_le() as usize;
    ensure!(
        n > 0 && n <= MAX_NAME && c.remaining() >= n,
        "bad name length"
    );
    let s = std::str::from_utf8(&c[..n])
        .context("name not utf8")?
        .to_owned();
    c.advance(n);
    Ok(s)
}

// ---------------------------------------------------------------------------
// RPC frames
// ---------------------------------------------------------------------------
//
// frame := u32 len | u8 kind | u64 req_id | body          (len covers kind..body)
//
// Hot-path bodies (Append / Replicate / Ack) are hand-encoded; the rare
// control messages use JSON.

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Hello = 1,
    Append = 2,
    Replicate = 3,
    Ack = 4,
    Control = 5,
    ControlResp = 6,
    Error = 7,
    /// Response to `Control::Fetch`: repeated `u32 len | batch`.
    Batches = 8,
    /// Open a live feed of one stream from a cursor (JSON `Subscribe`); answered by `Push`
    /// frames carrying its req_id, each one raw batch (the first empty: the feed is open), or
    /// by an `Error` (one without a stream and a cursor is refused, `PEER_PROTOCOL` 6).
    Subscribe = 9,
    Push = 10,
    /// A message of the control plane's log between two nodes (`consensus::Wire`), and its
    /// answer: only a peer sends one.
    Raft = 11,
    /// A live feed of a set of streams, JSON `SubscribeMany`: sent first to open it, then on
    /// its req_id to change the set. Each change is answered by `ControlResp` frames (JSON
    /// `FeedChanged`), in order with the feed's `Push` frames (one raw batch each, which names
    /// its stream): in parts, one from the node the feed is on for its own streams and one from
    /// each node that carries some of the others, each part naming its streams. A node of a
    /// version before it refuses the frame (an unknown kind), never serves it as a feed of
    /// every stream.
    SubscribeMany = 12,
    /// Several replicates without their times in one frame, a peer's of protocol 6 alone: removed
    /// in peer protocol 10 (`ReplicateTimed` took its place at 7), kept only so a node refuses it
    /// by name (`REPLICATE_MANY_REMOVED`).
    ReplicateMany = 13,
    /// Several appends to one node in one frame (the batched-appends plan, item 5;
    /// crates/models/src/append_many.rs), `encode_append_many`'s body, answered by one `Ack`
    /// frame of one ack per append, in order (`encode_acks`). Each append is served exactly as
    /// an `Append` of it would be: only the frame is shared. Every node speaks it: one whose
    /// hello answer says a `PEER_PROTOCOL` below 2 is refused (`peer_protocol`).
    AppendMany = 14,
    /// An A/B standby collector's hash-only append (its events' dedup hashes alone), removed in
    /// peer protocol 4: kept only so a node refuses it by name (`HASH_ONLY_REMOVED`) on its
    /// req_id, rather than close the connection on an unknown kind. Its old answer, a want
    /// (16), is reserved: a node of protocol 3 still sends one, so no kind may take its number.
    HashOnly = 15,
    /// A node's answer to a `ReadCursor` that asks for `times` (`encode_timed_batches`'s body):
    /// each batch's node time, then the batches as `Batches` holds them, one time a batch (peer
    /// protocol 7, `TIMED_PROTOCOL`). Sent only to a reader that asked, on a connection whose
    /// hello says protocol 7 or more (a relay of a version before it could not read it): a node
    /// of a version before it ignores the field and answers `Batches`, and the reader takes
    /// those as batches without times, counted.
    TimedBatches = 17,
    /// Several replicates to one peer in one frame, each with its batch's accept time (    /// the batched-appends plan, item 4; crates/models/src/replicate_many.rs),
    /// `encode_replicate_timed`'s body, answered by one `Ack` frame of one ack per batch, in
    /// order (`encode_acks`). Each batch is taken exactly as a `Replicate` of it would be: only
    /// the frame is shared. Every peer speaks it (protocol 7 on: `OLDEST_PEER_PROTOCOL`).
    ReplicateTimed = 18,
    /// An owned stream's request to the node that runs its owner (`OwnerReq`, a coordinator:
    /// the design notes, complexity audit S5; crates/models/src/owner_rpc.rs), and its
    /// answer (`OwnerResp`), each `encode_owner`'s body: a JSON head, then raw bytes (an
    /// append's batch, a read's batches). A coordinator's `Control::Own` with its batch to a
    /// peer goes in one too (`OwnerReq::Peer`). Peer protocol 11 (`OWNER_PROTOCOL`): a node of
    /// a version before it refuses the frame (an unknown kind).
    Owner = 19,
}

/// What a node answers a client's `Control::Promise` or `Control::Own` (an owner run by an SDK
/// of a version before `Kind::Owner`): forbidden, which such an SDK passes on as it is.
pub const OWNER_MOVED: &str = "forbidden: an owned stream's owner runs on a node since peer \
     protocol 11 (frame kind 19, `Kind::Owner`): upgrade the SDK";

/// What a node answers a `Kind::ReplicateMany` frame.
pub const REPLICATE_MANY_REMOVED: &str = "a frame of replicates without times (frame kind 13, a \
     peer's of peer protocol 6) was removed in peer protocol 10: upgrade that peer through a \
     release of peer protocol 9 first";

/// What a node answers a `Kind::HashOnly` frame.
pub const HASH_ONLY_REMOVED: &str = "a hash-only append (an A/B standby collector's, frame kind \
     15) was removed in peer protocol 4: send the events in full, as an append";

impl Kind {
    pub fn from_u8(v: u8) -> Result<Kind> {
        Ok(match v {
            1 => Kind::Hello,
            2 => Kind::Append,
            3 => Kind::Replicate,
            4 => Kind::Ack,
            5 => Kind::Control,
            6 => Kind::ControlResp,
            7 => Kind::Error,
            8 => Kind::Batches,
            9 => Kind::Subscribe,
            10 => Kind::Push,
            11 => Kind::Raft,
            12 => Kind::SubscribeMany,
            13 => Kind::ReplicateMany,
            14 => Kind::AppendMany,
            15 => Kind::HashOnly,
            16 => bail!(
                "frame kind 16 is reserved (an A/B standby's want, removed in peer protocol 4)"
            ),
            17 => Kind::TimedBatches,
            18 => Kind::ReplicateTimed,
            19 => Kind::Owner,
            _ => bail!("unknown frame kind {v}"),
        })
    }
}

#[derive(Clone, Debug)]
pub struct Frame {
    pub kind: Kind,
    pub req_id: u64,
    pub body: Bytes,
}

impl Frame {
    pub fn new(kind: Kind, req_id: u64, body: Bytes) -> Self {
        Frame { kind, req_id, body }
    }
    /// The frame's bytes, `rpc::encode_header`'s header (checked: a frame past what a reader
    /// takes, `MAX_FRAME_BYTES`, is the caller's bug, never written) and its body.
    pub fn encode_into(&self, out: &mut BytesMut) {
        let h = crate::rpc::encode_header(self).unwrap_or_else(|e| panic!("{e}"));
        out.reserve(13 + self.body.len());
        out.put_slice(&h);
        out.put_slice(&self.body);
    }
}

/// Append body: u8 copies | batch
pub fn encode_append(copies: u8, batch: &Bytes) -> Bytes {
    let mut b = BytesMut::with_capacity(1 + batch.len());
    b.put_u8(copies);
    b.put_slice(batch);
    b.freeze()
}

pub fn decode_append(mut body: Bytes) -> Result<(u8, Bytes)> {
    ensure!(!body.is_empty(), "empty append");
    let copies = body.get_u8();
    Ok((copies, body))
}

/// Replicate body: u32 origin node | batch
/// A hand-off's copy (`Node::hand_off_stream`) is a replicate whose origin has this bit: its
/// node takes it as repair takes a copy, not fenced (the CursorBound model in crates/models/src/cursor.rs, Repair). A
/// node of a version before it refuses it (not its peer's id), and the hand-off is tried again.
pub const HANDOFF: u32 = 1 << 31;

pub fn encode_replicate(origin: u32, batch: &Bytes) -> Bytes {
    let mut b = BytesMut::with_capacity(4 + batch.len());
    b.put_u32_le(origin);
    b.put_slice(batch);
    b.freeze()
}

/// The protocol this version speaks, in a node's answer to a hello, a peer's or a client's
/// (`u32`, little endian; the gateway's frames door says it too). A node of a version before it
/// answered with an empty body: 0.
/// 1: `Kind::ReplicateMany`. 2: `Kind::AppendMany`. 3: an A/B standby's hash-only appends and
/// their wants. 4: those removed (`Kind::HashOnly`, refused). 5: `ControlResp::Latest` says
/// each value's order, always (a client merges several nodes' newest values by it). 6:
/// `Kind::Subscribe` is a feed of one stream from a cursor alone (`Subscribe`): one without is
/// refused. A node of 5 refuses such a request in turn (it asks for `from_start`), loudly, and
/// its reader opens the feed on another node; all else it speaks the same, so at 6 a hello
/// answer of 5 was still taken (`OLDEST_PEER_PROTOCOL`): a rollout crossed it.
/// 7: a read may ask for its batches' node times (`ReadCursor::times`, answered
/// `Kind::TimedBatches`); a node of 6 ignores the field and answers `Batches`, which a reader
/// takes by its own clock, counted.
/// 8: `ControlResp::Cursor` says a position's order (`order`), by which a client keeps the
/// newest of several nodes' positions; a node of 7 says none, which a client ranks below one
/// that says it (`newest_position`), so at 8 a hello answer of 7 (and of 6) is still taken.
/// 9: a group's position is the join of its commits of the highest generation (the Resume
/// model's rule A): `Control::Commit` says the reader's generation, and `ControlResp::Cursor`
/// answers a `Position` with its record's. A node of 8 ignores both (it keeps the newest by its clock, and answers
/// neither, read as 0), so at 9 a hello answer of 8 (and of 6 and 7) is still taken: a
/// rewind is the newest commit there by the node's clock, and the highest generation here.
/// 10: `ControlResp::Status` names at most `STATUS_LOGS` logs and says how many there are
/// (`logs_total`); a node of 9 names every log and says none, read as 0, so at 10 a hello answer
/// of 9 (and of 6 to 8) is still taken.
/// 11: `Kind::Owner`, an owned stream's owner on a node (`OWNER_PROTOCOL`); a coordinator
/// sends a peer of 9 or 10 its `Control::Own` in JSON, as before, so at 11 a hello answer of 9
/// or 10 is still taken.
/// Protocols 1 to 8 are no longer spoken (`OLDEST_PEER_PROTOCOL`).
/// (A new control request is no new protocol: a node of a version before it refuses the
/// request, an unknown op, and keeps the connection; see `Control::ScopeOf`.)
pub const PEER_PROTOCOL: u32 = 11;

/// The first peer protocol with `Kind::Owner`: a coordinator sends a peer an owner's batch in
/// one (`OwnerReq::Peer`) only if its hello says it; else `Control::Own` in JSON.
pub const OWNER_PROTOCOL: u32 = 11;

/// The first peer protocol with a read's node times (`ReadCursor::times`): a node answers them
/// only on a connection whose hello says it (`Hello::protocol`).
pub const TIMED_PROTOCOL: u32 = 7;

/// The oldest peer protocol a node or a client takes (`peer_protocol`), the previous release's
/// (this one's and the one before alone are kept, until 1.0): a node of 9 speaks every kind
/// this version sends to it (an owner's `Control::Own` in JSON: `OWNER_PROTOCOL`), and answers
/// a status of every log without its total, read as 0; so a cluster rolls from 9 or 10 to 11 a
/// node at a time (features/upgrade.feature). A node of 8 or below is refused, naming its protocol: it rolls through a release of 9 first.
pub const OLDEST_PEER_PROTOCOL: u32 = 9;

/// A node whose hello answer says a peer protocol below `OLDEST_PEER_PROTOCOL` (`peer_protocol`).
#[derive(Debug)]
pub struct OldProtocol(pub u32);

impl std::fmt::Display for OldProtocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a node of peer protocol {} (0: its hello answer says none): this node speaks \
             {PEER_PROTOCOL}",
            self.0
        )
    }
}

impl std::error::Error for OldProtocol {}

/// The peer protocol a hello's answer says (`PEER_PROTOCOL`; 0 for an empty one), refused
/// below `OLDEST_PEER_PROTOCOL` (`OldProtocol`): such a node closes the connection on a kind it does not
/// know, and no release kept is one (features/upgrade.feature).
pub fn peer_protocol(answer: &[u8]) -> Result<u32> {
    let v = (answer.get(..4)).map_or(0, |b| u32::from_le_bytes(b.try_into().unwrap()));
    match v >= OLDEST_PEER_PROTOCOL {
        true => Ok(v),
        false => Err(OldProtocol(v).into()),
    }
}

/// `Kind::ReplicateTimed`'s body: `u32 origin | repeated (u32 len | u64 accept_ms | batch)`, at
/// least one part, each with its time and a batch: when each batch was accepted (`Batch::accept_ms`),
/// which the peer logs it with. The origin may carry `HANDOFF`, as `encode_replicate`'s.
pub fn encode_replicate_timed<'a, I>(origin: u32, batches: I) -> Bytes
where
    I: IntoIterator<Item = (&'a Bytes, u64)>,
    I::IntoIter: Clone,
{
    let batches = batches.into_iter();
    let n: usize = batches.clone().map(|(b, _)| 12 + b.len()).sum();
    let mut b = BytesMut::with_capacity(4 + n);
    b.put_u32_le(origin);
    for (x, t) in batches {
        b.put_u32_le(8 + x.len() as u32);
        b.put_u64_le(t);
        b.put_slice(x);
    }
    b.freeze()
}

/// `encode_replicate_timed`'s origin and each batch with its accept time, each a slice of `body`.
pub fn decode_replicate_timed(body: Bytes) -> Result<(u32, Vec<(u64, Bytes)>)> {
    let (origin, parts) = replicate_timed_parts(&body).context("a damaged replicate frame")?;
    let at = |r: std::ops::Range<usize>| {
        let t = u64::from_le_bytes(body[r.start..r.start + 8].try_into().unwrap());
        (t, body.slice(r.start + 8..r.end))
    };
    Ok((origin, parts.into_iter().map(at).collect()))
}

/// The parts of a `Kind::ReplicateTimed` body, each a time and a batch (Kani: `proofs`).
fn replicate_timed_parts(b: &[u8]) -> Option<(u32, Vec<std::ops::Range<usize>>)> {
    let origin = u32::from_le_bytes(b.get(..4)?.try_into().ok()?);
    let parts = parts(b, 4, MAX_PARTS_PER_FRAME)?;
    parts.iter().all(|r| r.len() > 8).then_some((origin, parts))
}

/// The parts of `b` from `at` on, `repeated (u32 len | part)`, where each lies in it: at least
/// one and at most `max`, none empty, covering the rest of `b` (Kani: `proofs`).
fn parts(b: &[u8], mut at: usize, max: usize) -> Option<Vec<std::ops::Range<usize>>> {
    let word = |at: usize| Some(u32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?));
    let mut out = vec![];
    while at < b.len() {
        if out.len() == max {
            return None;
        }
        let n = word(at)? as usize;
        let r = at + 4
            ..(at + 4)
                .checked_add(n)
                .filter(|&end| n > 0 && end <= b.len())?;
        at = r.end;
        out.push(r);
    }
    (!out.is_empty()).then_some(out)
}

/// `Kind::AppendMany`'s body: `repeated (u32 len | append)`, each an `Append`'s body
/// (`encode_append`), at least one, none empty.
pub fn encode_append_many(appends: &[Bytes]) -> Bytes {
    let mut b = BytesMut::with_capacity(appends.iter().map(|a| 4 + a.len()).sum());
    for a in appends {
        b.put_u32_le(a.len() as u32);
        b.put_slice(a);
    }
    b.freeze()
}

/// `encode_append_many`'s appends, each a slice of `body`.
pub fn decode_append_many(body: Bytes) -> Result<Vec<Bytes>> {
    let parts = parts(&body, 0, MAX_PARTS_PER_FRAME)
        .with_context(|| format!("a damaged append frame, or more than {MAX_PARTS_PER_FRAME}"))?;
    Ok(parts.into_iter().map(|r| body.slice(r)).collect())
}

/// `Kind::TimedBatches`' body: `u32 n | n × u64 time (ms; 0: not known) | batches`, the batches
/// as a `Kind::Batches` body holds them, one time for each, in order.
pub fn encode_timed_batches(times: &[u64], batches: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(4 + 8 * times.len() + batches.len());
    b.put_u32_le(times.len() as u32);
    for &t in times {
        b.put_u64_le(t);
    }
    b.put_slice(batches);
    b.freeze()
}

/// How many times a timed answer's bytes hold, if they hold them whole and as many batches
/// after them, whole, each with its length before it, and nothing more (an earlier change's review).
fn timed_parts(b: &[u8]) -> Option<usize> {
    let n = u32::from_le_bytes(b.get(..4)?.try_into().ok()?) as usize;
    if n > (b.len() - 4) / 8 {
        return None;
    }
    let mut rest = &b[4 + 8 * n..];
    for _ in 0..n {
        let len = u32::from_le_bytes(rest.get(..4)?.try_into().ok()?) as usize;
        rest = rest.get(4..)?.get(len..)?;
    }
    rest.is_empty().then_some(n)
}

/// `encode_timed_batches`' times and batches, refused unless the bytes hold the times whole and
/// one batch for each (`timed_parts`).
pub fn decode_timed_batches(body: Bytes) -> Result<(Vec<u64>, Bytes)> {
    let n = timed_parts(&body).with_context(|| format!("timed batches of {} bytes", body.len()))?;
    let times = (0..n)
        .map(|i| u64::from_le_bytes(body[4 + 8 * i..12 + 8 * i].try_into().unwrap()))
        .collect();
    Ok((times, body.slice(4 + 8 * n..)))
}

/// The answer to a `Kind::ReplicateMany`: each batch's ack, in order.
pub fn encode_acks(acks: &[Ack]) -> Bytes {
    let mut b = BytesMut::with_capacity(10 * acks.len());
    for a in acks {
        b.put_slice(&a.encode());
    }
    b.freeze()
}

/// `encode_acks`' acks, refused unless there is one for each of the frame's `n` batches.
pub fn decode_acks(body: Bytes, n: usize) -> Result<Vec<Ack>> {
    ensure!(
        body.len() == 10 * n,
        "{} bytes of acks for {n} batches",
        body.len()
    );
    (0..n)
        .map(|i| Ack::decode(body.slice(10 * i..10 * i + 10)))
        .collect()
}

pub fn decode_replicate(mut body: Bytes) -> Result<(u32, Bytes)> {
    ensure!(body.len() >= 4, "short replicate");
    let origin = body.get_u32_le();
    Ok((origin, body))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AckStatus {
    /// Stored durably by `copies` distinct failure domains.
    Ok = 0,
    /// Identical batch already present (idempotent retry). Same guarantees as Ok.
    Duplicate = 1,
    /// The batch identity is already used with different content.
    Conflict = 2,
    /// Fewer copies than requested were confirmed; the batch may or may not
    /// survive. Retrying the exact same batch is safe.
    Unknown = 3,
    /// Rejected before any side effect.
    Rejected = 4,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {
    pub status: AckStatus,
    /// Number of distinct failure domains with a durable copy at reply time.
    pub copies: u8,
    /// Bitmask of node ids (< 32) that confirmed a durable copy.
    pub nodes: u32,
    /// The identity of the batch the replying node stored, folded to 32 bits (`ack_crc`).
    pub crc: u32,
}

/// An identity (`Batch::ident`) as an ack names it: its two halves xored, the CRC itself for a
/// batch of a format before 3 (as a release before 3 names it). Not what a retry is matched
/// by: a node acknowledges a batch it holds under its whole identity (`Store::reserve`), and
/// the ack's word only tells one batch's ack from another's.
pub fn ack_crc(ident: u64) -> u32 {
    (ident ^ (ident >> 32)) as u32
}

impl Ack {
    pub fn encode(&self) -> Bytes {
        let mut b = BytesMut::with_capacity(10);
        b.put_u8(self.status as u8);
        b.put_u8(self.copies);
        b.put_u32_le(self.nodes);
        b.put_u32_le(self.crc);
        b.freeze()
    }
    pub fn decode(mut b: Bytes) -> Result<Ack> {
        ensure!(b.len() == 10, "bad ack length");
        let status = match b.get_u8() {
            0 => AckStatus::Ok,
            1 => AckStatus::Duplicate,
            2 => AckStatus::Conflict,
            3 => AckStatus::Unknown,
            4 => AckStatus::Rejected,
            v => bail!("bad ack status {v}"),
        };
        Ok(Ack {
            status,
            copies: b.get_u8(),
            nodes: b.get_u32_le(),
            crc: b.get_u32_le(),
        })
    }
    pub fn is_success(&self) -> bool {
        matches!(self.status, AckStatus::Ok | AckStatus::Duplicate)
    }
    /// Whether this is node `node`'s own word that it holds the batch of this identity durably.
    pub fn confirms(&self, ident: u64, node: u32) -> bool {
        self.is_success() && self.crc == ack_crc(ident) && self.nodes == 1 << node
    }
}

pub fn parse_frame_ack(f: &Frame) -> Result<Ack> {
    if f.kind != Kind::Ack {
        bail!("expected ack, got {:?}", f.kind);
    }
    Ack::decode(f.body.clone())
}

/// Storage key of a writer log: `u16 len | stream | u16 len | writer | u64 epoch`.
pub fn encode_log_key(log: &LogId) -> Vec<u8> {
    let mut v = Vec::with_capacity(12 + log.stream.len() + log.writer.len());
    put_log_key(&mut v, log);
    v
}

fn put_log_key(v: &mut Vec<u8>, log: &LogId) {
    v.extend_from_slice(&(log.stream.len() as u16).to_le_bytes());
    v.extend_from_slice(log.stream.as_bytes());
    v.extend_from_slice(&(log.writer.len() as u16).to_le_bytes());
    v.extend_from_slice(log.writer.as_bytes());
    v.extend_from_slice(&log.epoch.to_le_bytes());
}

/// The key of a record that replaces a conflicting batch under the same identity (a node that
/// held bytes a majority of nodes do not): the log key and one byte `1`. Recovery keeps the
/// replacement. A node that predates it refuses such a log ("bad log key") instead of reading it.
pub fn encode_replacing_key(log: &LogId) -> Vec<u8> {
    let mut v = encode_log_key(log);
    v.push(1);
    v
}

pub fn decode_log_key(b: &[u8]) -> Result<LogId> {
    Ok(decode_record_key(b)?.0)
}

/// A record's writer log, and whether the record replaces a conflicting batch.
pub fn decode_record_key(mut b: &[u8]) -> Result<(LogId, bool)> {
    let stream = take_str(&mut b)?;
    let writer = take_str(&mut b)?;
    let replaces = match b.len() {
        8 => false,
        9 if b[8] == 1 => true,
        _ => bail!("bad log key"),
    };
    Ok((
        LogId {
            stream,
            writer,
            epoch: u64::from_le_bytes(b[..8].try_into().unwrap()),
        },
        replaces,
    ))
}

/// A dedup id's digest for an index in this process's memory alone (a consumer's window, the
/// batches a producer has in flight, the archive's and an export's ids): seeded by a secret
/// drawn when the process starts, so no producer crafts two ids of one digest against it
///. Never sent or stored: another process's digests differ.
pub fn id_digest(key: &[u8]) -> u64 {
    use std::hash::BuildHasher;
    static SEED: std::sync::LazyLock<u64> =
        std::sync::LazyLock::new(|| std::hash::RandomState::new().hash_one(0u8));
    xxhash_rust::xxh3::xxh3_64_with_seed(key, *SEED)
}

/// A batch's own identity from its bytes, whatever its header names (`Batch::ident` of a batch
/// whose header says 0): `xxh3_64` of what precedes its CRC, or its CRC in a format before 3.
/// What an ack of bytes that may not parse names, without validating them (`parse` does). 0 for
/// bytes too short to hold a CRC (a tenant's, not yet parsed).
pub fn batch_ident(batch: &Bytes) -> u64 {
    let Some(at) = batch.len().checked_sub(4) else {
        return 0;
    };
    match batch.get(..4).and_then(format_of) {
        Some((_, true, _)) => xxhash_rust::xxh3::xxh3_64(&batch[..at]),
        _ => u32::from_le_bytes(batch[at..].try_into().unwrap()) as u64,
    }
}

/// Hello body: JSON.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Hello {
    pub token: String,
    /// Set when the connecting side is a mesh node (peer link).
    pub node_id: Option<u32>,
    /// A peer's identity in what others record it holds (`Node::asker`: its boot, and the
    /// streams it has given up): what it holds of the replicates it sends on this link is of
    /// that one (RepairSkip's `from_b`). A node before it sends none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<u64>,
    /// The peer protocol the connecting side speaks (`PEER_PROTOCOL`): a node answers a read
    /// with times (`Kind::TimedBatches`) only on a connection that says 7 or more, so a relay of
    /// a version before them, which says none, is never sent a kind it cannot read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<u32>,
}

/// A live feed of one stream from a reader's position (`Node::cursor_feed`): what a cursor read
/// from it gives, then every batch after, per writer log in sequence. A reader that lost its
/// feed opens one again, on any node, from the position after the last batch it received.
/// There is no feed without a position (`PEER_PROTOCOL` 6): of every stream, or from a stream's
/// start or from now by the node's log, it had nothing to resume from, and of every stream it
/// was every tenant's. A reader from the start sends an empty cursor; from now, the cursor a
/// `Control::CursorAt` at `u64::MAX` answers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Subscribe {
    pub stream: String,
    pub cursor: WireCursor,
}

impl Subscribe {
    /// A feed's request, or why not: one without a stream or a cursor (an older client's
    /// `from_start`, a feed of every stream) is refused, saying what a feed needs.
    pub fn decode(body: &[u8]) -> Result<Subscribe> {
        serde_json::from_slice(body).map_err(|e| {
            anyhow::anyhow!(
                "a feed is of one stream from a cursor (`stream` and `cursor`; an empty cursor \
                 is the stream's start): there is no feed of every stream or without a \
                 position ({e})"
            )
        })
    }
}

/// A change of a feed of several streams' set (`Kind::SubscribeMany`): the first opens it.
/// Removes are applied before adds.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeMany {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub add: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub remove: Vec<String>,
}

/// What a change of a feed's set did (`Kind::SubscribeMany`'s answers), in order with its
/// pushes: each stream added is a member from its live start then, taken as the add is applied
/// (`MultiFeed`'s `start_at_add`; a reader joins each writer log at the first batch of it that
/// it sees, as a live feed of one stream does), each removed one sends nothing more after this
/// answer, and each refused is not a member, with why.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedChanged {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refused: Vec<(String, String)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Control {
    Status,
    /// Event-time ordered snapshot read of one stream from local durable state.
    Read {
        stream: String,
        from_time_us: u64,
        limit: u32,
    },
    /// One writer log's batches from `from_seq`, answered as `Kind::Batches` (repair); with
    /// `times`, as `Kind::TimedBatches` with each batch's accept time, which repair logs it with
    /// (a node before it ignores the field, and answers `Batches`).
    /// `end`: an owner's, the end of what it fetches (the run's, or its log's); it takes what
    /// the node lacks below it, up to the node's first batch, as gone, and a node refuses a
    /// fetch it cannot vouch for that far (a node before it ignores the field).
    FetchLog {
        log: LogId,
        from_seq: u64,
        max_bytes: u32,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        times: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end: Option<u64>,
    },
    /// Raw batch bytes for the given ids (missing ones are skipped).
    Fetch {
        ids: Vec<BatchId>,
    },
    /// Run one anti-entropy pass against every peer now.
    Repair,
    /// Reread every batch this node holds now, and restore each that does not read from a
    /// peer holding the bytes this node acknowledged (`Node::scrub`; an operator's request).
    Scrub,
    /// The stream's batches past `cursor`, answered as `Kind::Batches` (see `Store::read_cursor`),
    /// or with `times`, `Kind::TimedBatches`: each batch with when this node took it (a reader's
    /// dedup window goes by it, an earlier change; a node before it ignores the field).
    ReadCursor {
        stream: String,
        cursor: WireCursor,
        max_bytes: u32,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        times: bool,
    },
    /// What a reader's fold goes by (`Store::ends`), from this node alone: answered as
    /// `ControlResp::Ends`. A node of a version before it refuses it, and a reader folds
    /// nothing while one of the stream's nodes does.
    Ends {
        stream: String,
    },
    /// A cursor at the first batch logged at or after `time_ms` (`u64::MAX`: the end).
    CursorAt {
        stream: String,
        time_ms: u64,
    },
    /// Store a reader group's position. A node keeps the join of a group's commits of its
    /// highest `generation` (the Resume model's rule A, crates/models/src/consumers.rs; per writer
    /// log the higher seq, less what is below its writer's floor: `join_positions`): a commit
    /// behind the group's moves nothing; a rewind is a commit of the next generation. Sent from
    /// peer protocol 9; read as generation 0 from a client before it.
    Commit {
        group: String,
        stream: String,
        cursor: WireCursor,
        /// The generation the reader resumed with (`ControlResp::Cursor`'s), one more for a
        /// rewind.
        #[serde(default, skip_serializing_if = "is_zero")]
        generation: u64,
    },
    /// A reader group's committed position.
    Position {
        group: String,
        stream: String,
    },
    /// A compacted stream's newest value of every key.
    Latest {
        stream: String,
    },
    /// One event of an extents stream, rebuilt by the node (`Node::read_event`): the event
    /// whose first stored event has sequence `seq` in `log`. Answered as `Kind::Batches`
    /// holding the event's bytes and nothing else, or as `ControlResp::Event`.
    #[cfg(feature = "agents")]
    ReadEvent {
        log: LogId,
        seq: u64,
    },
    /// Deletes the stream: every writer log of it there is, on every node, for good
    /// (`Node::delete_stream`). Answered with the epoch it is deleted below: a writer of a new
    /// stream of that name needs an epoch at or above it.
    Delete {
        stream: String,
    },
    /// `Delete` by the stream's owner of `epoch`, fenced at it (a Durable Streams stream
    /// expired: `icecore_gateway::durable`): refused, deleting nothing, if a node of the stream
    /// has promised a newer owner (`Refused::Fenced`, with its epoch); else answered as
    /// `Delete` is. A node of a release before it refuses the request, so it is never served
    /// as an unfenced delete.
    DeleteOwned {
        stream: String,
        epoch: u64,
    },
    /// The epoch the stream is deleted below as its nodes have it (0: never deleted). A
    /// caller told a delete's outcome is unknown asks it: above what it was before the
    /// delete was sent, the delete took effect. Answered as `ControlResp::Deleted`.
    Floor {
        stream: String,
    },
    /// The names of the streams with this prefix that hold something, in order, after
    /// `after`: at most `limit` (`Node::streams`). `local`: what this node holds alone, which
    /// is what the node that was asked asks its peers.
    Streams {
        prefix: String,
        #[serde(default)]
        after: String,
        limit: u32,
        #[serde(default)]
        local: bool,
    },
    /// What the streams with this prefix hold on this node, and how many hold something
    /// (`Store::stored`): the usage meter's sample. A node answers for itself; the asker asks
    /// each.
    Stored {
        prefix: String,
    },
    /// Admit `bytes` of the rate `key` names, at `rate` bytes a second: answered with how long
    /// the append waits (`ControlResp::Admit`). One node counts a key for the cluster
    /// (`Node::admit_rate`); `local`: asked by a node that found this one the first to answer,
    /// counted here and asked of no other. For the cluster's and the peers' tokens only.
    Admit {
        key: String,
        rate: u64,
        bytes: u64,
        #[serde(default)]
        local: bool,
    },
    /// A command of the control plane (`control::Command`): committed by the nodes' log before
    /// it is answered. For the cluster's own token only.
    Tenant {
        command: crate::control::Command,
    },
    /// The tenants, and how many keys each holds, as this node's copy has them.
    Tenants,
    /// What a tenant's key opens, as this node's copy of the control plane says now: a
    /// gateway asks for the keys presented to it. For the cluster's own token only. The token
    /// is a secret: a request is never logged.
    Scope {
        token: String,
    },
    /// What a key opens, as `Scope` says, the key named by its tenant, its id and the digest
    /// of its secret (`keys::digest`): what a share link holds of the key that gave it, never
    /// the secret. For the cluster's own token only. Answered `ControlResp::Scope`, by the
    /// same rule (the KeyLease model in crates/models/src/control.rs: the key is its name and digest there too). A
    /// node of a version before it refuses it as an unknown op, which a gateway reads as a
    /// node that cannot say, and asks the next: so it needs no `PEER_PROTOCOL`, whose bump
    /// would refuse those nodes outright in a rollout (features/upgrade.feature).
    ScopeOf {
        tenant: String,
        key: String,
        digest: [u8; 32],
    },
    /// The stream's nodes by this node's list, in the order a request for it tries them
    /// (`Node::nodes_of`): a client asks them itself, not through a node that passes it on.
    Nodes {
        stream: String,
    },
    /// The list of the cluster's nodes this node goes by (`Node::adopt`).
    Placement,
    /// Go by this list of nodes from now on, if it is newer than the node's (a higher
    /// version). Every node of the cluster is sent it, those it adds and those it leaves out.
    Place {
        version: u64,
        nodes: Vec<Member>,
        #[serde(flatten)]
        rules: Rules,
    },
    /// A node that hands a stream off asks one of the stream's nodes which of these batches
    /// of a writer log, (first sequence, identity) each, it lacks. A node that does not hold
    /// the stream itself answers with an error: it vouches for nothing.
    Lacks {
        log: LogId,
        batches: Vec<(u64, u64)>,
    },
    /// Repair: the frontiers of the logs with a batch in this node's log from LSN `from`, at
    /// most `max` records of it (`Store::inventory`). `incarnation`: the boot of this node the
    /// asker last followed; after another, LSNs past where its log ended at that boot's open
    /// may hold other records, so it answers from there at the latest.
    Inventory {
        from: u64,
        max: u32,
        incarnation: u64,
        /// The binary format of the answer the asker reads (`INVENTORY_FORMAT`). Another, or
        /// none (0: a node before the binary format, which read JSON), is refused.
        #[serde(default)]
        format: u8,
        /// The asker's identity in what this node records it holds (`Node::asker`: its boot,
        /// and the streams it has given up since): a log it acknowledged or sent whole under it
        /// is left out (RepairSkip). 0, as a node of a release before it sends, holds nothing
        /// recorded.
        #[serde(default)]
        asker: u64,
    },
    /// An owner of the stream taking over at `epoch` asks this node for its copy
    /// (`owned::Copy::promise`): answered as `ControlResp::Copy`, the node fenced at the epoch.
    /// An owner asks each of the stream's nodes itself; none passes it on.
    Promise {
        stream: String,
        epoch: u64,
    },
    /// The owner of `epoch` writes to this node: it takes the owner's `log` (runs of (owner
    /// epoch, first sequence number): `owned::Copy::accept`), then stores `batch`, a batch of
    /// the owner log of its run's epoch, on this node alone. Answered as `ControlResp::Copy`.
    Own {
        stream: String,
        epoch: u64,
        log: Vec<(u64, u64)>,
        /// Limitation: a batch in JSON is an array of numbers; a binary frame if owned appends'
        /// bytes on the wire come to matter
        #[serde(default)]
        batch: Option<Vec<u8>>,
        /// Where retention left the log at the node the owner fetches from (F1-2; 0: it
        /// fetched nothing it lacked): what this node lacks of the log below it went there,
        /// and is gone here too, held as retention's (`Store::gone_below`; model
        /// `skip_trimmed`).
        #[serde(default, skip_serializing_if = "is_zero")]
        gone: u64,
        /// How much of `log` the owner knows acknowledged (its length: every sequence number
        /// below it): the node serves readers that far and no further (F1-1, model rule
        /// `reads_committed`). 0 from an owner of a release before it: nothing is read yet.
        #[serde(default)]
        acked: u64,
        /// The sequence number of the stream's latest checkpoint the owner knows acknowledged
        /// (F1-4, model rule `ckpt_acked`: below `acked`): the node keeps it, and its retention
        /// keeps the log from there (`owned::Copy::ckpt`). None from an owner of a release
        /// before it, or one that knows no checkpoint.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ckpt: Option<u64>,
    },
    /// This node's copy of an owned stream, promising nothing: `ControlResp::Copy`.
    Owned {
        stream: String,
    },
}

impl Control {
    /// A delete's stream, and the owner epoch it is fenced at if it is one's
    /// (`DeleteOwned`); None: not a delete.
    pub fn delete_of(self) -> Option<(String, Option<u64>)> {
        match self {
            Control::Delete { stream } => Some((stream, None)),
            Control::DeleteOwned { stream, epoch } => Some((stream, Some(epoch))),
            _ => None,
        }
    }
}

/// The writer of an owned stream's logs: one log a owner epoch, `(stream, OWNER, epoch)`,
/// whose sequence numbers are the stream's. Only `Control::Own` writes them.
pub const OWNER: &str = "__owner";

/// `Control::Own`'s `gone` when it says nothing (0), left out of the JSON as Go's `omitempty`.
fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// Why a node refused an owner (`Control::Promise`, `Control::Own`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Refused {
    /// The node is fenced at this epoch: a newer owner took over.
    Fenced(u64),
    /// The stream is deleted below this epoch (its floor).
    Deleted(u64),
    /// The owner's runs are not a log, or its batch is not of the log they name.
    Malformed,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refused::Fenced(e) => write!(f, "fenced: an owner of epoch {e} took over"),
            Refused::Deleted(e) => write!(f, "the stream is deleted below epoch {e}"),
            Refused::Malformed => write!(f, "not a log of the owner's"),
        }
    }
}

impl std::error::Error for Refused {}

/// An owned stream's request to the node that runs its owner (`Kind::Owner`; the coordinator,
/// `icecore_node::owner`): one call an operation, whose answer is an `OwnerResp`. The owner is
/// the node's under (stream, epoch): a request of an epoch it holds no owner of is answered
/// `reclaim` (crates/models/src/owner_rpc.rs, rule `no_resume`), of an older one `fenced`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum OwnerReq {
    /// Take the stream over at `epoch` (above every owner before it): `OwnerResp::Claimed`.
    Claim { stream: String, epoch: u64 },
    /// Append the batch after the head (of the owner log `(stream, OWNER, epoch)`, at the
    /// owner's next sequence number) by the owner of `epoch`; `expect`: the number it is to
    /// take, else `seq_mismatch` (rule `expect_seq`). `ckpt`: it is a checkpoint, the stream's
    /// latest once acknowledged. `OwnerResp::Stored`.
    Append {
        stream: String,
        epoch: u64,
        expect: Option<u64>,
        #[serde(default)]
        ckpt: bool,
        /// Answered once every node heard the batch is acknowledged (best effort,
        /// `TOLD_WAIT` at most): a reader that asks next, of any node, reads it (F1-1).
        #[serde(default)]
        told: bool,
    },
    /// The owner's log from `from`, about `max_bytes` of it: `OwnerResp::Events`.
    Read {
        stream: String,
        epoch: u64,
        from: u64,
        max_bytes: u32,
    },
    /// The latest checkpoint the owner knows, and the stream's last event if a handoff:
    /// `OwnerResp::Control`.
    Control { stream: String, epoch: u64 },
    /// Whether the owner still holds the stream (`OwnerResp::Current`), and, with `told`,
    /// once every node heard what it acknowledged (best effort, `TOLD_WAIT` at most).
    Current {
        stream: String,
        epoch: u64,
        #[serde(default)]
        told: bool,
    },
    /// Fork owned stream `from` at `at` to `to` (the design notes, F2-0;
    /// crates/models/src/fork.rs), taking `to` over at `epoch` if it copies:
    /// `OwnerResp::Forked`.
    Fork {
        from: String,
        at: u64,
        to: String,
        epoch: u64,
    },
    /// A coordinator's `Control::Own` to a peer, its batch (none in the JSON) after the head:
    /// answered as that request is, a `ControlResp` in a `Kind::ControlResp` frame. A peer's
    /// alone.
    Peer { own: Control },
}

impl OwnerReq {
    /// The stream the request writes (a fork's: the stream forked to).
    pub fn stream(&self) -> &str {
        match self {
            OwnerReq::Claim { stream, .. }
            | OwnerReq::Append { stream, .. }
            | OwnerReq::Read { stream, .. }
            | OwnerReq::Control { stream, .. }
            | OwnerReq::Current { stream, .. } => stream,
            OwnerReq::Fork { to, .. } => to,
            OwnerReq::Peer { own } => match own {
                Control::Own { stream, .. } => stream,
                _ => "",
            },
        }
    }
}

/// A coordinator's answer to an `OwnerReq`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "is", rename_all = "snake_case")]
pub enum OwnerResp {
    /// The claim's epoch, the stream's next sequence number (every one below it acknowledged),
    /// and its latest checkpoint's.
    Claimed {
        epoch: u64,
        len: u64,
        ckpt: Option<u64>,
    },
    /// Where the batch was stored (its first sequence number).
    Stored {
        seq: u64,
    },
    /// The events read, after the head as `Kind::Batches` holds them (`u32 len | batch` each).
    Events,
    /// The latest checkpoint (its number and state) and the last event if a handoff (its
    /// number, from, to, note).
    Control {
        ckpt: Option<(u64, serde_json::Value)>,
        handoff: Option<(u64, u64, String, String)>,
    },
    Current {
        owns: bool,
    },
    /// The fork copied: its owner's epoch and next sequence number; `whole`: `to` was this
    /// fork already (a retry after it finished), and no one took it over.
    /// `bytes`: of the events it copied (a door charges them).
    Forked {
        whole: bool,
        epoch: u64,
        len: u64,
        #[serde(default)]
        bytes: u64,
    },
    /// Refused, or the outcome not known (`code`, `OwnerCode`), with the epoch, floor or
    /// length it names (a fenced owner's newer epoch, a deleted stream's floor, the owner's
    /// length after `seq_mismatch`, a fork's events at `beyond_end`), and why.
    Refused {
        code: OwnerCode,
        #[serde(default)]
        at: u64,
        why: String,
    },
}

/// Why a coordinator refused an owned stream's request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerCode {
    /// A newer owner took over (`at`: its epoch). Nothing was stored.
    Fenced,
    /// The stream is deleted below `at`. Nothing was stored.
    Deleted,
    /// The node holds no owner of the request's epoch (it restarted, or it is another node):
    /// claim again. Nothing was stored.
    Reclaim,
    /// The owner's next sequence number is `at`, not the one expected. Nothing was stored.
    SeqMismatch,
    /// The outcome is not known: the batch may be stored or not. Claim again, and read.
    Unknown,
    /// A malformed request (a batch not of the owner's log), or a copy that is not a log.
    Malformed,
    /// A fork's refusals (`ForkRefused`): `from` is not owned; `at` is past its `at` events;
    /// `to` is a fork of `from` at another point; `to` is no fork of `from`.
    NotOwned,
    BeyondEnd,
    Conflict,
    Exists,
}

/// `Kind::Owner`'s body: `u32` (little endian) the head's length, the head in JSON, then `tail`.
pub fn encode_owner<T: Serialize>(head: &T, tail: &[u8]) -> Bytes {
    let j = serde_json::to_vec(head).expect("JSON");
    let mut b = BytesMut::with_capacity(4 + j.len() + tail.len());
    b.put_u32_le(j.len() as u32);
    b.put_slice(&j);
    b.put_slice(tail);
    b.freeze()
}

/// Where `Kind::Owner`'s head ends in `b` (its length is in its first four bytes), if it does.
fn owner_head_end(b: &[u8]) -> Option<usize> {
    let n = u32::from_le_bytes(b.get(..4)?.try_into().ok()?) as usize;
    let end = 4usize.checked_add(n)?;
    (end <= b.len()).then_some(end)
}

/// `encode_owner`'s head and tail, read back; refused if cut short or not its JSON.
pub fn decode_owner<T: serde::de::DeserializeOwned>(b: &Bytes) -> Result<(T, Bytes)> {
    let end = owner_head_end(b).context("an owner's frame cut short")?;
    Ok((serde_json::from_slice(&b[4..end])?, b.slice(end..)))
}

/// A cursor within one stream: (writer, epoch, next sequence) per writer log. A sequence of
/// `store::FOLDED` is a fold: that epoch and every lower one of the writer the cursor does not
/// name are read to their end (`store::position`).
pub type WireCursor = Vec<(String, u64, u64)>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ControlResp {
    Status(Status),
    Read {
        events: Vec<Event>,
        coverage: Vec<Frontier>,
    },
    Repair {
        fetched: u64,
        errors: Vec<String>,
    },
    /// `Control::Scrub`: the batches reread, how many did not read, how many of those were
    /// restored, and why each other one was not.
    Scrub {
        checked: u64,
        damaged: u64,
        restored: u64,
        errors: Vec<String>,
    },
    Cursor {
        cursor: Option<WireCursor>,
        /// To `Position`, the order its node keeps the position's record by, as `Latest`'s
        /// (time, writer, epoch, seq): a group reopens from several nodes' answers and keeps
        /// the newest by it (the Resume model in crates/models/src/consumers.rs,
        /// `quorum_read`). Sent from peer protocol 8, one or none; read as none from a node of
        /// 7, and to any other request.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        order: Vec<(u64, String, u64, u64)>,
        /// To `Position`, the record's generation (`Control::Commit`'s): a client joins several
        /// nodes' answers of the highest and commits on under it. Sent from peer protocol 9;
        /// read as 0 from a node before it.
        #[serde(default, skip_serializing_if = "is_zero")]
        generation: u64,
    },
    /// `Control::Ends`: per writer log of the stream the node knows, (writer, epoch, where
    /// retention took it to, one past the highest sequence it holds or has reserved); per
    /// writer, the newest epoch it takes no batch below (`Store::ends`).
    Ends {
        ends: Vec<(String, u64, u64, u64)>,
        newest: Vec<(String, u64)>,
    },
    Committed,
    Latest {
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        /// Each entry's order, the node keeps its newest by: (time, writer, epoch, seq). A
        /// client merges more than one node's answer by it (crates/models/src/latest.rs). Always
        /// sent from peer protocol 5; read as none from a node of 4, taken while
        /// `OLDEST_PEER_PROTOCOL` was 4, whose answer a client took alone during an upgrade.
        #[serde(default)]
        order: Vec<(u64, String, u64, u64)>,
        /// The node's floor of the stream (`Store::floor`): its delete took every writer log
        /// below it. A client drops an entry another node gives below the highest floor it is
        /// answered, a deleted value from a node that has not heard of the delete yet
        /// (crates/models/src/latest.rs, `floors`). Read as 0 from a node of 4.
        #[serde(default)]
        floor: u64,
    },
    Inventory(Inventory),
    Deleted {
        epoch: u64,
    },
    /// A page of stream names (`Control::Streams`), in order. `more`: there are names after
    /// the last of these; ask again with it as `after`.
    Streams {
        names: Vec<String>,
        more: bool,
    },
    /// A command committed (`Control::Tenant`); `refused`: why the state did not take it.
    Tenant {
        refused: Option<String>,
    },
    Tenants {
        tenants: Vec<(String, usize)>,
    },
    /// What the key opens (`Control::Scope`, `Control::ScopeOf`); None: it is not taken (no such key, revoked,
    /// expired, or the node's copy is not confirmed within the lease).
    Scope {
        scope: Option<crate::control::Scope>,
    },
    /// What a prefix stores on the node that answers (`Control::Stored`).
    Stored {
        streams: u64,
        bytes: u64,
    },
    /// How long an admitted append waits for its rate (`Control::Admit`); None: longer than
    /// an append may wait, and nothing was counted.
    Admit {
        wait_ns: Option<u64>,
    },
    /// A stream's nodes (`Control::Nodes`). The node that answers knows its own address only
    /// from a list it adopted: under its config's list its `addr` is empty, and it is the
    /// address the asker reached it at.
    Nodes {
        nodes: Vec<Member>,
        /// The node's dedup window and its cap of ids per stream (`dedup_window_ms`,
        /// `dedup_max_entries`), if it keeps one: a consumer keeps the ids it delivered for as
        /// long (crates/models/src/dedup_read.rs). A node of a version without it says
        /// nothing, and its consumers keep none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dedup: Option<(u64, u64)>,
    },
    Placement {
        version: u64,
        nodes: Vec<Member>,
        #[serde(flatten)]
        rules: Rules,
        /// The node has followed every peer of the list and handed off what it took from it
        /// (the placement's `handed_off`, in streams.redb): the control plane's leader replaces a node only
        /// while every other answers so (`Node::replace`). A node of a version without it
        /// says nothing, which is false.
        #[serde(default)]
        settled: bool,
        /// The nodes the node's settle waits for, if it has not settled: peers that did not
        /// answer its last repair or hand-off, and itself for anything else (Replace rule
        /// `waits`: the leader replaces a node others wait for only). None from a node of a
        /// version without it, which counts as waiting for itself.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        waits: Vec<u32>,
    },
    /// Whether the node took the list it was sent (it did not if its own is as new).
    Placed {
        adopted: bool,
    },
    Lacks {
        seqs: Vec<u64>,
    },
    /// No event for a `ReadEvent`. `gone`: retention took it or its arena's start, for
    /// good; else this node does not hold all of it (another may).
    #[cfg(feature = "agents")]
    Event {
        gone: bool,
    },
    /// A node's copy of an owned stream (`Control::Promise`, `Own`, `Owned`): its fence, its
    /// log's runs, and how far it holds the log without a gap. `refused`: why it refused the
    /// owner, and the copy is as it was.
    Copy {
        fence: u64,
        log: Vec<(u64, u64)>,
        held: u64,
        #[serde(default)]
        refused: Option<Refused>,
        /// The copy's checkpoint (F1-4, `owned::Copy::ckpt`): a takeover keeps the latest one
        /// it is handed. None from a node of a release before it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ckpt: Option<u64>,
        /// How much of its log an owner told the node was acknowledged: a node new to the
        /// stream that takes this copy (`Node::pull_copies`) holds the log as gone no
        /// further. 0 from a node of a release before it, and of a copy told nothing.
        #[serde(default, skip_serializing_if = "is_zero")]
        acked: u64,
    },
}

/// The placement scheme this version computes (`placement::nodes_of`): rendezvous hashing by
/// xxh3-64 of the stream's name seeded with the node's id, one node per failure domain.
pub const PLACEMENT_SCHEME: u8 = 1;

/// How a list of nodes places streams: part of the list, so every node that goes by the list
/// places a stream alike whatever its own config says, and a node that does not know the
/// scheme refuses the list (`Node::adopt_list`) and does not place streams by another.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rules {
    pub scheme: u8,
    /// The nodes a stream is on, unless `copies` names it.
    pub target_copies: u8,
    /// The nodes a stream, or a class of streams (`"acme/*"`), is on.
    #[serde(default)]
    pub copies: std::collections::BTreeMap<String, u8>,
}

/// A node of the cluster: its id, its failure domain and where its peers reach it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub id: u32,
    pub domain: String,
    pub addr: String,
}

impl ControlResp {
    /// The cursor an answer carries, if it carries one.
    pub fn cursor(self) -> Option<WireCursor> {
        match self {
            ControlResp::Cursor { cursor, .. } => cursor,
            _ => None,
        }
    }

    /// The sequences a node answered it lacks (`Control::Lacks`).
    pub fn lacks(self) -> Option<Vec<u64>> {
        match self {
            ControlResp::Lacks { seqs } => Some(seqs),
            _ => None,
        }
    }

    /// The epoch a delete answered with.
    pub fn deleted(&self) -> Option<u64> {
        match self {
            ControlResp::Deleted { epoch } => Some(*epoch),
            _ => None,
        }
    }

    /// What a node answered to `Control::Ends`: (its writer logs' ends, its writers' fences).
    pub fn ends(self) -> Option<EndsAnswer> {
        match self {
            ControlResp::Ends { ends, newest } => Some((ends, newest)),
            _ => None,
        }
    }
}

/// `ControlResp::Ends`'s fields: per writer log (writer, epoch, trimmed, end); per writer the
/// epoch it fences below.
pub type EndsAnswer = (Vec<(String, u64, u64, u64)>, Vec<(String, u64)>);

/// The binary format of an answer to `Control::Inventory` (`Inventory::encode`), which a peer
/// asks for by the request's `format`. An ask for another (a node before it asked for JSON)
/// is refused, and so is an answer in JSON (`Inventory::decode`).
pub const INVENTORY_FORMAT: u8 = 1;
const INVENTORY_MAGIC: &[u8; 3] = b"PCI";

/// An answer to `Control::Inventory`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inventory {
    /// This boot of the node.
    pub incarnation: u64,
    /// The next LSN to ask for, and the end of what is durable now.
    pub next: u64,
    pub end: u64,
    pub logs: Vec<Frontier>,
}

impl ControlResp {
    /// The answer's body: an inventory in binary (`INVENTORY_FORMAT`), any other in JSON.
    pub fn encode(&self) -> serde_json::Result<Vec<u8>> {
        match self {
            ControlResp::Inventory(inv) => Ok(inv.encode()),
            r => serde_json::to_vec(r),
        }
    }

    /// An answer's body as `encode` wrote it: an inventory in binary, any other in JSON (an
    /// inventory in JSON is refused, as `Inventory::decode` refuses it).
    pub fn decode(b: &[u8]) -> Result<ControlResp> {
        match b.starts_with(INVENTORY_MAGIC) {
            true => Ok(ControlResp::Inventory(Inventory::decode(b)?)),
            false => match serde_json::from_slice(b)? {
                ControlResp::Inventory(_) => Err(Inventory::decode(b).unwrap_err()),
                r => Ok(r),
            },
        }
    }
}

impl Inventory {
    /// `"PCI" | u8 INVENTORY_FORMAT | u64 incarnation | u64 next | u64 end | u32 n |
    /// n × (log key | u64 contiguous | u64 high)`, little-endian, the log key
    /// `encode_log_key`'s.
    pub fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(32 + 64 * self.logs.len());
        v.extend_from_slice(INVENTORY_MAGIC);
        v.push(INVENTORY_FORMAT);
        for x in [self.incarnation, self.next, self.end] {
            v.extend_from_slice(&x.to_le_bytes());
        }
        v.extend_from_slice(&(self.logs.len() as u32).to_le_bytes());
        for f in &self.logs {
            put_log_key(&mut v, &f.log);
            v.extend_from_slice(&f.contiguous.to_le_bytes());
            v.extend_from_slice(&f.high.to_le_bytes());
        }
        v
    }

    /// An answer in binary of `INVENTORY_FORMAT`; another version, or one in JSON, is refused.
    pub fn decode(b: &[u8]) -> Result<Inventory> {
        let Some(mut c) = b.strip_prefix(INVENTORY_MAGIC) else {
            bail!(
                "an inventory in JSON or of no format: this node reads format {INVENTORY_FORMAT}"
            );
        };
        let v = c.first().copied();
        ensure!(
            v == Some(INVENTORY_FORMAT),
            "an inventory of format {v:?}: this node reads {INVENTORY_FORMAT}"
        );
        ensure!(c.len() >= 29, "truncated inventory");
        c.advance(1);
        let (incarnation, next, end) = (c.get_u64_le(), c.get_u64_le(), c.get_u64_le());
        let n = c.get_u32_le() as usize;
        // (a frontier is 30 bytes at the least: a claimed count allocates no more than that)
        let mut logs = Vec::with_capacity(n.min(c.len() / 30));
        for _ in 0..n {
            let (stream, writer) = (take_str(&mut c)?, take_str(&mut c)?);
            ensure!(c.len() >= 24, "truncated inventory");
            let log = LogId {
                stream,
                writer,
                epoch: c.get_u64_le(),
            };
            let (contiguous, high) = (c.get_u64_le(), c.get_u64_le());
            logs.push(Frontier {
                log,
                contiguous,
                high,
            });
        }
        ensure!(c.is_empty(), "bytes after an inventory");
        Ok(Inventory {
            incarnation,
            next,
            end,
            logs,
        })
    }
}

/// The most logs a `Status` names: their frontiers fit a frame at the longest names, each
/// character escaped (`props_status`). A walk of every log was over `MAX_FRAME_BYTES` past ~150k
/// logs, and the connection dropped (docs/MEMORY.md finding 7).
pub const STATUS_LOGS: usize = 4096;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Status {
    pub node_id: u32,
    pub domain: String,
    pub batches: u64,
    pub events: u64,
    pub bytes: u64,
    pub wal_bytes: u64,
    pub fsyncs: u64,
    /// Segment files in the node's log.
    #[serde(default)]
    pub segments: u64,
    /// Bytes the last startup had to scan to recover (only the active segment).
    #[serde(default)]
    pub recovery_scanned_bytes: u64,
    /// Events dropped as duplicates of an event seen within the dedup window.
    #[serde(default)]
    pub dedup_dropped: u64,
    /// Dedup ids held, and how far back they reach (the window, or less at the entry cap).
    #[serde(default)]
    pub dedup_entries: u64,
    #[serde(default)]
    pub dedup_window_s: u64,
    /// The frontiers of the node's first `STATUS_LOGS` logs, in order.
    pub logs: Vec<Frontier>,
    /// How many logs the node holds: more than `logs` names when the list is cut. A node of
    /// protocol 9 or before says none (0), and its `logs` are every log.
    #[serde(default)]
    pub logs_total: u64,
    /// Streams in RAM, and streams that are only a summary on disk (dormant).
    #[serde(default)]
    pub streams_hot: u64,
    #[serde(default)]
    pub streams_dormant: u64,
}

/// Per writer-log coverage on one node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Frontier {
    pub log: LogId,
    /// All sequences `< contiguous` are present locally.
    pub contiguous: u64,
    /// One past the highest sequence present locally.
    pub high: u64,
}

pub fn hex_encode(b: &[u8]) -> String {
    const H: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        s.push(H[(x >> 4) as usize] as char);
        s.push(H[(x & 15) as usize] as char);
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_key_says_whether_it_replaces_a_conflicting_batch() {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 7,
        };
        assert_eq!(
            decode_record_key(&encode_log_key(&log)).unwrap(),
            (log.clone(), false)
        );
        let k = encode_replacing_key(&log);
        assert_eq!(decode_record_key(&k).unwrap(), (log.clone(), true));
        assert_eq!(decode_log_key(&k).unwrap(), log);
        let mut bad = k.clone();
        *bad.last_mut().unwrap() = 2;
        assert!(
            decode_record_key(&bad).is_err(),
            "an unknown flag is refused"
        );
        bad.push(1);
        assert!(decode_record_key(&bad).is_err(), "so is a longer key");
    }

    fn log() -> LogId {
        LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 7,
        }
    }

    #[test]
    fn batch_roundtrip() {
        let b = Batch::encode(&log(), 10, &[(5, b"a"), (3, b"bc")]).unwrap();
        let p = Batch::parse(b).unwrap();
        assert_eq!(p.id.first_seq, 10);
        assert_eq!(p.end_seq(), 12);
        let ev: Vec<_> = p.events().collect();
        assert_eq!(ev[1].seq, 11);
        assert_eq!(ev[1].event_time_us, 3);
        assert_eq!(&ev[1].payload[..], b"bc");
    }

    #[test]
    fn batch_corruption_detected() {
        let b = Batch::encode(&log(), 0, &[(1, b"hello")]).unwrap();
        for i in 0..b.len() {
            let mut v = b.to_vec();
            v[i] ^= 0x40;
            assert!(
                Batch::parse(Bytes::from(v)).is_err(),
                "flip at {i} undetected"
            );
        }
        assert!(Batch::parse(b.slice(..b.len() - 1)).is_err());
    }

    #[test]
    fn keyed_batches_carry_a_dedup_key_per_event() {
        let b = Batch::encode_keyed(
            &log(),
            4,
            &[(1, b"k1", b"a"), (2, b"", b"bb"), (3, b"k3", b"")],
        )
        .unwrap();
        let p = Batch::parse(b).unwrap();
        let keys: Vec<Option<&[u8]>> = p.keys().collect();
        assert_eq!(keys, vec![Some(&b"k1"[..]), None, Some(&b"k3"[..])]);
        let ev: Vec<_> = p.events().collect();
        assert_eq!(ev.len(), 3);
        assert_eq!((&ev[1].payload[..], ev[2].seq), (&b"bb"[..], 6));
    }

    #[test]
    fn dropping_events_keeps_their_sequence_numbers_and_shrinks_the_batch() {
        // Dedup replaces a duplicate with a tombstone: readers skip it, but the writer's sequence
        // stays contiguous, so a cursor past it is exact on every node.
        let big = vec![7u8; 1000];
        let b = Batch::encode_keyed(
            &log(),
            10,
            &[(1, b"a", &big), (2, b"b", b"keep"), (3, b"c", &big)],
        )
        .unwrap();
        let p = Batch::parse(b.clone()).unwrap();
        let f = Batch::parse(p.without(&[true, false, true]).unwrap()).unwrap();
        assert_eq!((f.id.clone(), f.count, f.end_seq()), (p.id.clone(), 3, 13));
        assert!(
            f.bytes.len() < b.len() - 1900,
            "tombstones carry no payload"
        );
        let ev: Vec<_> = f.events().collect();
        assert_eq!(ev.len(), 1);
        assert_eq!((ev[0].seq, &ev[0].payload[..]), (11, &b"keep"[..]));
        assert_eq!(
            f.keys().collect::<Vec<_>>(),
            vec![None, Some(&b"b"[..]), None]
        );
        // dropping nothing returns the batch as it was
        assert_eq!(p.without(&[false, false, false]).unwrap(), b);
        assert!(p.without(&[true]).is_err(), "one flag per event");
    }

    #[test]
    fn a_batch_keeps_its_identity_when_events_are_dropped() {
        // A producer's retry of the bytes it sent must match what the broker stored after dedup,
        // on every node: the rewritten batch carries the original's checksum as its identity.
        let b = Batch::encode_keyed(&log(), 0, &[(1, b"a", b"x"), (2, b"b", b"y")]).unwrap();
        let p = Batch::parse(b.clone()).unwrap();
        assert_eq!(p.ident(), batch_ident(&b));
        let f = Batch::parse(p.without(&[true, false]).unwrap()).unwrap();
        assert_ne!(batch_ident(&f.bytes), batch_ident(&b));
        assert_eq!(f.ident(), p.ident());
        // dropping more from an already rewritten batch keeps the first identity
        let g = Batch::parse(f.without(&[false, true]).unwrap()).unwrap();
        assert_eq!(g.ident(), p.ident());
    }

    fn trades(n: u64) -> Vec<(u64, Vec<u8>, Vec<u8>)> {
        (0..n)
            .map(|i| {
                let p = format!(r#"{{"exchange":"binance","symbol":"BTCUSDT","trade_id":{i},"price":"6{i}.25","qty":"0.0{i}","side":"buy"}}"#);
                (i, format!("id{i}").into_bytes(), p.into_bytes())
            })
            .collect()
    }

    #[test]
    fn compressed_batches_read_back_and_dedup_needs_no_decompression() {
        let evs = trades(200);
        let refs: Vec<(u64, &[u8], &[u8])> =
            evs.iter().map(|(t, k, p)| (*t, &k[..], &p[..])).collect();
        let plain = Batch::encode_keyed(&log(), 7, &refs).unwrap();
        let z = Batch::encode_compressed(&log(), 7, &refs).unwrap();
        assert!(z.len() * 2 < plain.len(), "{} vs {}", z.len(), plain.len());
        let b = Batch::parse(z).unwrap();
        assert_eq!((b.count, b.end_seq()), (200, 207));
        let keys: Vec<&[u8]> = b.keys().map(|k| k.unwrap()).collect();
        assert_eq!(keys[3], b"id3");
        let got = b.try_events().unwrap();
        assert_eq!(got.len(), 200);
        assert_eq!((got[5].seq, &got[5].payload[..]), (12, &evs[5].2[..]));
        // dedup drops events without recompressing: same block, events hidden, identity kept
        let mut drop = vec![false; 200];
        drop[0] = true;
        drop[199] = true;
        let f = Batch::parse(b.without(&drop).unwrap()).unwrap();
        assert_eq!((f.ident(), f.count), (b.ident(), 200));
        let kept = f.try_events().unwrap();
        assert_eq!(kept.len(), 198);
        assert_eq!((kept[0].seq, &kept[0].payload[..]), (8, &evs[1].2[..]));
        assert_eq!(f.keys().filter(|k| k.is_some()).count(), 198);
    }

    #[test]
    fn a_compressed_batchs_keyless_events_have_no_dedup_key() {
        // an empty key means "no key": such events must never be deduplicated against each other
        let z = Batch::encode_compressed(
            &log(),
            0,
            &[(1, b"", b"a"), (2, b"id", b"b"), (3, b"", b"a")],
        )
        .unwrap();
        let b = Batch::parse(z).unwrap();
        assert_eq!(b.keys().collect::<Vec<_>>(), [None, Some(&b"id"[..]), None]);
    }

    #[test]
    fn a_damaged_compressed_block_is_an_error_not_silence() {
        let evs = trades(10);
        let refs: Vec<(u64, &[u8], &[u8])> =
            evs.iter().map(|(t, k, p)| (*t, &k[..], &p[..])).collect();
        let z = Batch::encode_compressed(&log(), 0, &refs).unwrap();
        for i in 0..z.len() {
            let mut v = z.to_vec();
            v[i] ^= 0x40;
            assert!(
                Batch::parse(Bytes::from(v)).is_err(),
                "flip at {i} undetected"
            );
        }
        // a producer bug: garbage block under a valid checksum
        let mut v = z[..z.len() - 4].to_vec();
        let n = v.len();
        for x in &mut v[n - 8..] {
            *x = 0xff;
        }
        let c = crc32c::crc32c(&v);
        v.extend_from_slice(&c.to_le_bytes());
        let b = Batch::parse(Bytes::from(v)).unwrap();
        assert!(b.try_events().is_err());
    }

    #[test]
    fn version_1_batches_still_read_as_keyless() {
        // PCB1: magic, names, epoch, first_seq, count, then (time u64, len u32, payload) per event
        let l = log();
        let mut v = b"PCB1".to_vec();
        for n in [&l.stream, &l.writer] {
            v.extend_from_slice(&(n.len() as u16).to_le_bytes());
            v.extend_from_slice(n.as_bytes());
        }
        v.extend_from_slice(&l.epoch.to_le_bytes());
        v.extend_from_slice(&3u64.to_le_bytes());
        v.extend_from_slice(&2u32.to_le_bytes());
        for (t, p) in [(9u64, &b"x"[..]), (8, b"yz")] {
            v.extend_from_slice(&t.to_le_bytes());
            v.extend_from_slice(&(p.len() as u32).to_le_bytes());
            v.extend_from_slice(p);
        }
        let c = crc32c::crc32c(&v);
        v.extend_from_slice(&c.to_le_bytes());
        let p = Batch::parse(Bytes::from(v)).unwrap();
        assert_eq!(p.keys().collect::<Vec<_>>(), vec![None, None]);
        let ev: Vec<_> = p.events().collect();
        assert_eq!((ev[1].seq, &ev[1].payload[..]), (4, &b"yz"[..]));
    }

    #[test]
    fn keyed_batch_corruption_detected() {
        let b = Batch::encode_keyed(&log(), 0, &[(1, b"id", b"hello")]).unwrap();
        let t = Batch::parse(b.clone()).unwrap().without(&[true]).unwrap();
        for x in [b, t] {
            for i in 0..x.len() {
                let mut v = x.to_vec();
                v[i] ^= 0x40;
                assert!(
                    Batch::parse(Bytes::from(v)).is_err(),
                    "flip at {i} undetected"
                );
            }
        }
    }

    #[test]
    fn log_key_roundtrip() {
        let l = log();
        assert_eq!(decode_log_key(&encode_log_key(&l)).unwrap(), l);
        assert!(decode_log_key(&encode_log_key(&l)[..5]).is_err());
    }

    #[test]
    fn ack_roundtrip() {
        let a = Ack {
            status: AckStatus::Unknown,
            copies: 1,
            nodes: 0b101,
            crc: 99,
        };
        assert_eq!(Ack::decode(a.encode()).unwrap(), a);
    }
}

/// Property tests of the codecs a node runs on untrusted bytes: they never panic, a parsed batch
/// can be walked by every accessor (each `expect`s what `parse` validated), and what the encoders
/// write parses back. Mutated batches get their CRC recomputed, so inputs reach the structural
/// checks behind the checksum. (Kani does not finish these in CI time: `Bytes` and anyhow's
/// errors are too much for its solver. See spec/README.md.)
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: a reader takes a frame of at most `MAX_FRAME_BYTES` (`rpc::frame_len_ok`), and the
    /// length field is a u32: a frame past that encoded by `Frame::encode_into` (the gateway's
    /// writes and the tests' fakes, beside `rpc::encode_header`'s checked one) went out with a
    /// length its reader refuses, or wrapped, its body read as frames. The largest a reader takes
    /// is written; one byte more is the writer's bug, and never written.
    #[test]
    fn a_frame_is_encoded_only_within_what_a_reader_takes() {
        let at = |body| {
            let mut out = BytesMut::new();
            Frame::new(Kind::Push, 1, Bytes::from(vec![7u8; body])).encode_into(&mut out);
            out.len()
        };
        assert_eq!(at(MAX_FRAME_BYTES - 9), 4 + MAX_FRAME_BYTES);
        let past = std::panic::catch_unwind(|| at(MAX_FRAME_BYTES - 8));
        assert!(past.is_err(), "a frame past MAX_FRAME_BYTES was written");
    }

    proptest! {
        /// Why (an earlier change's review): a reader that asked for its batches' node times gets them
        /// beside the batches, which read as an answer of `Kind::Batches` would: the times come
        /// back as sent, and bytes cut short of the times are refused. And (an earlier change's review) one
        /// time a batch, the batches whole: a count of times that is not the batches', or
        /// batches cut short or followed by bytes that are none, is refused, not taken as some
        /// batches' times given to others.
        #[test]
        fn timed_batches_come_back_as_sent_and_short_ones_are_refused(
            parts in prop::collection::vec((any::<u64>(), prop::collection::vec(any::<u8>(), 0..16)), 0..12),
            cut in any::<usize>(),
            off in 1usize..3,
        ) {
            let times: Vec<u64> = parts.iter().map(|p| p.0).collect();
            let mut rest = vec![];
            for (_, b) in &parts {
                rest.extend((b.len() as u32).to_le_bytes());
                rest.extend_from_slice(b);
            }
            let body = encode_timed_batches(&times, &rest);
            let (got, batches) = decode_timed_batches(body.clone()).unwrap();
            prop_assert_eq!(&got, &times);
            prop_assert_eq!(&batches[..], &rest[..]);
            let short = cut % body.len();
            prop_assert!(decode_timed_batches(body.slice(..short)).is_err());
            let more: Vec<u64> = times.iter().copied().chain([7]).collect();
            prop_assert!(decode_timed_batches(encode_timed_batches(&more, &rest)).is_err());
            if !times.is_empty() {
                let fewer = &times[..times.len() - 1];
                prop_assert!(decode_timed_batches(encode_timed_batches(fewer, &rest)).is_err());
            }
            let mut junk = rest.clone();
            junk.extend(std::iter::repeat_n(9u8, off));
            prop_assert!(decode_timed_batches(encode_timed_batches(&times, &junk)).is_err());
        }
    }

    proptest! {
        /// Why: a peer's replicate of protocol 7 carries each batch's accept time beside
        /// it, which the peer logs with it, so every node holds a batch by the same time. The
        /// times come back with their batches as sent; a frame cut short is refused or is the
        /// parts before the cut, and a part too short for its time and a batch is refused.
        #[test]
        fn timed_replicates_come_back_as_sent_and_damaged_ones_are_refused(
            origin in any::<u32>(),
            parts in prop::collection::vec((any::<u64>(), prop::collection::vec(any::<u8>(), 1..32)), 1..8),
            cut in any::<usize>(),
        ) {
            let bs: Vec<(u64, Bytes)> = parts.iter().map(|(t, b)| (*t, Bytes::from(b.clone()))).collect();
            let body = encode_replicate_timed(origin, bs.iter().map(|(t, b)| (b, *t)));
            let (o, got) = decode_replicate_timed(body.clone()).unwrap();
            prop_assert_eq!(o, origin);
            prop_assert_eq!(&got, &bs);
            let short = 4 + cut % (body.len() - 4);
            if let Ok((_, g)) = decode_replicate_timed(body.slice(..short)) {
                prop_assert!(g.len() < bs.len() && g[..] == bs[..g.len()]);
            }
            let mut b = BytesMut::new();
            b.put_u32_le(origin);
            b.put_u32_le(8);
            b.put_u64_le(1);
            prop_assert!(decode_replicate_timed(b.freeze()).is_err());
        }
    }

    /// Why: a node of a version before `ReadCursor::times` reads a request that asks for them
    /// as one that does not (it answers `Kind::Batches`), and one that does not ask sends the
    /// request as it always was: no rollout refuses a reader.
    #[test]
    fn a_read_that_asks_for_times_is_a_read_to_a_node_before_them() {
        let asked = Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 7,
            times: true,
        };
        let json = serde_json::to_value(&asked).unwrap();
        assert_eq!(json["times"], true);
        let plain = Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 7,
            times: false,
        };
        let json = serde_json::to_string(&plain).unwrap();
        assert!(!json.contains("times"), "{json}");
        // (a node before them: the same request without the field, which reads as not asked)
        let old = r#"{"op":"read_cursor","stream":"s","cursor":[],"max_bytes":7}"#;
        let read: Control = serde_json::from_str(old).unwrap();
        assert!(matches!(read, Control::ReadCursor { times: false, .. }));
    }

    /// Why: a frame of appends or replicates is a vector of its parts, a task each and an
    /// ack each: a 16 MiB frame of 5-byte parts was 3.4 million of them (160 MB of vectors
    /// before a byte was checked) and an answer past what a frame holds. One of
    /// `MAX_PARTS_PER_FRAME` parts reads, one more is refused, from a client and a peer.
    #[test]
    fn a_frame_carries_at_most_max_parts_per_frame() {
        for n in [MAX_PARTS_PER_FRAME, MAX_PARTS_PER_FRAME + 1] {
            let parts = vec![Bytes::from_static(b"x"); n];
            let ok = n <= MAX_PARTS_PER_FRAME;
            assert_eq!(
                decode_append_many(encode_append_many(&parts)).is_ok(),
                ok,
                "{n}"
            );
            let timed = encode_replicate_timed(1, parts.iter().map(|b| (b, 0)));
            assert_eq!(decode_replicate_timed(timed).is_ok(), ok, "{n}");
        }
    }

    /// The 4 bytes that, after `data`, make the CRC-32C `target` (the register run back 32
    /// bits from the target, against the register after `data`).
    fn forge(data: &[u8], target: u32) -> [u8; 4] {
        let mut reg = !target;
        for _ in 0..32 {
            reg = match reg & 0x8000_0000 {
                0 => reg << 1,
                _ => ((reg ^ 0x82F6_3B78) << 1) | 1,
            };
        }
        (reg ^ !crc32c::crc32c(data)).to_le_bytes()
    }

    /// `b`, of format 3, as a release before 3 wrote it: its magic of format 2 and its identity
    /// field (0: its own) in 4 bytes, under its CRC again.
    fn to_format_2(b: &Bytes) -> Bytes {
        let magic: &[u8; 4] = match &b[..4] {
            m if m == BATCH_MAGIC_Z => BATCH_MAGIC_Z_V2,
            m if m == BATCH_MAGIC_ZSTD => BATCH_MAGIC_ZSTD_V2,
            _ => BATCH_MAGIC_V2,
        };
        let at = 4
            + 2
            + Batch::stream_of(b).unwrap().len()
            + 2
            + Batch::writer_of(b).unwrap().len()
            + 20;
        let mut v = [&magic[..], &b[4..at + 4], &b[at + 8..b.len() - 4]].concat();
        let crc = crc32c::crc32c(&v);
        v.extend_from_slice(&crc.to_le_bytes());
        Bytes::from(v)
    }

    /// A batch of `events` of format 2 (whose own identity is its CRC) whose CRC is 0.
    fn crc_0(log: &LogId, z: bool, events: &mut [(u64, Vec<u8>, Vec<u8>)]) -> Bytes {
        crc_to(log, z, events, 0, true)
    }

    /// A batch of `events` (of format 2 if `old`) whose CRC is `target`: its last 4 bytes
    /// before the CRC forged, the last payload's (a compressed batch's: its block's, which
    /// `parse` does not decompress).
    fn crc_to(
        log: &LogId,
        z: bool,
        events: &mut [(u64, Vec<u8>, Vec<u8>)],
        target: u32,
        old: bool,
    ) -> Bytes {
        let evs: Vec<(u64, &[u8], &[u8])> = events
            .iter()
            .map(|(t, k, p)| (*t, &k[..], &p[..]))
            .collect();
        let b = match z {
            true => Batch::encode_compressed(log, 0, &evs).unwrap(),
            false => Batch::encode_keyed(log, 0, &evs).unwrap(),
        };
        let mut v = if old { to_format_2(&b) } else { b }.to_vec();
        let n = v.len();
        let x = forge(&v[..n - 8], target);
        v[n - 8..n - 4].copy_from_slice(&x);
        v[n - 4..].copy_from_slice(&target.to_le_bytes());
        Bytes::from(v)
    }

    proptest! {
        /// Why: a node charges a client's compressed batch what its block decompresses to
        /// before it decompresses it (`inflight_bytes`): read from the header alone, it is
        /// the length `parse` holds the block to, 0 for a batch that is not compressed, and
        /// any bytes at all (a cut header, garbage) are read without a panic.
        #[test]
        fn the_raw_length_from_the_header_is_the_parsed_one(
            stream in "[a-z]{1,40}",
            writer in "[a-z]{1,40}",
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..300), 1..8),
            times in prop::collection::vec(1u64.., 8),
            codec in prop::option::of(prop_oneof![Just(BatchCodec::Lz4), Just(BatchCodec::Zstd)]),
            cut in any::<prop::sample::Index>(),
            junk in prop::collection::vec(any::<u8>(), 0..64),
        ) {
            let log = LogId { stream, writer, epoch: 1 };
            // (event times other than 0: a batch that is not compressed has its first event's
            // time where a compressed one has its raw length)
            let evs: Vec<(u64, &[u8], &[u8])> =
                payloads.iter().zip(&times).map(|(p, &t)| (t, &b""[..], &p[..])).collect();
            let z = codec.is_some();
            let b = match codec {
                Some(c) => Batch::encode_with(c, &log, 0, &evs).unwrap(),
                None => {
                    let evs: Vec<(u64, &[u8])> =
                        payloads.iter().zip(&times).map(|(p, &t)| (t, &p[..])).collect();
                    Batch::encode(&log, 0, &evs).unwrap()
                }
            };
            let raw: usize = payloads.iter().map(Vec::len).sum();
            let parsed = Batch::parse(b.clone()).unwrap();
            prop_assert_eq!(parsed.z.map_or(0, |(_, n, _)| n as usize), if z { raw } else { 0 });
            prop_assert_eq!(Batch::raw_len_of(&b), if z { raw } else { 0 });
            let _ = Batch::raw_len_of(&b[..cut.index(b.len())]);
            let _ = Batch::raw_len_of(&junk);
        }

        /// Why: the node charges a client this length before `parse` bounds it. A header
        /// that claims more than `parse` takes (a 100-byte frame saying 4 GiB) is charged no
        /// more than the bound, not the client meter whole, stalling other clients until
        /// `parse` refuses it.
        #[test]
        fn a_claimed_raw_length_is_never_charged_past_what_parse_takes(
            claim in any::<u32>(),
            codec in prop_oneof![Just(BatchCodec::Lz4), Just(BatchCodec::Zstd)],
        ) {
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let mut b = Batch::encode_with(codec, &log, 0, &[(1, &b""[..], &b"x"[..])]).unwrap().to_vec();
            // (format 3: its identity is 8 bytes)
            let at = 4 + 2 + 1 + 2 + 1 + 28;
            b[at..at + 4].copy_from_slice(&claim.to_le_bytes());
            prop_assert_eq!(Batch::raw_len_of(&b), (claim as usize).min(MAX_BATCH_BYTES * 4));
        }

        /// Why: a node of this release rewrites a batch it dedups (`without`) and sends
        /// the rewrite to its peers, which in a rollout include nodes of the release before
        /// format 3. A batch of format 2 is rewritten in format 2, under the identity it had,
        /// which they read; one of format 3 stays of format 3.
        #[test]
        fn a_rewrite_keeps_the_batch_s_format_and_identity(
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 1..40), 2..6),
            drop in prop::collection::vec(any::<bool>(), 6),
            codec in prop::option::of(prop_oneof![Just(BatchCodec::Lz4), Just(BatchCodec::Zstd)]),
            old in any::<bool>(),
        ) {
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let evs: Vec<(u64, Vec<u8>, Vec<u8>)> = payloads.into_iter().enumerate()
                .map(|(i, p)| (i as u64, vec![i as u8 + 1; 8], p)).collect();
            let evs: Vec<(u64, &[u8], &[u8])> = evs.iter().map(|(t, k, p)| (*t, &k[..], &p[..])).collect();
            let b = match codec {
                Some(c) => Batch::encode_with(c, &log, 0, &evs).unwrap(),
                None => Batch::encode_keyed(&log, 0, &evs).unwrap(),
            };
            let b = if old { to_format_2(&b) } else { b };
            let b = Batch::parse(b).unwrap();
            let drop = &drop[..b.count as usize];
            prop_assume!(drop.contains(&true));
            let back = Batch::parse(b.without(drop).unwrap()).unwrap();
            prop_assert_eq!(&back.bytes[..4], &b.bytes[..4]);
            prop_assert_eq!(back.ident(), b.ident());
            prop_assert_eq!(back.ident() > u32::MAX as u64, !old && b.ident() > u32::MAX as u64);
        }

        /// Why: a log may hold batches of format 1 (no keys, no identity field), which
        /// no encoder writes any more: one still parses, named by its CRC, its events as they
        /// were, and is rewritten in format 2 under that identity.
        #[test]
        fn a_batch_of_format_1_still_reads_named_by_its_crc(
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 1..5),
            drop in prop::collection::vec(any::<bool>(), 5),
        ) {
            let mut b = b"PCB1".to_vec();
            for n in ["s", "w"] {
                b.extend_from_slice(&1u16.to_le_bytes());
                b.extend_from_slice(n.as_bytes());
            }
            b.extend_from_slice(&1u64.to_le_bytes());
            b.extend_from_slice(&0u64.to_le_bytes());
            b.extend_from_slice(&(payloads.len() as u32).to_le_bytes());
            for (t, p) in payloads.iter().enumerate() {
                b.extend_from_slice(&(t as u64).to_le_bytes());
                b.extend_from_slice(&(p.len() as u32).to_le_bytes());
                b.extend_from_slice(p);
            }
            // (a magic of no format is refused, not read as format 1's)
            let mut other = [&b"PCB9"[..], &b[4..]].concat();
            other.extend_from_slice(&crc32c::crc32c(&other).to_le_bytes());
            prop_assert!(Batch::parse(Bytes::from(other)).is_err());
            let crc = crc32c::crc32c(&b);
            b.extend_from_slice(&crc.to_le_bytes());
            let p = Batch::parse(Bytes::from(b)).unwrap();
            prop_assert_eq!(p.ident(), crc as u64);
            let got: Vec<Vec<u8>> = p.events().map(|e| e.payload.to_vec()).collect();
            prop_assert_eq!(&got, &payloads);
            let drop = &drop[..payloads.len()];
            prop_assume!(drop.contains(&true) && crc != 0);
            let back = Batch::parse(p.without(drop).unwrap()).unwrap();
            prop_assert_eq!((&back.bytes[..4], back.ident()), (&BATCH_MAGIC_V2[..], p.ident()));
        }

        /// Why: a node's own records are replicated to its peers, which in a rollout
        /// include nodes of the release before format 3: they are written in format 2, named by
        /// their CRC, and read back as written.
        #[test]
        fn a_node_s_own_records_are_of_format_2(
            payload in prop::collection::vec(any::<u8>(), 0..64),
            key in prop::collection::vec(any::<u8>(), 0..16),
        ) {
            let log = LogId { stream: "__s".into(), writer: "n".into(), epoch: 1 };
            let b = Batch::encode_keyed_v2(&log, 3, &[(1, &key[..], &payload[..])]).unwrap();
            prop_assert_eq!(&b[..4], &BATCH_MAGIC_V2[..]);
            let p = Batch::parse(b.clone()).unwrap();
            prop_assert_eq!(p.ident(), batch_ident(&b));
            prop_assert!(p.ident() <= u32::MAX as u64);
            prop_assert_eq!(p.keyed().unwrap(), vec![(3, 1, key, Bytes::from(payload))]);
        }

        /// Why (the Identity model's `wide`): a retry is matched by its id and its
        /// identity, and a batch of other bytes under the id is a conflict. Two batches whose
        /// 32-bit CRCs are one (forged in four bytes, as anyone can) are two identities: the
        /// identity is 64 bits, never the CRC.
        #[test]
        fn two_batches_of_one_crc_are_two_identities(
            a in prop::collection::vec(prop::collection::vec(any::<u8>(), 4..40), 1..5),
            b in prop::collection::vec(prop::collection::vec(any::<u8>(), 4..40), 1..5),
            crc in any::<u32>(),
            z in any::<bool>(),
        ) {
            prop_assume!(a != b);
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let evs = |p: Vec<Vec<u8>>| -> Vec<(u64, Vec<u8>, Vec<u8>)> {
                p.into_iter().enumerate().map(|(i, p)| (i as u64, vec![], p)).collect()
            };
            let (x, y) = (crc_to(&log, z, &mut evs(a), crc, false), crc_to(&log, z, &mut evs(b), crc, false));
            prop_assume!(x != y);
            let (x, y) = (Batch::parse(x).unwrap(), Batch::parse(y).unwrap());
            let crc = |b: &Bytes| b[b.len() - 4..].to_vec();
            prop_assert_eq!((x.id.clone(), crc(&x.bytes)), (y.id.clone(), crc(&y.bytes)));
            prop_assert_ne!(x.ident(), y.ident());
        }

        /// Why: batch identity is what a retry is matched by on every node, and a dedup
        /// rewrite (`without`) keeps it. Its header says 0 for "my own CRC", so a batch whose
        /// own CRC is 0 (1 in 2^32) and lost an event to dedup was named by its rewrite's CRC
        /// on the nodes it was copied to and by 0 on its own: a retry there was refused as a
        /// conflict. Such a batch is kept whole: whatever is dropped, the identity is the same.
        #[test]
        fn a_rewrite_keeps_the_batch_s_identity_even_when_its_crc_is_0(
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 4..40), 2..6),
            drop in prop::collection::vec(any::<bool>(), 6),
            z in any::<bool>(),
        ) {
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let mut evs: Vec<(u64, Vec<u8>, Vec<u8>)> = payloads.into_iter().enumerate()
                .map(|(i, p)| (i as u64, vec![i as u8 + 1; 8], p)).collect();
            let b = crc_0(&log, z, &mut evs);
            let b = Batch::parse(b).unwrap();
            prop_assert_eq!(crc32c::crc32c(&b.bytes[..b.bytes.len() - 4]), 0);
            prop_assert_eq!(b.ident(), 0);
            let drop = &drop[..b.count as usize];
            let back = Batch::parse(b.without(drop).unwrap()).unwrap();
            prop_assert_eq!(back.ident(), b.ident());
        }

        /// Why: a node new to an owned stream takes an earlier node's copy with what an
        /// owner told that node was acknowledged, and holds the log as gone no further: `acked`
        /// reads back as sent, is left out when 0, and an answer of a node before it reads as 0.
        #[test]
        fn a_copy_says_what_was_acknowledged_only_when_it_is_not_0(acked in prop_oneof![Just(0u64), any::<u64>()]) {
            let r = ControlResp::Copy { fence: 1, log: vec![(1, 0)], held: 3, refused: None, ckpt: None, acked };
            let json = serde_json::to_string(&r).unwrap();
            prop_assert_eq!(json.contains("acked"), acked != 0);
            match serde_json::from_str::<ControlResp>(&json).unwrap() {
                ControlResp::Copy { acked: back, .. } => prop_assert_eq!(back, acked),
                r => prop_assert!(false, "{r:?}"),
            }
        }

        /// Why: every request of an owner carries `Control::Own`, and `gone` says something
        /// only on a catch-up past a source's retention: left out when 0 (as the Go SDK's
        /// `omitempty`), and read back as it was either way.
        #[test]
        fn an_own_says_gone_only_when_it_is_not_0(gone in prop_oneof![Just(0u64), any::<u64>()]) {
            let c = Control::Own {
                stream: "s".into(),
                epoch: 1,
                log: vec![(1, 0)],
                batch: None,
                acked: 0,
                gone,
                ckpt: None,
            };
            let json = serde_json::to_string(&c).unwrap();
            prop_assert_eq!(json.contains("gone"), gone != 0);
            let back = serde_json::to_string(&serde_json::from_str::<Control>(&json).unwrap());
            prop_assert_eq!(back.unwrap(), json);
        }

        /// Why: an owner tells its checkpoint with every request (F1-4), and an owner or a node
        /// of a release before it says none: a checkpoint reads back as sent, none is left
        /// out of the JSON (a node before it reads what it always read), and a request or an
        /// answer without one reads as none.
        #[test]
        fn a_checkpoint_reads_back_and_its_absence_is_none(ckpt in prop::option::of(any::<u64>())) {
            let c = Control::Own {
                stream: "s".into(),
                epoch: 1,
                log: vec![(1, 0)],
                batch: None,
                acked: 3,
                gone: 0,
                ckpt,
            };
            let json = serde_json::to_string(&c).unwrap();
            prop_assert_eq!(json.contains("ckpt"), ckpt.is_some());
            match serde_json::from_str::<Control>(&json).unwrap() {
                Control::Own { ckpt: back, .. } => prop_assert_eq!(back, ckpt),
                c => prop_assert!(false, "{c:?}"),
            }
            let r = ControlResp::Copy { fence: 1, log: vec![(1, 0)], held: 3, refused: None, ckpt, acked: 0 };
            let json = serde_json::to_string(&r).unwrap();
            prop_assert_eq!(json.contains("ckpt"), ckpt.is_some());
            match serde_json::from_str::<ControlResp>(&json).unwrap() {
                ControlResp::Copy { ckpt: back, .. } => prop_assert_eq!(back, ckpt),
                r => prop_assert!(false, "{r:?}"),
            }
        }
    }

    /// Why: a node serves both deletes by one path (`Node::delete_as`), fenced only for an
    /// owner's: whatever the stream and epoch, a delete says its stream and fence as sent,
    /// and over JSON (a node of a release before it refuses the owner's: an unknown variant).
    #[test]
    fn a_delete_says_its_stream_and_the_owner_it_is_fenced_at() {
        let owned = Control::DeleteOwned {
            stream: "s".into(),
            epoch: 7,
        };
        let wire: Control = serde_json::from_slice(&serde_json::to_vec(&owned).unwrap()).unwrap();
        assert_eq!(wire.delete_of(), Some(("s".into(), Some(7))));
        let plain = Control::Delete { stream: "t".into() };
        assert_eq!(plain.delete_of(), Some(("t".into(), None)));
        assert_eq!(Control::Owned { stream: "s".into() }.delete_of(), None);
        let unknown = br#"{"Unheard":{"stream":"s","epoch":7}}"#;
        assert!(serde_json::from_slice::<Control>(unknown).is_err());
    }

    /// Why: a node built without `agents` (the design notes §4.3) uses this crate so, and it
    /// serves beside a Icecore node as a peer. `Control` is tagged by variant name, so taking
    /// the agent requests out must leave every shared request's bytes as they are, with the
    /// feature on and off; and a node without them refuses one as an unknown request, never
    /// reads it as another.
    #[test]
    fn a_shared_request_has_the_same_bytes_with_or_without_agents() {
        let shared = [
            r#"{"op":"status"}"#,
            r#"{"op":"read","stream":"s","from_time_us":1,"limit":2}"#,
            r#"{"op":"fetch_log","log":{"stream":"s","writer":"w","epoch":1},"from_seq":2,"max_bytes":3}"#,
            r#"{"op":"fetch","ids":[{"log":{"stream":"s","writer":"w","epoch":1},"first_seq":2}]}"#,
            r#"{"op":"repair"}"#,
            r#"{"op":"scrub"}"#,
            r#"{"op":"read_cursor","stream":"s","cursor":[["w",1,2]],"max_bytes":3}"#,
            r#"{"op":"ends","stream":"s"}"#,
            r#"{"op":"cursor_at","stream":"s","time_ms":1}"#,
            r#"{"op":"commit","group":"g","stream":"s","cursor":[["w",1,2]]}"#,
            r#"{"op":"position","group":"g","stream":"s"}"#,
            r#"{"op":"latest","stream":"s"}"#,
            r#"{"op":"delete","stream":"s"}"#,
            r#"{"op":"delete_owned","stream":"s","epoch":1}"#,
            r#"{"op":"floor","stream":"s"}"#,
            r#"{"op":"streams","prefix":"p","after":"a","limit":1,"local":true}"#,
            r#"{"op":"stored","prefix":"p"}"#,
            r#"{"op":"admit","key":"k","rate":1,"bytes":2,"local":false}"#,
            r#"{"op":"tenant","command":{"op":"create_tenant","id":"t"}}"#,
            r#"{"op":"tenants"}"#,
            r#"{"op":"scope","token":"x"}"#,
            r#"{"op":"scope_of","tenant":"t","key":"k","digest":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}"#,
            r#"{"op":"nodes","stream":"s"}"#,
            r#"{"op":"placement"}"#,
            r#"{"op":"place","version":1,"nodes":[{"id":1,"domain":"d","addr":"a"}],"scheme":1,"target_copies":3,"copies":{}}"#,
            r#"{"op":"lacks","log":{"stream":"s","writer":"w","epoch":1},"batches":[[1,2]]}"#,
            r#"{"op":"inventory","from":1,"max":2,"incarnation":3,"format":1,"asker":4}"#,
            r#"{"op":"promise","stream":"s","epoch":1}"#,
            r#"{"op":"own","stream":"s","epoch":1,"log":[[1,0]],"batch":null,"gone":2,"acked":3}"#,
            r#"{"op":"owned","stream":"s"}"#,
        ];
        for json in shared {
            let c = serde_json::from_str::<Control>(json).unwrap_or_else(|e| panic!("{json}: {e}"));
            let back = serde_json::to_string(&c);
            assert_eq!(back.unwrap(), json);
        }
        let agents = r#"{"op":"read_event","log":{"stream":"s","writer":"w","epoch":1},"seq":2}"#;
        #[cfg(feature = "agents")]
        serde_json::from_str::<Control>(agents).unwrap();
        #[cfg(not(feature = "agents"))]
        serde_json::from_str::<Control>(agents).unwrap_err();
    }

    fn ack() -> impl Strategy<Value = Ack> {
        let status = prop::sample::select(vec![
            AckStatus::Ok,
            AckStatus::Duplicate,
            AckStatus::Conflict,
            AckStatus::Unknown,
            AckStatus::Rejected,
        ]);
        (status, any::<u8>(), any::<u32>(), any::<u32>()).prop_map(
            |(status, copies, nodes, crc)| Ack {
                status,
                copies,
                nodes,
                crc,
            },
        )
    }

    proptest! {
        /// Why: a `ReplicateTimed` frame carries many streams' batches to a peer, which stores
        /// each as its own `Replicate` and answers one ack per batch; the origin credits batch i
        /// from ack i alone (crates/models/src/replicate_many.rs, `ack_per_batch`). A frame
        /// misread hands the peer other bytes than the origin sent (a batch split or two run
        /// together), and an answer misread credits a batch with another's ack. Each reads back
        /// what was written; cut short it is refused or a frame of the batches before the cut; with
        /// a byte after it, it is refused; a damaged byte is
        /// refused or read as exactly the bytes it now is (no byte skipped or read twice); an
        /// answer of another count of acks is refused whole; any bytes never panic.
        #[test]
        fn a_frame_of_replicates_and_its_acks_read_back_and_damage_is_refused_or_read_as_it_is(
            origin in any::<u32>(),
            batches in prop::collection::vec(prop::collection::vec(any::<u8>(), 1..40), 1..6),
            acks in prop::collection::vec(ack(), 0..6),
            cut in any::<prop::sample::Index>(),
            at in any::<prop::sample::Index>(),
            flip in 1u8..,
            junk in prop::collection::vec(any::<u8>(), 0..80),
        ) {
            let batches: Vec<(u64, Bytes)> =
                batches.into_iter().zip(0..).map(|(b, t)| (t, Bytes::from(b))).collect();
            let enc = |bs: &[(u64, Bytes)]| encode_replicate_timed(origin, bs.iter().map(|(t, b)| (b, *t)));
            let b = enc(&batches);
            prop_assert_eq!(decode_replicate_timed(b.clone()).unwrap(), (origin, batches.clone()));
            prop_assert_eq!(Kind::from_u8(Kind::ReplicateTimed as u8).unwrap(), Kind::ReplicateTimed);
            let empty = [batches.clone(), vec![(0, Bytes::new())]].concat();
            prop_assert!(decode_replicate_timed(enc(&empty)).is_err());
            // (cut where a batch ends, it is a frame of the batches before: the frame's own
            // length is what keeps a frame whole)
            if let Ok((o, read)) = decode_replicate_timed(b.slice(..cut.index(b.len()))) {
                prop_assert!(o == origin && read.len() < batches.len());
                prop_assert_eq!(&read[..], &batches[..read.len()]);
            }
            prop_assert!(decode_replicate_timed(Bytes::from([&b[..], &[0]].concat())).is_err());
            let mut d = b.to_vec();
            d[at.index(b.len())] ^= flip;
            if let Ok((o, read)) = decode_replicate_timed(Bytes::from(d.clone())) {
                prop_assert!(read.iter().all(|(_, b)| !b.is_empty()), "an empty batch read");
                prop_assert_eq!(&encode_replicate_timed(o, read.iter().map(|(t, b)| (b, *t)))[..], &d[..]);
            }
            let _ = decode_replicate_timed(Bytes::from(junk.clone()));

            let a = encode_acks(&acks);
            prop_assert_eq!(&decode_acks(a.clone(), acks.len()).unwrap(), &acks);
            prop_assert!(decode_acks(a.clone(), acks.len() + 1).is_err());
            if !acks.is_empty() {
                prop_assert!(decode_acks(a.clone(), acks.len() - 1).is_err());
            }
            let _ = decode_acks(Bytes::from(junk), acks.len());
        }

        /// Why: an `AppendMany` frame carries many streams' appends to a node, which serves
        /// each as its own `Append` and answers one ack per append; the client settles append i
        /// from ack i alone (crates/models/src/append_many.rs, `ack_per_batch`). A frame misread
        /// hands the node other bytes than the client sent (an append split, or two run
        /// together). Each reads back what was written; cut short it is refused or the appends
        /// before the cut; with a byte after it, it is refused; a damaged byte is refused or read
        /// as exactly the bytes it now is; any bytes never panic.
        #[test]
        fn a_frame_of_appends_reads_back_and_damage_is_refused_or_read_as_it_is(
            appends in prop::collection::vec(prop::collection::vec(any::<u8>(), 1..40), 1..6),
            cut in any::<prop::sample::Index>(),
            at in any::<prop::sample::Index>(),
            flip in 1u8..,
            junk in prop::collection::vec(any::<u8>(), 0..80),
        ) {
            let appends: Vec<Bytes> = appends.into_iter().map(Bytes::from).collect();
            let b = encode_append_many(&appends);
            prop_assert_eq!(decode_append_many(b.clone()).unwrap(), appends.clone());
            if let Ok(read) = decode_append_many(b.slice(..cut.index(b.len()))) {
                prop_assert!(read.len() < appends.len());
                prop_assert_eq!(&read[..], &appends[..read.len()]);
            }
            prop_assert!(decode_append_many(Bytes::from([&b[..], &[0]].concat())).is_err());
            let mut d = b.to_vec();
            d[at.index(b.len())] ^= flip;
            if let Ok(read) = decode_append_many(Bytes::from(d.clone())) {
                prop_assert_eq!(&encode_append_many(&read)[..], &d[..]);
            }
            let _ = decode_append_many(Bytes::from(junk));
        }

        /// Why: A/B collectors were removed in peer protocol 4. An old standby's hash-only
        /// append (kind 15) reads as `Kind::HashOnly`, which a node refuses by name on its
        /// req_id, never as an append nor as an unknown kind that closes the connection; the
        /// node's old answer to it, a want (16), is reserved, never another kind; every other byte reads as the kind
        /// it was or none. A node of protocol 3, which still served them, was a peer all the
        /// same while 4 was this one's (it rolled to 4 a node at a time); now the previous
        /// release's is (`OLDEST_PEER_PROTOCOL`).
        #[test]
        fn a_hash_only_append_reads_as_its_removed_kind_and_the_old_want_as_none(_x in 0u8..1) {
            // (every byte: a random one hits 15 in a run only now and then)
            for v in 0..=u8::MAX {
                match (v, Kind::from_u8(v)) {
                    (15, k) => prop_assert_eq!(k.unwrap(), Kind::HashOnly),
                    // (reserved: a node of protocol 3 still answers a hash-only append with one, and
                    // a kind that took its number would be misread there)
                    (16, k) => prop_assert!(k.unwrap_err().to_string().contains("frame kind 16 is reserved")),
                    (_, Ok(k)) => prop_assert_eq!(k as u8, v),
                    (_, Err(e)) => prop_assert!(!matches!(v, 1..=14 | 17 | 18), "{}", e),
                }
            }
            prop_assert!(OLDEST_PEER_PROTOCOL < PEER_PROTOCOL);
            prop_assert_eq!(peer_protocol(&OLDEST_PEER_PROTOCOL.to_le_bytes()).unwrap(), OLDEST_PEER_PROTOCOL);
            prop_assert!(peer_protocol(&(OLDEST_PEER_PROTOCOL - 1).to_le_bytes()).is_err());
            prop_assert!(HASH_ONLY_REMOVED.contains("hash-only append") && HASH_ONLY_REMOVED.contains("removed"));
        }

        /// Why: an append's ack names its batch by its own identity, and a node and the gateway
        /// take it from a tenant's bytes before the batch is parsed (a refusal's ack): bytes
        /// too short to hold a CRC panicked the request's task. Bytes of format 3's magic give
        /// `xxh3_64` of all but their last 4, any others their last 4 as the CRC, and
        /// fewer than 4 give 0.
        #[test]
        fn a_batch_s_own_identity_is_read_from_any_bytes_and_shorter_bytes_give_0(
            wide in any::<bool>(),
            b in prop::collection::vec(any::<u8>(), 0..12),
        ) {
            let b = if wide { [&BATCH_MAGIC[..], &b].concat() } else { b };
            let want = match b.len().checked_sub(4) {
                None => 0,
                Some(at) if wide => xxhash_rust::xxh3::xxh3_64(&b[..at]),
                Some(at) => u32::from_le_bytes(b[at..].try_into().unwrap()) as u64,
            };
            prop_assert_eq!(batch_ident(&Bytes::from(b)), want);
        }

        /// Why: a release before format 3 acknowledges a batch by its CRC, and this one by its
        /// identity folded (`ack_crc`): a batch of format 2, whose identity is its CRC, must be
        /// named by the CRC itself, and two identities apart only in their high half by two
        /// words. And an in-memory index tells ids apart by their digests (`id_digest`):
        /// one id is one digest, two ids two (but by chance).
        #[test]
        fn an_ack_names_a_crc_as_itself_and_both_halves_of_an_identity(
            lo in any::<u32>(),
            hi in 1..=u32::MAX,
            a in prop::collection::vec(any::<u8>(), 0..40),
            b in prop::collection::vec(any::<u8>(), 0..40),
        ) {
            prop_assert_eq!(ack_crc(lo as u64), lo);
            let wide = (hi as u64) << 32 | lo as u64;
            prop_assert_eq!(ack_crc(wide), lo ^ hi);
            prop_assert_eq!(id_digest(&a), id_digest(&a.clone()));
            prop_assume!(a != b);
            prop_assert_ne!(id_digest(&a), id_digest(&b));
        }

        /// Why: the origin encodes a frame straight from the replicates waiting for it (their
        /// batch and where its ack goes), without a vector of cloned handles first. The
        /// peer reads the frame by its bytes, so they must be exactly those of the encoder before
        /// the change, kept here as the reference, for any batches.
        #[test]
        fn a_frame_encoded_from_its_waiters_is_the_bytes_of_the_frame_of_their_batches(
            origin in any::<u32>(),
            batches in prop::collection::vec(prop::collection::vec(any::<u8>(), 1..300), 1..12),
        ) {
            let batches: Vec<Bytes> = batches.into_iter().map(Bytes::from).collect();
            let mut reference = BytesMut::new();
            reference.put_u32_le(origin);
            for (x, t) in batches.iter().zip(0u64..) {
                reference.put_u32_le(8 + x.len() as u32);
                reference.put_u64_le(t);
                reference.put_slice(x);
            }
            let waiters: Vec<(Bytes, u64, usize)> =
                batches.iter().cloned().zip(0..).map(|(b, t)| (b, t, 0)).collect();
            let encoded = encode_replicate_timed(origin, waiters.iter().map(|(b, t, _)| (b, *t)));
            prop_assert_eq!(&encoded[..], &reference[..]);
        }

        /// Why: a feed is of one stream from a cursor, and nothing else: one with a position
        /// round-trips whatever else an older client sends beside it, and one without (every
        /// stream, `from_start`, a stream and no cursor) is refused saying what a feed needs,
        /// never taken as a feed of the node's log.
        #[test]
        fn a_feed_s_request_names_a_stream_and_a_cursor_or_is_refused(
            stream in "[a-z/]{0,12}",
            cursor in proptest::collection::vec(("[a-z]{1,4}", any::<u64>(), any::<u64>()), 0..4),
            from_start in proptest::option::of(any::<bool>()),
            drop in 0..3usize,
        ) {
            let sub = Subscribe { stream: stream.clone(), cursor: cursor.clone() };
            let mut v = serde_json::to_value(&sub).unwrap();
            if let Some(f) = from_start {
                v["from_start"] = f.into();
            }
            prop_assert_eq!(Subscribe::decode(&serde_json::to_vec(&v).unwrap()).unwrap(), sub);
            // without its stream, its cursor, or with no stream (a feed of every one)
            match drop {
                0 => { v.as_object_mut().unwrap().remove("stream"); }
                1 => { v.as_object_mut().unwrap().remove("cursor"); }
                _ => v["stream"] = serde_json::Value::Null,
            }
            let e = Subscribe::decode(&serde_json::to_vec(&v).unwrap()).unwrap_err().to_string();
            prop_assert!(e.starts_with("a feed is of one stream from a cursor"), "{}", e);
        }

        /// Why: from peer protocol 5 a node answers `Latest` with each value's order, always,
        /// an answer of no entries too: a client merges more than one node's newest values by
        /// it (crates/models/src/latest.rs); an answer without it (a node before 5) reads with
        /// no order, and every node taken now is of 5 or later (`OLDEST_PEER_PROTOCOL`).
        #[test]
        fn a_latest_answer_always_says_its_order_from_protocol_5(n in 0usize..3) {
            let r = ControlResp::Latest {
                entries: vec![(vec![1], vec![2]); n],
                order: vec![(1, "w".into(), 1, 0); n],
                floor: 0,
            };
            let j = serde_json::to_string(&r).unwrap();
            prop_assert!(j.contains(r#""order":["#), "{}", j);
            let old: ControlResp = serde_json::from_str(r#"{"op":"latest","entries":[]}"#).unwrap();
            let none = matches!(old, ControlResp::Latest { order, .. } if order.is_empty());
            prop_assert!(none, "an answer of protocol 4 reads with no order");
            prop_assert!(OLDEST_PEER_PROTOCOL >= 5);
        }

        /// Why: from peer protocol 8 a node answers `Position` with its record's order: a group
        /// reopens from several nodes' answers and keeps the newest by it (the Resume model's
        /// `quorum_read`). The order reads back as sent; an answer without one (no position, or
        /// a node of 7, which a client still takes) reads with none, and leaves it out of the
        /// JSON; an order that is not one is refused, not read as none.
        #[test]
        fn a_position_says_its_order_and_an_answer_without_one_reads_with_none(
            order in prop::option::of((any::<u64>(), "[a-z\u{2028}]{0,4}", any::<u64>(), any::<u64>())),
        ) {
            let order: Vec<_> = order.into_iter().collect();
            let r = ControlResp::Cursor { cursor: Some(vec![("w".into(), 1, 2)]), order: order.clone(), generation: 0 };
            let j = serde_json::to_string(&r).unwrap();
            prop_assert_eq!(j.contains("order"), !order.is_empty());
            match serde_json::from_str::<ControlResp>(&j).unwrap() {
                ControlResp::Cursor { order: back, .. } => prop_assert_eq!(back, order),
                r => prop_assert!(false, "{r:?}"),
            }
            let old: ControlResp = serde_json::from_str(r#"{"op":"cursor","cursor":[["w",1,2]]}"#).unwrap();
            let none = matches!(old, ControlResp::Cursor { order, .. } if order.is_empty());
            prop_assert!(none, "an answer without one reads with no order");
            let bad = r#"{"op":"cursor","cursor":null,"order":[[1,"w",2]]}"#;
            prop_assert!(serde_json::from_str::<ControlResp>(bad).is_err());
        }

        /// Why: a node of a peer protocol below this one's (an empty hello answer: none) closes
        /// the connection on a frame it does not know, failing every request on it. A hello
        /// answer says its protocol, taken from the oldest one still spoken to on and refused below
        /// it, naming it.
        #[test]
        fn a_hello_answer_says_its_peer_protocol_and_one_below_this_one_s_is_refused(v in any::<u32>()) {
            match peer_protocol(&v.to_le_bytes()) {
                Ok(p) => prop_assert!(p == v && v >= OLDEST_PEER_PROTOCOL),
                Err(e) => {
                    prop_assert!(v < OLDEST_PEER_PROTOCOL);
                    prop_assert!(e.to_string().contains(&format!("peer protocol {v} ")), "{}", e);
                }
            }
            let e = peer_protocol(&[]).unwrap_err().to_string();
            prop_assert!(e.contains("peer protocol 0") && e.contains(&format!("speaks {PEER_PROTOCOL}")), "{}", e);
        }
    }

    /// Why: a node keeps the peer protocol of the release before alone (9) beside its own:
    /// a hello answer of 8 or below is refused naming it, never spoken to with frames it
    /// cannot read (`OLDEST_PEER_PROTOCOL`).
    #[test]
    fn a_hello_answer_older_than_the_release_before_is_refused_naming_it() {
        assert_eq!(peer_protocol(&9u32.to_le_bytes()).unwrap(), 9);
        assert_eq!(
            peer_protocol(&PEER_PROTOCOL.to_le_bytes()).unwrap(),
            PEER_PROTOCOL
        );
        for v in [6u32, 7, 8] {
            let e = peer_protocol(&v.to_le_bytes()).unwrap_err().to_string();
            assert!(e.contains(&format!("peer protocol {v} ")), "{e}");
        }
    }

    fn inventory() -> impl Strategy<Value = Inventory> {
        let log = ("[a-z/]{1,20}", "[_a-z]{1,20}", any::<u64>());
        let log = log.prop_map(|(stream, writer, epoch)| LogId {
            stream,
            writer,
            epoch,
        });
        let frontier =
            (log, any::<u64>(), any::<u64>()).prop_map(|(log, contiguous, high)| Frontier {
                log,
                contiguous,
                high,
            });
        let logs = prop::collection::vec(frontier, 0..6);
        (any::<u64>(), any::<u64>(), any::<u64>(), logs).prop_map(
            |(incarnation, next, end, logs)| Inventory {
                incarnation,
                next,
                end,
                logs,
            },
        )
    }

    proptest! {
        /// Why: repair fetches what a peer's inventory says it holds and this node lacks, and
        /// moves its place in the peer's log to the answer's `next`. An answer misread names
        /// other logs or sequences (a batch never fetched, or one fetched that is not there)
        /// or skips LSNs. The binary format reads back what was written; one in JSON (of a
        /// release before the binary one, which no release kept since sends) is refused,
        /// saying so; cut short, with bytes after it, or of another version it is refused; a
        /// damaged byte is refused or read as exactly the bytes it now is (no byte read twice
        /// or skipped); any bytes never panic.
        #[test]
        fn an_inventory_reads_back_in_binary_and_json_or_damage_is_refused(
            inv in inventory(),
            cut in any::<prop::sample::Index>(),
            at in any::<prop::sample::Index>(),
            flip in 1u8..,
            junk in prop::collection::vec(any::<u8>(), 0..80),
        ) {
            let b = inv.encode();
            prop_assert_eq!(&Inventory::decode(&b).unwrap(), &inv);
            let ControlResp::Inventory(read) = ControlResp::decode(&b).unwrap() else {
                panic!("not an inventory")
            };
            prop_assert_eq!(&read, &inv);
            let json = serde_json::to_vec(&ControlResp::Inventory(inv.clone())).unwrap();
            let e = Inventory::decode(&json).unwrap_err().to_string();
            prop_assert!(e.contains("JSON") && e.contains("reads format 1"), "{}", e);
            prop_assert!(ControlResp::decode(&json).is_err(), "an inventory in JSON read");
            prop_assert!(Inventory::decode(&b[..cut.index(b.len())]).is_err());
            prop_assert!(Inventory::decode(&[&b[..], &[0]].concat()).is_err());
            let mut v = b.clone();
            v[3] = INVENTORY_FORMAT + 1;
            let e = Inventory::decode(&v).unwrap_err().to_string();
            prop_assert!(e.contains("format"), "{}", e);
            let mut d = b.clone();
            d[at.index(b.len())] ^= flip;
            if let Ok(read) = Inventory::decode(&d) {
                prop_assert_eq!(read.encode(), d);
            }
            let _ = Inventory::decode(&[&b[..4], &junk[..]].concat());
            let _ = Inventory::decode(&junk);
        }
    }

    proptest! {
        /// Why: a node refuses a plain append to an owner log by the writer its header names
        /// (`Batch::writer_of`), before it parses the batch: read wrong, a zombie's batch
        /// passes as another writer's, or another writer's is refused. Of any batch, the
        /// header names the writer it parses with; cut anywhere, it names none it does not
        /// hold.
        #[test]
        fn a_batch_s_header_names_its_writer(stream in "[a-z/]{1,40}", writer in "[_a-z]{1,40}", cut in any::<prop::sample::Index>()) {
            let log = LogId { stream, writer, epoch: 7 };
            let b = Batch::encode(&log, 3, &[(1, b"e")]).unwrap();
            prop_assert_eq!(Batch::writer_of(&b), Some(log.writer.as_bytes()));
            let n = cut.index(6 + 2 + log.stream.len() + log.writer.len());
            prop_assert_eq!(Batch::writer_of(&b[..n]), None);
        }
    }

    /// Why: a connection's writer encodes the frames it sends into one buffer. A frame that
    /// reserved a multiple of its body held that many times each batch it sent in memory.
    #[test]
    fn a_frame_reserves_the_bytes_it_writes() {
        for len in [0, 100, 1 << 20] {
            let mut out = BytesMut::new();
            Frame::new(Kind::Push, 1, Bytes::from(vec![7; len])).encode_into(&mut out);
            assert_eq!(out.len(), 13 + len);
            assert!(
                out.capacity() < 2 * (13 + len),
                "{} for {len}",
                out.capacity()
            );
        }
    }

    #[test]
    fn an_inventory_is_answered_in_binary_and_any_other_answer_in_json() {
        // Why: the JSON costs more than all other control traffic at 50k streams, so an
        // inventory goes in binary; an answer of another kind stays JSON.
        let inv = Inventory {
            incarnation: 1,
            next: 2,
            end: 3,
            logs: vec![],
        };
        let body = ControlResp::Inventory(inv.clone()).encode().unwrap();
        assert!(body.starts_with(b"PCI\x01"));
        assert_eq!(Inventory::decode(&body).unwrap(), inv);
        assert_eq!(
            ControlResp::Committed.encode().unwrap(),
            br#"{"op":"committed"}"#
        );
    }

    #[test]
    fn a_fold_goes_by_a_node_s_ends_and_by_no_other_answer() {
        // Why: a reader drops cursor entries by what every node says it holds. An answer of
        // another kind read as ends with nothing in them would fence no writer, and one read
        // as some other node's would fold what this one still serves.
        let said = ControlResp::Ends {
            ends: vec![("w".into(), 2, 1, 5)],
            newest: vec![("w".into(), 2)],
        };
        let wire: ControlResp =
            serde_json::from_slice(&serde_json::to_vec(&said).unwrap()).unwrap();
        let want: EndsAnswer = (vec![("w".into(), 2, 1, 5)], vec![("w".into(), 2)]);
        assert_eq!(wire.ends(), Some(want));
        assert_eq!(ControlResp::Committed.ends(), None);
        assert_eq!(
            ControlResp::Cursor {
                order: vec![],
                cursor: None,
                generation: 0,
            }
            .ends(),
            None
        );
    }

    #[test]
    fn an_ack_confirms_a_copy_only_as_its_node_s_own_word_for_that_batch() {
        // Why: a copy counts toward an ack, and a node gives a stream up, on a peer's answer.
        // An answer that failed, is for other bytes, or speaks for another node is no copy:
        // counting it would acknowledge, or drop, data that node does not hold.
        let ack = |status, crc, nodes| Ack {
            status,
            copies: 1,
            nodes,
            crc,
        };
        assert!(ack(AckStatus::Ok, 7, 1 << 3).confirms(7, 3));
        assert!(ack(AckStatus::Duplicate, 7, 1 << 3).confirms(7, 3));
        assert!(!ack(AckStatus::Conflict, 7, 1 << 3).confirms(7, 3));
        assert!(!ack(AckStatus::Ok, 8, 1 << 3).confirms(7, 3));
        assert!(!ack(AckStatus::Ok, 7, 1 << 2).confirms(7, 3));
        assert!(!ack(AckStatus::Ok, 7, 0).confirms(7, 3));
    }

    #[test]
    fn only_a_delete_s_answer_has_the_epoch_it_deleted_below() {
        // Why: the SDK takes a delete's epoch from the answer, and any other answer is an error
        // to it, not an epoch.
        assert_eq!(ControlResp::Deleted { epoch: 7 }.deleted(), Some(7));
        assert_eq!(ControlResp::Committed.deleted(), None);
    }

    #[test]
    fn only_a_cursor_s_answer_has_a_cursor() {
        // Why: a node checks a tenant's commit against the writers in the answer of one of the
        // stream's nodes; any other answer names no writer, and the commit is refused.
        let c = vec![("w".to_string(), 1, 2)];
        let answer = ControlResp::Cursor {
            order: vec![],
            cursor: Some(c.clone()),
            generation: 0,
        };
        assert_eq!(answer.cursor(), Some(c));
        assert_eq!(
            ControlResp::Cursor {
                order: vec![],
                cursor: None,
                generation: 0,
            }
            .cursor(),
            None
        );
        assert_eq!(ControlResp::Committed.cursor(), None);
    }

    #[test]
    fn only_an_answer_to_what_a_node_lacks_names_sequences() {
        // Why: a node gives a stream up on these answers. Any other answer (a node of
        // another version) must read as no answer, never as "it lacks nothing".
        assert_eq!(ControlResp::Lacks { seqs: vec![3] }.lacks(), Some(vec![3]));
        assert_eq!(ControlResp::Lacks { seqs: vec![] }.lacks(), Some(vec![]));
        assert_eq!(ControlResp::Committed.lacks(), None);
    }

    /// Blocks of `raw` that libzstd decompresses and a PCZ3 reader refuses (`go_fixtures.rs`
    /// makes the same for the Go SDK); `h` cuts `raw` in two.
    pub(crate) fn odd_zstd_blocks(raw: &[u8], h: usize) -> Vec<(&'static str, Vec<u8>)> {
        let frame = |r: &[u8]| zstd::bulk::compress(r, 3).unwrap();
        let skip = [
            &0x184D_2A50u32.to_le_bytes()[..],
            &4u32.to_le_bytes(),
            b"skip",
        ]
        .concat();
        let mut legacy = frame(raw);
        legacy[..4].copy_from_slice(&0xFD2F_B527u32.to_le_bytes());
        let mut c = zstd::bulk::Compressor::new(3).unwrap();
        c.set_parameter(zstd::zstd_safe::CParameter::ContentSizeFlag(false))
            .unwrap();
        vec![
            ("a skippable frame first", [&skip[..], &frame(raw)].concat()),
            (
                "a skippable frame after",
                [frame(raw), skip.clone()].concat(),
            ),
            ("two frames", [frame(&raw[..h]), frame(&raw[h..])].concat()),
            ("a byte after the frame", [frame(raw), vec![0]].concat()),
            ("no content size", c.compress(raw).unwrap()),
            ("a legacy frame's magic", legacy),
        ]
    }

    fn with_crc(mut body: Vec<u8>) -> Bytes {
        let c = crc32c::crc32c(&body);
        body.extend_from_slice(&c.to_le_bytes());
        Bytes::from(body)
    }

    /// Every accessor of a parsed batch; returns the events it yields.
    fn walk(b: &Batch) -> usize {
        assert!(b.count >= 1 && b.count <= MAX_EVENTS_PER_BATCH);
        assert!(b.end_seq() > b.id.first_seq);
        let keys: Vec<_> = b.keys().collect();
        assert_eq!(keys.len(), b.count as usize);
        assert!(
            keys.iter()
                .flatten()
                .all(|k| !k.is_empty() && k.len() <= MAX_KEY)
        );
        match b.try_events() {
            Ok(evs) => {
                assert!(evs.len() <= b.count as usize);
                assert!(
                    evs.iter()
                        .all(|e| e.seq >= b.id.first_seq && e.seq < b.end_seq())
                );
                assert_eq!(b.keyed().unwrap().len(), evs.len());
                let drop: Vec<bool> = (0..b.count).map(|i| i % 2 == 0).collect();
                let w = Batch::parse(b.without(&drop).unwrap()).unwrap();
                assert_eq!((&w.id, w.count, w.ident()), (&b.id, b.count, b.ident()));
                evs.len()
            }
            Err(_) => {
                assert!(b.z.is_some(), "only a damaged block fails to walk");
                0
            }
        }
    }

    type Ev = (u64, Vec<u8>, Vec<u8>);

    fn events() -> impl Strategy<Value = Vec<Ev>> {
        prop::collection::vec(
            (
                any::<u64>(),
                prop::collection::vec(any::<u8>(), 0..4),
                prop::collection::vec(any::<u8>(), 0..6),
            ),
            1..5,
        )
    }

    fn log() -> impl Strategy<Value = LogId> {
        ("[a-z]{1,4}", "[a-z0-9]{1,4}", any::<u64>()).prop_map(|(stream, writer, epoch)| LogId {
            stream,
            writer,
            epoch,
        })
    }

    /// A batch in format `fmt`: 0 = PCB1, 1 = PCB2, 2 = PCZ2, 3 = PCZ3.
    fn encode(log: &LogId, seq: u64, evs: &[Ev], fmt: u8) -> Bytes {
        let keyed: Vec<(u64, &[u8], &[u8])> =
            evs.iter().map(|(t, k, p)| (*t, &k[..], &p[..])).collect();
        match fmt {
            0 => {
                let plain: Vec<(u64, &[u8])> = evs.iter().map(|(t, _, p)| (*t, &p[..])).collect();
                Batch::encode(log, seq, &plain).unwrap()
            }
            1 => Batch::encode_keyed(log, seq, &keyed).unwrap(),
            2 => Batch::encode_compressed(log, seq, &keyed).unwrap(),
            _ => Batch::encode_with(BatchCodec::Zstd, log, seq, &keyed).unwrap(),
        }
    }

    #[test]
    fn kept_counts_the_events_stored_with_a_payload_compressed_or_not() {
        // Why: a stream's ingest counter counts what dedup kept; a dropped duplicate keeps its
        // sequence number (and its slot in the batch), so the batch's count is not it.
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let evs: Vec<(u64, &[u8], &[u8])> = vec![(1, b"a", b"x"), (2, b"b", b"y"), (3, b"c", b"z")];
        for z in [false, true] {
            let bytes = match z {
                false => Batch::encode_keyed(&log, 0, &evs).unwrap(),
                true => Batch::encode_compressed(&log, 0, &evs).unwrap(),
            };
            let b = Batch::parse(bytes).unwrap();
            assert_eq!(b.kept(), 3);
            let less = Batch::parse(b.without(&[false, true, false]).unwrap()).unwrap();
            assert_eq!((less.count, less.kept()), (3, 2), "compressed: {z}");
        }
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        #[test]
        fn encoded_batches_parse_back_in_every_format(
            log in log(), seq in 0u64..1 << 40, evs in events(), fmt in 0u8..4,
        ) {
            let b = Batch::parse(encode(&log, seq, &evs, fmt)).unwrap();
            prop_assert_eq!(&b.id, &BatchId { log: log.clone(), first_seq: seq });
            prop_assert_eq!(b.count as usize, evs.len());
            prop_assert_eq!(walk(&b), evs.len());
            let got: Vec<(u64, u64, Vec<u8>)> =
                b.events().map(|e| (e.seq, e.event_time_us, e.payload.to_vec())).collect();
            let want: Vec<(u64, u64, Vec<u8>)> = evs
                .iter()
                .enumerate()
                .map(|(i, (t, _, p))| (seq + i as u64, *t, p.clone()))
                .collect();
            prop_assert_eq!(got, want);
        }

        #[test]
        fn a_mutated_batch_with_a_matching_checksum_never_panics(
            log in log(), evs in events(), fmt in 0u8..4,
            edits in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..4),
            cut in any::<prop::sample::Index>(), truncate in any::<bool>(),
        ) {
            let b = encode(&log, 7, &evs, fmt);
            let mut body = b[..b.len() - 4].to_vec();
            for (at, v) in edits {
                let i = at.index(body.len());
                body[i] = v;
            }
            if truncate {
                body.truncate(cut.index(body.len() + 1));
            }
            if let Ok(p) = Batch::parse(with_crc(body)) {
                walk(&p);
            }
        }

        #[test]
        fn arbitrary_bytes_with_a_matching_checksum_never_panic(
            body in prop::collection::vec(any::<u8>(), 0..120), magic in 0usize..5,
        ) {
            let mut body = body;
            let m: [&[u8; 4]; 5] =
                [BATCH_MAGIC_V1, BATCH_MAGIC, BATCH_MAGIC_Z, BATCH_MAGIC_ZSTD, b"XXXX"];
            if body.len() >= 4 {
                body[..4].copy_from_slice(m[magic]);
            }
            if let Ok(p) = Batch::parse(with_crc(body)) {
                walk(&p);
            }
        }

        #[test]
        fn acks_round_trip_and_any_body_decodes_or_is_refused(
            status in 0u8..5, copies: u8, nodes: u32, crc: u32,
            junk in prop::collection::vec(any::<u8>(), 0..14),
        ) {
            let mut b = vec![status, copies];
            b.extend_from_slice(&nodes.to_le_bytes());
            b.extend_from_slice(&crc.to_le_bytes());
            let a = Ack::decode(Bytes::from(b.clone())).unwrap();
            prop_assert_eq!(&a.encode()[..], &b[..]);
            if let Ok(a) = Ack::decode(Bytes::from(junk.clone())) {
                prop_assert_eq!(&a.encode()[..], &junk[..]);
            }
        }

        #[test]
        fn append_replicate_and_log_keys_round_trip(
            log in log(), copies: u8, origin: u32,
            batch in prop::collection::vec(any::<u8>(), 0..8),
            junk in prop::collection::vec(any::<u8>(), 0..24),
        ) {
            let batch = Bytes::from(batch);
            prop_assert_eq!(decode_append(encode_append(copies, &batch)).unwrap(), (copies, batch.clone()));
            prop_assert_eq!(decode_replicate(encode_replicate(origin, &batch)).unwrap(), (origin, batch));
            prop_assert_eq!(decode_log_key(&encode_log_key(&log)).unwrap(), log);
            let _ = decode_append(Bytes::from(junk.clone()));
            let _ = decode_replicate(Bytes::from(junk.clone()));
            if let Ok(l) = decode_log_key(&junk) {
                prop_assert_eq!(encode_log_key(&l), junk);
            }
        }

        #[test]
        fn visit_events_matches_try_events_in_every_format(
            log in log(),
            seq in 0u64..1 << 40,
            evs in events(),
            fmt in 0u8..4,
            drops in prop::collection::vec(any::<bool>(), 0..8),
        ) {
            let mut b = Batch::parse(encode(&log, seq, &evs, fmt)).unwrap();
            if fmt != 0 && !evs.is_empty() {
                let flags: Vec<bool> = (0..evs.len())
                    .map(|i| drops.get(i).copied().unwrap_or(false))
                    .collect();
                b = Batch::parse(b.without(&flags).unwrap()).unwrap();
            }
            let want: Vec<(u64, u64, Vec<u8>)> = b
                .try_events()
                .unwrap()
                .into_iter()
                .map(|e| (e.seq, e.event_time_us, e.payload.to_vec()))
                .collect();
            let mut got = Vec::new();
            b.visit_events(|s, t, p| got.push((s, t, p.to_vec()))).unwrap();
            prop_assert_eq!(got, want);
        }

        /// Why: libzstd takes more than one frame: a skippable frame before or after it,
        /// frames one after another, legacy frames (with its `legacy` feature, which another
        /// crate of the node's turned on), a frame that does not say its length. A node that
        /// took such a block would acknowledge a batch the SDKs (the Go SDK's decoder is
        /// another) read otherwise or not at all. A PCZ3 block is one standard frame that says
        /// its raw length, and nothing else; the Go SDK refuses the same blocks
        /// (`go_fixtures.rs`).
        #[test]
        fn a_zstd_block_is_one_frame_that_says_its_length(
            raw in prop::collection::vec(any::<u8>(), 2..300),
            cut in any::<prop::sample::Index>(),
        ) {
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let good = Batch::encode_with(BatchCodec::Zstd, &log, 0, &[(1, &b""[..], &raw[..])]).unwrap();
            prop_assert!(Batch::parse(good.clone()).unwrap().readable().is_ok());
            let off = Batch::parse(good.clone()).unwrap().z.unwrap().0;
            let h = 1 + cut.index(raw.len() - 1);
            for (what, block) in odd_zstd_blocks(&raw, h) {
                let mut bad = good[..off].to_vec();
                bad[off - 4..off].copy_from_slice(&(block.len() as u32).to_le_bytes());
                bad.extend_from_slice(&block);
                let b = Batch::parse(with_crc(bad)).unwrap();
                prop_assert!(b.readable().is_err(), "{}", what);
                prop_assert!(b.try_events().is_err(), "{}", what);
            }
        }

        #[test]
        fn visit_events_refuses_damaged_compressed_blocks(
            log in log(),
            evs in prop::collection::vec((any::<u64>(), prop::collection::vec(any::<u8>(), 0..8), prop::collection::vec(any::<u8>(), 4..32)), 1..5),
            corrupt_byte in any::<u8>(),
            at in any::<prop::sample::Index>(),
            codec in prop_oneof![Just(BatchCodec::Lz4), Just(BatchCodec::Zstd)],
        ) {
            let refs: Vec<(u64, &[u8], &[u8])> = evs
                .iter()
                .map(|(t, k, p)| (*t, k.as_slice(), p.as_slice()))
                .collect();
            let encoded = Batch::encode_with(codec, &log, 0, &refs).unwrap();
            let parsed = Batch::parse(encoded.clone()).unwrap();
            let (off, raw_len, c) = parsed.z.unwrap();
            prop_assert_eq!(c, codec);
            // 1. Corrupt a byte of the block so it does not decompress or to the wrong bytes
            let mut bad = encoded[..encoded.len() - 4].to_vec();
            let i = off + at.index(bad.len() - off);
            bad[i] ^= corrupt_byte.max(1);
            if let Ok(b) = Batch::parse(with_crc(bad)) {
                let mut got = Vec::new();
                let vr = b.visit_events(|s, t, p| got.push((s, t, p.to_vec())));
                let tr = b.try_events();
                prop_assert_eq!(vr.is_ok(), tr.is_ok());
                prop_assert_eq!(b.readable().is_ok(), vr.is_ok());
            }
            // 2. A valid block of the codec of one byte fewer or one more than raw_len (a block
            // that inflates past what its header says is a bomb: refused without holding it)
            for n in [raw_len.checked_sub(1), Some(raw_len + 1)].into_iter().flatten() {
                let other = codec.compress(&vec![0u8; n as usize]);
                let mut bad = encoded[..off].to_vec();
                bad[off - 4..off].copy_from_slice(&(other.len() as u32).to_le_bytes());
                bad.extend_from_slice(&other);
                let b = Batch::parse(with_crc(bad)).unwrap();
                let is_err = b.visit_events(|_, _, _| {}).is_err();
                prop_assert!(is_err);
                prop_assert!(b.readable().is_err());
                prop_assert!(b.try_events().is_err());
            }
            prop_assert!(parsed.readable().is_ok());
        }

        /// Why (audit §1.1): the thread's zstd contexts are reused across calls, and what one
        /// call leaves in them must not reach the next. Each frame is exactly what a fresh
        /// one-shot context makes of the same bytes at the same level, and each side reads the
        /// other's: batches and archive chunks written before pooling read after it, and the
        /// other way.
        #[test]
        fn pooled_zstd_is_one_shot_zstd_both_ways(
            raws in prop::collection::vec(prop::collection::vec(0u8..4, 0..5000), 1..6),
        ) {
            for raw in &raws {
                let pooled = zstd_compress(raw);
                prop_assert_eq!(&pooled, &zstd::bulk::compress(raw, ZSTD_LEVEL).unwrap());
                prop_assert_eq!(&zstd::bulk::decompress(&pooled, raw.len()).unwrap(), raw);
                prop_assert_eq!(&zstd_decompress(&pooled, raw.len()).unwrap(), raw);
                // (a capacity short of the frame's content is refused, not cut)
                if !raw.is_empty() {
                    prop_assert!(zstd_decompress(&pooled, raw.len() - 1).is_err());
                }
            }
        }
    }
}

#[cfg(test)]
mod props_owner {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: an owned stream's request and its batch cross the wire in one frame
        /// (`Kind::Owner`): the head reads back as sent and the tail byte for byte, and a
        /// frame cut anywhere inside its head is refused, never read as another request.
        #[test]
        fn an_owner_frame_reads_back_and_refuses_a_cut_head(
            stream in "[a-z/]{1,12}", epoch: u64, expect: Option<u64>, ckpt: bool,
            tail in prop::collection::vec(any::<u8>(), 0..64), cut in any::<prop::sample::Index>(),
        ) {
            let req = OwnerReq::Append { stream: stream.clone(), epoch, expect, ckpt, told: ckpt };
            let b = encode_owner(&req, &tail);
            let (back, t): (OwnerReq, Bytes) = decode_owner(&b).unwrap();
            prop_assert_eq!(back.stream(), stream.as_str());
            prop_assert_eq!(format!("{back:?}"), format!("{req:?}"));
            prop_assert_eq!(&t[..], &tail[..]);
            let head = b.len() - tail.len();
            let short = b.slice(..cut.index(head));
            prop_assert!(decode_owner::<OwnerReq>(&short).is_err());
        }

        /// Why: an answer's code and what it names read back as the coordinator said them
        /// (the SDKs' refusals are these words).
        #[test]
        fn an_owner_answer_reads_back(at: u64, k in 0usize..10, why in ".{0,8}") {
            let codes = [
                OwnerCode::Fenced, OwnerCode::Deleted, OwnerCode::Reclaim, OwnerCode::SeqMismatch,
                OwnerCode::Unknown, OwnerCode::Malformed, OwnerCode::NotOwned,
                OwnerCode::BeyondEnd, OwnerCode::Conflict, OwnerCode::Exists,
            ];
            let r = OwnerResp::Refused { code: codes[k], at, why };
            let (back, _): (OwnerResp, Bytes) = decode_owner(&encode_owner(&r, &[])).unwrap();
            prop_assert_eq!(back, r);
        }
    }

    #[test]
    fn every_owner_request_names_its_stream() {
        let own = Control::Own {
            stream: "p".into(),
            epoch: 1,
            log: vec![],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
        };
        let reqs = [
            (
                OwnerReq::Claim {
                    stream: "a".into(),
                    epoch: 1,
                },
                "a",
            ),
            (
                OwnerReq::Read {
                    stream: "b".into(),
                    epoch: 1,
                    from: 0,
                    max_bytes: 1,
                },
                "b",
            ),
            (
                OwnerReq::Control {
                    stream: "c".into(),
                    epoch: 1,
                },
                "c",
            ),
            (
                OwnerReq::Current {
                    stream: "d".into(),
                    epoch: 1,
                    told: true,
                },
                "d",
            ),
            (
                OwnerReq::Fork {
                    from: "x".into(),
                    at: 1,
                    to: "e".into(),
                    epoch: 1,
                },
                "e",
            ),
            (OwnerReq::Peer { own }, "p"),
            (
                OwnerReq::Peer {
                    own: Control::Status,
                },
                "",
            ),
        ];
        for (r, s) in reqs {
            assert_eq!(r.stream(), s, "{r:?}");
        }
        assert_eq!(Kind::from_u8(Kind::Owner as u8).unwrap(), Kind::Owner);
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// `decode_owner`'s split of a node's or a client's bytes never panics, and takes only a
    /// head inside the frame, after its length.
    #[kani::proof]
    fn an_owner_head_lies_inside_its_frame() {
        let b: [u8; 8] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(end) = owner_head_end(&b[..n]) {
            let len = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
            assert!(end == 4 + len && end <= n);
        }
    }

    /// `decode_timed_batches`' parse of a node's bytes never panics, and takes only its form:
    /// a count, that many whole times, and the rest that many batches, each whole with its
    /// length before it, covering all of it.
    #[kani::proof]
    #[kani::unwind(30)]
    fn timed_batches_take_only_their_form() {
        let b: [u8; 24] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(k) = timed_parts(&b[..n]) {
            let count = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
            assert!(k == count && 4 + 8 * k <= n);
            let mut at = 4 + 8 * k;
            for _ in 0..k {
                let len = u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as usize;
                at += 4 + len;
                assert!(at <= n);
            }
            assert!(at == n);
        }
    }

    /// `decode_replicate_timed`'s parse of a peer's bytes never panics, and takes only a frame of
    /// its form: an origin, then parts that each hold a time and a non-empty batch, lie inside it
    /// one after another with their length before each, and cover all of it.
    #[kani::proof]
    #[kani::unwind(8)]
    fn replicate_timed_parts_take_only_their_form() {
        let b: [u8; 22] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let b = &b[..n];
        if let Some((origin, parts)) = replicate_timed_parts(b) {
            assert!(origin == u32::from_le_bytes(b[..4].try_into().unwrap()));
            assert!(!parts.is_empty());
            let mut at = 4;
            for r in &parts {
                assert!(r.start == at + 4 && r.end > r.start + 8 && r.end <= n);
                at = r.end;
            }
            assert!(at == n);
        }
    }

    /// `decode_append_many`'s parse of a client's bytes never panics, and takes only a frame of
    /// its form: appends that are each non-empty, lie inside it one after another with their
    /// length before each, and cover all of it, and no more of them than its bound.
    #[kani::proof]
    #[kani::unwind(8)]
    fn append_many_parts_take_only_their_form() {
        let b: [u8; 12] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let b = &b[..n];
        let max: usize = kani::any();
        if let Some(parts) = parts(b, 0, max) {
            assert!(!parts.is_empty() && parts.len() <= max);
            let mut at = 0;
            for r in &parts {
                assert!(r.start == at + 4 && r.end > r.start && r.end <= n);
                let len = u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as usize;
                assert!(r.end - r.start == len);
                at = r.end;
            }
            assert!(at == n);
        }
    }
}

/// A node's own records as the release before format 3 wrote them (review of an earlier change).
#[cfg(test)]
mod props_golden {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    /// Why: a record a node builds again on another node (an audit record by whichever node
    /// leads, `audit_batch`), or again after a restart, must be the bytes a node of the release
    /// before built under the same batch id: other bytes are a conflict. These are those bytes,
    /// from that release's `Batch::encode` (format 1) and `Batch::encode_keyed` (format 2).
    #[test]
    fn a_node_s_own_records_are_the_bytes_of_the_release_before() {
        let log = LogId {
            stream: "acme/_audit".into(),
            writer: "audit".into(),
            epoch: u64::MAX - 1,
        };
        let v1 = Batch::encode_v1(&log, 3, &[(5_000_000, br#"{"op":"x"}"#), (6, b"")]).unwrap();
        assert_eq!(
            hex(&v1),
            "504342310b0061636d652f5f617564697405006175646974feffffffffffffff03000000000000000200\
             0000404b4c00000000000a0000007b226f70223a2278227d060000000000000000000000269df2c6"
        );
        let keyed =
            Batch::encode_keyed_v2(&log, 2, &[(7, b"g\0s", b"pos"), (8, b"", b"q")]).unwrap();
        assert_eq!(
            hex(&keyed),
            "504342320b0061636d652f5f617564697405006175646974feffffffffffffff02000000000000000200\
             0000000000000700000000000000030003000000670073706f7308000000000000000000010000007103\
             d24fe6"
        );
        assert!(Batch::encode_v1(&log, 0, &[]).is_err());
    }
}

/// `Status::logs_total` (peer protocol 10).
#[cfg(test)]
mod props_status {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: a status whose logs are cut at `STATUS_LOGS` says how many there are, or a
        /// reader takes the cut list as every log; a node of protocol 8 says none, and its
        /// list is whole: its answer reads as 0, which a reader takes as the list's length.
        #[test]
        fn a_status_carries_its_logs_total_and_an_older_node_s_reads_as_none(total in any::<u64>()) {
            let s = Status { logs_total: total, ..Status::default() };
            let back: Status = serde_json::from_slice(&serde_json::to_vec(&s).unwrap()).unwrap();
            prop_assert_eq!(back.logs_total, total);
            let mut old = serde_json::to_value(&s).unwrap();
            old.as_object_mut().unwrap().remove("logs_total");
            let back: Status = serde_json::from_value(old).unwrap();
            prop_assert_eq!(back.logs_total, 0);
        }
    }

    /// Why: `STATUS_LOGS` frontiers fit a frame at the longest names, every character escaped.
    #[test]
    fn a_status_of_its_cap_of_logs_fits_a_frame() {
        let name = "\u{1}".repeat(MAX_NAME);
        let log = LogId {
            stream: name.clone(),
            writer: name,
            epoch: u64::MAX,
        };
        let f = Frontier {
            log,
            contiguous: u64::MAX,
            high: u64::MAX,
        };
        let s = Status {
            logs: vec![f; STATUS_LOGS],
            logs_total: u64::MAX,
            domain: "\u{1}".repeat(MAX_NAME),
            ..Status::default()
        };
        let body = ControlResp::Status(s).encode().unwrap();
        assert!(body.len() < MAX_FRAME_BYTES, "{} bytes", body.len());
    }
}

/// A batch's identity read where it is compared, not by every parse (review of an earlier change, the bench
/// gate's `parse_batch`).
#[cfg(test)]
mod props_lazy_ident {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: every read parses the batches it serves, and only an append, a replicate and a
        /// repair compare a batch's identity. Its own identity, the hash of its whole body, is
        /// taken the first time it is asked for, and is the same as `batch_ident` of its bytes;
        /// a parse that is never asked takes none.
        #[test]
        fn a_batch_s_own_identity_is_taken_when_asked_and_once(
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..64), 1..5),
        ) {
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let events: Vec<(u64, &[u8])> = payloads.iter().map(|p| (1, &p[..])).collect();
            let b = Batch::parse(Batch::encode(&log, 0, &events).unwrap()).unwrap();
            prop_assert!(b.own.get().is_none(), "a parse hashed the body");
            prop_assert_eq!(b.ident(), batch_ident(&b.bytes));
            prop_assert_eq!(b.own.get().copied(), Some(b.ident()));
            prop_assert_eq!(b.clone().ident(), b.ident());
            // (a fresh batch names no other's identity, of format 3 or 2; a rewrite names
            // the one it was rewritten from: `client_refuses` takes none from a client)
            prop_assert!(!b.names_another());
            let keyed: Vec<(u64, &[u8], &[u8])> =
                payloads.iter().map(|p| (1, &b"k"[..], &p[..])).collect();
            let v2 = Batch::parse(Batch::encode_keyed_v2(&log, 0, &keyed).unwrap()).unwrap();
            prop_assert!(!v2.names_another());
            let mut drop = vec![false; payloads.len()];
            drop[0] = true;
            prop_assume!(b.ident() != 0);
            let rewritten = Batch::parse(b.without(&drop).unwrap()).unwrap();
            prop_assert!(rewritten.names_another());
        }
    }
}
