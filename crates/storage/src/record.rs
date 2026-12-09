//! On-disk record framing. Format 3 (`MAGIC`, what is written); format 2 (`MAGIC_V2`) is the
//! same with a 32-bit `tag`, and format 1 (`MAGIC_V1`) format 2 without `accept_ms`, its
//! accept time read as its `time_ms`.
//!
//! ```text
//! offset size field
//!  0     4   magic "PCR3" ("PCR2", "PCR1": formats 2 and 1)
//!  4     4   len: header + key + payload (excluding padding)
//!  8     4   crc32c over the magic and bytes [12, len) (formats 2 and 1: [12, len) alone)
//! 12     2   key_len
//! 14     2   flags (0)
//! 16     8   generation   (of the segment file; rejects stale records in recycled files)
//! 24     8   group_start  (segment offset of the first record of this write group)
//! 32     8   lsn
//! 40     8   first_seq    (caller metadata, indexed)
//! 48     4   count        (caller metadata, indexed)
//! 52     8   tag          (caller metadata, indexed; icecore stores the batch's identity)
//! 60     8   time_ms      (append time, for retention by age)
//! 68     8   accept_ms    (when the batch was accepted, carried with it to every node: an earlier change)
//! 76     -   key, payload, zero padding to an 8-byte boundary
//! ```
//!
//! Formats 2 and 1: `tag` is 4 bytes, `time_ms` at 56, `accept_ms` at 64 (format 2), the key
//! at 72 (format 2) or 64 (format 1).

pub const HEADER: usize = 76;
pub const HEADER_V2: usize = 72;
pub const HEADER_V1: usize = 64;
pub const MAGIC: u32 = u32::from_le_bytes(*b"PCR3");
pub const MAGIC_V2: u32 = u32::from_le_bytes(*b"PCR2");
pub const MAGIC_V1: u32 = u32::from_le_bytes(*b"PCR1");
/// The record format this build writes (`MAGIC`).
pub const FORMAT: u8 = 3;
pub const MAX_KEY: usize = 4096;
pub const MAX_RECORD: usize = 16 << 20;

/// Caller metadata stored with each record and kept in the segment index.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Meta {
    pub key: Vec<u8>,
    pub first_seq: u64,
    pub count: u32,
    /// Of a record of a format before 3: its 32 bits.
    pub tag: u64,
    pub time_ms: u64,
    /// When the batch was accepted (its first node took it from a producer): a replica and a
    /// repair keep it. Of a format 1 record: its `time_ms`.
    pub accept_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub len: u32,
    pub key_len: u16,
    pub generation: u64,
    pub group_start: u64,
    pub lsn: u64,
    pub first_seq: u64,
    pub count: u32,
    pub tag: u64,
    pub time_ms: u64,
    pub accept_ms: u64,
    /// Its format: 1, 2 or 3 (`FORMAT`).
    pub format: u8,
}

/// The bytes before a record's key in `format`.
pub fn head_of(format: u8) -> usize {
    match format {
        1 => HEADER_V1,
        2 => HEADER_V2,
        _ => HEADER,
    }
}

impl Header {
    /// The bytes before its key (`head_of` its format).
    pub fn head(&self) -> usize {
        head_of(self.format)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Decoded<'a> {
    Record {
        header: Header,
        key: &'a [u8],
        payload: &'a [u8],
        next: usize,
    },
    /// Not a valid record of this generation at this offset.
    Invalid,
    /// The buffer ends inside the record.
    Short,
}

/// Bytes a record occupies on disk, padding included.
pub fn encoded_len(key_len: usize, payload_len: usize) -> usize {
    (HEADER + key_len + payload_len).next_multiple_of(8)
}

/// Appends one framed record to `buf`.
pub fn encode(
    buf: &mut Vec<u8>,
    generation: u64,
    group_start: u64,
    lsn: u64,
    meta: &Meta,
    payload: &[u8],
) {
    encode_as(buf, FORMAT, (generation, group_start, lsn), meta, payload);
}

/// `encode` in format 1, as a log of a version before format 2 wrote it (tests of reading it).
#[cfg(any(test, kani))]
pub fn encode_v1(
    buf: &mut Vec<u8>,
    generation: u64,
    group_start: u64,
    lsn: u64,
    meta: &Meta,
    payload: &[u8],
) {
    encode_as(buf, 1, (generation, group_start, lsn), meta, payload);
}

/// `encode` in `format` (1, 2 or 3), as the release of that format wrote it: a tag of a format
/// before 3 is its low 32 bits (tests of reading old logs).
#[cfg(any(test, kani))]
pub fn encode_in(
    format: u8,
    buf: &mut Vec<u8>,
    (generation, group_start, lsn): (u64, u64, u64),
    meta: &Meta,
    payload: &[u8],
) {
    encode_as(buf, format, (generation, group_start, lsn), meta, payload);
}

/// The bounds asserted are internal: `Log::append_with` refuses an oversized key or record first.
fn encode_as(
    buf: &mut Vec<u8>,
    format: u8,
    (generation, group_start, lsn): (u64, u64, u64),
    meta: &Meta,
    payload: &[u8],
) {
    let head = head_of(format);
    let len = head + meta.key.len() + payload.len();
    assert!(meta.key.len() <= MAX_KEY, "record key over {MAX_KEY}");
    assert!(len <= MAX_RECORD, "record len {len} > {MAX_RECORD}");
    let start = buf.len();
    let magic = match format {
        1 => MAGIC_V1,
        2 => MAGIC_V2,
        _ => MAGIC,
    };
    buf.extend_from_slice(&magic.to_le_bytes());
    buf.extend_from_slice(&(len as u32).to_le_bytes());
    buf.extend_from_slice(&[0; 4]); // crc, filled below
    buf.extend_from_slice(&(meta.key.len() as u16).to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes());
    for v in [generation, group_start, lsn, meta.first_seq] {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    buf.extend_from_slice(&meta.count.to_le_bytes());
    match format {
        3 => buf.extend_from_slice(&meta.tag.to_le_bytes()),
        _ => buf.extend_from_slice(&(meta.tag as u32).to_le_bytes()),
    }
    buf.extend_from_slice(&meta.time_ms.to_le_bytes());
    if format > 1 {
        buf.extend_from_slice(&meta.accept_ms.to_le_bytes());
    }
    buf.extend_from_slice(&meta.key);
    buf.extend_from_slice(payload);
    let crc = sum(format, &buf[start..start + len]);
    buf[start + 8..start + 12].copy_from_slice(&crc.to_le_bytes());
    buf.resize(start + len.next_multiple_of(8), 0);
}

/// A record's checksum in `format`: format 3's is seeded by its magic (xored in), which is a
/// bit from format 2's ("PCR3", "PCR2"), so one flip of it is damage, not a record of format 2.
/// (One CRC pass: a second over the 4 bytes of the magic cost 150 instructions a record, the
/// bench gate's `decode_group`.)
fn sum(format: u8, b: &[u8]) -> u32 {
    match format {
        3 => crc32c::crc32c(&b[12..]) ^ MAGIC,
        _ => crc32c::crc32c(&b[12..]),
    }
}

fn u16_at(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes(b[o..o + 2].try_into().unwrap())
}
fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}
fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}

/// Validates and decodes the record at `buf[off..]`.
pub fn decode(buf: &[u8], off: usize, generation: u64) -> Decoded<'_> {
    if buf.len() < off + HEADER_V1 {
        return Decoded::Short;
    }
    let b = &buf[off..];
    let format = match u32_at(b, 0) {
        MAGIC => 3,
        MAGIC_V2 => 2,
        MAGIC_V1 => 1,
        _ => return Decoded::Invalid,
    };
    let head = head_of(format);
    if b.len() < head {
        return Decoded::Short;
    }
    let len = u32_at(b, 4) as usize;
    let key_len = u16_at(b, 12) as usize;
    if len < head + key_len || len > MAX_RECORD || key_len > MAX_KEY || u16_at(b, 14) != 0 {
        return Decoded::Invalid;
    }
    if u64_at(b, 16) != generation {
        return Decoded::Invalid;
    }
    if b.len() < len {
        return Decoded::Short;
    }
    if sum(format, &b[..len]) != u32_at(b, 8) {
        return Decoded::Invalid;
    }
    let header = Header {
        len: len as u32,
        key_len: key_len as u16,
        generation,
        group_start: u64_at(b, 24),
        lsn: u64_at(b, 32),
        first_seq: u64_at(b, 40),
        count: u32_at(b, 48),
        tag: match format {
            3 => u64_at(b, 52),
            _ => u32_at(b, 52) as u64,
        },
        time_ms: u64_at(b, if format == 3 { 60 } else { 56 }),
        accept_ms: match format {
            1 => u64_at(b, 56),
            2 => u64_at(b, 64),
            _ => u64_at(b, 68),
        },
        format,
    };
    Decoded::Record {
        header,
        key: &b[head..head + key_len],
        payload: &b[head + key_len..len],
        next: off + (len.next_multiple_of(8)),
    }
}

#[cfg(test)]
mod props_torn {
    use super::*;
    use proptest::prelude::*;

    /// Why: the smallest record, of no key and no payload, is its header alone: at the very
    /// end of what was read it is whole, not torn (recovery would drop it), in either format.
    #[test]
    fn a_record_of_its_header_alone_reads_at_the_end_of_the_bytes() {
        for format in 1..=FORMAT {
            let mut b = vec![];
            encode_as(&mut b, format, (3, 0, 0), &Meta::default(), &[]);
            assert_eq!(
                b.len().next_multiple_of(8),
                head_of(format).next_multiple_of(8)
            );
            b.truncate(head_of(format));
            assert!(
                matches!(decode(&b, 0, 3), Decoded::Record { .. }),
                "{format}"
            );
        }
    }

    proptest! {
        /// Why: recovery truncates a torn final group and fails closed on damage. A record of
        /// either format cut anywhere short of its header and the rest of it is `Short`, a torn
        /// write, never `Invalid`, nor read: format 2's header is 8 bytes longer than format
        /// 1's, and a cut between the two is as torn as any other. Whole, to its last byte, it
        /// reads, the smallest a header alone.
        #[test]
        fn a_record_cut_short_of_its_end_is_short(
            format in 1..=FORMAT,
            key in prop::collection::vec(any::<u8>(), 0..2),
            payload in prop::collection::vec(any::<u8>(), 0..40),
            cut in 0usize..200,
        ) {
            // (a record of no key and no payload is its header alone, and reads whole)
            let mut b = vec![];
            encode_as(&mut b, format, (3, 0, 0), &Meta { key: key.clone(), ..Default::default() }, &payload);
            let len = head_of(format) + key.len() + payload.len();
            b.truncate(len);
            let cut = cut % len;
            prop_assert_eq!(decode(&b[..cut], 0, 3), Decoded::Short, "{} of {}", cut, len);
            let whole = matches!(decode(&b, 0, 3), Decoded::Record { payload: p, .. } if p == &payload[..]);
            prop_assert!(whole);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta() -> Meta {
        Meta {
            key: b"stream/writer/1".to_vec(),
            first_seq: 40,
            count: 3,
            tag: 0xdead_beef,
            time_ms: 1_700_000_000_000,
            accept_ms: 1_699_999_999_000,
        }
    }

    #[test]
    fn roundtrip_and_padding() {
        let mut buf = vec![0xAA; 5]; // records can start anywhere in a buffer
        encode(&mut buf, 7, 4096, 99, &meta(), b"hello");
        assert_eq!(buf.len() - 5, encoded_len(15, 5));
        assert_eq!((buf.len() - 5) % 8, 0);
        match decode(&buf, 5, 7) {
            Decoded::Record {
                header,
                key,
                payload,
                next,
            } => {
                assert_eq!(
                    (
                        header.lsn,
                        header.group_start,
                        header.first_seq,
                        header.count
                    ),
                    (99, 4096, 40, 3)
                );
                assert_eq!(
                    (header.tag, header.time_ms),
                    (0xdead_beef, 1_700_000_000_000)
                );
                assert_eq!(key, b"stream/writer/1");
                assert_eq!(payload, b"hello");
                assert_eq!(next, buf.len());
            }
            d => panic!("{d:?}"),
        }
    }

    /// Why: a record carries the time its batch was accepted, which travels with the
    /// batch to every node (a reader's dedup window goes by it), beside the time this log took
    /// it (retention's). A record of a segment of format 1, before the accept time, still
    /// reads: its accept time is its append time.
    #[test]
    fn a_record_carries_its_accept_time_and_one_of_format_1_still_reads() {
        let m = Meta {
            accept_ms: 1_600_000_000_000,
            ..meta()
        };
        let mut buf = vec![];
        encode(&mut buf, 7, 0, 1, &m, b"hello");
        let Decoded::Record {
            header, payload, ..
        } = decode(&buf, 0, 7)
        else {
            panic!("an encoded record decodes");
        };
        assert_eq!((header.time_ms, header.accept_ms), (m.time_ms, m.accept_ms));
        assert_eq!((header.head(), payload), (HEADER, &b"hello"[..]));
        let mut old = vec![];
        encode_v1(&mut old, 7, 0, 1, &m, b"hello");
        let Decoded::Record {
            header,
            key,
            payload,
            next,
        } = decode(&old, 0, 7)
        else {
            panic!("a record of format 1 decodes");
        };
        assert_eq!((header.time_ms, header.accept_ms), (m.time_ms, m.time_ms));
        assert_eq!(
            (header.head(), key, payload),
            (HEADER_V1, &m.key[..], &b"hello"[..])
        );
        assert_eq!(next, old.len());
    }

    /// Why: a record's tag is its batch's identity, which a retry is matched by after
    /// a restart (the store's index is rebuilt from the records), and it is 64 bits: a tag of
    /// 32 would name two batches of one CRC as one. A record of format 2, written before, still
    /// reads with its 32-bit tag as it was (the Identity model's `legacy`).
    #[test]
    fn a_record_carries_a_64_bit_tag_and_one_of_format_2_still_reads() {
        let m = Meta {
            tag: 0x1234_5678_9abc_def0,
            ..meta()
        };
        let mut buf = vec![];
        encode(&mut buf, 7, 0, 1, &m, b"hello");
        let Decoded::Record {
            header,
            key,
            payload,
            ..
        } = decode(&buf, 0, 7)
        else {
            panic!("an encoded record decodes");
        };
        assert_eq!(
            (header.format, header.tag, key, payload),
            (3, m.tag, &m.key[..], &b"hello"[..])
        );
        assert_eq!((header.time_ms, header.accept_ms), (m.time_ms, m.accept_ms));
        // (the magic seeds the CRC and masks none of its bits: across records, each bit of the
        // stored checksum is 0 in one and 1 in another)
        let (mut ones, mut zeros) = (0u32, 0u32);
        for i in 0..64u8 {
            let mut r = vec![];
            encode(&mut r, 7, 0, 1, &m, &[i; 9]);
            let crc = u32::from_le_bytes(r[8..12].try_into().unwrap());
            (ones, zeros) = (ones | crc, zeros | !crc);
        }
        assert_eq!(
            (ones, zeros),
            (u32::MAX, u32::MAX),
            "a bit of the checksum is fixed"
        );
        // (its magic flipped to format 2's is damage, not a record of format 2)
        let mut flipped = buf.clone();
        flipped[..4].copy_from_slice(b"PCR2");
        assert_eq!(decode(&flipped, 0, 7), Decoded::Invalid);
        let mut old = vec![];
        encode_in(2, &mut old, (7, 0, 1), &meta(), b"hello");
        let Decoded::Record {
            header,
            key,
            payload,
            next,
        } = decode(&old, 0, 7)
        else {
            panic!("a record of format 2 decodes");
        };
        assert_eq!(
            (header.format, header.tag, header.head()),
            (2, 0xdead_beef, HEADER_V2)
        );
        assert_eq!(
            (header.time_ms, header.accept_ms),
            (meta().time_ms, meta().accept_ms)
        );
        assert_eq!(
            (key, payload, next),
            (&meta().key[..], &b"hello"[..], old.len())
        );
    }

    #[test]
    fn every_covered_byte_is_checked() {
        let mut buf = vec![];
        encode(&mut buf, 7, 0, 1, &meta(), b"payload bytes");
        let len = HEADER + 15 + 13;
        for i in 0..len {
            let mut v = buf.clone();
            v[i] ^= 0x01;
            // a corrupted length can also read as Short; what matters is it never decodes
            assert!(
                !matches!(decode(&v, 0, 7), Decoded::Record { .. }),
                "flip at byte {i} accepted"
            );
        }
    }

    #[test]
    fn stale_generation_and_zeroes_are_invalid() {
        let mut buf = vec![];
        encode(&mut buf, 7, 0, 1, &meta(), b"x");
        assert_eq!(decode(&buf, 0, 8), Decoded::Invalid);
        assert_eq!(decode(&[0u8; 200], 0, 7), Decoded::Invalid);
        assert_eq!(decode(&[0u8; 10], 0, 7), Decoded::Short);
    }

    /// Re-encodes a record's header field and its checksum, so only the field is wrong.
    fn with_field(mut buf: Vec<u8>, off: usize, bytes: &[u8]) -> Vec<u8> {
        buf[off..off + bytes.len()].copy_from_slice(bytes);
        let len = u32::from_le_bytes(buf[4..8].try_into().unwrap()) as usize;
        let end = len.min(buf.len());
        let crc = sum(FORMAT, &buf[..end]);
        buf[8..12].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    #[test]
    fn structurally_invalid_records_are_refused_even_with_a_valid_checksum() {
        let mut buf = vec![];
        encode(&mut buf, 7, 0, 1, &meta(), b"payload");
        assert!(matches!(decode(&buf, 0, 7), Decoded::Record { .. }));
        let flags = with_field(buf.clone(), 14, &1u16.to_le_bytes());
        assert_eq!(decode(&flags, 0, 7), Decoded::Invalid, "flags must be zero");
        let key = with_field(buf.clone(), 12, &((MAX_KEY + 1) as u16).to_le_bytes());
        assert_eq!(decode(&key, 0, 7), Decoded::Invalid, "key too long");
        let small = with_field(buf.clone(), 4, &((HEADER + 15 - 1) as u32).to_le_bytes());
        assert_eq!(
            decode(&small, 0, 7),
            Decoded::Invalid,
            "length shorter than header + key"
        );
        let huge = with_field(buf.clone(), 4, &((MAX_RECORD + 1) as u32).to_le_bytes());
        assert_eq!(
            decode(&huge, 0, 7),
            Decoded::Invalid,
            "length beyond the maximum"
        );
    }

    #[test]
    fn a_record_of_header_only_decodes_at_the_end_of_a_buffer() {
        let mut buf = vec![];
        encode(&mut buf, 7, 0, 1, &Meta::default(), b"");
        let padded = HEADER.next_multiple_of(8);
        assert_eq!(buf.len(), padded);
        assert!(matches!(
            decode(&buf, 0, 7),
            Decoded::Record { next, .. } if next == padded
        ));
        let key_only = Meta {
            key: vec![b'k'; MAX_KEY],
            ..Meta::default()
        };
        let mut buf = vec![];
        encode(&mut buf, 7, 0, 1, &key_only, b"");
        assert!(
            matches!(decode(&buf, 0, 7), Decoded::Record { .. }),
            "a key of exactly MAX_KEY bytes"
        );
    }

    #[test]
    fn truncated_record_is_short() {
        let mut buf = vec![];
        encode(&mut buf, 7, 0, 1, &meta(), &[1u8; 100]);
        assert_eq!(decode(&buf[..HEADER + 20], 0, 7), Decoded::Short);
        assert_eq!(decode(&buf[..10], 0, 7), Decoded::Short);
    }
}

/// Bounded proofs (Kani). `decode` sees every byte pattern of a buffer a little larger than a
/// header, at every offset, with CRC-32C stubbed: unconstrained (any record may check) or a
/// deterministic fold (so an encoded record checks).
#[cfg(kani)]
mod proofs {
    use super::*;

    fn crc_any(_b: &[u8]) -> u32 {
        kani::any()
    }
    fn crc_zero(_b: &[u8]) -> u32 {
        0
    }

    /// Never panics; an accepted record lies inside the buffer, its key and payload exactly
    /// fill its length, and it carries the generation asked for.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_any)]
    #[kani::unwind(92)]
    fn decode_is_total_and_bounded() {
        let buf: [u8; HEADER + 8] = kani::any();
        let off: usize = kani::any();
        kani::assume(off <= 9);
        let generation = kani::any();
        if let Decoded::Record {
            header,
            key,
            payload,
            next,
        } = decode(&buf, off, generation)
        {
            let len = header.len as usize;
            assert!(off + len <= buf.len());
            assert_eq!(header.head() + key.len() + payload.len(), len);
            assert!(header.format != 1 || header.accept_ms == header.time_ms);
            assert!(header.format == 3 || header.tag <= u32::MAX as u64);
            assert_eq!(key.len(), header.key_len as usize);
            assert_eq!(header.generation, generation);
            assert!(next >= off + len && next < off + len + 8 && next % 8 == off % 8);
        }
    }

    /// What `encode` writes, `decode` returns field for field, padded to 8 bytes; under any
    /// other generation it is not a record. Fixed sizes (symbolic sizes blow up the solver):
    /// a key and a payload that need padding.
    fn roundtrip<const K: usize, const P: usize>(format: u8) {
        let key: [u8; K] = kani::any();
        let payload: [u8; P] = kani::any();
        let meta = Meta {
            key: key.to_vec(),
            first_seq: kani::any(),
            count: kani::any(),
            tag: match format {
                3 => kani::any(),
                _ => kani::any::<u32>() as u64,
            },
            time_ms: kani::any(),
            accept_ms: kani::any(),
        };
        let (generation, group_start, lsn) = (kani::any(), kani::any(), kani::any());
        let mut buf = vec![];
        encode_in(
            format,
            &mut buf,
            (generation, group_start, lsn),
            &meta,
            &payload,
        );
        if format == FORMAT {
            assert_eq!(buf.len(), encoded_len(K, P));
        }
        match decode(&buf, 0, generation) {
            Decoded::Record {
                header,
                key: k,
                payload: p,
                next,
            } => {
                assert_eq!(next, buf.len());
                assert_eq!(k, &key[..]);
                assert_eq!(p, &payload[..]);
                assert_eq!(
                    (header.group_start, header.lsn, header.first_seq),
                    (group_start, lsn, meta.first_seq)
                );
                let accept = if format == 1 {
                    meta.time_ms
                } else {
                    meta.accept_ms
                };
                assert_eq!(
                    (header.count, header.tag, header.time_ms, header.accept_ms),
                    (meta.count, meta.tag, meta.time_ms, accept)
                );
                assert_eq!(header.format, format);
            }
            _ => panic!("an encoded record must decode"),
        }
        let other: u64 = kani::any();
        kani::assume(other != generation);
        assert_eq!(decode(&buf, 0, other), Decoded::Invalid);
    }

    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_zero)]
    #[kani::unwind(96)]
    fn padded_record_roundtrips() {
        roundtrip::<2, 3>(FORMAT);
    }

    /// A record of format 2, as a version before format 3 wrote it, still reads: its
    /// 32-bit tag as it was.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_zero)]
    #[kani::unwind(96)]
    fn padded_record_of_format_2_roundtrips() {
        roundtrip::<2, 3>(2);
    }

    /// A record of format 1, as a version before format 2 wrote it, still reads: its
    /// accept time its append time.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_zero)]
    #[kani::unwind(96)]
    fn padded_record_of_format_1_roundtrips() {
        roundtrip::<2, 3>(1);
    }
}

/// The record formats in the golden corpus (clients/fixtures/record.json): each reads as it did,
/// and today's encoder writes the bytes pinned under its format's name.
#[cfg(test)]
mod props_fixtures {
    use super::*;
    include!("../../../clients/fixtures/corpus.rs");

    const FILE: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../clients/fixtures/record.json"
    );

    /// Each entry's pin (`digest`): an entry is never changed or removed.
    const PINS: &[(&str, &str)] = &[
        ("PCR1", "83117fa9d787d820"),
        ("PCR2", "5cb2a0ee1d2e178b"),
        ("PCR3", "a05fd34c90360965"),
    ];
    /// The generation of every record of the file.
    const GENERATION: u64 = 7;

    fn read(b: &[u8]) -> Value {
        match decode(b, 0, GENERATION) {
            Decoded::Record {
                header: h,
                key,
                payload,
                next,
            } => json!({
                "format": h.format, "len": h.len, "generation": h.generation,
                "group_start": h.group_start, "lsn": h.lsn, "first_seq": h.first_seq,
                "count": h.count, "tag": h.tag, "time_ms": h.time_ms,
                "accept_ms": h.accept_ms, "key": hex(key), "payload": hex(payload), "next": next,
            }),
            other => json!({ "refused": format!("{other:?}") }),
        }
    }

    #[test]
    fn every_record_format_reads_as_it_did_and_today_s_writes_its_pinned_bytes() {
        let meta = Meta {
            key: b"k1".to_vec(),
            first_seq: 42,
            count: 3,
            tag: 0x0123_4567_89ab_cdef,
            time_ms: 1_700_000_000_123,
            accept_ms: 1_700_000_000_456,
        };
        let made: Vec<_> = (1..=FORMAT)
            .map(|f| {
                let mut b = vec![];
                encode_in(f, &mut b, (GENERATION, 0, 9), &meta, b"hello");
                (String::from_utf8(b[..4].to_vec()).unwrap(), b, true)
            })
            .collect();
        check(FILE, PINS, &made, read, |_, _| false);
        // (a record of another segment's generation is no record of this one)
        let mut b = vec![];
        encode(&mut b, GENERATION + 1, 0, 9, &meta, b"hello");
        assert_eq!(read(&b), json!({ "refused": "Invalid" }));
    }
}
