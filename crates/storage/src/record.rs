//! On-disk record framing. Format 2 (`MAGIC`, what is written); format 1 (`MAGIC_V1`) is the
//! same without `accept_ms`, its accept time read as its `time_ms`.
//!
//! ```text
//! offset size field
//!  0     4   magic "PCR2" ("PCR1": format 1)
//!  4     4   len: header + key + payload (excluding padding)
//!  8     4   crc32c over bytes [12, len)
//! 12     2   key_len
//! 14     2   flags (0)
//! 16     8   generation   (of the segment file; rejects stale records in recycled files)
//! 24     8   group_start  (segment offset of the first record of this write group)
//! 32     8   lsn
//! 40     8   first_seq    (caller metadata, indexed)
//! 48     4   count        (caller metadata, indexed)
//! 52     4   tag          (caller metadata, indexed; icecore stores the batch checksum)
//! 56     8   time_ms      (append time, for retention by age)
//! 64     8   accept_ms    (when the batch was accepted, carried with it to every node: an earlier change)
//! 72     -   key, payload, zero padding to an 8-byte boundary (format 1: from 64)
//! ```

pub const HEADER: usize = 72;
pub const HEADER_V1: usize = 64;
pub const MAGIC: u32 = u32::from_le_bytes(*b"PCR2");
pub const MAGIC_V1: u32 = u32::from_le_bytes(*b"PCR1");
pub const MAX_KEY: usize = 4096;
pub const MAX_RECORD: usize = 16 << 20;

/// Caller metadata stored with each record and kept in the segment index.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Meta {
    pub key: Vec<u8>,
    pub first_seq: u64,
    pub count: u32,
    pub tag: u32,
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
    pub tag: u32,
    pub time_ms: u64,
    pub accept_ms: u64,
    /// Format 1 (`HEADER_V1` bytes before the key).
    pub v1: bool,
}

impl Header {
    /// The bytes before its key: `HEADER`, or `HEADER_V1` for format 1.
    pub fn head(&self) -> usize {
        if self.v1 { HEADER_V1 } else { HEADER }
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
    encode_as(buf, false, (generation, group_start, lsn), meta, payload);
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
    encode_as(buf, true, (generation, group_start, lsn), meta, payload);
}

fn encode_as(
    buf: &mut Vec<u8>,
    v1: bool,
    (generation, group_start, lsn): (u64, u64, u64),
    meta: &Meta,
    payload: &[u8],
) {
    let head = if v1 { HEADER_V1 } else { HEADER };
    let len = head + meta.key.len() + payload.len();
    let start = buf.len();
    buf.extend_from_slice(&if v1 { MAGIC_V1 } else { MAGIC }.to_le_bytes());
    buf.extend_from_slice(&(len as u32).to_le_bytes());
    buf.extend_from_slice(&[0; 4]); // crc, filled below
    buf.extend_from_slice(&(meta.key.len() as u16).to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes());
    for v in [generation, group_start, lsn, meta.first_seq] {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    buf.extend_from_slice(&meta.count.to_le_bytes());
    buf.extend_from_slice(&meta.tag.to_le_bytes());
    buf.extend_from_slice(&meta.time_ms.to_le_bytes());
    if !v1 {
        buf.extend_from_slice(&meta.accept_ms.to_le_bytes());
    }
    buf.extend_from_slice(&meta.key);
    buf.extend_from_slice(payload);
    let crc = crc32c::crc32c(&buf[start + 12..start + len]);
    buf[start + 8..start + 12].copy_from_slice(&crc.to_le_bytes());
    buf.resize(start + len.next_multiple_of(8), 0);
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
    let v1 = match u32_at(b, 0) {
        MAGIC => false,
        MAGIC_V1 => true,
        _ => return Decoded::Invalid,
    };
    let head = if v1 { HEADER_V1 } else { HEADER };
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
    if crc32c::crc32c(&b[12..len]) != u32_at(b, 8) {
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
        tag: u32_at(b, 52),
        time_ms: u64_at(b, 56),
        accept_ms: if v1 { u64_at(b, 56) } else { u64_at(b, 64) },
        v1,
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
        for v1 in [true, false] {
            let mut b = vec![];
            encode_as(&mut b, v1, (3, 0, 0), &Meta::default(), &[]);
            assert_eq!(b.len(), if v1 { HEADER_V1 } else { HEADER });
            assert!(matches!(decode(&b, 0, 3), Decoded::Record { .. }), "{v1}");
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
            v1 in any::<bool>(),
            key in prop::collection::vec(any::<u8>(), 0..2),
            payload in prop::collection::vec(any::<u8>(), 0..40),
            cut in 0usize..200,
        ) {
            // (a record of no key and no payload is its header alone, and reads whole)
            let mut b = vec![];
            encode_as(&mut b, v1, (3, 0, 0), &Meta { key: key.clone(), ..Default::default() }, &payload);
            let len = if v1 { HEADER_V1 } else { HEADER } + key.len() + payload.len();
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
        let crc = crc32c::crc32c(&buf[12..end]);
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
        assert_eq!(buf.len(), HEADER);
        assert!(matches!(
            decode(&buf, 0, 7),
            Decoded::Record { next: HEADER, .. }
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
    #[kani::unwind(84)]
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
            assert!(!header.v1 || header.accept_ms == header.time_ms);
            assert_eq!(key.len(), header.key_len as usize);
            assert_eq!(header.generation, generation);
            assert!(next >= off + len && next < off + len + 8 && next % 8 == off % 8);
        }
    }

    /// What `encode` writes, `decode` returns field for field, padded to 8 bytes; under any
    /// other generation it is not a record. Fixed sizes (symbolic sizes blow up the solver):
    /// a key and a payload that need padding.
    fn roundtrip<const K: usize, const P: usize>(v1: bool) {
        let key: [u8; K] = kani::any();
        let payload: [u8; P] = kani::any();
        let meta = Meta {
            key: key.to_vec(),
            first_seq: kani::any(),
            count: kani::any(),
            tag: kani::any(),
            time_ms: kani::any(),
            accept_ms: kani::any(),
        };
        let (generation, group_start, lsn) = (kani::any(), kani::any(), kani::any());
        let mut buf = vec![];
        if v1 {
            encode_v1(&mut buf, generation, group_start, lsn, &meta, &payload);
        } else {
            encode(&mut buf, generation, group_start, lsn, &meta, &payload);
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
                let accept = if v1 { meta.time_ms } else { meta.accept_ms };
                assert_eq!(
                    (header.count, header.tag, header.time_ms, header.accept_ms),
                    (meta.count, meta.tag, meta.time_ms, accept)
                );
                assert_eq!(header.v1, v1);
            }
            _ => panic!("an encoded record must decode"),
        }
        let other: u64 = kani::any();
        kani::assume(other != generation);
        assert_eq!(decode(&buf, 0, other), Decoded::Invalid);
    }

    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_zero)]
    #[kani::unwind(88)]
    fn padded_record_roundtrips() {
        roundtrip::<2, 3>(false);
    }

    /// A record of format 1, as a version before format 2 wrote it, still reads: its
    /// accept time its append time.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_zero)]
    #[kani::unwind(88)]
    fn padded_record_of_format_1_roundtrips() {
        roundtrip::<2, 3>(true);
    }
}
