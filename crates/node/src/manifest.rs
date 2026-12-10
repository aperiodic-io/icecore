//! Canonical `PCAM` v1 (per-node archive manifest) and `PCAK` v1 (scope checkpoint) codecs
//! (the design notes §5.1, `crates/models/src/manifest_chain.rs`).
//!
//! Both reuse `obj::seal` / `obj::unseal` (magic, version, CRC-32C) followed by a domain-separated
//! SHA-256 digest and optional signature / RFC 3161 TSA blocks:
//! - `PCAM` v1: `seal(b"PCAM", 1, body) || SHA-256(b"pcam-v1" || sealed) || sig_opt`
//! - `PCAK` v1: `seal(b"PCAK", 1, body) || SHA-256(b"pcak-v1" || sealed) || sig_opt || tsa_opt`
//!
//! All integers are little-endian. Strings are `u16` length + non-empty UTF-8. Counts are `u32`.
//! Enforces canonical invariants (`seq == 0 => prev_hash == [0; 32]`, `PCAK::heads` strictly
//! ascending by `node_id`, no trailing bytes, total size <= `MAX_MANIFEST`).

use crate::obj;
use anyhow::{Context, Result, bail, ensure};
use ring::digest;

pub const PCAM_MAGIC: &[u8; 4] = b"PCAM";
pub const PCAK_MAGIC: &[u8; 4] = b"PCAK";
pub const VERSION: u8 = 1;
pub const MAX_MANIFEST: usize = 16 << 20;

const PCAM_DOMAIN: &[u8] = b"pcam-v1";
const PCAK_DOMAIN: &[u8] = b"pcak-v1";

pub const ALG_ED25519: u8 = 1;
pub const ALG_KMS_ECDSA_SHA256: u8 = 2;

/// Minimum encoded bytes per entry (bounds loop counts before allocation / Kani unwinding).
const MIN_ADDED_BYTES: usize = 2 + 1 + 32 + 32;
const MIN_RETIRED_BYTES: usize = 4 + 2 + 1 + 32 + 2 + 1 + 32;
const HEAD_BYTES: usize = 4 + 8 + 32;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AddedPack {
    pub name: String,
    pub pack_sha256: [u8; 32],
    pub index_sha256: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetiredPack {
    pub writer_node_id: u32,
    pub old_name: String,
    pub old_sha256: [u8; 32],
    pub new_name: String,
    pub new_sha256: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SigBlock {
    pub key_id: String,
    pub alg: u8,
    pub sig: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub node_id: u32,
    pub seq: u64,
    pub prev_hash: [u8; 32],
    pub created_ms: u64,
    pub added: Vec<AddedPack>,
    pub retired: Vec<RetiredPack>,
    pub sig: Option<SigBlock>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainHead {
    pub node_id: u32,
    pub manifest_seq: u64,
    pub manifest_sha256: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub seq: u64,
    pub prev_hash: [u8; 32],
    pub created_ms: u64,
    pub heads: Vec<ChainHead>,
    pub sig: Option<SigBlock>,
    pub tsa: Option<Vec<u8>>,
}

fn domain_sha256(domain: &[u8], sealed: &[u8]) -> [u8; 32] {
    let mut ctx = digest::Context::new(&digest::SHA256);
    ctx.update(domain);
    ctx.update(sealed);
    ctx.finish().as_ref().try_into().expect("SHA-256 is 32 B")
}

fn put_str(out: &mut Vec<u8>, s: &str) -> Result<()> {
    ensure!(!s.is_empty(), "empty name");
    let len = u16::try_from(s.len()).context("name exceeds u16::MAX")?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn put_sig(out: &mut Vec<u8>, sig: Option<&SigBlock>) -> Result<()> {
    match sig {
        None => out.push(0),
        Some(s) => {
            ensure!(
                matches!(s.alg, ALG_ED25519 | ALG_KMS_ECDSA_SHA256),
                "unknown signature algorithm {}",
                s.alg
            );
            ensure!(!s.sig.is_empty(), "empty signature");
            let slen = u16::try_from(s.sig.len()).context("signature exceeds u16::MAX")?;
            out.push(1);
            put_str(out, &s.key_id)?;
            out.push(s.alg);
            out.extend_from_slice(&slen.to_le_bytes());
            out.extend_from_slice(&s.sig);
        }
    }
    Ok(())
}

fn take_opt<'a>(c: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (a, rest) = c.split_at_checked(n)?;
    *c = rest;
    Some(a)
}

fn take_u8_opt(c: &mut &[u8]) -> Option<u8> {
    Some(take_opt(c, 1)?[0])
}

fn take_u16_opt(c: &mut &[u8]) -> Option<u16> {
    Some(u16::from_le_bytes(take_opt(c, 2)?.try_into().ok()?))
}

fn take_u32_opt(c: &mut &[u8]) -> Option<u32> {
    Some(u32::from_le_bytes(take_opt(c, 4)?.try_into().ok()?))
}

fn take_u64_opt(c: &mut &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(take_opt(c, 8)?.try_into().ok()?))
}

fn take_hash_opt(c: &mut &[u8]) -> Option<[u8; 32]> {
    take_opt(c, 32)?.try_into().ok()
}

#[cfg(not(kani))]
fn check_utf8(b: &[u8]) -> bool {
    std::str::from_utf8(b).is_ok()
}

/// Under Kani, `core::str::from_utf8`'s word-aligned SWAR loop explodes CBMC; treating UTF-8
/// validity as non-deterministic (matching `owned.rs`'s `crc` stub) proves all structural bounds
/// and panic-freedom in seconds while `props_manifest` tests UTF-8 rejection.
#[cfg(kani)]
fn check_utf8(_b: &[u8]) -> bool {
    kani::any()
}

fn skip_str_opt(c: &mut &[u8]) -> Option<()> {
    let len = take_u16_opt(c)? as usize;
    if len == 0 {
        return None;
    }
    check_utf8(take_opt(c, len)?).then_some(())
}

fn take_str_opt<'a>(c: &mut &'a [u8]) -> Option<&'a str> {
    let len = take_u16_opt(c)? as usize;
    std::str::from_utf8(take_opt(c, len)?).ok()
}

fn walk_sig(c: &mut &[u8]) -> Option<()> {
    match take_u8_opt(c)? {
        0 => Some(()),
        1 => {
            skip_str_opt(c)?;
            let alg = take_u8_opt(c)?;
            if !matches!(alg, ALG_ED25519 | ALG_KMS_ECDSA_SHA256) {
                return None;
            }
            let slen = take_u16_opt(c)? as usize;
            if slen == 0 {
                return None;
            }
            take_opt(c, slen)?;
            Some(())
        }
        _ => None,
    }
}

fn walk_tsa(c: &mut &[u8]) -> Option<()> {
    match take_u8_opt(c)? {
        0 => Some(()),
        1 => {
            let tlen = take_u32_opt(c)? as usize;
            if tlen == 0 {
                return None;
            }
            take_opt(c, tlen)?;
            Some(())
        }
        _ => None,
    }
}

/// Loop-free 32-byte zero check (avoids `memcmp` loops in Kani CBMC).
fn is_zero_hash(h: &[u8; 32]) -> bool {
    let a = u64::from_le_bytes([h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]]);
    let b = u64::from_le_bytes([h[8], h[9], h[10], h[11], h[12], h[13], h[14], h[15]]);
    let c = u64::from_le_bytes([h[16], h[17], h[18], h[19], h[20], h[21], h[22], h[23]]);
    let d = u64::from_le_bytes([h[24], h[25], h[26], h[27], h[28], h[29], h[30], h[31]]);
    (a | b | c | d) == 0
}

fn magic_eq(got: &[u8], want: &[u8; 4]) -> bool {
    got.len() == 4
        && got[0] == want[0]
        && got[1] == want[1]
        && got[2] == want[2]
        && got[3] == want[3]
}

/// Pure structural validator for `PCAM` v1 bytes (allocation-free and FFI-free; Kani-proved).
/// Returns the exact length of the `obj::seal` envelope if well-formed with zero trailing bytes.
pub fn walk_pcam(bytes: &[u8]) -> Option<usize> {
    if bytes.len() > MAX_MANIFEST {
        return None;
    }
    let mut c = bytes;
    if !magic_eq(take_opt(&mut c, 4)?, PCAM_MAGIC) || take_u8_opt(&mut c)? != VERSION {
        return None;
    }
    let _node_id = take_u32_opt(&mut c)?;
    let seq = take_u64_opt(&mut c)?;
    let prev = take_hash_opt(&mut c)?;
    if seq == 0 && !is_zero_hash(&prev) {
        return None;
    }
    let _created_ms = take_u64_opt(&mut c)?;
    let n_added = take_u32_opt(&mut c)? as usize;
    if n_added > c.len() / MIN_ADDED_BYTES {
        return None;
    }
    for _ in 0..n_added {
        skip_str_opt(&mut c)?;
        take_opt(&mut c, 64)?;
    }
    let n_retired = take_u32_opt(&mut c)? as usize;
    if n_retired > c.len() / MIN_RETIRED_BYTES {
        return None;
    }
    for _ in 0..n_retired {
        take_opt(&mut c, 4)?;
        skip_str_opt(&mut c)?;
        take_opt(&mut c, 32)?;
        skip_str_opt(&mut c)?;
        take_opt(&mut c, 32)?;
    }
    // 4-byte CRC-32C ends the sealed envelope.
    take_opt(&mut c, 4)?;
    let sealed_len = bytes.len() - c.len();
    // 32-byte trailing digest + optional signature.
    take_opt(&mut c, 32)?;
    walk_sig(&mut c)?;
    c.is_empty().then_some(sealed_len)
}

/// Pure structural validator for `PCAK` v1 bytes (allocation-free and FFI-free; Kani-proved).
/// Returns the exact length of the `obj::seal` envelope if well-formed with zero trailing bytes.
pub fn walk_pcak(bytes: &[u8]) -> Option<usize> {
    if bytes.len() > MAX_MANIFEST {
        return None;
    }
    let mut c = bytes;
    if !magic_eq(take_opt(&mut c, 4)?, PCAK_MAGIC) || take_u8_opt(&mut c)? != VERSION {
        return None;
    }
    let seq = take_u64_opt(&mut c)?;
    let prev = take_hash_opt(&mut c)?;
    if seq == 0 && !is_zero_hash(&prev) {
        return None;
    }
    let _created_ms = take_u64_opt(&mut c)?;
    let n_heads = take_u32_opt(&mut c)? as usize;
    if n_heads > c.len() / HEAD_BYTES {
        return None;
    }
    let mut prev_node: Option<u32> = None;
    for _ in 0..n_heads {
        let nid = take_u32_opt(&mut c)?;
        if prev_node.is_some_and(|p| nid <= p) {
            return None;
        }
        prev_node = Some(nid);
        take_opt(&mut c, 40)?;
    }
    // 4-byte CRC-32C ends the sealed envelope.
    take_opt(&mut c, 4)?;
    let sealed_len = bytes.len() - c.len();
    // 32-byte trailing digest + optional signature + optional TSA token.
    take_opt(&mut c, 32)?;
    walk_sig(&mut c)?;
    walk_tsa(&mut c)?;
    c.is_empty().then_some(sealed_len)
}

/// Encodes a canonical `PCAM` v1 manifest and returns `(bytes, manifest_sha256)`.
pub fn encode_pcam(m: &Manifest) -> Result<(Vec<u8>, [u8; 32])> {
    ensure!(
        m.seq > 0 || m.prev_hash == [0; 32],
        "seq 0 must have zero prev_hash"
    );
    let mut body = Vec::new();
    body.extend_from_slice(&m.node_id.to_le_bytes());
    body.extend_from_slice(&m.seq.to_le_bytes());
    body.extend_from_slice(&m.prev_hash);
    body.extend_from_slice(&m.created_ms.to_le_bytes());
    let n_added = u32::try_from(m.added.len()).context("added exceeds u32::MAX")?;
    body.extend_from_slice(&n_added.to_le_bytes());
    for a in &m.added {
        put_str(&mut body, &a.name)?;
        body.extend_from_slice(&a.pack_sha256);
        body.extend_from_slice(&a.index_sha256);
    }
    let n_retired = u32::try_from(m.retired.len()).context("retired exceeds u32::MAX")?;
    body.extend_from_slice(&n_retired.to_le_bytes());
    for r in &m.retired {
        body.extend_from_slice(&r.writer_node_id.to_le_bytes());
        put_str(&mut body, &r.old_name)?;
        body.extend_from_slice(&r.old_sha256);
        put_str(&mut body, &r.new_name)?;
        body.extend_from_slice(&r.new_sha256);
    }
    let mut out = obj::seal(PCAM_MAGIC, VERSION, &body);
    let sha = domain_sha256(PCAM_DOMAIN, &out);
    out.extend_from_slice(&sha);
    put_sig(&mut out, m.sig.as_ref())?;
    ensure!(out.len() <= MAX_MANIFEST, "manifest exceeds MAX_MANIFEST");
    Ok((out, sha))
}

fn read_sig(c: &mut &[u8]) -> Option<SigBlock> {
    if take_u8_opt(c).expect("validated") == 0 {
        return None;
    }
    let key_id = take_str_opt(c).expect("validated").to_string();
    let alg = take_u8_opt(c).expect("validated");
    let slen = take_u16_opt(c).expect("validated") as usize;
    let sig = take_opt(c, slen).expect("validated").to_vec();
    Some(SigBlock { key_id, alg, sig })
}

/// Decodes and validates a `PCAM` v1 manifest (structure, CRC-32C, and domain SHA-256).
pub fn decode_pcam(bytes: &[u8]) -> Result<(Manifest, [u8; 32])> {
    let Some(sealed_len) = walk_pcam(bytes) else {
        bail!("malformed PCAM v1");
    };
    let (sealed, mut tail) = bytes.split_at(sealed_len);
    let mut body = obj::unseal(PCAM_MAGIC, VERSION, sealed)?;
    let got_sha = take_hash_opt(&mut tail).expect("validated");
    let want_sha = domain_sha256(PCAM_DOMAIN, sealed);
    ensure!(got_sha == want_sha, "PCAM sha256 mismatch");
    let node_id = take_u32_opt(&mut body).expect("validated");
    let seq = take_u64_opt(&mut body).expect("validated");
    let prev_hash = take_hash_opt(&mut body).expect("validated");
    let created_ms = take_u64_opt(&mut body).expect("validated");
    let n_added = take_u32_opt(&mut body).expect("validated") as usize;
    let mut added = Vec::with_capacity(n_added);
    for _ in 0..n_added {
        added.push(AddedPack {
            name: take_str_opt(&mut body).expect("validated").to_string(),
            pack_sha256: take_hash_opt(&mut body).expect("validated"),
            index_sha256: take_hash_opt(&mut body).expect("validated"),
        });
    }
    let n_retired = take_u32_opt(&mut body).expect("validated") as usize;
    let mut retired = Vec::with_capacity(n_retired);
    for _ in 0..n_retired {
        retired.push(RetiredPack {
            writer_node_id: take_u32_opt(&mut body).expect("validated"),
            old_name: take_str_opt(&mut body).expect("validated").to_string(),
            old_sha256: take_hash_opt(&mut body).expect("validated"),
            new_name: take_str_opt(&mut body).expect("validated").to_string(),
            new_sha256: take_hash_opt(&mut body).expect("validated"),
        });
    }
    let sig = read_sig(&mut tail);
    Ok((
        Manifest {
            node_id,
            seq,
            prev_hash,
            created_ms,
            added,
            retired,
            sig,
        },
        want_sha,
    ))
}

/// Encodes a canonical `PCAK` v1 scope checkpoint and returns `(bytes, checkpoint_sha256)`.
pub fn encode_pcak(c: &Checkpoint) -> Result<(Vec<u8>, [u8; 32])> {
    ensure!(
        c.seq > 0 || c.prev_hash == [0; 32],
        "seq 0 must have zero prev_hash"
    );
    ensure!(
        c.heads.windows(2).all(|w| w[0].node_id < w[1].node_id),
        "checkpoint heads must be strictly sorted by node_id"
    );
    let mut body = Vec::new();
    body.extend_from_slice(&c.seq.to_le_bytes());
    body.extend_from_slice(&c.prev_hash);
    body.extend_from_slice(&c.created_ms.to_le_bytes());
    let n_heads = u32::try_from(c.heads.len()).context("heads exceeds u32::MAX")?;
    body.extend_from_slice(&n_heads.to_le_bytes());
    for h in &c.heads {
        body.extend_from_slice(&h.node_id.to_le_bytes());
        body.extend_from_slice(&h.manifest_seq.to_le_bytes());
        body.extend_from_slice(&h.manifest_sha256);
    }
    let mut out = obj::seal(PCAK_MAGIC, VERSION, &body);
    let sha = domain_sha256(PCAK_DOMAIN, &out);
    out.extend_from_slice(&sha);
    put_sig(&mut out, c.sig.as_ref())?;
    match &c.tsa {
        None => out.push(0),
        Some(t) => {
            ensure!(!t.is_empty(), "empty TSA token");
            let tlen = u32::try_from(t.len()).context("TSA token exceeds u32::MAX")?;
            out.push(1);
            out.extend_from_slice(&tlen.to_le_bytes());
            out.extend_from_slice(t);
        }
    }
    ensure!(out.len() <= MAX_MANIFEST, "checkpoint exceeds MAX_MANIFEST");
    Ok((out, sha))
}

/// Decodes and validates a `PCAK` v1 scope checkpoint (structure, CRC-32C, and domain SHA-256).
pub fn decode_pcak(bytes: &[u8]) -> Result<(Checkpoint, [u8; 32])> {
    let Some(sealed_len) = walk_pcak(bytes) else {
        bail!("malformed PCAK v1");
    };
    let (sealed, mut tail) = bytes.split_at(sealed_len);
    let mut body = obj::unseal(PCAK_MAGIC, VERSION, sealed)?;
    let got_sha = take_hash_opt(&mut tail).expect("validated");
    let want_sha = domain_sha256(PCAK_DOMAIN, sealed);
    ensure!(got_sha == want_sha, "PCAK sha256 mismatch");
    let seq = take_u64_opt(&mut body).expect("validated");
    let prev_hash = take_hash_opt(&mut body).expect("validated");
    let created_ms = take_u64_opt(&mut body).expect("validated");
    let n_heads = take_u32_opt(&mut body).expect("validated") as usize;
    let mut heads = Vec::with_capacity(n_heads);
    for _ in 0..n_heads {
        heads.push(ChainHead {
            node_id: take_u32_opt(&mut body).expect("validated"),
            manifest_seq: take_u64_opt(&mut body).expect("validated"),
            manifest_sha256: take_hash_opt(&mut body).expect("validated"),
        });
    }
    let sig = read_sig(&mut tail);
    let tsa = if take_u8_opt(&mut tail).expect("validated") == 0 {
        None
    } else {
        let tlen = take_u32_opt(&mut tail).expect("validated") as usize;
        Some(take_opt(&mut tail, tlen).expect("validated").to_vec())
    };
    Ok((
        Checkpoint {
            seq,
            prev_hash,
            created_ms,
            heads,
            sig,
            tsa,
        },
        want_sha,
    ))
}

#[cfg(test)]
mod props_manifest {
    use super::*;
    use proptest::prelude::*;

    fn arb_hash() -> impl Strategy<Value = [u8; 32]> {
        prop::array::uniform32(any::<u8>())
    }

    fn arb_name() -> impl Strategy<Value = String> {
        "[a-z0-9_./-]{1,24}"
    }

    fn arb_sig() -> impl Strategy<Value = Option<SigBlock>> {
        prop::option::of((
            arb_name(),
            prop_oneof![Just(ALG_ED25519), Just(ALG_KMS_ECDSA_SHA256)],
            prop::collection::vec(any::<u8>(), 1..72),
        ))
        .prop_map(|o| o.map(|(key_id, alg, sig)| SigBlock { key_id, alg, sig }))
    }

    fn arb_manifest() -> impl Strategy<Value = Manifest> {
        (
            any::<u32>(),
            any::<u64>(),
            arb_hash(),
            any::<u64>(),
            prop::collection::vec((arb_name(), arb_hash(), arb_hash()), 0..4),
            prop::collection::vec(
                (any::<u32>(), arb_name(), arb_hash(), arb_name(), arb_hash()),
                0..3,
            ),
            arb_sig(),
        )
            .prop_map(|(node_id, seq, prev, created_ms, added, retired, sig)| {
                let prev_hash = if seq == 0 { [0; 32] } else { prev };
                Manifest {
                    node_id,
                    seq,
                    prev_hash,
                    created_ms,
                    added: added
                        .into_iter()
                        .map(|(name, pack_sha256, index_sha256)| AddedPack {
                            name,
                            pack_sha256,
                            index_sha256,
                        })
                        .collect(),
                    retired: retired
                        .into_iter()
                        .map(
                            |(writer_node_id, old_name, old_sha256, new_name, new_sha256)| {
                                RetiredPack {
                                    writer_node_id,
                                    old_name,
                                    old_sha256,
                                    new_name,
                                    new_sha256,
                                }
                            },
                        )
                        .collect(),
                    sig,
                }
            })
    }

    fn arb_checkpoint() -> impl Strategy<Value = Checkpoint> {
        (
            any::<u64>(),
            arb_hash(),
            any::<u64>(),
            prop::collection::btree_map(any::<u32>(), (any::<u64>(), arb_hash()), 0..4),
            arb_sig(),
            prop::option::of(prop::collection::vec(any::<u8>(), 1..64)),
        )
            .prop_map(|(seq, prev, created_ms, heads, sig, tsa)| {
                let prev_hash = if seq == 0 { [0; 32] } else { prev };
                Checkpoint {
                    seq,
                    prev_hash,
                    created_ms,
                    heads: heads
                        .into_iter()
                        .map(|(node_id, (manifest_seq, manifest_sha256))| ChainHead {
                            node_id,
                            manifest_seq,
                            manifest_sha256,
                        })
                        .collect(),
                    sig,
                    tsa,
                }
            })
    }

    proptest! {
        /// Why: every PCAM v1 manifest round-trips losslessly with identical domain SHA-256,
        /// and any truncation, trailing byte, or single-bit flip in the envelope or digest is refused.
        #[test]
        fn pcam_round_trips_and_refuses_damage(m in arb_manifest()) {
            let (raw, digest) = encode_pcam(&m).unwrap();
            let sealed_len = walk_pcam(&raw).unwrap();
            let (got, got_digest) = decode_pcam(&raw).unwrap();
            prop_assert_eq!(got, m);
            prop_assert_eq!(got_digest, digest);
            let mut trailing = raw.clone();
            trailing.push(0);
            prop_assert!(decode_pcam(&trailing).is_err());
            for cut in [0, 4, 5, sealed_len - 1, raw.len() - 1] {
                prop_assert!(decode_pcam(&raw[..cut]).is_err());
            }
            for i in [0, 4, 5, sealed_len - 1, sealed_len, sealed_len + 31] {
                let mut bad = raw.clone();
                bad[i] ^= 0x01;
                prop_assert!(decode_pcam(&bad).is_err(), "byte {i} flip accepted");
            }
        }

        /// Why: every PCAK v1 checkpoint round-trips losslessly with identical domain SHA-256,
        /// and any truncation, trailing byte, or single-bit flip in the envelope or digest is refused.
        #[test]
        fn pcak_round_trips_and_refuses_damage(c in arb_checkpoint()) {
            let (raw, digest) = encode_pcak(&c).unwrap();
            let sealed_len = walk_pcak(&raw).unwrap();
            let (got, got_digest) = decode_pcak(&raw).unwrap();
            prop_assert_eq!(got, c);
            prop_assert_eq!(got_digest, digest);
            let mut trailing = raw.clone();
            trailing.push(0);
            prop_assert!(decode_pcak(&trailing).is_err());
            for cut in [0, 4, 5, sealed_len - 1, raw.len() - 1] {
                prop_assert!(decode_pcak(&raw[..cut]).is_err());
            }
            for i in [0, 4, 5, sealed_len - 1, sealed_len, sealed_len + 31] {
                let mut bad = raw.clone();
                bad[i] ^= 0x01;
                prop_assert!(decode_pcak(&bad).is_err(), "byte {i} flip accepted");
            }
        }
    }

    /// Why: exercises every canonical and defensive rejection branch of `encode_*`, `walk_*`,
    /// and `decode_*` (oversize, non-zero genesis prev_hash, bad magic/version, bad counts,
    /// invalid UTF-8, empty names/sigs/tsa, unknown alg/tag, unsorted heads, CRC vs SHA mismatch).
    #[test]
    fn canonical_and_malformed_inputs_are_refused() {
        let base_m = Manifest {
            node_id: 1,
            seq: 0,
            prev_hash: [0; 32],
            created_ms: 42,
            added: vec![AddedPack {
                name: "n1-0.pcap".into(),
                pack_sha256: [1; 32],
                index_sha256: [2; 32],
            }],
            retired: vec![RetiredPack {
                writer_node_id: 0,
                old_name: "n0-0.pcap".into(),
                old_sha256: [3; 32],
                new_name: "n1-0.pcap".into(),
                new_sha256: [1; 32],
            }],
            sig: Some(SigBlock {
                key_id: "k1".into(),
                alg: ALG_ED25519,
                sig: vec![9; 64],
            }),
        };
        let (raw_m, _) = encode_pcam(&base_m).unwrap();
        let sealed_m = walk_pcam(&raw_m).unwrap();

        // Encoder rejections on Manifest.
        let mut bad_m = base_m.clone();
        bad_m.prev_hash = [1; 32];
        assert!(encode_pcam(&bad_m).is_err());
        let mut bad_m = base_m.clone();
        bad_m.added[0].name.clear();
        assert!(encode_pcam(&bad_m).is_err());
        let mut bad_m = base_m.clone();
        bad_m.sig.as_mut().unwrap().alg = 99;
        assert!(encode_pcam(&bad_m).is_err());
        let mut bad_m = base_m.clone();
        bad_m.sig.as_mut().unwrap().sig.clear();
        assert!(encode_pcam(&bad_m).is_err());

        // Oversize rejection (> MAX_MANIFEST).
        let huge = vec![0u8; MAX_MANIFEST + 1];
        assert!(walk_pcam(&huge).is_none());
        assert!(walk_pcak(&huge).is_none());
        let big_tsa = Checkpoint {
            seq: 0,
            prev_hash: [0; 32],
            created_ms: 1,
            heads: vec![],
            sig: None,
            tsa: Some(vec![1u8; MAX_MANIFEST]),
        };
        assert!(encode_pcak(&big_tsa).is_err());

        // Decoder/walker rejections on PCAM: bad seq0 prev_hash, huge n_added, huge n_retired,
        // empty string, invalid UTF-8, bad sig tag, bad sig alg, empty sig, CRC ok + bad SHA.
        let mut bad = raw_m.clone();
        bad[17] = 1; // prev_hash byte while seq == 0
        assert!(walk_pcam(&bad).is_none());
        let mut bad = raw_m.clone();
        bad[57..61].copy_from_slice(&u32::MAX.to_le_bytes()); // n_added overflow
        assert!(walk_pcam(&bad).is_none());
        let mut bad = raw_m.clone();
        bad[61..63].copy_from_slice(&0u16.to_le_bytes()); // empty name len
        assert!(walk_pcam(&bad).is_none());
        let mut bad = raw_m.clone();
        bad[63] = 0xFF; // invalid UTF-8 in name
        assert!(walk_pcam(&bad).is_none());
        // Huge n_retired (just after the single AddedPack: 61 + 2 + 9 + 64 = 136).
        let mut bad = raw_m.clone();
        bad[136..140].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(walk_pcam(&bad).is_none());
        // Bad sig tag (2), bad sig alg (99), empty sig len (0).
        let sig_off = sealed_m + 32;
        let mut bad = raw_m.clone();
        bad[sig_off] = 2;
        assert!(walk_pcam(&bad).is_none());
        let mut bad = raw_m.clone();
        bad[sig_off + 1 + 2 + 2] = 99; // alg byte after tag(1) + key_id_len(2) + "k1"(2)
        assert!(walk_pcam(&bad).is_none());
        let mut bad = raw_m.clone();
        bad[sig_off + 1 + 2 + 2 + 1..sig_off + 1 + 2 + 2 + 3].copy_from_slice(&0u16.to_le_bytes());
        assert!(walk_pcam(&bad).is_none());
        // Valid CRC, mismatched trailing SHA-256.
        let mut bad = raw_m.clone();
        bad[sealed_m] ^= 0x80;
        assert!(walk_pcam(&bad).is_some());
        assert!(decode_pcam(&bad).is_err());

        // Checkpoint encoder & decoder/walker rejections.
        let base_c = Checkpoint {
            seq: 0,
            prev_hash: [0; 32],
            created_ms: 99,
            heads: vec![
                ChainHead {
                    node_id: 0,
                    manifest_seq: 1,
                    manifest_sha256: [4; 32],
                },
                ChainHead {
                    node_id: 2,
                    manifest_seq: 3,
                    manifest_sha256: [5; 32],
                },
            ],
            sig: None,
            tsa: Some(vec![0x30, 0x03, 0x01]),
        };
        let (raw_c, _) = encode_pcak(&base_c).unwrap();
        let sealed_c = walk_pcak(&raw_c).unwrap();

        let mut bad_c = base_c.clone();
        bad_c.prev_hash = [1; 32];
        assert!(encode_pcak(&bad_c).is_err());
        let mut bad_c = base_c.clone();
        bad_c.heads.swap(0, 1); // unsorted
        assert!(encode_pcak(&bad_c).is_err());
        let mut bad_c = base_c.clone();
        bad_c.heads[1].node_id = 0; // duplicate
        assert!(encode_pcak(&bad_c).is_err());
        let mut bad_c = base_c.clone();
        bad_c.tsa = Some(vec![]); // empty tsa
        assert!(encode_pcak(&bad_c).is_err());

        // Walker rejections on PCAK: seq0 non-zero prev, huge n_heads, unsorted heads,
        // bad tsa tag, empty tsa len, valid CRC + bad SHA.
        let mut bad = raw_c.clone();
        bad[13] = 1; // prev_hash byte while seq == 0
        assert!(walk_pcak(&bad).is_none());
        let mut bad = raw_c.clone();
        bad[53..57].copy_from_slice(&u32::MAX.to_le_bytes()); // n_heads overflow
        assert!(walk_pcak(&bad).is_none());
        let mut bad = raw_c.clone();
        // Swap node_id of head 0 (offset 57) to 2 so head[1].node_id <= head[0].node_id
        bad[57..61].copy_from_slice(&2u32.to_le_bytes());
        assert!(walk_pcak(&bad).is_none());
        let tsa_off = sealed_c + 32 + 1; // after sha(32) + sig_tag(0)
        let mut bad = raw_c.clone();
        bad[tsa_off] = 2; // bad tsa tag
        assert!(walk_pcak(&bad).is_none());
        let mut bad = raw_c.clone();
        bad[tsa_off + 1..tsa_off + 5].copy_from_slice(&0u32.to_le_bytes()); // empty tsa
        assert!(walk_pcak(&bad).is_none());
        let mut bad = raw_c.clone();
        bad[sealed_c] ^= 0x80; // valid CRC, wrong SHA-256
        assert!(walk_pcak(&bad).is_some());
        assert!(decode_pcak(&bad).is_err());
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// `walk_pcam` on any byte slice up to 176 bytes: never panics, and any accepted slice
    /// starts with `PCAM` v1, has `sealed_len < n <= MAX_MANIFEST`, and enforces zero `prev_hash`
    /// at `seq == 0`.
    #[kani::proof]
    #[kani::unwind(4)]
    fn any_pcam_bytes_are_refused_or_well_formed() {
        let b: [u8; 176] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(sealed_len) = walk_pcam(&b[..n]) {
            assert!(sealed_len < n && n <= MAX_MANIFEST);
            assert!(magic_eq(&b[..4], PCAM_MAGIC) && b[4] == VERSION);
            let seq = u64::from_le_bytes([b[9], b[10], b[11], b[12], b[13], b[14], b[15], b[16]]);
            if seq == 0 {
                let prev: [u8; 32] = b[17..49].try_into().unwrap();
                assert!(is_zero_hash(&prev));
            }
        }
    }

    /// `walk_pcak` on any byte slice up to 176 bytes: never panics, and any accepted slice
    /// starts with `PCAK` v1, has `sealed_len < n <= MAX_MANIFEST`, and enforces zero `prev_hash`
    /// at `seq == 0`.
    #[kani::proof]
    #[kani::unwind(4)]
    fn any_pcak_bytes_are_refused_or_well_formed() {
        let b: [u8; 176] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(sealed_len) = walk_pcak(&b[..n]) {
            assert!(sealed_len < n && n <= MAX_MANIFEST);
            assert!(magic_eq(&b[..4], PCAK_MAGIC) && b[4] == VERSION);
            let seq = u64::from_le_bytes([b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12]]);
            if seq == 0 {
                let prev: [u8; 32] = b[13..45].try_into().unwrap();
                assert!(is_zero_hash(&prev));
            }
        }
    }
}
