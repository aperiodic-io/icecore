#!/usr/bin/env python3
"""Standalone offline verifier for PCAM v1 / PCAK v1 hash-chained archives.

Uses only stock Python 3 and `openssl` (for Ed25519 and RFC 3161 TSA verification).
Matches `crates/node/src/manifest.rs` byte-for-byte.

Usage:
  verify-archive.py <archive_dir> [--pubkey <ed25519.pub.pem>] [--tsa-ca <ca.pem>] [--pin <sha256_hex>]
"""

import argparse
import hashlib
import os
import struct
import subprocess
import sys
import tempfile

PCAM_MAGIC = b"PCAM"
PCAK_MAGIC = b"PCAK"
VERSION = 1
MAX_MANIFEST = 16 << 20
PCAM_DOMAIN = b"pcam-v1"
PCAK_DOMAIN = b"pcak-v1"
ALG_ED25519 = 1
ALG_KMS_ECDSA_SHA256 = 2
ZERO_HASH = b"\x00" * 32


def _make_crc32c_table():
    tbl = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if (c & 1) else (c >> 1)
        tbl.append(c)
    return tbl


_CRC32C_TBL = _make_crc32c_table()


def crc32c(data: bytes) -> int:
    c = 0xFFFFFFFF
    for b in data:
        c = _CRC32C_TBL[(c ^ b) & 0xFF] ^ (c >> 8)
    return c ^ 0xFFFFFFFF


def fail(msg: str) -> None:
    raise ValueError(msg)


def take(buf: bytes, off: int, n: int) -> tuple[bytes, int]:
    if off + n > len(buf):
        fail(f"truncated at offset {off} (need {n} bytes, have {len(buf) - off})")
    return buf[off : off + n], off + n


def take_str(buf: bytes, off: int) -> tuple[str, int]:
    raw_len, off = take(buf, off, 2)
    (n,) = struct.unpack("<H", raw_len)
    if n == 0:
        fail(f"empty string at offset {off - 2}")
    raw, off = take(buf, off, n)
    try:
        return raw.decode("utf-8"), off
    except UnicodeDecodeError as e:
        fail(f"invalid UTF-8 at offset {off - n}: {e}")


def unseal(magic: bytes, sealed: bytes) -> None:
    if len(sealed) < 9:
        fail("truncated sealed envelope")
    body, crc_raw = sealed[:-4], sealed[-4:]
    (want_crc,) = struct.unpack("<I", crc_raw)
    if crc32c(body) != want_crc:
        fail("CRC-32C mismatch")
    if body[:4] != magic or body[4] != VERSION:
        fail(f"bad magic/version: {body[:5]!r}")


def verify_ed25519(pub_pem: str, digest: bytes, sig: bytes) -> None:
    with tempfile.TemporaryDirectory() as td:
        mp = os.path.join(td, "digest.bin")
        sp = os.path.join(td, "sig.bin")
        with open(mp, "wb") as f:
            f.write(digest)
        with open(sp, "wb") as f:
            f.write(sig)
        r = subprocess.run(
            ["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", pub_pem, "-rawin", "-in", mp, "-sigfile", sp],
            capture_output=True,
        )
        if r.returncode != 0:
            fail(f"Ed25519 signature verification failed: {r.stderr.decode(errors='replace').strip()}")


def verify_tsa(ca_pem: str, digest: bytes, tsr_der: bytes) -> None:
    with tempfile.TemporaryDirectory() as td:
        tp = os.path.join(td, "resp.tsr")
        with open(tp, "wb") as f:
            f.write(tsr_der)
        r = subprocess.run(
            ["openssl", "ts", "-verify", "-in", tp, "-digest", digest.hex(), "-CAfile", ca_pem],
            capture_output=True,
        )
        if r.returncode != 0:
            fail(f"RFC 3161 TSA verification failed: {r.stderr.decode(errors='replace').strip()}")


def parse_sig(buf: bytes, off: int, digest: bytes, pub_pem: str | None) -> int:
    tag_b, off = take(buf, off, 1)
    tag = tag_b[0]
    if tag == 0:
        if pub_pem is not None:
            fail("unsigned record when --pubkey is required")
        return off
    if tag != 1:
        fail(f"invalid signature tag {tag}")
    _key_id, off = take_str(buf, off)
    hdr, off = take(buf, off, 3)
    alg, slen = struct.unpack("<BH", hdr)
    if alg not in (ALG_ED25519, ALG_KMS_ECDSA_SHA256) or slen == 0:
        fail(f"invalid signature alg={alg} len={slen}")
    sig, off = take(buf, off, slen)
    if pub_pem is not None:
        if alg != ALG_ED25519:
            fail(f"unsupported signature algorithm {alg} for --pubkey verification")
        verify_ed25519(pub_pem, digest, sig)
    return off


def parse_pcam(raw: bytes, pub_pem: str | None):
    if len(raw) > MAX_MANIFEST:
        fail("PCAM exceeds MAX_MANIFEST")
    hdr, off = take(raw, 0, 5)
    if hdr[:4] != PCAM_MAGIC or hdr[4] != VERSION:
        fail(f"not PCAM v1: {hdr!r}")
    meta, off = take(raw, off, 56)
    node_id, seq, prev_hash, _created_ms, n_added = struct.unpack("<IQ32sQI", meta)
    if seq == 0 and prev_hash != ZERO_HASH:
        fail("PCAM seq 0 has non-zero prev_hash")
    added = []
    for _ in range(n_added):
        name, off = take_str(raw, off)
        pack_sha, off = take(raw, off, 32)
        index_sha, off = take(raw, off, 32)
        added.append((name, pack_sha, index_sha))
    n_ret_b, off = take(raw, off, 4)
    (n_retired,) = struct.unpack("<I", n_ret_b)
    retired = []
    for _ in range(n_retired):
        wn_b, off = take(raw, off, 4)
        (writer_node_id,) = struct.unpack("<I", wn_b)
        old_name, off = take_str(raw, off)
        old_sha, off = take(raw, off, 32)
        new_name, off = take_str(raw, off)
        new_sha, off = take(raw, off, 32)
        retired.append((writer_node_id, old_name, old_sha, new_name, new_sha))
    _, off = take(raw, off, 4)  # CRC-32C
    sealed = raw[:off]
    unseal(PCAM_MAGIC, sealed)
    got_sha, off = take(raw, off, 32)
    want_sha = hashlib.sha256(PCAM_DOMAIN + sealed).digest()
    if got_sha != want_sha:
        fail("PCAM sha256 mismatch")
    off = parse_sig(raw, off, want_sha, pub_pem)
    if off != len(raw):
        fail(f"trailing {len(raw) - off} bytes in PCAM")
    return node_id, seq, prev_hash, added, retired, want_sha


def parse_pcak(raw: bytes, pub_pem: str | None, tsa_ca: str | None):
    if len(raw) > MAX_MANIFEST:
        fail("PCAK exceeds MAX_MANIFEST")
    hdr, off = take(raw, 0, 5)
    if hdr[:4] != PCAK_MAGIC or hdr[4] != VERSION:
        fail(f"not PCAK v1: {hdr!r}")
    meta, off = take(raw, off, 52)
    seq, prev_hash, _created_ms, n_heads = struct.unpack("<Q32sQI", meta)
    if seq == 0 and prev_hash != ZERO_HASH:
        fail("PCAK seq 0 has non-zero prev_hash")
    heads = {}
    prev_nid = None
    for _ in range(n_heads):
        h_b, off = take(raw, off, 44)
        nid, mseq, msha = struct.unpack("<IQ32s", h_b)
        if prev_nid is not None and nid <= prev_nid:
            fail(f"PCAK heads not strictly sorted at node_id={nid}")
        prev_nid = nid
        heads[nid] = (mseq, msha)
    _, off = take(raw, off, 4)  # CRC-32C
    sealed = raw[:off]
    unseal(PCAK_MAGIC, sealed)
    got_sha, off = take(raw, off, 32)
    want_sha = hashlib.sha256(PCAK_DOMAIN + sealed).digest()
    if got_sha != want_sha:
        fail("PCAK sha256 mismatch")
    off = parse_sig(raw, off, want_sha, pub_pem)
    tsa_tag_b, off = take(raw, off, 1)
    tsa_tag = tsa_tag_b[0]
    if tsa_tag == 0:
        if tsa_ca is not None:
            fail("missing RFC 3161 TSA token when --tsa-ca is required")
    elif tsa_tag == 1:
        tlen_b, off = take(raw, off, 4)
        (tlen,) = struct.unpack("<I", tlen_b)
        if tlen == 0:
            fail("empty TSA token")
        tsr, off = take(raw, off, tlen)
        if tsa_ca is not None:
            verify_tsa(tsa_ca, want_sha, tsr)
    else:
        fail(f"invalid TSA tag {tsa_tag}")
    if off != len(raw):
        fail(f"trailing {len(raw) - off} bytes in PCAK")
    return seq, prev_hash, heads, want_sha


def verify_archive(root: str, pub_pem: str | None, tsa_ca: str | None, pin_hex: str | None) -> str:
    ck_dir = os.path.join(root, "checkpoints")
    cks = sorted(f for f in os.listdir(ck_dir) if f.endswith(".pcak")) if os.path.isdir(ck_dir) else []
    heads: dict[int, tuple[int, bytes | None]] = {}
    last_ck_sha = None

    if cks:
        prev_ck = ZERO_HASH
        for idx, fn in enumerate(cks):
            with open(os.path.join(ck_dir, fn), "rb") as f:
                seq, prev, cur_heads, csha = parse_pcak(f.read(), pub_pem, tsa_ca)
            if seq != idx or prev != prev_ck:
                fail(f"PCAK chain break at {fn}: seq={seq} want={idx}")
            for nid, (mseq, _msha) in heads.items():
                if nid not in cur_heads or cur_heads[nid][0] < mseq:
                    fail(f"PCAK head rollback for node {nid} at {fn}")
            prev_ck = csha
            heads = {nid: (mseq, msha) for nid, (mseq, msha) in cur_heads.items()}
            last_ck_sha = csha
    else:
        if tsa_ca is not None:
            fail("--tsa-ca requires PCAK checkpoints, but none were found")
        m_root = os.path.join(root, "manifests")
        if not os.path.isdir(m_root):
            fail("no manifests directory found")
        for entry in sorted(os.listdir(m_root)):
            if not entry.startswith("n") or not entry[1:].isdigit():
                continue
            nid = int(entry[1:])
            files = sorted(f for f in os.listdir(os.path.join(m_root, entry)) if f.endswith(".pcam"))
            if files:
                heads[nid] = (len(files) - 1, None)
        if not heads:
            fail("no PCAM manifests found")

    added_packs: dict[str, bytes] = {}
    retired_entries = []
    final_node_heads: dict[int, bytes] = {}
    manifest_count = 0

    for nid, (hseq, want_hsha) in sorted(heads.items()):
        prev_m = ZERO_HASH
        for s in range(hseq + 1):
            p = os.path.join(root, "manifests", f"n{nid}", f"{s:020d}.pcam")
            if not os.path.isfile(p):
                fail(f"missing PCAM manifest {p}")
            with open(p, "rb") as f:
                rnid, rseq, rprev, added, retired, msha = parse_pcam(f.read(), pub_pem)
            if rnid != nid or rseq != s or rprev != prev_m:
                fail(f"PCAM chain break at n{nid}/{s:020d}.pcam")
            for name, psha, _isha in added:
                added_packs[name] = psha
            retired_entries.extend(retired)
            prev_m = msha
            manifest_count += 1
        if want_hsha is not None and prev_m != want_hsha:
            fail(f"PCAM head hash mismatch for node {nid}")
        final_node_heads[nid] = prev_m

    retired_packs = set()
    for _wn, old_name, old_sha, new_name, new_sha in retired_entries:
        if added_packs.get(old_name) != old_sha:
            fail(f"retired unknown or mismatched pack {old_name}")
        if added_packs.get(new_name) != new_sha:
            fail(f"retirement replacement pack {new_name} not added or mismatched")
        retired_packs.add(old_name)

    for name, want_sha in sorted(added_packs.items()):
        if name in retired_packs:
            continue
        pp = os.path.join(root, "packs", name)
        if not os.path.isfile(pp):
            fail(f"missing live pack {name}")
        h = hashlib.sha256()
        with open(pp, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        if h.digest() != want_sha:
            fail(f"tampered live pack {name}")

    if pin_hex is not None:
        want_pin = bytes.fromhex(pin_hex)
        if last_ck_sha is not None:
            got_pin = last_ck_sha
        elif len(final_node_heads) == 1:
            got_pin = next(iter(final_node_heads.values()))
        else:
            fail("--pin requires PCAK checkpoints when multiple node chains are present")
        if got_pin != want_pin:
            fail(f"pinned head mismatch: got={got_pin.hex()} want={want_pin.hex()}")

    live = len(added_packs) - len(retired_packs)
    return f"OK: {len(cks)} checkpoints, {manifest_count} manifests, {live} live packs, {len(retired_packs)} retired packs"


def main() -> int:
    ap = argparse.ArgumentParser(description="Verify PCAM v1 / PCAK v1 archive integrity offline.")
    ap.add_argument("archive_dir", help="Local directory containing packs/, manifests/, and optional checkpoints/")
    ap.add_argument("--pubkey", help="Ed25519 public key PEM (requires all manifests/checkpoints to be signed)")
    ap.add_argument("--tsa-ca", help="RFC 3161 TSA CA certificate PEM (requires all checkpoints to be timestamped)")
    ap.add_argument("--pin", help="Expected SHA-256 hex digest of the latest checkpoint (or single-node head)")
    args = ap.parse_args()
    try:
        print(verify_archive(args.archive_dir, args.pubkey, args.tsa_ca, args.pin))
        return 0
    except Exception as e:
        print(f"VERIFY FAILED: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
