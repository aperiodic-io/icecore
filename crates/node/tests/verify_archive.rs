//! End-to-end cross-language tests for `scripts/verify-archive.py` against real M2
//! `icecore_node::manifest` (`PCAM` v1 / `PCAK` v1) fixtures: unsigned single-node, unsigned
//! 3-node with cross-node compaction + `PCAK`, Ed25519-signed (`ring`) + RFC 3161 TSA-stamped
//! (`openssl ts`), `--pin` head verification, and tamper injections.

use icecore_node::manifest::{
    ALG_ED25519, AddedPack, ChainHead, Checkpoint, Manifest, RetiredPack, SigBlock, encode_pcak,
    encode_pcam,
};
use ring::digest;
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn verifier_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("scripts/verify-archive.py")
}

fn sha256(b: &[u8]) -> [u8; 32] {
    digest::digest(&digest::SHA256, b)
        .as_ref()
        .try_into()
        .expect("32 bytes")
}

fn hex_of(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Encode raw 32-byte Ed25519 public key as standard SubjectPublicKeyInfo PEM (RFC 8410).
fn ed25519_pub_pem(raw_pub: &[u8]) -> String {
    // 12-byte ASN.1 SPKI prefix for OID 1.3.101.112 (id-Ed25519) + 32-byte key.
    const PREFIX: [u8; 12] = [
        0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
    ];
    let mut der = Vec::with_capacity(44);
    der.extend_from_slice(&PREFIX);
    der.extend_from_slice(raw_pub);
    let b64 = base64_std(&der);
    format!("-----BEGIN PUBLIC KEY-----\n{b64}\n-----END PUBLIC KEY-----\n")
}

fn base64_std(input: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(T[((n >> 18) & 63) as usize] as char);
        out.push(T[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            T[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            T[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn run_verifier(root: &Path, extra_args: &[&str]) -> std::process::Output {
    Command::new("python3")
        .arg(verifier_path())
        .arg(root)
        .args(extra_args)
        .output()
        .expect("run python3 verify-archive.py")
}

fn write_file(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

/// Generates a local test TSA CA + TSA cert and stamps `digest` via `openssl ts`, returning
/// `(ca_pem_path, tsr_der_bytes)`.
fn make_tsa_stamp(work: &Path, digest_bytes: &[u8; 32]) -> (PathBuf, Vec<u8>) {
    let cnf = work.join("tsa.cnf");
    fs::write(
        &cnf,
        "[ v3_tsa ]\n\
         basicConstraints = CA:FALSE\n\
         keyUsage = critical, digitalSignature\n\
         extendedKeyUsage = critical, timeStamping\n\
         [ tsa ]\n\
         default_tsa = tsa_config1\n\
         [ tsa_config1 ]\n\
         dir = .\n\
         serial = tsa_ts_serial\n\
         signer_cert = tsa.pem\n\
         signer_key = tsa.key\n\
         signer_digest = sha256\n\
         default_policy = 1.2.3.4.1\n\
         digests = sha256\n\
         accuracy = secs:1\n\
         ordering = yes\n\
         tsa_name = yes\n\
         ess_cert_id_chain = no\n",
    )
    .unwrap();
    fs::write(work.join("tsa_ts_serial"), "01\n").unwrap();
    let run = |args: &[&str]| {
        let out = Command::new("openssl")
            .args(args)
            .current_dir(work)
            .output()
            .expect("run openssl");
        assert!(
            out.status.success(),
            "openssl {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        "tsa_ca.key",
        "-out",
        "tsa_ca.pem",
        "-days",
        "30",
        "-subj",
        "/CN=Test-TSA-CA",
    ]);
    run(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        "tsa.key",
        "-out",
        "tsa.csr",
        "-subj",
        "/CN=Test-TSA",
    ]);
    run(&[
        "x509",
        "-req",
        "-in",
        "tsa.csr",
        "-CA",
        "tsa_ca.pem",
        "-CAkey",
        "tsa_ca.key",
        "-CAcreateserial",
        "-out",
        "tsa.pem",
        "-days",
        "30",
        "-extfile",
        "tsa.cnf",
        "-extensions",
        "v3_tsa",
    ]);
    let hex = hex_of(digest_bytes);
    run(&[
        "ts", "-query", "-digest", &hex, "-sha256", "-cert", "-out", "req.tsq",
    ]);
    run(&[
        "ts",
        "-reply",
        "-config",
        "tsa.cnf",
        "-queryfile",
        "req.tsq",
        "-out",
        "resp.tsr",
    ]);
    (
        work.join("tsa_ca.pem"),
        fs::read(work.join("resp.tsr")).unwrap(),
    )
}

fn copy_dir_all(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_all(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), to).unwrap();
        }
    }
}

/// Builds a 3-node archive using M2's Rust `encode_pcam`/`encode_pcak` (with cross-node
/// compaction where node 1 retires node 0's pack, plus optional Ed25519 signature and RFC 3161
/// TSA token). Returns `(last_pcak_sha256, optional_pub_pem, optional_tsa_ca)`.
fn build_cluster_archive(
    root: &Path,
    crypto_dir: &Path,
    signed: bool,
    with_tsa: bool,
) -> ([u8; 32], Option<PathBuf>, Option<PathBuf>) {
    let kp = if signed {
        let rng = SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        Some(Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap())
    } else {
        None
    };
    let pub_pem = kp.as_ref().map(|k| {
        let p = crypto_dir.join("ed25519.pub.pem");
        write_file(&p, ed25519_pub_pem(k.public_key().as_ref()).as_bytes());
        p
    });
    let sign = |sha: &[u8; 32]| -> Option<SigBlock> {
        kp.as_ref().map(|k| SigBlock {
            key_id: "prod-2026-q4".into(),
            alg: ALG_ED25519,
            sig: k.sign(sha).as_ref().to_vec(),
        })
    };

    // Write 3 initial packs (one per node) and emit PCAM seq 0 on each node.
    let mut pack_hashes = Vec::new();
    let mut heads = Vec::new();
    for n in 0u32..3 {
        let pname = format!("n{n}-0001.pcap");
        let pbytes = format!("pack-payload-from-node-{n}")
            .repeat(32)
            .into_bytes();
        write_file(&root.join("packs").join(&pname), &pbytes);
        let psha = sha256(&pbytes);
        pack_hashes.push((pname.clone(), psha));

        let mut m = Manifest {
            node_id: n,
            seq: 0,
            prev_hash: [0; 32],
            created_ms: 1_700_000_000_000 + u64::from(n),
            added: vec![AddedPack {
                name: pname,
                pack_sha256: psha,
                index_sha256: psha,
            }],
            retired: vec![],
            sig: None,
        };
        let (_, msha) = encode_pcam(&m).unwrap();
        m.sig = sign(&msha);
        let (raw, msha2) = encode_pcam(&m).unwrap();
        assert_eq!(msha, msha2);
        write_file(
            &root
                .join("manifests")
                .join(format!("n{n}"))
                .join(format!("{:020}.pcam", 0)),
            &raw,
        );
        heads.push((n, 0u64, msha));
    }

    // Cross-node compaction: node 1 compacts node 0's pack into n1-0002.pcap, emits PCAM seq 1,
    // and only then deletes n0-0001.pcap.
    let comp_name = "n1-0002.pcap".to_string();
    let comp_bytes = b"compacted-pack-retiring-n0-0001".repeat(32);
    write_file(&root.join("packs").join(&comp_name), &comp_bytes);
    let comp_sha = sha256(&comp_bytes);
    let mut m1 = Manifest {
        node_id: 1,
        seq: 1,
        prev_hash: heads[1].2,
        created_ms: 1_700_000_005_000,
        added: vec![AddedPack {
            name: comp_name.clone(),
            pack_sha256: comp_sha,
            index_sha256: comp_sha,
        }],
        retired: vec![RetiredPack {
            writer_node_id: 0,
            old_name: pack_hashes[0].0.clone(),
            old_sha256: pack_hashes[0].1,
            new_name: comp_name,
            new_sha256: comp_sha,
        }],
        sig: None,
    };
    let (_, m1_sha) = encode_pcam(&m1).unwrap();
    m1.sig = sign(&m1_sha);
    let (raw1, _) = encode_pcam(&m1).unwrap();
    write_file(
        &root.join("manifests/n1").join(format!("{:020}.pcam", 1)),
        &raw1,
    );
    heads[1] = (1, 1, m1_sha);
    fs::remove_file(root.join("packs").join(&pack_hashes[0].0)).unwrap();

    // Emit PCAK seq 0.
    let mut ck = Checkpoint {
        seq: 0,
        prev_hash: [0; 32],
        created_ms: 1_700_000_600_000,
        heads: heads
            .into_iter()
            .map(|(node_id, manifest_seq, manifest_sha256)| ChainHead {
                node_id,
                manifest_seq,
                manifest_sha256,
            })
            .collect(),
        sig: None,
        tsa: None,
    };
    let (_, csha) = encode_pcak(&ck).unwrap();
    ck.sig = sign(&csha);
    let tsa_ca = if with_tsa {
        let (ca, tsr) = make_tsa_stamp(crypto_dir, &csha);
        ck.tsa = Some(tsr);
        Some(ca)
    } else {
        None
    };
    let (raw_ck, csha2) = encode_pcak(&ck).unwrap();
    assert_eq!(csha, csha2);
    write_file(
        &root.join("checkpoints").join(format!("{:020}.pcak", 0)),
        &raw_ck,
    );
    (csha, pub_pem, tsa_ca)
}

#[test]
fn unsigned_single_node_archive_verifies_without_checkpoints() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("archive");
    let pbytes = b"single-node-pack-bytes";
    write_file(&root.join("packs/n0-0001.pcap"), pbytes);
    let psha = sha256(pbytes);
    let m = Manifest {
        node_id: 0,
        seq: 0,
        prev_hash: [0; 32],
        created_ms: 1000,
        added: vec![AddedPack {
            name: "n0-0001.pcap".into(),
            pack_sha256: psha,
            index_sha256: psha,
        }],
        retired: vec![],
        sig: None,
    };
    let (raw, msha) = encode_pcam(&m).unwrap();
    write_file(&root.join("manifests/n0/00000000000000000000.pcam"), &raw);

    let out = run_verifier(&root, &["--pin", &hex_of(&msha)]);
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    // Wrong pin must fail.
    let bad = run_verifier(&root, &["--pin", &hex_of(&[0xaa; 32])]);
    assert!(!bad.status.success(), "wrong pin should fail");
}

#[test]
fn signed_and_tsa_anchored_cluster_archive_verifies_and_catches_tampering() {
    let dir = tempfile::tempdir().unwrap();
    let arch = dir.path().join("archive");
    let crypto = dir.path().join("crypto");
    fs::create_dir_all(&crypto).unwrap();

    let (csha, pub_pem, tsa_ca) = build_cluster_archive(&arch, &crypto, true, true);
    let pub_s = pub_pem.as_ref().unwrap().to_str().unwrap();
    let ca_s = tsa_ca.as_ref().unwrap().to_str().unwrap();
    let pin_s = hex_of(&csha);

    // Valid archive passes with pubkey, TSA CA, and pinned checkpoint hash.
    let ok = run_verifier(
        &arch,
        &["--pubkey", pub_s, "--tsa-ca", ca_s, "--pin", &pin_s],
    );
    assert!(
        ok.status.success(),
        "valid archive failed: stdout={} stderr={}",
        String::from_utf8_lossy(&ok.stdout),
        String::from_utf8_lossy(&ok.stderr)
    );

    // Tamper 1: 1-byte flip in live pack.
    let t1 = dir.path().join("t1");
    copy_dir_all(&arch, &t1);
    let mut b = fs::read(t1.join("packs/n2-0001.pcap")).unwrap();
    b[0] ^= 0x01;
    fs::write(t1.join("packs/n2-0001.pcap"), b).unwrap();
    assert!(
        !run_verifier(&t1, &["--pubkey", pub_s, "--tsa-ca", ca_s])
            .status
            .success()
    );

    // Tamper 2: silent deletion of live pack.
    let t2 = dir.path().join("t2");
    copy_dir_all(&arch, &t2);
    fs::remove_file(t2.join("packs/n2-0001.pcap")).unwrap();
    assert!(
        !run_verifier(&t2, &["--pubkey", pub_s, "--tsa-ca", ca_s])
            .status
            .success()
    );

    // Tamper 3: trailing byte appended to manifest.
    let t3 = dir.path().join("t3");
    copy_dir_all(&arch, &t3);
    let p = t3.join("manifests/n2/00000000000000000000.pcam");
    let mut b = fs::read(&p).unwrap();
    b.push(0x00);
    fs::write(&p, b).unwrap();
    assert!(
        !run_verifier(&t3, &["--pubkey", pub_s, "--tsa-ca", ca_s])
            .status
            .success()
    );

    // Tamper 4: 1-bit flip in Ed25519 signature.
    let t4 = dir.path().join("t4");
    copy_dir_all(&arch, &t4);
    let p = t4.join("manifests/n2/00000000000000000000.pcam");
    let mut b = fs::read(&p).unwrap();
    *b.last_mut().unwrap() ^= 0x01;
    fs::write(&p, b).unwrap();
    assert!(
        !run_verifier(&t4, &["--pubkey", pub_s, "--tsa-ca", ca_s])
            .status
            .success()
    );

    // Tamper 5: 1-byte flip in RFC 3161 TSA token.
    let t5 = dir.path().join("t5");
    copy_dir_all(&arch, &t5);
    let p = t5.join("checkpoints/00000000000000000000.pcak");
    let mut b = fs::read(&p).unwrap();
    let idx = b.len() - 5;
    b[idx] ^= 0xff;
    fs::write(&p, b).unwrap();
    assert!(
        !run_verifier(&t5, &["--pubkey", pub_s, "--tsa-ca", ca_s])
            .status
            .success()
    );

    // Unsigned archive refused when --pubkey is required.
    let unsigned = dir.path().join("unsigned");
    build_cluster_archive(&unsigned, &crypto, false, false);
    assert!(run_verifier(&unsigned, &[]).status.success());
    assert!(
        !run_verifier(&unsigned, &["--pubkey", pub_s])
            .status
            .success()
    );
}
