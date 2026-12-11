use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_latest_answer_gives_each_value_s_order() {
    // Why: a put is acknowledged on two of three nodes, so a client reads the newest
    // values of more than one node (crates/models/src/latest.rs, `NewestAcked`), and keeps
    // each key's newest only by the order the node keeps it by: (time, writer, epoch, seq).
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 1 << 20;
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    c.streams.insert("kv".into(), compacted);
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "kv".into(),
        writer: "w".into(),
        epoch: 7,
    };
    let b = Batch::encode_keyed(&log, 0, &[(900, b"a", b"1"), (5, b"b", b"2")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let r = node
        .control(
            Control::Latest {
                stream: "kv".into(),
            },
            Ident::Client,
        )
        .await;
    let ControlResp::Latest {
        entries,
        order,
        floor,
    } = r.unwrap()
    else {
        panic!("not latest");
    };
    assert_eq!(
        entries,
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec())
        ]
    );
    assert_eq!(order, vec![(900, "w".into(), 7, 0), (5, "w".into(), 7, 1)]);
    assert_eq!(floor, 0);
    // and its floor: a value below another node's floor is a deleted one, which a node that
    // has not heard of the delete still gives (crates/models/src/latest.rs, `floors`)
    let deleted = node.delete_stream("kv").await.unwrap();
    let r = node
        .control(
            Control::Latest {
                stream: "kv".into(),
            },
            Ident::Client,
        )
        .await;
    let ControlResp::Latest { entries, floor, .. } = r.unwrap() else {
        panic!("not latest");
    };
    assert_eq!((entries, floor), (vec![], deleted));
    assert!(deleted > 7);
}

#[test]
fn a_format_1_snapshot_is_refused_naming_its_format() {
    // Why: format 1 (PCS1, no read order) was written only before read-order compaction
    //, by no release kept since (features/upgrade.feature). It is refused loudly,
    // naming what it is and what this node reads, never read as format 2.
    let mut b = b"PCS1".to_vec();
    b.extend_from_slice(&1u64.to_le_bytes());
    b.extend_from_slice(&1u16.to_le_bytes());
    b.extend_from_slice(b"k");
    b.extend_from_slice(&42u64.to_le_bytes()); // lsn
    b.extend_from_slice(&3u32.to_le_bytes());
    b.extend_from_slice(b"old");
    let c = crc32c::crc32c(&b);
    b.extend_from_slice(&c.to_le_bytes());
    let e = decode_snapshot(&b).unwrap_err().to_string();
    assert!(
        e.contains("format 1 (PCS1)") && e.contains("reads format 2"),
        "{e}"
    );
    let mut bad = b.clone();
    bad[0] = b'X';
    assert!(
        decode_snapshot(&bad).is_err(),
        "an unknown format is refused"
    );
}

/// streams.redb 12 (`summary::VERSION`): the compacted streams' snapshots are rows of its
/// `compact` table, committed as the rest of the database is; a node before kept each in
/// `<data_dir>/compact/<hex>.snap` (PCS2), which its first start carries in once
/// (`load_snapshots`, `Db::carry`).
mod carry {
    use super::*;
    use crate::summary::{CARRY_STEPS, Db};
    use proptest::prelude::*;

    fn compacted() -> impl Strategy<Value = Compacted> {
        let order = (any::<u64>(), "[a-z0-9-]{0,6}", any::<u64>(), any::<u64>());
        let entry = (
            order,
            any::<u64>(),
            prop::collection::vec(any::<u8>(), 0..4),
        );
        prop::collection::btree_map(prop::collection::vec(any::<u8>(), 0..4), entry, 0..4).prop_map(
            |m| {
                m.into_iter()
                    .map(|(k, (o, l, p))| (k, (o, l, Bytes::from(p))))
                    .collect()
            },
        )
    }

    /// The files a node before streams.redb 12 kept, as it wrote them.
    fn old_files(dir: &std::path::Path, snaps: &BTreeMap<String, Compacted>) {
        let files = snaps
            .iter()
            .map(|(s, m)| (snapshot_path(dir, s), encode_snapshot(m)));
        write_durably(&dir.join("compact"), files.collect()).unwrap();
    }

    fn db(dir: &std::path::Path, crash: Option<&'static str>) -> Db {
        Db::open(&dir.join("streams.redb"), 1 << 20)
            .unwrap()
            .with_failpoint(crash)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]
        /// Why: once retention dropped the segments that held a key, its snapshot is the only
        /// copy of its newest value. An upgrade carries each file into the table as it was (the
        /// row and the file decode to the same map), and a crash at any step of the carry
        /// (before its commit, after it, after the file's removal) is carried again, or found
        /// done, by the next start.
        #[test]
        fn pcs2_snapshots_carry_into_the_table_as_they_were_and_a_crash_at_any_step_recovers(
            snaps in prop::collection::btree_map("[a-z_]{1,6}", compacted(), 0..3),
            crash in prop::option::of(prop::sample::select(CARRY_STEPS.to_vec())),
        ) {
            let d = tempfile::tempdir().unwrap();
            let dir = d.path();
            old_files(dir, &snaps);
            let names = || snaps.keys().map(String::as_str);
            if crash.is_some() && !snaps.is_empty() {
                prop_assert!(load_snapshots(&db(dir, crash), dir, names()).is_err());
            }
            let db = db(dir, None);
            let got = load_snapshots(&db, dir, names()).unwrap();
            for (s, m) in &snaps {
                prop_assert!(!snapshot_path(dir, s).exists(), "{} carried once", s);
                prop_assert_eq!(&got[s], m);
                let row = db.snapshot(s).unwrap().expect("its row");
                prop_assert_eq!(&decode_snapshot(&row).unwrap(), m);
            }
            // (once: the next start finds nothing to carry, and the same)
            prop_assert_eq!(load_snapshots(&db, dir, names()).unwrap(), got);
        }
    }

    /// Why: a damaged file (a disk that acknowledged an fsync it did not keep) is the only
    /// copy of what retention dropped: starting without it would serve old values as newest.
    /// It is refused, naming the file, and stays where it is; nothing is carried.
    #[test]
    fn a_damaged_pcs2_snapshot_is_refused_loudly_and_kept() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path();
        let m: Compacted = [(b"k".to_vec(), ((1, "w".into(), 1, 0), 9, Bytes::from("v")))].into();
        old_files(dir, &[("kv".to_string(), m)].into());
        let p = snapshot_path(dir, "kv");
        let mut b = std::fs::read(&p).unwrap();
        let n = b.len();
        b[n / 2] ^= 1;
        std::fs::write(&p, &b).unwrap();
        let db = db(dir, None);
        let e = format!(
            "{:#}",
            load_snapshots(&db, dir, ["kv"].into_iter()).unwrap_err()
        );
        assert!(
            e.contains("damaged") && e.contains(&p.display().to_string()),
            "{e}"
        );
        assert!(p.exists(), "a refused file is kept");
        assert!(db.snapshot("kv").unwrap().is_none(), "nothing carried");
    }

    fn kv(dir: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.segment_size = 8 << 10;
        let compacted = StreamConfig {
            compacted: true,
            ..Default::default()
        };
        c.streams.insert("kv".into(), compacted);
        c
    }

    async fn put(node: &Arc<Node>, seq: u64, v: &[u8]) {
        let log = LogId {
            stream: "kv".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode_keyed(&log, seq, &[(seq, b"k", v)]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }

    fn row(node: &Node) -> Vec<(Vec<u8>, Bytes)> {
        let b = node.store.db().snapshot("kv").unwrap().expect("its row");
        let m = decode_snapshot(&b).unwrap();
        m.into_iter().map(|(k, (_, _, v))| (k, v)).collect()
    }

    /// Why: a retention pass writes the snapshots into the streams database, in one commit:
    /// no file of them is left beside it, a restart reads them back, and a write killed before
    /// its commit leaves the last one whole (the log holds what is newer).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_snapshot_is_a_row_of_the_streams_database_and_a_write_killed_before_its_commit_leaves_the_last()
     {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(kv(d.path())).await.unwrap();
        put(&node, 0, b"1").await;
        node.apply_retention().await.unwrap();
        assert!(!d.path().join("compact").exists(), "no snapshot file");
        assert_eq!(row(&node), vec![(b"k".to_vec(), Bytes::from("1"))]);
        put(&node, 1, b"2").await;
        node.store
            .db()
            .set_failpoint(Some("snapshots:before_commit"));
        assert!(node.apply_retention().await.is_err());
        node.store.db().set_failpoint(None);
        assert_eq!(row(&node), vec![(b"k".to_vec(), Bytes::from("1"))]);
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(node);
        let node = Node::open(kv(d.path())).await.unwrap();
        assert_eq!(node.latest("kv"), vec![(b"k".to_vec(), Bytes::from("2"))]);
    }

    /// Why: the snapshots live in streams.redb (12 on), so a node that lost the file and
    /// rebuilds it from a log retention already cut would serve its compacted streams without
    /// the keys it dropped, old values as newest. It is refused, saying so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rebuild_from_a_cut_log_with_a_compacted_stream_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let mut c = kv(d.path());
        c.retention_bytes = Some(16 << 10);
        let node = Node::open(c.clone()).await.unwrap();
        put(&node, 0, b"1").await;
        let log = LogId {
            stream: "filler".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..40 {
            let b = Batch::encode(&log, seq, &[(seq, &[0u8; 1000][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.apply_retention().await.unwrap();
        assert!(node.wal.reader.first_lsn() > 0, "retention cut the log");
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(node);
        let node = Node::open(c.clone()).await.unwrap();
        assert_eq!(node.latest("kv"), vec![(b"k".to_vec(), Bytes::from("1"))]);
        while Arc::strong_count(&node) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(node);
        std::fs::remove_file(d.path().join("streams.redb")).unwrap();
        let e = format!("{:#}", Node::open(c).await.err().expect("refused"));
        assert!(e.contains("streams.redb") && e.contains("compacted"), "{e}");
    }
}
