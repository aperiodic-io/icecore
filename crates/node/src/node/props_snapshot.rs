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
