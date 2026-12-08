use super::*;

fn config(d: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(3, "z", d.into(), "tok".into());
    c.target_copies = 1;
    c
}

fn batch(epoch: u64, seq: u64) -> Bytes {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch,
    };
    Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
}

/// Why: a client asks a node which nodes hold a stream, and a gateway what a key opens. A
/// node alone holds every stream and keeps no control plane: it names itself, and takes
/// no key, rather than refuse either. It says its dedup window too, by which a consumer
/// skips a later copy of an id.
#[tokio::test]
async fn a_node_alone_names_itself_for_every_stream_and_takes_no_key() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    (c.dedup_window_ms, c.dedup_max_entries) = (Some(60_000), 7);
    let node = Node::open(c).await.unwrap();
    let scope = Control::Scope { token: "k".into() };
    let said = node.control(scope, Ident::Client).await.unwrap();
    assert!(
        matches!(said, ControlResp::Scope { scope: None }),
        "{said:?}"
    );
    let nodes = Control::Nodes { stream: "s".into() };
    let ControlResp::Nodes { nodes, dedup } = node.control(nodes, Ident::Client).await.unwrap()
    else {
        panic!("not a list of nodes");
    };
    let me = Member {
        id: 3,
        domain: "z".into(),
        addr: String::new(),
    };
    assert_eq!((nodes, dedup), (vec![me], Some((60_000, 7))));
}

/// Why: a client told "rejected" gives up and one told "unknown" retries. A node alone
/// rejects what its copy can never take (too short to carry a CRC, or of a writer's epoch
/// it has closed), and answers "unknown" when its log failed to sync the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_alone_is_rejected_or_unknown_by_what_its_copy_says() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let short = node.append(1, Bytes::from_static(b"ab")).await;
    assert_eq!((short.status, short.crc), (AckStatus::Rejected, 0));
    assert!(node.append(1, batch(2, 0)).await.is_success());
    let closed = node.append(1, batch(1, 0)).await;
    assert_eq!(
        closed.status,
        AckStatus::Rejected,
        "epoch 1 of the writer is closed"
    );
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.storage_failpoints.fail_data_sync_after = Some(0);
    let node = Node::open(c).await.unwrap();
    assert_eq!(node.append(1, batch(1, 0)).await.status, AckStatus::Unknown);
}

/// Why: a retry that finds its batch's first write pending waits for that write (batch
/// identity: a byte-identical retry is a duplicate). If the write fails, nothing holds the
/// batch: the retry writes it itself, never acknowledged as a duplicate of bytes no log has
/// (ack means durable), and on a log that can no longer sync it is refused as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_waiting_on_a_write_that_fails_is_not_a_duplicate() {
    for sync_fails in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        if sync_fails {
            c.storage_failpoints.fail_data_sync_after = Some(0);
        }
        let node = Node::open(c).await.unwrap();
        let b = Batch::parse(batch(1, 0)).unwrap();
        // the first attempt's write, out
        assert!(matches!(node.store.reserve(&b), Reserve::New));
        let mut retry = Box::pin(node.store_local(&b, true));
        let waits = tokio::time::timeout(Duration::ZERO, &mut retry).await;
        assert!(waits.is_err(), "the retry waits on the pending write");
        node.store.mark_failed(&b.id);
        match retry.await {
            Ok(Local::Stored) => assert!(!sync_fails, "stored on a log that cannot sync"),
            Err(_) => assert!(sync_fails, "refused on a log that syncs"),
            Ok(_) => panic!("a duplicate or a refusal: not written by the retry"),
        }
        assert_eq!(node.store.has(&b.id, b.ident()), !sync_fails);
    }
}
