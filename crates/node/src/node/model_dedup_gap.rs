use super::*;

fn config(dir: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    c.target_copies = 1;
    c.dedup_window_ms = Some(300_000);
    c
}

fn keyed(w: &str, epoch: u64, seq: u64, key: &[u8]) -> Bytes {
    let log = LogId {
        stream: "s".into(),
        writer: w.into(),
        epoch,
    };
    Batch::encode_keyed(&log, seq, &[(seq, key, &b"v"[..])]).unwrap()
}

/// The keys a reader reads, sorted.
fn read(node: &Node) -> Vec<Vec<u8>> {
    let (bs, _) = node
        .store
        .read_cursor("s", &Cursor::new(), 1 << 20)
        .unwrap();
    let mut ks: Vec<Vec<u8>> = (bs.iter().map(|b| Batch::parse(b.clone()).unwrap()))
        .flat_map(|b| b.keys().flatten().map(<[u8]>::to_vec).collect::<Vec<_>>())
        .collect();
    ks.sort();
    ks
}

async fn append(node: &Arc<Node>, b: Bytes) {
    assert!(node.append(1, b).await.is_success());
}

/// Why: an event acked and never read is lost. `p`'s `y`, stored past a gap, held its id
/// in the window, so `p`'s resend of it in a newer epoch was dropped as its duplicate and
/// acked. A writer's newer epoch releases the ids of its older epochs' batches past
/// their gaps (the model's `release`): the resend is read, and a later copy is still
/// dropped. Until then the stranded copy keeps its id (its gap may yet fill).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_stranded_past_a_gap_is_read_once_its_writer_resends_it_in_a_newer_epoch() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 1, b"y")).await;
    append(&node, keyed("q", 1, 0, b"y")).await;
    assert_eq!(
        read(&node),
        Vec::<Vec<u8>>::new(),
        "y past p's gap, q's y dropped"
    );
    append(&node, keyed("p", 2, 0, b"x")).await;
    append(&node, keyed("p", 2, 1, b"y")).await;
    assert_eq!(read(&node), [b"x".to_vec(), b"y".to_vec()]);
    append(&node, keyed("q", 1, 1, b"y")).await;
    assert_eq!(
        read(&node),
        [b"x".to_vec(), b"y".to_vec()],
        "a later copy is dropped"
    );
}

/// Why: the writer's newest epoch here counts only durable batches, so each batch of the
/// newer epoch arriving before the first is durable released again, taking the id its own
/// readable resend had just claimed: a third copy then got in (an earlier change's review). Once per
/// epoch; and not a log whose gap batch is still on its way (it may yet fill the gap).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_newer_epoch_releases_once_and_never_a_gap_still_filling() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 1, b"y")).await;
    let log = |w: &str, epoch| LogId {
        stream: "s".into(),
        writer: w.into(),
        epoch,
    };
    assert_eq!(node.store.stranded_by(&log("p", 2)).len(), 1);
    assert_eq!(
        node.store.stranded_by(&log("p", 2)),
        vec![],
        "released once"
    );
    // q's gap batch reserved, not yet durable
    let gap = Batch::parse(keyed("q", 1, 0, b"x")).unwrap();
    assert!(matches!(node.store.reserve(&gap), Reserve::New));
    append(&node, keyed("q", 1, 1, b"z")).await;
    assert_eq!(
        node.store.stranded_by(&log("q", 2)),
        vec![],
        "its gap may fill"
    );
}

/// Why: a restart rebuilds the window from the log, the stranded batch included. Once the
/// writer's newer epoch is stored, the rebuild leaves the stranded batch's ids out, or the
/// resend after the restart is dropped as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_keeps_a_stranded_event_s_id_released() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 1, b"y")).await;
    append(&node, keyed("p", 2, 0, b"x")).await;
    node.shutdown().await;
    drop(node);
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 2, 1, b"y")).await;
    assert_eq!(read(&node), [b"x".to_vec(), b"y".to_vec()]);
    // a later epoch releases nothing of the resend's, read where it is
    node.shutdown().await;
    drop(node);
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 3, 0, b"w")).await;
    append(&node, keyed("q", 1, 0, b"y")).await;
    let want: Vec<Vec<u8>> = vec![b"w".to_vec(), b"x".to_vec(), b"y".to_vec()];
    assert_eq!(read(&node), want);
}
