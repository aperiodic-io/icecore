use super::*;

use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig { cases: 6, ..ProptestConfig::default() })]

    /// Why: SIGTERM failed every request in flight (`_exit(0)`, the pre-release audit's
    /// P1): a client then retried what may have been stored, or gave up on it.
    #[test]
    fn every_request_taken_before_a_drain_is_answered_before_its_connection_closes(
        taken in 1u64..5,
    ) {
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.target_copies = 1;
        let (free, addr) = crate::test_util::reserve();
        c.listen_tcp = Some(addr);
        let hold = Arc::new(std::sync::Mutex::new(()));
        c.storage_failpoints.hold_data_sync = Some(hold.clone());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let node = Node::start(c).await.unwrap();
            drop(free);
            let s = tokio::net::TcpStream::connect(addr).await.unwrap();
            let (mut cr, mut cw) = s.into_split();
            let mut buf = BytesMut::new();
            let mut send = async |f: Frame| {
                let mut out = BytesMut::new();
                f.encode_into(&mut out);
                tokio::io::AsyncWriteExt::write_all(&mut cw, &out).await.unwrap();
            };
            let hello = Hello {
                token: "tok".into(),
                node_id: None,
                incarnation: None,
                protocol: None,
            };
            send(Frame::new(Kind::Hello, 1, serde_json::to_vec(&hello).unwrap().into()))
                .await;
            crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap().unwrap();
            // (the appends wait in the log's sync, held on a thread of its own)
            let (go, gone) = std::sync::mpsc::channel::<()>();
            let (held, holding) = std::sync::mpsc::channel();
            let holder = std::thread::spawn(move || {
                let _g = hold.lock().unwrap();
                held.send(()).unwrap();
                let _ = gone.recv();
            });
            holding.recv().unwrap();
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let mut want = 0;
            for seq in 0..taken {
                let b = Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
                let body = encode_append(1, &b);
                want += 13 + body.len();
                send(Frame::new(Kind::Append, 10 + seq, body)).await;
            }
            for _ in 0..2000 {
                if node.admitted_bytes().0 == want {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            prop_assert_eq!(node.admitted_bytes().0, want, "taken, all of them");
            let drained = tokio::spawn({
                let node = node.clone();
                async move { node.drain().await }
            });
            // (a connection after the drain began is refused: the listener is gone)
            let mut refused = false;
            for _ in 0..100 {
                if tokio::net::TcpStream::connect(addr).await.is_err() {
                    refused = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            prop_assert!(refused, "a connection was taken while the node drained");
            prop_assert!(!drained.is_finished(), "drained with requests in flight");
            // (a request sent once the drain began is not taken: never answered)
            let late = Batch::encode(&log, taken, &[(taken, &b"x"[..])]).unwrap();
            send(Frame::new(Kind::Append, 10 + taken, encode_append(1, &late))).await;
            go.send(()).unwrap();
            holder.join().unwrap();
            let mut answered = std::collections::BTreeSet::new();
            for _ in 0..taken {
                let f = crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap().unwrap();
                prop_assert!(Ack::decode(f.body).unwrap().is_success());
                answered.insert(f.req_id);
            }
            prop_assert_eq!(answered, (10..10 + taken).collect::<std::collections::BTreeSet<_>>());
            // (and the connection ends there, at the end of a frame: not reset)
            let after = crate::rpc::read_frame(&mut cr, &mut buf).await;
            prop_assert!(matches!(after, Ok(None)), "{:?}", after);
            let ended = tokio::time::timeout(Duration::from_secs(10), drained).await;
            prop_assert!(ended.is_ok(), "the drain did not end with its connections");
            Ok(())
        })?;
    }
}

/// Why: a socket closed with bytes it has not read is reset, and the reset throws away
/// what it had not yet sent: a client that sent a frame once the drain began, and reads
/// its answer only after (its socket's window smaller than the answer), lost the end of an
/// answer the node wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_reads_its_answer_after_the_drain_gets_it_whole() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.target_copies = 1;
    let (free, addr) = crate::test_util::reserve();
    let (free_metrics, metrics) = crate::test_util::reserve();
    (c.listen_tcp, c.listen_metrics) = (Some(addr), Some(metrics));
    let node = Node::start(c).await.unwrap();
    drop((free, free_metrics));
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // (an answer larger than the client's window, smaller than the node's buffer)
    let b = Batch::encode(&log, 0, &[(0, &[7; 12 << 10][..])]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let s = tokio::net::TcpSocket::new_v4().unwrap();
    s.set_recv_buffer_size(4 << 10).unwrap();
    let (mut cr, mut cw) = s.connect(addr).await.unwrap().into_split();
    let mut send = async |f: Frame| {
        let mut out = BytesMut::new();
        f.encode_into(&mut out);
        tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
            .await
            .unwrap();
    };
    let hello = Hello {
        token: "tok".into(),
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    send(Frame::new(
        Kind::Hello,
        1,
        serde_json::to_vec(&hello).unwrap().into(),
    ))
    .await;
    let mut buf = BytesMut::new();
    crate::rpc::read_frame(&mut cr, &mut buf)
        .await
        .unwrap()
        .unwrap();
    let read = Control::ReadCursor {
        stream: "s".into(),
        cursor: vec![],
        max_bytes: 1 << 20,
        times: false,
    };
    let read = || Bytes::from(serde_json::to_vec(&read).unwrap());
    send(Frame::new(Kind::Control, 2, read())).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let drained = tokio::spawn({
        let node = node.clone();
        async move { node.drain().await }
    });
    while tokio::net::TcpStream::connect(addr).await.is_ok() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // (a frame once the drain began: not taken)
    send(Frame::new(Kind::Control, 3, read())).await;
    let synced = tokio::time::timeout(Duration::from_secs(10), drained)
        .await
        .expect("drained")
        .unwrap();
    assert!(synced.is_ok(), "{synced:?}");
    // (the metrics port closes with the rest)
    assert!(tokio::net::TcpStream::connect(metrics).await.is_err());
    let f = crate::rpc::read_frame(&mut cr, &mut buf).await;
    let f = f.expect("the answer, whole").expect("an answer");
    assert_eq!((f.kind, f.req_id), (Kind::Batches, 2));
    let after = crate::rpc::read_frame(&mut cr, &mut buf).await;
    assert!(matches!(after, Ok(None)), "{after:?}");
}

/// Why: the drain's last step syncs the log, so that what write caching acknowledged is on
/// the node's disk too; a sync that fails is a storage fault (the node exits 70 and
/// recovers), not a clean stop.
#[tokio::test]
async fn a_drain_whose_log_does_not_sync_says_so() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.target_copies = 1;
    c.storage_failpoints.fail_data_sync_after = Some(0);
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
    assert!(!node.append(1, b).await.is_success(), "its sync failed");
    assert!(node.drain().await.is_err());
}
