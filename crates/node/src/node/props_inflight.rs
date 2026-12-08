use super::*;
use proptest::prelude::*;

fn zeros(writer: &str, raw: usize) -> Bytes {
    let log = LogId {
        stream: "s".into(),
        writer: writer.into(),
        epoch: 1,
    };
    Batch::encode_compressed(&log, 0, &[(0, b"", &vec![0; raw][..])]).unwrap()
}

proptest! {
    /// Why: a client's compressed batches are decompressed before they are acknowledged
    /// (`client_refuses`), so its append is charged their raw lengths, in one batch or a
    /// frame of them; a peer's are not decompressed, and nothing else is charged.
    #[test]
    fn a_client_s_append_is_charged_its_compressed_batches_raw_lengths(
        raws in prop::collection::vec((0usize..5000, any::<bool>()), 1..4),
        peer in any::<bool>(),
    ) {
        let batches: Vec<Bytes> = (raws.iter().enumerate())
            .map(|(i, &(raw, z))| match z {
                true => zeros(&format!("w{i}"), raw),
                false => batch("s", &format!("w{i}"), 0, raw.max(1)),
            })
            .collect();
        let ident = if peer { Ident::Peer(1, 0) } else { Ident::Client };
        let raw = |n: usize| if peer { 0 } else { n };
        let all: usize = raws.iter().filter(|r| r.1).map(|r| r.0).sum();
        let one = Frame::new(Kind::Append, 1, encode_append(1, &batches[0]));
        prop_assert_eq!(decompressed_bytes(&one, ident), raw(if raws[0].1 { raws[0].0 } else { 0 }));
        let appends: Vec<Bytes> = batches.iter().map(|b| encode_append(1, b)).collect();
        let many = Frame::new(Kind::AppendMany, 1, encode_append_many(&appends));
        prop_assert_eq!(decompressed_bytes(&many, ident), raw(all));
        let other = Frame::new(Kind::Replicate, 1, encode_replicate(1, &batches[0]));
        prop_assert_eq!(decompressed_bytes(&other, ident), 0);
    }
}

fn batch(stream: &str, writer: &str, seq: u64, size: usize) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: 1,
    };
    Batch::encode(&log, seq, &[(seq, &vec![1; size][..])]).unwrap()
}

/// Why: as `props_memory::compressed_appends_in_flight_are_charged_their_raw_length`
/// (icecore-cluster) over TCP, on one connection: while its fsync waits, a client's
/// compressed append holds its frame and what its block decompresses to, and gives it all
/// back once answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compressed_append_holds_its_frame_and_its_raw_length_until_answered() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    (c.segment_size, c.inflight_bytes) = (4 << 20, 8 << 20);
    let hold = Arc::new(std::sync::Mutex::new(()));
    c.storage_failpoints.hold_data_sync = Some(hold.clone());
    let node = Node::open(c).await.unwrap();
    let (client, server) = tokio::io::duplex(1 << 20);
    let (sr, sw) = tokio::io::split(server);
    tokio::spawn(node.clone().serve_conn(Box::new(sr), Box::new(sw), None));
    let (mut cr, mut cw) = tokio::io::split(client);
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
    let hello = serde_json::to_vec(&hello).unwrap().into();
    send(Frame::new(Kind::Hello, 1, hello)).await;
    let mut buf = BytesMut::new();
    crate::rpc::read_frame(&mut cr, &mut buf).await.unwrap();
    // (a batch that is not compressed holds its frame alone, and is answered)
    send(Frame::new(
        Kind::Append,
        2,
        encode_append(1, &batch("s", "v", 0, 64)),
    ))
    .await;
    let f = crate::rpc::read_frame(&mut cr, &mut buf)
        .await
        .unwrap()
        .unwrap();
    assert!(Ack::decode(f.body).unwrap().is_success());
    // (the syncs held on a thread of their own until the test lets go)
    let (go, gone) = std::sync::mpsc::channel::<()>();
    let (held, holding) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let _g = hold.lock().unwrap();
        held.send(()).unwrap();
        let _ = gone.recv();
    });
    holding.recv().unwrap();
    let raw = 1 << 20;
    let body = encode_append(1, &zeros("w", raw));
    let want = 13 + body.len() + raw;
    send(Frame::new(Kind::Append, 3, body)).await;
    let until = |want: (usize, usize)| {
        let node = node.clone();
        tokio::time::timeout(Duration::from_secs(10), async move {
            while node.admitted_bytes() != want {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let _ = until((want, 0)).await;
    assert_eq!(node.admitted_bytes(), (want, 0));
    go.send(()).unwrap();
    holder.join().unwrap();
    let f = crate::rpc::read_frame(&mut cr, &mut buf)
        .await
        .unwrap()
        .unwrap();
    assert!(Ack::decode(f.body).unwrap().is_success());
    let _ = until((0, 0)).await;
    assert_eq!(node.admitted_bytes(), (0, 0), "all of it is given back");
}
