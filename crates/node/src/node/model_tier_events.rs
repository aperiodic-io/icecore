#![cfg(feature = "agents")]

use super::*;
use crate::extents::{Encoder, Extents};

/// The class's age limit.
const AGE: u64 = 3_600_000;

fn log(w: usize) -> LogId {
    LogId {
        stream: format!("acme/s{w}"),
        writer: "agent".into(),
        epoch: 1,
    }
}

fn request(w: usize, i: usize) -> Vec<u8> {
    let head = format!("{{\"session\":{w},\"call\":{i},\"messages\":[");
    let body: Vec<u8> = (0..i * 300 + 200).map(|j| (j * 7 + w) as u8).collect();
    [head.as_bytes(), &body, b"]}"].concat()
}

async fn ask(node: &Arc<Node>, c: &Control) -> Result<Frame> {
    let body = Bytes::from(serde_json::to_vec(c).unwrap());
    node.handle(Frame::new(Kind::Control, 1, body), Ident::Client)
        .await
}

/// Why (the Tiered model, `reads`, with extents: the design notes, 8): an event
/// of a tier session off the node's disk is rebuilt from its log's chunks in the object
/// store, from its arena's start, byte for byte; with the store away it is refused, to be
/// asked again, never answered as gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tier_session_s_events_are_rebuilt_from_the_object_store() {
    let (data, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    let o = serde_json::json!({ "url": format!("file://{}", store.path().display()) });
    c.object_store = Some(serde_json::from_value(o).unwrap());
    let class = StreamConfig {
        retention_ms: Some(AGE),
        extents: true,
        tier: true,
        ..Default::default()
    };
    c.streams.insert("acme/*".into(), class);
    let node = Node::open(c).await.unwrap();
    let mut enc = Encoder::new(Extents {
        reset_events: 5,
        ..Default::default()
    });
    let mut events = vec![];
    for seq in 0..8u64 {
        let event = request(0, seq as usize);
        let stored = enc.encode(seq, &event).unwrap();
        let chunk: Vec<_> = crate::chunks::chunks(&stored, crate::chunks::CHUNK_BYTES).collect();
        let b = Batch::encode(&log(0), seq, &[(seq, &chunk[0][..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        events.push(event);
    }
    node.upload_pass().await.unwrap();
    // held whole on the node, an event asks the store nothing
    node.uploader
        .as_ref()
        .unwrap()
        .packer
        .faults
        .lock()
        .get_down = true;
    let f = ask(
        &node,
        &Control::ReadEvent {
            log: log(0),
            seq: 7,
        },
    )
    .await
    .unwrap();
    assert!(f.body[..] == events[7][..]);
    node.uploader
        .as_ref()
        .unwrap()
        .packer
        .faults
        .lock()
        .get_down = false;
    node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
        .await
        .unwrap();
    assert!(node.store.trimmed(&log(0), 7), "off the disk");
    for seq in [0, 6, 7] {
        let f = ask(&node, &Control::ReadEvent { log: log(0), seq })
            .await
            .unwrap();
        assert_eq!(f.kind, Kind::Batches, "{seq}: {:?}", f.body);
        assert!(f.body[..] == events[seq as usize][..], "{seq}");
    }
    node.uploader.as_ref().unwrap().packer.faults.lock().down = true;
    let e = ask(
        &node,
        &Control::ReadEvent {
            log: log(0),
            seq: 6,
        },
    )
    .await
    .unwrap_err();
    assert!(format!("{e:#}").contains("try again"), "{e:#}");
    // deleted, it is gone, and the store is not asked (its packs may be gone already)
    node.delete_stream("acme/s0").await.unwrap_err();
    node.uploader.as_ref().unwrap().packer.faults.lock().down = false;
    node.delete_stream("acme/s0").await.unwrap();
    node.uploader
        .as_ref()
        .unwrap()
        .packer
        .faults
        .lock()
        .get_down = true;
    let f = ask(
        &node,
        &Control::ReadEvent {
            log: log(0),
            seq: 6,
        },
    )
    .await
    .unwrap();
    assert_eq!(f.kind, Kind::ControlResp, "{:?}", f.body);
    // a log at the floor's epoch is not deleted (`Store::floor`: below it): its events
    // off the disk are read from the store
    node.uploader
        .as_ref()
        .unwrap()
        .packer
        .faults
        .lock()
        .get_down = false;
    let floor = node.delete_stream("acme/s0").await.unwrap();
    let after = LogId {
        epoch: floor,
        ..log(0)
    };
    let event = request(0, 0);
    let stored = Encoder::new(Extents::default()).encode(0, &event).unwrap();
    let chunk: Vec<_> = crate::chunks::chunks(&stored, crate::chunks::CHUNK_BYTES).collect();
    let b = Batch::encode(&after, 0, &[(0, &chunk[0][..])]).unwrap();
    assert!(node.append(1, b).await.is_success());
    node.upload_pass().await.unwrap();
    node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
        .await
        .unwrap();
    assert!(node.store.trimmed(&after, 0), "off the disk");
    let f = ask(&node, &Control::ReadEvent { log: after, seq: 0 })
        .await
        .unwrap();
    assert_eq!(f.kind, Kind::Batches, "{:?}", f.body);
    assert!(f.body[..] == event[..]);
}

/// Why: a restore says where a log begins (`begin_at`): the log's floor is raised there,
/// once; at sequence 0 a log begins where it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_says_where_a_log_begins_once() {
    let data = tempfile::tempdir().unwrap();
    let node = Node::open(NodeConfig::single(0, "a", data.path().into(), "tok".into()))
        .await
        .unwrap();
    let b = Batch::encode(&log(0), 10, &[(10, b"x")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    assert!(!node.begin_at(&log(0), 0).await.unwrap());
    assert!(node.begin_at(&log(0), 10).await.unwrap());
    assert!(node.store.trimmed(&log(0), 9), "begins at 10");
    assert!(!node.begin_at(&log(0), 10).await.unwrap(), "once");
    // before it, with no store to read, an event is gone
    let f = ask(
        &node,
        &Control::ReadEvent {
            log: log(0),
            seq: 5,
        },
    )
    .await
    .unwrap();
    assert_eq!(f.kind, Kind::ControlResp, "{:?}", f.body);
}
