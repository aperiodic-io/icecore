//! `compacted_stream_bytes_max` (docs/MEMORY.md finding 10) against a reference that
//! takes the same steps: a compacted stream's newest value of each key, and their bytes.

use super::*;
use proptest::prelude::*;
use std::collections::BTreeMap;

const CAP: u64 = 24;

#[derive(Clone, Debug)]
enum Op {
    /// A client's put of key `k` with a value of `n` bytes.
    Put(u8, usize),
    /// A peer's copy, or repair, of the same (`store_local`).
    Copy(u8, usize, bool),
    /// A client's retry of the `i`th batch stored, byte for byte.
    Retry(usize),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u8..4, 0usize..10).prop_map(|(k, n)| Op::Put(k, n)),
        (0u8..4, 0usize..10, any::<bool>()).prop_map(|(k, n, f)| Op::Copy(k, n, f)),
        any::<usize>().prop_map(Op::Retry),
    ]
}

async fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.compacted_stream_bytes_max = CAP;
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    c.streams.insert("s".into(), compacted);
    let node = Node::open(c).await.unwrap();
    // the reference: each key's value length (one byte of key), and what is stored
    let (mut held, mut stored, mut seq) = (BTreeMap::<u8, usize>::new(), vec![], 0u64);
    let bytes = |h: &BTreeMap<u8, usize>| h.values().map(|n| 1 + *n as u64).sum::<u64>();
    for op in ops {
        let batch = |k: u8, n: usize, seq: u64| {
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            Batch::encode_keyed(&log, seq, &[(seq + 1, &[k][..], &vec![7u8; n][..])]).unwrap()
        };
        match op {
            Op::Put(k, n) => {
                let b = batch(k, n, seq);
                let grows = 1 + n as u64 > held.get(&k).map_or(0, |m| 1 + *m as u64);
                let mut after = held.clone();
                after.insert(k, n);
                let ack = node.append(1, b.clone()).await;
                if grows && bytes(&after) > CAP {
                    // growth past the cap: refused, nothing stored
                    prop_assert_eq!(ack.status, AckStatus::Rejected, "{} {} at {:?}", k, n, held);
                } else {
                    prop_assert!(ack.is_success(), "{} {} at {:?}: {:?}", k, n, held, ack);
                    held = after;
                    seq += 1;
                    stored.push(b);
                }
            }
            Op::Copy(k, n, fenced) => {
                // a copy of what another node accepted: never refused by the cap
                let b = batch(k, n, seq);
                let got = node
                    .store_local(&Batch::parse(b.clone()).unwrap(), fenced)
                    .await;
                prop_assert!(
                    matches!(got, Ok(Local::Stored)),
                    "copy {} {} at {:?}",
                    k,
                    n,
                    held
                );
                held.insert(k, n);
                seq += 1;
                stored.push(b);
            }
            Op::Retry(i) if !stored.is_empty() => {
                // a byte-identical retry of a batch stored: a duplicate, at the cap or past it
                let ack = node.append(1, stored[i % stored.len()].clone()).await;
                prop_assert!(ack.is_success(), "retry at {:?}: {:?}", held, ack);
            }
            Op::Retry(_) => {}
        }
        // the map serves what the reference holds, at or past the cap
        let got: BTreeMap<u8, usize> = (node.latest("s").into_iter())
            .map(|(k, v)| (k[0], v.len()))
            .collect();
        prop_assert_eq!(&got, &held);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Why: a compacted stream's newest values are all in RAM, its snapshot written whole
    /// (finding 10). A client's put that would grow the map past
    /// `compacted_stream_bytes_max` is refused before any side effect; one that does not
    /// grow it (a value no longer than the one it replaces), a retry of what is stored, and a
    /// copy of what another node accepted are never refused, so a map past the cap (a copy's,
    /// or one from before the cap) still serves and only shrinks or holds.
    #[test]
    fn a_compacted_stream_grows_up_to_its_cap_and_refuses_no_retry_shrink_or_copy(
        ops in prop::collection::vec(op(), 1..16),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(run(ops))?;
    }
}

/// Why: the cap is what a stream may hold: a put that fills the map to exactly
/// `compacted_stream_bytes_max` is taken, and only a byte past it refused.
#[test]
fn a_put_that_fills_the_map_to_its_cap_exactly_is_taken() {
    // 10 + 10 + 4 bytes of key and value: the cap (24); one more byte, refused
    let ops = vec![Op::Put(0, 9), Op::Put(1, 9), Op::Put(2, 3), Op::Put(3, 0)];
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(run(ops)).unwrap();
}

/// Why: a stream given up (the cluster's `Compact::clear`) holds nothing, and counts nothing
/// against its cap if it comes back.
#[test]
fn a_cleared_map_holds_and_counts_nothing() {
    let order = (1, "w".to_string(), 1, 0);
    let map = Compacted::from([(b"k".to_vec(), (order, 0, Bytes::from_static(b"vvv")))]);
    let mut m = Compact::new(map);
    assert_eq!((m.len(), m.bytes()), (1, 4));
    m.clear();
    assert_eq!((m.len(), m.bytes()), (0, 0));
}

/// Why: `Latest` answers a compacted stream's map in one frame; past `MAX_FRAME_BYTES` the
/// answer was never read (a frame too long for the client). It says why instead, and the
/// stream is still read from a consumer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn latest_past_one_frame_says_to_read_the_stream_from_a_consumer() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    c.streams.insert("s".into(), compacted);
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // 6 MiB of values: at about four bytes of JSON a byte, past a 16 MiB frame
    let v = vec![7u8; 64 << 10];
    for seq in 0..96u64 {
        let k = seq.to_be_bytes();
        let b = Batch::encode_keyed(&log, seq, &[(seq + 1, &k[..], &v[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    let latest = Control::Latest { stream: "s".into() };
    let e = node.control(latest, Ident::Client).await.unwrap_err();
    assert!(
        format!("{e:#}").contains("read the stream from a consumer"),
        "{e:#}"
    );
}

proptest! {
    /// Why: `Latest` refuses an answer past one frame by its estimate (`latest_bytes`) before
    /// building it. Under the JSON an entry takes, an answer too long for its client would be
    /// sent; far over, a stream whose answer fits would be refused.
    #[test]
    fn latest_bytes_bounds_an_entry_of_the_answer_closely(
        k in proptest::collection::vec(any::<u8>(), 0..64),
        p in proptest::collection::vec(any::<u8>(), 0..64),
        writer in "[A-Za-z0-9_./-]{0,64}",
        (t, e, s) in any::<(u64, u64, u64)>(),
    ) {
        let json = |n: usize| {
            let r = ControlResp::Latest {
                entries: vec![(k.clone(), p.clone()); n],
                order: vec![(t, writer.clone(), e, s); n],
                floor: u64::MAX,
            };
            serde_json::to_vec(&r).unwrap().len() as u64
        };
        let real = json(1) - json(0);
        let est = super::rpc::latest_bytes(&k, &p, &writer);
        prop_assert!(real <= est, "{real} > {est}");
        prop_assert!(est <= 2 * real + 200, "{est} far past {real}");
    }
}
