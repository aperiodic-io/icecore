//! `max_writer_logs_per_stream` (docs/MEMORY.md finding 8) against a reference that takes the
//! same steps: the stream's live writer logs, a set.

use super::*;
use proptest::prelude::*;
use std::collections::BTreeSet;

const CAP: u64 = 2;

#[derive(Clone, Debug)]
enum Op {
    /// A client's append of the writer's next batch.
    Client(u8),
    /// A peer's copy, or repair, of the writer's next batch (`store_local`).
    Copy(u8, bool),
    /// A client's retry of the `n`th batch stored, byte for byte.
    Retry(usize),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u8..4).prop_map(Op::Client),
        (0u8..4, any::<bool>()).prop_map(|(w, f)| Op::Copy(w, f)),
        any::<usize>().prop_map(Op::Retry),
    ]
}

async fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.max_writer_logs_per_stream = CAP;
    let node = Node::open(c).await.unwrap();
    // the reference: the logs the stream holds, each writer's next sequence, what is stored
    let (mut live, mut next, mut stored) = (BTreeSet::new(), [0u64; 4], vec![]);
    for op in ops {
        match op {
            Op::Client(w) => {
                let log = LogId {
                    stream: "s".into(),
                    writer: format!("w{w}"),
                    epoch: 1,
                };
                let b = Batch::encode(&log, next[w as usize], &[(1, b"x")]).unwrap();
                let opens = !live.contains(&w);
                let ack = node.append(1, b.clone()).await;
                if opens && live.len() as u64 >= CAP {
                    // one log too many: refused, nothing stored
                    prop_assert_eq!(ack.status, AckStatus::Rejected, "{} at {:?}", w, live);
                } else {
                    prop_assert!(ack.is_success(), "{} at {:?}: {:?}", w, live, ack);
                    live.insert(w);
                    next[w as usize] += 1;
                    stored.push(b);
                }
            }
            Op::Copy(w, fenced) => {
                let log = LogId {
                    stream: "s".into(),
                    writer: format!("w{w}"),
                    epoch: 1,
                };
                let b = Batch::encode(&log, next[w as usize], &[(1, b"x")]).unwrap();
                // a copy of what another node accepted: never refused by the cap
                let got = node
                    .store_local(&Batch::parse(b.clone()).unwrap(), fenced)
                    .await;
                prop_assert!(matches!(got, Ok(Local::Stored)), "{} at {:?}", w, live);
                live.insert(w);
                next[w as usize] += 1;
                stored.push(b);
            }
            Op::Retry(n) if !stored.is_empty() => {
                // a byte-identical retry of a batch stored: a duplicate, at the cap or past it
                let b = stored[n % stored.len()].clone();
                let ack = node.append(1, b).await;
                prop_assert!(ack.is_success(), "retry at {:?}: {:?}", live, ack);
            }
            Op::Retry(_) => {}
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Why: one stream of many writer logs is in RAM whole (finding 8). A client may open
    /// logs up to `max_writer_logs_per_stream`, and past it its append is refused before any
    /// side effect; a log the stream holds takes more, a retry of what is stored is a
    /// duplicate, and a copy of what another node accepted is never refused, so the cap
    /// never drops an acknowledged batch.
    #[test]
    fn a_stream_opens_writer_logs_up_to_its_cap_and_refuses_no_retry_or_copy(
        ops in prop::collection::vec(op(), 1..16),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(run(ops))?;
    }
}
