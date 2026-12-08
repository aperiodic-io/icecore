use super::*;
use proptest::prelude::*;

fn batch(seq: u64) -> Bytes {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::encode(&log, seq, &[(seq, &[7; 100][..])]).unwrap()
}

async fn append(node: &Arc<LocalNode>, seq: u64) -> Ack {
    let f = Frame::new(Kind::Append, 1, encode_append(1, &batch(seq)));
    Ack::decode(node.serve_write(f, Ident::Client).await.unwrap().body).unwrap()
}

fn metric(node: &LocalNode, name: &str) -> u64 {
    let m = node.metrics();
    (m.lines())
        .find_map(|l| l.strip_prefix(name)?.trim().parse().ok())
        .unwrap_or_else(|| panic!("{name} in {m}"))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    /// Why: a full disk is fatal to the log, so the node refuses a client's append while
    /// the volume's free bytes are under the reserve, before any side effect and with the
    /// answer a client retries (`Unknown`, no copy), or while the memory available is
    /// under its own; it takes the retry once there is room again, and `/metrics` says
    /// what it refused and why.
    #[test]
    fn a_client_s_append_is_refused_under_the_reserve_and_taken_once_there_is_room(
        frees in prop::collection::vec((0..4096u64, 0..4096u64), 1..6),
    ) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let d = tempfile::tempdir().unwrap();
            let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
            (c.disk_reserve_bytes, c.memory_reserve_bytes) = (Some(2048), Some(2048));
            c.segment_size = 1 << 20;
            let node = Arc::new(LocalNode::open(c).await.unwrap());
            let (mut seq, mut refused) = (0, [0u64; 2]);
            for (free, memory) in frees {
                node.free_seen.store(free, Ordering::Relaxed);
                node.look(Some(memory));
                let short = if free < 2048 { Some(0) } else { (memory < 2048).then_some(1) };
                let closed = |r: &str| metric(&node, &format!("icecore_write_gate_closed{{resource=\"{r}\"}}"));
                prop_assert_eq!(closed("disk"), (free < 2048) as u64);
                prop_assert_eq!(closed("memory"), (short == Some(1)) as u64);
                let ack = append(&node, seq).await;
                match short {
                    Some(r) => {
                        prop_assert_eq!((ack.status, ack.copies), (AckStatus::Unknown, 0));
                        prop_assert!(node.store.ids(&batch_log(), seq, 10).unwrap().is_empty(), "nothing stored");
                        refused[r] += 1;
                    }
                    None => {
                        prop_assert_eq!(ack.status, AckStatus::Ok);
                        seq += 1;
                    }
                }
                for (r, n) in crate::gate::RESOURCES.iter().zip(refused) {
                    prop_assert_eq!(metric(&node, &format!("icecore_write_gate_refused_total{{resource=\"{r}\"}}")), n);
                }
            }
            Ok(())
        })?;
    }
}

fn batch_log() -> LogId {
    LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    }
}
