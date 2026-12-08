use super::*;
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    /// Why: an A/B standby of a release before it sends its events as hashes alone (frame
    /// kind 15); the node keeps no index for them, so it refuses the frame by name with an
    /// error on its req_id, never takes it for an append, and stores nothing.
    #[test]
    fn a_hash_only_append_is_refused_by_name_and_stores_nothing(
        body in prop::collection::vec(any::<u8>(), 0..64),
        req_id in any::<u64>(),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async {
            let d = tempfile::tempdir().unwrap();
            let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
            c.dedup_window_ms = Some(300_000);
            let node = Node::open(c).await.unwrap();
            let kind = Kind::from_u8(15).unwrap();
            let e = node.handle(Frame::new(kind, req_id, body.into()), Ident::Client).await;
            let e = e.unwrap_err().to_string();
            prop_assert!(e.contains("hash-only append") && e.contains("removed"), "{}", e);
            prop_assert!(node.store.streams_in_ram().is_empty());
            // (counted as its own kind, refused: not as a control request that failed)
            let k = KINDS.iter().position(|k| *k == "hash_only").expect("a kind of its own");
            prop_assert_eq!(node.requests[k][1].load(Ordering::Relaxed), 1);
            Ok(())
        })?;
    }
}
