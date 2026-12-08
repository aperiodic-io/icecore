use super::*;
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]
    #[test]
    fn only_a_peer_writes_an_audit_stream(id in 1u32..32, inc in any::<u64>()) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let d = tempfile::tempdir().unwrap();
            let mut c = NodeConfig::single(0, "a", d.path().into(), "t".into());
            (c.audit, c.control) = (true, true);
            let node = LocalNode::open(c).await.unwrap();
            let w = Need::Write("acme/_audit");
            prop_assert!(node.permit(Ident::Peer(id, inc), w).is_ok());
            prop_assert!(node.permit(Ident::Client, w).is_err());
            prop_assert!(node.permit(Ident::Peer(id, inc), Need::Write("acme/x")).is_ok());
            Ok(())
        })?;
    }
}
