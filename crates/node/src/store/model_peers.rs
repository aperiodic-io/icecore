use super::model_release::open;
use super::*;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Op {
    SetPeer(u32, u64, Lsn),
    Forget,
    Boot(u64, Lsn),
    Restart,
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            4 => (0u32..3, 0u64..4, 0u64..100).prop_map(|(p, i, n)| Op::SetPeer(p, i, n)),
            1 => Just(Op::Forget),
            4 => (0u64..80, 0u64..100).prop_map(|(i, n)| Op::Boot(i, n)),
            1 => Just(Op::Restart),
        ],
        1..120,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Why: repair goes on in a peer's log from where it got to, and a peer that follows
    /// this node's log goes back to where every boot since its own opened (`rejoin`): a
    /// position or a boot lost, or one kept from before a `forget_peers`, makes repair skip
    /// records or a follower miss them, across a restart too.
    #[test]
    fn the_peers_positions_and_the_boots_are_what_a_reference_keeps(ops in ops()) {
        let dir = tempfile::tempdir().unwrap();
        let (_log, mut s) = open(&dir, false);
        let (mut peers, mut boots) = (BTreeMap::new(), vec![]);
        for op in ops {
            match op {
                Op::SetPeer(p, i, n) => {
                    s.set_peer(p, i, n);
                    peers.insert(p, (i, n));
                }
                Op::Forget => {
                    s.forget_peers();
                    peers.clear();
                }
                Op::Boot(i, n) => {
                    s.boot(i, n);
                    boots.push((i, n));
                    boots.drain(..boots.len().saturating_sub(BOOTS));
                }
                Op::Restart => {
                    s.checkpoint().unwrap();
                    s = Store::open(s.reader.clone(), s.db.share()).unwrap();
                }
            }
            for p in 0..3 {
                prop_assert_eq!(s.peer(p), peers.get(&p).copied());
            }
            for theirs in 0..80 {
                prop_assert_eq!(s.rejoin(100, theirs), rejoin(100, theirs, &boots));
            }
        }
    }
}
