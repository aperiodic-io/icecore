use super::*;
use proptest::prelude::*;

proptest! {
    /// Why: a log is found by its id's hash first (`Inner::fast`), and hashes clash (in tests
    /// most do: `log_hash` keeps 2 bits). After any interns and removes, each id ever named
    /// is found where a map of ids says, and only then: a clash never gives another's log.
    #[test]
    fn a_log_is_found_by_its_id_whatever_hashes_clash(
        ops in proptest::collection::vec((0u8..12, any::<bool>()), 1..80),
    ) {
        let mut g = Inner::default();
        let mut want: BTreeMap<LogId, u32> = BTreeMap::new();
        let id = |n: u8| LogId { stream: format!("s{}", n % 3), writer: format!("w{}", n / 3), epoch: 1 };
        for (n, add) in ops {
            let l = id(n);
            if add {
                let i = g.intern(&l);
                prop_assert_eq!(*want.entry(l.clone()).or_insert(i), i, "interned again: the same");
            } else if let Some(i) = want.remove(&l) {
                g.ix_remove(&l);
                g.logs.remove(&i);
                g.free.push(i);
            }
            for n in 0..12 {
                prop_assert_eq!(g.ix_of(&id(n)), want.get(&id(n)).copied(), "{:?}", id(n));
            }
            prop_assert!(g.fast.len() <= g.ix.len());
        }
    }
}
