use super::*;
use proptest::prelude::*;

proptest! {
    /// Why: a follower of a peer's log must not skip a record the peer logged at an LSN a
    /// crash freed (the Inventory model in crates/models/src/mesh_a.rs): it goes back no later than where the log ended
    /// at every open since the boot it followed, and never past where it was.
    #[test]
    fn a_follower_goes_back_to_the_lowest_open_since_its_boot(
        from in 0u64..1000,
        boots in prop::collection::vec((0u64..6, 0u64..1000), 0..8),
        theirs in 0u64..7,
    ) {
        let got = rejoin(from, theirs, &boots);
        match boots.iter().rposition(|b| b.0 == theirs) {
            None => prop_assert_eq!(got, 0, "unknown: from the start"),
            Some(i) => {
                prop_assert!(got <= from);
                for b in &boots[i + 1..] {
                    prop_assert!(got <= b.1, "past the open of a boot since");
                }
                let low = boots[i + 1..].iter().map(|b| b.1).min();
                prop_assert_eq!(got, low.map_or(from, |l| l.min(from)), "no further back");
            }
        }
    }
}
