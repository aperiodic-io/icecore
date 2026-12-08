use super::*;
use proptest::prelude::*;

proptest! {
    /// Why: the cleaner rewrites the log past what deletes made by some time doom, and
    /// the staircase keeps only the steps that can answer: any time asked, it must give
    /// the highest LSN a delete made by then holds bytes to, the oldest delete still on
    /// the disk, and forget what a drop of the log's head took (`Store::trim`), before
    /// the deletes made after it too: a stream deleted again dooms no LSN below the
    /// floor, where no segment is left to clear the step (Cleared, in
    /// crates/models/src/deletes.rs).
    #[test]
    fn the_staircase_answers_as_every_delete_kept(
        deletes in prop::collection::vec((0..64u64, 0..64u64), 0..24),
        floor in 0..64u64,
        cut in 0..24usize,
        asks in prop::collection::vec(0..70u64, 1..8),
    ) {
        let mut g = Inner::default();
        let cut = cut.min(deletes.len());
        for &(hi, at) in &deletes[..cut] {
            g.doom(hi, at);
        }
        // (the trim, as `Store::trim` does it)
        g.floor = floor;
        g.doomed.retain(|&l, _| l >= floor);
        for &(hi, at) in &deletes[cut..] {
            g.doom(hi, at);
        }
        let steps: Vec<(Lsn, u64)> = g.doomed.iter().map(|(&l, &t)| (l, t)).collect();
        prop_assert!(steps.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 < w[1].1), "{:?}", steps);
        let kept: Vec<&(u64, u64)> = deletes.iter().filter(|d| d.0 >= floor).collect();
        for before in asks {
            let want = kept.iter().filter(|d| d.1 <= before).map(|d| d.0).max();
            let got = (g.doomed.iter()).take_while(|x| *x.1 <= before).last().map(|x| *x.0);
            prop_assert_eq!(got, want, "by {}", before);
        }
        prop_assert_eq!(g.doomed.values().next().copied(), kept.iter().map(|d| d.1).min());
    }
}

/// Why: the floor is the log's first LSN, still on the disk: a delete whose last record
/// is there dooms it, and one below it dooms nothing (the edge the proptest seldom draws).
#[test]
fn a_delete_dooms_the_floor_itself_and_nothing_below() {
    let mut g = Inner {
        floor: 5,
        ..Default::default()
    };
    g.doom(4, 1);
    assert_eq!(g.doomed.last_key_value(), None);
    g.doom(5, 2);
    assert_eq!(g.doomed.last_key_value(), Some((&5, &2)));
}
