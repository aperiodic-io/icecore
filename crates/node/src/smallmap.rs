//! A map of the few entries most of a node's maps hold: a sorted vector, exactly as large as
//! its entries, past `SPILL` an ordered map (so a large one stays O(log n)). A `BTreeMap`'s
//! first node is a leaf of eleven: ~370 B for one batch of a writer log (`tests/warm_memory.rs`).

use std::collections::BTreeMap;
use std::collections::btree_map;
use std::ops::{Bound, RangeBounds};

/// Entries past which it is an ordered map; at half of it, back to a vector.
const SPILL: usize = 8;

#[derive(Clone, Debug)]
pub enum SmallMap<K, V> {
    Few(Vec<(K, V)>),
    Many(BTreeMap<K, V>),
}

impl<K, V> Default for SmallMap<K, V> {
    fn default() -> Self {
        SmallMap::Few(Vec::new())
    }
}

impl<K: Ord + Copy, V> SmallMap<K, V> {
    pub fn new() -> Self {
        Self::default()
    }

    fn find(v: &[(K, V)], k: &K) -> Result<usize, usize> {
        v.binary_search_by(|e| e.0.cmp(k))
    }

    pub fn insert(&mut self, k: K, val: V) -> Option<V> {
        let v = match self {
            SmallMap::Many(m) => return m.insert(k, val),
            SmallMap::Few(v) => v,
        };
        match Self::find(v, &k) {
            Ok(i) => Some(std::mem::replace(&mut v[i].1, val)),
            Err(_) if v.len() == SPILL => {
                let mut m: BTreeMap<K, V> = std::mem::take(v).into_iter().collect();
                m.insert(k, val);
                *self = SmallMap::Many(m);
                None
            }
            Err(i) => {
                v.reserve_exact(1);
                v.insert(i, (k, val));
                None
            }
        }
    }

    pub fn remove(&mut self, k: &K) -> Option<V> {
        let out = match self {
            SmallMap::Few(v) => Self::find(v, k).ok().map(|i| v.remove(i).1),
            SmallMap::Many(m) => m.remove(k),
        };
        match self {
            // (a vector as large as its entries: an emptied one holds no room)
            SmallMap::Few(v) => v.shrink_to_fit(),
            SmallMap::Many(m) if m.len() <= SPILL / 2 => {
                *self = SmallMap::Few(std::mem::take(m).into_iter().collect());
            }
            SmallMap::Many(_) => {}
        }
        out
    }

    pub fn get(&self, k: &K) -> Option<&V> {
        match self {
            SmallMap::Few(v) => Self::find(v, k).ok().map(|i| &v[i].1),
            SmallMap::Many(m) => m.get(k),
        }
    }

    pub fn get_mut(&mut self, k: &K) -> Option<&mut V> {
        match self {
            SmallMap::Few(v) => Self::find(v, k).ok().map(|i| &mut v[i].1),
            SmallMap::Many(m) => m.get_mut(k),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            SmallMap::Few(v) => v.len(),
            SmallMap::Many(m) => m.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Its entries in `r`, in order of key.
    pub fn range(&self, r: impl RangeBounds<K>) -> Iter<'_, K, V> {
        match self {
            SmallMap::Few(v) => {
                let lo = match r.start_bound() {
                    Bound::Included(k) => v.partition_point(|e| e.0 < *k),
                    Bound::Excluded(k) => v.partition_point(|e| e.0 <= *k),
                    Bound::Unbounded => 0,
                };
                let hi = match r.end_bound() {
                    Bound::Included(k) => v.partition_point(|e| e.0 <= *k),
                    Bound::Excluded(k) => v.partition_point(|e| e.0 < *k),
                    Bound::Unbounded => v.len(),
                };
                Iter::Few(v[lo..hi.max(lo)].iter())
            }
            SmallMap::Many(m) => Iter::Many(m.range(r)),
        }
    }

    pub fn iter(&self) -> Iter<'_, K, V> {
        self.range(..)
    }

    pub fn values(&self) -> impl DoubleEndedIterator<Item = &V> {
        self.iter().map(|e| e.1)
    }
}

impl<K: Ord + Copy, V> std::ops::Index<&K> for SmallMap<K, V> {
    type Output = V;
    fn index(&self, k: &K) -> &V {
        self.get(k).expect("no entry found for key")
    }
}

impl<K: Ord + Copy, V> FromIterator<(K, V)> for SmallMap<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(it: I) -> Self {
        let mut m = Self::new();
        for (k, v) in it {
            m.insert(k, v);
        }
        m
    }
}

pub enum Iter<'a, K, V> {
    Few(std::slice::Iter<'a, (K, V)>),
    Many(btree_map::Range<'a, K, V>),
}

impl<'a, K, V> Iterator for Iter<'a, K, V> {
    type Item = (&'a K, &'a V);
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Iter::Few(i) => i.next().map(|e| (&e.0, &e.1)),
            Iter::Many(i) => i.next(),
        }
    }
}

impl<K, V> DoubleEndedIterator for Iter<'_, K, V> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Iter::Few(i) => i.next_back().map(|e| (&e.0, &e.1)),
            Iter::Many(i) => i.next_back(),
        }
    }
}

/// `SmallMap` against the `BTreeMap` it stands for, step by step.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;
    use std::ops::Bound::{Excluded, Included, Unbounded};

    fn bound() -> impl Strategy<Value = Bound<u8>> {
        prop_oneof![
            (0u8..24).prop_map(Included),
            (0u8..24).prop_map(Excluded),
            Just(Unbounded),
        ]
    }

    proptest! {
        /// Why: a writer log's batches and a stream's order are read by key, by range and in
        /// order, both ways, by every read, retention pass and summary; this must answer as
        /// the ordered map did after any steps, across a spill and back, and an emptied one
        /// holds no room.
        #[test]
        fn small_map_is_the_ordered_map(
            steps in prop::collection::vec((0u8..3, 0u8..20, any::<u16>()), 0..80),
            ranges in prop::collection::vec((bound(), bound()), 1..4),
            drain in Just((0u8..20).collect::<Vec<_>>()).prop_shuffle(),
        ) {
            let check = |m: &SmallMap<u8, u16>, want: &BTreeMap<u8, u16>| {
                prop_assert_eq!(m.len(), want.len());
                prop_assert_eq!(m.is_empty(), want.is_empty());
                prop_assert!(m.iter().eq(want.iter()));
                prop_assert!(m.iter().rev().eq(want.iter().rev()));
                prop_assert!(m.values().eq(want.values()));
                for x in 0..21 {
                    prop_assert_eq!(m.get(&x), want.get(&x));
                }
                for &(lo, hi) in &ranges {
                    // (a range BTreeMap refuses: start past end, or both excluded at one key)
                    let bad = match (lo, hi) {
                        (Included(a) | Excluded(a), Included(b) | Excluded(b)) => {
                            a > b || (a == b && matches!((lo, hi), (Excluded(_), Excluded(_))))
                        }
                        _ => false,
                    };
                    if !bad {
                        prop_assert!(m.range((lo, hi)).eq(want.range((lo, hi))));
                        prop_assert!(m.range((lo, hi)).rev().eq(want.range((lo, hi)).rev()));
                    }
                }
                match m {
                    SmallMap::Few(v) => {
                        prop_assert!(v.len() <= SPILL && v.capacity() == v.len());
                    }
                    SmallMap::Many(b) => prop_assert!(b.len() > SPILL / 2),
                }
                Ok(())
            };
            let (mut m, mut want) = (SmallMap::new(), BTreeMap::new());
            for (op, k, v) in steps {
                match op {
                    0 | 1 => prop_assert_eq!(m.insert(k, v), want.insert(k, v)),
                    _ => prop_assert_eq!(m.remove(&k), want.remove(&k)),
                }
                if let Some(v) = m.get_mut(&k) {
                    *v = v.wrapping_add(1);
                    *want.get_mut(&k).unwrap() = *v;
                }
                check(&m, &want)?;
            }
            let collected: SmallMap<u8, u16> = want.clone().into_iter().collect();
            prop_assert!(collected.iter().eq(want.iter()));
            // (and every key removed, in any order: a spilled map is a vector again at half
            // of `SPILL`, and an empty one holds no room)
            for k in drain {
                prop_assert_eq!(m.remove(&k), want.remove(&k));
                check(&m, &want)?;
            }
        }
    }
}
