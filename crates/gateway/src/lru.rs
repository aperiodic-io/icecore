//! The door's bounded maps (owners, writers, Durable Streams' streams, the proxy's replays):
//! entries in order of last use, the one used longest ago that is idle put out first, each
//! step amortised O(1).

use std::borrow::Borrow;
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

/// Entries by key, in order of last use (`get` and `insert` are uses; `peek` is not).
/// `order` holds a key once for each use, with the use's count: all but the newest are stale,
/// and are dropped as `put_out` comes to them, or all at once when they outnumber the map.
pub struct Lru<K, V> {
    map: HashMap<K, (V, u64)>,
    order: VecDeque<(K, u64)>,
    uses: u64,
}

impl<K, V> Default for Lru<K, V> {
    fn default() -> Self {
        let (map, order) = (HashMap::new(), VecDeque::new());
        Lru {
            map,
            order,
            uses: 0,
        }
    }
}

impl<K: Hash + Eq + Clone, V> Lru<K, V> {
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn contains<Q: Hash + Eq + ?Sized>(&self, k: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.map.contains_key(k)
    }

    /// The entry of `k`, not a use.
    pub fn peek<Q: Hash + Eq + ?Sized>(&self, k: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        self.map.get(k).map(|(v, _)| v)
    }

    /// The entry of `k`, changed in place: not a use.
    pub fn peek_mut<Q: Hash + Eq + ?Sized>(&mut self, k: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        self.map.get_mut(k).map(|(v, _)| v)
    }

    /// The entry of `k`, used now.
    pub fn get<Q: Hash + Eq + ?Sized>(&mut self, k: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        let key = self.map.get_key_value(k)?.0.clone();
        self.used(key);
        self.compact();
        self.map.get_mut(k).map(|(v, _)| v)
    }

    /// `v` as `k`'s entry, used now.
    pub fn insert(&mut self, k: K, v: V) {
        self.map.insert(k.clone(), (v, 0));
        self.used(k);
        self.compact();
    }

    pub fn remove<Q: Hash + Eq + ?Sized>(&mut self, k: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        self.map.remove(k).map(|(v, _)| v)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.map.values().map(|(v, _)| v)
    }

    /// Takes out the entry used longest ago that `idle` takes. One it passes over is in use:
    /// it goes after the rest, as used now. A call steps past each entry in use at most
    /// once, so it costs one step for each request in flight, not one for each entry held.
    pub fn put_out(&mut self, idle: impl Fn(&V) -> bool) -> Option<(K, V)> {
        for _ in 0..self.order.len() {
            let (k, at) = self.order.pop_front()?;
            match self.map.get(&k) {
                Some((v, used)) if *used == at && idle(v) => {
                    let (v, _) = self.map.remove(&k).expect("held");
                    return Some((k, v));
                }
                Some((_, used)) if *used == at => self.used(k),
                _ => {}
            }
        }
        None
    }

    fn used(&mut self, k: K) {
        self.uses += 1;
        if let Some((_, used)) = self.map.get_mut(&k) {
            *used = self.uses;
        }
        self.order.push_back((k, self.uses));
    }

    /// Stale uses past the map's size again dropped: a step for each use that made one. (Not
    /// within `put_out`, whose steps would come round to the entries it moved.)
    fn compact(&mut self) {
        if self.order.len() > 2 * self.map.len() + 8 {
            let map = &self.map;
            (self.order).retain(|(k, at)| map.get(k).is_some_and(|(_, used)| used == at));
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Step {
        Insert(u8),
        Get(u8),
        Peek(u8),
        Remove(u8),
        /// Puts out the oldest entry that is not busy (an odd value is busy).
        PutOut,
        /// Marks entry `k` busy or idle.
        Busy(u8, bool),
    }

    fn step() -> impl Strategy<Value = Step> {
        let k = 0..6u8;
        prop_oneof![
            k.clone().prop_map(Step::Insert),
            k.clone().prop_map(Step::Get),
            k.clone().prop_map(Step::Peek),
            k.clone().prop_map(Step::Remove),
            Just(Step::PutOut),
            (k, any::<bool>()).prop_map(|(k, b)| Step::Busy(k, b)),
        ]
    }

    proptest! {
        /// Why: the door's bounded maps put out the entry idle longest, and never one a
        /// request holds (an owner mid-append, a writer mid-send, a stream mid-read). Along
        /// any uses, the map agrees with a list in order of last use: `put_out` takes the
        /// first idle entry of it, and moves each busy one it passes to its end; a `peek`
        /// moves nothing.
        #[test]
        fn the_entry_idle_longest_goes_first(steps in proptest::collection::vec(step(), 1..200)) {
            let mut lru: Lru<u8, bool> = Lru::default();
            // the reference: keys from used longest ago to used last, and each one's busy
            let mut want: Vec<(u8, bool)> = vec![];
            let mut most = 0;
            for st in steps {
                match st {
                    Step::Insert(k) => {
                        want.retain(|e| e.0 != k);
                        want.push((k, false));
                        lru.insert(k, false);
                    }
                    Step::Get(k) => {
                        let had = want.iter().position(|e| e.0 == k).map(|i| want.remove(i));
                        want.extend(had);
                        prop_assert_eq!(lru.get(&k).map(|b| *b), had.map(|e| e.1));
                    }
                    Step::Peek(k) => {
                        let had = want.iter().find(|e| e.0 == k).map(|e| e.1);
                        prop_assert_eq!(lru.peek(&k).copied(), had);
                        prop_assert_eq!(lru.contains(&k), had.is_some());
                    }
                    Step::Remove(k) => {
                        let had = want.iter().position(|e| e.0 == k).map(|i| want.remove(i));
                        prop_assert_eq!(lru.remove(&k), had.map(|e| e.1));
                    }
                    Step::PutOut => {
                        let first = want.iter().position(|e| !e.1);
                        let end = first.unwrap_or(want.len());
                        let busy: Vec<_> = want.drain(..end).collect();
                        let gone = first.map(|_| want.remove(0));
                        want.extend(busy);
                        prop_assert_eq!(lru.put_out(|b| !b), gone);
                    }
                    Step::Busy(k, b) => {
                        if let Some(e) = want.iter_mut().find(|e| e.0 == k) {
                            e.1 = b;
                        }
                        if let Some(v) = lru.peek_mut(&k) {
                            *v = b;
                        }
                    }
                }
                prop_assert_eq!(lru.len(), want.len());
                prop_assert_eq!(lru.is_empty(), want.is_empty());
                most = most.max(lru.len());
                prop_assert!(lru.order.len() <= 2 * most + 9, "stale uses are dropped");
            }
            // drained, idle longest first
            for e in want.iter_mut() {
                e.1 = false;
            }
            for v in lru.map.values_mut() {
                v.0 = false;
            }
            let order: Vec<_> = std::iter::from_fn(|| lru.put_out(|_| true)).collect();
            prop_assert_eq!(order, want);
        }
    }

    /// Why: a map used again and again keeps its queue of uses within twice its size, also
    /// after it shrank: the door's maps are used on every request, for the process's life.
    #[test]
    fn stale_uses_are_dropped_as_they_outnumber_the_map() {
        let mut lru: Lru<u32, ()> = Lru::default();
        for k in 0..10 {
            lru.insert(k, ());
        }
        for k in 1..10 {
            lru.remove(&k);
        }
        for _ in 0..100 {
            lru.get(&0);
            assert!(lru.order.len() <= 2 * lru.len() + 9, "{}", lru.order.len());
        }
    }

    /// Why: a bound held by `put_out` keeps the entries used last: at 3 entries, a fourth puts
    /// out the one used longest ago, and a use (`get`) saves an entry where a `peek` does not;
    /// with every entry busy, none goes.
    #[test]
    fn a_bound_keeps_the_entries_used_last() {
        let mut lru: Lru<&str, bool> = Lru::default();
        for k in ["a", "b", "c"] {
            lru.insert(k, false);
        }
        lru.get("a");
        lru.peek("b");
        assert_eq!(lru.put_out(|b| !b), Some(("b", false)));
        lru.insert("d", false);
        assert_eq!(lru.len(), 3);
        for k in ["a", "c", "d"] {
            *lru.peek_mut(k).unwrap() = true;
        }
        assert_eq!(lru.put_out(|b| !b), None, "every one busy");
        *lru.peek_mut("a").unwrap() = false;
        assert_eq!(lru.put_out(|b| !b), Some(("a", false)));
    }
}
