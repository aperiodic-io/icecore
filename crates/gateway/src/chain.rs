//! A stream's history as a digest anyone can check (the design notes): a SHA-256 chain a writer
//! log over its events in sequence order, and a root over the logs.
//!
//! - start: `h0 = SHA-256(CHAIN)`;
//! - step: `h' = SHA-256(h | seq | len | payload)`;
//! - root: `SHA-256(DIGEST | each log, by writer's bytes then epoch:
//!   len | writer | epoch | events | head)`.
//!
//! Numbers are u64 big-endian; `len` is the byte length of what follows it. A log is a
//! chain of its own, so the digest is the same however a reader interleaves the logs, and
//! appends change no log's first `events` events: a digest stays valid as its stream grows.
use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

type Hash = [u8; 32];

/// The domain separators: published (the design notes), so byte literals no brand renames.
const CHAIN: &[u8] = b"precog-chain-v1";
const DIGEST: &[u8] = b"precog-digest-v1";

fn sha(parts: &[&[u8]]) -> Hash {
    let mut c = Context::new(&SHA256);
    for p in parts {
        c.update(p);
    }
    c.finish().as_ref().try_into().expect("SHA-256 is 32 bytes")
}

fn hex(h: &Hash) -> String {
    h.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<Hash> {
    // (the rule's spelling only: the verifier compares heads as written)
    let digit = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    if s.len() != 64 || !s.bytes().all(digit) {
        return None;
    }
    let mut h = [0; 32];
    for (i, b) in h.iter_mut().enumerate() {
        *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(h)
}

/// One writer log of a digest: its first `events` events chain to `head` (hex).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Log {
    pub writer: String,
    pub epoch: u64,
    pub events: u64,
    pub head: String,
}

/// What `GET /v1/streams/{s}/digest` answers: the root, its logs, and the position the
/// digest was taken at.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Digest {
    pub digest: String,
    pub logs: Vec<Log>,
    pub cursor: String,
}

/// The chains of the events added so far, a writer log each.
#[derive(Default)]
pub struct Chains(BTreeMap<(String, u64), (u64, Hash)>);

impl Chains {
    /// Adds the next event of its writer log (events of one log come in sequence order).
    pub fn add(&mut self, writer: &str, epoch: u64, seq: u64, payload: &[u8]) {
        let key = (writer.to_string(), epoch);
        let (n, h) = self.0.entry(key).or_insert_with(|| (0, sha(&[CHAIN])));
        let len = (payload.len() as u64).to_be_bytes();
        *h = sha(&[h, &seq.to_be_bytes(), &len, payload]);
        *n += 1;
    }

    /// The logs, by writer's bytes then epoch.
    pub fn logs(&self) -> Vec<Log> {
        let log = |((writer, epoch), (events, head)): (&(String, u64), &(u64, Hash))| Log {
            writer: writer.clone(),
            epoch: *epoch,
            events: *events,
            head: hex(head),
        };
        self.0.iter().map(log).collect()
    }
}

/// The root of `logs` (taken in the order the rule gives, whatever theirs). None: a head is
/// not 64 hex digits.
pub fn root(logs: &[Log]) -> Option<String> {
    let mut sorted: Vec<&Log> = logs.iter().collect();
    sorted.sort_by(|a, b| (a.writer.as_bytes(), a.epoch).cmp(&(b.writer.as_bytes(), b.epoch)));
    let mut c = Context::new(&SHA256);
    c.update(DIGEST);
    for l in sorted {
        c.update(&(l.writer.len() as u64).to_be_bytes());
        c.update(l.writer.as_bytes());
        c.update(&l.epoch.to_be_bytes());
        c.update(&l.events.to_be_bytes());
        c.update(&unhex(&l.head)?);
    }
    Some(hex(&c.finish().as_ref().try_into().expect("32 bytes")))
}

/// A digest checked against a stream read anew: each of its logs must still start with the
/// events it covers. Logs it does not name, and events past those it covers, are the
/// stream's growth.
pub struct Verifier {
    want: BTreeMap<(String, u64), u64>,
    heads: Vec<Log>,
    got: Chains,
    /// Logs not yet read as far as the digest covers them.
    left: usize,
}

impl Verifier {
    /// Refuses a digest whose root is not its logs' or that names a log twice.
    pub fn new(d: &Digest) -> Result<Verifier, String> {
        let mut want = BTreeMap::new();
        for l in &d.logs {
            if want.insert((l.writer.clone(), l.epoch), l.events).is_some() {
                return Err(format!("the digest names {}:{} twice", l.writer, l.epoch));
            }
        }
        match root(&d.logs) {
            Some(r) if r == d.digest => {}
            Some(_) => return Err("the digest is not the root of its logs".into()),
            None => return Err("a log's head is not 64 hex digits".into()),
        }
        let left = d.logs.iter().filter(|l| l.events > 0).count();
        Ok(Verifier {
            want,
            heads: d.logs.clone(),
            got: Chains::default(),
            left,
        })
    }

    /// The next event read of its writer log.
    pub fn add(&mut self, writer: &str, epoch: u64, seq: u64, payload: &[u8]) {
        let covered = self.want.get(&(writer.to_string(), epoch)).copied();
        let seen = self
            .got
            .0
            .get(&(writer.to_string(), epoch))
            .map_or(0, |c| c.0);
        if covered.is_some_and(|n| seen < n) {
            self.got.add(writer, epoch, seq, payload);
            if covered == Some(seen + 1) {
                self.left -= 1;
            }
        }
    }

    /// Every log was read as far as the digest covers it: nothing read after can change
    /// what `finish` says.
    pub fn done(&self) -> bool {
        self.left == 0
    }

    /// Ok if every log of the digest started with the events it covers.
    pub fn finish(self) -> Result<(), String> {
        let got: BTreeMap<_, _> = self
            .got
            .logs()
            .into_iter()
            .map(|l| ((l.writer.clone(), l.epoch), l))
            .collect();
        for want in self.heads {
            let key = (want.writer.clone(), want.epoch);
            let (n, head) = got.get(&key).map_or((0, ""), |l| (l.events, &l.head[..]));
            // (a log of no events is h0 whatever the stream holds)
            let head = if n == 0 {
                hex(&sha(&[CHAIN]))
            } else {
                head.into()
            };
            if n < want.events {
                return Err(format!(
                    "{}:{}: {} events covered, {n} read",
                    want.writer, want.epoch, want.events
                ));
            }
            if head != want.head {
                return Err(format!(
                    "{}:{}: the first {} events are not those covered",
                    want.writer, want.epoch, want.events
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    type Ev = (String, u64, u64, Vec<u8>);

    fn digest(events: &[Ev]) -> Digest {
        let mut c = Chains::default();
        for (w, e, s, p) in events {
            c.add(w, *e, *s, p);
        }
        let logs = c.logs();
        Digest {
            digest: root(&logs).unwrap(),
            logs,
            cursor: String::new(),
        }
    }

    fn verify(d: &Digest, events: &[Ev]) -> Result<(), String> {
        let mut v = Verifier::new(d)?;
        for (w, e, s, p) in events {
            v.add(w, *e, *s, p);
        }
        v.finish()
    }

    /// A stream: up to 3 writer logs, each a run of events numbered from a start, the logs
    /// interleaved in some order (a reader's).
    fn stream() -> impl Strategy<Value = Vec<Ev>> {
        let log = (
            "[a-c]{1,2}",
            0u64..3,
            0u64..5,
            prop::collection::vec(prop::collection::vec(any::<u8>(), 0..8), 1..6),
        );
        (prop::collection::vec(log, 1..4), any::<u64>()).prop_map(|(logs, seed)| {
            let mut logs: BTreeMap<(String, u64), Vec<Ev>> = logs
                .into_iter()
                .map(|(w, e, s, ps)| {
                    let evs = (ps.into_iter().enumerate())
                        .map(|(i, p)| (w.clone(), e, s + i as u64, p))
                        .collect();
                    ((w, e), evs)
                })
                .collect();
            interleave(logs.values_mut().map(std::mem::take).collect(), seed)
        })
    }

    /// The logs' events merged in an order `seed` picks, each log's in its own order.
    fn interleave(mut logs: Vec<Vec<Ev>>, mut seed: u64) -> Vec<Ev> {
        logs.iter_mut().for_each(|l| l.reverse());
        let mut out = vec![];
        while logs.iter().any(|l| !l.is_empty()) {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let open: Vec<usize> = (0..logs.len()).filter(|&i| !logs[i].is_empty()).collect();
            let i = open[(seed >> 33) as usize % open.len()];
            out.push(logs[i].pop().unwrap());
        }
        out
    }

    /// Why: an auditor checks a digest in another language against this vector
    /// (the design notes). A change to the rule must change the vector, here and there.
    #[test]
    fn the_rule_gives_the_published_vector() {
        assert_eq!(
            hex(&sha(&[CHAIN])),
            "afa2ba5f9f4a9f32bdb884e5ba25d29205407cd8f629335df9311587961c31d7"
        );
        let d = digest(&[
            ("w1".into(), 1, 0, b"hello".to_vec()),
            ("w1".into(), 1, 1, b"world".to_vec()),
            ("w0".into(), 2, 7, vec![]),
        ]);
        assert_eq!(
            d.logs[0].head,
            "f584f3ebb89f5b03842780c68195ac29f7c4527113df9b06a855937aa80b2b8a"
        );
        assert_eq!(
            d.logs[1].head,
            "bcd6dd73ec40981228df8972be86d43e5cb2f88bf400a45180107549d1e64bc5"
        );
        assert_eq!(
            d.digest,
            "5a1c40510ed72ff94ee4ada34d90d1393a301d4687ea9a6366b169a17c40a5a4"
        );
        assert_eq!(unhex(&format!("+f{}", "0".repeat(62))), None);
        assert_eq!(
            root(&[]).unwrap(),
            "ee725fc844010c070fe34286d333cfeeb17f9c31a1432967cc5bf480e3b2d5f0"
        );
    }

    #[test]
    fn a_digest_that_is_not_its_logs_root_or_names_a_log_twice_is_refused() {
        let d = digest(&[("w".into(), 1, 0, b"x".to_vec())]);
        let mut twice = d.clone();
        twice.logs.push(d.logs[0].clone());
        twice.digest = root(&twice.logs).unwrap();
        assert!(Verifier::new(&twice).err().unwrap().contains("twice"));
        let mut wrong = d.clone();
        wrong.digest = root(&[]).unwrap();
        assert!(Verifier::new(&wrong).err().unwrap().contains("root"));
        let mut bad = d.clone();
        bad.logs[0].head = "zz".repeat(32);
        assert!(Verifier::new(&bad).err().unwrap().contains("hex"));
        bad.logs[0].head = "é".repeat(32);
        assert!(Verifier::new(&bad).is_err());
        // a log of no events is h0, and an empty stream still meets it
        let mut none = digest(&[]);
        none.logs.push(Log {
            writer: "w".into(),
            epoch: 1,
            events: 0,
            head: hex(&sha(&[CHAIN])),
        });
        none.digest = root(&none.logs).unwrap();
        assert_eq!(verify(&none, &[]), Ok(()));
        // a log read shorter than it was covered says so: retention, or a cut
        let two: Vec<Ev> = vec![
            ("w".into(), 1, 0, b"a".to_vec()),
            ("w".into(), 1, 1, b"b".to_vec()),
        ];
        let said = verify(&digest(&two), &two[..1]).unwrap_err();
        assert!(said.contains("2 events covered, 1 read"), "{said}");
    }

    proptest! {
        /// Why: a digest is taken while the stream grows. One of any prefix of each log
        /// must verify against the whole stream, read in any order, new logs too.
        #[test]
        fn a_digest_of_any_prefix_verifies_against_the_whole_stream(
            events in stream(), more in stream(), cut in any::<prop::sample::Index>(), seed in any::<u64>(),
        ) {
            let taken = &events[..cut.index(events.len() + 1)];
            let d = digest(taken);
            // the rest of each log after the cut, and new logs, in another interleaving
            let rest = events[taken.len()..].to_vec();
            let later: Vec<Ev> = more.into_iter().map(|(w, e, s, p)| (format!("n{w}"), e, s, p)).collect();
            let whole: Vec<Ev> = taken.iter().cloned().chain(interleave(vec![rest, later], seed)).collect();
            prop_assert_eq!(verify(&d, &whole), Ok(()));
            // done once every covered event was read, and not before: a reader stops there
            let mut v = Verifier::new(&d).unwrap();
            for (i, (w, e, sq, p)) in whole.iter().enumerate() {
                prop_assert_eq!(v.done(), i >= taken.len());
                v.add(w, *e, *sq, p);
            }
            prop_assert!(v.done());
        }

        /// Why: the order the logs were read in is a reader's, not the stream's.
        #[test]
        fn the_order_the_logs_were_read_in_does_not_change_the_digest(events in stream(), seed in any::<u64>()) {
            let mut logs: BTreeMap<(String, u64), Vec<Ev>> = BTreeMap::new();
            for e in &events {
                logs.entry((e.0.clone(), e.1)).or_default().push(e.clone());
            }
            let mut shuffled: Vec<Vec<Ev>> = logs.into_values().collect();
            shuffled.reverse();
            prop_assert_eq!(digest(&events), digest(&interleave(shuffled, seed)));
        }

        /// Why: the digest is for catching changes to what it covers. An edit of any byte
        /// or sequence, a dropped event, two events of a log swapped: each fails.
        #[test]
        fn any_edit_drop_or_reordering_of_what_it_covers_fails(
            events in stream(), at in any::<prop::sample::Index>(), how in 0u8..5, bit in 0u8..8,
        ) {
            let d = digest(&events);
            let i = at.index(events.len());
            let mut changed = events.clone();
            match how {
                0 => changed[i].3.push(bit),
                1 if !changed[i].3.is_empty() => { let j = bit as usize % changed[i].3.len(); changed[i].3[j] ^= 1 << bit }
                2 => changed[i].2 ^= 1 << bit,
                3 => { changed.remove(i); }
                _ => {
                    // the next event of its log, if there is one, swapped with it
                    let j = (i + 1..changed.len()).find(|&j| (&changed[j].0, changed[j].1) == (&changed[i].0, changed[i].1));
                    match j {
                        Some(j) if changed[i] != changed[j] => changed.swap(i, j),
                        _ => changed.truncate(i),
                    }
                }
            }
            prop_assume!(changed != events);
            prop_assert!(verify(&d, &changed).is_err());
        }

        /// Why: a head is read from a file anyone may have edited, and compared as the
        /// rule writes it: one spelling only, or a digest whose root checks would never verify.
        #[test]
        fn a_head_comes_back_from_its_hex_and_any_other_string_is_none(h in any::<[u8; 32]>(), s in prop_oneof!["[0-9a-fA-F]{64}", "(\\+[0-9a-f]|[0-9a-f]{2}){32}", ".{0,70}"]) {
            prop_assert_eq!(unhex(&hex(&h)), Some(h));
            if let Some(back) = unhex(&s) {
                prop_assert_eq!(hex(&back), s);
            }
        }
    }
}
