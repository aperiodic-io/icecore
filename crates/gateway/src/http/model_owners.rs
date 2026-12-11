use super::*;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Step {
    Claim(usize, u64),
    Get(usize, u64),
    Fail(usize, u64, u64),
}

fn step() -> impl Strategy<Value = Step> {
    let (s, e) = (0..5usize, 1..12u64);
    prop_oneof![
        (s.clone(), e.clone()).prop_map(|(s, e)| Step::Claim(s, e)),
        (s.clone(), e.clone()).prop_map(|(s, e)| Step::Get(s, e)),
        (s, e.clone(), e).prop_map(|(s, e, f)| Step::Fail(s, e, f)),
    ]
}

/// What `Owners::get` found, its owner as its epoch.
fn found(f: Found<u64>) -> (&'static str, u64) {
    match f {
        Found::Held(o) => ("held", *o.try_lock().unwrap()),
        Found::Fenced(e) => ("fenced", e),
        Found::Reclaim => ("reclaim", 0),
    }
}

/// Stream `s` and its tenant: two tenants, the streams split between them.
fn name(s: usize) -> String {
    format!("t{}/{s}", s % 2)
}

fn tenant(s: usize) -> String {
    format!("t{}", s % 2)
}

proptest! {
    /// Why: an owned append must be served by the owner of its own claim's epoch and no
    /// other: an owner of a newer claim would acknowledge a client it fenced (the model's
    /// `MC_owned_gateway_stream_key`), and one rebuilt at the epoch after its owner was
    /// lost can lose acknowledged events (`MC_owned_resume`). Along any claims of two
    /// tenants (in any order of epochs, as claims at once finish), requests and failures,
    /// the door finds what the reference does: the owner claimed at that very epoch while
    /// it has not failed or been put out, `fenced` below the newest epoch it knows, and
    /// `reclaim` otherwise. A tenant's owners are held to `most` (its streams with
    /// the epochs it keeps without one, to twice that); a claim puts out only its own tenant's, and an owner put out keeps
    /// its epoch, so a client it superseded is still fenced.
    #[test]
    fn an_owned_request_is_served_by_its_own_claim_s_owner_or_refused(
        steps in proptest::collection::vec(step(), 1..80),
        most in 1..4usize,
    ) {
        let mut door = Owners::new(most);
        // per stream: the newest epoch, and whether its owner is held
        let mut want: HashMap<usize, (u64, bool)> = HashMap::new();
        for st in steps {
            match st {
                Step::Claim(s, e) => {
                    let newest = want.get(&s).map_or(0, |w| w.0);
                    let got = door.claimed(&tenant(s), &name(s), e, e);
                    if newest > e {
                        prop_assert_eq!(got, Err(newest));
                    } else {
                        prop_assert_eq!(got, Ok(()));
                        want.insert(s, (e, true));
                    }
                    // an owner put out, or an epoch forgotten: the claiming tenant's alone
                    for (o, w) in want.iter_mut() {
                        match door.entry(&name(*o)) {
                            Some((_, true)) => {}
                            Some((e, false)) => {
                                prop_assert_eq!(e, w.0, "an epoch put out is kept");
                                prop_assert!(!w.1 || o % 2 == s % 2, "{} put out by {}", o, s);
                                w.1 = false;
                            }
                            None => prop_assert_eq!(o % 2, s % 2, "{} forgotten by {}", o, s),
                        }
                    }
                    want.retain(|o, _| door.entry(&name(*o)).is_some());
                }
                Step::Get(s, e) => {
                    let want = match want.get(&s) {
                        Some(&(n, _)) if n > e => ("fenced", n),
                        Some(&(n, true)) if n == e => ("held", e),
                        _ => ("reclaim", 0),
                    };
                    prop_assert_eq!(found(door.get(&name(s), e)), want);
                }
                Step::Fail(s, e, f) => {
                    door.failed(&name(s), e, f);
                    if let Some(w) = want.get_mut(&s).filter(|w| w.0 == e) {
                        *w = (f.max(e), false);
                    }
                }
            }
            for t in 0..2 {
                let of = |live: bool| (0..5)
                    .filter(|s| s % 2 == t && door.entry(&name(*s)).is_some_and(|e| e.1 == live))
                    .count();
                prop_assert!(of(true) <= most && of(true) + of(false) <= 2 * most, "{}: {} {}", t, of(true), of(false));
            }
        }
    }
}

/// Why: an owner a request holds is in the middle of an append: putting it out would
/// leave that append's client to claim again while it is acknowledged. At the limit, the
/// tenant's one used longest ago that no request holds goes, and keeps its epoch (its
/// superseded clients are still fenced); with every one held, none goes. Another
/// tenant's claims put out none of them.
#[test]
fn an_owner_a_request_holds_is_not_put_out() {
    let live = |door: &Owners<u64>, s: &str| door.entry(s).unwrap().1;
    // (none held: the one used longest ago goes, a claim and a request each a use; over
    // fresh maps, whose order of iteration differs, so no tie is broken by it)
    for _ in 0..16 {
        let mut door = Owners::new(2);
        door.claimed("t", "a", 1, 1).unwrap();
        door.claimed("t", "b", 1, 1).unwrap();
        assert!(matches!(door.get("a", 1), Found::Held(_)));
        door.claimed("t", "c", 1, 1).unwrap();
        assert!(live(&door, "a") && !live(&door, "b"));
        door.claimed("t", "d", 1, 1).unwrap();
        assert!(
            live(&door, "c") && !live(&door, "a"),
            "claims alone order them"
        );
    }
    // a tenant below its share keeps its owners and epochs, whatever another holds
    let mut door = Owners::new(2);
    door.claimed("t", "a", 1, 1).unwrap();
    door.claimed("t", "b", 1, 1).unwrap();
    door.claimed("t", "c", 1, 1).unwrap();
    door.claimed("u", "x", 1, 1).unwrap();
    door.claimed("u", "y", 1, 1).unwrap();
    assert!(
        live(&door, "x") && live(&door, "y"),
        "u's own owners, at its share"
    );
    door.claimed("t", "d", 1, 1).unwrap();
    assert!(
        matches!(door.get("a", 0), Found::Fenced(1)),
        "t's epochs, below twice its share"
    );
    let mut door = Owners::new(2);
    door.claimed("t", "a", 1, 1).unwrap();
    door.claimed("t", "b", 1, 1).unwrap();
    assert!(matches!(door.get("a", 1), Found::Held(_)));
    door.claimed("t", "c", 1, 1).unwrap();
    assert!(live(&door, "a") && !live(&door, "b"));
    assert!(matches!(door.get("b", 0), Found::Fenced(1)));
    assert!(matches!(door.get("b", 1), Found::Reclaim));
    door.claimed("t", "a", 2, 2).unwrap();
    door.claimed("t", "d", 1, 1).unwrap();
    assert!(live(&door, "a") && !live(&door, "c") && live(&door, "d"));
    // another tenant's claims: t's owners stay
    for s in ["x", "y", "z"] {
        door.claimed("u", s, 1, 1).unwrap();
    }
    assert!(live(&door, "a") && live(&door, "d"));
    // past `2 * most` streams of the tenant's, the epoch without an owner used longest
    // ago is forgotten
    door.claimed("t", "e", 1, 1).unwrap();
    assert!(door.entry("b").is_none() && !live(&door, "c") && !live(&door, "a"));
    assert!(live(&door, "d") && live(&door, "e"));

    let mut door = Owners::new(2);
    door.claimed("t", "a", 1, 1).unwrap();
    door.claimed("t", "b", 1, 1).unwrap();
    let Found::Held(a) = door.get("a", 1) else {
        panic!("a")
    };
    door.claimed("t", "c", 1, 1).unwrap();
    assert!(live(&door, "a") && !live(&door, "b"));
    let Found::Held(c) = door.get("c", 1) else {
        panic!("c")
    };
    door.claimed("t", "d", 1, 1).unwrap();
    let held = ["a", "b", "c", "d"]
        .iter()
        .filter(|s| live(&door, s))
        .count();
    assert_eq!(held, 3, "every owner held: none put out");
    drop((a, c));
}
