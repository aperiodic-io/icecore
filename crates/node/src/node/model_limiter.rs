use super::*;
use proptest::prelude::*;

const S: u64 = 1_000_000_000;

proptest! {
    /// Why: a rate limit that lets more through than its rate protects no neighbour, and
    /// one that delays or refuses a token within its rate breaks a tenant that did nothing
    /// wrong. For any appends at any times: those admitted, at the times they go ahead,
    /// carry no more bytes over any stretch than the rate allows for it plus one burst;
    /// none waits longer than the bound; a refusal charges nothing; and an append that
    /// finds the token's earlier bytes paid for goes ahead at once.
    #[test]
    fn admitted_appends_keep_to_the_rate_and_the_patient_are_not_held(
        rate in prop_oneof![1u64..2_000, 1_000u64..50_000_000],
        appends in prop::collection::vec((0u64..3 * S, 1u64..9_000_000), 1..60),
    ) {
        let l = Limiter::new(rate);
        let (mut now, mut went) = (0u64, Vec::<(u64, u64)>::new());
        for (gap, bytes) in appends {
            now += gap;
            let before = l.paid.lock().1;
            match l.admit(bytes, now) {
                Some(wait) => {
                    prop_assert!(wait <= LIMIT_MAX_WAIT_NS);
                    // nothing owed: no wait
                    prop_assert!(before > now || wait == 0, "{} {} {}", before, now, wait);
                    prop_assert_eq!(wait, before.saturating_sub(now));
                    went.push((now + wait, bytes));
                }
                None => {
                    prop_assert!(before - now > LIMIT_MAX_WAIT_NS);
                    prop_assert_eq!(l.paid.lock().1, before, "a refusal charges nothing");
                }
            }
        }
        // every stretch from one admitted append to a later one
        for i in 0..went.len() {
            let mut bytes = 0u128;
            for j in i + 1..went.len() {
                bytes += went[j - 1].1 as u128;
                let stretch = (went[j].0 - went[i].0 + LIMIT_BURST_NS) as u128;
                // (each append's time at the rate is rounded down by under a nanosecond)
                let allowed = rate as u128 * (stretch + (j - i) as u128);
                prop_assert!(bytes * S as u128 <= allowed, "{} bytes in {} ns", bytes, stretch);
            }
        }
    }

    /// Why (audit §7.2, the upload limit): background uploads keep to their rate over any
    /// stretch, past one burst of `burst` bytes, so they cannot starve ingest of the disk
    /// and the network; they are never refused (a pass waits instead); and a burst saved up
    /// while idle goes at once.
    #[test]
    fn uploads_keep_to_their_rate_past_one_burst_and_are_never_refused(
        rate in 1_000u64..50_000_000,
        burst in 0u64..20_000_000,
        puts in prop::collection::vec((0u64..3 * S, 1u64..9_000_000), 1..40),
    ) {
        let l = Limiter::with(rate, burst);
        let mut now = 10 * S;
        let mut went: Vec<(u64, u64)> = vec![];
        for (gap, bytes) in puts {
            now += gap;
            let quiet = went.last().is_none_or(|w| {
                let paid = w.0 + (w.1 as u128 * S as u128 / rate as u128) as u64;
                now >= paid + (burst as u128 * S as u128 / rate as u128) as u64
            });
            let wait = l.admit(bytes, now);
            prop_assert!(wait.is_some(), "never refused");
            let wait = wait.unwrap();
            if quiet && bytes <= burst.max(1) {
                prop_assert_eq!(wait, 0, "a burst saved up goes at once");
            }
            went.push((now + wait, bytes));
        }
        let burst_ns = burst as u128 * S as u128 / rate as u128;
        for i in 0..went.len() {
            let mut bytes = 0u128;
            for j in i + 1..went.len() {
                bytes += went[j - 1].1 as u128;
                let stretch = (went[j].0 - went[i].0) as u128 + burst_ns;
                let allowed = rate as u128 * (stretch + (j - i) as u128);
                prop_assert!(bytes * S as u128 <= allowed, "{} bytes in {} ns", bytes, stretch);
            }
        }
    }

    /// Why: a writer that sends at its rate, however it cuts its bytes into batches, must
    /// never wait and never be refused: the limit is for the writer over its rate.
    #[test]
    fn a_writer_at_its_rate_never_waits(rate in 1_000u64..50_000_000, sizes in prop::collection::vec(1u64..4_000_000, 1..80)) {
        let l = Limiter::new(rate);
        let mut now = 5 * S;
        for bytes in sizes {
            prop_assert_eq!(l.admit(bytes, now), Some(0));
            // the next one no sooner than this one's bytes take at the rate
            now += (bytes as u128 * S as u128).div_ceil(rate as u128) as u64;
        }
    }
}

/// Why (audit §7.2; the diff's mutants): an idle upload limit saves up `burst` bytes, and
/// no more: at 1000 B/s with a 2000-byte burst, three PUTs of 1000 bytes go at once (the
/// burst, then the first's own time) and the fourth waits a second.
#[test]
fn an_idle_upload_limit_saves_up_its_burst_and_no_more() {
    let l = Limiter::with(1_000, 2_000);
    let waits: Vec<_> = (0..4).map(|_| l.admit(1_000, 10 * S)).collect();
    assert_eq!(waits, [Some(0), Some(0), Some(0), Some(S)]);
}

/// Why: two gateways may ask with different rates (configs that differ, a class just
/// changed), and a counter started again at each change grants a fresh burst each time,
/// which is no rate (crates/models/src/rate.rs, `keep_on_rate`). What was counted stays
/// counted, at the new rate from then.
#[test]
fn a_rate_changed_keeps_what_was_counted() {
    let l = Limiter::new(1_000);
    assert_eq!(l.admit_at(500, 0, 1_000), Some(0));
    // the 500 bytes owed, at twice the rate: a quarter second (a fresh counter would let
    // this through at once; one that kept the half second owed at the old rate would
    // hold a raised rate back as long as the old one did)
    assert_eq!(l.admit_at(1, 0, 2_000), Some(250_000_000));
    assert_eq!(l.admit(1, 0), Some(250_500_000));
    // lowered again: what is owed is twice as long at half the rate, past the bound
    assert_eq!(l.admit_at(1, 0, 1_000), None, "a refusal charges nothing");
    assert_eq!(l.admit(1, 0), None);
}

#[test]
fn a_rate_changed_late_turns_what_is_owed_into_what_it_takes_at_the_new_rate() {
    const T: u64 = 10 * S;
    let l = Limiter::new(1_000);
    // a second paid for at once, then half a second more: owed, at T
    assert_eq!(l.admit_at(1_000, T, 1_000), Some(0));
    assert_eq!(l.admit_at(500, T, 1_000), Some(0));
    assert_eq!(l.admit_at(1, T, 2_000), Some(250_000_000));
    // and what was saved up (here, none owed: a quiet second) stays saved
    let q = Limiter::new(1_000);
    assert_eq!(q.admit_at(500, T, 1_000), Some(0));
    assert_eq!(q.admit_at(1, T, 2_000), Some(0));
}

#[test]
fn an_append_waits_up_to_the_bound_and_is_refused_just_past_it() {
    // Why: the bound is what a client's RPC timeout is set against: an append that would
    // wait exactly that long still goes ahead, and one a millisecond later does not.
    let l = Limiter::new(1_000);
    let half = LIMIT_MAX_WAIT_NS / 1_000_000; // bytes that take the bound to pay for
    // (at time 0 a token has saved nothing up)
    assert_eq!(l.admit(half, 0), Some(0));
    assert_eq!(l.admit(1, 0), Some(LIMIT_MAX_WAIT_NS));
    assert_eq!(l.admit(1, 0), None);
}
