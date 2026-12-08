use super::*;
use proptest::prelude::*;

fn event(time: u64, writer: usize, seq: u64, len: usize) -> Event {
    Event {
        stream: "s".into(),
        writer: ["a", "b"][writer].into(),
        epoch: 1,
        seq,
        event_time_us: time,
        payload: vec![seq as u8; len].into(),
    }
}

proptest! {
    /// Why: an event-time read answers with the first events in read order and must cost
    /// its answer, not its stream. Keeping more is the node's memory at a reader's mercy;
    /// keeping an event past one left out is a hole in the page, which a reader that goes
    /// on from the page's last event never reads.
    #[test]
    fn an_event_time_read_keeps_the_first_events_and_no_more_than_its_budget(
        evs in prop::collection::vec((0u64..6, 0usize..2, 0usize..40), 0..40),
        limit in 0usize..8,
        max_bytes in 0usize..120,
    ) {
        // (a sequence each: an event's place in read order is its own)
        let evs: Vec<Event> = (evs.iter().enumerate())
            .map(|(i, &(t, w, len))| event(t, w, i as u64, len))
            .collect();
        let mut first = First::new(limit, max_bytes);
        let mut most = 0;
        for e in &evs {
            first.offer(e.clone());
            prop_assert!(first.kept.len() <= limit);
            prop_assert_eq!(first.bytes, first.kept.values().map(|e| e.payload.len()).sum::<usize>());
            most = most.max(first.bytes);
        }
        // the reference: all of them in order, then cut
        let mut sorted = evs.clone();
        sorted.sort_by_key(place);
        let (mut want, mut bytes) = (vec![], 0);
        for e in sorted {
            if want.len() >= limit || !want.is_empty() && bytes + e.payload.len() > max_bytes {
                break;
            }
            bytes += e.payload.len();
            want.push(e);
        }
        let got = first.into_events();
        let key = |v: &[Event]| v.iter().map(|e| (e.event_time_us, e.seq)).collect::<Vec<_>>();
        prop_assert_eq!(key(&got), key(&want));
        // never more than the budget and the one event that may pass it
        prop_assert!(most <= max_bytes + 40);
    }
}

/// An event kept is a copy: a slice of its batch would keep the batch.
#[test]
fn a_kept_event_does_not_hold_its_batch() {
    let batch = bytes::Bytes::from(vec![7u8; 1000]);
    let mut first = First::new(1, 100);
    first.offer(Event {
        payload: batch.slice(10..20),
        ..event(1, 0, 0, 0)
    });
    let kept = first.into_events();
    drop(kept[0].payload.clone());
    assert_eq!(&kept[0].payload[..], &[7u8; 10][..]);
    assert!(batch.is_unique(), "the batch is held by the event kept");
}
