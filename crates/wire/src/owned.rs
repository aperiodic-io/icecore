//! An owned stream's events as SDKs and nodes type them (the design notes, "Control
//! events"; decision 7, forks), and a fork's refusals: the words an SDK and the node that runs
//! the stream's owner (`icecore_node::owner`) share.

#[cfg(feature = "agents")]
use bytes::Bytes;

/// A control event of an owned stream (the design notes, "Control events"): an event
/// whose payload is `{"type": "checkpoint" | "handoff" | "fork", ..}`, which readers read as
/// any other and SDKs type (`parse`).
/// Limitation: a payload, the bytes a client could write too: an owner can write one with
/// `append`, which the nodes do not take as the stream's checkpoint (`Owner::checkpoint`
/// tells them); a reserved field of the batch if that ever matters.
#[derive(Clone, Debug, PartialEq)]
pub enum ControlEvent {
    /// The owner's state as of this event (`Owner::checkpoint`): a claim is handed the latest
    /// one, and retention keeps the stream from it.
    Checkpoint { state: serde_json::Value },
    /// The owner of epoch `from` hands the stream to `to`, with a note (`Owner::handoff`):
    /// advisory, never a fence (decision 6: anyone may still claim).
    Handoff { from: u64, to: String, note: String },
    /// A fork of `from` at `at` (`fork_event`, decision 7).
    Fork { from: String, at: u64 },
}

impl ControlEvent {
    /// The event's payload: JSON, its keys in order (a fork's as `fork_event` always wrote it).
    pub fn encode(&self) -> Vec<u8> {
        use serde_json::json;
        let v = match self {
            ControlEvent::Checkpoint { state } => json!({ "type": "checkpoint", "state": state }),
            ControlEvent::Handoff { from, to, note } => {
                json!({ "type": "handoff", "from": from, "to": to, "note": note })
            }
            ControlEvent::Fork { from, at } => json!({ "type": "fork", "from": from, "at": at }),
        };
        v.to_string().into_bytes()
    }

    /// The control event a payload is, or None: another event.
    pub fn parse(payload: &[u8]) -> Option<ControlEvent> {
        let v: serde_json::Value = serde_json::from_slice(payload).ok()?;
        let s = |k: &str| v.get(k)?.as_str().map(String::from);
        let n = |k: &str| v.get(k)?.as_u64();
        match v.get("type")?.as_str()? {
            "checkpoint" => Some(ControlEvent::Checkpoint {
                state: v.get("state")?.clone(),
            }),
            "handoff" => Some(ControlEvent::Handoff {
                from: n("from")?,
                to: s("to")?,
                note: s("note")?,
            }),
            "fork" => Some(ControlEvent::Fork {
                from: s("from")?,
                at: n("at")?,
            }),
            _ => None,
        }
    }
}

#[cfg(feature = "agents")]
/// Why a fork was refused (`fork`), as a `downcast_ref` of its error says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkRefused {
    /// The stream forked from is not an owned stream (the design notes, decision 4:
    /// "first N" is exact only on an owned stream's dense sequence numbers).
    NotOwned,
    /// `at` is past the events its readers read: how many they read.
    BeyondEnd(u64),
    /// The stream forked to is a fork of this stream, at another point (its first events are
    /// this stream's, and a later one is not this fork's).
    Conflict,
    /// The stream forked to exists and is no fork of this stream: it holds a writer's
    /// events, or an owner's that are not the stream's first.
    Exists,
}

#[cfg(feature = "agents")]
impl std::fmt::Display for ForkRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ForkRefused::NotOwned => write!(f, "not an owned stream: only one is forked"),
            ForkRefused::BeyondEnd(len) => write!(f, "past the stream's end: it has {len} events"),
            ForkRefused::Conflict => write!(f, "the stream forked to holds other events"),
            ForkRefused::Exists => write!(f, "the stream forked to exists, and is not this fork"),
        }
    }
}

#[cfg(feature = "agents")]
impl std::error::Error for ForkRefused {}

#[cfg(feature = "agents")]
/// The fork event a fork of `from` at `at` writes at its sequence number `at` (decision 7):
/// its provenance, `ControlEvent::Fork`.
pub fn fork_event(from: &str, at: u64) -> Vec<u8> {
    let from = from.into();
    ControlEvent::Fork { from, at }.encode()
}

#[cfg(feature = "agents")]
/// What a fork does with the stream it forks to, as its readers read it (`fork_resume`, the
/// model's `Start(c)`, rule `check_prefix`): `a` is the first `at` events (time, payload) of
/// the stream forked from, `b` the first of the stream forked to (up to `at + 1` of them).
/// Ok(true): it holds this fork whole (a retry after the fork finished); Ok(false): it holds a
/// prefix of `a`, time and bytes alike, and the copy goes on from its length (rule
/// `resume_len`; nothing yet is a new fork); else `ForkRefused::Exists` if its first event is
/// not this fork's, and `ForkRefused::Conflict` if a later one is not.
pub fn fork_resume(
    a: &[(u64, Bytes)],
    b: &[(u64, Bytes)],
    fork: &[u8],
) -> Result<bool, ForkRefused> {
    for (k, e) in b.iter().enumerate() {
        if resume_step(k as u64, a.get(k), e, fork)? {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(feature = "agents")]
/// `fork_resume` at B's event `k` (`b`), against A's (`a`; None at `at`): Ok(true) at this
/// fork's event, Ok(false) at A's own.
pub fn resume_step(
    k: u64,
    a: Option<&(u64, Bytes)>,
    b: &(u64, Bytes),
    fork: &[u8],
) -> Result<bool, ForkRefused> {
    match a {
        Some(a) if a == b => Ok(false),
        None if b.1 == fork => Ok(true),
        _ if k == 0 => Err(ForkRefused::Exists),
        _ => Err(ForkRefused::Conflict),
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn control_event() -> impl Strategy<Value = ControlEvent> {
        let text = "[a-z/ é\"\\\\]{0,8}";
        let state = prop_oneof![
            Just(serde_json::Value::Null),
            any::<i64>().prop_map(|n| serde_json::json!({ "n": n, "list": [n] })),
            text.prop_map(serde_json::Value::String),
        ];
        prop_oneof![
            state.prop_map(|state| ControlEvent::Checkpoint { state }),
            (any::<u64>(), text, text).prop_map(|(from, to, note)| ControlEvent::Handoff {
                from,
                to,
                note
            }),
            (text, any::<u64>()).prop_map(|(from, at)| ControlEvent::Fork { from, at }),
        ]
    }

    proptest! {
        /// Why: readers and SDKs type an owned stream's control events by their payload (F1-4):
        /// each reads back as written, a fork's payload is the bytes a fork always wrote (a
        /// fork cut short by one release is resumed by another: `fork_resume` compares bytes),
        /// and an event that is no control event, or one that lacks a field, reads as none.
        #[test]
        fn a_control_event_reads_back_and_other_events_are_none(e in control_event(), cut in any::<prop::sample::Index>()) {
            let b = e.encode();
            prop_assert_eq!(ControlEvent::parse(&b), Some(e.clone()));
            if let ControlEvent::Fork { from, at } = &e {
                let old = serde_json::json!({ "type": "fork", "from": from, "at": at });
                prop_assert_eq!(&b, &old.to_string().into_bytes());
            }
            let mut v: serde_json::Value = serde_json::from_slice(&b).unwrap();
            let keys: Vec<String> = v.as_object().unwrap().keys().cloned().collect();
            let k = &keys[cut.index(keys.len())];
            v.as_object_mut().unwrap().remove(k);
            prop_assert_eq!(ControlEvent::parse(v.to_string().as_bytes()), None);
            prop_assert_eq!(ControlEvent::parse(&b[..b.len() - 1]), None);
        }
    }

    /// Why: an owner's own events are the client's: one with another type, or none, is not
    /// a control event, however much it looks like one.
    #[test]
    fn an_event_of_another_type_is_no_control_event() {
        for p in [
            &br#"{"type":"checkpoints","state":1}"#[..],
            br#"{"state":1}"#,
            br#"{"type":"handoff","from":-1,"to":"b","note":""}"#,
            br#"[1,2]"#,
            b"plain text",
        ] {
            assert_eq!(
                ControlEvent::parse(p),
                None,
                "{}",
                String::from_utf8_lossy(p)
            );
        }
    }

    #[cfg(feature = "agents")]
    proptest::proptest! {
        /// Why: a retry of a fork (the model's `Start`, rule `check_prefix`) goes on only over
        /// a prefix of the events it copies, returns only on its own fork whole, and refuses
        /// anything else: a claimant's event, another fork's event, an event out of place.
        #[test]
        fn a_fork_resumes_only_over_its_own_prefix(
            a in proptest::collection::vec(0u8..3, 0..6),
            k in 0usize..8,
            other in proptest::option::of((0usize..8, 3u8..5, proptest::bool::ANY)),
            done in proptest::bool::ANY,
        ) {
            let a: Vec<(u64, Bytes)> = (a.iter().enumerate())
                .map(|(i, x)| (i as u64, Bytes::from(vec![*x])))
                .collect();
            let fork = fork_event("acme/a", a.len() as u64);
            let k = k.min(a.len());
            let mut b = a[..k].to_vec();
            let whole = done && k == a.len();
            if whole {
                b.push((7, Bytes::from(fork.clone())));
            }
            let mut want = Ok(whole);
            if let Some((i, x, time)) = other {
                // an event that is not this fork's, at `i` (in place or past the end): other
                // bytes, or A's bytes at another time
                let i = i.min(b.len());
                let e = match (time, a.get(i)) {
                    (true, Some(e)) => (e.0 + 1, e.1.clone()),
                    _ => (0, Bytes::from(vec![x])),
                };
                if i == b.len() {
                    b.push(e);
                } else {
                    b[i] = e;
                }
                if i <= a.len() {
                    want = Err(if i == 0 { ForkRefused::Exists } else { ForkRefused::Conflict });
                }
            }
            proptest::prop_assert_eq!(fork_resume(&a, &b, &fork), want);
        }
    }

    /// Why: the fork event names what was forked, at what: a fork of another stream or at
    /// another point is another fork's.
    #[cfg(feature = "agents")]
    #[test]
    fn a_fork_event_names_its_stream_and_point() {
        let e: serde_json::Value = serde_json::from_slice(&fork_event("acme/a", 3)).unwrap();
        assert_eq!(
            e,
            serde_json::json!({"type": "fork", "from": "acme/a", "at": 3})
        );
        assert_ne!(fork_event("acme/a", 3), fork_event("acme/a", 2));
        assert_ne!(fork_event("acme/a", 3), fork_event("acme/b", 3));
        // and a refusal says which (the door passes the words on)
        assert!(
            ForkRefused::NotOwned
                .to_string()
                .contains("not an owned stream")
        );
        assert!(ForkRefused::BeyondEnd(5).to_string().contains("5 events"));
        assert!(ForkRefused::Conflict.to_string().contains("other events"));
    }
}
