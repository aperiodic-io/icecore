//! AG-UI threads on the HTTP door (the design notes): an agent's AG-UI events stored in an
//! owned stream per thread, replayed to any device over server-sent events in AG-UI's own
//! format, and a device's input (steering) stored beside them for the agent to read. The
//! protocol model is `crates/models/src/agui.rs` (rules `expect`, `id_after`, `resume`).
//!
//! | Request | Does |
//! |---|---|
//! | `POST /v1/agui/threads/{thread}/events` | Stores the agent's events: one JSON event, a JSON array of them, or an AG-UI SSE body (`data: <event>` each). With `Icecore-Expect-Seq: <n>` the first takes offset `n` or none is stored (409 `seq_mismatch`, beside `next_seq`): a retry after a lost answer is stored once. Answers `{next_seq}` |
//! | `GET /v1/agui/threads/{thread}/events?offset=&follow=` | The thread's events from `offset` (0: its start; `Last-Event-ID` over it), as AG-UI SSE: `id: <offset after>` and `data: <event>`; live after them, or (`follow=0`) to the end there is now |
//! | `POST /v1/agui/threads/{thread}/input` | Stores a device's input for the running agent (steering): `{"messages": [...], "resume": [...]}`, AG-UI's `Message`s and `ResumeEntry`s; `Icecore-Expect-Seq` as above |
//! | `GET /v1/agui/threads/{thread}/input?offset=&follow=` | The thread's input, as the events are read |
//!
//! - **Where it is stored.** A thread is the owned stream `<prefix>agui/<thread>` and its input
//!   `<prefix>agui/<thread>/input`, under the tenant's first prefix. The door is their owner:
//!   it claims a thread when it holds no owner of it (`Http::claim_as`), and appends as that
//!   owner (`Http::owned_as`), so offsets are dense, 0, 1, 2, and what the stream holds is
//!   what was acknowledged, in order. Its quotas, rate, room for requests and metering are an
//!   append's.
//! - **What is checked.** Each event is a JSON object with a string `type`; one of a type
//!   AG-UI 1.0 names has that type's required fields (`TYPES`), and one of a type it does not
//!   name (a later version's) is stored as sent, for its clients to skip. The order of a run (`RUN_STARTED` first, a message's
//!   `START` before its `CONTENT`, nothing after `RUN_FINISHED` but a new run) is the agent's to
//!   keep and every AG-UI client's to check: the door stores what the agent sent, in the
//!   order it was acknowledged.
//!   Limitation: no check of a run's order at the door; a per-thread state machine (rebuilt from
//!   the thread's tail at a claim) if agents send streams clients refuse.
//! - **Posts.** At most 16 MiB and 4096 events. A post's events are appended in turn: one
//!   refused answers the refusal with `stored` (how many of the post's are) and `next_seq`.
//!   An agent that posts again (an answer lost, a post refused part of the way) stores each
//!   event once only with `Icecore-Expect-Seq`. Another door that took the thread over makes
//!   this door claim it back at its next post: a post with no offset is then answered 409
//!   `fenced` with the thread's next offset, as the takeover may hold it (`Http::thread_append`).
//!   A thread grows while its stream's retention keeps it.
//! - **Replay.** Each event is one SSE message, `id:` the offset after it (rule `id_after`) and
//!   `data:` the event as stored. AG-UI clients ignore `id:`; a browser's `EventSource` sends
//!   it back as `Last-Event-ID` when it reconnects, and the door reads on from there (rule
//!   `resume`). A quiet thread sends `: nothing new` comments. A post is answered once its
//!   owner's tell of it reached the nodes (`Owner::told`, best effort), so a `follow=0` read
//!   after the answer holds it. The door's tails' limits hold:
//!   a tenant's share of tails, a share link's own, a key asked about as the tail goes.
//!   Limitation: a reconnect reads the thread from its start and passes over the events before
//!   its offset; a cursor kept per offset if threads grow long.
//! - **Share links and pages.** A share link of a thread's stream (`POST
//!   /v1/streams/<prefix>agui/<thread>/share`) reads its events (`?share=`), and no other
//!   thread's, nor its input; a page of a `cors_origins` origin calls these as any request.
//! - **Not built.** AG-UI's binary transport (`application/vnd.ag-ui.event+proto`): the door
//!   answers SSE, which every AG-UI client takes. A proxy that runs an agent (`RunAgentInput`
//!   posted, its events stored as they stream back) is the LLM proxy's pattern (`proxy`).

use crate::http::{Body, Http, Refusal, Tenant, content_length, json, refuse};
use hyper::StatusCode;
use hyper::body::Incoming;
use hyper::{Request, Response};
use icecore_client::Event;
use serde_json::Value;

/// The event types of AG-UI 1.0 (docs.ag-ui.com/spec/1.0), each with the fields it requires
/// beside `type`.
pub const TYPES: &[(&str, &[&str])] = &[
    ("RUN_STARTED", &["threadId", "runId"]),
    ("RUN_FINISHED", &["threadId", "runId"]),
    ("RUN_ERROR", &["message"]),
    ("STEP_STARTED", &["stepName"]),
    ("STEP_FINISHED", &["stepName"]),
    ("TEXT_MESSAGE_START", &["messageId", "role"]),
    ("TEXT_MESSAGE_CONTENT", &["messageId", "delta"]),
    ("TEXT_MESSAGE_END", &["messageId"]),
    ("TEXT_MESSAGE_CHUNK", &[]),
    ("TOOL_CALL_START", &["toolCallId", "toolCallName"]),
    ("TOOL_CALL_ARGS", &["toolCallId", "delta"]),
    ("TOOL_CALL_END", &["toolCallId"]),
    ("TOOL_CALL_CHUNK", &[]),
    ("TOOL_CALL_RESULT", &["messageId", "toolCallId", "content"]),
    ("STATE_SNAPSHOT", &["snapshot"]),
    ("STATE_DELTA", &["delta"]),
    ("MESSAGES_SNAPSHOT", &["messages"]),
    (
        "ACTIVITY_SNAPSHOT",
        &["messageId", "activityType", "content"],
    ),
    ("ACTIVITY_DELTA", &["messageId", "activityType", "patch"]),
    ("RAW", &["event"]),
    ("CUSTOM", &["name", "value"]),
    ("REASONING_START", &["messageId"]),
    ("REASONING_MESSAGE_START", &["messageId", "role"]),
    ("REASONING_MESSAGE_CONTENT", &["messageId", "delta"]),
    ("REASONING_MESSAGE_END", &["messageId"]),
    ("REASONING_MESSAGE_CHUNK", &[]),
    ("REASONING_END", &["messageId"]),
    (
        "REASONING_ENCRYPTED_VALUE",
        &["subtype", "entityId", "encryptedValue"],
    ),
    ("SUBAGENT_STARTED", &["subagentRunId", "name"]),
    ("SUBAGENT_FINISHED", &["subagentRunId"]),
    ("SUBAGENT_ERROR", &["subagentRunId", "message"]),
];

/// Most bytes of a post's body: a run's worth of events, each at most an owner's event.
pub const MAX_POST: usize = 16 << 20;

/// Most events of a post.
pub const MOST_EVENTS: usize = 4096;

/// A thread's id as a client gives it: 1 to 128 of letters, digits and `._:-` (a UUID is one).
pub fn thread_ok(thread: &str) -> bool {
    let ok = |b: u8| b.is_ascii_alphanumeric() || b"._:-".contains(&b);
    (1..=128).contains(&thread.len()) && thread.bytes().all(ok)
}

/// The stream of `thread` (its input with `input`) under a tenant's `prefix`.
pub fn stream(prefix: &str, thread: &str, input: bool) -> String {
    let input = if input { "/input" } else { "" };
    format!("{prefix}agui/{thread}{input}")
}

/// The route of a request under `/v1/agui/threads/`: its thread, and whether it is the input.
pub fn route(path: &str) -> Option<(String, bool)> {
    let rest = path.strip_prefix("/v1/agui/threads/")?;
    let (thread, what) = rest.rsplit_once('/')?;
    let input = match what {
        "events" => false,
        "input" => true,
        _ => return None,
    };
    thread_ok(thread).then(|| (thread.to_string(), input))
}

/// Why `e` is no AG-UI 1.0 event, if it is not one.
pub fn check(e: &Value) -> Result<(), String> {
    let o = e.as_object().ok_or("an event is a JSON object")?;
    let ty = o
        .get("type")
        .and_then(Value::as_str)
        .ok_or("an event has a string `type`")?;
    // (a type AG-UI 1.0 does not name is a later version's: taken as sent)
    let Some((_, need)) = TYPES.iter().find(|(t, _)| *t == ty) else {
        return Ok(());
    };
    match need.iter().find(|f| !o.contains_key(**f)) {
        Some(f) => Err(format!("a {ty} event has `{f}`")),
        None => Ok(()),
    }
}

/// The events of a post's body, each checked and as it is stored (compact JSON: one line, the
/// `data:` of one SSE message): an event, an array of them, or an AG-UI SSE body.
pub fn events(body: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    let text = std::str::from_utf8(body).map_err(|_| "a body of UTF-8")?;
    let trimmed = text.trim_start();
    let values: Vec<Value> = if trimmed.starts_with('{') || trimmed.starts_with('[') {
        match serde_json::from_str(trimmed).map_err(|e| format!("not JSON: {e}"))? {
            Value::Array(all) => all,
            one => vec![one],
        }
    } else {
        sse(text)
            .into_iter()
            .map(|d| serde_json::from_str(&d).map_err(|e| format!("an SSE `data:` not JSON: {e}")))
            .collect::<Result<_, _>>()?
    };
    if values.is_empty() {
        return Err("no event".into());
    }
    if values.len() > MOST_EVENTS {
        return Err(format!("a post of more than {MOST_EVENTS} events"));
    }
    values
        .iter()
        .map(|v| check(v).map(|()| serde_json::to_vec(v).expect("JSON")))
        .collect()
}

/// The `data:` of each message of an SSE body (its lines joined by `\n`, as the SSE spec says);
/// other fields and comments passed over.
fn sse(text: &str) -> Vec<String> {
    let mut out = vec![];
    let mut data: Option<String> = None;
    for line in text.split('\n').map(|l| l.strip_suffix('\r').unwrap_or(l)) {
        if line.is_empty() {
            out.extend(data.take());
        } else if let Some(d) = line.strip_prefix("data:") {
            let d = d.strip_prefix(' ').unwrap_or(d);
            match &mut data {
                Some(s) => (s.push('\n'), s.push_str(d)).1,
                None => data = Some(d.into()),
            }
        }
    }
    out.extend(data);
    out
}

/// A device's input for the agent, checked and as it is stored: `{"messages"?, "resume"?}`,
/// AG-UI `Message`s (each with an `id` and a `role`) and `ResumeEntry`s (each with an
/// `interruptId` and a `status` of `resolved` or `cancelled`), at least one of them.
pub fn input(body: &[u8]) -> Result<Vec<u8>, String> {
    let v: Value = serde_json::from_slice(body).map_err(|e| format!("not JSON: {e}"))?;
    let o = v.as_object().ok_or("input is a JSON object")?;
    if let Some(k) = o
        .keys()
        .find(|k| !["messages", "resume"].contains(&k.as_str()))
    {
        return Err(format!("input holds `messages` and `resume`, not `{k}`"));
    }
    let list = |k: &str| {
        o.get(k)
            .map(|v| v.as_array().ok_or(format!("`{k}` is an array")))
    };
    let (messages, resume) = (list("messages").transpose()?, list("resume").transpose()?);
    if messages.is_none_or(|m| m.is_empty()) && resume.is_none_or(|r| r.is_empty()) {
        return Err("input with no message and no resume".into());
    }
    let str_of = |m: &Value, k: &str| m.get(k).and_then(Value::as_str).map(str::to_string);
    for m in messages.into_iter().flatten() {
        if str_of(m, "id").is_none() || str_of(m, "role").is_none() {
            return Err("a message has a string `id` and `role`".into());
        }
    }
    for r in resume.into_iter().flatten() {
        let status = str_of(r, "status");
        if str_of(r, "interruptId").is_none()
            || !matches!(status.as_deref(), Some("resolved" | "cancelled"))
        {
            return Err(
                "a resume entry has an `interruptId` and a `status` of resolved or cancelled"
                    .into(),
            );
        }
    }
    Ok(serde_json::to_vec(&v).expect("JSON"))
}

/// Where a reader of a thread starts: the offset a reconnect names (`Last-Event-ID`) over the
/// one asked for (`offset`), else the start (rule `resume`). None: one of them is no offset.
pub fn from(last_event_id: Option<&str>, offset: Option<&str>) -> Option<u64> {
    match last_event_id.or(offset) {
        Some(o) => o.trim().parse().ok(),
        None => Some(0),
    }
}

/// One SSE message of an event stored at offset `seq`: its id the offset after it (rule
/// `id_after`), its data the event as stored.
pub fn frame(seq: u64, stored: &[u8]) -> String {
    format!(
        "id: {}\ndata: {}\n\n",
        seq + 1,
        String::from_utf8_lossy(stored)
    )
}

/// A tail of a thread (`Tailing`): the offset it reads from, and whether it follows past the
/// end there is when it is read.
#[derive(Clone, Copy, Debug)]
pub struct Tail {
    pub from: u64,
    pub follow: bool,
}

impl Tail {
    /// The messages of the events read, the owner's from `from` on (a thread's offsets are its
    /// owner's sequence numbers: an event another writer put in its stream is none of it), and
    /// `from` moved past them.
    pub fn frames(&mut self, events: &[Event]) -> String {
        let mut out = String::new();
        for e in events
            .iter()
            .filter(|e| e.writer == icecore_wire::proto::OWNER)
        {
            if e.seq >= self.from {
                out.push_str(&frame(e.seq, &e.payload));
                self.from = e.seq + 1;
            }
        }
        out
    }
}

/// A post to a thread (its events, or with `input` its input) on `tenant`'s behalf, appended
/// as the stream's owner, each at the next offset or (`Icecore-Expect-Seq`) at the one it names.
pub(crate) async fn post(
    door: &Http,
    tenant: &Tenant,
    thread: &str,
    input: bool,
    req: Request<Incoming>,
) -> Result<Response<Body>, Refusal> {
    let prefix = &tenant.cfg.prefixes[0];
    let stream = stream(prefix, thread, input);
    let expect = req.headers().get("icecore-expect-seq");
    let expect = expect.map(|v| v.to_str().ok().and_then(|v| v.parse::<u64>().ok()));
    if expect.is_some_and(|x| x.is_none()) {
        return refuse(StatusCode::BAD_REQUEST, "Icecore-Expect-Seq is a number");
    }
    let expect = expect.flatten();
    // a body of no length said is chunked: taken up to the bound, and held as that much
    let chunked = (req.headers().get(hyper::header::TRANSFER_ENCODING))
        .is_some_and(|t| t.to_str().is_ok_and(|t| t.contains("chunked")));
    let len = match (content_length(&req), chunked) {
        (Err(_), true) => MAX_POST,
        (len, _) => len?,
    };
    if len > MAX_POST {
        return refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("a post past {MAX_POST} bytes"),
        );
    }
    // (the body's room is its events': each is appended in it, `Http::owned_as`)
    let (body, _room) = door.body(req, len, 0).await?;
    let stored = match input {
        false => events(&body),
        true => input_one(&body),
    };
    let stored = match stored {
        Ok(s) => s,
        Err(why) => return refuse(StatusCode::BAD_REQUEST, why),
    };
    // each event appended in turn: one refused says how many before it are stored
    let mut next = None;
    for (i, e) in stored.iter().enumerate() {
        let at = door.thread_append(tenant, &stream, expect.map(|x| x + i as u64), e, true);
        match at.await {
            Ok(at) => next = at["next_seq"].as_u64(),
            Err(Refusal(status, mut why)) if i > 0 => {
                why["stored"] = i.into();
                if why.get("next_seq").is_none() {
                    why["next_seq"] = next.into();
                }
                return Err(Refusal(status, why));
            }
            Err(r) => return Err(r),
        }
    }
    // (answered once readers read it: each append is, `owner_answer`)
    Ok(json(
        StatusCode::OK,
        serde_json::json!({ "next_seq": next }),
    ))
}

fn input_one(body: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    input(body).map(|i| vec![i])
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn event(ty: &str) -> Value {
        let need = TYPES.iter().find(|(t, _)| *t == ty).unwrap().1;
        let mut o = serde_json::Map::new();
        o.insert("type".into(), ty.into());
        for f in need {
            o.insert((*f).into(), "x".into());
        }
        Value::Object(o)
    }

    /// Why: an agent's events are AG-UI's, and a client breaks on a known type without its
    /// fields. Every type of AG-UI 1.0 with its required fields is taken; one missing any of
    /// them, with no string type, or no object, is refused saying why. A type AG-UI 1.0 does
    /// not name (a later version's) is taken as sent: its clients skip what they do not know.
    #[test]
    fn an_event_is_taken_with_its_type_s_fields_and_refused_without_one() {
        assert_eq!(TYPES.len(), 31, "AG-UI 1.0's 31 event types");
        for (ty, need) in TYPES {
            assert_eq!(check(&event(ty)), Ok(()), "{ty}");
            for f in *need {
                let mut e = event(ty);
                e.as_object_mut().unwrap().remove(*f);
                let why = check(&e).unwrap_err();
                assert!(why.contains(f), "{ty} without {f}: {why}");
            }
        }
        assert_eq!(
            check(&serde_json::json!({"type": "THINKING_START"})),
            Ok(())
        );
        // a post of up to its bound of events
        let post = |n| Value::from(vec![event("RUN_STARTED"); n]).to_string();
        assert_eq!(
            events(post(MOST_EVENTS).as_bytes()).map(|e| e.len()),
            Ok(MOST_EVENTS)
        );
        assert!(
            events(post(MOST_EVENTS + 1).as_bytes())
                .unwrap_err()
                .contains("4096")
        );
        for bad in [
            serde_json::json!({"type": 1}),
            serde_json::json!([1]),
            serde_json::json!({}),
        ] {
            assert!(check(&bad).is_err(), "{bad}");
        }
    }

    proptest! {
        /// Why: an agent posts its events whichever way it holds them: one, an array, or the
        /// SSE body an AG-UI agent answers with. Each way gives the same events, each stored as
        /// one line of compact JSON (the `data:` of one SSE message: a newline in it would cut
        /// the message), and a reader's frame of it gives it back with the offset after it.
        #[test]
        fn a_post_s_events_are_the_same_whichever_way_they_come(
            picks in prop::collection::vec(0usize..31, 1..6), text in "[^\\x00]{0,20}", seq in 0u64..1000,
        ) {
            let mut evs: Vec<Value> = picks.iter().map(|&i| event(TYPES[i].0)).collect();
            evs[0]["metadata"] = serde_json::json!({ "text": text });
            let want: Vec<Vec<u8>> = evs.iter().map(|e| serde_json::to_vec(e).unwrap()).collect();
            let array = serde_json::to_vec_pretty(&evs).unwrap();
            prop_assert_eq!(events(&array).unwrap(), want.clone());
            let one = serde_json::to_vec_pretty(&evs[0]).unwrap();
            prop_assert_eq!(events(&one).unwrap(), vec![want[0].clone()]);
            let sse: String = evs.iter().map(|e| format!(": keep-alive\nid: 9\ndata: {e}\n\n")).collect();
            prop_assert_eq!(events(sse.as_bytes()).unwrap(), want.clone());
            // (a message's data on many lines, joined by newlines: whitespace to JSON)
            let pretty = serde_json::to_string_pretty(&evs[0]).unwrap();
            let lines: String = pretty.lines().map(|l| format!("data: {l}\r\n")).collect::<String>() + "\r\n";
            prop_assert_eq!(events(lines.as_bytes()).unwrap(), vec![want[0].clone()]);
            for w in &want {
                prop_assert!(!w.contains(&b'\n'));
                let f = frame(seq, w);
                prop_assert_eq!(f.clone(), format!("id: {}\ndata: {}\n\n", seq + 1, String::from_utf8_lossy(w)));
                prop_assert_eq!(events(f.as_bytes()).unwrap(), vec![w.clone()]);
            }
        }

        /// Why: a post's body and a reconnect's id are a stranger's bytes. Any body is events
        /// or refused with a reason, any input is input or refused, and an offset is a number
        /// or refused, never a panic; `Last-Event-ID` wins over `offset`.
        #[test]
        fn junk_is_refused_never_a_panic(junk in prop::collection::vec(any::<u8>(), 0..200), id in ".{0,12}", off in 0u64..1_000_000) {
            let _ = events(&junk);
            let _ = input(&junk);
            prop_assert_eq!(from(None, None), Some(0));
            prop_assert_eq!(from(None, Some(&off.to_string())), Some(off));
            prop_assert_eq!(from(Some(&off.to_string()), Some("7")), Some(off));
            if let Some(n) = from(Some(&id), None) {
                prop_assert_eq!(id.trim().parse::<u64>().ok(), Some(n));
            }
        }

        /// Why: a thread's id is a client's choice and travels in a path; its streams must be
        /// its tenant's and its own: a thread and its input, under the tenant's prefix, and a
        /// route back to that thread exactly.
        #[test]
        fn a_thread_s_path_is_that_thread_and_its_streams_are_its_own(thread in "[A-Za-z0-9._:-]{1,40}", junk in ".{0,40}") {
            prop_assert!(thread_ok(&thread));
            for (what, input) in [("events", false), ("input", true)] {
                let path = format!("/v1/agui/threads/{thread}/{what}");
                prop_assert_eq!(route(&path), Some((thread.clone(), input)));
            }
            prop_assert_eq!(stream("acme/", &thread, false), format!("acme/agui/{thread}"));
            prop_assert_eq!(stream("acme/", &thread, true), format!("acme/agui/{thread}/input"));
            if let Some((t, _)) = route(&format!("/v1/agui/threads/{junk}")) {
                prop_assert!(thread_ok(&t) && !t.contains('/'));
            }
            prop_assert_eq!(route(&format!("/v1/agui/threads/{thread}/other")), None);
            for bad in [String::new(), "a".repeat(129), format!("{thread}/x"), format!("{thread} ")] {
                prop_assert!(!thread_ok(&bad), "{bad:?}");
                prop_assert_eq!(route(&format!("/v1/agui/threads/{bad}/events")), None);
            }
            for m in [hyper::Method::DELETE, hyper::Method::PUT] {
                prop_assert_eq!(crate::http::route(&m, &format!("/v1/agui/threads/{thread}/events")), None);
            }
        }

        /// Why: steering is what a device asks of the running agent: AG-UI messages and resume
        /// entries, nothing else, at least one of them. Each is taken as sent; anything else
        /// is refused saying why.
        #[test]
        fn input_is_messages_and_resume_entries(content in "[^\\x00]{0,20}", n in 0usize..3, status in prop::sample::select(vec!["resolved", "cancelled", "other"])) {
            let messages: Vec<Value> = (0..n).map(|i| serde_json::json!({"id": format!("m{i}"), "role": "user", "content": content})).collect();
            let body = serde_json::json!({ "messages": messages });
            match n {
                0 => prop_assert!(input(body.to_string().as_bytes()).is_err()),
                _ => prop_assert_eq!(input(body.to_string().as_bytes()).unwrap(), serde_json::to_vec(&body).unwrap()),
            }
            let resume = serde_json::json!({ "resume": [{"interruptId": "i1", "status": status}] });
            prop_assert_eq!(input(resume.to_string().as_bytes()).is_ok(), status != "other");
            let more = serde_json::json!({ "messages": messages, "state": {} });
            prop_assert!(input(more.to_string().as_bytes()).is_err());
            let no_id = serde_json::json!({ "messages": [{"role": "user", "content": "x"}] });
            prop_assert!(input(no_id.to_string().as_bytes()).is_err());
        }
    }

    /// Why: a thread's offsets are its owner's sequence numbers. A tail gives each owner event
    /// from its offset on once, moving past it, and passes over an event of any other writer
    /// (one put in the stream through another door) and those before its offset.
    #[test]
    fn a_tail_gives_the_owner_s_events_from_its_offset_once() {
        let ev = |writer: &str, seq: u64| Event {
            stream: "acme/agui/t".into(),
            writer: writer.into(),
            epoch: 1,
            seq,
            event_time_us: 0,
            payload: format!("{{\"n\":{seq}}}").into_bytes().into(),
        };
        let owner = icecore_wire::proto::OWNER;
        let mut t = Tail {
            from: 1,
            follow: true,
        };
        let got = t.frames(&[ev(owner, 0), ev(owner, 1), ev("http-1", 7), ev(owner, 2)]);
        assert_eq!(got, "id: 2\ndata: {\"n\":1}\n\nid: 3\ndata: {\"n\":2}\n\n");
        assert_eq!(t.from, 3);
        assert_eq!(t.frames(&[ev(owner, 2)]), "", "once");
    }
}

#[cfg(test)]
mod model {
    use crate::http::model::{door_to, one_node};
    use crate::http::percent_encode;
    use serde_json::{Value, json};
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// A request (HTTP/1.0: its answer ends when the door closes it, a tail's too) and its
    /// status and body.
    async fn raw(
        at: SocketAddr,
        method: &str,
        path: &str,
        more: &str,
        body: &[u8],
    ) -> (u16, String) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "{method} {path} HTTP/1.0\r\n{more}content-length: {}\r\n\r\n",
            body.len()
        );
        s.write_all(&[head.as_bytes(), body].concat())
            .await
            .unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8(got).unwrap();
        let (head, body) = got.split_once("\r\n\r\n").unwrap();
        (
            head.split(' ').nth(1).unwrap().parse().unwrap(),
            body.into(),
        )
    }

    /// A read of `path` gets `want`, at once: a post is answered once readers read it
    /// (each append waits for the owner's tell, `Http::owner_answer`).
    async fn reads(at: SocketAddr, path: &str, head: &str, want: String) {
        let (status, got) = raw(at, "GET", path, head, b"").await;
        assert!(status == 200 && got == want, "{path}: {got}, not {want}");
    }

    const ACME: &str = "authorization: Bearer acme\r\n";

    /// The SSE a reader of `all` from `from` gets: each event, its id the offset after it.
    fn sse_of(all: &[Value], from: usize) -> String {
        let at =
            |(i, e): (usize, &Value)| super::frame((from + i) as u64, e.to_string().as_bytes());
        all.iter()
            .skip(from)
            .enumerate()
            .map(|(i, e)| at((i, e)))
            .collect()
    }

    /// Why (`DoorRoom` in crates/models, `MC_door_room_extra_after`): two agents' posts that
    /// fit one at a time are both stored. Each event took room again as it was appended
    /// (`Http::owned_as`), holding the post's: a post holding its body's room waited for room
    /// for its event, behind the other's, which waited for it (an earlier change's review). The body's room
    /// covers its events.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_posts_that_fit_one_at_a_time_are_both_stored() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = icecore_node::node::LocalNode::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let post = |t: &str| {
            json!({"type": "TEXT_MESSAGE_CONTENT", "messageId": "m", "delta": format!("{t}{}", "x".repeat(1000))})
                .to_string()
        };
        let (a, b) = (post("a"), post("b"));
        // (room for both bodies and one event, less a byte)
        let room = a.len() + b.len() + a.len() - 1;
        let (door, at) = door_to(node_at, |h| {
            h.body_timeout = std::time::Duration::from_secs(10);
            h.admitted = icecore_wire::rpc::Meter::new(room);
        })
        .await;
        // b's head and the first half of its body, then a whole, then the rest of b
        let mut slow = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST /v1/agui/threads/tb/events HTTP/1.0\r\n{ACME}content-length: {}\r\n\r\n",
            b.len()
        );
        let half = b.len() / 2;
        slow.write_all(&[head.as_bytes(), &b.as_bytes()[..half]].concat())
            .await
            .unwrap();
        while door.admitted.held() == 0 {
            tokio::task::yield_now().await;
        }
        let whole = tokio::spawn(async move {
            raw(at, "POST", "/v1/agui/threads/ta/events", ACME, a.as_bytes()).await
        });
        // (time for the door to take a's post: slower, the test only passes more easily)
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        // and a ready append, behind them
        let ready =
            tokio::spawn(
                async move { raw(at, "POST", "/v1/streams/acme/r/events", ACME, b"r").await },
            );
        slow.write_all(&b.as_bytes()[half..]).await.unwrap();
        let mut got = vec![];
        slow.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8_lossy(&got).to_string();
        assert_eq!(got.split(' ').nth(1), Some("200"), "{got}");
        let (status, got) = whole.await.unwrap();
        assert_eq!(status, 200, "{got}");
        let (status, got) = ready.await.unwrap();
        assert_eq!(status, 200, "{got}");
        assert_eq!(door.admitted.held(), 0, "all of it given back once stored");
    }

    /// Why: a thread through the door must be what the model (`crates/models/src/agui.rs`)
    /// says: an agent's posts, a retry with `Icecore-Expect-Seq` included, are stored once each
    /// in order, a refused post stores nothing, and a reader from any offset (`offset`, or
    /// `Last-Event-ID` over it, rules `id_after` and `resume`) gets exactly the thread's events
    /// from there, as AG-UI SSE; a device's input likewise; a share link reads its thread and
    /// nothing else. Random steps against a reference that takes the same ones.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_thread_through_the_door_agrees_with_its_reference_after_every_step() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let _node = icecore_node::node::LocalNode::open(node).await.unwrap();
        _node.spawn_listeners().await.unwrap();
        let secret = |h: &mut crate::http::Http| {
            let keep_alive = std::time::Duration::from_millis(100);
            (h.share_secret, h.keep_alive) = (Some([7u8; 32].to_vec()), keep_alive);
        };
        let (_door, at) = door_to(node_at, secret).await;
        // (another door of the cluster, that an agent's post may go through)
        let (_other, other) = door_to(node_at, |_| {}).await;
        let (mut events, mut inputs): (Vec<Value>, Vec<Value>) = (vec![], vec![]);
        // which doors have held the thread, and which holds it (the last one a post went through)
        let (mut held, mut holder) = ([false; 2], 0);
        // a post through door `d`: whether that door's hold was taken over (a post with no
        // offset is then answered 409 `fenced`, stored or not: `Http::thread_append`)
        let mut through = |d: usize| {
            let taken = held[d] && holder != d;
            (held[d], holder) = (true, d);
            taken
        };
        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        for step in 0..40 {
            match next(6) {
                // the agent posts a few events, one of three ways, maybe with the offset
                // they are to take, and maybe again (its answer lost)
                0 | 1 => {
                    let batch: Vec<Value> = (0..1 + next(3))
                        .map(|i| json!({"type": "TEXT_MESSAGE_CONTENT", "messageId": "m", "delta": format!("{step}.{i}")}))
                        .collect();
                    let body = match next(3) {
                        0 if batch.len() == 1 => batch[0].to_string(),
                        1 => batch.iter().map(|e| format!("data: {e}\n\n")).collect(),
                        _ => Value::from(batch.clone()).to_string(),
                    };
                    let (expect, wrong) = match next(3) {
                        0 => (None, false),
                        1 => (Some(events.len() as u64), false),
                        _ => (Some(events.len() as u64 + 1 + next(3)), true),
                    };
                    // through either door (another door of the cluster), its own count stale
                    // if the other took the thread over: never an answer of it
                    let d = next(2) as usize;
                    let door = [at, other][d];
                    let taken = through(d);
                    let head =
                        expect.map_or(String::new(), |x| format!("icecore-expect-seq: {x}\r\n"));
                    let path = "/v1/agui/threads/t1/events";
                    let (status, got) = raw(
                        door,
                        "POST",
                        path,
                        &(ACME.to_string() + &head),
                        body.as_bytes(),
                    )
                    .await;
                    let got: Value = serde_json::from_str(&got).unwrap();
                    if taken && expect.is_none() {
                        assert_eq!(
                            (status, got["code"].as_str(), got["next_seq"].as_u64()),
                            (409, Some("fenced"), Some(events.len() as u64)),
                            "{got}"
                        );
                        continue;
                    }
                    if wrong {
                        // (its first event refused: none stored, nothing to say of it)
                        assert_eq!(
                            (status, got["next_seq"].as_u64(), got.get("stored")),
                            (409, Some(events.len() as u64), None),
                            "{got}"
                        );
                        continue;
                    }
                    events.extend(batch);
                    assert_eq!(
                        (status, got["next_seq"].as_u64()),
                        (200, Some(events.len() as u64)),
                        "{got}"
                    );
                    if expect.is_some() && next(2) == 0 {
                        let again = raw(
                            door,
                            "POST",
                            path,
                            &(ACME.to_string() + &head),
                            body.as_bytes(),
                        )
                        .await;
                        assert_eq!(again.0, 409, "a retry is stored once: {}", again.1);
                    }
                }
                // a device steers: its input, stored beside the thread
                2 => {
                    let i = json!({"messages": [{"id": format!("u{step}"), "role": "user", "content": "stop"}]});
                    let (status, got) = raw(
                        at,
                        "POST",
                        "/v1/agui/threads/t1/input",
                        ACME,
                        i.to_string().as_bytes(),
                    )
                    .await;
                    inputs.push(i);
                    assert_eq!(status, 200, "{got}");
                }
                // a post with its offset through either door (it takes the thread over, and
                // the other takes it back at its next post, `Http::thread_append`), or one this
                // door refuses before its body: a bad offset, past its bound
                3 if next(2) == 0 => {
                    let e = json!({"type": "STEP_STARTED", "stepName": format!("s{step}")});
                    let d = next(2) as usize;
                    through(d);
                    let path = "/v1/agui/threads/t1/events";
                    let head = format!("{ACME}icecore-expect-seq: {}\r\n", events.len());
                    let (status, got) = raw(
                        [at, other][d],
                        "POST",
                        path,
                        &head,
                        e.to_string().as_bytes(),
                    )
                    .await;
                    events.push(e);
                    assert_eq!(status, 200, "{got}");
                    let bad = format!("{ACME}icecore-expect-seq: x\r\n");
                    assert_eq!(raw(at, "POST", path, &bad, b"{}").await.0, 400);
                    let mut s = TcpStream::connect(at).await.unwrap();
                    let head = format!(
                        "POST {path} HTTP/1.0\r\n{ACME}content-length: {}\r\n\r\n",
                        super::MAX_POST + 1
                    );
                    s.write_all(head.as_bytes()).await.unwrap();
                    let mut got = vec![];
                    s.read_to_end(&mut got).await.unwrap();
                    assert!(
                        got.starts_with(b"HTTP/1.0 413"),
                        "{}",
                        String::from_utf8_lossy(&got)
                    );
                    let bad = "/v1/agui/threads/t1/events?offset=x&follow=0";
                    assert_eq!(raw(at, "GET", bad, ACME, b"").await.0, 400);
                }
                // a post with an event of a known type without its fields stores none of it;
                // one of a type AG-UI 1.0 does not name is stored as sent
                3 => {
                    let later = json!({"type": "THINKING_START", "title": format!("t{step}")});
                    let head = format!("{ACME}icecore-expect-seq: {}\r\n", events.len());
                    let d = next(2) as usize;
                    through(d);
                    let path = "/v1/agui/threads/t1/events";
                    let (status, got) = raw(
                        [at, other][d],
                        "POST",
                        path,
                        &head,
                        later.to_string().as_bytes(),
                    )
                    .await;
                    assert_eq!(status, 200, "{got}");
                    events.push(later);
                    let bad = json!([{"type": "RUN_ERROR", "message": "x"}, {"type": "TEXT_MESSAGE_CONTENT", "messageId": "m"}]);
                    let (status, got) = raw(
                        at,
                        "POST",
                        "/v1/agui/threads/t1/events",
                        ACME,
                        bad.to_string().as_bytes(),
                    )
                    .await;
                    assert_eq!(status, 400, "{got}");
                }
                // a device reads the thread from an offset, or reconnects naming one
                4 => {
                    let from = next(events.len() as u64 + 2);
                    let (path, head) = match next(2) {
                        0 => (
                            format!("/v1/agui/threads/t1/events?follow=0&offset={from}"),
                            ACME.to_string(),
                        ),
                        _ => (
                            "/v1/agui/threads/t1/events?follow=0&offset=0".into(),
                            format!("{ACME}last-event-id: {from}\r\n"),
                        ),
                    };
                    reads(at, &path, &head, sse_of(&events, from as usize)).await;
                    let input = "/v1/agui/threads/t1/input?follow=0";
                    reads(at, input, ACME, sse_of(&inputs, 0)).await;
                }
                // a share link of the thread reads it, and not its input, nor posts
                _ => {
                    let (status, link) =
                        raw(at, "POST", "/v1/streams/acme/agui/t1/share", ACME, b"").await;
                    assert_eq!(status, 200, "{link}");
                    let link: Value = serde_json::from_str(&link).unwrap();
                    let share = percent_encode(link["share"].as_str().unwrap());
                    let read =
                        |what: &str| format!("/v1/agui/threads/t1/{what}?follow=0&share={share}");
                    reads(at, &read("events"), "", sse_of(&events, 0)).await;
                    assert_eq!(raw(at, "GET", &read("input"), "", b"").await.0, 403);
                    assert_eq!(raw(at, "POST", &read("events"), "", b"{}").await.0, 403);
                    let other = format!("/v1/agui/threads/t2/events?follow=0&share={share}");
                    assert_eq!(raw(at, "GET", &other, "", b"").await.0, 403);
                }
            }
        }
        assert!(
            events.len() > 5 && !inputs.is_empty(),
            "the steps reached the thread"
        );
        // another door takes the thread over; this one takes it back at its next post, and
        // answers a post with no offset 409 `fenced` with the thread's next offset (it may
        // hold the post, adopted by the takeover: not sent again), and a post with its offset
        // as stored (sent again: an adopted copy would be refused)
        let path = "/v1/agui/threads/t1/events";
        let e = json!({"type": "STEP_FINISHED", "stepName": "s"});
        through(1);
        let head = format!("{ACME}icecore-expect-seq: {}\r\n", events.len());
        let (status, got) = raw(other, "POST", path, &head, e.to_string().as_bytes()).await;
        assert_eq!(status, 200, "{got}");
        events.push(e.clone());
        assert!(through(0), "this door held the thread");
        let (status, got) = raw(at, "POST", path, ACME, e.to_string().as_bytes()).await;
        let got: Value = serde_json::from_str(&got).unwrap();
        assert_eq!(
            (status, got["code"].as_str(), got["next_seq"].as_u64()),
            (409, Some("fenced"), Some(events.len() as u64)),
            "{got}"
        );
        assert!(through(1));
        let (status, got) = raw(other, "POST", path, ACME, e.to_string().as_bytes()).await;
        assert_eq!(status, 409, "{got}");
        assert!(through(0));
        let head = format!("{ACME}icecore-expect-seq: {}\r\n", events.len());
        let (status, got) = raw(at, "POST", path, &head, e.to_string().as_bytes()).await;
        assert_eq!(status, 200, "{got}");
        events.push(e);
        // and keeps the epoch it took back: a post under it claims nothing
        let epoch = || _door.epoch_held("acme/agui/t1");
        let held = epoch();
        let e = json!({"type": "STEP_STARTED", "stepName": "kept"});
        let (status, got) = raw(at, "POST", path, ACME, e.to_string().as_bytes()).await;
        assert_eq!(status, 200, "{got}");
        events.push(e);
        assert!(
            held.is_some() && epoch() == held,
            "{held:?} then {:?}",
            epoch()
        );
        // a post of more events than the bound stores none of them
        let path = "/v1/agui/threads/t1/events";
        let many = vec![json!({"type": "RAW", "event": 1}); super::MOST_EVENTS + 1];
        let (status, got) = raw(
            at,
            "POST",
            path,
            ACME,
            Value::from(many).to_string().as_bytes(),
        )
        .await;
        assert_eq!(status, 400, "{got}");
        // a post refused part of the way says how much of it is stored, and where the thread is
        let most = crate::http::most_owned("acme/agui/t1");
        assert!(
            most + 1024 < super::MAX_POST,
            "an event past an owner's bound fits a post"
        );
        let small = json!({"type": "STEP_STARTED", "stepName": "before the big one"});
        let big = json!({"type": "CUSTOM", "name": "big", "value": "x".repeat(most)});
        let head = format!("{ACME}icecore-expect-seq: {}\r\n", events.len());
        let body = Value::from(vec![small.clone(), big]).to_string();
        let (status, got) = raw(at, "POST", path, &head, body.as_bytes()).await;
        let got: Value = serde_json::from_str(&got).unwrap();
        events.push(small);
        assert_eq!(
            (status, got["stored"].as_u64(), got["next_seq"].as_u64()),
            (413, Some(1), Some(events.len() as u64)),
            "{got}"
        );
        // a post of no length said (chunked) is taken
        let e = json!({"type": "CUSTOM", "name": "chunked", "value": 1}).to_string();
        let mut s = TcpStream::connect(at).await.unwrap();
        let chunked = format!(
            "POST /v1/agui/threads/t1/events HTTP/1.1\r\n{ACME}connection: close\r\ntransfer-encoding: chunked\r\n\r\n{:x}\r\n{e}\r\n0\r\n\r\n",
            e.len()
        );
        s.write_all(chunked.as_bytes()).await.unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        assert!(
            got.starts_with(b"HTTP/1.1 200"),
            "{}",
            String::from_utf8_lossy(&got)
        );
        events.push(serde_json::from_str(&e).unwrap());
        reads(
            at,
            "/v1/agui/threads/t1/events?follow=0",
            ACME,
            sse_of(&events, 0),
        )
        .await;
        // a tail by a link that expires ends then, saying why in a comment (an AG-UI client
        // takes every message's data as an event)
        let (status, link) = raw(
            at,
            "POST",
            "/v1/streams/acme/agui/t1/share?ttl_s=1",
            ACME,
            b"",
        )
        .await;
        assert_eq!(status, 200, "{link}");
        let link: Value = serde_json::from_str(&link).unwrap();
        let share = percent_encode(link["share"].as_str().unwrap());
        let path = format!(
            "/v1/agui/threads/t1/events?offset={}&share={share}",
            events.len()
        );
        let (status, got) = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            raw(at, "GET", &path, "", b""),
        )
        .await
        .unwrap();
        assert!(
            status == 200 && got.ends_with(": ended: the share link expired\n\n"),
            "{got}"
        );
        // a token of a narrower prefix keeps its threads under it, and its link reads them
        let team = "authorization: Bearer acme-team\r\n";
        let e = json!({"type": "RUN_STARTED", "threadId": "t9", "runId": "r"});
        let path = "/v1/agui/threads/t9/events";
        let (status, got) = raw(at, "POST", path, team, e.to_string().as_bytes()).await;
        assert_eq!(status, 200, "{got}");
        let share = "/v1/streams/acme/team/agui/t9/share";
        let (status, link) = raw(at, "POST", share, team, b"").await;
        assert_eq!(status, 200, "{link}");
        let link: Value = serde_json::from_str(&link).unwrap();
        let share = percent_encode(link["share"].as_str().unwrap());
        let path = format!("{path}?follow=0&share={share}");
        reads(at, &path, "", sse_of(std::slice::from_ref(&e), 0)).await;
        // a new thread's first post at an offset past its start is refused, not checked again
        let head = format!("{ACME}icecore-expect-seq: 5\r\n");
        let path = "/v1/agui/threads/t3/events";
        let (status, got) = raw(at, "POST", path, &head, e.to_string().as_bytes()).await;
        let got: Value = serde_json::from_str(&got).unwrap();
        assert_eq!((status, got["next_seq"].as_u64()), (409, Some(0)), "{got}");
        // another tenant's thread of the same id is its own
        let (status, got) = raw(
            at,
            "GET",
            "/v1/agui/threads/t1/events?follow=0",
            "authorization: Bearer bolt\r\n",
            b"",
        )
        .await;
        assert_eq!((status, got), (200, String::new()));
        // a follower is sent an event as it is stored
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "GET /v1/agui/threads/t1/events HTTP/1.0\r\n{ACME}last-event-id: {}\r\n\r\n",
            events.len()
        );
        s.write_all(head.as_bytes()).await.unwrap();
        let e = json!({"type": "RUN_FINISHED", "threadId": "t1", "runId": "r1"});
        let (status, _) = raw(
            at,
            "POST",
            "/v1/agui/threads/t1/events",
            ACME,
            e.to_string().as_bytes(),
        )
        .await;
        assert_eq!(status, 200);
        let want = super::frame(events.len() as u64, e.to_string().as_bytes());
        let mut got = String::new();
        while !got.contains(&want) {
            let mut buf = [0u8; 4096];
            let n = tokio::time::timeout(std::time::Duration::from_secs(20), s.read(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0, "the tail ended: {got}");
            got.push_str(std::str::from_utf8(&buf[..n]).unwrap());
        }
        assert!(
            got.starts_with("HTTP/1.0 200") && got.contains("text/event-stream"),
            "{got}"
        );
    }

    /// Why: an agent that posts and then reads its thread (or a device a post's answer told
    /// to) reads the post: a read with `follow=0` at once after a post's answer holds it, its
    /// input's too, every time, not soon after.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_at_once_after_a_post_holds_it() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let _node = icecore_node::node::LocalNode::open(node).await.unwrap();
        _node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let (mut events, mut inputs) = (vec![], vec![]);
        for i in 0..30 {
            let e = json!({"type": "STEP_STARTED", "stepName": format!("s{i}")});
            let path = "/v1/agui/threads/now/events";
            let (status, got) = raw(at, "POST", path, ACME, e.to_string().as_bytes()).await;
            assert_eq!(status, 200, "{got}");
            events.push(e);
            reads(at, &format!("{path}?follow=0"), ACME, sse_of(&events, 0)).await;
            let m = json!({"messages": [{"id": format!("m{i}"), "role": "user", "content": "go"}]});
            let path = "/v1/agui/threads/now/input";
            let (status, got) = raw(at, "POST", path, ACME, m.to_string().as_bytes()).await;
            assert_eq!(status, 200, "{got}");
            inputs.push(m);
            reads(at, &format!("{path}?follow=0"), ACME, sse_of(&inputs, 0)).await;
        }
    }
}
